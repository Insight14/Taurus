"""OpenAI-compatible `/v1/chat/completions` proxy route with auth, tiers, and failure policy."""

from __future__ import annotations

import time
import uuid
from typing import Any

import httpx
from fastapi import APIRouter, Request, Response
from redis.exceptions import RedisError

from app.config import Settings
from app.core.auth import AuthError, AuthResolver
from app.core.rate_limiter import RateLimitResult, SlidingWindowLogLimiter
from app.core.security import extract_client_ip, openai_error_response
from app.providers.anthropic import AnthropicProvider
from app.providers.base import Provider
from app.providers.openai_compat import OpenAICompatProvider
from app.proxy.forwarder import forward_upstream

router = APIRouter()


def _build_taurus_headers(
    *,
    request_id: str,
    limit: int,
    remaining: str | int,
    reset_at_s: int,
    cache_status: str,
    budget_remaining: str,
    retry_after_s: int = 0,
    gateway_latency_ms: float | None = None,
) -> dict[str, str]:
    headers = {
        "X-RateLimit-Limit": str(limit),
        "X-RateLimit-Remaining": str(remaining),
        "X-RateLimit-Reset": str(reset_at_s),
        "X-Taurus-Budget-Remaining": budget_remaining,
        "X-Taurus-Request-Id": request_id,
        "X-Taurus-Cache": cache_status,
    }
    if retry_after_s > 0:
        headers["Retry-After"] = str(retry_after_s)
    if gateway_latency_ms is not None:
        headers["X-Gateway-Latency-Ms"] = f"{gateway_latency_ms:.3f}"
    return headers


def _select_provider(model: str, settings: Settings) -> Provider:
    if model.lower().startswith("claude"):
        return AnthropicProvider(
            base_url=settings.anthropic_base_url,
            api_key=settings.anthropic_api_key,
        )
    return OpenAICompatProvider(
        base_url=settings.openai_base_url,
        api_key=settings.openai_api_key,
    )


@router.post("/v1/chat/completions")
async def chat_completions(request: Request) -> Response:
    start_ns = time.perf_counter_ns()
    request_id = f"req_{uuid.uuid4().hex[:12]}"
    settings: Settings = request.app.state.settings
    auth_resolver: AuthResolver = request.app.state.auth_resolver
    limiter: SlidingWindowLogLimiter = request.app.state.rate_limiter
    upstream_client: httpx.AsyncClient = request.app.state.upstream_client

    cache_header = (
        "BYPASS" if request.headers.get("x-taurus-cache", "").lower() == "bypass" else "MISS"
    )

    # 1. Identify caller (virtual key / JWT / client IP)
    try:
        caller = await auth_resolver.resolve_caller(request)
    except AuthError as exc:
        latency_ms = (time.perf_counter_ns() - start_ns) / 1_000_000
        headers = _build_taurus_headers(
            request_id=request_id,
            limit=0,
            remaining=0,
            reset_at_s=int(time.time()),
            cache_status=cache_header,
            budget_remaining="unlimited",
            gateway_latency_ms=latency_ms,
        )
        return openai_error_response(
            401,
            exc.message,
            "unauthorized",
            error_type="authentication_error",
            headers=headers,
        )

    # 2. Resolve tier rules
    tier_cfg = await auth_resolver.resolve_tier(caller.tier)

    # 3. IP blocklist check
    client_ip = extract_client_ip(request, settings.trusted_proxies)
    if await auth_resolver.is_ip_banned(client_ip):
        latency_ms = (time.perf_counter_ns() - start_ns) / 1_000_000
        headers = _build_taurus_headers(
            request_id=request_id,
            limit=tier_cfg.rpm_limit,
            remaining=0,
            reset_at_s=int(time.time()),
            cache_status=cache_header,
            budget_remaining="unlimited",
            gateway_latency_ms=latency_ms,
        )
        return openai_error_response(
            403,
            f"Client IP {client_ip} is blocked",
            "ip_blocked",
            error_type="permission_error",
            headers=headers,
        )

    # 4. Request rate limit (with explicit failure policy on Redis outage)
    rl: RateLimitResult | None = None
    fail_open_used = False
    try:
        rl = await limiter.check(
            tier=tier_cfg.name,
            identifier=caller.subject,
            limit=tier_cfg.rpm_limit,
            window_ms=tier_cfg.window_ms,
            request_id=request_id,
        )
    except RedisError:
        if tier_cfg.fail_open_rate_limit:
            fail_open_used = True
        else:
            latency_ms = (time.perf_counter_ns() - start_ns) / 1_000_000
            headers = _build_taurus_headers(
                request_id=request_id,
                limit=tier_cfg.rpm_limit,
                remaining=0,
                reset_at_s=int(time.time()) + 5,
                cache_status=cache_header,
                budget_remaining="unlimited",
                retry_after_s=5,
                gateway_latency_ms=latency_ms,
            )
            return openai_error_response(
                503,
                "Rate limiter unavailable (fail-closed policy for tier)",
                "upstream_unavailable",
                error_type="server_error",
                headers=headers,
            )

    if fail_open_used:
        taurus_headers = _build_taurus_headers(
            request_id=request_id,
            limit=tier_cfg.rpm_limit,
            remaining="fail-open",
            reset_at_s=int(time.time()) + (tier_cfg.window_ms // 1000),
            cache_status=cache_header,
            budget_remaining="unlimited",
        )
    else:
        assert rl is not None
        taurus_headers = _build_taurus_headers(
            request_id=request_id,
            limit=rl.limit,
            remaining=rl.remaining,
            reset_at_s=rl.reset_at_s,
            cache_status=cache_header,
            budget_remaining="unlimited",
            retry_after_s=rl.retry_after_s if not rl.allowed else 0,
        )
        if not rl.allowed:
            latency_ms = (time.perf_counter_ns() - start_ns) / 1_000_000
            taurus_headers["X-Gateway-Latency-Ms"] = f"{latency_ms:.3f}"
            return openai_error_response(
                429,
                f"Rate limit exceeded for tier '{tier_cfg.name}'. Retry after {rl.retry_after_s}s.",
                "rate_limit_exceeded",
                error_type="rate_limit_error",
                headers=taurus_headers,
            )

    try:
        body: dict[str, Any] = await request.json()
    except Exception:
        latency_ms = (time.perf_counter_ns() - start_ns) / 1_000_000
        taurus_headers["X-Gateway-Latency-Ms"] = f"{latency_ms:.3f}"
        return openai_error_response(
            400,
            "Invalid JSON request body",
            "invalid_request",
            headers=taurus_headers,
        )

    model = str(body.get("model", "gpt-4o-mini"))
    allowed_models = caller.allowed_models or tier_cfg.allowed_models
    if allowed_models and model not in allowed_models:
        latency_ms = (time.perf_counter_ns() - start_ns) / 1_000_000
        taurus_headers["X-Gateway-Latency-Ms"] = f"{latency_ms:.3f}"
        return openai_error_response(
            403,
            f"Model '{model}' is not permitted for this caller",
            "model_not_allowed",
            error_type="permission_error",
            headers=taurus_headers,
        )

    stream = bool(body.get("stream", False))
    provider = _select_provider(model, settings)
    upstream_req = provider.build_request(
        body=body,
        incoming_headers=dict(request.headers),
        stream=stream,
    )

    return await forward_upstream(
        request=request,
        upstream_client=upstream_client,
        upstream_req=upstream_req,
        stream=stream,
        taurus_headers=taurus_headers,
        gateway_start_ns=start_ns,
        provider=provider,
        requested_model=model,
    )
