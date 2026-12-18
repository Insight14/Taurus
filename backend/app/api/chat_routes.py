"""OpenAI-compatible `/v1/chat/completions` proxy route."""

from __future__ import annotations

import time
import uuid
from typing import Any

import httpx
from fastapi import APIRouter, Request, Response

from app.config import Settings
from app.core.rate_limiter import RateLimitResult, SlidingWindowLogLimiter
from app.core.security import extract_client_ip, openai_error_response
from app.providers.openai_compat import OpenAICompatProvider
from app.proxy.forwarder import forward_upstream

router = APIRouter()

DEFAULT_ANONYMOUS_LIMIT = 10
DEFAULT_WINDOW_MS = 60_000


def _build_taurus_headers(
    *,
    request_id: str,
    rl: RateLimitResult,
    cache_status: str,
    budget_remaining: str,
    gateway_latency_ms: float | None = None,
) -> dict[str, str]:
    headers = {
        "X-RateLimit-Limit": str(rl.limit),
        "X-RateLimit-Remaining": str(rl.remaining),
        "X-RateLimit-Reset": str(rl.reset_at_s),
        "X-Taurus-Budget-Remaining": budget_remaining,
        "X-Taurus-Request-Id": request_id,
        "X-Taurus-Cache": cache_status,
    }
    if not rl.allowed:
        headers["Retry-After"] = str(rl.retry_after_s)
    if gateway_latency_ms is not None:
        headers["X-Gateway-Latency-Ms"] = f"{gateway_latency_ms:.3f}"
    return headers


@router.post("/v1/chat/completions")
async def chat_completions(request: Request) -> Response:
    start_ns = time.perf_counter_ns()
    request_id = f"req_{uuid.uuid4().hex[:12]}"
    settings: Settings = request.app.state.settings
    limiter: SlidingWindowLogLimiter = request.app.state.rate_limiter
    upstream_client: httpx.AsyncClient = request.app.state.upstream_client

    client_ip = extract_client_ip(request, settings.trusted_proxies)
    tier = "anonymous"
    limit = getattr(request.app.state, "anonymous_rate_limit", DEFAULT_ANONYMOUS_LIMIT)
    window_ms = getattr(request.app.state, "rate_limit_window_ms", DEFAULT_WINDOW_MS)

    rl = await limiter.check(
        tier=tier,
        identifier=client_ip,
        limit=limit,
        window_ms=window_ms,
        request_id=request_id,
    )

    cache_header = (
        "BYPASS"
        if request.headers.get("x-taurus-cache", "").lower() == "bypass"
        else "MISS"
    )
    taurus_headers = _build_taurus_headers(
        request_id=request_id,
        rl=rl,
        cache_status=cache_header,
        budget_remaining="unlimited",
    )

    if not rl.allowed:
        latency_ms = (time.perf_counter_ns() - start_ns) / 1_000_000
        taurus_headers["X-Gateway-Latency-Ms"] = f"{latency_ms:.3f}"
        return openai_error_response(
            429,
            f"Rate limit exceeded for tier '{tier}'. Retry after {rl.retry_after_s}s.",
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

    stream = bool(body.get("stream", False))
    provider = OpenAICompatProvider(
        base_url=settings.openai_base_url,
        api_key=settings.openai_api_key,
    )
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
    )
