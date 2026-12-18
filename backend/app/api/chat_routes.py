"""OpenAI-compatible `/v1/chat/completions` proxy route with telemetry & spend guarantees."""

from __future__ import annotations

import time
import uuid
from typing import Any

import httpx
from fastapi import APIRouter, Request, Response
from fastapi.responses import JSONResponse
from redis.exceptions import RedisError

from app.config import Settings
from app.core.agent_guard import (
    AgentRunGuard,
    compute_request_fingerprint,
    extract_run_id,
)
from app.core.auth import AuthError, AuthResolver
from app.core.budget import BudgetManager, StreamBudgetContext
from app.core.fair_queue import FairQueueCoordinator
from app.core.provider_gate import ProviderGate
from app.core.rate_limiter import RateLimitResult, SlidingWindowLogLimiter
from app.core.security import extract_client_ip, openai_error_response
from app.core.semantic_cache import CacheLookupResult, SemanticCacheManager
from app.core.telemetry import (
    CacheDecision,
    DecisionType,
    TelemetryEvent,
    TelemetryPublisher,
    utc_iso_now,
)
from app.core.tokens import (
    PricingTable,
    compute_budget_amount,
    compute_cost_usd_micro,
    count_raw_input_tokens,
    estimate_input_tokens,
    resolve_max_output_tokens,
)
from app.policy.engine import check_model_allowed, compute_reservation_tokens
from app.policy.models import TierPolicy
from app.providers.anthropic import AnthropicProvider
from app.providers.base import Provider
from app.providers.openai_compat import OpenAICompatProvider
from app.proxy.forwarder import (
    RequestTelemetryContext,
    _shielded_settle,
    forward_upstream,
)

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


def _publish_rejection(
    publisher: TelemetryPublisher | None,
    *,
    request_id: str,
    run_id: str | None,
    client_ip: str,
    subject: str,
    tier: str,
    provider: str,
    model: str,
    status_code: int,
    decision: DecisionType,
    block_reason: str,
    cache: CacheDecision,
    latency_ms: float,
) -> None:
    if publisher is None:
        return
    publisher.publish(
        TelemetryEvent(
            timestamp=utc_iso_now(),
            request_id=request_id,
            run_id=run_id,
            client_ip=client_ip,
            subject=subject,
            tier=tier,
            provider=provider,
            model=model,
            method="POST",
            path="/v1/chat/completions",
            status_code=status_code,
            decision=decision,
            block_reason=block_reason,
            cache=cache,
            gateway_latency_ms=round(latency_ms, 3),
            total_latency_ms=round(latency_ms, 3),
        )
    )


@router.post("/v1/chat/completions")
async def chat_completions(request: Request) -> Response:
    start_ns = time.perf_counter_ns()
    request_id = f"req_{uuid.uuid4().hex[:12]}"
    settings: Settings = request.app.state.settings
    auth_resolver: AuthResolver = request.app.state.auth_resolver
    limiter: SlidingWindowLogLimiter = request.app.state.rate_limiter
    budget_manager: BudgetManager = request.app.state.budget_manager
    fair_queue: FairQueueCoordinator = request.app.state.fair_queue
    provider_gate: ProviderGate = request.app.state.provider_gate
    agent_guard: AgentRunGuard = request.app.state.agent_guard
    semantic_cache: SemanticCacheManager = request.app.state.semantic_cache
    pricing_table: PricingTable = request.app.state.pricing_table
    upstream_client: httpx.AsyncClient = request.app.state.upstream_client
    telemetry: TelemetryPublisher | None = getattr(request.app.state, "telemetry", None)

    run_id = request.headers.get("x-taurus-run-id")
    cache_header: CacheDecision = (
        "BYPASS"
        if request.headers.get("x-taurus-cache", "").lower() == "bypass"
        else "MISS"
    )
    client_ip = extract_client_ip(request, settings.trusted_proxies)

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
        _publish_rejection(
            telemetry,
            request_id=request_id,
            run_id=run_id,
            client_ip=client_ip,
            subject=client_ip,
            tier="anonymous",
            provider="unknown",
            model="unknown",
            status_code=401,
            decision="UPSTREAM_ERROR",
            block_reason="unauthorized",
            cache=cache_header,
            latency_ms=latency_ms,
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
        _publish_rejection(
            telemetry,
            request_id=request_id,
            run_id=run_id,
            client_ip=client_ip,
            subject=caller.subject,
            tier=tier_cfg.name,
            provider="unknown",
            model="unknown",
            status_code=403,
            decision="IP_BLOCKED",
            block_reason="ip_blocked",
            cache=cache_header,
            latency_ms=latency_ms,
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
            _publish_rejection(
                telemetry,
                request_id=request_id,
                run_id=run_id,
                client_ip=client_ip,
                subject=caller.subject,
                tier=tier_cfg.name,
                provider="unknown",
                model="unknown",
                status_code=503,
                decision="UPSTREAM_ERROR",
                block_reason="rate_limiter_unavailable",
                cache=cache_header,
                latency_ms=latency_ms,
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
            _publish_rejection(
                telemetry,
                request_id=request_id,
                run_id=run_id,
                client_ip=client_ip,
                subject=caller.subject,
                tier=tier_cfg.name,
                provider="unknown",
                model="unknown",
                status_code=429,
                decision="RATE_LIMITED",
                block_reason="rate_limit_exceeded",
                cache=cache_header,
                latency_ms=latency_ms,
            )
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
    provider = _select_provider(model, settings)
    tier_policy = TierPolicy(
        name=tier_cfg.name,
        rpm_limit=tier_cfg.rpm_limit,
        window_ms=tier_cfg.window_ms,
        budget_unit=tier_cfg.default_budget_unit,
        budget_limit=tier_cfg.default_budget_limit,
        allowed_models=tuple(tier_cfg.allowed_models),
        queue_weight=tier_cfg.queue_weight,
        max_queue_wait_ms=tier_cfg.max_queue_wait_ms,
        reservation_mode=tier_cfg.reservation_mode,
        fail_open_rate_limit=tier_cfg.fail_open_rate_limit,
    )
    if not check_model_allowed(model, tier_policy, tuple(caller.allowed_models)):
        latency_ms = (time.perf_counter_ns() - start_ns) / 1_000_000
        taurus_headers["X-Gateway-Latency-Ms"] = f"{latency_ms:.3f}"
        _publish_rejection(
            telemetry,
            request_id=request_id,
            run_id=run_id,
            client_ip=client_ip,
            subject=caller.subject,
            tier=tier_cfg.name,
            provider=provider.name,
            model=model,
            status_code=403,
            decision="UPSTREAM_ERROR",
            block_reason="model_not_allowed",
            cache=cache_header,
            latency_ms=latency_ms,
        )
        return openai_error_response(
            403,
            f"Model '{model}' is not permitted for this caller",
            "model_not_allowed",
            error_type="permission_error",
            headers=taurus_headers,
        )

    messages = body.get("messages") or []
    raw_in = count_raw_input_tokens(messages, model)
    reserved_tokens_for_telemetry = 0

    # 5. Agent run guard & loop breaker (when X-Taurus-Run-Id or metadata.run_id is present)
    if run_id is None:
        run_id = extract_run_id(dict(request.headers), body)
    if run_id is not None:
        est_out_for_run = resolve_max_output_tokens(
            body,
            model,
            pricing_table,
            fallback_cap=settings.default_max_output_tokens,
        )
        est_cost_for_run = compute_cost_usd_micro(
            pricing_table,
            model,
            input_tokens=raw_in,
            output_tokens=est_out_for_run,
        )
        fp = compute_request_fingerprint(body)
        try:
            guard_res = await agent_guard.check_and_enter(
                run_id=run_id,
                req_id=request_id,
                fingerprint=fp,
                est_tokens=raw_in + est_out_for_run,
                est_cost_micro=est_cost_for_run,
            )
        except RedisError:
            guard_res = None

        if guard_res is not None and not guard_res.allowed:
            latency_ms = (time.perf_counter_ns() - start_ns) / 1_000_000
            taurus_headers["X-Gateway-Latency-Ms"] = f"{latency_ms:.3f}"
            dec_type: DecisionType = (
                "LOOP_TRIPPED"
                if guard_res.error_code == "agent_loop_detected"
                else "RUN_BUDGET_DENIED"
            )
            _publish_rejection(
                telemetry,
                request_id=request_id,
                run_id=run_id,
                client_ip=client_ip,
                subject=caller.subject,
                tier=tier_cfg.name,
                provider=provider.name,
                model=model,
                status_code=guard_res.status_code,
                decision=dec_type,
                block_reason=guard_res.error_code,
                cache=cache_header,
                latency_ms=latency_ms,
            )
            return JSONResponse(
                status_code=guard_res.status_code,
                headers=taurus_headers,
                content={
                    "error": {
                        "message": guard_res.limit_tripped,
                        "type": "agent_guard_error",
                        "code": guard_res.error_code,
                        "run_id": run_id,
                        "breaker_state": guard_res.breaker_state,
                        "limit_tripped": guard_res.limit_tripped,
                        "reset_instructions": f"POST /admin/agent-runs/{run_id}/reset",
                    }
                },
            )

    # 6. Semantic cache lookup (only if eligible)
    bypass_cache = request.headers.get("x-taurus-cache", "").lower() == "bypass"
    cache_lookup: CacheLookupResult = await semantic_cache.lookup(
        tenant_id=caller.subject,
        model=model,
        body=body,
        bypass_header=bypass_cache,
    )
    if not cache_lookup.eligible:
        if semantic_cache.config.enabled or bypass_cache:
            taurus_headers["X-Taurus-Cache"] = "BYPASS"
            cache_header = "BYPASS"
    elif cache_lookup.hit and cache_lookup.response_json is not None:
        latency_ms = (time.perf_counter_ns() - start_ns) / 1_000_000
        taurus_headers["X-Taurus-Cache"] = "HIT"
        taurus_headers["X-Gateway-Latency-Ms"] = f"{latency_ms:.3f}"
        semantic_cache.maybe_schedule_shadow_eval(
            tenant_id=caller.subject,
            model=model,
            similarity=cache_lookup.similarity,
            cached_response=cache_lookup.response_json,
            body=body,
            provider=provider,
            upstream_client=upstream_client,
            req_id=request_id,
        )
        if telemetry is not None:
            telemetry.publish(
                TelemetryEvent(
                    timestamp=utc_iso_now(),
                    request_id=request_id,
                    run_id=run_id,
                    client_ip=client_ip,
                    subject=caller.subject,
                    tier=tier_cfg.name,
                    provider=provider.name,
                    model=model,
                    method="POST",
                    path="/v1/chat/completions",
                    status_code=200,
                    decision="CACHE_HIT",
                    cache="HIT",
                    gateway_latency_ms=round(latency_ms, 3),
                    total_latency_ms=round(latency_ms, 3),
                )
            )
        return JSONResponse(
            status_code=200,
            content=cache_lookup.response_json,
            headers=taurus_headers,
        )

    # 7. Budget RESERVE (fail-closed if Redis budget state unavailable)
    effective_budget_limit = (
        caller.budget_limit
        if caller.budget_limit is not None
        else tier_cfg.default_budget_limit
    )
    effective_budget_unit = caller.budget_unit or tier_cfg.default_budget_unit
    effective_period = caller.budget_period
    budget_ctx: StreamBudgetContext | None = None

    if effective_budget_limit is not None:
        input_est = estimate_input_tokens(
            messages,
            model,
            safety_margin=settings.input_safety_margin,
        )
        max_out = resolve_max_output_tokens(
            body,
            model,
            pricing_table,
            fallback_cap=settings.default_max_output_tokens,
        )
        if "max_tokens" not in body and "max_completion_tokens" not in body:
            body["max_tokens"] = max_out

        resv_mode = tier_cfg.reservation_mode
        reserved_out = compute_reservation_tokens(
            input_est_tokens=input_est,
            max_output_tokens=max_out,
            reservation_mode=resv_mode,
            incremental_chunk_tokens=settings.incremental_chunk_tokens,
        )

        reserved_tokens_for_telemetry = input_est + reserved_out
        reserve_amount = compute_budget_amount(
            unit=effective_budget_unit,
            pricing_table=pricing_table,
            model=model,
            input_tokens=input_est,
            output_tokens=reserved_out,
        )

        try:
            period_id = await budget_manager.current_period_id(effective_period)
            await budget_manager.ensure_limit(
                caller.subject, period_id, effective_budget_limit
            )
            resv = await budget_manager.reserve(
                subject=caller.subject,
                period_id=period_id,
                req_id=request_id,
                amount=reserve_amount,
                ttl_ms=settings.reservation_ttl_ms,
            )
        except RedisError:
            latency_ms = (time.perf_counter_ns() - start_ns) / 1_000_000
            taurus_headers["X-Gateway-Latency-Ms"] = f"{latency_ms:.3f}"
            _publish_rejection(
                telemetry,
                request_id=request_id,
                run_id=run_id,
                client_ip=client_ip,
                subject=caller.subject,
                tier=tier_cfg.name,
                provider=provider.name,
                model=model,
                status_code=503,
                decision="UPSTREAM_ERROR",
                block_reason="budget_store_unavailable",
                cache=cache_header,
                latency_ms=latency_ms,
            )
            return openai_error_response(
                503,
                "Budget enforcement unavailable (fail-closed policy)",
                "upstream_unavailable",
                error_type="server_error",
                headers=taurus_headers,
            )

        taurus_headers["X-Taurus-Budget-Remaining"] = str(resv.remaining)
        if not resv.allowed:
            latency_ms = (time.perf_counter_ns() - start_ns) / 1_000_000
            taurus_headers["X-Gateway-Latency-Ms"] = f"{latency_ms:.3f}"
            _publish_rejection(
                telemetry,
                request_id=request_id,
                run_id=run_id,
                client_ip=client_ip,
                subject=caller.subject,
                tier=tier_cfg.name,
                provider=provider.name,
                model=model,
                status_code=settings.budget_exceeded_status,
                decision="BUDGET_DENIED",
                block_reason="budget_exceeded",
                cache=cache_header,
                latency_ms=latency_ms,
            )
            return openai_error_response(
                settings.budget_exceeded_status,
                (
                    f"Budget exceeded for '{caller.subject}' "
                    f"(remaining={resv.remaining} {effective_budget_unit}, "
                    f"needed={reserve_amount})."
                ),
                "budget_exceeded",
                error_type="insufficient_quota",
                headers=taurus_headers,
            )

        budget_ctx = StreamBudgetContext(
            manager=budget_manager,
            subject=caller.subject,
            period_id=period_id,
            request_id=request_id,
            unit=effective_budget_unit,
            model=model,
            pricing_table=pricing_table,
            reservation_mode=resv_mode,
            input_est_tokens=input_est,
            raw_input_tokens=raw_in,
            max_output_tokens=max_out,
            reserved_output_tokens=reserved_out,
            reserved_amount=reserve_amount,
            chunk_tokens=settings.incremental_chunk_tokens,
            ttl_ms=settings.reservation_ttl_ms,
            remaining_after_reserve=resv.remaining,
        )

    # 8. Provider admission (WFQ + Redis provider capacity gate)
    est_total_tokens = raw_in + (
        budget_ctx.max_output_tokens
        if budget_ctx
        else settings.default_max_output_tokens
    )
    queue_wait_ms = 0.0
    try:
        adm = await fair_queue.admit(
            provider=provider.name,
            tier=tier_cfg.name,
            subject=caller.subject,
            req_id=request_id,
            weight=tier_cfg.queue_weight,
            max_queue_wait_ms=tier_cfg.max_queue_wait_ms,
            tokens_est=est_total_tokens,
        )
        queue_wait_ms = adm.queue_wait_ms
    except RedisError:
        adm = None

    if adm is not None and not adm.admitted:
        await _shielded_settle(budget_ctx, usage=None, failed_before_response=True)
        latency_ms = (time.perf_counter_ns() - start_ns) / 1_000_000
        taurus_headers["Retry-After"] = str(max(1, adm.retry_after_s))
        taurus_headers["X-Gateway-Latency-Ms"] = f"{latency_ms:.3f}"
        _publish_rejection(
            telemetry,
            request_id=request_id,
            run_id=run_id,
            client_ip=client_ip,
            subject=caller.subject,
            tier=tier_cfg.name,
            provider=provider.name,
            model=model,
            status_code=503,
            decision="QUEUE_SHED",
            block_reason="queue_timeout",
            cache=cache_header,
            latency_ms=latency_ms,
        )
        return openai_error_response(
            503,
            f"Provider queue saturated; shed after {adm.queue_wait_ms:.1f}ms",
            "queue_timeout",
            error_type="server_error",
            headers=taurus_headers,
        )

    stream = bool(body.get("stream", False))
    upstream_req = provider.build_request(
        body=body,
        incoming_headers=dict(request.headers),
        stream=stream,
    )

    telemetry_ctx = (
        RequestTelemetryContext(
            publisher=telemetry,
            pricing_table=pricing_table,
            request_id=request_id,
            run_id=run_id,
            client_ip=client_ip,
            subject=caller.subject,
            tier=tier_cfg.name,
            provider=provider.name,
            model=model,
            method="POST",
            path="/v1/chat/completions",
            cache=cache_header,
            gateway_start_ns=start_ns,
            raw_input_tokens=raw_in,
            reserved_tokens=reserved_tokens_for_telemetry,
            queue_wait_ms=queue_wait_ms,
            agent_guard=agent_guard,
        )
        if telemetry is not None
        else None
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
        budget_ctx=budget_ctx,
        telemetry_ctx=telemetry_ctx,
        provider_gate=provider_gate,
        gate_request_id=request_id,
        cache_manager=semantic_cache,
        cache_lookup=cache_lookup,
        cache_tenant_id=caller.subject,
    )
