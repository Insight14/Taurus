"""Streaming HTTP forwarder with hop-by-hop stripping, budget metering, cutoff, and telemetry."""

from __future__ import annotations

import asyncio
import json
import time
import uuid
from collections.abc import AsyncIterator
from contextlib import suppress
from dataclasses import dataclass
from typing import Any

import anyio
import httpx
from fastapi import Request, Response
from fastapi.responses import JSONResponse, StreamingResponse

from app.core.agent_guard import AgentRunGuard
from app.core.budget import StreamBudgetContext, compute_incremental_delta_amount
from app.core.provider_gate import ProviderGate
from app.core.security import openai_error_response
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
    estimate_delta_tokens,
)
from app.providers.anthropic import AnthropicProvider
from app.providers.base import Provider, UpstreamRequest, UsageInfo

HOP_BY_HOP_HEADERS: frozenset[str] = frozenset(
    {
        "connection",
        "keep-alive",
        "proxy-authenticate",
        "proxy-authorization",
        "te",
        "trailers",
        "transfer-encoding",
        "upgrade",
        "host",
        "content-length",
    }
)


@dataclass
class RequestTelemetryContext:
    publisher: TelemetryPublisher
    pricing_table: PricingTable
    request_id: str
    run_id: str | None
    client_ip: str
    subject: str
    tier: str
    provider: str
    model: str
    method: str
    path: str
    cache: CacheDecision
    gateway_start_ns: int
    raw_input_tokens: int
    reserved_tokens: int = 0
    queue_wait_ms: float = 0.0
    gateway_latency_ms: float = 0.0
    upstream_ttfb_ms: float = 0.0
    agent_guard: AgentRunGuard | None = None


def strip_hop_by_hop_headers(headers: dict[str, str]) -> dict[str, str]:
    """Return a copy of headers excluding RFC 7230 hop-by-hop headers."""
    return {k: v for k, v in headers.items() if k.lower() not in HOP_BY_HOP_HEADERS}


def _merge_response_headers(
    upstream_headers: dict[str, str],
    taurus_headers: dict[str, str],
) -> dict[str, str]:
    """Strip hop-by-hop headers and overwrite any case-variant header set by Taurus."""
    override_lower = {k.lower() for k in taurus_headers}
    merged = {
        k: v
        for k, v in strip_hop_by_hop_headers(upstream_headers).items()
        if k.lower() not in override_lower
    }
    merged.update(taurus_headers)
    return merged


async def _shielded_gate_release(
    gate: ProviderGate | None,
    provider_name: str,
    req_id: str | None,
    *,
    status_code: int | None = None,
) -> None:
    if gate is None or req_id is None:
        return
    with anyio.CancelScope(shield=True), suppress(Exception):
        await gate.release(provider_name, req_id=req_id)
        if status_code == 429:
            await gate.on_provider_429(provider_name)
        elif status_code is not None and status_code < 400:
            await gate.on_provider_success(provider_name)


async def _shielded_settle(
    ctx: StreamBudgetContext | None,
    *,
    usage: UsageInfo | None,
    failed_before_response: bool = False,
    fallback_output_text: str = "",
) -> None:
    """Run _settle_budget shielded from both AnyIO CancelScope and asyncio cancellation."""
    if ctx is None or ctx.reconciled:
        return
    with anyio.CancelScope(shield=True):
        await asyncio.shield(
            _settle_budget(
                ctx,
                usage=usage,
                failed_before_response=failed_before_response,
                fallback_output_text=fallback_output_text,
            )
        )


async def _settle_budget(
    ctx: StreamBudgetContext | None,
    *,
    usage: UsageInfo | None,
    failed_before_response: bool = False,
    fallback_output_text: str = "",
) -> None:
    """Idempotently settle budget reservation (always invoked inside shield)."""
    if ctx is None or ctx.reconciled:
        return
    ctx.reconciled = True

    if failed_before_response:
        actual_amount = 0
    elif ctx.terminated_mid_stream or usage is None:
        out_t = ctx.emitted_output_tokens
        if out_t == 0 and fallback_output_text:
            out_t = estimate_delta_tokens(fallback_output_text, ctx.model)
        in_t = ctx.input_est_tokens
        ctx.final_usage_in = in_t
        ctx.final_usage_out = out_t
        actual_amount = compute_budget_amount(
            unit=ctx.unit,
            pricing_table=ctx.pricing_table,
            model=ctx.model,
            input_tokens=in_t,
            output_tokens=out_t,
        )
    else:
        in_t = usage.input_tokens if usage.input_tokens > 0 else ctx.input_est_tokens
        out_t = max(usage.output_tokens, ctx.emitted_output_tokens)
        cached_t = usage.cached_input_tokens
        ctx.final_usage_in = in_t
        ctx.final_usage_out = out_t
        ctx.final_usage_cached = cached_t
        actual_amount = compute_budget_amount(
            unit=ctx.unit,
            pricing_table=ctx.pricing_table,
            model=ctx.model,
            input_tokens=in_t,
            output_tokens=out_t,
            cached_input_tokens=cached_t,
        )

    ctx.actual_cost_amount = actual_amount
    ctx.reconcile_result = await ctx.manager.reconcile(
        subject=ctx.subject,
        period_id=ctx.period_id,
        req_id=ctx.request_id,
        actual_amount=actual_amount,
    )


def _compute_usage_and_cost(
    tctx: RequestTelemetryContext | None,
    budget_ctx: StreamBudgetContext | None,
    *,
    status_code: int,
    usage: UsageInfo | None,
    emitted_out: int,
) -> tuple[int, int, int, int]:
    if tctx is None:
        return (0, 0, 0, 0)
    if budget_ctx is not None and (
        budget_ctx.final_usage_in > 0 or budget_ctx.final_usage_out > 0
    ):
        in_t = budget_ctx.final_usage_in
        out_t = budget_ctx.final_usage_out
        cached_t = budget_ctx.final_usage_cached
    elif usage is not None:
        in_t = usage.input_tokens if usage.input_tokens > 0 else tctx.raw_input_tokens
        out_t = max(usage.output_tokens, emitted_out)
        cached_t = usage.cached_input_tokens
    else:
        in_t = tctx.raw_input_tokens if status_code < 400 else 0
        out_t = emitted_out
        cached_t = 0

    cost_micro = (
        compute_cost_usd_micro(
            tctx.pricing_table,
            tctx.model,
            input_tokens=in_t,
            output_tokens=out_t,
            cached_input_tokens=cached_t,
        )
        if (in_t > 0 or out_t > 0)
        else 0
    )
    return (in_t, out_t, cached_t, cost_micro)


async def _shielded_run_settle(
    tctx: RequestTelemetryContext | None,
    budget_ctx: StreamBudgetContext | None,
    *,
    status_code: int,
    usage: UsageInfo | None,
    emitted_out: int,
) -> None:
    if (
        tctx is None
        or tctx.agent_guard is None
        or not tctx.run_id
        or status_code >= 400
    ):
        return
    in_t, out_t, _, cost_micro = _compute_usage_and_cost(
        tctx,
        budget_ctx,
        status_code=status_code,
        usage=usage,
        emitted_out=emitted_out,
    )
    with anyio.CancelScope(shield=True), suppress(Exception):
        await tctx.agent_guard.settle_run(
            run_id=tctx.run_id,
            req_id=tctx.request_id,
            actual_tokens=in_t + out_t,
            actual_cost_micro=cost_micro,
        )


def _emit_forward_telemetry(
    tctx: RequestTelemetryContext | None,
    budget_ctx: StreamBudgetContext | None,
    *,
    status_code: int,
    usage: UsageInfo | None,
    emitted_out: int,
    decision: DecisionType,
    block_reason: str | None = None,
) -> None:
    if tctx is None:
        return
    total_ms = (time.perf_counter_ns() - tctx.gateway_start_ns) / 1_000_000
    in_t, out_t, _, cost_micro = _compute_usage_and_cost(
        tctx,
        budget_ctx,
        status_code=status_code,
        usage=usage,
        emitted_out=emitted_out,
    )

    tctx.publisher.publish(
        TelemetryEvent(
            timestamp=utc_iso_now(),
            request_id=tctx.request_id,
            run_id=tctx.run_id,
            client_ip=tctx.client_ip,
            subject=tctx.subject,
            tier=tctx.tier,
            provider=tctx.provider,
            model=tctx.model,
            method=tctx.method,
            path=tctx.path,
            status_code=status_code,
            decision=decision,
            block_reason=block_reason,
            cache=tctx.cache,
            input_tokens=in_t,
            output_tokens=out_t,
            reserved_tokens=tctx.reserved_tokens,
            cost_usd_micro=cost_micro,
            stream_terminated=bool(budget_ctx and budget_ctx.terminated_mid_stream),
            queue_wait_ms=round(tctx.queue_wait_ms, 3),
            gateway_latency_ms=round(tctx.gateway_latency_ms, 3),
            upstream_ttfb_ms=round(tctx.upstream_ttfb_ms, 3),
            total_latency_ms=round(total_ms, 3),
        )
    )


def _extract_openai_delta_text(data: dict[str, Any]) -> str:
    choices = data.get("choices")
    if not isinstance(choices, list) or not choices:
        return ""
    first = choices[0]
    if not isinstance(first, dict):
        return ""
    delta = first.get("delta")
    if not isinstance(delta, dict):
        return ""
    content = delta.get("content")
    return str(content) if isinstance(content, str) else ""


def _terminal_budget_sse_chunks() -> list[bytes]:
    err_payload = {
        "error": {
            "message": "Stream terminated: budget exceeded mid-stream",
            "type": "insufficient_quota",
            "code": "stream_terminated_budget",
        }
    }
    return [
        f"data: {json.dumps(err_payload)}\n\n".encode(),
        b"data: [DONE]\n\n",
    ]


async def _check_and_extend_budget(
    ctx: StreamBudgetContext | None,
    delta_tokens: int,
) -> bool:
    """Return True if stream may continue, False if budget cutoff triggered."""
    if ctx is None:
        return True

    if await ctx.manager.is_limit_zero(ctx.subject, ctx.period_id):
        ctx.terminated_mid_stream = True
        return False

    projected_out = ctx.emitted_output_tokens + delta_tokens
    if (
        ctx.reservation_mode == "incremental"
        and projected_out > ctx.reserved_output_tokens
    ):
        if ctx.reserved_output_tokens >= ctx.max_output_tokens:
            ctx.terminated_mid_stream = True
            return False
        new_reserved_out = min(
            ctx.max_output_tokens,
            max(projected_out, ctx.reserved_output_tokens + ctx.chunk_tokens),
        )
        extra_amount = compute_incremental_delta_amount(
            ctx=ctx,
            new_reserved_output_tokens=new_reserved_out,
        )
        if extra_amount > 0:
            ext = await ctx.manager.extend(
                subject=ctx.subject,
                period_id=ctx.period_id,
                req_id=ctx.request_id,
                extra_amount=extra_amount,
                ttl_ms=ctx.ttl_ms,
            )
            if not ext.allowed:
                ctx.terminated_mid_stream = True
                return False
            ctx.reserved_amount += extra_amount
            ctx.remaining_after_reserve = ext.remaining
        ctx.reserved_output_tokens = new_reserved_out

    return True


async def forward_upstream(
    *,
    request: Request,
    upstream_client: httpx.AsyncClient,
    upstream_req: UpstreamRequest,
    stream: bool,
    taurus_headers: dict[str, str],
    gateway_start_ns: int,
    provider: Provider | None = None,
    requested_model: str = "gpt-4o-mini",
    budget_ctx: StreamBudgetContext | None = None,
    telemetry_ctx: RequestTelemetryContext | None = None,
    provider_gate: ProviderGate | None = None,
    gate_request_id: str | None = None,
    cache_manager: SemanticCacheManager | None = None,
    cache_lookup: CacheLookupResult | None = None,
    cache_tenant_id: str = "",
) -> Response:
    """Forward request to upstream LLM, streaming without buffering on SSE."""
    provider_name = provider.name if provider is not None else "openai"
    clean_headers = strip_hop_by_hop_headers(upstream_req.headers)
    req = upstream_client.build_request(
        method=upstream_req.method,
        url=upstream_req.url,
        headers=clean_headers,
        json=upstream_req.json_body,
    )

    if not stream:
        usage: UsageInfo | None = None
        failed = True
        fallback_text = ""
        emitted_out = 0
        resp_status = 502
        decision: DecisionType = "UPSTREAM_ERROR"
        block_reason: str | None = None
        try:
            gateway_latency_ms = (time.perf_counter_ns() - gateway_start_ns) / 1_000_000
            taurus_headers["X-Gateway-Latency-Ms"] = f"{gateway_latency_ms:.3f}"
            if telemetry_ctx is not None:
                telemetry_ctx.gateway_latency_ms = gateway_latency_ms
            send_start_ns = time.perf_counter_ns()
            resp = await upstream_client.send(req)
            if telemetry_ctx is not None:
                telemetry_ctx.upstream_ttfb_ms = (
                    time.perf_counter_ns() - send_start_ns
                ) / 1_000_000
            resp_status = resp.status_code
        except httpx.TimeoutException:
            await _shielded_gate_release(
                provider_gate, provider_name, gate_request_id, status_code=504
            )
            await _shielded_settle(budget_ctx, usage=None, failed_before_response=True)
            _emit_forward_telemetry(
                telemetry_ctx,
                budget_ctx,
                status_code=504,
                usage=None,
                emitted_out=0,
                decision="UPSTREAM_ERROR",
                block_reason="upstream_timeout",
            )
            return openai_error_response(
                504,
                "Upstream request timed out",
                "upstream_unavailable",
                error_type="server_error",
                headers=taurus_headers,
            )
        except Exception as exc:
            await _shielded_gate_release(
                provider_gate, provider_name, gate_request_id, status_code=502
            )
            await _shielded_settle(budget_ctx, usage=None, failed_before_response=True)
            _emit_forward_telemetry(
                telemetry_ctx,
                budget_ctx,
                status_code=502,
                usage=None,
                emitted_out=0,
                decision="UPSTREAM_ERROR",
                block_reason="upstream_connection_error",
            )
            return openai_error_response(
                502,
                f"Upstream connection error: {exc}",
                "upstream_unavailable",
                error_type="server_error",
                headers=taurus_headers,
            )

        try:
            out_headers = _merge_response_headers(dict(resp.headers), taurus_headers)
            try:
                body_json = resp.json()
                if resp.status_code < 400 and isinstance(body_json, dict):
                    failed = False
                    decision = "ALLOWED"
                    if provider is not None:
                        usage = provider.extract_usage_from_json(body_json)
                    if isinstance(provider, AnthropicProvider):
                        body_json = provider.translate_json_to_openai(
                            body_json, requested_model
                        )
                    choices = body_json.get("choices") or []
                    if choices and isinstance(choices[0], dict):
                        msg = choices[0].get("message") or {}
                        fallback_text = str(msg.get("content") or "")
                        if fallback_text:
                            emitted_out = estimate_delta_tokens(
                                fallback_text, requested_model
                            )
                            if budget_ctx is not None:
                                budget_ctx.emitted_output_tokens = emitted_out
                    if (
                        cache_manager is not None
                        and cache_lookup is not None
                        and cache_lookup.eligible
                        and cache_lookup.embedding is not None
                    ):
                        with suppress(Exception):
                            await cache_manager.store(
                                tenant_id=cache_tenant_id,
                                model=requested_model,
                                namespace=cache_lookup.namespace,
                                prompt_text=cache_lookup.prompt_text,
                                embedding=cache_lookup.embedding,
                                response_json=body_json,
                            )
                else:
                    block_reason = f"upstream_status_{resp.status_code}"
                return JSONResponse(
                    status_code=resp.status_code,
                    content=body_json,
                    headers=out_headers,
                )
            except ValueError:
                failed = resp.status_code >= 400
                if not failed:
                    decision = "ALLOWED"
                return Response(
                    content=resp.content,
                    status_code=resp.status_code,
                    headers=out_headers,
                    media_type=resp.headers.get("content-type", "application/json"),
                )
        finally:
            await _shielded_gate_release(
                provider_gate, provider_name, gate_request_id, status_code=resp_status
            )
            await _shielded_settle(
                budget_ctx,
                usage=usage,
                failed_before_response=failed,
                fallback_output_text=fallback_text,
            )
            await _shielded_run_settle(
                telemetry_ctx,
                budget_ctx,
                status_code=resp_status,
                usage=usage,
                emitted_out=emitted_out,
            )
            _emit_forward_telemetry(
                telemetry_ctx,
                budget_ctx,
                status_code=resp_status,
                usage=usage,
                emitted_out=emitted_out,
                decision=decision,
                block_reason=block_reason,
            )

    # Streaming path: open upstream stream without buffering body.
    send_start_ns = time.perf_counter_ns()
    try:
        gateway_latency_ms = (time.perf_counter_ns() - gateway_start_ns) / 1_000_000
        taurus_headers["X-Gateway-Latency-Ms"] = f"{gateway_latency_ms:.3f}"
        if telemetry_ctx is not None:
            telemetry_ctx.gateway_latency_ms = gateway_latency_ms
        upstream_resp = await upstream_client.send(req, stream=True)
        if telemetry_ctx is not None:
            telemetry_ctx.upstream_ttfb_ms = (
                time.perf_counter_ns() - send_start_ns
            ) / 1_000_000
    except httpx.TimeoutException:
        await _shielded_gate_release(
            provider_gate, provider_name, gate_request_id, status_code=504
        )
        await _shielded_settle(budget_ctx, usage=None, failed_before_response=True)
        _emit_forward_telemetry(
            telemetry_ctx,
            budget_ctx,
            status_code=504,
            usage=None,
            emitted_out=0,
            decision="UPSTREAM_ERROR",
            block_reason="upstream_timeout",
        )
        return openai_error_response(
            504,
            "Upstream stream timed out",
            "upstream_unavailable",
            error_type="server_error",
            headers=taurus_headers,
        )
    except Exception as exc:
        await _shielded_gate_release(
            provider_gate, provider_name, gate_request_id, status_code=502
        )
        await _shielded_settle(budget_ctx, usage=None, failed_before_response=True)
        _emit_forward_telemetry(
            telemetry_ctx,
            budget_ctx,
            status_code=502,
            usage=None,
            emitted_out=0,
            decision="UPSTREAM_ERROR",
            block_reason="upstream_connection_error",
        )
        return openai_error_response(
            502,
            f"Upstream connection error: {exc}",
            "upstream_unavailable",
            error_type="server_error",
            headers=taurus_headers,
        )

    if upstream_resp.status_code >= 400:
        try:
            raw_err = await upstream_resp.aread()
        finally:
            await upstream_resp.aclose()
            await _shielded_gate_release(
                provider_gate,
                provider_name,
                gate_request_id,
                status_code=upstream_resp.status_code,
            )
            await _shielded_settle(budget_ctx, usage=None, failed_before_response=True)
            _emit_forward_telemetry(
                telemetry_ctx,
                budget_ctx,
                status_code=upstream_resp.status_code,
                usage=None,
                emitted_out=0,
                decision="UPSTREAM_ERROR",
                block_reason=f"upstream_status_{upstream_resp.status_code}",
            )
        out_headers = _merge_response_headers(
            dict(upstream_resp.headers), taurus_headers
        )
        return Response(
            content=raw_err,
            status_code=upstream_resp.status_code,
            headers=out_headers,
            media_type=upstream_resp.headers.get("content-type", "application/json"),
        )

    out_headers = _merge_response_headers(dict(upstream_resp.headers), taurus_headers)
    out_headers["Cache-Control"] = "no-cache"

    if isinstance(provider, AnthropicProvider):
        req_id = f"chatcmpl-{uuid.uuid4().hex[:12]}"
        input_tokens_acc = [0]

        async def translated_anthropic_stream() -> AsyncIterator[bytes]:
            observed_usage: UsageInfo | None = None
            observed_out_tokens = 0
            emitted_tokens = 0
            try:
                async for line in upstream_resp.aiter_lines():
                    if await request.is_disconnected():
                        break
                    if not line.startswith("data: "):
                        continue
                    raw_data = line[6:].strip()
                    if not raw_data:
                        continue
                    try:
                        parsed = json.loads(raw_data)
                    except json.JSONDecodeError:
                        continue

                    u = provider.extract_usage_from_sse_event(parsed)
                    if u is not None:
                        if u.input_tokens > 0:
                            input_tokens_acc[0] = u.input_tokens
                        if u.output_tokens > 0:
                            observed_out_tokens = u.output_tokens
                        observed_usage = UsageInfo(
                            input_tokens=input_tokens_acc[0],
                            output_tokens=observed_out_tokens,
                            cached_input_tokens=u.cached_input_tokens,
                        )

                    ev_type = parsed.get("type")
                    if ev_type == "content_block_delta":
                        text = str((parsed.get("delta") or {}).get("text", ""))
                        delta_toks = estimate_delta_tokens(text, requested_model)
                        if not await _check_and_extend_budget(budget_ctx, delta_toks):
                            await upstream_resp.aclose()
                            for err_chunk in _terminal_budget_sse_chunks():
                                yield err_chunk
                            break
                        emitted_tokens += delta_toks
                        if budget_ctx is not None:
                            budget_ctx.emitted_output_tokens += delta_toks

                    for out_chunk in provider.translate_sse_line_to_openai(
                        parsed,
                        model=requested_model,
                        req_id=req_id,
                        input_tokens_acc=input_tokens_acc,
                    ):
                        yield out_chunk
            except (asyncio.CancelledError, GeneratorExit):
                raise
            except Exception:
                pass
            finally:
                with suppress(Exception):
                    await upstream_resp.aclose()
                await _shielded_gate_release(
                    provider_gate,
                    provider_name,
                    gate_request_id,
                    status_code=upstream_resp.status_code,
                )
                await _shielded_settle(budget_ctx, usage=observed_usage)
                await _shielded_run_settle(
                    telemetry_ctx,
                    budget_ctx,
                    status_code=upstream_resp.status_code,
                    usage=observed_usage,
                    emitted_out=emitted_tokens,
                )
                final_dec: DecisionType = (
                    "TERMINATED_BUDGET"
                    if (budget_ctx and budget_ctx.terminated_mid_stream)
                    else "ALLOWED"
                )
                _emit_forward_telemetry(
                    telemetry_ctx,
                    budget_ctx,
                    status_code=upstream_resp.status_code,
                    usage=observed_usage,
                    emitted_out=emitted_tokens,
                    decision=final_dec,
                    block_reason=(
                        "stream_terminated_budget"
                        if final_dec == "TERMINATED_BUDGET"
                        else None
                    ),
                )

        return StreamingResponse(
            translated_anthropic_stream(),
            status_code=upstream_resp.status_code,
            headers=out_headers,
            media_type="text/event-stream",
        )

    async def openai_sse_stream() -> AsyncIterator[bytes]:
        observed_usage: UsageInfo | None = None
        emitted_tokens = 0
        try:
            async for line in upstream_resp.aiter_lines():
                if await request.is_disconnected():
                    break
                if line.startswith("data: "):
                    raw_data = line[6:].strip()
                    if raw_data and raw_data != "[DONE]":
                        try:
                            parsed = json.loads(raw_data)
                        except json.JSONDecodeError:
                            parsed = None
                        if isinstance(parsed, dict):
                            if provider is not None:
                                u = provider.extract_usage_from_sse_event(parsed)
                                if u is not None:
                                    observed_usage = u
                            delta_text = _extract_openai_delta_text(parsed)
                            if delta_text:
                                delta_toks = estimate_delta_tokens(
                                    delta_text, requested_model
                                )
                                if not await _check_and_extend_budget(
                                    budget_ctx, delta_toks
                                ):
                                    await upstream_resp.aclose()
                                    for err_chunk in _terminal_budget_sse_chunks():
                                        yield err_chunk
                                    break
                                emitted_tokens += delta_toks
                                if budget_ctx is not None:
                                    budget_ctx.emitted_output_tokens += delta_toks
                yield (line + "\n").encode("utf-8")
        except (asyncio.CancelledError, GeneratorExit):
            raise
        except Exception:
            pass
        finally:
            with suppress(Exception):
                await upstream_resp.aclose()
            await _shielded_gate_release(
                provider_gate,
                provider_name,
                gate_request_id,
                status_code=upstream_resp.status_code,
            )
            await _shielded_settle(budget_ctx, usage=observed_usage)
            await _shielded_run_settle(
                telemetry_ctx,
                budget_ctx,
                status_code=upstream_resp.status_code,
                usage=observed_usage,
                emitted_out=emitted_tokens,
            )
            final_dec: DecisionType = (
                "TERMINATED_BUDGET"
                if (budget_ctx and budget_ctx.terminated_mid_stream)
                else "ALLOWED"
            )
            _emit_forward_telemetry(
                telemetry_ctx,
                budget_ctx,
                status_code=upstream_resp.status_code,
                usage=observed_usage,
                emitted_out=emitted_tokens,
                decision=final_dec,
                block_reason=(
                    "stream_terminated_budget"
                    if final_dec == "TERMINATED_BUDGET"
                    else None
                ),
            )

    return StreamingResponse(
        openai_sse_stream(),
        status_code=upstream_resp.status_code,
        headers=out_headers,
        media_type=upstream_resp.headers.get("content-type", "text/event-stream"),
    )
