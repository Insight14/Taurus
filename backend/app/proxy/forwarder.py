"""Streaming HTTP forwarder with hop-by-hop stripping and client disconnect cancellation."""

from __future__ import annotations

import asyncio
import time
from collections.abc import AsyncIterator

import httpx
from fastapi import Request, Response
from fastapi.responses import JSONResponse, StreamingResponse

from app.core.security import openai_error_response
from app.providers.base import UpstreamRequest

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


async def forward_upstream(
    *,
    request: Request,
    upstream_client: httpx.AsyncClient,
    upstream_req: UpstreamRequest,
    stream: bool,
    taurus_headers: dict[str, str],
    gateway_start_ns: int,
) -> Response:
    """Forward request to upstream LLM, streaming without buffering on SSE."""
    clean_headers = strip_hop_by_hop_headers(upstream_req.headers)
    req = upstream_client.build_request(
        method=upstream_req.method,
        url=upstream_req.url,
        headers=clean_headers,
        json=upstream_req.json_body,
    )

    if not stream:
        try:
            gateway_latency_ms = (time.perf_counter_ns() - gateway_start_ns) / 1_000_000
            taurus_headers["X-Gateway-Latency-Ms"] = f"{gateway_latency_ms:.3f}"
            resp = await upstream_client.send(req)
        except httpx.TimeoutException:
            return openai_error_response(
                504,
                "Upstream request timed out",
                "upstream_unavailable",
                error_type="server_error",
                headers=taurus_headers,
            )
        except httpx.HTTPError as exc:
            return openai_error_response(
                502,
                f"Upstream connection error: {exc}",
                "upstream_unavailable",
                error_type="server_error",
                headers=taurus_headers,
            )

        out_headers = _merge_response_headers(dict(resp.headers), taurus_headers)
        try:
            body_json = resp.json()
            return JSONResponse(
                status_code=resp.status_code,
                content=body_json,
                headers=out_headers,
            )
        except ValueError:
            return Response(
                content=resp.content,
                status_code=resp.status_code,
                headers=out_headers,
                media_type=resp.headers.get("content-type", "application/json"),
            )

    # Streaming path: open upstream stream without buffering body.
    try:
        gateway_latency_ms = (time.perf_counter_ns() - gateway_start_ns) / 1_000_000
        taurus_headers["X-Gateway-Latency-Ms"] = f"{gateway_latency_ms:.3f}"
        upstream_resp = await upstream_client.send(req, stream=True)
    except httpx.TimeoutException:
        return openai_error_response(
            504,
            "Upstream stream timed out",
            "upstream_unavailable",
            error_type="server_error",
            headers=taurus_headers,
        )
    except httpx.HTTPError as exc:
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

    async def stream_bytes() -> AsyncIterator[bytes]:
        try:
            async for chunk in upstream_resp.aiter_raw():
                if await request.is_disconnected():
                    break
                if chunk:
                    yield chunk
        except (asyncio.CancelledError, GeneratorExit):
            raise
        finally:
            await upstream_resp.aclose()

    return StreamingResponse(
        stream_bytes(),
        status_code=upstream_resp.status_code,
        headers=out_headers,
        media_type=upstream_resp.headers.get("content-type", "text/event-stream"),
    )
