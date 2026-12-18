"""Deterministic OpenAI- and Anthropic-shaped mock LLM server for testing and benchmarks."""

from __future__ import annotations

import asyncio
import hashlib
import json
import os
import time
import uuid
from collections import deque
from collections.abc import AsyncIterator
from dataclasses import dataclass

from fastapi import FastAPI, Request, Response
from fastapi.responses import JSONResponse, StreamingResponse
from pydantic import BaseModel


@dataclass
class MockBehavior:
    tokens: int = 16
    delay_ms: float = 0.0
    ttfb_ms: float = 0.0
    status_code: int = 200
    retry_after: int = 1
    disconnect_after: int | None = None
    usage_mode: str = "normal"  # normal | missing | wrong
    prompt_tokens: int | None = None
    completion_tokens: int | None = None
    deterministic: bool = False


class RateLimitConfig(BaseModel):
    rps_limit: int = 0  # 0 = disabled


class MockRateLimiter:
    """Simple sliding-window per-second limiter to simulate provider 429s."""

    def __init__(self, rps_limit: int = 0) -> None:
        self.rps_limit = rps_limit
        self._timestamps: deque[float] = deque()
        self._lock = asyncio.Lock()

    async def allow(self) -> tuple[bool, int]:
        if self.rps_limit <= 0:
            return True, self.rps_limit
        now = time.monotonic()
        async with self._lock:
            while self._timestamps and now - self._timestamps[0] >= 1.0:
                self._timestamps.popleft()
            if len(self._timestamps) >= self.rps_limit:
                return False, 0
            self._timestamps.append(now)
            return True, self.rps_limit - len(self._timestamps)


app = FastAPI(title="Taurus Mock LLM", version="0.1.0")
_limiter = MockRateLimiter(rps_limit=int(os.environ.get("MOCK_RPS_LIMIT", "0")))
_stats: dict[str, int] = {
    "active_streams": 0,
    "completed_streams": 0,
    "cancelled_streams": 0,
}


def _parse_int(val: str | None, default: int) -> int:
    if val is None or val == "":
        return default
    return int(val)


def _parse_float(val: str | None, default: float) -> float:
    if val is None or val == "":
        return default
    return float(val)


def _extract_behavior(request: Request) -> MockBehavior:
    q = request.query_params
    h = request.headers
    disconnect_raw = q.get("disconnect_after") or h.get("x-mock-disconnect-after")
    prompt_tok_raw = q.get("prompt_tokens") or h.get("x-mock-prompt-tokens")
    comp_tok_raw = q.get("completion_tokens") or h.get("x-mock-completion-tokens")
    det_raw = q.get("deterministic") or h.get("x-mock-deterministic") or "false"

    return MockBehavior(
        tokens=_parse_int(q.get("tokens") or h.get("x-mock-tokens"), 16),
        delay_ms=_parse_float(q.get("delay_ms") or h.get("x-mock-delay-ms"), 0.0),
        ttfb_ms=_parse_float(q.get("ttfb_ms") or h.get("x-mock-ttfb-ms"), 0.0),
        status_code=_parse_int(q.get("status") or h.get("x-mock-status"), 200),
        retry_after=_parse_int(q.get("retry_after") or h.get("x-mock-retry-after"), 1),
        disconnect_after=int(disconnect_raw) if disconnect_raw else None,
        usage_mode=(
            q.get("usage_mode") or h.get("x-mock-usage-mode") or "normal"
        ).lower(),
        prompt_tokens=int(prompt_tok_raw) if prompt_tok_raw else None,
        completion_tokens=int(comp_tok_raw) if comp_tok_raw else None,
        deterministic=det_raw.lower() in {"1", "true", "yes"},
    )


def _estimate_prompt_tokens(body: dict[str, object]) -> int:
    raw = json.dumps(body.get("messages", []), sort_keys=True)
    return max(1, len(raw) // 4)


def _build_tokens(behavior: MockBehavior, body: dict[str, object]) -> list[str]:
    if behavior.deterministic:
        digest = hashlib.sha256(
            json.dumps(body.get("messages", []), sort_keys=True).encode("utf-8")
        ).hexdigest()[:8]
        return [
            f"det-{digest}-{i}" if i == 0 else f" tok{i}"
            for i in range(behavior.tokens)
        ]
    return [f"tok{i}" if i == 0 else f" tok{i}" for i in range(behavior.tokens)]


def _compute_usage(
    behavior: MockBehavior, body: dict[str, object], emitted: int
) -> dict[str, int] | None:
    if behavior.usage_mode == "missing":
        return None
    prompt_t = (
        behavior.prompt_tokens
        if behavior.prompt_tokens is not None
        else _estimate_prompt_tokens(body)
    )
    comp_t = (
        behavior.completion_tokens
        if behavior.completion_tokens is not None
        else emitted
    )
    if behavior.usage_mode == "wrong":
        comp_t = max(1, comp_t // 4)
    return {
        "prompt_tokens": prompt_t,
        "completion_tokens": comp_t,
        "total_tokens": prompt_t + comp_t,
    }


@app.get("/healthz")
async def healthz() -> dict[str, str]:
    return {"status": "ok"}


@app.get("/admin/config")
async def get_config() -> dict[str, int]:
    return {"rps_limit": _limiter.rps_limit}


@app.post("/admin/config")
async def set_config(cfg: RateLimitConfig) -> dict[str, int]:
    _limiter.rps_limit = cfg.rps_limit
    return {"rps_limit": _limiter.rps_limit}


@app.get("/admin/stats")
async def get_stats() -> dict[str, int]:
    return dict(_stats)


@app.post("/admin/stats/reset")
async def reset_stats() -> dict[str, int]:
    _stats["active_streams"] = 0
    _stats["completed_streams"] = 0
    _stats["cancelled_streams"] = 0
    return dict(_stats)


@app.post("/v1/chat/completions")
async def openai_chat_completions(request: Request) -> Response:
    allowed, remaining = await _limiter.allow()
    if not allowed:
        return JSONResponse(
            status_code=429,
            headers={"Retry-After": "1", "X-RateLimit-Remaining": "0"},
            content={
                "error": {
                    "message": "Mock upstream rate limit",
                    "type": "rate_limit_error",
                    "code": "rate_limit_exceeded",
                }
            },
        )

    behavior = _extract_behavior(request)
    if behavior.ttfb_ms > 0:
        await asyncio.sleep(behavior.ttfb_ms / 1000.0)

    if behavior.status_code != 200:
        headers: dict[str, str] = {}
        if behavior.status_code == 429:
            headers["Retry-After"] = str(behavior.retry_after)
        return JSONResponse(
            status_code=behavior.status_code,
            headers=headers,
            content={
                "error": {
                    "message": f"Injected mock error {behavior.status_code}",
                    "type": "upstream_error",
                    "code": f"mock_{behavior.status_code}",
                }
            },
        )

    body = await request.json()
    model = str(body.get("model", "gpt-4o-mini"))
    stream = bool(body.get("stream", False))
    include_usage = bool((body.get("stream_options") or {}).get("include_usage", False))
    tokens = _build_tokens(behavior, body)
    req_id = f"chatcmpl-{uuid.uuid4().hex[:12]}"
    created = int(time.time())

    if not stream:
        usage = _compute_usage(behavior, body, len(tokens))
        payload: dict[str, object] = {
            "id": req_id,
            "object": "chat.completion",
            "created": created,
            "model": model,
            "choices": [
                {
                    "index": 0,
                    "message": {"role": "assistant", "content": "".join(tokens)},
                    "finish_reason": "stop",
                }
            ],
        }
        if usage is not None:
            payload["usage"] = usage
        return JSONResponse(
            content=payload,
            headers={"X-RateLimit-Remaining": str(remaining)},
        )

    async def event_stream() -> AsyncIterator[bytes]:
        emitted = 0
        completed = False
        _stats["active_streams"] += 1
        try:
            for idx, tok in enumerate(tokens):
                if (
                    behavior.disconnect_after is not None
                    and idx >= behavior.disconnect_after
                ):
                    raise ConnectionResetError(
                        "Simulated mid-stream upstream disconnect"
                    )
                if behavior.delay_ms > 0:
                    await asyncio.sleep(behavior.delay_ms / 1000.0)
                chunk = {
                    "id": req_id,
                    "object": "chat.completion.chunk",
                    "created": created,
                    "model": model,
                    "choices": [
                        {"index": 0, "delta": {"content": tok}, "finish_reason": None}
                    ],
                }
                emitted += 1
                yield f"data: {json.dumps(chunk)}\n\n".encode("utf-8")

            final_chunk = {
                "id": req_id,
                "object": "chat.completion.chunk",
                "created": created,
                "model": model,
                "choices": [{"index": 0, "delta": {}, "finish_reason": "stop"}],
            }
            yield f"data: {json.dumps(final_chunk)}\n\n".encode("utf-8")

            if include_usage:
                usage = _compute_usage(behavior, body, emitted)
                if usage is not None:
                    usage_chunk = {
                        "id": req_id,
                        "object": "chat.completion.chunk",
                        "created": created,
                        "model": model,
                        "choices": [],
                        "usage": usage,
                    }
                    yield f"data: {json.dumps(usage_chunk)}\n\n".encode("utf-8")

            yield b"data: [DONE]\n\n"
            completed = True
            _stats["completed_streams"] += 1
        finally:
            _stats["active_streams"] -= 1
            if not completed:
                _stats["cancelled_streams"] += 1

    return StreamingResponse(
        event_stream(),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-RateLimit-Remaining": str(remaining)},
    )


@app.post("/v1/messages")
async def anthropic_messages(request: Request) -> Response:
    allowed, remaining = await _limiter.allow()
    if not allowed:
        return JSONResponse(
            status_code=429,
            headers={"Retry-After": "1", "X-RateLimit-Remaining": "0"},
            content={
                "type": "error",
                "error": {
                    "type": "rate_limit_error",
                    "message": "Mock Anthropic rate limit",
                },
            },
        )

    behavior = _extract_behavior(request)
    if behavior.ttfb_ms > 0:
        await asyncio.sleep(behavior.ttfb_ms / 1000.0)

    if behavior.status_code != 200:
        headers = (
            {"Retry-After": str(behavior.retry_after)}
            if behavior.status_code == 429
            else {}
        )
        return JSONResponse(
            status_code=behavior.status_code,
            headers=headers,
            content={
                "type": "error",
                "error": {
                    "type": "api_error",
                    "message": f"Injected error {behavior.status_code}",
                },
            },
        )

    body = await request.json()
    model = str(body.get("model", "claude-3-5-sonnet-20241022"))
    stream = bool(body.get("stream", False))
    tokens = _build_tokens(behavior, body)
    msg_id = f"msg_{uuid.uuid4().hex[:12]}"
    prompt_t = (
        behavior.prompt_tokens
        if behavior.prompt_tokens is not None
        else _estimate_prompt_tokens(body)
    )

    if not stream:
        usage = _compute_usage(behavior, body, len(tokens))
        payload: dict[str, object] = {
            "id": msg_id,
            "type": "message",
            "role": "assistant",
            "model": model,
            "content": [{"type": "text", "text": "".join(tokens)}],
            "stop_reason": "end_turn",
        }
        if usage is not None:
            payload["usage"] = {
                "input_tokens": usage["prompt_tokens"],
                "output_tokens": usage["completion_tokens"],
            }
        return JSONResponse(
            content=payload, headers={"X-RateLimit-Remaining": str(remaining)}
        )

    async def anthropic_stream() -> AsyncIterator[bytes]:
        start_event = {
            "type": "message_start",
            "message": {
                "id": msg_id,
                "type": "message",
                "role": "assistant",
                "model": model,
                "content": [],
                "usage": (
                    {"input_tokens": prompt_t, "output_tokens": 0}
                    if behavior.usage_mode != "missing"
                    else {}
                ),
            },
        }
        yield f"event: message_start\ndata: {json.dumps(start_event)}\n\n".encode(
            "utf-8"
        )
        yield f"event: content_block_start\ndata: {json.dumps({'type': 'content_block_start', 'index': 0, 'content_block': {'type': 'text', 'text': ''}})}\n\n".encode(
            "utf-8"
        )

        emitted = 0
        for idx, tok in enumerate(tokens):
            if (
                behavior.disconnect_after is not None
                and idx >= behavior.disconnect_after
            ):
                raise ConnectionResetError("Simulated mid-stream upstream disconnect")
            if behavior.delay_ms > 0:
                await asyncio.sleep(behavior.delay_ms / 1000.0)
            delta_ev = {
                "type": "content_block_delta",
                "index": 0,
                "delta": {"type": "text_delta", "text": tok},
            }
            emitted += 1
            yield f"event: content_block_delta\ndata: {json.dumps(delta_ev)}\n\n".encode(
                "utf-8"
            )

        yield f"event: content_block_stop\ndata: {json.dumps({'type': 'content_block_stop', 'index': 0})}\n\n".encode(
            "utf-8"
        )
        usage = _compute_usage(behavior, body, emitted)
        msg_delta: dict[str, object] = {
            "type": "message_delta",
            "delta": {"stop_reason": "end_turn"},
        }
        if usage is not None:
            msg_delta["usage"] = {"output_tokens": usage["completion_tokens"]}
        yield f"event: message_delta\ndata: {json.dumps(msg_delta)}\n\n".encode("utf-8")
        yield f"event: message_stop\ndata: {json.dumps({'type': 'message_stop'})}\n\n".encode(
            "utf-8"
        )

    return StreamingResponse(
        anthropic_stream(),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-RateLimit-Remaining": str(remaining)},
    )
