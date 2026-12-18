"""Anthropic Messages provider adapter implementing the Provider protocol."""

from __future__ import annotations

import json
import time
import uuid
from typing import Any

from app.providers.base import UpstreamRequest, UsageInfo
from app.providers.openai_compat import MOCK_PASSTHROUGH_HEADERS


class AnthropicProvider:
    """Adapter translating OpenAI chat completions calls to Anthropic `/v1/messages`."""

    name = "anthropic"

    def __init__(self, base_url: str, api_key: str) -> None:
        self._base_url = base_url.rstrip("/")
        self._api_key = api_key

    def build_request(
        self,
        body: dict[str, Any],
        incoming_headers: dict[str, str],
        *,
        stream: bool,
    ) -> UpstreamRequest:
        messages_in = body.get("messages") or []
        system_parts: list[str] = []
        converted_messages: list[dict[str, Any]] = []
        for msg in messages_in:
            if not isinstance(msg, dict):
                continue
            role = str(msg.get("role", "user"))
            content = msg.get("content", "")
            if role == "system":
                system_parts.append(str(content))
            else:
                mapped_role = "assistant" if role == "assistant" else "user"
                converted_messages.append({"role": mapped_role, "content": content})

        max_tokens = body.get("max_tokens") or body.get("max_completion_tokens") or 1024
        payload: dict[str, Any] = {
            "model": body.get("model", "claude-3-5-sonnet-20241022"),
            "messages": converted_messages or [{"role": "user", "content": ""}],
            "max_tokens": int(max_tokens),
            "stream": stream,
        }
        if system_parts:
            payload["system"] = "\n".join(system_parts)
        if "temperature" in body:
            payload["temperature"] = body["temperature"]

        headers: dict[str, str] = {
            "x-api-key": self._api_key,
            "anthropic-version": "2023-06-01",
            "Content-Type": "application/json",
        }
        lower_in = {k.lower(): v for k, v in incoming_headers.items()}
        for h in MOCK_PASSTHROUGH_HEADERS:
            if h in lower_in:
                headers[h] = lower_in[h]

        return UpstreamRequest(
            method="POST",
            url=f"{self._base_url}/v1/messages",
            headers=headers,
            json_body=payload,
        )

    def extract_usage_from_json(self, payload: dict[str, Any]) -> UsageInfo | None:
        usage = payload.get("usage")
        if not isinstance(usage, dict):
            return None
        inp = usage.get("input_tokens")
        out = usage.get("output_tokens")
        if inp is None or out is None:
            return None
        cached = int(usage.get("cache_read_input_tokens", 0))
        return UsageInfo(
            input_tokens=int(inp), output_tokens=int(out), cached_input_tokens=cached
        )

    def extract_usage_from_sse_event(self, data: dict[str, Any]) -> UsageInfo | None:
        ev_type = data.get("type")
        if ev_type == "message_start":
            msg = data.get("message") or {}
            usage = msg.get("usage") or {}
            if "input_tokens" in usage:
                return UsageInfo(
                    input_tokens=int(usage.get("input_tokens", 0)),
                    output_tokens=int(usage.get("output_tokens", 0)),
                    cached_input_tokens=int(usage.get("cache_read_input_tokens", 0)),
                )
        elif ev_type == "message_delta":
            usage = data.get("usage") or {}
            if "output_tokens" in usage:
                return UsageInfo(
                    input_tokens=0,
                    output_tokens=int(usage.get("output_tokens", 0)),
                )
        return None

    def translate_json_to_openai(
        self, payload: dict[str, Any], model: str
    ) -> dict[str, Any]:
        """Convert an Anthropic Messages JSON response into an OpenAI chat.completion object."""
        blocks = payload.get("content") or []
        text = "".join(
            str(b.get("text", ""))
            for b in blocks
            if isinstance(b, dict) and b.get("type") == "text"
        )
        usage = self.extract_usage_from_json(payload)
        out: dict[str, Any] = {
            "id": str(payload.get("id") or f"chatcmpl-{uuid.uuid4().hex[:12]}"),
            "object": "chat.completion",
            "created": int(time.time()),
            "model": str(payload.get("model") or model),
            "choices": [
                {
                    "index": 0,
                    "message": {"role": "assistant", "content": text},
                    "finish_reason": "stop",
                }
            ],
        }
        if usage is not None:
            out["usage"] = {
                "prompt_tokens": usage.input_tokens,
                "completion_tokens": usage.output_tokens,
                "total_tokens": usage.input_tokens + usage.output_tokens,
            }
        return out

    def translate_sse_line_to_openai(
        self,
        data: dict[str, Any],
        *,
        model: str,
        req_id: str,
        input_tokens_acc: list[int],
    ) -> list[bytes]:
        """Translate a parsed Anthropic SSE JSON payload into OpenAI SSE chunk bytes."""
        ev_type = data.get("type")
        created = int(time.time())
        out_chunks: list[bytes] = []

        if ev_type == "message_start":
            u = self.extract_usage_from_sse_event(data)
            if u is not None:
                input_tokens_acc[0] = u.input_tokens
        elif ev_type == "content_block_delta":
            delta = data.get("delta") or {}
            text = delta.get("text", "")
            if text:
                chunk = {
                    "id": req_id,
                    "object": "chat.completion.chunk",
                    "created": created,
                    "model": model,
                    "choices": [
                        {"index": 0, "delta": {"content": text}, "finish_reason": None}
                    ],
                }
                out_chunks.append(f"data: {json.dumps(chunk)}\n\n".encode())
        elif ev_type == "message_delta":
            final_chunk = {
                "id": req_id,
                "object": "chat.completion.chunk",
                "created": created,
                "model": model,
                "choices": [{"index": 0, "delta": {}, "finish_reason": "stop"}],
            }
            out_chunks.append(f"data: {json.dumps(final_chunk)}\n\n".encode())
            u = self.extract_usage_from_sse_event(data)
            if u is not None:
                usage_chunk = {
                    "id": req_id,
                    "object": "chat.completion.chunk",
                    "created": created,
                    "model": model,
                    "choices": [],
                    "usage": {
                        "prompt_tokens": input_tokens_acc[0],
                        "completion_tokens": u.output_tokens,
                        "total_tokens": input_tokens_acc[0] + u.output_tokens,
                    },
                }
                out_chunks.append(f"data: {json.dumps(usage_chunk)}\n\n".encode())
        elif ev_type == "message_stop":
            out_chunks.append(b"data: [DONE]\n\n")

        return out_chunks
