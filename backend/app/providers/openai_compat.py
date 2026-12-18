"""OpenAI-compatible upstream provider adapter."""

from __future__ import annotations

from typing import Any

from app.providers.base import UpstreamRequest, UsageInfo

MOCK_PASSTHROUGH_HEADERS = (
    "x-mock-tokens",
    "x-mock-delay-ms",
    "x-mock-ttfb-ms",
    "x-mock-status",
    "x-mock-retry-after",
    "x-mock-disconnect-after",
    "x-mock-usage-mode",
    "x-mock-prompt-tokens",
    "x-mock-completion-tokens",
    "x-mock-deterministic",
)


class OpenAICompatProvider:
    """Adapter for OpenAI-compatible `/v1/chat/completions` endpoints."""

    name = "openai"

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
        payload = dict(body)
        if stream:
            stream_opts = dict(payload.get("stream_options") or {})
            stream_opts["include_usage"] = True
            payload["stream_options"] = stream_opts

        headers: dict[str, str] = {
            "Authorization": f"Bearer {self._api_key}",
            "Content-Type": "application/json",
        }
        lower_in = {k.lower(): v for k, v in incoming_headers.items()}
        for h in MOCK_PASSTHROUGH_HEADERS:
            if h in lower_in:
                headers[h] = lower_in[h]

        return UpstreamRequest(
            method="POST",
            url=f"{self._base_url}/v1/chat/completions",
            headers=headers,
            json_body=payload,
        )

    def extract_usage_from_json(self, payload: dict[str, Any]) -> UsageInfo | None:
        usage = payload.get("usage")
        if not isinstance(usage, dict):
            return None
        prompt_tokens = usage.get("prompt_tokens")
        completion_tokens = usage.get("completion_tokens")
        if prompt_tokens is None or completion_tokens is None:
            return None
        details = usage.get("prompt_tokens_details") or {}
        cached = (
            int(details.get("cached_tokens", 0)) if isinstance(details, dict) else 0
        )
        return UsageInfo(
            input_tokens=int(prompt_tokens),
            output_tokens=int(completion_tokens),
            cached_input_tokens=cached,
        )

    def extract_usage_from_sse_event(self, data: dict[str, Any]) -> UsageInfo | None:
        return self.extract_usage_from_json(data)
