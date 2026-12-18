"""Provider adapter protocol and shared types."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Protocol


@dataclass(frozen=True, slots=True)
class UpstreamRequest:
    """Normalized upstream HTTP request built by a provider adapter."""

    method: str
    url: str
    headers: dict[str, str]
    json_body: dict[str, Any]


@dataclass(frozen=True, slots=True)
class UsageInfo:
    """Token usage extracted from provider response or stream."""

    input_tokens: int
    output_tokens: int
    cached_input_tokens: int = 0


class Provider(Protocol):
    """Protocol implemented by all LLM provider adapters."""

    name: str

    def build_request(
        self,
        body: dict[str, Any],
        incoming_headers: dict[str, str],
        *,
        stream: bool,
    ) -> UpstreamRequest: ...

    def extract_usage_from_json(self, payload: dict[str, Any]) -> UsageInfo | None: ...

    def extract_usage_from_sse_event(
        self, data: dict[str, Any]
    ) -> UsageInfo | None: ...
