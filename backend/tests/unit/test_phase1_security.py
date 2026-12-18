"""Unit tests for Phase 1 security helpers and hop-by-hop header stripping."""

from __future__ import annotations

from starlette.requests import Request

from app.core.security import extract_client_ip
from app.proxy.forwarder import strip_hop_by_hop_headers


def _make_request(peer_ip: str, headers: dict[str, str] | None = None) -> Request:
    raw_headers = [
        (k.lower().encode("latin-1"), v.encode("latin-1"))
        for k, v in (headers or {}).items()
    ]
    scope = {
        "type": "http",
        "method": "POST",
        "path": "/v1/chat/completions",
        "headers": raw_headers,
        "client": (peer_ip, 12345),
    }
    return Request(scope)


def test_untrusted_peer_cannot_spoof_xff() -> None:
    req = _make_request("203.0.113.50", {"X-Forwarded-For": "1.2.3.4"})
    assert extract_client_ip(req, ["127.0.0.1", "10.0.0.0/8"]) == "203.0.113.50"


def test_trusted_proxy_respects_xff_rightmost_untrusted() -> None:
    req = _make_request(
        "127.0.0.1",
        {"X-Forwarded-For": "198.51.100.22, 10.1.2.3"},
    )
    assert extract_client_ip(req, ["127.0.0.1", "10.0.0.0/8"]) == "198.51.100.22"


def test_strip_hop_by_hop_headers() -> None:
    headers = {
        "Connection": "keep-alive",
        "Transfer-Encoding": "chunked",
        "Content-Type": "application/json",
        "X-Custom": "keep-me",
        "Host": "internal:8000",
    }
    cleaned = strip_hop_by_hop_headers(headers)
    assert cleaned == {"Content-Type": "application/json", "X-Custom": "keep-me"}
