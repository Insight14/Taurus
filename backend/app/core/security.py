"""Security helpers: trusted-proxy IP extraction and error formatting."""

from __future__ import annotations

import ipaddress

from fastapi import Request
from fastapi.responses import JSONResponse


def _is_trusted_ip(ip_str: str, trusted_proxies: list[str]) -> bool:
    if not ip_str:
        return False
    try:
        addr = ipaddress.ip_address(ip_str)
    except ValueError:
        return ip_str in trusted_proxies

    for entry in trusted_proxies:
        try:
            if "/" in entry:
                if addr in ipaddress.ip_network(entry, strict=False):
                    return True
            else:
                if addr == ipaddress.ip_address(entry):
                    return True
        except ValueError:
            if ip_str == entry:
                return True
    return False


def extract_client_ip(request: Request, trusted_proxies: list[str]) -> str:
    """Extract client IP, trusting X-Forwarded-For only from configured trusted proxies."""
    peer_host = request.client.host if request.client else "127.0.0.1"
    xff = request.headers.get("x-forwarded-for")
    if not xff or not _is_trusted_ip(peer_host, trusted_proxies):
        return peer_host

    # Walk right-to-left skipping trusted proxy hops; return the first untrusted IP.
    hops = [part.strip() for part in xff.split(",") if part.strip()]
    for hop in reversed(hops):
        if not _is_trusted_ip(hop, trusted_proxies):
            return hop
    return hops[0] if hops else peer_host


def openai_error_response(
    status_code: int,
    message: str,
    code: str,
    error_type: str = "invalid_request_error",
    headers: dict[str, str] | None = None,
) -> JSONResponse:
    """Build an OpenAI-formatted JSON error response."""
    return JSONResponse(
        status_code=status_code,
        headers=headers or {},
        content={
            "error": {
                "message": message,
                "type": error_type,
                "code": code,
            }
        },
    )
