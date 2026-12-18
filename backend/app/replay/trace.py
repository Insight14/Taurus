"""Trace schema, redaction hook, and non-blocking JSONL trace recorder."""

from __future__ import annotations

import asyncio
import hashlib
from collections.abc import Callable
from contextlib import suppress
from pathlib import Path
from typing import Any

from pydantic import BaseModel


class TraceRecord(BaseModel):
    """Compact privacy-safe JSONL trace record (no raw prompt text by default)."""

    ts_ms: int
    key_id_hash: str
    tier: str
    model: str
    input_tokens: int
    output_tokens: int
    max_output_tokens: int = 1024
    ttfb_ms: float = 0.0
    total_ms: float = 0.0
    cache_decision: str = "MISS"
    embedding_ref: str | None = None
    run_id: str | None = None
    status: int = 200
    fingerprint: str | None = None
    cache_eligible: bool = False
    cache_similarity: float = 0.0
    temperature: float = 0.0


def hash_subject(subject: str) -> str:
    """One-way hash for subject/key IDs in traces."""
    if subject.startswith("sha256:"):
        return subject
    digest = hashlib.sha256(subject.encode("utf-8")).hexdigest()[:16]
    return f"sha256:{digest}"


def redact_trace_record(
    raw: dict[str, Any],
    *,
    extra_hook: Callable[[dict[str, Any]], dict[str, Any]] | None = None,
) -> TraceRecord:
    """Strip any raw prompt/response fields and hash caller identifier."""
    cleaned = {
        k: v
        for k, v in raw.items()
        if k not in {"prompt", "messages", "response", "content", "authorization"}
    }
    if "key_id_hash" in cleaned:
        cleaned["key_id_hash"] = hash_subject(str(cleaned["key_id_hash"]))
    elif "subject" in cleaned:
        cleaned["key_id_hash"] = hash_subject(str(cleaned.pop("subject")))
    if extra_hook is not None:
        cleaned = extra_hook(cleaned)
    return TraceRecord.model_validate(cleaned)


def parse_trace_jsonl(text: str) -> list[TraceRecord]:
    """Parse JSONL text into sorted TraceRecord objects."""
    records: list[TraceRecord] = []
    for line in text.splitlines():
        stripped = line.strip()
        if not stripped:
            continue
        records.append(TraceRecord.model_validate_json(stripped))
    records.sort(key=lambda r: r.ts_ms)
    return records


class TraceRecorder:
    """Bounded async JSONL trace recorder (never blocks the gateway request path)."""

    def __init__(
        self, path: Path | str, *, enabled: bool = False, max_queue: int = 4096
    ) -> None:
        self._path = Path(path)
        self._enabled = enabled
        self._queue: asyncio.Queue[str] = asyncio.Queue(maxsize=max_queue)
        self._task: asyncio.Task[None] | None = None
        self.dropped_count = 0

    def start(self) -> None:
        if self._enabled and self._task is None:
            self._path.parent.mkdir(parents=True, exist_ok=True)
            self._task = asyncio.create_task(self._writer_loop())

    async def stop(self) -> None:
        if self._task is not None:
            await self._flush()
            self._task.cancel()
            with suppress(asyncio.CancelledError):
                await self._task
            self._task = None

    def record(self, rec: TraceRecord) -> None:
        if not self._enabled:
            return
        try:
            self._queue.put_nowait(rec.model_dump_json())
        except asyncio.QueueFull:
            self.dropped_count += 1

    async def _writer_loop(self) -> None:
        while True:
            await asyncio.sleep(0.25)
            await self._flush()

    async def _flush(self) -> None:
        if self._queue.empty():
            return
        lines: list[str] = []
        while not self._queue.empty() and len(lines) < 500:
            lines.append(self._queue.get_nowait())
        if lines:
            with self._path.open("a", encoding="utf-8") as fh:
                fh.write("\n".join(lines) + "\n")
