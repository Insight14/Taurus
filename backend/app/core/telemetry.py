"""Telemetry schema, Redis Pub/Sub publisher, bounded audit batcher, Prometheus & OTel."""

from __future__ import annotations

import asyncio
from contextlib import suppress
from datetime import UTC, datetime
from typing import Literal

from opentelemetry import trace
from opentelemetry.sdk.trace import TracerProvider
from prometheus_client import Counter, Histogram
from pydantic import BaseModel
from redis.asyncio import Redis
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.models.db_models import AuditLogDB
from app.replay.trace import TraceRecorder, hash_subject, redact_trace_record

TELEMETRY_CHANNEL = "taurus:telemetry"

DecisionType = Literal[
    "ALLOWED",
    "RATE_LIMITED",
    "BUDGET_DENIED",
    "CACHE_HIT",
    "QUEUE_SHED",
    "LOOP_TRIPPED",
    "RUN_BUDGET_DENIED",
    "TERMINATED_BUDGET",
    "UPSTREAM_ERROR",
    "IP_BLOCKED",
]

CacheDecision = Literal["HIT", "MISS", "BYPASS"]

REQUESTS_TOTAL = Counter(
    "taurus_requests_total",
    "Total gateway requests by decision and tier",
    ["decision", "tier", "model"],
)
COST_MICRO_TOTAL = Counter(
    "taurus_cost_usd_micro_total",
    "Total settled cost in micro-USD",
    ["tier", "model"],
)
GATEWAY_LATENCY_MS = Histogram(
    "taurus_gateway_latency_ms",
    "Gateway overhead latency in milliseconds",
    buckets=(0.5, 1.0, 2.0, 5.0, 10.0, 25.0, 50.0, 100.0, 250.0),
)
AUDIT_DROPPED_TOTAL = Counter(
    "taurus_audit_dropped_total",
    "Number of audit log entries dropped due to bounded buffer overflow",
)
WS_DROPPED_TOTAL = Counter(
    "taurus_ws_dropped_total",
    "Number of WebSocket telemetry events dropped for slow clients",
)


def init_tracer() -> trace.Tracer:
    """Initialize OpenTelemetry TracerProvider safely (idempotent)."""
    provider = trace.get_tracer_provider()
    if not isinstance(provider, TracerProvider):
        trace.set_tracer_provider(TracerProvider())
    return trace.get_tracer("taurus-shield")


class TelemetryEvent(BaseModel):
    timestamp: str
    request_id: str
    run_id: str | None = None
    client_ip: str
    subject: str
    tier: str
    provider: str
    model: str
    method: str
    path: str
    status_code: int
    decision: DecisionType
    block_reason: str | None = None
    cache: CacheDecision = "MISS"
    input_tokens: int = 0
    output_tokens: int = 0
    reserved_tokens: int = 0
    cost_usd_micro: int = 0
    stream_terminated: bool = False
    queue_wait_ms: float = 0.0
    gateway_latency_ms: float = 0.0
    upstream_ttfb_ms: float = 0.0
    total_latency_ms: float = 0.0


def utc_iso_now() -> str:
    return datetime.now(UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z")


class TelemetryPublisher:
    """Non-blocking telemetry publisher to Redis Pub/Sub and batched Postgres audit sink."""

    def __init__(
        self,
        *,
        redis: Redis,
        session_factory: async_sessionmaker[AsyncSession] | None = None,
        trace_recorder: TraceRecorder | None = None,
        audit_queue_size: int = 2048,
    ) -> None:
        self._redis = redis
        self._session_factory = session_factory
        self._trace_recorder = trace_recorder
        self._audit_queue: asyncio.Queue[AuditLogDB] = asyncio.Queue(
            maxsize=audit_queue_size
        )
        self._flush_task: asyncio.Task[None] | None = None
        self._pending_tasks: set[asyncio.Task[None]] = set()
        self.dropped_audit_count = 0

    def start(self) -> None:
        if self._session_factory is not None and self._flush_task is None:
            self._flush_task = asyncio.create_task(self._audit_flush_loop())

    async def stop(self) -> None:
        if self._flush_task is not None:
            self._flush_task.cancel()
            with suppress(asyncio.CancelledError):
                await self._flush_task
            self._flush_task = None
        for t in list(self._pending_tasks):
            t.cancel()
        self._pending_tasks.clear()

    def publish(self, event: TelemetryEvent) -> None:
        """Record metrics, enqueue bounded audit row, and fire-and-forget Redis publish."""
        REQUESTS_TOTAL.labels(
            decision=event.decision,
            tier=event.tier,
            model=event.model,
        ).inc()
        if event.cost_usd_micro > 0:
            COST_MICRO_TOTAL.labels(tier=event.tier, model=event.model).inc(
                event.cost_usd_micro
            )
        GATEWAY_LATENCY_MS.observe(max(0.0, event.gateway_latency_ms))

        # Bounded non-blocking audit enqueue
        if self._session_factory is not None:
            row = AuditLogDB(
                request_id=event.request_id,
                subject=event.subject,
                tier=event.tier,
                model=event.model,
                status_code=event.status_code,
                decision=event.decision,
                cost_usd_micro=event.cost_usd_micro,
            )
            try:
                self._audit_queue.put_nowait(row)
            except asyncio.QueueFull:
                self.dropped_audit_count += 1
                AUDIT_DROPPED_TOTAL.inc()

        payload = event.model_dump_json()
        task = asyncio.create_task(self._publish_redis(payload))
        self._pending_tasks.add(task)
        task.add_done_callback(self._pending_tasks.discard)

        if self._trace_recorder is not None:
            rec = redact_trace_record(
                {
                    "ts_ms": int(datetime.now(UTC).timestamp() * 1000),
                    "key_id_hash": hash_subject(event.subject),
                    "tier": event.tier,
                    "model": event.model,
                    "input_tokens": event.input_tokens,
                    "output_tokens": event.output_tokens,
                    "ttfb_ms": event.upstream_ttfb_ms,
                    "total_ms": event.total_latency_ms,
                    "cache_decision": event.cache,
                    "run_id": event.run_id,
                    "status": event.status_code,
                }
            )
            self._trace_recorder.record(rec)

    async def _publish_redis(self, payload: str) -> None:
        with suppress(Exception):
            await self._redis.publish(TELEMETRY_CHANNEL, payload)

    async def _audit_flush_loop(self) -> None:
        while True:
            await asyncio.sleep(0.5)
            await self._flush_batch()

    async def _flush_batch(self) -> None:
        if self._session_factory is None or self._audit_queue.empty():
            return
        batch: list[AuditLogDB] = []
        while not self._audit_queue.empty() and len(batch) < 100:
            batch.append(self._audit_queue.get_nowait())
        if not batch:
            return
        with suppress(Exception):
            async with self._session_factory() as session:
                session.add_all(batch)
                await session.commit()
