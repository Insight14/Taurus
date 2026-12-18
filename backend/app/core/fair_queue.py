"""Weighted Fair Queuing (WFQ) admission controller and load shedder."""

from __future__ import annotations

import asyncio
import heapq
import time
from collections import deque
from contextlib import suppress
from dataclasses import dataclass, field

from app.core.provider_gate import ProviderGate
from app.replay.report import jains_fairness_index, percentile


@dataclass(order=True)
class _QueueItem:
    virtual_finish: float
    seq: int
    tier: str = field(compare=False)
    subject: str = field(compare=False)
    req_id: str = field(compare=False)
    tokens_est: int = field(compare=False)
    event: asyncio.Event = field(compare=False)
    cancelled: bool = field(default=False, compare=False)


@dataclass(frozen=True, slots=True)
class QueueAdmissionResult:
    admitted: bool
    queue_wait_ms: float
    retry_after_s: int = 0


class FairQueueCoordinator:
    """Per-instance WFQ scheduler coordinating with Redis ProviderGate."""

    def __init__(self, provider_gate: ProviderGate) -> None:
        self._gate = provider_gate
        self._queues: dict[str, list[_QueueItem]] = {}
        self._lock = asyncio.Lock()
        self._virtual_clock: dict[str, float] = {}
        self._tier_last_finish: dict[str, dict[str, float]] = {}
        self._seq = 0
        self._dispatch_tasks: dict[str, asyncio.Task[None]] = {}

        # Observability metrics
        self._tier_weights: dict[str, int] = {
            "enterprise": 8,
            "pro": 4,
            "free": 2,
            "anonymous": 1,
        }
        self._depth_by_tier: dict[str, int] = {}
        self._admitted_by_tier: dict[str, int] = {}
        self._shed_by_tier: dict[str, int] = {}
        self._waits_ms: deque[float] = deque(maxlen=1000)

    async def stop(self) -> None:
        for task in list(self._dispatch_tasks.values()):
            task.cancel()
            with suppress(asyncio.CancelledError):
                await task
        self._dispatch_tasks.clear()

    def _ensure_dispatcher(self, provider: str) -> None:
        t = self._dispatch_tasks.get(provider)
        if t is None or t.done():
            self._dispatch_tasks[provider] = asyncio.create_task(
                self._dispatch_loop(provider)
            )

    async def _dispatch_loop(self, provider: str) -> None:
        while True:
            async with self._lock:
                heap = self._queues.get(provider)
                if not heap:
                    return
                # Drop cancelled items at head
                while heap and heap[0].cancelled:
                    heapq.heappop(heap)
                if not heap:
                    return
                head = heap[0]

            acq = await self._gate.try_acquire(
                provider,
                req_id=head.req_id,
                tokens_est=head.tokens_est,
            )
            if acq.admitted:
                async with self._lock:
                    if heap and heap[0] is head:
                        heapq.heappop(heap)
                    self._virtual_clock[provider] = max(
                        self._virtual_clock.get(provider, 0.0),
                        head.virtual_finish,
                    )
                head.event.set()
            else:
                sleep_s = min(0.05, max(0.005, acq.retry_wait_ms / 1000.0))
                await asyncio.sleep(sleep_s)

    async def admit(
        self,
        *,
        provider: str,
        tier: str,
        subject: str,
        req_id: str,
        weight: int,
        max_queue_wait_ms: int,
        tokens_est: int,
    ) -> QueueAdmissionResult:
        """Attempt immediate admission, else enter WFQ up to max_queue_wait_ms."""
        self._tier_weights[tier] = max(1, weight)
        start_ns = time.perf_counter_ns()

        # Fast path: only bypass queue if no waiters are already ahead for this provider
        has_backlog = bool(self._queues.get(provider))
        if not has_backlog:
            acq = await self._gate.try_acquire(
                provider,
                req_id=req_id,
                tokens_est=tokens_est,
            )
            if acq.admitted:
                self._admitted_by_tier[tier] = self._admitted_by_tier.get(tier, 0) + 1
                return QueueAdmissionResult(admitted=True, queue_wait_ms=0.0)

            # Projected wait check before enqueueing if queue backlog would clearly exceed cap
            if acq.retry_wait_ms > max_queue_wait_ms and weight <= 1:
                self._shed_by_tier[tier] = self._shed_by_tier.get(tier, 0) + 1
                return QueueAdmissionResult(
                    admitted=False,
                    queue_wait_ms=0.0,
                    retry_after_s=max(1, (acq.retry_wait_ms + 999) // 1000),
                )

        ev = asyncio.Event()
        async with self._lock:
            self._seq += 1
            v_clock = self._virtual_clock.get(provider, 0.0)
            tier_finishes = self._tier_last_finish.setdefault(provider, {})
            v_start = max(v_clock, tier_finishes.get(tier, 0.0))
            v_finish = v_start + (1.0 / max(1, weight))
            tier_finishes[tier] = v_finish

            item = _QueueItem(
                virtual_finish=v_finish,
                seq=self._seq,
                tier=tier,
                subject=subject,
                req_id=req_id,
                tokens_est=tokens_est,
                event=ev,
            )
            heap = self._queues.setdefault(provider, [])
            heapq.heappush(heap, item)
            self._depth_by_tier[tier] = self._depth_by_tier.get(tier, 0) + 1
            self._ensure_dispatcher(provider)

        try:
            await asyncio.wait_for(ev.wait(), timeout=max_queue_wait_ms / 1000.0)
            wait_ms = (time.perf_counter_ns() - start_ns) / 1_000_000
            self._admitted_by_tier[tier] = self._admitted_by_tier.get(tier, 0) + 1
            self._waits_ms.append(wait_ms)
            return QueueAdmissionResult(admitted=True, queue_wait_ms=wait_ms)
        except TimeoutError:
            item.cancelled = True
            wait_ms = (time.perf_counter_ns() - start_ns) / 1_000_000
            self._shed_by_tier[tier] = self._shed_by_tier.get(tier, 0) + 1
            self._waits_ms.append(wait_ms)
            return QueueAdmissionResult(
                admitted=False,
                queue_wait_ms=wait_ms,
                retry_after_s=1,
            )
        finally:
            async with self._lock:
                self._depth_by_tier[tier] = max(0, self._depth_by_tier.get(tier, 1) - 1)

    async def get_stats(self) -> dict[str, object]:
        tiers = sorted(
            set(self._admitted_by_tier.keys())
            | set(self._shed_by_tier.keys())
            | set(self._depth_by_tier.keys())
            | set(self._tier_weights.keys())
        )
        norm_throughputs = [
            self._admitted_by_tier.get(t, 0) / max(1, self._tier_weights.get(t, 1))
            for t in tiers
            if (self._admitted_by_tier.get(t, 0) + self._shed_by_tier.get(t, 0)) > 0
        ]
        waits = list(self._waits_ms)
        openai_gate = await self._gate.get_status("openai")
        anthropic_gate = await self._gate.get_status("anthropic")
        return {
            "jains_fairness_index": jains_fairness_index(norm_throughputs),
            "queue_wait_p50_ms": percentile(waits, 50),
            "queue_wait_p95_ms": percentile(waits, 95),
            "per_tier": {
                t: {
                    "weight": self._tier_weights.get(t, 1),
                    "queue_depth": self._depth_by_tier.get(t, 0),
                    "admitted": self._admitted_by_tier.get(t, 0),
                    "shed": self._shed_by_tier.get(t, 0),
                }
                for t in tiers
            },
            "provider_gates": {
                "openai": openai_gate,
                "anthropic": anthropic_gate,
            },
        }
