"""pgvector semantic cache with tenant isolation, shadow evaluation, and safety calibration."""

from __future__ import annotations

import asyncio
import hashlib
import json
import math
import random
import re
from contextlib import suppress
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any, Protocol

import httpx
from pydantic import BaseModel, Field
from sqlalchemy import asc, delete, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.config import Settings
from app.core.budget import BudgetManager
from app.core.tokens import PricingTable, compute_cost_usd_micro, count_raw_input_tokens
from app.models.db_models import CacheShadowSampleDB, SemanticCacheEntryDB
from app.providers.base import Provider

SHADOW_BUDGET_SUBJECT = "__taurus_shadow__"


class EmbeddingProvider(Protocol):
    """Protocol for text embedding generators."""

    dim: int

    def embed(self, text: str) -> list[float]: ...


class DeterministicHashEmbedder:
    """Reproducible bag-of-ngrams L2-normalized embedder for deterministic tests & local mode."""

    def __init__(self, dim: int = 64) -> None:
        self.dim = dim

    def embed(self, text: str) -> list[float]:
        vec = [0.0] * self.dim
        norm_text = " ".join(text.lower().strip().split())
        tokens = re.findall(r"[a-z0-9]+", norm_text)
        features: list[str] = list(tokens)
        for tok in tokens:
            if len(tok) >= 3:
                for i in range(len(tok) - 2):
                    features.append(tok[i : i + 3])
        if not features:
            vec[0] = 1.0
            return vec

        for feat in features:
            digest = hashlib.sha256(feat.encode("utf-8")).digest()
            idx = int.from_bytes(digest[:2], "big") % self.dim
            sign = 1.0 if (digest[2] & 1) == 0 else -1.0
            vec[idx] += sign

        norm = math.sqrt(sum(v * v for v in vec))
        if norm <= 0:
            vec[0] = 1.0
            return vec
        return [round(v / norm, 6) for v in vec]


def cosine_similarity(a: list[float], b: list[float]) -> float:
    if not a or not b or len(a) != len(b):
        return 0.0
    dot = sum(x * y for x, y in zip(a, b, strict=True))
    na = math.sqrt(sum(x * x for x in a))
    nb = math.sqrt(sum(y * y for y in b))
    if na <= 0 or nb <= 0:
        return 0.0
    return max(-1.0, min(1.0, dot / (na * nb)))


class SemanticCacheConfig(BaseModel):
    enabled: bool = False
    similarity_threshold: float = Field(default=0.92, ge=0.0, le=1.0)
    max_temperature: float = Field(default=0.3, ge=0.0, le=2.0)
    allow_streaming: bool = False
    ttl_seconds: int = Field(default=3600, ge=1)
    max_entries_per_tenant: int = Field(default=500, ge=1)
    shadow_sample_rate: float = Field(default=0.05, ge=0.0, le=1.0)
    shadow_budget_cap_usd_micro: int = Field(default=1_000_000, ge=0)
    shadow_agreement_threshold: float = Field(default=0.80, ge=0.0, le=1.0)
    target_false_hit_rate: float = Field(default=0.02, ge=0.0, le=1.0)
    require_human_approval: bool = True


@dataclass(frozen=True, slots=True)
class CacheLookupResult:
    eligible: bool
    hit: bool
    similarity: float = 0.0
    namespace: str = ""
    prompt_text: str = ""
    embedding: list[float] | None = None
    response_json: dict[str, Any] | None = None


class CalibrationCurvePoint(BaseModel):
    threshold: float
    total_above: int
    false_hits_above: int
    hit_rate: float
    estimated_false_hit_rate: float


class CalibrationReport(BaseModel):
    current_threshold: float
    recommended_threshold: float | None
    target_false_hit_rate: float
    sample_count: int
    applied: bool
    curve: list[CalibrationCurvePoint]


def calibrate_threshold_from_samples(
    samples: list[tuple[float, bool]],
    *,
    current_threshold: float,
    target_false_hit_rate: float,
    min_samples_at_threshold: int = 1,
) -> CalibrationReport:
    """Compute hit rate vs false-hit rate curve and pick lowest safe threshold."""
    total = len(samples)
    curve: list[CalibrationCurvePoint] = []
    recommended: float | None = None

    for step in range(70, 100, 2):
        thresh = round(step / 100.0, 2)
        above = [(sim, agreed) for sim, agreed in samples if sim >= thresh]
        count_above = len(above)
        false_hits = sum(1 for _, agreed in above if not agreed)
        hit_rate = round(count_above / total, 4) if total > 0 else 0.0
        fhr = round(false_hits / count_above, 4) if count_above > 0 else 0.0
        curve.append(
            CalibrationCurvePoint(
                threshold=thresh,
                total_above=count_above,
                false_hits_above=false_hits,
                hit_rate=hit_rate,
                estimated_false_hit_rate=fhr,
            )
        )
        if (
            recommended is None
            and count_above >= min_samples_at_threshold
            and fhr <= target_false_hit_rate
        ):
            recommended = thresh

    return CalibrationReport(
        current_threshold=current_threshold,
        recommended_threshold=recommended,
        target_false_hit_rate=target_false_hit_rate,
        sample_count=total,
        applied=False,
        curve=curve,
    )


class SemanticCacheManager:
    """pgvector-backed semantic cache with tenant namespacing, LRU, and shadow eval."""

    def __init__(
        self,
        *,
        session_factory: async_sessionmaker[AsyncSession],
        budget_manager: BudgetManager,
        pricing_table: PricingTable,
        settings: Settings,
        embedder: EmbeddingProvider | None = None,
        config: SemanticCacheConfig | None = None,
        seed: int = 42,
    ) -> None:
        self._session_factory = session_factory
        self._budget = budget_manager
        self._pricing = pricing_table
        self._settings = settings
        self._embedder: EmbeddingProvider = embedder or DeterministicHashEmbedder(
            dim=64
        )
        self.config = config or SemanticCacheConfig(
            target_false_hit_rate=settings.target_false_hit_rate
        )
        self._rng = random.Random(seed)
        self._shadow_tasks: set[asyncio.Task[None]] = set()
        self.pending_recommended_threshold: float | None = None

    async def stop(self) -> None:
        for t in list(self._shadow_tasks):
            t.cancel()
            with suppress(asyncio.CancelledError):
                await t
        self._shadow_tasks.clear()

    @staticmethod
    def is_eligible(
        *,
        config: SemanticCacheConfig,
        body: dict[str, Any],
        bypass_header: bool,
    ) -> bool:
        if not config.enabled or bypass_header:
            return False
        if bool(body.get("stream", False)) and not config.allow_streaming:
            return False
        if body.get("tools") or body.get("functions"):
            return False
        temp = float(body.get("temperature", 0.0))
        return temp <= config.max_temperature

    @staticmethod
    def build_namespace(
        tenant_id: str, model: str, body: dict[str, Any]
    ) -> tuple[str, str]:
        messages = body.get("messages") or []
        sys_msgs = [
            m for m in messages if isinstance(m, dict) and m.get("role") == "system"
        ]
        user_msgs = [
            m for m in messages if isinstance(m, dict) and m.get("role") != "system"
        ]
        sys_hash = hashlib.sha256(
            json.dumps(sys_msgs, sort_keys=True).encode("utf-8")
        ).hexdigest()[:12]
        params = {
            "temperature": body.get("temperature", 0.0),
            "top_p": body.get("top_p", 1.0),
            "response_format": body.get("response_format"),
        }
        params_hash = hashlib.sha256(
            json.dumps(params, sort_keys=True).encode("utf-8")
        ).hexdigest()[:12]
        namespace = f"{tenant_id}:{model}:{sys_hash}:{params_hash}"
        prompt_text = " ".join(str(m.get("content", "")) for m in user_msgs).strip()
        return namespace, prompt_text

    async def lookup(
        self,
        *,
        tenant_id: str,
        model: str,
        body: dict[str, Any],
        bypass_header: bool,
    ) -> CacheLookupResult:
        if not self.is_eligible(
            config=self.config, body=body, bypass_header=bypass_header
        ):
            return CacheLookupResult(eligible=False, hit=False)

        namespace, prompt_text = self.build_namespace(tenant_id, model, body)
        vec = self._embedder.embed(prompt_text)
        now = datetime.now(UTC)

        distance_expr = SemanticCacheEntryDB.embedding.cosine_distance(vec)
        stmt = (
            select(SemanticCacheEntryDB, (1.0 - distance_expr).label("similarity"))
            .where(
                SemanticCacheEntryDB.namespace == namespace,
                SemanticCacheEntryDB.expires_at > now,
            )
            .order_by(distance_expr)
            .limit(1)
        )

        async with self._session_factory() as session:
            row_tuple = (await session.execute(stmt)).first()
            if row_tuple is None:
                return CacheLookupResult(
                    eligible=True,
                    hit=False,
                    namespace=namespace,
                    prompt_text=prompt_text,
                    embedding=vec,
                )
            entry, sim = row_tuple[0], float(row_tuple[1])
            if sim < self.config.similarity_threshold:
                return CacheLookupResult(
                    eligible=True,
                    hit=False,
                    similarity=sim,
                    namespace=namespace,
                    prompt_text=prompt_text,
                    embedding=vec,
                )
            entry.last_accessed_at = now
            cached_resp = dict(entry.response_json)
            await session.commit()

        return CacheLookupResult(
            eligible=True,
            hit=True,
            similarity=sim,
            namespace=namespace,
            prompt_text=prompt_text,
            embedding=vec,
            response_json=cached_resp,
        )

    async def store(
        self,
        *,
        tenant_id: str,
        model: str,
        namespace: str,
        prompt_text: str,
        embedding: list[float],
        response_json: dict[str, Any],
    ) -> None:
        now = datetime.now(UTC)
        expires_at = now + timedelta(seconds=self.config.ttl_seconds)

        async with self._session_factory() as session:
            session.add(
                SemanticCacheEntryDB(
                    namespace=namespace,
                    tenant_id=tenant_id,
                    model=model,
                    embedding=embedding,
                    prompt_text=prompt_text,
                    response_json=response_json,
                    created_at=now,
                    last_accessed_at=now,
                    expires_at=expires_at,
                )
            )
            await session.flush()

            # Evict expired or excess entries per tenant (LRU)
            await session.execute(
                delete(SemanticCacheEntryDB).where(
                    SemanticCacheEntryDB.tenant_id == tenant_id,
                    SemanticCacheEntryDB.expires_at <= now,
                )
            )
            all_ids = (
                await session.scalars(
                    select(SemanticCacheEntryDB.id)
                    .where(SemanticCacheEntryDB.tenant_id == tenant_id)
                    .order_by(asc(SemanticCacheEntryDB.last_accessed_at))
                )
            ).all()
            excess = len(all_ids) - self.config.max_entries_per_tenant
            if excess > 0:
                await session.execute(
                    delete(SemanticCacheEntryDB).where(
                        SemanticCacheEntryDB.id.in_(all_ids[:excess])
                    )
                )
            await session.commit()

    def maybe_schedule_shadow_eval(
        self,
        *,
        tenant_id: str,
        model: str,
        similarity: float,
        cached_response: dict[str, Any],
        body: dict[str, Any],
        provider: Provider,
        upstream_client: httpx.AsyncClient,
        req_id: str,
    ) -> bool:
        """Probabilistically schedule shadow evaluation on a cache hit."""
        if self.config.shadow_sample_rate <= 0:
            return False
        if self._rng.random() >= self.config.shadow_sample_rate:
            return False

        task = asyncio.create_task(
            self._run_shadow_eval(
                tenant_id=tenant_id,
                model=model,
                similarity=similarity,
                cached_response=cached_response,
                body=body,
                provider=provider,
                upstream_client=upstream_client,
                req_id=req_id,
            )
        )
        self._shadow_tasks.add(task)
        task.add_done_callback(self._shadow_tasks.discard)
        return True

    async def _run_shadow_eval(
        self,
        *,
        tenant_id: str,
        model: str,
        similarity: float,
        cached_response: dict[str, Any],
        body: dict[str, Any],
        provider: Provider,
        upstream_client: httpx.AsyncClient,
        req_id: str,
    ) -> None:
        shadow_req_id = f"shadow_{req_id}"
        messages = body.get("messages") or []
        raw_in = count_raw_input_tokens(messages, model)
        max_out = int(body.get("max_tokens") or 256)
        reserve_micro = compute_cost_usd_micro(
            self._pricing,
            model,
            input_tokens=raw_in + 10,
            output_tokens=max_out,
        )
        period_id = await self._budget.current_period_id("daily")
        await self._budget.set_limit(
            SHADOW_BUDGET_SUBJECT, period_id, self.config.shadow_budget_cap_usd_micro
        )
        resv = await self._budget.reserve(
            subject=SHADOW_BUDGET_SUBJECT,
            period_id=period_id,
            req_id=shadow_req_id,
            amount=reserve_micro,
            ttl_ms=30_000,
        )
        if not resv.allowed:
            return

        actual_micro = 0
        try:
            shadow_body = dict(body)
            shadow_body["stream"] = False
            up_req = provider.build_request(shadow_body, {}, stream=False)
            resp = await upstream_client.request(
                up_req.method,
                up_req.url,
                headers=up_req.headers,
                json=up_req.json_body,
            )
            if resp.status_code >= 400:
                return
            fresh_json = resp.json()
            usage = provider.extract_usage_from_json(fresh_json)
            if usage is not None:
                actual_micro = compute_cost_usd_micro(
                    self._pricing,
                    model,
                    input_tokens=usage.input_tokens,
                    output_tokens=usage.output_tokens,
                )

            cached_text = self._extract_text(cached_response)
            fresh_text = self._extract_text(fresh_json)
            agr_sim = cosine_similarity(
                self._embedder.embed(cached_text),
                self._embedder.embed(fresh_text),
            )
            agreed = agr_sim >= self.config.shadow_agreement_threshold

            async with self._session_factory() as session:
                session.add(
                    CacheShadowSampleDB(
                        tenant_id=tenant_id,
                        model=model,
                        similarity=similarity,
                        agreed=agreed,
                        shadow_cost_usd_micro=actual_micro,
                    )
                )
                await session.commit()
        except Exception:
            pass
        finally:
            with suppress(Exception):
                await self._budget.reconcile(
                    subject=SHADOW_BUDGET_SUBJECT,
                    period_id=period_id,
                    req_id=shadow_req_id,
                    actual_amount=actual_micro,
                )

    @staticmethod
    def _extract_text(payload: dict[str, Any]) -> str:
        choices = payload.get("choices") or []
        if choices and isinstance(choices[0], dict):
            msg = choices[0].get("message") or {}
            return str(msg.get("content") or "")
        return ""

    async def get_quality_stats(self) -> dict[str, object]:
        async with self._session_factory() as session:
            samples = (await session.scalars(select(CacheShadowSampleDB))).all()
            entry_count = len(
                (await session.scalars(select(SemanticCacheEntryDB.id))).all()
            )
        pairs = [(s.similarity, s.agreed) for s in samples]
        report = calibrate_threshold_from_samples(
            pairs,
            current_threshold=self.config.similarity_threshold,
            target_false_hit_rate=self.config.target_false_hit_rate,
        )
        period_id = await self._budget.current_period_id("daily")
        shadow_snap = await self._budget.get_snapshot(SHADOW_BUDGET_SUBJECT, period_id)
        return {
            "config": self.config.model_dump(),
            "entry_count": entry_count,
            "pending_recommended_threshold": self.pending_recommended_threshold,
            "shadow_budget": {
                "cap_usd_micro": self.config.shadow_budget_cap_usd_micro,
                "spent_usd_micro": shadow_snap.spent,
                "reserved_usd_micro": shadow_snap.reserved,
            },
            "calibration": report.model_dump(),
        }

    async def run_calibration(self, *, auto_apply: bool = False) -> CalibrationReport:
        async with self._session_factory() as session:
            samples = (await session.scalars(select(CacheShadowSampleDB))).all()
        pairs = [(s.similarity, s.agreed) for s in samples]
        report = calibrate_threshold_from_samples(
            pairs,
            current_threshold=self.config.similarity_threshold,
            target_false_hit_rate=self.config.target_false_hit_rate,
        )
        if report.recommended_threshold is not None:
            if auto_apply or not self.config.require_human_approval:
                self.config.similarity_threshold = report.recommended_threshold
                self.pending_recommended_threshold = None
                report.applied = True
            else:
                self.pending_recommended_threshold = report.recommended_threshold
        return report

    def approve_recommended_threshold(self) -> float | None:
        if self.pending_recommended_threshold is not None:
            self.config.similarity_threshold = self.pending_recommended_threshold
            applied = self.pending_recommended_threshold
            self.pending_recommended_threshold = None
            return applied
        return None
