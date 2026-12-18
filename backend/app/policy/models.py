"""Pure policy dataclasses loaded from YAML/dict (no I/O or wall-clock access)."""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import yaml


@dataclass(frozen=True, slots=True)
class TierPolicy:
    name: str
    rpm_limit: int = 30
    window_ms: int = 60_000
    budget_unit: str = "usd_micro"
    budget_limit: int | None = None
    allowed_models: tuple[str, ...] = ()
    queue_weight: int = 1
    max_queue_wait_ms: int = 5000
    reservation_mode: str = "worst_case"
    fail_open_rate_limit: bool = False


@dataclass(frozen=True, slots=True)
class ProviderCapacityPolicy:
    rpm_limit: int = 0  # 0 = unlimited
    tpm_limit: int = 0
    max_concurrency: int = 0


@dataclass(frozen=True, slots=True)
class LoopBreakerPolicy:
    enabled: bool = False
    window_size: int = 10
    repeat_threshold: int = 3
    max_run_tokens: int = 0
    max_run_usd_micro: int = 0
    max_run_calls: int = 0
    max_run_duration_ms: int = 0
    cooldown_ms: int = 30_000


@dataclass(frozen=True, slots=True)
class CachePolicy:
    enabled: bool = False
    similarity_threshold: float = 0.92
    max_temperature: float = 0.3


@dataclass(frozen=True, slots=True)
class PolicyConfig:
    name: str
    tiers: dict[str, TierPolicy] = field(default_factory=dict)
    provider_capacity: ProviderCapacityPolicy = field(
        default_factory=ProviderCapacityPolicy
    )
    loop_breaker: LoopBreakerPolicy = field(default_factory=LoopBreakerPolicy)
    cache: CachePolicy = field(default_factory=CachePolicy)
    default_max_output_tokens: int = 1024
    input_safety_margin: float = 0.10

    @classmethod
    def from_dict(cls, raw: dict[str, Any], name: str = "policy") -> PolicyConfig:
        tiers: dict[str, TierPolicy] = {}
        for t_name, t_raw in (raw.get("tiers") or {}).items():
            tiers[str(t_name)] = TierPolicy(
                name=str(t_name),
                rpm_limit=int(t_raw.get("rpm_limit", 30)),
                window_ms=int(t_raw.get("window_ms", 60_000)),
                budget_unit=str(t_raw.get("budget_unit", "usd_micro")),
                budget_limit=(
                    int(t_raw["budget_limit"])
                    if t_raw.get("budget_limit") is not None
                    else None
                ),
                allowed_models=tuple(t_raw.get("allowed_models") or ()),
                queue_weight=int(t_raw.get("queue_weight", 1)),
                max_queue_wait_ms=int(t_raw.get("max_queue_wait_ms", 5000)),
                reservation_mode=str(t_raw.get("reservation_mode", "worst_case")),
                fail_open_rate_limit=bool(t_raw.get("fail_open_rate_limit", False)),
            )

        pc_raw = raw.get("provider_capacity") or {}
        lb_raw = raw.get("loop_breaker") or {}
        c_raw = raw.get("cache") or {}

        return cls(
            name=str(raw.get("name", name)),
            tiers=tiers,
            provider_capacity=ProviderCapacityPolicy(
                rpm_limit=int(pc_raw.get("rpm_limit", 0)),
                tpm_limit=int(pc_raw.get("tpm_limit", 0)),
                max_concurrency=int(pc_raw.get("max_concurrency", 0)),
            ),
            loop_breaker=LoopBreakerPolicy(
                enabled=bool(lb_raw.get("enabled", False)),
                window_size=int(lb_raw.get("window_size", 10)),
                repeat_threshold=int(lb_raw.get("repeat_threshold", 3)),
                max_run_tokens=int(lb_raw.get("max_run_tokens", 0)),
                max_run_usd_micro=int(lb_raw.get("max_run_usd_micro", 0)),
                max_run_calls=int(lb_raw.get("max_run_calls", 0)),
                max_run_duration_ms=int(lb_raw.get("max_run_duration_ms", 0)),
                cooldown_ms=int(lb_raw.get("cooldown_ms", 30_000)),
            ),
            cache=CachePolicy(
                enabled=bool(c_raw.get("enabled", False)),
                similarity_threshold=float(c_raw.get("similarity_threshold", 0.92)),
                max_temperature=float(c_raw.get("max_temperature", 0.3)),
            ),
            default_max_output_tokens=int(raw.get("default_max_output_tokens", 1024)),
            input_safety_margin=float(raw.get("input_safety_margin", 0.10)),
        )

    @classmethod
    def from_yaml_text(cls, text: str, name: str = "policy") -> PolicyConfig:
        raw = yaml.safe_load(text) or {}
        return cls.from_dict(raw, name=name)

    @classmethod
    def from_yaml_file(cls, path: Path | str) -> PolicyConfig:
        p = Path(path)
        return cls.from_yaml_text(p.read_text(encoding="utf-8"), name=p.stem)
