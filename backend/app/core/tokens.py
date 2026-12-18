"""Token estimation and integer micro-USD pricing calculations (no floats for money)."""

from __future__ import annotations

import json
import math
from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path
from typing import Any

import tiktoken
import yaml

REPO_ROOT = Path(__file__).resolve().parents[3]


@dataclass(frozen=True, slots=True)
class ModelPricing:
    """Integer pricing per 1,000,000 tokens in micro-USD."""

    input_per_1m_usd_micro: int
    cached_input_per_1m_usd_micro: int
    output_per_1m_usd_micro: int
    default_max_output_tokens: int


class PricingTable:
    """Loads per-model integer pricing from YAML."""

    def __init__(self, models: dict[str, ModelPricing], default: ModelPricing) -> None:
        self._models = models
        self._default = default

    @classmethod
    def from_yaml(cls, path: Path | str) -> PricingTable:
        resolved = Path(path)
        if not resolved.is_absolute():
            candidate = REPO_ROOT / resolved
            if candidate.exists():
                resolved = candidate
        if not resolved.exists():
            default = ModelPricing(1_000_000, 500_000, 2_000_000, 1024)
            return cls({}, default)

        raw = yaml.safe_load(resolved.read_text(encoding="utf-8")) or {}
        d_raw = raw.get("default") or {}
        default = ModelPricing(
            input_per_1m_usd_micro=int(d_raw.get("input_per_1m_usd_micro", 1_000_000)),
            cached_input_per_1m_usd_micro=int(
                d_raw.get("cached_input_per_1m_usd_micro", 500_000)
            ),
            output_per_1m_usd_micro=int(
                d_raw.get("output_per_1m_usd_micro", 2_000_000)
            ),
            default_max_output_tokens=int(d_raw.get("default_max_output_tokens", 1024)),
        )
        models: dict[str, ModelPricing] = {}
        for name, cfg in (raw.get("models") or {}).items():
            models[str(name)] = ModelPricing(
                input_per_1m_usd_micro=int(cfg["input_per_1m_usd_micro"]),
                cached_input_per_1m_usd_micro=int(
                    cfg.get(
                        "cached_input_per_1m_usd_micro", cfg["input_per_1m_usd_micro"]
                    )
                ),
                output_per_1m_usd_micro=int(cfg["output_per_1m_usd_micro"]),
                default_max_output_tokens=int(
                    cfg.get(
                        "default_max_output_tokens", default.default_max_output_tokens
                    )
                ),
            )
        return cls(models, default)

    def get(self, model: str) -> ModelPricing:
        return self._models.get(model, self._default)


@lru_cache(maxsize=16)
def _get_tiktoken_encoding(model: str) -> tiktoken.Encoding | None:
    if not (
        model.startswith("gpt-")
        or model.startswith("o1")
        or model.startswith("o3")
        or model.startswith("o4")
    ):
        return None
    try:
        return tiktoken.encoding_for_model(model)
    except KeyError:
        return tiktoken.get_encoding("cl100k_base")


def count_raw_input_tokens(messages: list[dict[str, Any]], model: str) -> int:
    """Count raw input tokens conservatively using tiktoken for OpenAI or chars/3 fallback."""
    enc = _get_tiktoken_encoding(model)
    if enc is not None:
        total = 0
        for msg in messages:
            total += 4  # message framing overhead
            content = msg.get("content", "")
            if isinstance(content, str):
                total += len(enc.encode(content))
            else:
                total += len(enc.encode(json.dumps(content)))
        return max(1, total + 2)

    # Conservative chars/3 fallback for Anthropic / non-OpenAI models
    total_chars = sum(len(json.dumps(m)) for m in messages)
    return max(1, math.ceil(total_chars / 3))


def estimate_input_tokens(
    messages: list[dict[str, Any]],
    model: str,
    *,
    safety_margin: float = 0.10,
) -> int:
    """Estimate upper-bound input tokens with safety margin."""
    raw = count_raw_input_tokens(messages, model)
    return math.ceil(raw * (1.0 + safety_margin))


def estimate_delta_tokens(text: str, model: str) -> int:
    """Estimate output tokens emitted in a streaming text delta."""
    if not text:
        return 0
    enc = _get_tiktoken_encoding(model)
    if enc is not None:
        return max(1, len(enc.encode(text)))
    return max(1, math.ceil(len(text) / 4))


def resolve_max_output_tokens(
    body: dict[str, Any],
    model: str,
    pricing_table: PricingTable,
    fallback_cap: int = 1024,
) -> int:
    """Extract requested output cap or return model's configured default cap."""
    raw_cap = body.get("max_completion_tokens") or body.get("max_tokens")
    if raw_cap is not None:
        return max(1, int(raw_cap))
    mp = pricing_table.get(model)
    return mp.default_max_output_tokens or fallback_cap


def compute_cost_usd_micro(
    pricing_table: PricingTable,
    model: str,
    input_tokens: int,
    output_tokens: int,
    cached_input_tokens: int = 0,
) -> int:
    """Compute exact integer micro-USD cost using integer ceiling division."""
    mp = pricing_table.get(model)
    uncached_in = max(0, input_tokens - cached_input_tokens)
    raw_micro_1m = (
        uncached_in * mp.input_per_1m_usd_micro
        + cached_input_tokens * mp.cached_input_per_1m_usd_micro
        + output_tokens * mp.output_per_1m_usd_micro
    )
    if raw_micro_1m <= 0:
        return 0
    return (raw_micro_1m + 999_999) // 1_000_000


def compute_budget_amount(
    *,
    unit: str,
    pricing_table: PricingTable,
    model: str,
    input_tokens: int,
    output_tokens: int,
    cached_input_tokens: int = 0,
) -> int:
    """Compute integer amount in the budget's unit ('tokens' or 'usd_micro')."""
    if unit == "tokens":
        return max(0, input_tokens + output_tokens)
    return compute_cost_usd_micro(
        pricing_table,
        model,
        input_tokens=input_tokens,
        output_tokens=output_tokens,
        cached_input_tokens=cached_input_tokens,
    )
