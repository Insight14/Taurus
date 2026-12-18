"""Synthetic multi-tenant traffic trace generator for policy replay demos and tests."""

from __future__ import annotations

import argparse
import hashlib
import math
import random
from pathlib import Path

from backend.app.replay.trace import TraceRecord


def generate_synthetic_trace(
    *,
    num_requests: int = 300,
    seed: int = 42,
    start_ts_ms: int = 1_766_000_000_000,
) -> list[TraceRecord]:
    """Generate deterministic multi-tenant traffic (diurnal, noisy free, agent loop, enterprise)."""
    rng = random.Random(seed)
    records: list[TraceRecord] = []
    ts_ms = start_ts_ms

    for i in range(num_requests):
        # Diurnal modulation over request spacing
        phase = (i / max(1, num_requests)) * 2.0 * math.pi
        spacing_ms = max(20, int(180 - 110 * math.sin(phase) + rng.randint(0, 40)))
        ts_ms += spacing_ms

        roll = rng.random()
        if roll < 0.25:
            # Noisy free tenant bursting high volume
            tier = "free"
            subj = "sha256:noisy_free_1"
            model = "gpt-4o-mini"
            inp = rng.randint(150, 450)
            out = rng.randint(80, 220)
            run_id = None
            fp = None
            sim = round(rng.uniform(0.60, 0.96), 3)
        elif roll < 0.45:
            # Agent run (half healthy, half stuck in a loop)
            tier = "pro"
            subj = "sha256:agent_runner"
            model = "gpt-4o-mini"
            inp = rng.randint(250, 600)
            out = rng.randint(60, 180)
            is_loop = (i % 10) in (1, 2, 3, 4)
            run_id = "run_loop_demo" if is_loop else f"run_ok_{i // 10}"
            fp = "fp_repeat_tool_call" if is_loop else f"fp_{i}"
            sim = 0.72
        elif roll < 0.75:
            # Pro steady traffic with repeat FAQ prompts (cacheable)
            tier = "pro"
            subj = f"sha256:pro_{rng.randint(1, 3)}"
            model = rng.choice(["gpt-4o-mini", "claude-3-5-haiku-20241022"])
            inp = rng.randint(100, 350)
            out = rng.randint(50, 160)
            run_id = None
            fp = None
            sim = round(rng.uniform(0.84, 0.98), 3)
        else:
            # Enterprise high-value traffic
            tier = "enterprise"
            subj = "sha256:ent_1"
            model = rng.choice(["gpt-4o", "claude-3-5-sonnet-20241022"])
            inp = rng.randint(300, 900)
            out = rng.randint(120, 400)
            run_id = None
            fp = None
            sim = round(rng.uniform(0.55, 0.91), 3)

        emb_ref = hashlib.sha256(f"{tier}:{model}:{i % 20}".encode()).hexdigest()[:12]
        records.append(
            TraceRecord(
                ts_ms=ts_ms,
                key_id_hash=subj,
                tier=tier,
                model=model,
                input_tokens=inp,
                output_tokens=out,
                max_output_tokens=512,
                ttfb_ms=round(rng.uniform(35.0, 140.0), 2),
                total_ms=round(rng.uniform(120.0, 650.0), 2),
                cache_decision="MISS",
                embedding_ref=emb_ref,
                run_id=run_id,
                status=200,
                fingerprint=fp,
                cache_eligible=(run_id is None),
                cache_similarity=sim,
                temperature=0.1 if run_id is None else 0.7,
            )
        )
    return records


def main() -> int:
    parser = argparse.ArgumentParser(description="Generate synthetic trace JSONL")
    parser.add_argument("--out", default="traces/synthetic.jsonl")
    parser.add_argument("--count", type=int, default=300)
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()

    out_path = Path(args.out)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    recs = generate_synthetic_trace(num_requests=args.count, seed=args.seed)
    out_path.write_text(
        "\n".join(r.model_dump_json() for r in recs) + "\n", encoding="utf-8"
    )
    print(f"Wrote {len(recs)} trace records to {out_path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
