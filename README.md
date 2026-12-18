# Taurus Shield

> *Taurus Shield is an LLM gateway with provable spend guarantees and policy backtesting.*

![Taurus Shield - LLM spend under control](docs/assets/Taurus_Shield_Budget_Under_Control.png)

Taurus Shield is a self-hosted, OpenAI-compatible reverse proxy (`POST /v1/chat/completions`) backed by atomic Redis Lua scripts, PostgreSQL + pgvector, and a React Command Center. It focuses on five verifiable guarantees rather than commodity gateway bloat:

1. **Hard Spend Guarantees (Reserve → Stream → Reconcile):** atomic Redis Lua reservations using integer micro-USD (never floats), mid-stream token metering, incremental extension or worst-case reservation, automatic mid-stream cutoff (`stream_terminated_budget`), and `asyncio.shield` + AnyIO-shielded reconciliation in `finally`.
2. **Policy Replay & Backtesting:** a pure, clock-injectable policy engine (`app/policy/engine.py`) shared between the live gateway and a deterministic discrete-event simulator (`taurus replay` CLI + Replay Lab UI).
3. **Fair Queuing Under Provider Throttling:** Redis-coordinated RPM/TPM/concurrency capacity gate (`provider_gate.lua`) with AIMD backoff on upstream `429`s, Weighted Fair Queuing across tiers, and budget-releasing load shedding (`503 queue_timeout`).
4. **Agent Run Budgets & Loop Breaker:** per-run call, token, USD, duration, and spend-velocity limits plus a rolling-fingerprint circuit breaker (`CLOSED → OPEN → HALF_OPEN`) via `X-Taurus-Run-Id` / `metadata.run_id`.
5. **Semantic Cache Safety Metrics:** pgvector cache strictly namespaced per tenant with eligibility checks, hard-capped shadow evaluation on sampled hits, and hit-rate vs. false-hit-rate threshold calibration.

---

## Architecture

```mermaid
flowchart LR
    C["Client / Agent"] -->|"POST /v1/chat/completions"| GW["Taurus Shield Gateway (FastAPI)"]
    GW -->|"1-3. Auth, Tier, IP Ban"| AUTH["Redis Cache + Postgres Fallback"]
    GW -->|"4. Sliding Window Log"| RL["Lua: rate_limit_sliding_window"]
    GW -->|"5. Run Guard & Loop Breaker"| AG["Lua: agent_guard"]
    GW -->|"6. Semantic Cache"| PGV["Postgres + pgvector"]
    GW -->|"7. Budget Reserve"| BR["Lua: budget_reserve"]
    GW -->|"8. WFQ + Provider Gate"| FQ["FairQueue + Lua: provider_gate"]
    FQ -->|"9. Stream + Mid-Stream Cutoff"| UP["OpenAI-Compat / Anthropic / Mock LLM"]
    UP -->|"10. Shielded Reconcile"| REC["Lua: budget_reconcile"]
    GW -->|"11. Pub/Sub Telemetry"| WS["Redis Pub/Sub -> /ws/telemetry -> React UI"]
```

---

## Provable Invariants

All guarantees are documented in [docs/invariants.md](docs/invariants.md) and linked to automated tests:

| Invariant | Statement | Verified By |
|---|---|---|
| **I1 — No over-reservation** | `spent + reserved <= limit` in Redis at all times under arbitrary interleavings of reserve/extend/reconcile/expiry. | [`test_property_budget_invariants_i1_i2_i4`](backend/tests/property/test_budget_invariants.py) |
| **I2 — No reservation leak** | After all requests terminate (including crashed gateways) and `RESERVATION_TTL_MS` elapses, `reserved == 0`. | [`test_chaos_killed_gateway_reservation_expires_i2`](backend/tests/chaos/test_phase3_chaos.py) |
| **I3 — Bounded overshoot** | Provider-billed spend $\le \text{limit} + E$. Empirical $E = 0$ tokens measured under 30 concurrent streams in [docs/benchmarks.md](docs/benchmarks.md). | [`test_concurrent_streams_bounded_overshoot_i3`](backend/tests/integration/test_phase3_budgets.py) |
| **I4 — Idempotent settlement** | Duplicate `reconcile` calls never double-count `spent`. | [`test_property_budget_invariants_i1_i2_i4`](backend/tests/property/test_budget_invariants.py) |
| **I5 — Clock independence** | Rate limits, reservation expiries, and period rollovers behave identically under ±60s gateway clock skew. | [`test_budget_clock_skew_independence_i5`](backend/tests/integration/test_phase3_budgets.py) |

Failure degradation rules (fail-open vs. fail-closed per component and tier) are documented in [docs/failure-modes.md](docs/failure-modes.md).

---

## Measured Benchmarks

Generated locally via `scripts/bench/run_benchmarks.py` on Darwin arm64 (10 CPUs, Python 3.11.14, Redis 8.12.2) against separate-process `uvicorn` gateways and zero-delay `mock_llm` (full details in [docs/benchmarks.md](docs/benchmarks.md)):

| Configuration | Throughput (req/s) | Gateway Overhead p50 (ms) | Gateway Overhead p99 (ms) |
|---|---:|---:|---:|
| 1 instance · no budget | 870.7 | 3.583 | 5.952 |
| 1 instance · `worst_case` budget | 754.9 | 5.032 | 6.561 |
| 1 instance · `incremental` budget | 756.8 | 5.092 | 6.206 |
| 2 instances · `worst_case` budget | 1216.7 | 2.412 | 4.180 |

- **Rate-limiter comparison (150-req burst, 1000 ms window, +600 ms boundary probe):** Sliding Window Log achieved **0** boundary error (`1538 bytes/key`, `0.676 ms p99`), vs. Sliding Window Counter (`39` extra admitted, `57 bytes/key`, `0.498 ms p99`) and Token Bucket (`63` extra admitted, `81 bytes/key`, `0.518 ms p99`).
- **Empirical overshoot `E` (30 concurrent SSE streams, 300-token limit):** `E = 0` (`252` settled, `0` reserved) in both `worst_case` and `incremental` modes.

---

## Quickstart

### Local Development
1. Ensure Redis 7+ and PostgreSQL 16+ with `pgvector` are running (configured in `.env` from `.env.example`).
2. Start the Mock LLM, Gateway, and React Command Center:
   ```bash
   # Terminal 1: Mock LLM
   .venv/bin/uvicorn mock_llm.server:app --port 8001

   # Terminal 2: Taurus Shield Gateway
   cd backend && ../.venv/bin/uvicorn app.main:app --port 8000

   # Terminal 3: React Command Center
   cd frontend && npm run dev
   ```
3. Run the full test & QA suite:
   ```bash
   cd backend
   ../.venv/bin/black --check app cli tests
   ../.venv/bin/ruff check app cli tests
   ../.venv/bin/mypy app
   ../.venv/bin/pytest -v
   ```
4. Run a policy backtest from the CLI:
   ```bash
   .venv/bin/python scripts/gen_traffic.py --out traces/demo.jsonl --count 300 --seed 42
   .venv/bin/python backend/cli/taurus.py replay \
     --trace traces/demo.jsonl \
     --baseline policies/current.yaml \
     --candidate policies/candidate.example.yaml \
     --out traces/report.json
   ```

### Docker Compose
```bash
docker compose up --build
# Optional 2-replica HA behind nginx:
docker compose --profile lb up --build
```

---

## Known Limitations

- **Tokenizer variance for non-OpenAI models:** Input estimation for non-OpenAI models (`claude-*`, etc.) uses a conservative `ceil(chars / 3)` heuristic rather than provider-specific tokenizers, and streaming delta metering uses `chars / 4` when `tiktoken` does not match the target model.
- **In-process Fair Queue vs. global queue:** `ProviderGate` coordinates RPM/TPM/concurrency and AIMD globally in Redis across replicas, while the WFQ wait heap inside `FairQueueCoordinator` operates per gateway instance.
- **Default local embedder:** `SemanticCacheManager` defaults to `DeterministicHashEmbedder` (64-dim bag-of-ngrams) for zero-dependency reproducibility; production deployments requiring high-recall semantic paraphrasing should plug a `sentence-transformers` or provider embedding backend into the `EmbeddingProvider` protocol.
- **Mid-stream cutoff overshoot bound:** In `incremental` reservation mode, an upstream provider that buffers/flushes faster than chunk boundaries can emit up to `CHUNK` + in-flight TCP buffer tokens before the gateway closes the upstream socket.
- **Container smoke verification:** `docker-compose.yml` and service Dockerfiles are included for container deployment, while automated tests in this repository were executed directly against local Redis 8.12.2 and PostgreSQL 18 + pgvector.
