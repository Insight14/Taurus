# Failure Modes & Degradation Policy

Taurus Shield applies explicit, per-component failure policies so paying traffic stays up during non-critical outages while hard spend guarantees never fail open.

| Component | Default Policy | Rationale | Verification |
|---|---|---|---|
| **Redis (rate limiter)** | **Fail-open** for `enterprise` and `pro`; **fail-closed** (`503`) for `anonymous` and `free` | Do not drop paying production traffic when rate-limit Redis is unreachable; protect unauthenticated endpoints from abuse. Configurable per tier via `fail_open_rate_limit`. | `test_phase2_auth_admin_anthropic.py::test_redis_down_behavior_per_tier` |
| **Redis (budget reserve/reconcile)** | **Fail-closed** (`503`) | Budget guarantee is the core product invariant; never forward unmetered LLM spend when budget enforcement state is unavailable. | Phase 3 tests |
| **PostgreSQL** | Serve caller keys and tier rules from Redis cache (`vkey:*`, `tier:*`); audit/trace writes buffered in memory and dropped with a metric if full | Request hot path must never block on Postgres availability. | `test_phase2_auth_admin_anthropic.py::test_postgres_fallback_and_cache_serving` |
| **Upstream Provider (5xx / timeout / 429)** | Explicit connect/read/total timeouts (`httpx.Timeout`), circuit breaker / AIMD capacity backoff (Phase 6), optional fallback routing | Prevent socket exhaustion and cascading latency under upstream degradation. | Phase 1 / Phase 6 tests |
