# Taurus Shield — LLM Gateway with Provable Spend Guarantees

> **How to use this file (for the IDE / AI coding agent):** Read the whole document first. Build **one phase at a time** in the order given in §10. Do not start a phase until the previous phase's acceptance criteria pass. Every phase ends with passing tests. Never invent features outside this spec; if something is ambiguous, pick the simplest option, write the decision into `docs/adr/NNN-title.md`, and continue.

---

## 1. Project Overview

**Taurus Shield** is a self-hosted **LLM gateway**: an OpenAI-compatible reverse proxy that sits between applications/agents and LLM providers. It started as a distributed API gateway and rate limiter (Redis sliding window, FastAPI, React command center) and is now specialized for LLM traffic.

**Positioning statement:**
> *Taurus Shield is an LLM gateway with provable spend guarantees and policy backtesting.*

Mainstream LLM gateways already cover the commodity features (virtual keys, budgets, token rate limits, fallbacks, semantic caching, guardrails, MCP gateway). **Do not make those the headline.** Taurus Shield wins by going narrow and deep on four things:

| # | Differentiator | One-line claim |
|---|---|---|
| 1 | **Hard spend guarantees** (reserve → stream → reconcile, mid-stream cutoff) | "Spend never exceeds budget by more than a documented bound X, even under N concurrent streams." |
| 2 | **Policy replay & backtesting** | "See projected cost / blocks / latency of a policy change on real traffic *before* shipping it." |
| 3 | **Fair queuing under provider throttling** | "When the provider throttles, tiers degrade gracefully and no tenant starves the rest." |
| 4 | **Agent run budgets & loop breaker** | "A runaway agent is stopped per run, not just per key." |
| 5 | **Semantic cache safety metrics** | "We report the false-hit rate, not just the hit rate, and auto-tune to a target." |

> Build priority is in §10. #1 and #2 are the core; #3–#5 are the optional-but-included extensions. If time is short, cut from the end of the phase list, never from the middle.

### Core Engineering Goals
- **Correctness over feature count:** every headline claim has an invariant, a test that tries to break it, and a benchmark/report.
- **Low-latency proxying:** rate-limit evaluation (Redis round trip) adds < 10 ms p99 on a single instance (measured, reported, not assumed).
- **Distributed state:** multiple gateway instances share counters, budgets, and rules via Redis; no per-instance state that affects correctness.
- **Atomicity:** all budget/rate-limit state transitions happen inside single Redis Lua scripts using Redis server time (`TIME`), **never** gateway clocks.
- **Observability:** live telemetry over WebSockets to a React dashboard; OpenTelemetry-compatible metrics.

### Non-Goals (do NOT build)
- 100+ provider support. Support **two real providers + one mock**: OpenAI-compatible and Anthropic Messages.
- Multi-region deployment, billing/invoicing, SSO, user-facing auth UI.
- Fine-tuning, prompt management, or an eval platform.

---

## 2. Tech Stack

### Backend (`/backend`)
- Python 3.11+, FastAPI + Uvicorn (ASGI), `httpx.AsyncClient` (upstream streaming)
- Redis 7 (`redis.asyncio`): rate limits, budgets, reservations, queues, pub/sub
- PostgreSQL 16 with **pgvector** (`pgvector/pgvector:pg16` image) via SQLAlchemy async + `asyncpg`: virtual keys, tiers, audit logs, cache entries, trace store
- `tiktoken` (input token estimation), `pydantic` v2 / `pydantic-settings`
- Auth: virtual API keys (hashed, `sk-taurus-...`) + optional JWT (`PyJWT`, HS256/RS256) carrying `sub` and `tier`
- Testing: `pytest`, `pytest-asyncio`, `respx`, `hypothesis` (property tests), `testcontainers` or docker-compose Redis for integration tests
- Load testing: `k6` or `locust`
- Telemetry: `opentelemetry-sdk` + Prometheus exporter (optional but recommended)

### Frontend Command Center (`/frontend`)
- React 18 + TypeScript (Vite), Tailwind CSS, Recharts, Lucide React, native WebSockets

### Infrastructure
- Docker Compose services: `gateway` (scalable to 2+ replicas behind a simple nginx or Traefik LB), `redis`, `postgres`, `mock-llm`, `frontend`

---

## 3. Architecture & Request Lifecycle

```text
[Client / Agent]
   │  POST /v1/chat/completions   (Authorization: Bearer sk-taurus-...  | JWT)
   │  optional headers: X-Taurus-Run-Id, X-Taurus-Cache: bypass
   ▼
[Taurus Shield Gateway (FastAPI)]
   1. Identify caller        → virtual key / JWT sub / client IP (trusted-proxy aware)
   2. Resolve tier + rules   → Redis cache → Postgres fallback
   3. IP blocklist check     → Redis SET
   4. Request rate limit     → Lua: sliding-window log (Redis TIME)         [429 on fail]
   5. Agent run guard        → per-run budget + loop breaker                [429/409 on trip]
   6. Semantic cache lookup  → (only if eligible)                           [HIT → short-circuit to step 10]
   7. Budget RESERVE         → Lua: atomic reserve of worst-case tokens/$   [402/429 on fail]
   8. Provider admission     → fair queue (WFQ) + provider capacity gate    [queue / shed]
   9. Forward + STREAM       → httpx stream, SSE passthrough, mid-stream metering, cutoff
  10. Budget RECONCILE       → Lua: settle actual usage, refund difference  (always, in `finally`)
  11. Cache store (if safe), publish telemetry event → Redis Pub/Sub → WebSocket → React
```

**Failure policy (explicit, configurable, documented in `docs/failure-modes.md`):**

| Component down | Default | Rationale |
|---|---|---|
| Redis (rate limiter) | **fail-open** for `enterprise`/`pro`, fail-closed for `anonymous` | Don't take down paying traffic for a limiter outage |
| Redis (budget reserve/reconcile) | **fail-closed** | Budget guarantee is the product; never spend unmetered |
| Postgres | Serve from Redis cache of keys/tiers; audit writes buffered, then dropped with a metric | Request path must not depend on Postgres |
| Provider 5xx/timeouts | Retry with backoff (idempotent only), circuit breaker, fallback provider if configured | |

---

## 4. Directory Structure

```text
taurus-shield/
├── docker-compose.yml
├── README.md                      # positioning, benchmarks, invariants, how to run
├── docs/
│   ├── adr/                       # architecture decision records (one per non-trivial decision)
│   ├── invariants.md              # every guarantee, stated precisely, with the test that checks it
│   ├── failure-modes.md
│   └── benchmarks.md              # methodology + results (generated by scripts/bench)
├── backend/
│   ├── Dockerfile
│   ├── requirements.txt
│   ├── app/
│   │   ├── main.py                # lifespan, routers, WebSocket
│   │   ├── config.py              # pydantic-settings
│   │   ├── core/
│   │   │   ├── redis_client.py    # pool + Lua script registration (EVALSHA, SCRIPT LOAD on boot)
│   │   │   ├── rate_limiter.py    # sliding window log (+ sliding window counter, token bucket for benchmarks)
│   │   │   ├── budget.py          # reserve / extend / reconcile wrappers around Lua
│   │   │   ├── tokens.py          # input estimation, pricing, cost calc
│   │   │   ├── security.py        # virtual keys, JWT, trusted-proxy IP extraction
│   │   │   ├── telemetry.py       # event schema + publisher
│   │   │   ├── fair_queue.py      # weighted fair queuing + load shedding
│   │   │   ├── provider_gate.py   # provider capacity gate (RPM/TPM/concurrency, 429-aware)
│   │   │   ├── agent_guard.py     # per-run budgets + loop breaker (circuit breaker states)
│   │   │   └── semantic_cache.py  # pgvector cache + safety/shadow evaluation
│   │   ├── lua/
│   │   │   ├── rate_limit_sliding_window.lua
│   │   │   ├── budget_reserve.lua
│   │   │   ├── budget_extend.lua
│   │   │   ├── budget_reconcile.lua
│   │   │   └── provider_gate.lua
│   │   ├── policy/                # PURE, clock-injectable policy logic shared by live path AND simulator
│   │   │   ├── models.py          # Policy dataclasses (tiers, limits, routing, cache thresholds, queue weights)
│   │   │   └── engine.py          # pure functions: decide(request_ctx, state, policy, now) -> Decision
│   │   ├── providers/
│   │   │   ├── base.py            # Provider protocol: build_request, parse_stream, extract_usage
│   │   │   ├── openai_compat.py
│   │   │   ├── anthropic.py
│   │   │   └── mock.py
│   │   ├── proxy/
│   │   │   └── forwarder.py       # streaming forwarder, disconnect handling, hop-by-hop header stripping
│   │   ├── api/
│   │   │   ├── chat_routes.py     # /v1/chat/completions
│   │   │   ├── admin_routes.py    # keys, tiers, budgets, policies, IP bans
│   │   │   ├── replay_routes.py   # trace upload, run simulation, fetch reports
│   │   │   └── ws_routes.py       # /ws/telemetry
│   │   ├── replay/
│   │   │   ├── trace.py           # trace schema, recorder, redaction
│   │   │   ├── simulator.py       # discrete-event simulator, virtual clock
│   │   │   └── report.py          # metrics + diff between baseline and candidate
│   │   └── models/
│   │       ├── schemas.py
│   │       └── db_models.py
│   ├── cli/
│   │   └── taurus.py              # `taurus replay ...`, `taurus keys ...`
│   └── tests/
│       ├── unit/
│       ├── integration/
│       ├── property/              # hypothesis tests for budget invariants
│       ├── chaos/                 # kill-mid-stream, redis restart, clock skew
│       └── load/                  # k6/locust scripts
├── mock_llm/
│   ├── Dockerfile
│   └── server.py                  # OpenAI- and Anthropic-shaped mock: SSE streaming, configurable
│                                  # token counts, latency, error/429 injection, usage reporting
├── scripts/
│   ├── bench/                     # benchmark runners → docs/benchmarks.md
│   └── gen_traffic.py             # synthetic multi-tenant trace generator for replay demos
├── policies/
│   ├── current.yaml
│   └── candidate.example.yaml
└── frontend/
    ├── Dockerfile
    ├── package.json
    └── src/
        ├── App.tsx
        ├── types/telemetry.ts
        ├── hooks/useTelemetrySocket.ts
        └── components/
            ├── KpiCards.tsx
            ├── TrafficChart.tsx
            ├── LiveEventFeed.tsx
            ├── SpendBudgetPanel.tsx      # budgets, reserved vs spent, burn rate
            ├── RuleConfigPanel.tsx
            ├── ReplayLab.tsx             # upload trace, pick baseline/candidate, diff report
            ├── QueueFairnessPanel.tsx    # queue depth per tier, Jain's fairness index, shed counts
            ├── AgentRunsPanel.tsx        # active runs, breaker state, loop trips
            └── CacheQualityPanel.tsx     # hit rate vs estimated false-hit rate curve
```

---

## 5. Core Specifications

### 5.1 Request Rate Limiter (Sliding Window Log, atomic, Redis server time)

Per-caller **request** limiting. Runs as one Lua script via `EVALSHA`. **Use Redis `TIME`, not a gateway-supplied timestamp** (multiple gateway instances have clock skew).

- Key: `rl:{<tier>:<identifier>}` (ZSET; the braces are a hash tag for Redis Cluster)
- ARGV: `[1]=window_ms`, `[2]=limit`, `[3]=unique_request_id`

```lua
-- rate_limit_sliding_window.lua
local window = tonumber(ARGV[1])
local limit  = tonumber(ARGV[2])
local t      = redis.call('TIME')
local now    = t[1] * 1000 + math.floor(t[2] / 1000)

redis.call('ZREMRANGEBYSCORE', KEYS[1], 0, now - window)
local count = redis.call('ZCARD', KEYS[1])

if count < limit then
  redis.call('ZADD', KEYS[1], now, ARGV[3])
  redis.call('PEXPIRE', KEYS[1], window)
  return {1, limit - count - 1, 0, now}
else
  local oldest = redis.call('ZRANGE', KEYS[1], 0, 0, 'WITHSCORES')
  local retry_ms = tonumber(oldest[2]) + window - now
  return {0, 0, retry_ms, now}
end
```

Default request limits (overridable via Admin API; stored in Redis, source of truth in Postgres):
`anonymous` 10/60s · `free` 30/60s · `pro` 120/60s · `enterprise` 600/60s.

Also implement **sliding-window counter** and **token bucket** variants in `rate_limiter.py` (behind a common interface) **only for the algorithm benchmark** in Phase 9 (accuracy vs. memory vs. latency). The sliding window log is the production default.

### 5.2 Headline Feature: Hard Spend Guarantees (Reserve → Stream → Reconcile)

**Problem:** output tokens are unknown at request time, so naive limiters either check-before and bill-after (can overspend, especially with concurrent streams) or are only approximate.

**Budgets** are per virtual key (and optionally per team/tier), per period (`daily`, `monthly`), in one of two units, configured per budget:
- `tokens` (integer tokens), or
- `usd_micro` (integer micro-dollars; **never floats**). Prices come from `config/pricing.yaml` (input/output/cached-input per 1M tokens, per model).

**Redis data model** (all keys share a hash tag `{key_id}` so the scripts are cluster-safe):
- `budget:{<key_id>}:<period_id>` → HASH `{limit, spent, reserved}`
- `resv:{<key_id>}` → HASH `req_id → reserved_amount`
- `resv_exp:{<key_id>}` → ZSET `req_id` scored by expiry (Redis ms)

**Reservation sizing:**
- `input_est = ceil(tiktoken_count(messages) * (1 + INPUT_SAFETY_MARGIN))`, default margin 10%; for non-OpenAI models use a conservative `chars/3` fallback.
- `max_out`: the request's `max_tokens`/`max_completion_tokens`; if absent, **the gateway injects the model's configured default cap** (so the worst case is always bounded).
- `reserve_amount = cost(input_est, max_out)` in the budget's unit.

**Two reservation modes** (config per tier; both must be implemented and tested):
1. `worst_case` (default): reserve `reserve_amount` up front; no mid-stream extension needed.
2. `incremental`: reserve `input_est + CHUNK` (default `CHUNK=256` output tokens); meter the stream; before the running output exceeds the reserved portion, call `budget_extend` for another chunk. **If extension is denied → terminate the stream** (see below). Higher utilization, more Redis calls.

**Lua scripts (all use Redis `TIME`; all idempotent per `req_id`):**

```lua
-- budget_reserve.lua
-- KEYS[1]=budget hash  KEYS[2]=resv hash  KEYS[3]=resv_exp zset
-- ARGV[1]=req_id  ARGV[2]=amount  ARGV[3]=ttl_ms
local t   = redis.call('TIME')
local now = t[1] * 1000 + math.floor(t[2] / 1000)

-- Reap expired reservations (bounded work per call)
local expired = redis.call('ZRANGEBYSCORE', KEYS[3], 0, now, 'LIMIT', 0, 100)
for _, id in ipairs(expired) do
  local amt = tonumber(redis.call('HGET', KEYS[2], id) or '0')
  if amt > 0 then redis.call('HINCRBY', KEYS[1], 'reserved', -amt) end
  redis.call('HDEL', KEYS[2], id)
  redis.call('ZREM', KEYS[3], id)
end

-- Idempotency: already reserved for this req_id
if redis.call('HEXISTS', KEYS[2], ARGV[1]) == 1 then return {1, 0} end

local limit    = tonumber(redis.call('HGET', KEYS[1], 'limit'))
local spent    = tonumber(redis.call('HGET', KEYS[1], 'spent') or '0')
local reserved = tonumber(redis.call('HGET', KEYS[1], 'reserved') or '0')
local amount   = tonumber(ARGV[2])

if limit == nil then return {-1, 0} end                       -- no budget configured
if spent + reserved + amount > limit then
  return {0, limit - spent - reserved}                         -- denied, remaining
end

redis.call('HINCRBY', KEYS[1], 'reserved', amount)
redis.call('HSET',    KEYS[2], ARGV[1], amount)
redis.call('ZADD',    KEYS[3], now + tonumber(ARGV[3]), ARGV[1])
return {1, limit - spent - reserved - amount}
```

```lua
-- budget_extend.lua  (incremental mode)
-- Same KEYS. ARGV[1]=req_id ARGV[2]=extra_amount ARGV[3]=ttl_ms
-- If reservation missing (expired/reaped) -> return {-2, 0}.
-- If spent + reserved + extra > limit -> return {0, remaining}.
-- Else HINCRBY budget.reserved extra; HINCRBY resv[req_id] extra; ZADD new expiry; return {1, remaining}.
```

```lua
-- budget_reconcile.lua
-- KEYS same. ARGV[1]=req_id  ARGV[2]=actual_amount
-- If reservation exists:
--    reserved_amt = HGET resv req_id
--    HINCRBY budget reserved -reserved_amt ; HINCRBY budget spent actual
--    HDEL resv req_id ; ZREM resv_exp req_id
--    return {1, reserved_amt - actual}       -- positive = refunded; negative = overage (see below)
-- If reservation is gone (expired & reaped, or duplicate call):
--    if first time for this req_id (track in a short-lived `settled:{key}` SET with TTL):
--        HINCRBY budget spent actual ; return {2, 0}   -- late settle, counted as spend
--    else return {3, 0}                                -- duplicate, no-op
```

**Forwarder behavior:**
1. After reserve success, forward upstream with streaming. For OpenAI-compatible upstreams inject `stream_options: {"include_usage": true}`; for Anthropic read usage from `message_start` / `message_delta` events.
2. **Mid-stream metering:** maintain a running output-token estimate from content deltas (tokenizer if available, else `chars/4`). In `incremental` mode, extend before crossing the reserved amount.
3. **Mid-stream cutoff:** when extension is denied (or an admin sets the budget to 0 mid-stream), stop forwarding upstream bytes, close the upstream connection, send the client a terminal SSE event `data: {"error":{"code":"stream_terminated_budget", ...}}` then `[DONE]`, and reconcile with the tokens actually emitted.
4. **Always reconcile in `finally`** (wrap in `asyncio.shield`): normal completion, upstream error, client disconnect, or cutoff. On disconnect/cutoff where provider usage is unavailable, settle with `input_est + tokens_streamed_so_far` (conservative).
5. Reservations carry a TTL (`RESERVATION_TTL_MS`, default = request timeout + 30s) so a crashed gateway cannot leak budget; the reaper runs inside `budget_reserve`.

**Documented invariants** (put in `docs/invariants.md`, each linked to its test):
- **I1 (no over-reservation):** at all times, `spent + reserved <= limit` in Redis. *Test:* property test with hundreds of concurrent reserve/extend/reconcile ops.
- **I2 (no leak):** after all requests terminate (including killed gateways) and TTLs elapse, `reserved == 0`.
- **I3 (bounded overshoot):** provider-billed spend ≤ `limit + E`, where `E = Σ over in-flight streams (input-estimation error + CHUNK + tokens generated between cutoff decision and upstream close)`. Measure and report empirical `E` from the chaos tests; state the bound precisely in the README.
- **I4 (idempotent settlement):** duplicate reconcile calls never double-count.
- **I5 (clock independence):** results are identical when gateway clocks are skewed ±60s (tests inject skew).

### 5.3 Response Headers & Errors

Every response (proxied, cached, or rejected) includes:
`X-RateLimit-Limit`, `X-RateLimit-Remaining`, `X-RateLimit-Reset` (unix seconds), `Retry-After` (on 429/503), `X-Taurus-Budget-Remaining`, `X-Taurus-Request-Id`, `X-Taurus-Cache` (`HIT|MISS|BYPASS`), `X-Gateway-Latency-Ms` (time inside Taurus before the first upstream byte).

Errors use OpenAI-style JSON `{"error": {"message", "type", "code"}}` with codes:
`rate_limit_exceeded` (429), `budget_exceeded` (402 or 429, configurable), `stream_terminated_budget` (in-stream), `agent_loop_detected` (409), `agent_run_budget_exceeded` (429), `queue_timeout` (503), `upstream_unavailable` (502/503), `ip_blocked` (403), `unauthorized` (401).

### 5.4 Authentication, Tiers, Virtual Keys
- Virtual keys: `sk-taurus-<random>`; store only a hash (SHA-256) + prefix in Postgres; cache `key_hash → {key_id, tier, budgets, allowed_models}` in Redis.
- JWT optional: `sub`, `tier` claims; reject `alg: none` and algorithm confusion (pin the algorithm per config).
- Anonymous requests: keyed by client IP; **only trust `X-Forwarded-For` from configured `TRUSTED_PROXIES`**, otherwise use the socket peer address.
- Tiers: `anonymous`, `free`, `pro`, `enterprise` with: request rate limit, token/$ budgets, allowed models, queue weight, reservation mode, fail-open/closed behavior.
- `/auth/token` mock issuer (dev only, behind `ENV=dev`).

### 5.5 Telemetry Schema
After every request (allowed, blocked, cached, terminated) publish JSON to Redis channel `taurus:telemetry`; the `/ws/telemetry` endpoint broadcasts to dashboards. Use bounded per-client send queues; **drop oldest** on slow clients (never block the request path).

```json
{
  "timestamp": "2026-12-17T20:30:00.123Z",
  "request_id": "req_9f8a7b6c",
  "run_id": "run_42",
  "client_ip": "192.168.1.42",
  "subject": "key_101",
  "tier": "pro",
  "provider": "openai",
  "model": "gpt-4o-mini",
  "method": "POST",
  "path": "/v1/chat/completions",
  "status_code": 200,
  "decision": "ALLOWED",
  "block_reason": null,
  "cache": "MISS",
  "input_tokens": 812,
  "output_tokens": 244,
  "reserved_tokens": 1836,
  "cost_usd_micro": 1920,
  "stream_terminated": false,
  "queue_wait_ms": 14.2,
  "gateway_latency_ms": 2.4,
  "upstream_ttfb_ms": 410.7,
  "total_latency_ms": 2210.5
}
```
`decision` ∈ `ALLOWED | RATE_LIMITED | BUDGET_DENIED | CACHE_HIT | QUEUE_SHED | LOOP_TRIPPED | RUN_BUDGET_DENIED | TERMINATED_BUDGET | UPSTREAM_ERROR | IP_BLOCKED`.

### 5.6 Mock LLM (`/mock_llm`) — required for deterministic tests
- OpenAI-shaped `/v1/chat/completions` and Anthropic-shaped `/v1/messages`, streaming SSE and non-streaming.
- Query/header-controlled behavior: tokens to emit, inter-token delay, time-to-first-byte, error injection (429/500/timeouts, mid-stream disconnect), configurable `usage` numbers (including **wrong/missing usage** to test conservative settlement), and deterministic responses for cache tests.
- Optional per-instance rate limit that returns 429 + `Retry-After` (drives the fair-queue and provider-gate tests).

---

## 6. Optional-but-Included Extensions

### 6.1 Policy Replay & Backtesting ("git diff for gateway policy")

**Goal:** record real traffic, then replay it offline against a *candidate* policy to show projected cost, blocks, latency, cache hit rate, and fairness vs. the *baseline* policy — before shipping.

**Design requirements**
- `app/policy/engine.py` is **pure**: `decide(request_ctx, state, policy, now) -> (Decision, new_state)`. No I/O, no wall clock. The live path calls it with Redis-backed state; the simulator calls it with in-memory state and a **virtual clock**. This is what makes replay trustworthy — same logic, two backends.
- **Trace format** (JSONL, one line per request; recorded at the end of each request when `TRACE_RECORDING=on`):
  `{ts_ms, key_id_hash, tier, model, input_tokens, output_tokens, ttfb_ms, total_ms, cache_decision, embedding_ref?, run_id?, status}`.
  Raw prompts are **not** stored by default; optional redacted prompts / embeddings for cache simulation are opt-in. Include a redaction hook and a documented privacy note.
- **Policy file** (`policies/*.yaml`): tier limits, budgets, reservation mode, queue weights, cache similarity threshold, routing/fallback rules, loop-breaker thresholds.
- **Simulator**: discrete-event, virtual clock, deterministic given a seed. Models: request rate limit, budget reserve/settle (using recorded token counts as ground truth), provider capacity (RPM/TPM) with queueing, cache hits (replaying recorded embeddings against the candidate threshold), loop breaker.
- **Report** (JSON + rendered in `ReplayLab.tsx`): per tier and overall — requests blocked %, budget denials, estimated spend (USD), queue wait p50/p95/p99, shed count, cache hit rate, Jain's fairness index, plus a **diff table** baseline vs candidate with deltas.
- **CLI:** `taurus replay --trace traces/week1.jsonl --baseline policies/current.yaml --candidate policies/candidate.yaml --out report.json`
- **Differential test (critical):** run the same trace through (a) live gateway + mock LLM with accelerated time and (b) the simulator; assert aggregate decisions match within a stated tolerance. Also property-test that the simulator's rate-limiter/budget logic equals the Lua scripts' behavior on random sequences.
- `scripts/gen_traffic.py` generates a realistic multi-tenant synthetic trace (diurnal pattern, a noisy tenant, an agent loop, bursty free-tier traffic) for demos and tests.

### 6.2 Fair Queuing Under Provider Throttling

**Goal:** when the provider (or a configured provider capacity) is saturated, degrade gracefully by tier weight instead of first-come-first-served.

- `provider_gate`: Redis-coordinated capacity (RPM, TPM, max concurrency per provider/model; refreshed from provider `x-ratelimit-*` / `Retry-After` headers when present). Admission is attempted after the budget reserve; if no capacity, the request enters the fair queue.
- `fair_queue`: **weighted fair queuing** (virtual finish time) across tiers/tenants, per-instance queues with weights from the tier config (default `enterprise 8 : pro 4 : free 2 : anonymous 1`). Within a tenant, FIFO.
- **Load shedding / admission control:** each tier has a `max_queue_wait_ms`; if projected wait exceeds it, shed immediately with `503 queue_timeout` + `Retry-After` (don't hold sockets pointlessly). **Release the budget reservation on shed.**
- **Backpressure signal:** provider 429s reduce the gate's effective capacity (AIMD-style: multiplicative decrease, additive increase).
- **Metrics:** queue depth per tier, queue wait histogram, shed count, and **Jain's fairness index** over weighted throughput. Expose in telemetry and `QueueFairnessPanel.tsx`.
- **Acceptance test:** with the mock provider capped at N req/s, a noisy `free` tenant sending 10× its share must not reduce `enterprise` throughput below its weighted share; fairness index above a documented threshold.

### 6.3 Agent Run Budgets & Loop Breaker

**Goal:** stop runaway agents per *run*, not just per key.

- Callers may send `X-Taurus-Run-Id` (else derive from an optional `metadata.run_id` field; if absent, the run guard is skipped).
- **Per-run limits** (policy-configurable): max total tokens/USD, max LLM calls, max wall-clock duration, max spend velocity (USD per minute).
- **Loop detection:** keep a rolling window of the last `N` request fingerprints per run (hash of normalized last user/tool message + tool-call names/args). Trip when the same fingerprint (or embedding similarity ≥ threshold) appears `K` times within the window.
- **Circuit breaker states** per run: `CLOSED → OPEN → HALF_OPEN`. `OPEN` returns `409 agent_loop_detected` (or `429 agent_run_budget_exceeded`) with a structured body explaining which limit tripped and how to reset. `HALF_OPEN` allows one probe after a cool-down.
- State lives in Redis (`run:{<run_id>}` hash + list), with TTL; checks in a Lua script where atomicity matters.
- `AgentRunsPanel.tsx`: active runs, spend, call counts, breaker state, trip history.

### 6.4 Semantic Cache Safety

**Goal:** report and control the **false-hit rate**, not only the hit rate.

- Store entries in Postgres/pgvector. **Cache eligibility** (otherwise `BYPASS`): `temperature <= CACHE_MAX_TEMP`, no tools/function calls, not flagged by guardrails, not streaming-only-if-disabled, request header `X-Taurus-Cache: bypass` not set.
- **Cache key namespace** = `tenant_id + model + hash(system prompt) + hash(relevant params)`. Never share across tenants (poisoning/leakage protection).
- Lookup: nearest neighbor by cosine similarity ≥ `similarity_threshold`; TTL + max entries per tenant with LRU eviction.
- **Shadow evaluation:** on a configurable sample (e.g. 5%) of cache hits, *also* call the real model asynchronously (no budget bypass: it uses a gateway-owned "shadow" budget with a hard cap) and score agreement between cached and fresh responses (embedding similarity of responses, and optionally an LLM-judge). Record `(similarity, agreed: bool)`.
- **Threshold calibration job:** from shadow data compute **hit rate vs. estimated false-hit rate** by threshold; auto-select the lowest threshold whose estimated false-hit rate ≤ `TARGET_FALSE_HIT_RATE` (default 2%), with human-approval mode.
- `CacheQualityPanel.tsx`: curve of hit rate vs. false-hit rate, current threshold, shadow sample counts.
- Embeddings: use a small local model (e.g. `sentence-transformers`) or a provider embeddings endpoint, behind an interface; the mock mode uses deterministic fake embeddings so tests are reproducible.

---

## 7. Hardening Checklist (must be done, not optional)
- Redis `TIME` in every Lua script (no gateway clocks) — tested with injected skew (I5).
- Explicit fail-open/fail-closed policy per component (§3), with tests that stop Redis and assert behavior.
- Upstream timeouts (connect/read/total), connection pool limits, retries only for idempotent/non-streamed failures, circuit breaker per provider.
- Strip hop-by-hop headers; stream bodies without buffering; propagate client disconnect to upstream cancellation.
- Trusted-proxy handling for `X-Forwarded-For`; reject spoofed headers from untrusted peers.
- Postgres audit/trace writes are **async and batched** off the request path, with bounded buffers and drop-with-metric.
- Secrets only via env/`.env` (never in repo); provider keys never logged; redact `Authorization` in all logs.
- Structured JSON logs with `request_id`; OpenTelemetry spans for each pipeline stage.

---

## 8. Testing & Verification Requirements

| Area | What to test |
|---|---|
| Rate limiter | window boundary accuracy, burst correctness under `asyncio.gather` (e.g. 1000 concurrent), retry-after accuracy, clock-skew independence |
| Budgets (property tests with `hypothesis`) | random interleavings of reserve/extend/reconcile/expiry preserve **I1, I2, I4** |
| Spend under concurrency | N concurrent streams against a small budget; assert provider-billed total ≤ `limit + E` (I3); report empirical E |
| Mid-stream cutoff | budget lowered mid-stream → stream terminated with `stream_terminated_budget`, reconciled correctly |
| Chaos | kill gateway mid-stream (reservation expires, I2 holds); Redis restart; mock upstream disconnects, missing/wrong `usage` |
| Auth | JWT alg confusion, tampered tokens, key revocation, spoofed `X-Forwarded-For` |
| Fair queue | weighted-share and fairness-index assertions with noisy neighbor; shed releases reservation |
| Loop breaker | deterministic loop fixtures trip at K; healthy agent traces never trip (false-positive test) |
| Cache | tenant isolation, ineligible requests bypass, calibration picks threshold meeting target on synthetic labeled data |
| Replay | simulator ≡ Lua behavior (property test); live-vs-sim differential test on a shared trace |

**Benchmarks (`scripts/bench`, results written to `docs/benchmarks.md` with machine specs and methodology):**
1. Gateway overhead (excluding upstream): p50/p95/p99 for the full pipeline with a zero-latency mock; single instance and 2 instances.
2. Throughput (req/s) at fixed CPU, with and without the budget path.
3. Rate-limit algorithm comparison: sliding window log vs. sliding window counter vs. token bucket — accuracy (error vs. ideal), Redis memory per key, latency.
4. Budget path cost: added latency of reserve + reconcile; `worst_case` vs `incremental`.
5. Empirical overshoot bound `E` under concurrency/chaos.
Report honestly. Do not claim numbers that were not measured.

---

## 9. Dashboard (React Command Center)
Pages/tabs: **Overview** (KPI cards: total requests, block rate, avg gateway overhead, spend, cache hit rate; allowed-vs-blocked time series) · **Live Feed** · **Spend & Budgets** (limit, spent, reserved, burn rate, projected exhaustion) · **Rules** (tier limits, budgets, IP bans, reservation mode; changes take effect live) · **Replay Lab** · **Queue & Fairness** · **Agent Runs** · **Cache Quality**.
`useTelemetrySocket` must auto-reconnect with exponential backoff and keep a bounded in-memory buffer (e.g. last 2,000 events). All TypeScript types in `types/telemetry.ts` mirror backend Pydantic schemas.

---

## 10. Phased Build Plan (Instructions for the IDE)

Each phase lists **scope**, **acceptance criteria**, and a **copy-paste prompt**. Commit after each phase. Do not skip the tests.

### Phase 0 — Infrastructure & Skeleton  *(P0)*
**Scope:** `docker-compose.yml` (redis:7-alpine, pgvector/pgvector:pg16, gateway, mock-llm, frontend, optional nginx LB for 2 gateway replicas); FastAPI skeleton with lifespan, config, async Redis pool, Lua script loader; mock LLM with streaming SSE; health endpoints.
**Acceptance:** `docker compose up` brings everything healthy; `curl` to gateway `/healthz` OK; mock LLM streams SSE with configurable token count/delay.
> **Prompt:** *"Implement Phase 0 of SPEC.md: docker-compose with redis, pgvector postgres, gateway, mock-llm and frontend placeholders; FastAPI app skeleton (config via pydantic-settings, lifespan creating a redis.asyncio pool, a Lua script registry that SCRIPT LOADs on boot); and the mock_llm service per §5.6 with OpenAI-shaped streaming. Add pytest fixtures that start against docker-compose Redis. Do not implement rate limiting yet."*

### Phase 1 — Streaming Proxy + Request Rate Limiter  *(P0)*
**Scope:** `/v1/chat/completions` with streaming and non-streaming passthrough to OpenAI-compatible provider (mock first); `rate_limit_sliding_window.lua` using `TIME`; response headers; trusted-proxy IP extraction; hop-by-hop stripping; upstream timeouts; disconnect handling; hardening items in §7 that apply.
**Acceptance:** 1000 concurrent requests against limit 100 allow exactly 100 within a window (±0); headers correct; clock-skew test passes; client disconnect cancels upstream.
> **Prompt:** *"Implement Phase 1 from SPEC.md §5.1, §5.3 and §7: streaming reverse proxy for /v1/chat/completions to the mock provider via httpx, the sliding-window Lua rate limiter using Redis TIME, X-RateLimit-* headers, trusted-proxy IP handling, and tests for concurrency (asyncio.gather), window boundaries, retry-after accuracy and clock skew. Stream without buffering and cancel upstream on client disconnect."*

### Phase 2 — Virtual Keys, Tiers, Admin API, Failure Policy  *(P0)*
**Scope:** Postgres models; hashed virtual keys; optional JWT; tiers; Redis cache of keys/tiers; `/admin` CRUD (keys, tiers, budgets, IP bans) with admin auth; fail-open/closed policy per §3; second provider adapter (Anthropic Messages) behind the `Provider` protocol.
**Acceptance:** keys authenticate and map to tiers; live rule changes take effect without restart; stopping Redis behaves per policy table (tested); Anthropic adapter passes the same proxy tests via the mock.
> **Prompt:** *"Implement Phase 2 from SPEC.md §5.4 and §3 failure policy: SQLAlchemy async models, hashed virtual keys, JWT verification with pinned algorithm, tier resolution through Redis cache with Postgres fallback, admin CRUD, IP bans, and an Anthropic provider adapter. Add tests for key revocation, JWT alg confusion, spoofed X-Forwarded-For, and Redis-down behavior per tier."*

### Phase 3 — Hard Spend Guarantees  *(P0 — headline feature)*
**Scope:** pricing config; token estimation; `budget_reserve/extend/reconcile.lua`; `budget.py`; forwarder integration (reserve before forward, meter stream, extend in incremental mode, cutoff, reconcile in shielded `finally`); both reservation modes; usage extraction for OpenAI-compat and Anthropic; conservative settlement when usage is missing; `docs/invariants.md` (I1–I5).
**Acceptance:** all property tests (I1, I2, I4) pass; concurrency test shows I3 holds with measured `E`; mid-stream cutoff works; killing the gateway mid-stream leaks no budget after TTL; skew test (I5) passes.
> **Prompt:** *"Implement Phase 3 from SPEC.md §5.2 exactly: the three Lua scripts using Redis TIME, budget.py wrappers, reservation sizing, worst_case and incremental modes, mid-stream metering and cutoff with a terminal SSE error event, and reconcile in an asyncio.shield'd finally. Then write hypothesis property tests for invariants I1, I2, I4, a concurrency test for I3 that reports the empirical overshoot, chaos tests (kill mid-stream, missing/wrong usage, Redis restart), and docs/invariants.md mapping each invariant to its test."*

### Phase 4 — Telemetry & React Command Center  *(P0)*
**Scope:** telemetry publisher (§5.5), `/ws/telemetry` with bounded queues + drop-oldest, OpenTelemetry/Prometheus metrics; React dashboard tabs: Overview, Live Feed, Spend & Budgets, Rules.
**Acceptance:** dashboard updates live under load; slow WebSocket client does not slow requests (tested); budgets panel shows reserved vs spent in real time; rule edits apply live.
> **Prompt:** *"Implement Phase 4 from SPEC.md §5.5 and §9 (Overview, Live Feed, Spend & Budgets, Rules tabs): Redis pub/sub telemetry, WebSocket broadcaster with bounded per-client queues and drop-oldest, auto-reconnecting useTelemetrySocket hook, Recharts traffic chart and KPI cards, and a rule configuration panel wired to the admin API. Mirror Pydantic schemas in TypeScript types."*

### Phase 5 — Policy Replay & Backtesting  *(P1)*
**Scope:** refactor decision logic into pure `policy/engine.py` (shared by live and sim); trace recorder + redaction; discrete-event simulator with virtual clock; report + diff; CLI; `gen_traffic.py`; Replay Lab UI; differential tests.
**Acceptance:** `taurus replay` produces a deterministic report for a seed; simulator ≡ Lua behavior (property test); live-vs-sim differential test within tolerance; Replay Lab shows baseline vs candidate diff.
> **Prompt:** *"Implement Phase 5 from SPEC.md §6.1: extract pure, clock-injectable policy logic into app/policy/engine.py and make the live path call it; build the trace recorder with redaction, the discrete-event simulator with a virtual clock, the report/diff generator, the `taurus replay` CLI, scripts/gen_traffic.py, the ReplayLab.tsx page, and tests proving the simulator matches the Lua scripts (property test) and the live gateway (differential test)."*

### Phase 6 — Fair Queuing & Load Shedding  *(P2)*
**Scope:** `provider_gate` + `provider_gate.lua`; `fair_queue` WFQ; shedding with reservation release; AIMD on provider 429s; metrics + `QueueFairnessPanel.tsx`; add queue/fairness models to the simulator.
**Acceptance:** noisy-neighbor test meets weighted-share and fairness-index thresholds; shed releases reservations (I2 still holds); simulator reproduces queue metrics.
> **Prompt:** *"Implement Phase 6 from SPEC.md §6.2: provider capacity gate in Redis (RPM/TPM/concurrency) with AIMD reaction to provider 429s, a weighted fair queue across tiers, load shedding with queue_timeout 503 and Retry-After, release of budget reservations on shed, Jain's fairness index metric, the QueueFairnessPanel, and tests using the mock provider with a capacity cap and a noisy tenant. Extend the simulator with the same queue model."*

### Phase 7 — Agent Run Guard & Loop Breaker  *(P2)*
**Scope:** `agent_guard.py` + Redis state; per-run limits; fingerprinting and loop detection; breaker states; `AgentRunsPanel.tsx`; add to simulator.
**Acceptance:** loop fixtures trip at K; healthy-agent fixtures never trip; limits enforced atomically under concurrency; half-open probe works.
> **Prompt:** *"Implement Phase 7 from SPEC.md §6.3: X-Taurus-Run-Id handling, per-run token/USD/call/duration/velocity limits, rolling fingerprint loop detection, CLOSED/OPEN/HALF_OPEN breaker with structured error bodies, Redis state with TTL, the AgentRunsPanel, and tests with deterministic loop and non-loop traces including a false-positive test."*

### Phase 8 — Semantic Cache with Safety Metrics  *(P2)*
**Scope:** pgvector cache, eligibility rules, tenant namespacing, TTL/LRU; shadow evaluation with capped shadow budget; calibration job; `CacheQualityPanel.tsx`; simulator support for cache threshold what-ifs.
**Acceptance:** cross-tenant isolation test; ineligible requests bypass; calibration selects a threshold meeting the target false-hit rate on a labeled synthetic set; shadow spend never exceeds its cap.
> **Prompt:** *"Implement Phase 8 from SPEC.md §6.4: pgvector-backed semantic cache behind an embeddings interface (deterministic fake embeddings in tests), eligibility rules, per-tenant namespaces, TTL and LRU eviction, shadow evaluation on a sampled subset of hits using a hard-capped shadow budget, a calibration job that picks the lowest threshold meeting TARGET_FALSE_HIT_RATE, and the CacheQualityPanel showing the hit-rate vs false-hit-rate curve."*

### Phase 9 — Benchmarks, Chaos, Docs  *(P0 — do not skip)*
**Scope:** all benchmarks in §8; load tests (k6/locust); complete chaos suite; README with positioning, architecture diagram, invariants summary, benchmark results, limitations; ADRs.
**Acceptance:** `docs/benchmarks.md` generated by scripts with machine specs; README states every guarantee with its bound and test; "Known limitations" section is honest.
> **Prompt:** *"Implement Phase 9 from SPEC.md §8: benchmark scripts for gateway overhead, throughput, rate-limit algorithm comparison (sliding log vs sliding counter vs token bucket), budget-path cost, and empirical overshoot bound; k6 or locust load scripts; the full chaos suite; then generate docs/benchmarks.md and finish the README (positioning, architecture, invariants with test links, benchmark tables, limitations). Report only measured numbers."*

---

## 11. Priority & Scope Guidance
- **Must ship:** Phases 0–4 and 9. Phase 3 is the story.
- **Strong differentiator:** Phase 5 (replay).
- **Extensions (cut from the end if time runs out):** Phase 6 → 7 → 8.
- A smaller, correct, well-measured project beats a larger one with unproven claims.

## 12. Definition of Done
- [ ] `docker compose up` runs the whole system; 2 gateway replicas share state correctly
- [ ] Every invariant in `docs/invariants.md` is linked to a passing test
- [ ] Benchmarks reproducible via `scripts/bench`, results documented with methodology
- [ ] Dashboard shows live traffic, spend/budgets, and (if built) replay, queue, agent, cache panels
- [ ] README has positioning, architecture, guarantees with precise bounds, benchmark tables, limitations
- [ ] No claim in the docs that isn't backed by a test or a measurement

## 13. Agent Working Rules
- Python: type hints everywhere, `ruff` + `mypy --strict` on `app/`, `black` formatting; TypeScript `strict` mode.
- All Redis state transitions that affect correctness live in Lua; no read-modify-write from Python.
- Money is **integer micro-USD**; tokens are integers; never use floats for budgets.
- No wall-clock time in `policy/` or Lua; time is injected (Python) or `TIME` (Lua).
- Write the test first for every invariant; commit message format: `phase-N: <what>`.
- When making a non-obvious decision, add `docs/adr/NNN-title.md` (context, decision, consequences).
- Do not add dependencies without a one-line justification in the ADR or PR description.
