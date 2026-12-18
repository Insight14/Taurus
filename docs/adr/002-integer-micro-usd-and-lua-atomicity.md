# ADR 002: Integer Micro-USD Accounting and Single-Script Lua Atomicity

- **Status:** Accepted
- **Context:** Floating-point USD balances accumulate rounding drift under concurrent increments/decrements, and check-then-act patterns in Python create race conditions across multiple gateway replicas.
- **Decision:** All monetary budgets and pricing tables use integer micro-USD (`1 USD = 1,000,000 usd_micro`) with integer ceiling division (`(raw + 999_999) // 1_000_000`). All state transitions for rate limits, budget reservation/extension/reconciliation, provider capacity gates, and agent run circuit breakers execute inside single Redis Lua scripts using Redis server `TIME`.
- **Consequences:** Zero floating-point drift, zero gateway clock-skew sensitivity (`I5`), and strict atomicity across horizontally scaled gateway replicas.
