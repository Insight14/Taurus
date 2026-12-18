# Taurus Shield Benchmarks

All numbers below were measured locally via `scripts/bench/run_benchmarks.py` against live Redis, PostgreSQL, separate-process `uvicorn` gateways, and zero-delay `mock_llm`.

## Environment & Methodology
- **OS / Arch:** Darwin 24.6.0 (arm64)
- **Logical CPUs:** 10
- **Python:** 3.11.14
- **Redis:** 8.12.2
- **Workload:** 160 requests at concurrency 8 against separate-process `mock_llm` (4 output tokens, 0 ms delay); 150+100 boundary calls (1000ms window, 600ms sleep) for rate-limiter comparison; 30 concurrent SSE streams against a 300-token budget for overshoot bound `E`.

## 1. Gateway Overhead & Throughput

| Configuration | Throughput (req/s) | Gateway Overhead p50 (ms) | Gateway Overhead p95 (ms) | Gateway Overhead p99 (ms) | End-to-End p99 (ms) |
|---|---:|---:|---:|---:|---:|
| 1 instance · no budget | 870.7 | 3.583 | 4.666 | 5.952 | 15.727 |
| 1 instance · `worst_case` budget | 754.9 | 5.032 | 5.992 | 6.561 | 14.779 |
| 1 instance · `incremental` budget | 756.8 | 5.092 | 5.835 | 6.206 | 14.844 |
| 2 instances · `worst_case` budget | 1216.7 | 2.412 | 3.499 | 4.18 | 11.947 |

## 2. Rate-Limit Algorithm Comparison

| Algorithm | Initial Burst Allowed (limit=100) | Extra Allowed @ +600ms (ideal=0) | Redis Memory / Key (bytes) | p50 (ms) | p95 (ms) | p99 (ms) |
|---|---:|---:|---:|---:|---:|---:|
| Sliding Window Log | 100 | 0 | 1538 | 0.134 | 0.354 | 0.676 |
| Sliding Window Counter | 100 | 39 | 57 | 0.133 | 0.339 | 0.498 |
| Token Bucket | 101 | 63 | 81 | 0.133 | 0.329 | 0.518 |

## 3. Empirical Overshoot Bound `E` (30 Concurrent Streams, Limit = 300 Tokens)

| Reservation Mode | Budget Limit | Settled Spend | Reserved Remaining | Empirical Overshoot `E` |
|---|---:|---:|---:|---:|
| `worst_case` | 300 | 252 | 0 | 0 |
| `incremental` | 300 | 252 | 0 | 0 |
