"""Reproducible benchmark runner for Taurus Shield (§8), outputting docs/benchmarks.md."""

from __future__ import annotations

import asyncio
import math
import os
import platform
import socket
import subprocess
import sys
import time
from pathlib import Path

import httpx
from redis.asyncio import Redis

REPO_ROOT = Path(__file__).resolve().parents[2]
BACKEND_DIR = REPO_ROOT / "backend"
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))
if str(BACKEND_DIR) not in sys.path:
    sys.path.insert(0, str(BACKEND_DIR))

from app.core.rate_limiter import (  # noqa: E402
    SlidingWindowCounterLimiter,
    SlidingWindowLogLimiter,
    TokenBucketLimiter,
)
from app.core.redis_client import LuaScriptRegistry  # noqa: E402

ADMIN_HEADERS = {"X-Admin-Key": "taurus-admin-dev-secret"}
TEST_REDIS_URL = os.environ.get("TEST_REDIS_URL", "redis://localhost:6379/14")
TEST_DATABASE_URL = os.environ.get(
    "TEST_DATABASE_URL",
    "postgresql+asyncpg://taurus:taurus@localhost:5432/taurus_shield",
)


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def _pct(vals: list[float], p: float) -> float:
    if not vals:
        return 0.0
    s = sorted(vals)
    idx = min(len(s) - 1, max(0, math.ceil((p / 100.0) * len(s)) - 1))
    return s[idx]


async def _wait_healthy(url: str) -> None:
    async with httpx.AsyncClient() as c:
        for _ in range(100):
            try:
                r = await c.get(f"{url}/healthz", timeout=1.0)
                if r.status_code == 200:
                    return
            except Exception:
                pass
            await asyncio.sleep(0.05)
    raise RuntimeError(f"Service at {url} failed to become healthy")


async def bench_rate_limiters(redis: Redis) -> list[dict[str, object]]:
    await redis.flushdb()
    registry = LuaScriptRegistry(redis)
    await registry.load_all()

    limiters = [
        (
            "Sliding Window Log",
            SlidingWindowLogLimiter(registry),
            "swl",
            "rl:{bench:swl}",
        ),
        (
            "Sliding Window Counter",
            SlidingWindowCounterLimiter(registry),
            "swc",
            "rlc:{bench:swc}",
        ),
        ("Token Bucket", TokenBucketLimiter(registry), "tb", "rltb:{bench:tb}"),
    ]

    results: list[dict[str, object]] = []
    for name, lim, ident, redis_key in limiters:
        lat_ms: list[float] = []
        allowed = 0
        # Phase A: burst 150 requests inside a 1000ms window (limit=100)
        for i in range(150):
            t0 = time.perf_counter_ns()
            res = await lim.check(
                "bench", ident, limit=100, window_ms=1000, request_id=f"a{i}"
            )
            lat_ms.append((time.perf_counter_ns() - t0) / 1_000_000)
            if res.allowed:
                allowed += 1

        mem_bytes = int(await redis.memory_usage(redis_key) or 0)

        # Phase B: wait 600ms (still inside 1000ms sliding window; ideal allows 0 more),
        # then burst 100 more to measure boundary-crossing overshoot vs ideal sliding window.
        await asyncio.sleep(0.60)
        extra_allowed = 0
        for i in range(100):
            t0 = time.perf_counter_ns()
            res = await lim.check(
                "bench", ident, limit=100, window_ms=1000, request_id=f"b{i}"
            )
            lat_ms.append((time.perf_counter_ns() - t0) / 1_000_000)
            if res.allowed:
                extra_allowed += 1

        results.append(
            {
                "name": name,
                "p50_ms": round(_pct(lat_ms, 50), 3),
                "p95_ms": round(_pct(lat_ms, 95), 3),
                "p99_ms": round(_pct(lat_ms, 99), 3),
                "allowed_initial": allowed,
                "extra_allowed_600ms": extra_allowed,
                "redis_bytes": mem_bytes,
            }
        )
    return results


async def bench_gateway_pipeline() -> dict[str, object]:
    redis = Redis.from_url(TEST_REDIS_URL, decode_responses=True)
    await redis.flushdb()
    redis_info = await redis.info("server")

    rl_results = await bench_rate_limiters(redis)
    await redis.flushdb()

    mock_port = _free_port()
    gw1_port = _free_port()
    gw2_port = _free_port()
    mock_url = f"http://127.0.0.1:{mock_port}"
    url1 = f"http://127.0.0.1:{gw1_port}"
    url2 = f"http://127.0.0.1:{gw2_port}"

    py_bin = sys.executable
    base_env = os.environ.copy()
    base_env["PYTHONPATH"] = f"{BACKEND_DIR}:{REPO_ROOT}"
    base_env["ENV"] = "dev"
    base_env["REDIS_URL"] = TEST_REDIS_URL
    base_env["DATABASE_URL"] = TEST_DATABASE_URL
    base_env["OPENAI_BASE_URL"] = mock_url
    base_env["ANTHROPIC_BASE_URL"] = mock_url

    mock_proc = subprocess.Popen(
        [
            py_bin,
            "-m",
            "uvicorn",
            "mock_llm.server:app",
            "--host",
            "127.0.0.1",
            "--port",
            str(mock_port),
            "--log-level",
            "error",
        ],
        cwd=str(REPO_ROOT),
        env=base_env,
    )
    gw1_proc = subprocess.Popen(
        [
            py_bin,
            "-m",
            "uvicorn",
            "app.main:app",
            "--host",
            "127.0.0.1",
            "--port",
            str(gw1_port),
            "--log-level",
            "error",
        ],
        cwd=str(BACKEND_DIR),
        env=base_env,
    )
    gw2_proc = subprocess.Popen(
        [
            py_bin,
            "-m",
            "uvicorn",
            "app.main:app",
            "--host",
            "127.0.0.1",
            "--port",
            str(gw2_port),
            "--log-level",
            "error",
        ],
        cwd=str(BACKEND_DIR),
        env=base_env,
    )

    try:
        await _wait_healthy(mock_url)
        await _wait_healthy(url1)
        await _wait_healthy(url2)

        async with httpx.AsyncClient(timeout=15.0) as client:
            await client.put(
                f"{url1}/admin/tiers/enterprise",
                headers=ADMIN_HEADERS,
                json={"rpm_limit": 100_000, "reservation_mode": "worst_case"},
            )
            await client.put(
                f"{url1}/admin/tiers/pro",
                headers=ADMIN_HEADERS,
                json={"rpm_limit": 100_000, "reservation_mode": "incremental"},
            )
            await client.put(
                f"{url1}/admin/tiers/anonymous",
                headers=ADMIN_HEADERS,
                json={"rpm_limit": 100_000},
            )

            wc_key = (
                await client.post(
                    f"{url1}/admin/keys",
                    headers=ADMIN_HEADERS,
                    json={
                        "name": "bench-wc",
                        "tier": "enterprise",
                        "budget_unit": "usd_micro",
                        "budget_limit": 1_000_000_000,
                    },
                )
            ).json()["raw_key"]

            inc_key = (
                await client.post(
                    f"{url1}/admin/keys",
                    headers=ADMIN_HEADERS,
                    json={
                        "name": "bench-inc",
                        "tier": "pro",
                        "budget_unit": "usd_micro",
                        "budget_limit": 1_000_000_000,
                    },
                )
            ).json()["raw_key"]

            body = {
                "model": "gpt-4o-mini",
                "max_tokens": 32,
                "stream": False,
                "messages": [{"role": "user", "content": "benchmark"}],
            }

            # Warmup
            for _ in range(15):
                await client.post(
                    f"{url1}/v1/chat/completions",
                    headers={"Authorization": f"Bearer {wc_key}", "X-Mock-Tokens": "4"},
                    json=body,
                )
                await client.post(
                    f"{url2}/v1/chat/completions",
                    headers={"Authorization": f"Bearer {wc_key}", "X-Mock-Tokens": "4"},
                    json=body,
                )

            async def measure_latency_and_rps(
                urls: list[str],
                headers: dict[str, str],
                n: int = 160,
                concurrency: int = 8,
            ) -> dict[str, float]:
                gw_overheads: list[float] = []
                e2e_lat: list[float] = []
                sem = asyncio.Semaphore(concurrency)

                async def one(idx: int) -> None:
                    target = urls[idx % len(urls)]
                    async with sem:
                        t0 = time.perf_counter_ns()
                        r = await client.post(
                            f"{target}/v1/chat/completions",
                            headers=headers,
                            json=body,
                        )
                        elapsed_ms = (time.perf_counter_ns() - t0) / 1_000_000
                        if r.status_code == 200:
                            e2e_lat.append(elapsed_ms)
                            gw_overheads.append(
                                float(r.headers.get("X-Gateway-Latency-Ms", "0"))
                            )

                wall_start = time.perf_counter()
                await asyncio.gather(*[one(i) for i in range(n)])
                wall_s = time.perf_counter() - wall_start
                return {
                    "count": float(len(e2e_lat)),
                    "rps": round(len(e2e_lat) / max(0.001, wall_s), 1),
                    "gw_p50_ms": round(_pct(gw_overheads, 50), 3),
                    "gw_p95_ms": round(_pct(gw_overheads, 95), 3),
                    "gw_p99_ms": round(_pct(gw_overheads, 99), 3),
                    "e2e_p50_ms": round(_pct(e2e_lat, 50), 3),
                    "e2e_p95_ms": round(_pct(e2e_lat, 95), 3),
                    "e2e_p99_ms": round(_pct(e2e_lat, 99), 3),
                }

            single_no_budget = await measure_latency_and_rps(
                [url1], {"X-Mock-Tokens": "4"}
            )
            single_wc = await measure_latency_and_rps(
                [url1], {"Authorization": f"Bearer {wc_key}", "X-Mock-Tokens": "4"}
            )
            single_inc = await measure_latency_and_rps(
                [url1], {"Authorization": f"Bearer {inc_key}", "X-Mock-Tokens": "4"}
            )
            two_inst_wc = await measure_latency_and_rps(
                [url1, url2],
                {"Authorization": f"Bearer {wc_key}", "X-Mock-Tokens": "4"},
            )

            overshoot_results: list[dict[str, object]] = []
            for mode_name, tier_name in [
                ("worst_case", "enterprise"),
                ("incremental", "pro"),
            ]:
                limit_tok = 300
                k_data = (
                    await client.post(
                        f"{url1}/admin/keys",
                        headers=ADMIN_HEADERS,
                        json={
                            "name": f"overshoot-{mode_name}",
                            "tier": tier_name,
                            "budget_unit": "tokens",
                            "budget_limit": limit_tok,
                        },
                    )
                ).json()

                async def stream_one(k_raw: str) -> int:
                    async with client.stream(
                        "POST",
                        f"{url1}/v1/chat/completions",
                        headers={
                            "Authorization": f"Bearer {k_raw}",
                            "X-Mock-Tokens": "20",
                            "X-Mock-Delay-Ms": "2",
                        },
                        json={
                            "model": "gpt-4o-mini",
                            "max_tokens": 25,
                            "stream": True,
                            "messages": [{"role": "user", "content": "hi"}],
                        },
                    ) as resp:
                        if resp.status_code == 200:
                            async for _ in resp.aiter_lines():
                                pass
                        return resp.status_code

                await asyncio.gather(
                    *[stream_one(k_data["raw_key"]) for _ in range(30)]
                )
                snap = (
                    await client.get(
                        f"{url1}/admin/budgets/{k_data['id']}", headers=ADMIN_HEADERS
                    )
                ).json()
                overshoot_results.append(
                    {
                        "mode": mode_name,
                        "limit_tokens": limit_tok,
                        "spent_tokens": snap["spent"],
                        "reserved_after": snap["reserved"],
                        "empirical_E": max(0, snap["spent"] - limit_tok),
                    }
                )
    finally:
        for p in (gw1_proc, gw2_proc, mock_proc):
            p.terminate()
            try:
                p.wait(timeout=3)
            except subprocess.TimeoutExpired:
                p.kill()

    await redis.flushdb()
    await redis.aclose()

    return {
        "machine": {
            "os": f"{platform.system()} {platform.release()} ({platform.machine()})",
            "python": platform.python_version(),
            "cpu_count": os.cpu_count(),
            "redis_version": redis_info.get("redis_version", "unknown"),
        },
        "rate_limiters": rl_results,
        "single_no_budget": single_no_budget,
        "single_worst_case": single_wc,
        "single_incremental": single_inc,
        "two_instances_worst_case": two_inst_wc,
        "overshoot": overshoot_results,
    }


def _row(*cells: object) -> str:
    return "| " + " | ".join(str(c) for c in cells) + " |"


def render_markdown(data: dict[str, object]) -> str:
    m = data["machine"]  # type: ignore[index]
    s_nb = data["single_no_budget"]  # type: ignore[index]
    s_wc = data["single_worst_case"]  # type: ignore[index]
    s_inc = data["single_incremental"]  # type: ignore[index]
    two_wc = data["two_instances_worst_case"]  # type: ignore[index]
    rl = data["rate_limiters"]  # type: ignore[index]
    ov = data["overshoot"]  # type: ignore[index]

    lines = [
        "# Taurus Shield Benchmarks",
        "",
        "All numbers below were measured locally via `scripts/bench/run_benchmarks.py` "
        "against live Redis, PostgreSQL, separate-process `uvicorn` gateways, and `mock_llm`.",
        "",
        "## Environment & Methodology",
        f"- **OS / Arch:** {m['os']}",
        f"- **Logical CPUs:** {m['cpu_count']}",
        f"- **Python:** {m['python']}",
        f"- **Redis:** {m['redis_version']}",
        "- **Workload:** 160 requests at concurrency 8 against separate-process `mock_llm` "
        "(4 output tokens, 0 ms delay); 150+100 boundary calls (1000ms window, 600ms sleep) "
        "for rate-limiter comparison; 30 concurrent SSE streams against a 300-token budget.",
        "",
        "## 1. Gateway Overhead & Throughput",
        "",
        _row(
            "Configuration",
            "Throughput (req/s)",
            "Gateway p50 (ms)",
            "Gateway p95 (ms)",
            "Gateway p99 (ms)",
            "End-to-End p99 (ms)",
        ),
        "|---|---:|---:|---:|---:|---:|",
        _row(
            "1 instance · no budget",
            s_nb["rps"],
            s_nb["gw_p50_ms"],
            s_nb["gw_p95_ms"],
            s_nb["gw_p99_ms"],
            s_nb["e2e_p99_ms"],
        ),
        _row(
            "1 instance · `worst_case` budget",
            s_wc["rps"],
            s_wc["gw_p50_ms"],
            s_wc["gw_p95_ms"],
            s_wc["gw_p99_ms"],
            s_wc["e2e_p99_ms"],
        ),
        _row(
            "1 instance · `incremental` budget",
            s_inc["rps"],
            s_inc["gw_p50_ms"],
            s_inc["gw_p95_ms"],
            s_inc["gw_p99_ms"],
            s_inc["e2e_p99_ms"],
        ),
        _row(
            "2 instances · `worst_case` budget",
            two_wc["rps"],
            two_wc["gw_p50_ms"],
            two_wc["gw_p95_ms"],
            two_wc["gw_p99_ms"],
            two_wc["e2e_p99_ms"],
        ),
        "",
        "## 2. Rate-Limit Algorithm Comparison",
        "",
        _row(
            "Algorithm",
            "Initial Burst Allowed (limit=100)",
            "Extra Allowed @ +600ms (ideal=0)",
            "Redis Memory / Key (bytes)",
            "p50 (ms)",
            "p95 (ms)",
            "p99 (ms)",
        ),
        "|---|---:|---:|---:|---:|---:|---:|",
    ]
    for r in rl:  # type: ignore[attr-defined]
        lines.append(
            _row(
                r["name"],
                r["allowed_initial"],
                r["extra_allowed_600ms"],
                r["redis_bytes"],
                r["p50_ms"],
                r["p95_ms"],
                r["p99_ms"],
            )
        )

    lines.extend(
        [
            "",
            "## 3. Empirical Overshoot Bound `E` (30 Concurrent Streams, Limit = 300 Tokens)",
            "",
            _row(
                "Reservation Mode",
                "Budget Limit",
                "Settled Spend",
                "Reserved Remaining",
                "Empirical Overshoot `E`",
            ),
            "|---|---:|---:|---:|---:|",
        ]
    )
    for o in ov:  # type: ignore[attr-defined]
        lines.append(
            _row(
                f"`{o['mode']}`",
                o["limit_tokens"],
                o["spent_tokens"],
                o["reserved_after"],
                o["empirical_E"],
            )
        )

    lines.append("")
    return "\n".join(lines)


async def main() -> None:
    data = await bench_gateway_pipeline()
    md = render_markdown(data)
    out = REPO_ROOT / "docs" / "benchmarks.md"
    out.write_text(md, encoding="utf-8")
    print(f"Wrote measured benchmarks to {out}")


if __name__ == "__main__":
    asyncio.run(main())
