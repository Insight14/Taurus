"""Taurus Shield CLI: `taurus replay ...` and `taurus keys ...`."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

import httpx

REPO_ROOT = Path(__file__).resolve().parents[2]
BACKEND_DIR = REPO_ROOT / "backend"
if str(BACKEND_DIR) not in sys.path:
    sys.path.insert(0, str(BACKEND_DIR))

from app.core.tokens import PricingTable  # noqa: E402
from app.policy.models import PolicyConfig  # noqa: E402
from app.replay.report import build_replay_report, summarize_simulation  # noqa: E402
from app.replay.simulator import simulate_trace  # noqa: E402
from app.replay.trace import parse_trace_jsonl  # noqa: E402


def cmd_replay(args: argparse.Namespace) -> int:
    trace_text = Path(args.trace).read_text(encoding="utf-8")
    records = parse_trace_jsonl(trace_text)
    baseline = PolicyConfig.from_yaml_file(args.baseline)
    candidate = PolicyConfig.from_yaml_file(args.candidate)
    pricing = PricingTable.from_yaml(args.pricing)

    base_sim = simulate_trace(records, baseline, pricing, seed=args.seed)
    cand_sim = simulate_trace(records, candidate, pricing, seed=args.seed)

    base_sum = summarize_simulation(
        base_sim,
        tier_weights={t: c.queue_weight for t, c in baseline.tiers.items()},
    )
    cand_sum = summarize_simulation(
        cand_sim,
        tier_weights={t: c.queue_weight for t, c in candidate.tiers.items()},
    )
    report = build_replay_report(base_sum, cand_sum)
    rendered = report.model_dump_json(indent=2)

    if args.out:
        out_path = Path(args.out)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(rendered + "\n", encoding="utf-8")
    else:
        print(rendered)
    return 0


def cmd_keys(args: argparse.Namespace) -> int:
    headers = {"X-Admin-Key": args.admin_key}
    base = args.url.rstrip("/")
    with httpx.Client(timeout=10.0) as client:
        if args.keys_cmd == "list":
            resp = client.get(f"{base}/admin/keys", headers=headers)
        elif args.keys_cmd == "create":
            resp = client.post(
                f"{base}/admin/keys",
                headers=headers,
                json={
                    "name": args.name,
                    "tier": args.tier,
                    "budget_unit": args.budget_unit,
                    "budget_limit": args.budget_limit,
                },
            )
        elif args.keys_cmd == "revoke":
            resp = client.delete(f"{base}/admin/keys/{args.key_id}", headers=headers)
        else:
            return 1
        resp.raise_for_status()
        print(json.dumps(resp.json(), indent=2))
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="taurus", description="Taurus Shield CLI")
    sub = parser.add_subparsers(dest="command", required=True)

    replay_p = sub.add_parser(
        "replay", help="Simulate baseline vs candidate policy on a trace"
    )
    replay_p.add_argument("--trace", required=True, help="Path to JSONL trace file")
    replay_p.add_argument(
        "--baseline", required=True, help="Path to baseline policy YAML"
    )
    replay_p.add_argument(
        "--candidate", required=True, help="Path to candidate policy YAML"
    )
    replay_p.add_argument(
        "--pricing", default=str(REPO_ROOT / "config" / "pricing.yaml")
    )
    replay_p.add_argument("--seed", type=int, default=42)
    replay_p.add_argument("--out", help="Output report JSON path")
    replay_p.set_defaults(func=cmd_replay)

    keys_p = sub.add_parser("keys", help="Manage virtual API keys via Admin API")
    keys_p.add_argument("--url", default="http://localhost:8000")
    keys_p.add_argument("--admin-key", default="taurus-admin-dev-secret")
    keys_sub = keys_p.add_subparsers(dest="keys_cmd", required=True)

    kl = keys_sub.add_parser("list", help="List keys")
    kl.set_defaults(func=cmd_keys)

    kc = keys_sub.add_parser("create", help="Create a key")
    kc.add_argument("--name", required=True)
    kc.add_argument("--tier", default="pro")
    kc.add_argument("--budget-unit", default="usd_micro")
    kc.add_argument("--budget-limit", type=int, default=None)
    kc.set_defaults(func=cmd_keys)

    kr = keys_sub.add_parser("revoke", help="Revoke a key")
    kr.add_argument("key_id")
    kr.set_defaults(func=cmd_keys)

    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    return int(args.func(args))


if __name__ == "__main__":
    raise SystemExit(main())
