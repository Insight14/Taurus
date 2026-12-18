import { useCallback, useEffect, useState } from "react";
import { RefreshCw } from "lucide-react";
import type { AdminClient } from "../api/adminClient";
import type { BudgetSnapshotItem, TelemetryEvent } from "../types/telemetry";

interface Props {
  admin: AdminClient;
  events: TelemetryEvent[];
}

export function SpendBudgetPanel({ admin, events }: Props) {
  const [budgets, setBudgets] = useState<BudgetSnapshotItem[]>([]);
  const [error, setError] = useState<string | null>(null);

  const refresh = useCallback(async () => {
    try {
      const list = await admin.listBudgets();
      setBudgets(list);
      setError(null);
    } catch (err) {
      setError(err instanceof Error ? err.message : String(err));
    }
  }, [admin]);

  useEffect(() => {
    void refresh();
    const id = window.setInterval(() => void refresh(), 2500);
    return () => window.clearInterval(id);
  }, [refresh]);

  // Estimate live burn rate (USD/min) across last 60s of telemetry
  const nowMs = Date.now();
  const recentCostMicro = events
    .filter((e) => {
      const ts = Date.parse(e.timestamp);
      return Number.isFinite(ts) && nowMs - ts <= 60_000;
    })
    .reduce((acc, e) => acc + e.cost_usd_micro, 0);

  return (
    <div className="space-y-4">
      <div className="flex items-center justify-between rounded-xl border border-slate-800 bg-slate-900/70 p-4">
        <div>
          <h3 className="text-sm font-semibold text-slate-200">
            Hard Spend Budgets (Reserved vs Spent)
          </h3>
          <p className="text-xs text-slate-400">
            Current 60s burn rate:{" "}
            <span className="font-mono text-emerald-400">
              ${(recentCostMicro / 1_000_000).toFixed(5)} / min
            </span>
          </p>
        </div>
        <button
          onClick={() => void refresh()}
          className="inline-flex items-center gap-1.5 rounded-lg border border-slate-700 bg-slate-800 px-3 py-1.5 text-xs text-slate-200 hover:bg-slate-700"
        >
          <RefreshCw className="h-3.5 w-3.5" /> Refresh
        </button>
      </div>

      {error && (
        <div className="rounded-lg border border-rose-500/40 bg-rose-500/10 p-3 text-xs text-rose-300">
          {error}
        </div>
      )}

      <div className="grid grid-cols-1 gap-4 md:grid-cols-2">
        {budgets.map((b) => {
          const limit = b.limit ?? 0;
          const spentPct = limit > 0 ? Math.min(100, (b.spent / limit) * 100) : 0;
          const resvPct = limit > 0 ? Math.min(100 - spentPct, (b.reserved / limit) * 100) : 0;
          const fmt = (v: number) =>
            b.unit === "usd_micro" ? `$${(v / 1_000_000).toFixed(4)}` : `${v} tok`;

          return (
            <div
              key={b.key_id}
              className="rounded-xl border border-slate-800 bg-slate-900/70 p-4 space-y-2"
            >
              <div className="flex items-center justify-between">
                <div>
                  <div className="text-sm font-semibold text-slate-100">{b.name}</div>
                  <div className="text-xs text-slate-400 font-mono">
                    {b.key_id} · {b.tier} · {b.period_id}
                  </div>
                </div>
                <span className="rounded bg-slate-800 px-2 py-0.5 text-xs font-mono text-slate-300">
                  {b.limit !== null ? fmt(b.limit) : "unlimited"}
                </span>
              </div>

              <div className="h-2.5 w-full overflow-hidden rounded-full bg-slate-800 flex">
                <div
                  className="bg-emerald-500 transition-all"
                  style={{ width: `${spentPct}%` }}
                  title={`Spent: ${fmt(b.spent)}`}
                />
                <div
                  className="bg-amber-400 transition-all"
                  style={{ width: `${resvPct}%` }}
                  title={`Reserved: ${fmt(b.reserved)}`}
                />
              </div>

              <div className="flex justify-between text-xs text-slate-400 font-mono">
                <span className="text-emerald-400">Spent: {fmt(b.spent)}</span>
                <span className="text-amber-300">Reserved: {fmt(b.reserved)}</span>
                <span>
                  Remaining: {b.remaining !== null ? fmt(b.remaining) : "∞"}
                </span>
              </div>
            </div>
          );
        })}
        {budgets.length === 0 && (
          <div className="col-span-2 rounded-xl border border-slate-800 bg-slate-900/70 p-8 text-center text-sm text-slate-500">
            No active virtual keys with budgets yet. Create one in the Rules tab.
          </div>
        )}
      </div>
    </div>
  );
}
