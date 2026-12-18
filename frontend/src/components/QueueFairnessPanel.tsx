import { useCallback, useEffect, useState } from "react";
import { RefreshCw } from "lucide-react";
import type { AdminClient } from "../api/adminClient";

interface Props {
  admin: AdminClient;
}

type QueueStats = Awaited<ReturnType<AdminClient["getQueueStats"]>>;

export function QueueFairnessPanel({ admin }: Props) {
  const [stats, setStats] = useState<QueueStats | null>(null);

  const refresh = useCallback(async () => {
    try {
      setStats(await admin.getQueueStats());
    } catch {
      // ignore transient poll errors
    }
  }, [admin]);

  useEffect(() => {
    void refresh();
    const id = window.setInterval(() => void refresh(), 2000);
    return () => window.clearInterval(id);
  }, [refresh]);

  return (
    <div className="space-y-4">
      <div className="flex items-center justify-between rounded-xl border border-slate-800 bg-slate-900/70 p-4">
        <div>
          <h3 className="text-sm font-semibold text-slate-200">
            Weighted Fair Queue & Provider Capacity Gates
          </h3>
          <p className="text-xs text-slate-400">
            Jain&apos;s Fairness Index:{" "}
            <span className="font-mono text-emerald-400">
              {stats ? stats.jains_fairness_index.toFixed(4) : "—"}
            </span>{" "}
            · Wait p50/p95:{" "}
            <span className="font-mono text-sky-300">
              {stats ? `${stats.queue_wait_p50_ms} / ${stats.queue_wait_p95_ms} ms` : "—"}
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

      {stats && (
        <div className="grid grid-cols-1 gap-4 lg:grid-cols-2">
          <div className="rounded-xl border border-slate-800 bg-slate-900/70 p-4">
            <h4 className="mb-3 text-xs font-semibold uppercase text-slate-400">
              Per-Tier Queue & Shedding
            </h4>
            <table className="w-full text-left text-xs">
              <thead className="border-b border-slate-800 text-slate-400">
                <tr>
                  <th className="py-2 pr-3">Tier</th>
                  <th className="py-2 pr-3">Weight</th>
                  <th className="py-2 pr-3">Depth</th>
                  <th className="py-2 pr-3">Admitted</th>
                  <th className="py-2">Shed</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-slate-800/70 font-mono">
                {Object.entries(stats.per_tier).map(([tier, row]) => (
                  <tr key={tier}>
                    <td className="py-2 pr-3 font-sans text-slate-200">{tier}</td>
                    <td className="py-2 pr-3">{row.weight}</td>
                    <td className="py-2 pr-3">{row.queue_depth}</td>
                    <td className="py-2 pr-3 text-emerald-400">{row.admitted}</td>
                    <td className="py-2 text-rose-400">{row.shed}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>

          <div className="rounded-xl border border-slate-800 bg-slate-900/70 p-4">
            <h4 className="mb-3 text-xs font-semibold uppercase text-slate-400">
              Provider Gates & AIMD Factor
            </h4>
            <div className="space-y-3">
              {Object.entries(stats.provider_gates).map(([prov, g]) => (
                <div
                  key={prov}
                  className="rounded-lg border border-slate-800 bg-slate-950/70 p-3 text-xs"
                >
                  <div className="flex items-center justify-between font-semibold text-slate-200">
                    <span className="uppercase">{prov}</span>
                    <span className="font-mono text-sky-300">AIMD: {g.aimd_pct}%</span>
                  </div>
                  <div className="mt-1.5 flex gap-4 font-mono text-slate-400">
                    <span>RPM cap: {g.rpm_limit || "∞"}</span>
                    <span>TPM cap: {g.tpm_limit || "∞"}</span>
                    <span>
                      Conc: {g.active_concurrency}/{g.max_concurrency || "∞"}
                    </span>
                  </div>
                </div>
              ))}
            </div>
          </div>
        </div>
      )}
    </div>
  );
}
