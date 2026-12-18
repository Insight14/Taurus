import { useCallback, useEffect, useState } from "react";
import { RefreshCw, RotateCcw } from "lucide-react";
import type { AdminClient } from "../api/adminClient";

interface Props {
  admin: AdminClient;
}

type AgentRunItem = Awaited<ReturnType<AdminClient["listAgentRuns"]>>[number];

const BREAKER_BADGE: Record<string, string> = {
  CLOSED: "bg-emerald-500/15 text-emerald-300 border-emerald-500/30",
  HALF_OPEN: "bg-amber-500/15 text-amber-300 border-amber-500/30",
  OPEN: "bg-rose-500/15 text-rose-300 border-rose-500/30",
};

export function AgentRunsPanel({ admin }: Props) {
  const [runs, setRuns] = useState<AgentRunItem[]>([]);

  const refresh = useCallback(async () => {
    try {
      setRuns(await admin.listAgentRuns());
    } catch {
      // ignore transient errors
    }
  }, [admin]);

  useEffect(() => {
    void refresh();
    const id = window.setInterval(() => void refresh(), 2500);
    return () => window.clearInterval(id);
  }, [refresh]);

  const handleReset = async (runId: string) => {
    await admin.resetAgentRun(runId);
    await refresh();
  };

  return (
    <div className="space-y-4">
      <div className="flex items-center justify-between rounded-xl border border-slate-800 bg-slate-900/70 p-4">
        <div>
          <h3 className="text-sm font-semibold text-slate-200">
            Agent Run Guard & Loop Circuit Breakers
          </h3>
          <p className="text-xs text-slate-400">
            Tracks per-run call/token/USD budgets and rolling fingerprint loop detection.
          </p>
        </div>
        <button
          onClick={() => void refresh()}
          className="inline-flex items-center gap-1.5 rounded-lg border border-slate-700 bg-slate-800 px-3 py-1.5 text-xs text-slate-200 hover:bg-slate-700"
        >
          <RefreshCw className="h-3.5 w-3.5" /> Refresh
        </button>
      </div>

      <div className="rounded-xl border border-slate-800 bg-slate-900/70 p-4 overflow-x-auto">
        <table className="w-full text-left text-xs">
          <thead className="border-b border-slate-800 text-slate-400">
            <tr>
              <th className="py-2 pr-3">Run ID</th>
              <th className="py-2 pr-3">Calls</th>
              <th className="py-2 pr-3">Tokens</th>
              <th className="py-2 pr-3">Spend</th>
              <th className="py-2 pr-3">Breaker</th>
              <th className="py-2 pr-3">Trips</th>
              <th className="py-2 pr-3">Last Reason</th>
              <th className="py-2">Action</th>
            </tr>
          </thead>
          <tbody className="divide-y divide-slate-800/70 font-mono">
            {runs.map((r) => (
              <tr key={r.run_id}>
                <td className="py-2 pr-3 text-slate-200">{r.run_id}</td>
                <td className="py-2 pr-3">{r.calls}</td>
                <td className="py-2 pr-3">{r.tokens}</td>
                <td className="py-2 pr-3">${(r.cost_usd_micro / 1_000_000).toFixed(5)}</td>
                <td className="py-2 pr-3">
                  <span
                    className={`inline-block rounded border px-1.5 py-0.5 text-[10px] font-medium ${
                      BREAKER_BADGE[r.breaker_state] ?? ""
                    }`}
                  >
                    {r.breaker_state}
                  </span>
                </td>
                <td className="py-2 pr-3">{r.trips}</td>
                <td className="py-2 pr-3 font-sans text-slate-400">{r.trip_reason || "—"}</td>
                <td className="py-2">
                  <button
                    onClick={() => void handleReset(r.run_id)}
                    className="inline-flex items-center gap-1 rounded bg-slate-800 px-2 py-0.5 text-slate-200 hover:bg-slate-700"
                  >
                    <RotateCcw className="h-3 w-3" /> Reset
                  </button>
                </td>
              </tr>
            ))}
            {runs.length === 0 && (
              <tr>
                <td colSpan={8} className="py-6 text-center font-sans text-slate-500">
                  No active agent runs recorded. Send requests with X-Taurus-Run-Id.
                </td>
              </tr>
            )}
          </tbody>
        </table>
      </div>
    </div>
  );
}
