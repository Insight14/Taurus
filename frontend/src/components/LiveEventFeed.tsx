import { useState } from "react";
import type { TelemetryEvent } from "../types/telemetry";

interface Props {
  events: TelemetryEvent[];
}

const DECISION_COLORS: Record<string, string> = {
  ALLOWED: "bg-emerald-500/15 text-emerald-300 border-emerald-500/30",
  CACHE_HIT: "bg-cyan-500/15 text-cyan-300 border-cyan-500/30",
  RATE_LIMITED: "bg-amber-500/15 text-amber-300 border-amber-500/30",
  BUDGET_DENIED: "bg-rose-500/15 text-rose-300 border-rose-500/30",
  TERMINATED_BUDGET: "bg-rose-500/20 text-rose-200 border-rose-500/40",
  IP_BLOCKED: "bg-red-500/15 text-red-300 border-red-500/30",
  UPSTREAM_ERROR: "bg-orange-500/15 text-orange-300 border-orange-500/30",
};

export function LiveEventFeed({ events }: Props) {
  const [filterDecision, setFilterDecision] = useState<string>("ALL");

  const filtered = events
    .filter((e) => filterDecision === "ALL" || e.decision === filterDecision)
    .slice(-100)
    .reverse();

  return (
    <div className="rounded-xl border border-slate-800 bg-slate-900/70 p-4">
      <div className="mb-3 flex flex-wrap items-center justify-between gap-2">
        <h3 className="text-sm font-semibold text-slate-200">
          Live Request Stream ({filtered.length})
        </h3>
        <select
          value={filterDecision}
          onChange={(e) => setFilterDecision(e.target.value)}
          className="rounded-lg border border-slate-700 bg-slate-950 px-2.5 py-1 text-xs text-slate-200"
        >
          <option value="ALL">All Decisions</option>
          <option value="ALLOWED">ALLOWED</option>
          <option value="RATE_LIMITED">RATE_LIMITED</option>
          <option value="BUDGET_DENIED">BUDGET_DENIED</option>
          <option value="TERMINATED_BUDGET">TERMINATED_BUDGET</option>
          <option value="CACHE_HIT">CACHE_HIT</option>
          <option value="IP_BLOCKED">IP_BLOCKED</option>
          <option value="UPSTREAM_ERROR">UPSTREAM_ERROR</option>
        </select>
      </div>

      <div className="overflow-x-auto">
        <table className="w-full text-left text-xs">
          <thead className="border-b border-slate-800 text-slate-400">
            <tr>
              <th className="py-2 pr-3">Time</th>
              <th className="py-2 pr-3">Subject / Tier</th>
              <th className="py-2 pr-3">Model</th>
              <th className="py-2 pr-3">Decision</th>
              <th className="py-2 pr-3">Status</th>
              <th className="py-2 pr-3">Tokens (In/Out)</th>
              <th className="py-2 pr-3">Cost</th>
              <th className="py-2">GW / Total ms</th>
            </tr>
          </thead>
          <tbody className="divide-y divide-slate-800/70 text-slate-300">
            {filtered.map((ev) => (
              <tr key={ev.request_id} className="hover:bg-slate-800/40">
                <td className="py-2 pr-3 font-mono text-slate-400">
                  {ev.timestamp.slice(11, 23)}
                </td>
                <td className="py-2 pr-3">
                  <span className="font-medium text-slate-200">{ev.subject}</span>{" "}
                  <span className="text-slate-500">({ev.tier})</span>
                </td>
                <td className="py-2 pr-3 font-mono">{ev.model}</td>
                <td className="py-2 pr-3">
                  <span
                    className={`inline-block rounded border px-1.5 py-0.5 text-[10px] font-medium ${
                      DECISION_COLORS[ev.decision] ??
                      "bg-slate-700/40 text-slate-300 border-slate-600"
                    }`}
                  >
                    {ev.decision}
                  </span>
                </td>
                <td className="py-2 pr-3 font-mono">{ev.status_code}</td>
                <td className="py-2 pr-3 font-mono">
                  {ev.input_tokens}/{ev.output_tokens}
                </td>
                <td className="py-2 pr-3 font-mono">
                  ${(ev.cost_usd_micro / 1_000_000).toFixed(5)}
                </td>
                <td className="py-2 font-mono text-slate-400">
                  {ev.gateway_latency_ms.toFixed(2)} / {ev.total_latency_ms.toFixed(1)}
                </td>
              </tr>
            ))}
            {filtered.length === 0 && (
              <tr>
                <td colSpan={8} className="py-6 text-center text-slate-500">
                  No matching events yet.
                </td>
              </tr>
            )}
          </tbody>
        </table>
      </div>
    </div>
  );
}
