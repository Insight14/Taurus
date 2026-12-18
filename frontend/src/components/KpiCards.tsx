import { Activity, DollarSign, ShieldAlert, Zap, Database } from "lucide-react";
import type { TelemetryEvent } from "../types/telemetry";

interface Props {
  events: TelemetryEvent[];
}

export function KpiCards({ events }: Props) {
  const total = events.length;
  const blocked = events.filter((e) => e.decision !== "ALLOWED" && e.decision !== "CACHE_HIT").length;
  const blockRate = total > 0 ? (blocked / total) * 100 : 0;
  const avgGatewayMs =
    total > 0 ? events.reduce((acc, e) => acc + e.gateway_latency_ms, 0) / total : 0;
  const totalUsd =
    events.reduce((acc, e) => acc + e.cost_usd_micro, 0) / 1_000_000;
  const cacheHits = events.filter((e) => e.cache === "HIT").length;
  const cacheRate = total > 0 ? (cacheHits / total) * 100 : 0;

  const cards = [
    {
      label: "Total Requests",
      value: total.toLocaleString(),
      sub: `${blocked} blocked`,
      icon: Activity,
      color: "text-sky-400",
    },
    {
      label: "Block Rate",
      value: `${blockRate.toFixed(1)}%`,
      sub: "Rate / Budget / Guard",
      icon: ShieldAlert,
      color: blockRate > 20 ? "text-amber-400" : "text-emerald-400",
    },
    {
      label: "Avg Gateway Overhead",
      value: `${avgGatewayMs.toFixed(2)} ms`,
      sub: "Before upstream byte",
      icon: Zap,
      color: "text-violet-400",
    },
    {
      label: "Total Spend",
      value: `$${totalUsd.toFixed(4)}`,
      sub: "Integer micro-USD",
      icon: DollarSign,
      color: "text-emerald-400",
    },
    {
      label: "Cache Hit Rate",
      value: `${cacheRate.toFixed(1)}%`,
      sub: `${cacheHits} hits`,
      icon: Database,
      color: "text-cyan-400",
    },
  ];

  return (
    <div className="grid grid-cols-1 gap-4 sm:grid-cols-2 lg:grid-cols-5">
      {cards.map((c) => {
        const Icon = c.icon;
        return (
          <div
            key={c.label}
            className="rounded-xl border border-slate-800 bg-slate-900/70 p-4 shadow-sm"
          >
            <div className="flex items-center justify-between">
              <span className="text-xs font-medium uppercase tracking-wider text-slate-400">
                {c.label}
              </span>
              <Icon className={`h-4 w-4 ${c.color}`} />
            </div>
            <div className="mt-2 text-2xl font-semibold text-slate-100">{c.value}</div>
            <div className="mt-1 text-xs text-slate-500">{c.sub}</div>
          </div>
        );
      })}
    </div>
  );
}
