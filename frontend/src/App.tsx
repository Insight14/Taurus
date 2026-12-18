import { useMemo, useState } from "react";
import { Shield } from "lucide-react";
import { AdminClient } from "./api/adminClient";
import { AgentRunsPanel } from "./components/AgentRunsPanel";
import { CacheQualityPanel } from "./components/CacheQualityPanel";
import { KpiCards } from "./components/KpiCards";
import { LiveEventFeed } from "./components/LiveEventFeed";
import { QueueFairnessPanel } from "./components/QueueFairnessPanel";
import { ReplayLab } from "./components/ReplayLab";
import { RuleConfigPanel } from "./components/RuleConfigPanel";
import { SpendBudgetPanel } from "./components/SpendBudgetPanel";
import { TrafficChart } from "./components/TrafficChart";
import { useTelemetrySocket } from "./hooks/useTelemetrySocket";

type TabId = "overview" | "feed" | "budgets" | "rules" | "replay" | "queue" | "runs" | "cache";

const API_BASE =
  (import.meta.env.VITE_API_BASE_URL as string | undefined) ?? "http://localhost:8000";
const WS_URL =
  (import.meta.env.VITE_WS_URL as string | undefined) ?? "ws://localhost:8000/ws/telemetry";
const ADMIN_KEY =
  (import.meta.env.VITE_ADMIN_KEY as string | undefined) ?? "taurus-admin-dev-secret";

export default function App() {
  const [tab, setTab] = useState<TabId>("overview");
  const { events, status, clearEvents } = useTelemetrySocket(WS_URL);
  const admin = useMemo(() => new AdminClient(API_BASE, ADMIN_KEY), []);

  const tabs: { id: TabId; label: string }[] = [
    { id: "overview", label: "Overview" },
    { id: "feed", label: "Live Feed" },
    { id: "budgets", label: "Spend & Budgets" },
    { id: "rules", label: "Rules" },
    { id: "replay", label: "Replay Lab" },
    { id: "queue", label: "Queue & Fairness" },
    { id: "runs", label: "Agent Runs" },
    { id: "cache", label: "Cache Quality" },
  ];

  const statusBadge =
    status === "connected"
      ? "bg-emerald-500/20 text-emerald-300 border-emerald-500/40"
      : status === "connecting"
        ? "bg-amber-500/20 text-amber-300 border-amber-500/40"
        : "bg-rose-500/20 text-rose-300 border-rose-500/40";

  return (
    <div className="min-h-screen bg-slate-950 text-slate-100">
      <header className="border-b border-slate-800 bg-slate-900/80 backdrop-blur">
        <div className="mx-auto flex max-w-7xl items-center justify-between px-4 py-3">
          <div className="flex items-center gap-2.5">
            <Shield className="h-6 w-6 text-sky-400" />
            <div>
              <h1 className="text-base font-bold tracking-tight text-white">Taurus Shield</h1>
              <p className="text-[11px] text-slate-400">
                LLM Gateway · Provable Spend Guarantees & Policy Backtesting
              </p>
            </div>
          </div>

          <div className="flex items-center gap-3">
            <span className={`rounded-full border px-2.5 py-0.5 text-xs font-medium ${statusBadge}`}>
              WS: {status}
            </span>
            <button
              onClick={clearEvents}
              className="rounded-lg border border-slate-700 bg-slate-800 px-2.5 py-1 text-xs text-slate-300 hover:bg-slate-700"
            >
              Clear Buffer ({events.length})
            </button>
          </div>
        </div>

        <nav className="mx-auto flex max-w-7xl gap-1 px-4">
          {tabs.map((t) => (
            <button
              key={t.id}
              onClick={() => setTab(t.id)}
              className={`border-b-2 px-4 py-2 text-xs font-medium transition ${
                tab === t.id
                  ? "border-sky-400 text-sky-300"
                  : "border-transparent text-slate-400 hover:text-slate-200"
              }`}
            >
              {t.label}
            </button>
          ))}
        </nav>
      </header>

      <main className="mx-auto max-w-7xl px-4 py-6 space-y-6">
        {tab === "overview" && (
          <>
            <KpiCards events={events} />
            <TrafficChart events={events} />
            <LiveEventFeed events={events.slice(-25)} />
          </>
        )}
        {tab === "feed" && <LiveEventFeed events={events} />}
        {tab === "budgets" && <SpendBudgetPanel admin={admin} events={events} />}
        {tab === "rules" && <RuleConfigPanel admin={admin} />}
        {tab === "replay" && <ReplayLab admin={admin} />}
        {tab === "queue" && <QueueFairnessPanel admin={admin} />}
        {tab === "runs" && <AgentRunsPanel admin={admin} />}
        {tab === "cache" && <CacheQualityPanel admin={admin} />}
      </main>
    </div>
  );
}
