import { useCallback, useEffect, useState } from "react";
import { Check, RefreshCw, Sliders } from "lucide-react";
import {
  CartesianGrid,
  Legend,
  Line,
  LineChart,
  ResponsiveContainer,
  Tooltip,
  XAxis,
  YAxis,
} from "recharts";
import type { AdminClient } from "../api/adminClient";

interface Props {
  admin: AdminClient;
}

type CacheQuality = Awaited<ReturnType<AdminClient["getCacheQuality"]>>;

export function CacheQualityPanel({ admin }: Props) {
  const [data, setData] = useState<CacheQuality | null>(null);
  const [msg, setMsg] = useState<string | null>(null);

  const refresh = useCallback(async () => {
    try {
      setData(await admin.getCacheQuality());
    } catch {
      // ignore transient poll errors
    }
  }, [admin]);

  useEffect(() => {
    void refresh();
    const id = window.setInterval(() => void refresh(), 3000);
    return () => window.clearInterval(id);
  }, [refresh]);

  const handleCalibrate = async () => {
    const res = await admin.calibrateCache(false);
    setMsg(
      res.recommended_threshold !== null
        ? `Recommended threshold: ${res.recommended_threshold}`
        : "No threshold satisfies target false-hit rate yet.",
    );
    await refresh();
  };

  const handleApprove = async () => {
    const res = await admin.approveCacheThreshold();
    setMsg(
      res.applied
        ? `Applied threshold ${res.similarity_threshold}`
        : "No pending recommendation.",
    );
    await refresh();
  };

  return (
    <div className="space-y-4">
      <div className="flex flex-wrap items-center justify-between gap-2 rounded-xl border border-slate-800 bg-slate-900/70 p-4">
        <div>
          <h3 className="text-sm font-semibold text-slate-200">
            Semantic Cache Safety & Shadow Calibration
          </h3>
          {data && (
            <p className="text-xs text-slate-400">
              Threshold:{" "}
              <span className="font-mono text-sky-300">{data.config.similarity_threshold}</span> ·
              Entries: <span className="font-mono">{data.entry_count}</span> · Shadow samples:{" "}
              <span className="font-mono">{data.calibration.sample_count}</span> · Shadow spend:{" "}
              <span className="font-mono text-emerald-400">
                ${(data.shadow_budget.spent_usd_micro / 1_000_000).toFixed(5)} / $
                {(data.shadow_budget.cap_usd_micro / 1_000_000).toFixed(2)}
              </span>
            </p>
          )}
        </div>
        <div className="flex items-center gap-2">
          <button
            onClick={() => void handleCalibrate()}
            className="inline-flex items-center gap-1.5 rounded-lg bg-sky-600 px-3 py-1.5 text-xs font-medium text-white hover:bg-sky-500"
          >
            <Sliders className="h-3.5 w-3.5" /> Calibrate
          </button>
          {data?.pending_recommended_threshold !== null &&
            data?.pending_recommended_threshold !== undefined && (
              <button
                onClick={() => void handleApprove()}
                className="inline-flex items-center gap-1.5 rounded-lg bg-emerald-600 px-3 py-1.5 text-xs font-medium text-white hover:bg-emerald-500"
              >
                <Check className="h-3.5 w-3.5" /> Approve ({data.pending_recommended_threshold})
              </button>
            )}
          <button
            onClick={() => void refresh()}
            className="inline-flex items-center gap-1.5 rounded-lg border border-slate-700 bg-slate-800 px-3 py-1.5 text-xs text-slate-200 hover:bg-slate-700"
          >
            <RefreshCw className="h-3.5 w-3.5" /> Refresh
          </button>
        </div>
      </div>

      {msg && (
        <div className="rounded-lg border border-sky-500/30 bg-sky-500/10 px-3 py-2 text-xs text-sky-200">
          {msg}
        </div>
      )}

      {data && (
        <div className="rounded-xl border border-slate-800 bg-slate-900/70 p-4">
          <div className="mb-3 flex items-center justify-between">
            <h4 className="text-xs font-semibold uppercase text-slate-400">
              Hit Rate vs. Estimated False-Hit Rate Curve (Target ≤{" "}
              {(data.config.target_false_hit_rate * 100).toFixed(1)}%)
            </h4>
            <span className="text-xs font-mono text-slate-400">
              Recommended: {data.calibration.recommended_threshold ?? "—"}
            </span>
          </div>
          <div className="h-64 w-full">
            <ResponsiveContainer width="100%" height="100%">
              <LineChart data={data.calibration.curve}>
                <CartesianGrid strokeDasharray="3 3" stroke="#1e293b" />
                <XAxis dataKey="threshold" stroke="#64748b" fontSize={11} />
                <YAxis stroke="#64748b" fontSize={11} domain={[0, 1]} />
                <Tooltip
                  contentStyle={{
                    backgroundColor: "#0f172a",
                    borderColor: "#334155",
                    fontSize: "12px",
                  }}
                />
                <Legend />
                <Line
                  type="monotone"
                  dataKey="hit_rate"
                  name="Hit Rate"
                  stroke="#06b6d4"
                  strokeWidth={2}
                />
                <Line
                  type="monotone"
                  dataKey="estimated_false_hit_rate"
                  name="Est. False-Hit Rate"
                  stroke="#f43f5e"
                  strokeWidth={2}
                />
              </LineChart>
            </ResponsiveContainer>
          </div>
        </div>
      )}
    </div>
  );
}
