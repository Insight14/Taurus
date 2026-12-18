import {
  Area,
  AreaChart,
  CartesianGrid,
  Legend,
  ResponsiveContainer,
  Tooltip,
  XAxis,
  YAxis,
} from "recharts";
import type { TelemetryEvent } from "../types/telemetry";

interface Props {
  events: TelemetryEvent[];
}

interface BucketPoint {
  bucket: string;
  allowed: number;
  blocked: number;
}

export function TrafficChart({ events }: Props) {
  const buckets = new Map<string, BucketPoint>();

  for (const ev of events) {
    const label = ev.timestamp.slice(11, 19); // HH:MM:SS
    let entry = buckets.get(label);
    if (!entry) {
      entry = { bucket: label, allowed: 0, blocked: 0 };
      buckets.set(label, entry);
    }
    if (ev.decision === "ALLOWED" || ev.decision === "CACHE_HIT") {
      entry.allowed += 1;
    } else {
      entry.blocked += 1;
    }
  }

  const data = Array.from(buckets.values()).slice(-60);

  return (
    <div className="rounded-xl border border-slate-800 bg-slate-900/70 p-4">
      <div className="mb-3 flex items-center justify-between">
        <h3 className="text-sm font-semibold text-slate-200">
          Live Traffic (Allowed vs Blocked)
        </h3>
        <span className="text-xs text-slate-400">1s buckets · last {data.length}s</span>
      </div>
      <div className="h-64 w-full">
        {data.length === 0 ? (
          <div className="flex h-full items-center justify-center text-sm text-slate-500">
            Waiting for gateway telemetry events...
          </div>
        ) : (
          <ResponsiveContainer width="100%" height="100%">
            <AreaChart data={data}>
              <CartesianGrid strokeDasharray="3 3" stroke="#1e293b" />
              <XAxis dataKey="bucket" stroke="#64748b" fontSize={11} />
              <YAxis stroke="#64748b" fontSize={11} allowDecimals={false} />
              <Tooltip
                contentStyle={{
                  backgroundColor: "#0f172a",
                  borderColor: "#334155",
                  fontSize: "12px",
                }}
              />
              <Legend />
              <Area
                type="monotone"
                dataKey="allowed"
                name="Allowed"
                stroke="#10b981"
                fill="#10b981"
                fillOpacity={0.2}
              />
              <Area
                type="monotone"
                dataKey="blocked"
                name="Blocked / Terminated"
                stroke="#f43f5e"
                fill="#f43f5e"
                fillOpacity={0.2}
              />
            </AreaChart>
          </ResponsiveContainer>
        )}
      </div>
    </div>
  );
}
