import { useEffect, useState } from "react";
import { Play, Upload } from "lucide-react";
import type { AdminClient } from "../api/adminClient";
import type { ReplayReport } from "../types/telemetry";

interface Props {
  admin: AdminClient;
}

const SAMPLE_TRACE = [
  { ts_ms: 1766000000000, key_id_hash: "sha256:free_1", tier: "free", model: "gpt-4o-mini", input_tokens: 200, output_tokens: 100, max_output_tokens: 512, total_ms: 220, cache_eligible: true, cache_similarity: 0.95, temperature: 0.1 },
  { ts_ms: 1766000000100, key_id_hash: "sha256:free_1", tier: "free", model: "gpt-4o-mini", input_tokens: 220, output_tokens: 120, max_output_tokens: 512, total_ms: 240, cache_eligible: true, cache_similarity: 0.93, temperature: 0.1 },
  { ts_ms: 1766000000200, key_id_hash: "sha256:pro_1", tier: "pro", model: "gpt-4o-mini", input_tokens: 300, output_tokens: 150, max_output_tokens: 512, total_ms: 300, run_id: "run_1", fingerprint: "fp_a" },
  { ts_ms: 1766000000300, key_id_hash: "sha256:pro_1", tier: "pro", model: "gpt-4o-mini", input_tokens: 300, output_tokens: 150, max_output_tokens: 512, total_ms: 300, run_id: "run_1", fingerprint: "fp_a" },
  { ts_ms: 1766000000400, key_id_hash: "sha256:pro_1", tier: "pro", model: "gpt-4o-mini", input_tokens: 300, output_tokens: 150, max_output_tokens: 512, total_ms: 300, run_id: "run_1", fingerprint: "fp_a" },
  { ts_ms: 1766000000500, key_id_hash: "sha256:ent_1", tier: "enterprise", model: "gpt-4o", input_tokens: 500, output_tokens: 250, max_output_tokens: 1024, total_ms: 480, cache_eligible: true, cache_similarity: 0.70, temperature: 0.2 },
]
  .map((r) => JSON.stringify(r))
  .join("\n");

export function ReplayLab({ admin }: Props) {
  const [traceJsonl, setTraceJsonl] = useState(SAMPLE_TRACE);
  const [baselineYaml, setBaselineYaml] = useState("");
  const [candidateYaml, setCandidateYaml] = useState("");
  const [seed, setSeed] = useState(42);
  const [report, setReport] = useState<ReplayReport | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [running, setRunning] = useState(false);

  useEffect(() => {
    void admin
      .getDefaultPolicies()
      .then((res) => {
        setBaselineYaml(res.current_yaml);
        setCandidateYaml(res.candidate_yaml);
      })
      .catch(() => {});
  }, [admin]);

  const handleFileUpload = (e: React.ChangeEvent<HTMLInputElement>) => {
    const file = e.target.files?.[0];
    if (!file) return;
    void file.text().then((text) => setTraceJsonl(text));
  };

  const handleSimulate = async () => {
    setRunning(true);
    setError(null);
    try {
      const rep = await admin.simulateReplay({
        trace_jsonl: traceJsonl,
        baseline_yaml: baselineYaml,
        candidate_yaml: candidateYaml,
        seed,
      });
      setReport(rep);
    } catch (err) {
      setError(err instanceof Error ? err.message : String(err));
    } finally {
      setRunning(false);
    }
  };

  return (
    <div className="space-y-4">
      <div className="flex flex-wrap items-center justify-between gap-3 rounded-xl border border-slate-800 bg-slate-900/70 p-4">
        <div>
          <h3 className="text-sm font-semibold text-slate-200">
            Policy Replay & Backtesting Lab
          </h3>
          <p className="text-xs text-slate-400">
            Compare baseline vs candidate YAML policies on recorded JSONL traffic before shipping.
          </p>
        </div>
        <div className="flex items-center gap-2">
          <label className="inline-flex cursor-pointer items-center gap-1.5 rounded-lg border border-slate-700 bg-slate-800 px-3 py-1.5 text-xs text-slate-200 hover:bg-slate-700">
            <Upload className="h-3.5 w-3.5" />
            Upload JSONL
            <input type="file" accept=".jsonl,.txt" className="hidden" onChange={handleFileUpload} />
          </label>
          <input
            type="number"
            value={seed}
            onChange={(e) => setSeed(Number(e.target.value) || 42)}
            className="w-20 rounded-lg border border-slate-700 bg-slate-950 px-2 py-1.5 text-xs text-slate-200"
            title="RNG Seed"
          />
          <button
            onClick={() => void handleSimulate()}
            disabled={running}
            className="inline-flex items-center gap-1.5 rounded-lg bg-sky-600 px-3 py-1.5 text-xs font-medium text-white hover:bg-sky-500 disabled:opacity-50"
          >
            <Play className="h-3.5 w-3.5" />
            {running ? "Simulating..." : "Run Replay"}
          </button>
        </div>
      </div>

      {error && (
        <div className="rounded-lg border border-rose-500/40 bg-rose-500/10 p-3 text-xs text-rose-300">
          {error}
        </div>
      )}

      <div className="grid grid-cols-1 gap-4 lg:grid-cols-3">
        <div className="rounded-xl border border-slate-800 bg-slate-900/70 p-3">
          <div className="mb-1.5 text-xs font-semibold text-slate-300">Trace JSONL</div>
          <textarea
            value={traceJsonl}
            onChange={(e) => setTraceJsonl(e.target.value)}
            rows={10}
            className="w-full rounded border border-slate-700 bg-slate-950 p-2 font-mono text-[11px] text-slate-200"
          />
        </div>
        <div className="rounded-xl border border-slate-800 bg-slate-900/70 p-3">
          <div className="mb-1.5 text-xs font-semibold text-slate-300">Baseline Policy YAML</div>
          <textarea
            value={baselineYaml}
            onChange={(e) => setBaselineYaml(e.target.value)}
            rows={10}
            className="w-full rounded border border-slate-700 bg-slate-950 p-2 font-mono text-[11px] text-slate-200"
          />
        </div>
        <div className="rounded-xl border border-slate-800 bg-slate-900/70 p-3">
          <div className="mb-1.5 text-xs font-semibold text-slate-300">Candidate Policy YAML</div>
          <textarea
            value={candidateYaml}
            onChange={(e) => setCandidateYaml(e.target.value)}
            rows={10}
            className="w-full rounded border border-slate-700 bg-slate-950 p-2 font-mono text-[11px] text-slate-200"
          />
        </div>
      </div>

      {report && (
        <div className="rounded-xl border border-slate-800 bg-slate-900/70 p-4 space-y-4">
          <h4 className="text-sm font-semibold text-slate-200">
            Policy Diff Report (Seed: {report.baseline.seed})
          </h4>
          <div className="overflow-x-auto">
            <table className="w-full text-left text-xs">
              <thead className="border-b border-slate-800 text-slate-400">
                <tr>
                  <th className="py-2 pr-4">Metric</th>
                  <th className="py-2 pr-4">Baseline</th>
                  <th className="py-2 pr-4">Candidate</th>
                  <th className="py-2 pr-4">Delta</th>
                  <th className="py-2">Delta %</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-slate-800/70 font-mono">
                {report.diff_table.map((row) => (
                  <tr key={row.metric}>
                    <td className="py-2 pr-4 font-sans text-slate-200">{row.metric}</td>
                    <td className="py-2 pr-4">{row.baseline}</td>
                    <td className="py-2 pr-4">{row.candidate}</td>
                    <td
                      className={`py-2 pr-4 ${
                        row.delta > 0
                          ? "text-amber-300"
                          : row.delta < 0
                            ? "text-emerald-400"
                            : "text-slate-400"
                      }`}
                    >
                      {row.delta > 0 ? `+${row.delta}` : row.delta}
                    </td>
                    <td className="py-2 text-slate-400">
                      {row.delta_pct !== null ? `${row.delta_pct}%` : "—"}
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </div>
      )}
    </div>
  );
}
