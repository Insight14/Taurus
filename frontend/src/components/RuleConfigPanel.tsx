import { useCallback, useEffect, useState } from "react";
import type { AdminClient } from "../api/adminClient";
import type {
  BudgetUnit,
  IpBanInfo,
  ReservationMode,
  TierSchema,
  VirtualKeyInfo,
} from "../types/telemetry";

interface Props {
  admin: AdminClient;
}

export function RuleConfigPanel({ admin }: Props) {
  const [tiers, setTiers] = useState<TierSchema[]>([]);
  const [keys, setKeys] = useState<VirtualKeyInfo[]>([]);
  const [bans, setBans] = useState<IpBanInfo[]>([]);
  const [statusMsg, setStatusMsg] = useState<string | null>(null);
  const [newKeyRaw, setNewKeyRaw] = useState<string | null>(null);

  const [keyName, setKeyName] = useState("agent-app");
  const [keyTier, setKeyTier] = useState("pro");
  const [keyUnit, setKeyUnit] = useState<BudgetUnit>("usd_micro");
  const [keyLimit, setKeyLimit] = useState("1000000");

  const [banIp, setBanIp] = useState("");
  const [banReason, setBanReason] = useState("manual block");

  const loadAll = useCallback(async () => {
    const [t, k, b] = await Promise.all([
      admin.listTiers(),
      admin.listKeys(),
      admin.listBans(),
    ]);
    setTiers(t);
    setKeys(k);
    setBans(b);
  }, [admin]);

  useEffect(() => {
    void loadAll().catch((e) => setStatusMsg(String(e)));
  }, [loadAll]);

  const handleTierSave = async (tier: TierSchema, rpm: number, mode: ReservationMode) => {
    await admin.updateTier(tier.name, { rpm_limit: rpm, reservation_mode: mode });
    setStatusMsg(`Updated tier '${tier.name}' live.`);
    await loadAll();
  };

  const handleCreateKey = async (e: React.FormEvent) => {
    e.preventDefault();
    const res = await admin.createKey({
      name: keyName,
      tier: keyTier,
      budget_unit: keyUnit,
      budget_limit: keyLimit ? Number(keyLimit) : null,
      budget_period: "daily",
    });
    setNewKeyRaw(res.raw_key);
    setStatusMsg(`Created key ${res.id}`);
    await loadAll();
  };

  const handleRevoke = async (keyId: string) => {
    await admin.revokeKey(keyId);
    setStatusMsg(`Revoked key ${keyId}`);
    await loadAll();
  };

  const handleAddBan = async (e: React.FormEvent) => {
    e.preventDefault();
    if (!banIp.trim()) return;
    await admin.addBan(banIp.trim(), banReason);
    setBanIp("");
    setStatusMsg(`Banned IP ${banIp}`);
    await loadAll();
  };

  const handleRemoveBan = async (ip: string) => {
    await admin.removeBan(ip);
    setStatusMsg(`Unbanned IP ${ip}`);
    await loadAll();
  };

  return (
    <div className="space-y-6">
      {statusMsg && (
        <div className="rounded-lg border border-sky-500/30 bg-sky-500/10 px-3 py-2 text-xs text-sky-200">
          {statusMsg}
        </div>
      )}

      {/* Tiers */}
      <div className="rounded-xl border border-slate-800 bg-slate-900/70 p-4">
        <h3 className="mb-3 text-sm font-semibold text-slate-200">
          Tier Limits & Reservation Modes (Live)
        </h3>
        <div className="grid grid-cols-1 gap-3 md:grid-cols-2 lg:grid-cols-4">
          {tiers.map((t) => (
            <TierCard key={t.name} tier={t} onSave={handleTierSave} />
          ))}
        </div>
      </div>

      {/* Create Key & List Keys */}
      <div className="rounded-xl border border-slate-800 bg-slate-900/70 p-4 space-y-4">
        <h3 className="text-sm font-semibold text-slate-200">Virtual Keys</h3>
        <form onSubmit={(e) => void handleCreateKey(e)} className="flex flex-wrap gap-2">
          <input
            value={keyName}
            onChange={(e) => setKeyName(e.target.value)}
            placeholder="Key name"
            className="rounded-lg border border-slate-700 bg-slate-950 px-3 py-1.5 text-xs text-slate-100"
          />
          <select
            value={keyTier}
            onChange={(e) => setKeyTier(e.target.value)}
            className="rounded-lg border border-slate-700 bg-slate-950 px-3 py-1.5 text-xs text-slate-100"
          >
            <option value="free">free</option>
            <option value="pro">pro</option>
            <option value="enterprise">enterprise</option>
          </select>
          <select
            value={keyUnit}
            onChange={(e) => setKeyUnit(e.target.value as BudgetUnit)}
            className="rounded-lg border border-slate-700 bg-slate-950 px-3 py-1.5 text-xs text-slate-100"
          >
            <option value="usd_micro">usd_micro</option>
            <option value="tokens">tokens</option>
          </select>
          <input
            value={keyLimit}
            onChange={(e) => setKeyLimit(e.target.value)}
            placeholder="Budget limit"
            className="w-32 rounded-lg border border-slate-700 bg-slate-950 px-3 py-1.5 text-xs text-slate-100"
          />
          <button
            type="submit"
            className="rounded-lg bg-sky-600 px-3 py-1.5 text-xs font-medium text-white hover:bg-sky-500"
          >
            Create Key
          </button>
        </form>

        {newKeyRaw && (
          <div className="rounded-lg border border-emerald-500/40 bg-emerald-500/10 p-2.5 text-xs text-emerald-200 font-mono">
            New Key (copy once): {newKeyRaw}
          </div>
        )}

        <div className="overflow-x-auto">
          <table className="w-full text-left text-xs">
            <thead className="border-b border-slate-800 text-slate-400">
              <tr>
                <th className="py-2 pr-3">ID</th>
                <th className="py-2 pr-3">Name</th>
                <th className="py-2 pr-3">Tier</th>
                <th className="py-2 pr-3">Budget</th>
                <th className="py-2 pr-3">Status</th>
                <th className="py-2">Action</th>
              </tr>
            </thead>
            <tbody className="divide-y divide-slate-800/70">
              {keys.map((k) => (
                <tr key={k.id}>
                  <td className="py-2 pr-3 font-mono">{k.id}</td>
                  <td className="py-2 pr-3">{k.name}</td>
                  <td className="py-2 pr-3">{k.tier}</td>
                  <td className="py-2 pr-3 font-mono">
                    {k.budget_limit !== null ? `${k.budget_limit} ${k.budget_unit}` : "tier default"}
                  </td>
                  <td className="py-2 pr-3">
                    <span className={k.is_active ? "text-emerald-400" : "text-rose-400"}>
                      {k.is_active ? "active" : "revoked"}
                    </span>
                  </td>
                  <td className="py-2">
                    {k.is_active && (
                      <button
                        onClick={() => void handleRevoke(k.id)}
                        className="rounded bg-rose-600/20 px-2 py-0.5 text-rose-300 hover:bg-rose-600/40"
                      >
                        Revoke
                      </button>
                    )}
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      </div>

      {/* IP Bans */}
      <div className="rounded-xl border border-slate-800 bg-slate-900/70 p-4 space-y-3">
        <h3 className="text-sm font-semibold text-slate-200">IP Blocklist</h3>
        <form onSubmit={(e) => void handleAddBan(e)} className="flex flex-wrap gap-2">
          <input
            value={banIp}
            onChange={(e) => setBanIp(e.target.value)}
            placeholder="IP address (e.g. 203.0.113.50)"
            className="rounded-lg border border-slate-700 bg-slate-950 px-3 py-1.5 text-xs text-slate-100"
          />
          <input
            value={banReason}
            onChange={(e) => setBanReason(e.target.value)}
            placeholder="Reason"
            className="rounded-lg border border-slate-700 bg-slate-950 px-3 py-1.5 text-xs text-slate-100"
          />
          <button
            type="submit"
            className="rounded-lg bg-rose-600 px-3 py-1.5 text-xs font-medium text-white hover:bg-rose-500"
          >
            Ban IP
          </button>
        </form>
        <div className="flex flex-wrap gap-2">
          {bans.map((b) => (
            <span
              key={b.ip}
              className="inline-flex items-center gap-2 rounded-lg border border-slate-700 bg-slate-950 px-2.5 py-1 text-xs"
            >
              <span className="font-mono text-rose-300">{b.ip}</span>
              <span className="text-slate-500">{b.reason}</span>
              <button
                onClick={() => void handleRemoveBan(b.ip)}
                className="text-slate-400 hover:text-white"
              >
                ×
              </button>
            </span>
          ))}
        </div>
      </div>
    </div>
  );
}

function TierCard({
  tier,
  onSave,
}: {
  tier: TierSchema;
  onSave: (tier: TierSchema, rpm: number, mode: ReservationMode) => Promise<void>;
}) {
  const [rpm, setRpm] = useState(String(tier.rpm_limit));
  const [mode, setMode] = useState<ReservationMode>(tier.reservation_mode);

  useEffect(() => {
    setRpm(String(tier.rpm_limit));
    setMode(tier.reservation_mode);
  }, [tier]);

  return (
    <div className="rounded-lg border border-slate-800 bg-slate-950/70 p-3 space-y-2">
      <div className="flex items-center justify-between">
        <span className="text-xs font-semibold uppercase text-slate-200">{tier.name}</span>
        <span className="text-[10px] text-slate-500">
          {tier.fail_open_rate_limit ? "fail-open" : "fail-closed"}
        </span>
      </div>
      <label className="block text-[11px] text-slate-400">
        RPM Limit
        <input
          type="number"
          value={rpm}
          onChange={(e) => setRpm(e.target.value)}
          className="mt-1 w-full rounded border border-slate-700 bg-slate-900 px-2 py-1 text-xs text-slate-100"
        />
      </label>
      <label className="block text-[11px] text-slate-400">
        Reservation Mode
        <select
          value={mode}
          onChange={(e) => setMode(e.target.value as ReservationMode)}
          className="mt-1 w-full rounded border border-slate-700 bg-slate-900 px-2 py-1 text-xs text-slate-100"
        >
          <option value="worst_case">worst_case</option>
          <option value="incremental">incremental</option>
        </select>
      </label>
      <button
        onClick={() => void onSave(tier, Number(rpm) || tier.rpm_limit, mode)}
        className="w-full rounded bg-slate-800 py-1 text-xs font-medium text-slate-200 hover:bg-slate-700"
      >
        Apply Live
      </button>
    </div>
  );
}
