import type {
  BudgetPeriod,
  BudgetSnapshotItem,
  BudgetUnit,
  IpBanInfo,
  ReplayReport,
  ReservationMode,
  TierSchema,
  VirtualKeyCreateResponse,
  VirtualKeyInfo,
} from "../types/telemetry";

export class AdminClient {
  constructor(
    private readonly baseUrl: string,
    private readonly adminKey: string,
  ) {}

  private async request<T>(path: string, init?: RequestInit): Promise<T> {
    const resp = await fetch(`${this.baseUrl.replace(/\/$/, "")}${path}`, {
      ...init,
      headers: {
        "Content-Type": "application/json",
        "X-Admin-Key": this.adminKey,
        ...(init?.headers ?? {}),
      },
    });
    if (!resp.ok) {
      const text = await resp.text();
      throw new Error(`Admin API ${resp.status}: ${text}`);
    }
    return (await resp.json()) as T;
  }

  listTiers(): Promise<TierSchema[]> {
    return this.request<TierSchema[]>("/admin/tiers");
  }

  updateTier(
    tierName: string,
    patch: Partial<{
      rpm_limit: number;
      reservation_mode: ReservationMode;
      fail_open_rate_limit: boolean;
      queue_weight: number;
    }>,
  ): Promise<TierSchema> {
    return this.request<TierSchema>(`/admin/tiers/${encodeURIComponent(tierName)}`, {
      method: "PUT",
      body: JSON.stringify(patch),
    });
  }

  listKeys(): Promise<VirtualKeyInfo[]> {
    return this.request<VirtualKeyInfo[]>("/admin/keys");
  }

  createKey(payload: {
    name: string;
    tier: string;
    budget_unit?: BudgetUnit | null;
    budget_limit?: number | null;
    budget_period?: BudgetPeriod;
  }): Promise<VirtualKeyCreateResponse> {
    return this.request<VirtualKeyCreateResponse>("/admin/keys", {
      method: "POST",
      body: JSON.stringify(payload),
    });
  }

  revokeKey(keyId: string): Promise<{ revoked: boolean; key_id: string }> {
    return this.request<{ revoked: boolean; key_id: string }>(
      `/admin/keys/${encodeURIComponent(keyId)}`,
      { method: "DELETE" },
    );
  }

  listBudgets(): Promise<BudgetSnapshotItem[]> {
    return this.request<BudgetSnapshotItem[]>("/admin/budgets");
  }

  updateBudget(
    keyId: string,
    payload: { budget_unit: BudgetUnit; budget_limit: number; budget_period: BudgetPeriod },
  ): Promise<VirtualKeyInfo> {
    return this.request<VirtualKeyInfo>(`/admin/budgets/${encodeURIComponent(keyId)}`, {
      method: "PUT",
      body: JSON.stringify(payload),
    });
  }

  listBans(): Promise<IpBanInfo[]> {
    return this.request<IpBanInfo[]>("/admin/bans");
  }

  addBan(ip: string, reason: string): Promise<IpBanInfo> {
    return this.request<IpBanInfo>("/admin/bans", {
      method: "POST",
      body: JSON.stringify({ ip, reason }),
    });
  }

  removeBan(ip: string): Promise<{ removed: boolean; ip: string }> {
    return this.request<{ removed: boolean; ip: string }>(
      `/admin/bans/${encodeURIComponent(ip)}`,
      { method: "DELETE" },
    );
  }

  getDefaultPolicies(): Promise<{ current_yaml: string; candidate_yaml: string }> {
    return this.request<{ current_yaml: string; candidate_yaml: string }>("/replay/policies");
  }

  simulateReplay(payload: {
    trace_jsonl: string;
    baseline_yaml: string;
    candidate_yaml: string;
    seed: number;
  }): Promise<ReplayReport> {
    return this.request<ReplayReport>("/replay/simulate", {
      method: "POST",
      body: JSON.stringify(payload),
    });
  }

  getQueueStats(): Promise<{
    jains_fairness_index: number;
    queue_wait_p50_ms: number;
    queue_wait_p95_ms: number;
    per_tier: Record<
      string,
      { weight: number; queue_depth: number; admitted: number; shed: number }
    >;
    provider_gates: Record<
      string,
      {
        rpm_limit: number;
        tpm_limit: number;
        max_concurrency: number;
        aimd_pct: number;
        active_concurrency: number;
      }
    >;
  }> {
    return this.request("/admin/queue-stats");
  }

  listAgentRuns(): Promise<
    Array<{
      run_id: string;
      calls: number;
      tokens: number;
      cost_usd_micro: number;
      breaker_state: "CLOSED" | "OPEN" | "HALF_OPEN";
      trips: number;
      trip_reason: string;
      started_ms: number;
    }>
  > {
    return this.request("/admin/agent-runs");
  }

  resetAgentRun(runId: string): Promise<{ reset: boolean; run_id: string }> {
    return this.request(`/admin/agent-runs/${encodeURIComponent(runId)}/reset`, {
      method: "POST",
    });
  }

  getCacheQuality(): Promise<{
    config: {
      enabled: boolean;
      similarity_threshold: number;
      max_temperature: number;
      shadow_sample_rate: number;
      shadow_budget_cap_usd_micro: number;
      target_false_hit_rate: number;
    };
    entry_count: number;
    pending_recommended_threshold: number | null;
    shadow_budget: {
      cap_usd_micro: number;
      spent_usd_micro: number;
      reserved_usd_micro: number;
    };
    calibration: {
      current_threshold: number;
      recommended_threshold: number | null;
      target_false_hit_rate: number;
      sample_count: number;
      applied: boolean;
      curve: Array<{
        threshold: number;
        total_above: number;
        false_hits_above: number;
        hit_rate: number;
        estimated_false_hit_rate: number;
      }>;
    };
  }> {
    return this.request("/admin/cache/quality");
  }

  calibrateCache(autoApply: boolean): Promise<{
    current_threshold: number;
    recommended_threshold: number | null;
    applied: boolean;
  }> {
    return this.request(`/admin/cache/calibrate?auto_apply=${autoApply ? "true" : "false"}`, {
      method: "POST",
    });
  }

  approveCacheThreshold(): Promise<{ applied: boolean; similarity_threshold: number }> {
    return this.request("/admin/cache/approve", { method: "POST" });
  }
}
