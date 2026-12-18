/** TypeScript types mirroring backend Pydantic schemas (`telemetry.py` and `schemas.py`). */

export type DecisionType =
  | "ALLOWED"
  | "RATE_LIMITED"
  | "BUDGET_DENIED"
  | "CACHE_HIT"
  | "QUEUE_SHED"
  | "LOOP_TRIPPED"
  | "RUN_BUDGET_DENIED"
  | "TERMINATED_BUDGET"
  | "UPSTREAM_ERROR"
  | "IP_BLOCKED";

export type CacheDecision = "HIT" | "MISS" | "BYPASS";
export type BudgetUnit = "tokens" | "usd_micro";
export type ReservationMode = "worst_case" | "incremental";
export type BudgetPeriod = "daily" | "monthly";

export interface TelemetryEvent {
  timestamp: string;
  request_id: string;
  run_id: string | null;
  client_ip: string;
  subject: string;
  tier: string;
  provider: string;
  model: string;
  method: string;
  path: string;
  status_code: number;
  decision: DecisionType;
  block_reason: string | null;
  cache: CacheDecision;
  input_tokens: number;
  output_tokens: number;
  reserved_tokens: number;
  cost_usd_micro: number;
  stream_terminated: boolean;
  queue_wait_ms: number;
  gateway_latency_ms: number;
  upstream_ttfb_ms: number;
  total_latency_ms: number;
}

export interface TierSchema {
  name: string;
  rpm_limit: number;
  window_ms: number;
  default_budget_unit: BudgetUnit;
  default_budget_limit: number | null;
  allowed_models: string[];
  queue_weight: number;
  max_queue_wait_ms: number;
  reservation_mode: ReservationMode;
  fail_open_rate_limit: boolean;
}

export interface VirtualKeyInfo {
  id: string;
  key_prefix: string;
  name: string;
  tier: string;
  allowed_models: string[];
  budget_unit: BudgetUnit | null;
  budget_limit: number | null;
  budget_period: BudgetPeriod;
  is_active: boolean;
  created_at: string | null;
}

export interface VirtualKeyCreateResponse extends VirtualKeyInfo {
  raw_key: string;
}

export interface BudgetSnapshotItem {
  key_id: string;
  name: string;
  tier: string;
  unit: BudgetUnit;
  period: BudgetPeriod;
  period_id: string;
  limit: number | null;
  spent: number;
  reserved: number;
  remaining: number | null;
}

export interface IpBanInfo {
  ip: string;
  reason: string;
  created_at: string | null;
}

export interface TierMetrics {
  tier: string;
  total_requests: number;
  allowed_requests: number;
  blocked_requests: number;
  rate_limited: number;
  budget_denied: number;
  loop_tripped: number;
  run_budget_denied: number;
  shed_count: number;
  cache_hits: number;
  block_rate_pct: number;
  cache_hit_rate_pct: number;
  estimated_spend_usd_micro: number;
  estimated_spend_usd: number;
  queue_wait_p50_ms: number;
  queue_wait_p95_ms: number;
  queue_wait_p99_ms: number;
}

export interface SimulationSummary {
  policy_name: string;
  seed: number;
  total_requests: number;
  allowed_requests: number;
  blocked_requests: number;
  rate_limited: number;
  budget_denied: number;
  loop_tripped: number;
  run_budget_denied: number;
  shed_count: number;
  cache_hits: number;
  block_rate_pct: number;
  cache_hit_rate_pct: number;
  estimated_spend_usd_micro: number;
  estimated_spend_usd: number;
  queue_wait_p50_ms: number;
  queue_wait_p95_ms: number;
  queue_wait_p99_ms: number;
  jains_fairness_index: number;
  per_tier: Record<string, TierMetrics>;
}

export interface MetricDeltaRow {
  metric: string;
  baseline: number;
  candidate: number;
  delta: number;
  delta_pct: number | null;
}

export interface ReplayReport {
  baseline: SimulationSummary;
  candidate: SimulationSummary;
  diff_table: MetricDeltaRow[];
}
