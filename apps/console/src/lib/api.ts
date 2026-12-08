export const API_BASE_URL =
  process.env.NEXT_PUBLIC_LEDGER_API_URL?.replace(/\/$/, "") || "/api/ledger";

const API_KEY = process.env.NEXT_PUBLIC_LEDGER_API_KEY || "";

export type NanoValue = string | number | bigint;

export interface LedgerOverview {
  invariants: {
    balanced: boolean;
    total_debits_nanos: number;
    total_credits_nanos: number;
    total_debits_nanos_str?: string;
    total_credits_nanos_str?: string;
    imbalance_nanos: number;
    imbalance_nanos_str?: string;
    materialized_drift_nanos: number;
    materialized_drift_nanos_str?: string;
    line_count: number;
  };
  system_accounts: Record<
    string,
    {
      balance_nanos: number;
      balance_nanos_str?: string;
      balance_usd: string;
    }
  >;
  counts: {
    usage_events: number;
    stripe_events: number;
    credit_grants: number;
  };
}

export interface OrgSummary {
  org_id: string;
  name: string;
  is_frozen: boolean;
  prepaid_credits_nanos: number;
  prepaid_credits_nanos_str?: string;
  held_credits_nanos: number;
  held_credits_nanos_str?: string;
  held_postpaid_nanos?: number;
  held_postpaid_nanos_str?: string;
  postpaid_ar_nanos: number;
  postpaid_ar_nanos_str?: string;
  disputed_ar_nanos: number;
  disputed_ar_nanos_str?: string;
  postpaid_credit_limit_nanos: number;
  spend_limit_nanos: number;
  cumulative_spend_nanos?: number;
  soft_alert_triggered?: boolean;
  available_to_spend_nanos: number;
  available_to_spend_nanos_str?: string;
}

export interface CreditGrantItem {
  id: string;
  grant_type: string;
  priority: number;
  initial_nanos: number;
  initial_nanos_str?: string;
  remaining_nanos: number;
  remaining_nanos_str?: string;
  initial_usd: string;
  remaining_usd: string;
  expires_at: string | null;
  journal_entry_id?: string;
}

export interface OrgDetail extends OrgSummary {
  prepaid_credits_usd: string;
  held_credits_usd: string;
  held_postpaid_usd?: string;
  postpaid_ar_usd: string;
  disputed_ar_usd: string;
  cumulative_spend_usd?: string;
  grants: CreditGrantItem[];
}

export interface HoldItem {
  hold_id: string;
  org_id: string;
  model: string;
  provider?: string;
  deployment?: string | null;
  status: "ACTIVE" | "SETTLED" | "RELEASED" | "EXPIRED";
  held_nanos: number;
  held_nanos_str?: string;
  held_prepaid_nanos?: number;
  held_postpaid_nanos?: number;
  held_usd: string;
  settled_nanos: number;
  settled_nanos_str?: string;
  settled_usd: string;
  hold_journal_id?: string | null;
  settlement_journal_id?: string | null;
  expires_at: string;
  created_at: string;
}

export interface UsageEventItem {
  event_id: string;
  idempotency_key: string;
  org_id: string;
  request_id: string;
  model: string;
  provider?: string;
  deployment?: string;
  pricing_version_id: string;
  input_tokens: number;
  output_tokens: number;
  reasoning_tokens?: number;
  cache_creation_input_tokens: number;
  cache_read_input_tokens: number;
  compute_ms?: number;
  tool_calls: number;
  is_batch: boolean;
  computed_cost_nanos: number;
  computed_cost_nanos_str?: string;
  computed_cost_usd: string;
  hold_id: string | null;
  journal_entry_id: string | null;
  event_timestamp: string;
  ingested_at: string;
}

export interface UsageSummaryGroup {
  provider: string;
  model: string;
  deployment: string;
  event_count: number;
  input_tokens: number;
  output_tokens: number;
  reasoning_tokens: number;
  cached_tokens: number;
  compute_ms: number;
  tool_calls: number;
  total_cost_nanos: number;
  total_cost_nanos_str?: string;
  total_cost_usd: string;
}

export interface UsageSummaryResponse {
  org_id: string | null;
  groups: UsageSummaryGroup[];
  totals: {
    event_count: number;
    input_tokens: number;
    output_tokens: number;
    reasoning_tokens: number;
    cached_tokens: number;
    compute_ms: number;
    tool_calls: number;
    total_cost_nanos: number;
    total_cost_nanos_str?: string;
    total_cost_usd: string;
  };
}

export interface JournalLineItem {
  account_id: string;
  side: "DEBIT" | "CREDIT";
  amount_nanos: number;
  amount_nanos_str?: string;
  amount_usd: string;
}

export interface JournalEntryItem {
  id: string;
  entry_type: string;
  org_id: string | null;
  reference_id: string | null;
  description: string;
  effective_at: string;
  lines: JournalLineItem[];
}

export interface PricingVersionItem {
  id: string;
  model: string;
  provider?: string;
  billing_mode?: "PER_TOKEN" | "PER_SECOND" | "HYBRID" | string;
  input_nanos_per_token: number;
  output_nanos_per_token: number;
  cache_write_nanos_per_token: number;
  cache_read_nanos_per_token: number;
  reasoning_nanos_per_token?: number;
  compute_nanos_per_ms?: number;
  request_base_nanos?: number;
  tool_call_nanos?: number;
  batch_discount_bps: number;
  long_context_threshold?: number;
  effective_from: string;
  effective_to: string | null;
}

export interface ReconciliationResult {
  run_id: string;
  status: string;
  ledger_invariant_ok: boolean;
  usage_vs_ledger_diff_nanos: number;
  stripe_vs_ledger_diff_nanos: number;
  active_holds_diff_nanos: number;
  grant_backing_diff_nanos: number;
  details?: Record<string, unknown>;
  created_at?: string;
}

export type ChaosScenario =
  | "concurrency_holds"
  | "duplicate_webhooks"
  | "chargeback_lifecycle";

async function requestJson<T>(path: string, init?: RequestInit): Promise<T> {
  const headers: Record<string, string> = {
    "Content-Type": "application/json",
    ...(API_KEY ? { "X-API-Key": API_KEY } : {}),
    ...((init?.headers as Record<string, string> | undefined) ?? {}),
  };
  const res = await fetch(`${API_BASE_URL}${path}`, {
    ...init,
    headers,
    cache: "no-store",
  });
  if (!res.ok) {
    const body = await res.text();
    throw new Error(`HTTP ${res.status}: ${body}`);
  }
  return (await res.json()) as T;
}

const NANO_PER_USD = 1_000_000_000n;

function toBigIntNanos(val: NanoValue | undefined | null): bigint {
  if (val === undefined || val === null) return 0n;
  if (typeof val === "bigint") return val;
  if (typeof val === "string") {
    const trimmed = val.trim();
    return trimmed ? BigInt(trimmed) : 0n;
  }
  return BigInt(Math.trunc(val));
}

/**
 * Exact BigInt nanodollar USD formatter — immune to JS Number.MAX_SAFE_INTEGER ($9.007M) loss.
 */
export function formatNanosUsd(nanos: NanoValue | undefined | null): string {
  const raw = toBigIntNanos(nanos);
  const neg = raw < 0n ? "-" : "";
  const abs = raw < 0n ? -raw : raw;
  const whole = abs / NANO_PER_USD;
  const remNanos = abs % NANO_PER_USD;
  const fullNine = remNanos.toString().padStart(9, "0");
  const trimmed = fullNine.replace(/0+$/, "");
  const decimals =
    trimmed.length <= 2
      ? fullNine.slice(0, 2)
      : trimmed.length <= 6
        ? trimmed
        : trimmed;
  const wholeStr = whole.toString().replace(/\B(?=(\d{3})+(?!\d))/g, ",");
  return `${neg}$${wholeStr}.${decimals}`;
}

export const api = {
  getOverview: () => requestJson<LedgerOverview>("/v1/ledger/overview"),
  listOrgs: (limit = 50, offset = 0) =>
    requestJson<{ orgs: OrgSummary[] }>(`/v1/orgs?limit=${limit}&offset=${offset}`),
  getOrgDetail: (orgId: string) =>
    requestJson<OrgDetail>(`/v1/orgs/${encodeURIComponent(orgId)}/summary`),
  createOrg: (payload: {
    org_id: string;
    name: string;
    spend_limit_usd?: string;
    postpaid_credit_limit_usd?: string;
  }) =>
    requestJson<Record<string, unknown>>("/v1/orgs", {
      method: "POST",
      body: JSON.stringify(payload),
    }),
  grantCredits: (
    orgId: string,
    payload: {
      amount_usd: string;
      grant_type: "PREPAID" | "PROMOTIONAL";
      expires_at?: string | null;
      idempotency_key?: string;
    },
  ) =>
    requestJson<Record<string, unknown>>(`/v1/orgs/${encodeURIComponent(orgId)}/credits`, {
      method: "POST",
      body: JSON.stringify(payload),
    }),
  placeHold: (payload: {
    org_id: string;
    model: string;
    estimated_max_usd?: string | null;
    estimated_input_tokens?: number;
    max_output_tokens?: number;
    estimated_reasoning_tokens?: number;
    estimated_compute_ms?: number;
    deployment?: string;
    idempotency_key: string;
    ttl_seconds?: number;
  }) =>
    requestJson<Record<string, unknown>>("/v1/holds", {
      method: "POST",
      body: JSON.stringify(payload),
    }),
  releaseHold: (holdId: string, orgId?: string, reason = "console_manual_release") =>
    requestJson<Record<string, unknown>>(`/v1/holds/${encodeURIComponent(holdId)}/release`, {
      method: "POST",
      body: JSON.stringify({ reason, org_id: orgId ?? null }),
    }),
  estimateCost: (payload: {
    model: string;
    input_tokens?: number;
    output_tokens?: number;
    reasoning_tokens?: number;
    cache_read_input_tokens?: number;
    compute_ms?: number;
    is_batch?: boolean;
  }) =>
    requestJson<Record<string, unknown>>("/v1/pricing/estimate", {
      method: "POST",
      body: JSON.stringify(payload),
    }),
  ingestUsage: (payload: {
    org_id: string;
    idempotency_key: string;
    request_id: string;
    model: string;
    deployment?: string;
    input_tokens: number;
    output_tokens: number;
    reasoning_tokens?: number;
    cache_creation_input_tokens?: number;
    cache_read_input_tokens?: number;
    compute_ms?: number;
    tool_calls?: number;
    is_batch?: boolean;
    hold_id?: string | null;
  }) =>
    requestJson<Record<string, unknown>>("/v1/usage/events", {
      method: "POST",
      body: JSON.stringify(payload),
    }),
  getUsageSummary: (orgId?: string | null) =>
    requestJson<UsageSummaryResponse>(
      orgId ? `/v1/usage/summary?org_id=${encodeURIComponent(orgId)}` : "/v1/usage/summary",
    ),
  listHolds: (limit = 25) => requestJson<{ holds: HoldItem[] }>(`/v1/holds?limit=${limit}`),
  listUsageEvents: (limit = 25) =>
    requestJson<{ events: UsageEventItem[] }>(`/v1/usage/events?limit=${limit}`),
  listEntries: (limit = 25) =>
    requestJson<{ entries: JournalEntryItem[] }>(`/v1/ledger/entries?limit=${limit}`),
  listPricing: () => requestJson<{ pricing_versions: PricingVersionItem[] }>("/v1/pricing"),
  listReconRuns: (limit = 15) =>
    requestJson<{ runs: ReconciliationResult[] }>(`/v1/reconciliation/runs?limit=${limit}`),
  runReconciliation: () =>
    requestJson<ReconciliationResult>("/v1/reconciliation/run", {
      method: "POST",
      body: JSON.stringify({}),
    }),
  sweepExpiredHolds: () =>
    requestJson<{ expired_count: number; hold_ids: string[] }>("/v1/holds/sweep-expired", {
      method: "POST",
    }),
  sweepExpiredGrants: () =>
    requestJson<{ expired_count: number; total_expired_nanos_str: string }>(
      "/v1/credits/sweep-expired",
      { method: "POST" },
    ),
  simulateChaos: (scenario: ChaosScenario, orgId: string, concurrency = 60) =>
    requestJson<Record<string, unknown>>("/v1/demo/simulate", {
      method: "POST",
      body: JSON.stringify({ scenario, org_id: orgId, concurrency }),
    }),
  sendDemoStripeWebhook: (payload: {
    org_id: string;
    event_type: string;
    amount_usd: string;
    auto_freeze?: boolean;
  }) =>
    requestJson<Record<string, unknown>>("/v1/demo/stripe-webhook", {
      method: "POST",
      body: JSON.stringify(payload),
    }),
};
