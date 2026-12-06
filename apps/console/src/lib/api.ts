export const API_BASE_URL =
  process.env.NEXT_PUBLIC_LEDGER_API_URL?.replace(/\/$/, "") || "http://localhost:8000";

export interface LedgerOverview {
  invariants: {
    balanced: boolean;
    total_debits_nanos: number;
    total_credits_nanos: number;
    imbalance_nanos: number;
    materialized_drift_nanos: number;
    line_count: number;
  };
  system_accounts: Record<
    string,
    {
      balance_nanos: number;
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
  held_credits_nanos: number;
  postpaid_ar_nanos: number;
  disputed_ar_nanos: number;
  postpaid_credit_limit_nanos: number;
  spend_limit_nanos: number;
  available_to_spend_nanos: number;
}

export interface CreditGrantItem {
  id: string;
  grant_type: string;
  priority: number;
  initial_nanos: number;
  remaining_nanos: number;
  initial_usd: string;
  remaining_usd: string;
  expires_at: string | null;
}

export interface OrgDetail extends OrgSummary {
  prepaid_credits_usd: string;
  held_credits_usd: string;
  postpaid_ar_usd: string;
  disputed_ar_usd: string;
  grants: CreditGrantItem[];
}

export interface HoldItem {
  hold_id: string;
  org_id: string;
  model: string;
  status: "ACTIVE" | "SETTLED" | "RELEASED" | "EXPIRED";
  held_nanos: number;
  held_usd: string;
  settled_nanos: number;
  settled_usd: string;
  expires_at: string;
  created_at: string;
}

export interface JournalLineItem {
  account_id: string;
  side: "DEBIT" | "CREDIT";
  amount_nanos: number;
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
  input_nanos_per_token: number;
  output_nanos_per_token: number;
  cache_write_nanos_per_token: number;
  cache_read_nanos_per_token: number;
  batch_discount_bps: number;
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
  details: Record<string, unknown>;
}

export type ChaosScenario =
  | "concurrency_holds"
  | "duplicate_webhooks"
  | "chargeback_lifecycle";

async function requestJson<T>(path: string, init?: RequestInit): Promise<T> {
  const res = await fetch(`${API_BASE_URL}${path}`, {
    ...init,
    headers: {
      "Content-Type": "application/json",
      ...(init?.headers ?? {}),
    },
    cache: "no-store",
  });
  if (!res.ok) {
    const body = await res.text();
    throw new Error(`HTTP ${res.status}: ${body}`);
  }
  return (await res.json()) as T;
}

export function formatNanosUsd(nanos: number): string {
  const neg = nanos < 0 ? "-" : "";
  const abs = Math.abs(nanos);
  const whole = Math.floor(abs / 1_000_000_000);
  const frac = Math.floor((abs % 1_000_000_000) / 1_000)
    .toString()
    .padStart(6, "0");
  // Trim trailing zeros beyond 2 decimal places for clean display
  const trimmed = frac.replace(/0+$/, "");
  const decimals = trimmed.length < 2 ? frac.slice(0, 2) : trimmed;
  return `${neg}$${whole.toLocaleString("en-US")}.${decimals}`;
}

export const api = {
  getOverview: () => requestJson<LedgerOverview>("/v1/ledger/overview"),
  listOrgs: () => requestJson<{ orgs: OrgSummary[] }>("/v1/orgs"),
  getOrgDetail: (orgId: string) => requestJson<OrgDetail>(`/v1/orgs/${encodeURIComponent(orgId)}/summary`),
  listHolds: (limit = 25) => requestJson<{ holds: HoldItem[] }>(`/v1/holds?limit=${limit}`),
  listEntries: (limit = 25) =>
    requestJson<{ entries: JournalEntryItem[] }>(`/v1/ledger/entries?limit=${limit}`),
  listPricing: () => requestJson<{ pricing_versions: PricingVersionItem[] }>("/v1/pricing"),
  runReconciliation: () =>
    requestJson<ReconciliationResult>("/v1/reconciliation/run", {
      method: "POST",
      body: JSON.stringify({}),
    }),
  sweepExpiredHolds: () =>
    requestJson<{ expired_count: number; hold_ids: string[] }>("/v1/holds/sweep-expired", {
      method: "POST",
    }),
  simulateChaos: (scenario: ChaosScenario, orgId: string, concurrency = 60) =>
    requestJson<Record<string, unknown>>("/v1/demo/simulate", {
      method: "POST",
      body: JSON.stringify({ scenario, org_id: orgId, concurrency }),
    }),
};
