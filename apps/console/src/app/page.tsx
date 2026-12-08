"use client";

import { useCallback, useEffect, useState } from "react";
import {
  Activity,
  AlertTriangle,
  CheckCircle2,
  Clock,
  Cpu,
  CreditCard,
  Flame,
  Hourglass,
  Lock,
  PlusCircle,
  RefreshCw,
  Scale,
  ShieldAlert,
  Sliders,
  Zap,
} from "lucide-react";
import {
  API_BASE_URL,
  api,
  formatNanosUsd,
  type ChaosScenario,
  type HoldItem,
  type JournalEntryItem,
  type LedgerOverview,
  type OrgDetail,
  type OrgSummary,
  type PricingVersionItem,
  type ReconciliationResult,
  type UsageEventItem,
  type UsageSummaryResponse,
} from "@/lib/api";

const FALLBACK_MODELS = [
  "gpt-4.1",
  "o4-mini",
  "claude-sonnet-4-5",
  "claude-opus-4-5",
  "claude-haiku-4-5",
  "gemini-2.5-pro",
  "deepseek-r1",
  "meta-llama/llama-3.3-70b-instruct",
  "oss/llama-3.3-70b-vllm-h100",
  "ollama/llama-3.2-3b",
];

function formatShortTime(iso: string): string {
  try {
    return new Date(iso).toLocaleTimeString([], {
      hour: "2-digit",
      minute: "2-digit",
      second: "2-digit",
    });
  } catch {
    return iso;
  }
}

function formatGpuHourlyFromNanosPerMs(nanosPerMs: number): string {
  // 1 hour = 3,600,000 ms; 1 USD = 1,000,000,000 nanos -> nanosPerMs * 3.6 / 1000 USD/hr
  const nanosPerHour = BigInt(Math.trunc(nanosPerMs)) * 3_600_000n;
  return `${formatNanosUsd(nanosPerHour)}/GPU-hr`;
}

function StatusBadge({ status }: { status: string }) {
  const styles: Record<string, string> = {
    ACTIVE: "bg-amber-500/15 text-amber-300 border-amber-500/30",
    SETTLED: "bg-emerald-500/15 text-emerald-300 border-emerald-500/30",
    RELEASED: "bg-zinc-700/40 text-zinc-300 border-zinc-600/40",
    EXPIRED: "bg-rose-500/15 text-rose-300 border-rose-500/30",
    CLEAN: "bg-emerald-500/15 text-emerald-300 border-emerald-500/30",
    DISCREPANCY_FOUND: "bg-rose-500/15 text-rose-300 border-rose-500/30",
    FROZEN: "bg-rose-500/15 text-rose-300 border-rose-500/30",
    PER_TOKEN: "bg-sky-500/15 text-sky-300 border-sky-500/30",
    PER_SECOND: "bg-purple-500/15 text-purple-300 border-purple-500/30",
    HYBRID: "bg-amber-500/15 text-amber-300 border-amber-500/30",
  };
  return (
    <span
      className={`inline-flex items-center rounded-md border px-2 py-0.5 text-[11px] font-medium tracking-wide ${
        styles[status] ?? "bg-zinc-800 text-zinc-300 border-zinc-700"
      }`}
    >
      {status}
    </span>
  );
}

type ActivityTab = "holds" | "usage" | "finops" | "recon";
type WorkbenchTab = "org_grant" | "hold_usage" | "stripe";

export default function ConsolePage() {
  const [overview, setOverview] = useState<LedgerOverview | null>(null);
  const [orgs, setOrgs] = useState<OrgSummary[]>([]);
  const [selectedOrgId, setSelectedOrgId] = useState<string | null>(null);
  const [selectedOrgDetail, setSelectedOrgDetail] = useState<OrgDetail | null>(null);
  const [holds, setHolds] = useState<HoldItem[]>([]);
  const [usageEvents, setUsageEvents] = useState<UsageEventItem[]>([]);
  const [usageSummary, setUsageSummary] = useState<UsageSummaryResponse | null>(null);
  const [reconRuns, setReconRuns] = useState<ReconciliationResult[]>([]);
  const [entries, setEntries] = useState<JournalEntryItem[]>([]);
  const [pricing, setPricing] = useState<PricingVersionItem[]>([]);
  const [recon, setRecon] = useState<ReconciliationResult | null>(null);
  const [highlightedJournalId, setHighlightedJournalId] = useState<string | null>(null);

  const [activityTab, setActivityTab] = useState<ActivityTab>("holds");
  const [showWorkbench, setShowWorkbench] = useState(false);
  const [workbenchTab, setWorkbenchTab] = useState<WorkbenchTab>("org_grant");

  // Workbench form state
  const [newOrgId, setNewOrgId] = useState("org_qa_sandbox");
  const [newOrgName, setNewOrgName] = useState("QA Sandbox Labs");
  const [newOrgSpendLimit, setNewOrgSpendLimit] = useState("100.00");
  const [newOrgPostpaidLimit, setNewOrgPostpaidLimit] = useState("25.00");
  const [grantAmount, setGrantAmount] = useState("15.00");
  const [grantType, setGrantType] = useState<"PREPAID" | "PROMOTIONAL">("PROMOTIONAL");
  const [grantExpiryDays, setGrantExpiryDays] = useState("7");

  const [holdModel, setHoldModel] = useState("o4-mini");
  const [deploymentTag, setDeploymentTag] = useState("cloud-api");
  const [autoEstimateHold, setAutoEstimateHold] = useState(true);
  const [holdMaxUsd, setHoldMaxUsd] = useState("0.50");
  const [usageInputTok, setUsageInputTok] = useState("25000");
  const [usageOutputTok, setUsageOutputTok] = useState("4000");
  const [usageReasoningTok, setUsageReasoningTok] = useState("2000");
  const [usageCacheReadTok, setUsageCacheReadTok] = useState("50000");
  const [usageComputeMs, setUsageComputeMs] = useState("3500");
  const [usageIsBatch, setUsageIsBatch] = useState(false);

  const [stripeEventType, setStripeEventType] = useState("invoice.paid");
  const [stripeAmountUsd, setStripeAmountUsd] = useState("25.00");

  const [lastAction, setLastAction] = useState<{
    title: string;
    payload: Record<string, unknown>;
  } | null>(null);
  const [busyAction, setBusyAction] = useState<string | null>(null);
  const [error, setError] = useState<string | null>(null);

  const refreshAll = useCallback(
    async (orgToInspect?: string | null) => {
      try {
        setError(null);
        const [ov, orgRes, holdsRes, usageRes, finopsRes, reconRes, entriesRes, pricingRes] =
          await Promise.all([
            api.getOverview(),
            api.listOrgs(),
            api.listHolds(20),
            api.listUsageEvents(20),
            api.getUsageSummary(),
            api.listReconRuns(12),
            api.listEntries(25),
            api.listPricing(),
          ]);
        setOverview(ov);
        setOrgs(orgRes.orgs);
        setHolds(holdsRes.holds);
        setUsageEvents(usageRes.events);
        setUsageSummary(finopsRes);
        setReconRuns(reconRes.runs);
        if (reconRes.runs[0]) {
          setRecon(reconRes.runs[0]);
        }
        setEntries(entriesRes.entries);
        setPricing(pricingRes.pricing_versions);

        const targetOrg = orgToInspect ?? selectedOrgId ?? orgRes.orgs[0]?.org_id ?? null;
        if (targetOrg) {
          setSelectedOrgId(targetOrg);
          const detail = await api.getOrgDetail(targetOrg);
          setSelectedOrgDetail(detail);
        } else {
          setSelectedOrgDetail(null);
        }
      } catch (err) {
        setError(err instanceof Error ? err.message : "Failed to reach TokenLedger API");
      }
    },
    [selectedOrgId],
  );

  useEffect(() => {
    void refreshAll(null);
  }, [refreshAll]);

  const handleSelectOrg = async (orgId: string) => {
    setSelectedOrgId(orgId);
    try {
      const detail = await api.getOrgDetail(orgId);
      setSelectedOrgDetail(detail);
    } catch (err) {
      setError(err instanceof Error ? err.message : "Failed to load org details");
    }
  };

  const runAction = async (
    key: string,
    title: string,
    fn: () => Promise<Record<string, unknown>>,
    focusOrgId?: string | null,
  ) => {
    setBusyAction(key);
    try {
      setError(null);
      const res = await fn();
      setLastAction({ title, payload: res });
      await refreshAll(focusOrgId ?? selectedOrgId);
    } catch (err) {
      setError(err instanceof Error ? err.message : `${title} failed`);
    } finally {
      setBusyAction(null);
    }
  };

  const runSimulation = (scenario: ChaosScenario, label: string, orgId: string) =>
    runAction(scenario, label, () => api.simulateChaos(scenario, orgId, 60), orgId);

  const handleRunReconciliation = () =>
    runAction("reconcile", "5-Assertion Financial Reconciliation", async () => {
      const res = await api.runReconciliation();
      setRecon(res);
      return res as unknown as Record<string, unknown>;
    });

  const handleSweepHolds = () =>
    runAction("sweep_holds", "TTL Expired Hold Sweeper", () => api.sweepExpiredHolds());

  const handleSweepGrants = () =>
    runAction("sweep_grants", "Expired Credit Grant Sweeper", () => api.sweepExpiredGrants());

  const handleQuickSettleHold = (hold: HoldItem) =>
    runAction(
      `settle_${hold.hold_id}`,
      `Settle Hold ${hold.hold_id}`,
      () =>
        api.ingestUsage({
          org_id: hold.org_id,
          idempotency_key: `qa_settle_${hold.hold_id}_${Date.now()}`,
          request_id: `req_qa_${Date.now()}`,
          model: hold.model,
          deployment: hold.deployment ?? deploymentTag,
          input_tokens: Number(usageInputTok) || 10_000,
          output_tokens: Number(usageOutputTok) || 2_000,
          reasoning_tokens: Number(usageReasoningTok) || 0,
          cache_read_input_tokens: Number(usageCacheReadTok) || 0,
          compute_ms: Number(usageComputeMs) || 0,
          is_batch: usageIsBatch,
          hold_id: hold.hold_id,
        }),
      hold.org_id,
    );

  const handleQuickReleaseHold = (hold: HoldItem) =>
    runAction(
      `release_${hold.hold_id}`,
      `Release Hold ${hold.hold_id}`,
      () => api.releaseHold(hold.hold_id, hold.org_id),
      hold.org_id,
    );

  const balanced = overview?.invariants.balanced ?? true;
  const stripeClearing =
    overview?.system_accounts["sys:stripe_clearing"]?.balance_nanos_str ??
    overview?.system_accounts["sys:stripe_clearing"]?.balance_nanos ??
    "0";
  const usageRevenue =
    overview?.system_accounts["sys:usage_revenue"]?.balance_nanos_str ??
    overview?.system_accounts["sys:usage_revenue"]?.balance_nanos ??
    "0";
  const chargebackLoss =
    overview?.system_accounts["sys:chargeback_loss"]?.balance_nanos_str ??
    overview?.system_accounts["sys:chargeback_loss"]?.balance_nanos ??
    "0";

  const activeOrgForForms = selectedOrgId || newOrgId;
  const activePricingOptions =
    pricing.length > 0
      ? pricing.filter((p) => !p.effective_to)
      : FALLBACK_MODELS.map((m) => ({
          id: m,
          model: m,
          provider: "catalog",
          billing_mode: "PER_TOKEN",
          input_nanos_per_token: 0,
          output_nanos_per_token: 0,
          cache_write_nanos_per_token: 0,
          cache_read_nanos_per_token: 0,
          batch_discount_bps: 5000,
          effective_from: "",
          effective_to: null,
        }));

  return (
    <div className="mx-auto max-w-7xl px-4 py-6 sm:px-6 lg:px-8">
      {/* Header */}
      <header className="mb-6 flex flex-col gap-4 border-b border-zinc-800/80 pb-5 lg:flex-row lg:items-center lg:justify-between">
        <div>
          <div className="flex flex-wrap items-center gap-2.5">
            <div className="flex h-8 w-8 items-center justify-center rounded-lg bg-emerald-500/15 ring-1 ring-emerald-500/30">
              <Scale className="h-4 w-4 text-emerald-400" />
            </div>
            <h1 className="text-xl font-semibold tracking-tight text-zinc-100">
              TokenLedger Console
            </h1>
            <span className="rounded-md border border-zinc-800 bg-zinc-900 px-2 py-0.5 font-mono text-[11px] text-zinc-400">
              BIGINT nanodollars (10⁻⁹ USD)
            </span>
            <span className="inline-flex items-center gap-1 rounded-md border border-sky-500/30 bg-sky-500/10 px-2 py-0.5 font-mono text-[11px] text-sky-300">
              <Cpu className="h-3 w-3" />
              Frontier AI + OSS GPU
            </span>
          </div>
          <p className="mt-1.5 text-sm text-zinc-400">
            Universal double-entry AI &amp; OSS metering, pre-flight credit holds, token + GPU-second
            pricing &amp; 3-way Stripe reconciliation
          </p>
        </div>

        <div className="flex flex-wrap items-center gap-2">
          {overview && (
            <div
              className={`inline-flex items-center gap-2 rounded-lg border px-3 py-1.5 text-xs font-medium ${
                balanced
                  ? "border-emerald-500/30 bg-emerald-500/10 text-emerald-300"
                  : "border-rose-500/40 bg-rose-500/15 text-rose-300"
              }`}
            >
              {balanced ? (
                <CheckCircle2 className="h-3.5 w-3.5" />
              ) : (
                <AlertTriangle className="h-3.5 w-3.5" />
              )}
              <span className="font-mono tabular-nums">
                {balanced
                  ? `INVARIANT OK · Δ ${overview.invariants.imbalance_nanos_str ?? overview.invariants.imbalance_nanos} nanos`
                  : `DRIFT DETECTED · Δ ${overview.invariants.imbalance_nanos_str ?? overview.invariants.imbalance_nanos}`}
              </span>
            </div>
          )}

          <button
            type="button"
            onClick={() => void handleRunReconciliation()}
            disabled={busyAction !== null}
            className="inline-flex items-center gap-1.5 rounded-lg border border-zinc-700 bg-zinc-900 px-3 py-1.5 text-xs font-medium text-zinc-200 transition hover:border-zinc-500 hover:bg-zinc-800 disabled:opacity-50"
          >
            <Activity className="h-3.5 w-3.5 text-emerald-400" />
            Run 3-Way Recon
          </button>

          <button
            type="button"
            onClick={() => void handleSweepGrants()}
            disabled={busyAction !== null}
            className="inline-flex items-center gap-1.5 rounded-lg border border-zinc-700 bg-zinc-900 px-3 py-1.5 text-xs font-medium text-zinc-200 transition hover:border-zinc-500 hover:bg-zinc-800 disabled:opacity-50"
          >
            <Hourglass className="h-3.5 w-3.5 text-purple-400" />
            Sweep Grants
          </button>

          <button
            type="button"
            onClick={() => void handleSweepHolds()}
            disabled={busyAction !== null}
            className="inline-flex items-center gap-1.5 rounded-lg border border-zinc-700 bg-zinc-900 px-3 py-1.5 text-xs font-medium text-zinc-200 transition hover:border-zinc-500 hover:bg-zinc-800 disabled:opacity-50"
          >
            <Clock className="h-3.5 w-3.5 text-amber-400" />
            Sweep Holds
          </button>

          <button
            type="button"
            onClick={() => setShowWorkbench((v) => !v)}
            className={`inline-flex items-center gap-1.5 rounded-lg border px-3 py-1.5 text-xs font-medium transition ${
              showWorkbench
                ? "border-emerald-500/40 bg-emerald-500/15 text-emerald-300"
                : "border-zinc-700 bg-zinc-900 text-zinc-200 hover:border-zinc-500 hover:bg-zinc-800"
            }`}
          >
            <Sliders className="h-3.5 w-3.5" />
            QA Workbench
          </button>

          <button
            type="button"
            onClick={() => void refreshAll(selectedOrgId)}
            disabled={busyAction !== null}
            className="inline-flex items-center gap-1.5 rounded-lg border border-zinc-700 bg-zinc-900 px-3 py-1.5 text-xs font-medium text-zinc-200 transition hover:border-zinc-500 hover:bg-zinc-800 disabled:opacity-50"
          >
            <RefreshCw className={`h-3.5 w-3.5 ${busyAction ? "animate-spin" : ""}`} />
            Refresh
          </button>
        </div>
      </header>

      {/* Connection error banner */}
      {error && (
        <div className="mb-6 rounded-xl border border-rose-500/30 bg-rose-950/30 p-4 text-sm text-rose-200">
          <div className="flex items-start gap-3">
            <AlertTriangle className="mt-0.5 h-4 w-4 shrink-0 text-rose-400" />
            <div>
              <p className="font-medium">API Error ({API_BASE_URL})</p>
              <p className="mt-1 font-mono text-xs text-rose-300/80">{error}</p>
            </div>
          </div>
        </div>
      )}

      {/* System KPI Row */}
      <section className="mb-6 grid grid-cols-1 gap-4 sm:grid-cols-2 lg:grid-cols-4">
        <div className="rounded-xl border border-zinc-800 bg-zinc-900/60 p-4">
          <p className="text-xs font-medium uppercase tracking-wider text-zinc-400">
            Stripe Clearing (Asset)
          </p>
          <p className="mt-2 font-mono text-2xl font-semibold tabular-nums text-zinc-100">
            {formatNanosUsd(stripeClearing)}
          </p>
          <p className="mt-1 font-mono text-[11px] text-zinc-500">
            sys:stripe_clearing · {overview?.counts.stripe_events ?? 0} webhooks
          </p>
        </div>

        <div className="rounded-xl border border-zinc-800 bg-zinc-900/60 p-4">
          <p className="text-xs font-medium uppercase tracking-wider text-zinc-400">
            Recognized Usage Revenue
          </p>
          <p className="mt-2 font-mono text-2xl font-semibold tabular-nums text-emerald-400">
            {formatNanosUsd(usageRevenue)}
          </p>
          <p className="mt-1 font-mono text-[11px] text-zinc-500">
            sys:usage_revenue · {overview?.counts.usage_events ?? 0} AI &amp; OSS events
          </p>
        </div>

        <div className="rounded-xl border border-zinc-800 bg-zinc-900/60 p-4">
          <p className="text-xs font-medium uppercase tracking-wider text-zinc-400">
            Chargeback Loss (Expense)
          </p>
          <p className="mt-2 font-mono text-2xl font-semibold tabular-nums text-rose-400">
            {formatNanosUsd(chargebackLoss)}
          </p>
          <p className="mt-1 font-mono text-[11px] text-zinc-500">
            sys:chargeback_loss · net unrecovered burn
          </p>
        </div>

        <div className="rounded-xl border border-zinc-800 bg-zinc-900/60 p-4">
          <p className="text-xs font-medium uppercase tracking-wider text-zinc-400">
            Immutable Ledger Lines
          </p>
          <p className="mt-2 font-mono text-2xl font-semibold tabular-nums text-zinc-100">
            {(overview?.invariants.line_count ?? 0).toLocaleString("en-US")}
          </p>
          <p className="mt-1 font-mono text-[11px] text-zinc-500">
            drift: {overview?.invariants.materialized_drift_nanos_str ?? 0} nanos ·{" "}
            {recon ? `recon: ${recon.status}` : `${overview?.counts.credit_grants ?? 0} grants`}
          </p>
        </div>
      </section>

      {/* Interactive QA & Testing Workbench (Collapsible) */}
      {showWorkbench && (
        <section className="mb-6 rounded-xl border border-emerald-500/30 bg-zinc-900/70 p-5">
          <div className="mb-4 flex flex-wrap items-center justify-between gap-2 border-b border-zinc-800 pb-3">
            <div className="flex items-center gap-2">
              <PlusCircle className="h-4 w-4 text-emerald-400" />
              <h2 className="text-sm font-semibold text-zinc-100">
                Interactive Multi-AI &amp; OSS QA Workbench
              </h2>
            </div>
            <div className="flex gap-1.5">
              {(
                [
                  ["org_grant", "Org & Grants"],
                  ["hold_usage", "AI / OSS Hold & Metering"],
                  ["stripe", "Signed Stripe Webhook"],
                ] as const
              ).map(([id, label]) => (
                <button
                  key={id}
                  type="button"
                  onClick={() => setWorkbenchTab(id)}
                  className={`rounded-md px-2.5 py-1 text-xs font-medium transition ${
                    workbenchTab === id
                      ? "bg-emerald-500/20 text-emerald-300 ring-1 ring-emerald-500/30"
                      : "bg-zinc-950 text-zinc-400 hover:text-zinc-200"
                  }`}
                >
                  {label}
                </button>
              ))}
            </div>
          </div>

          {workbenchTab === "org_grant" && (
            <div className="grid grid-cols-1 gap-4 md:grid-cols-2">
              <div className="space-y-3 rounded-lg border border-zinc-800 bg-zinc-950/60 p-4">
                <h3 className="text-xs font-semibold uppercase tracking-wider text-zinc-300">
                  Create Organization
                </h3>
                <div className="grid grid-cols-2 gap-2.5 text-xs">
                  <input
                    value={newOrgId}
                    onChange={(e) => setNewOrgId(e.target.value)}
                    placeholder="org_id"
                    className="rounded-md border border-zinc-800 bg-zinc-900 px-2.5 py-1.5 font-mono text-zinc-100"
                  />
                  <input
                    value={newOrgName}
                    onChange={(e) => setNewOrgName(e.target.value)}
                    placeholder="Org Name"
                    className="rounded-md border border-zinc-800 bg-zinc-900 px-2.5 py-1.5 text-zinc-100"
                  />
                  <input
                    value={newOrgSpendLimit}
                    onChange={(e) => setNewOrgSpendLimit(e.target.value)}
                    placeholder="Spend Limit USD"
                    className="rounded-md border border-zinc-800 bg-zinc-900 px-2.5 py-1.5 font-mono text-zinc-100"
                  />
                  <input
                    value={newOrgPostpaidLimit}
                    onChange={(e) => setNewOrgPostpaidLimit(e.target.value)}
                    placeholder="Postpaid Line USD"
                    className="rounded-md border border-zinc-800 bg-zinc-900 px-2.5 py-1.5 font-mono text-zinc-100"
                  />
                </div>
                <button
                  type="button"
                  disabled={busyAction !== null}
                  onClick={() =>
                    void runAction(
                      "create_org",
                      `Create Organization ${newOrgId}`,
                      () =>
                        api.createOrg({
                          org_id: newOrgId,
                          name: newOrgName,
                          spend_limit_usd: newOrgSpendLimit,
                          postpaid_credit_limit_usd: newOrgPostpaidLimit,
                        }),
                      newOrgId,
                    )
                  }
                  className="rounded-md bg-emerald-600 px-3 py-1.5 text-xs font-semibold text-white hover:bg-emerald-500 disabled:opacity-50"
                >
                  POST /v1/orgs
                </button>
              </div>

              <div className="space-y-3 rounded-lg border border-zinc-800 bg-zinc-950/60 p-4">
                <h3 className="text-xs font-semibold uppercase tracking-wider text-zinc-300">
                  Grant Credits to{" "}
                  <span className="font-mono text-emerald-400">{activeOrgForForms}</span>
                </h3>
                <div className="grid grid-cols-3 gap-2.5 text-xs">
                  <input
                    value={grantAmount}
                    onChange={(e) => setGrantAmount(e.target.value)}
                    placeholder="Amount USD"
                    className="rounded-md border border-zinc-800 bg-zinc-900 px-2.5 py-1.5 font-mono text-zinc-100"
                  />
                  <select
                    value={grantType}
                    onChange={(e) => setGrantType(e.target.value as "PREPAID" | "PROMOTIONAL")}
                    className="rounded-md border border-zinc-800 bg-zinc-900 px-2.5 py-1.5 font-mono text-zinc-100"
                  >
                    <option value="PROMOTIONAL">PROMOTIONAL</option>
                    <option value="PREPAID">PREPAID</option>
                  </select>
                  <input
                    value={grantExpiryDays}
                    onChange={(e) => setGrantExpiryDays(e.target.value)}
                    placeholder="Expiry days (opt)"
                    className="rounded-md border border-zinc-800 bg-zinc-900 px-2.5 py-1.5 font-mono text-zinc-100"
                  />
                </div>
                <button
                  type="button"
                  disabled={busyAction !== null}
                  onClick={() => {
                    const days = Number(grantExpiryDays);
                    const expiresAt =
                      grantExpiryDays.trim() && !Number.isNaN(days)
                        ? new Date(Date.now() + days * 86_400_000).toISOString()
                        : null;
                    void runAction(
                      "grant_credits",
                      `Grant $${grantAmount} ${grantType} to ${activeOrgForForms}`,
                      () =>
                        api.grantCredits(activeOrgForForms, {
                          amount_usd: grantAmount,
                          grant_type: grantType,
                          expires_at: expiresAt,
                          idempotency_key: `qa_grant_${Date.now()}`,
                        }),
                      activeOrgForForms,
                    );
                  }}
                  className="rounded-md bg-emerald-600 px-3 py-1.5 text-xs font-semibold text-white hover:bg-emerald-500 disabled:opacity-50"
                >
                  POST /v1/orgs/{activeOrgForForms}/credits
                </button>
              </div>
            </div>
          )}

          {workbenchTab === "hold_usage" && (
            <div className="grid grid-cols-1 gap-4 md:grid-cols-2">
              <div className="space-y-3 rounded-lg border border-zinc-800 bg-zinc-950/60 p-4">
                <h3 className="text-xs font-semibold uppercase tracking-wider text-zinc-300">
                  1. Place Pre-Flight Hold ({activeOrgForForms})
                </h3>
                <div className="grid grid-cols-2 gap-2.5 text-xs">
                  <select
                    value={holdModel}
                    onChange={(e) => setHoldModel(e.target.value)}
                    className="col-span-2 rounded-md border border-zinc-800 bg-zinc-900 px-2.5 py-1.5 font-mono text-zinc-100"
                  >
                    {activePricingOptions.map((p) => (
                      <option key={p.id} value={p.model}>
                        [{p.provider ?? "custom"}] {p.model} ({p.billing_mode ?? "PER_TOKEN"})
                      </option>
                    ))}
                  </select>
                  <input
                    value={deploymentTag}
                    onChange={(e) => setDeploymentTag(e.target.value)}
                    placeholder="Deployment (e.g. k8s-vllm-h100)"
                    className="rounded-md border border-zinc-800 bg-zinc-900 px-2.5 py-1.5 font-mono text-zinc-100"
                  />
                  {!autoEstimateHold && (
                    <input
                      value={holdMaxUsd}
                      onChange={(e) => setHoldMaxUsd(e.target.value)}
                      placeholder="Estimated Max USD"
                      className="rounded-md border border-zinc-800 bg-zinc-900 px-2.5 py-1.5 font-mono text-zinc-100"
                    />
                  )}
                </div>
                <div className="flex flex-wrap items-center justify-between gap-2">
                  <label className="flex items-center gap-1.5 text-xs text-zinc-300">
                    <input
                      type="checkbox"
                      checked={autoEstimateHold}
                      onChange={(e) => setAutoEstimateHold(e.target.checked)}
                    />
                    Auto-estimate hold from Token / GPU bounds
                  </label>
                  <button
                    type="button"
                    disabled={busyAction !== null}
                    onClick={() =>
                      void runAction(
                        "place_hold",
                        `Place Hold (${holdModel}) on ${activeOrgForForms}`,
                        () =>
                          api.placeHold({
                            org_id: activeOrgForForms,
                            model: holdModel,
                            deployment: deploymentTag || "cloud-api",
                            ...(autoEstimateHold
                              ? {
                                  estimated_input_tokens: Number(usageInputTok) || 0,
                                  max_output_tokens: Number(usageOutputTok) || 0,
                                  estimated_reasoning_tokens: Number(usageReasoningTok) || 0,
                                  estimated_compute_ms: Number(usageComputeMs) || 0,
                                }
                              : { estimated_max_usd: holdMaxUsd }),
                            idempotency_key: `qa_hold_${Date.now()}`,
                          }),
                        activeOrgForForms,
                      )
                    }
                    className="rounded-md bg-amber-600 px-3 py-1.5 text-xs font-semibold text-white hover:bg-amber-500 disabled:opacity-50"
                  >
                    POST /v1/holds
                  </button>
                </div>
              </div>

              <div className="space-y-3 rounded-lg border border-zinc-800 bg-zinc-950/60 p-4">
                <h3 className="text-xs font-semibold uppercase tracking-wider text-zinc-300">
                  2. Direct Usage Metering (Tokens + Reasoning + GPU ms)
                </h3>
                <div className="grid grid-cols-3 gap-2 text-xs">
                  <input
                    value={usageInputTok}
                    onChange={(e) => setUsageInputTok(e.target.value)}
                    placeholder="Input tok"
                    title="Uncached input tokens"
                    className="rounded-md border border-zinc-800 bg-zinc-900 px-2 py-1.5 font-mono text-zinc-100"
                  />
                  <input
                    value={usageOutputTok}
                    onChange={(e) => setUsageOutputTok(e.target.value)}
                    placeholder="Output tok"
                    title="Output tokens"
                    className="rounded-md border border-zinc-800 bg-zinc-900 px-2 py-1.5 font-mono text-zinc-100"
                  />
                  <input
                    value={usageReasoningTok}
                    onChange={(e) => setUsageReasoningTok(e.target.value)}
                    placeholder="Reasoning tok"
                    title="Reasoning / thinking tokens (o4-mini, DeepSeek-R1, Gemini 2.5)"
                    className="rounded-md border border-zinc-800 bg-zinc-900 px-2 py-1.5 font-mono text-zinc-100"
                  />
                  <input
                    value={usageCacheReadTok}
                    onChange={(e) => setUsageCacheReadTok(e.target.value)}
                    placeholder="Cache read tok"
                    title="Cached prompt / prefix-cache tokens"
                    className="rounded-md border border-zinc-800 bg-zinc-900 px-2 py-1.5 font-mono text-zinc-100"
                  />
                  <input
                    value={usageComputeMs}
                    onChange={(e) => setUsageComputeMs(e.target.value)}
                    placeholder="GPU ms"
                    title="GPU execution duration in milliseconds (self-hosted vLLM / RunPod / Modal)"
                    className="col-span-2 rounded-md border border-zinc-800 bg-zinc-900 px-2 py-1.5 font-mono text-zinc-100"
                  />
                </div>
                <div className="flex flex-wrap items-center justify-between gap-2">
                  <label className="flex items-center gap-1.5 text-xs text-zinc-300">
                    <input
                      type="checkbox"
                      checked={usageIsBatch}
                      onChange={(e) => setUsageIsBatch(e.target.checked)}
                    />
                    Batch API discount
                  </label>
                  <div className="flex gap-1.5">
                    <button
                      type="button"
                      disabled={busyAction !== null}
                      onClick={() =>
                        void runAction("estimate_cost", `Estimate Cost (${holdModel})`, () =>
                          api.estimateCost({
                            model: holdModel,
                            input_tokens: Number(usageInputTok) || 0,
                            output_tokens: Number(usageOutputTok) || 0,
                            reasoning_tokens: Number(usageReasoningTok) || 0,
                            cache_read_input_tokens: Number(usageCacheReadTok) || 0,
                            compute_ms: Number(usageComputeMs) || 0,
                            is_batch: usageIsBatch,
                          }),
                        )
                      }
                      className="rounded-md border border-zinc-700 bg-zinc-800 px-2.5 py-1.5 text-xs font-medium text-zinc-200 hover:bg-zinc-700 disabled:opacity-50"
                    >
                      Estimate
                    </button>
                    <button
                      type="button"
                      disabled={busyAction !== null}
                      onClick={() =>
                        void runAction(
                          "ingest_usage",
                          `Ingest Usage (${holdModel}) on ${activeOrgForForms}`,
                          () =>
                            api.ingestUsage({
                              org_id: activeOrgForForms,
                              idempotency_key: `qa_usage_${Date.now()}`,
                              request_id: `req_qa_${Date.now()}`,
                              model: holdModel,
                              deployment: deploymentTag || "cloud-api",
                              input_tokens: Number(usageInputTok) || 0,
                              output_tokens: Number(usageOutputTok) || 0,
                              reasoning_tokens: Number(usageReasoningTok) || 0,
                              cache_read_input_tokens: Number(usageCacheReadTok) || 0,
                              compute_ms: Number(usageComputeMs) || 0,
                              is_batch: usageIsBatch,
                            }),
                          activeOrgForForms,
                        )
                      }
                      className="rounded-md bg-emerald-600 px-3 py-1.5 text-xs font-semibold text-white hover:bg-emerald-500 disabled:opacity-50"
                    >
                      POST /v1/usage/events
                    </button>
                  </div>
                </div>
              </div>
            </div>
          )}

          {workbenchTab === "stripe" && (
            <div className="flex flex-wrap items-end gap-3 rounded-lg border border-zinc-800 bg-zinc-950/60 p-4 text-xs">
              <div>
                <p className="mb-1 text-zinc-400">Event Type</p>
                <select
                  value={stripeEventType}
                  onChange={(e) => setStripeEventType(e.target.value)}
                  className="rounded-md border border-zinc-800 bg-zinc-900 px-2.5 py-1.5 font-mono text-zinc-100"
                >
                  <option value="invoice.paid">invoice.paid</option>
                  <option value="charge.refunded">charge.refunded</option>
                  <option value="charge.dispute.created">charge.dispute.created</option>
                  <option value="charge.dispute.won">charge.dispute.won</option>
                  <option value="charge.dispute.lost">charge.dispute.lost</option>
                </select>
              </div>
              <div>
                <p className="mb-1 text-zinc-400">Amount USD</p>
                <input
                  value={stripeAmountUsd}
                  onChange={(e) => setStripeAmountUsd(e.target.value)}
                  className="w-28 rounded-md border border-zinc-800 bg-zinc-900 px-2.5 py-1.5 font-mono text-zinc-100"
                />
              </div>
              <button
                type="button"
                disabled={busyAction !== null}
                onClick={() =>
                  void runAction(
                    "demo_stripe",
                    `Signed Stripe ${stripeEventType} ($${stripeAmountUsd})`,
                    () =>
                      api.sendDemoStripeWebhook({
                        org_id: activeOrgForForms,
                        event_type: stripeEventType,
                        amount_usd: stripeAmountUsd,
                      }),
                    activeOrgForForms,
                  )
                }
                className="inline-flex items-center gap-1.5 rounded-md bg-sky-600 px-3 py-1.5 font-semibold text-white hover:bg-sky-500 disabled:opacity-50"
              >
                <CreditCard className="h-3.5 w-3.5" />
                Sign &amp; Dispatch Webhook to {activeOrgForForms}
              </button>
            </div>
          )}
        </section>
      )}

      {/* Interactive Chaos & Financial Lifecycle Simulator */}
      <section className="mb-6 rounded-xl border border-zinc-800 bg-zinc-900/50 p-5">
        <div className="flex flex-col gap-2 sm:flex-row sm:items-center sm:justify-between">
          <div>
            <h2 className="flex items-center gap-2 text-sm font-semibold text-zinc-100">
              <Flame className="h-4 w-4 text-amber-400" />
              Interactive Chaos &amp; Financial Invariant Simulator
            </h2>
            <p className="mt-0.5 text-xs text-zinc-400">
              Trigger live concurrency storms and adversarial payment events against the FastAPI
              ledger, then inspect the resulting balanced journal entries below.
            </p>
          </div>
          <span className="font-mono text-[11px] text-zinc-500">POST /v1/demo/simulate</span>
        </div>

        <div className="mt-4 grid grid-cols-1 gap-3 md:grid-cols-3">
          <button
            type="button"
            disabled={busyAction !== null}
            onClick={() =>
              void runSimulation(
                "concurrency_holds",
                "60× Concurrent AI Hold + Settle Storm",
                "org_acme_demo",
              )
            }
            className="group flex flex-col items-start rounded-lg border border-zinc-800 bg-zinc-950/70 p-3.5 text-left transition hover:border-emerald-500/40 hover:bg-zinc-900 disabled:opacity-50"
          >
            <span className="flex items-center gap-1.5 text-xs font-semibold text-emerald-300">
              <Zap className="h-3.5 w-3.5" />
              {busyAction === "concurrency_holds"
                ? "Running 60× storm..."
                : "1. 60× Concurrent Hold Storm"}
            </span>
            <span className="mt-1 text-xs text-zinc-400">
              Grants $10 expiring promo + $10 prepaid, fires 60 simultaneous $1.00 holds, proves
              zero double-spend &amp; FIFO promo burn.
            </span>
          </button>

          <button
            type="button"
            disabled={busyAction !== null}
            onClick={() =>
              void runSimulation(
                "duplicate_webhooks",
                "15× Duplicate Stripe Webhook Storm",
                "org_acme_demo",
              )
            }
            className="group flex flex-col items-start rounded-lg border border-zinc-800 bg-zinc-950/70 p-3.5 text-left transition hover:border-sky-500/40 hover:bg-zinc-900 disabled:opacity-50"
          >
            <span className="flex items-center gap-1.5 text-xs font-semibold text-sky-300">
              <Lock className="h-3.5 w-3.5" />
              {busyAction === "duplicate_webhooks"
                ? "Firing 15× webhooks..."
                : "2. 15× Duplicate Stripe Webhooks"}
            </span>
            <span className="mt-1 text-xs text-zinc-400">
              Sends 15 identical HMAC-signed invoice.paid ($25) webhooks simultaneously; verifies
              exact once-only ledger credit.
            </span>
          </button>

          <button
            type="button"
            disabled={busyAction !== null}
            onClick={() =>
              void runSimulation(
                "chargeback_lifecycle",
                "LLM-Jacking Chargeback & Auto-Freeze Lifecycle",
                "org_chargeback_demo",
              )
            }
            className="group flex flex-col items-start rounded-lg border border-zinc-800 bg-zinc-950/70 p-3.5 text-left transition hover:border-rose-500/40 hover:bg-zinc-900 disabled:opacity-50"
          >
            <span className="flex items-center gap-1.5 text-xs font-semibold text-rose-300">
              <ShieldAlert className="h-3.5 w-3.5" />
              {busyAction === "chargeback_lifecycle"
                ? "Simulating chargeback..."
                : "3. Chargeback & Auto-Freeze"}
            </span>
            <span className="mt-1 text-xs text-zinc-400">
              $50 top-up → $30 high-tier model burn → dispute.created (auto-freeze) → dispute.lost
              (claws back $20 unspent + books $30 net loss).
            </span>
          </button>
        </div>

        {lastAction && (
          <div className="mt-4 rounded-lg border border-zinc-800 bg-zinc-950 p-3">
            <div className="mb-1.5 flex items-center justify-between">
              <span className="text-xs font-semibold text-zinc-200">{lastAction.title}</span>
              <span className="font-mono text-[11px] text-emerald-400">VERIFIED</span>
            </div>
            <pre className="max-h-36 overflow-auto font-mono text-[11px] leading-relaxed text-zinc-300">
              {JSON.stringify(lastAction.payload, null, 2)}
            </pre>
          </div>
        )}
      </section>

      {/* Main Two-Column Inspector */}
      <div className="grid grid-cols-1 gap-6 lg:grid-cols-12">
        {/* Left 7 columns: Organizations, Grants, Tabbed Holds / Usage / FinOps / Recon */}
        <div className="space-y-6 lg:col-span-7">
          {/* Organizations */}
          <section className="rounded-xl border border-zinc-800 bg-zinc-900/50">
            <div className="flex items-center justify-between border-b border-zinc-800 px-4 py-3">
              <h2 className="text-sm font-semibold text-zinc-100">Organizations &amp; Balances</h2>
              <span className="font-mono text-[11px] text-zinc-500">
                Click row to inspect FIFO grants
              </span>
            </div>
            <div className="overflow-x-auto">
              <table className="w-full text-left text-xs">
                <thead className="border-b border-zinc-800/80 text-[11px] uppercase tracking-wider text-zinc-500">
                  <tr>
                    <th className="px-4 py-2.5">Org</th>
                    <th className="px-4 py-2.5">Status</th>
                    <th className="px-4 py-2.5 text-right">Prepaid</th>
                    <th className="px-4 py-2.5 text-right">Held</th>
                    <th className="px-4 py-2.5 text-right">Postpaid AR</th>
                    <th className="px-4 py-2.5 text-right">Disputed</th>
                  </tr>
                </thead>
                <tbody className="divide-y divide-zinc-800/60 font-mono tabular-nums">
                  {orgs.length === 0 ? (
                    <tr>
                      <td colSpan={6} className="px-4 py-6 text-center font-sans text-zinc-500">
                        No organizations yet — click a chaos simulator scenario or open QA Workbench
                        above.
                      </td>
                    </tr>
                  ) : (
                    orgs.map((o) => {
                      const active = o.org_id === selectedOrgId;
                      return (
                        <tr
                          key={o.org_id}
                          onClick={() => void handleSelectOrg(o.org_id)}
                          className={`cursor-pointer transition ${
                            active ? "bg-emerald-500/10" : "hover:bg-zinc-800/40"
                          }`}
                        >
                          <td className="px-4 py-2.5 font-sans">
                            <div className="font-medium text-zinc-100">{o.name}</div>
                            <div className="font-mono text-[11px] text-zinc-500">{o.org_id}</div>
                          </td>
                          <td className="px-4 py-2.5">
                            <StatusBadge status={o.is_frozen ? "FROZEN" : "CLEAN"} />
                          </td>
                          <td className="px-4 py-2.5 text-right text-emerald-300">
                            {formatNanosUsd(o.prepaid_credits_nanos_str ?? o.prepaid_credits_nanos)}
                          </td>
                          <td className="px-4 py-2.5 text-right text-amber-300">
                            {formatNanosUsd(o.held_credits_nanos_str ?? o.held_credits_nanos)}
                          </td>
                          <td className="px-4 py-2.5 text-right text-zinc-300">
                            {formatNanosUsd(o.postpaid_ar_nanos_str ?? o.postpaid_ar_nanos)}
                          </td>
                          <td className="px-4 py-2.5 text-right text-rose-300">
                            {formatNanosUsd(o.disputed_ar_nanos_str ?? o.disputed_ar_nanos)}
                          </td>
                        </tr>
                      );
                    })
                  )}
                </tbody>
              </table>
            </div>
          </section>

          {/* Selected Org FIFO Credit Grants */}
          {selectedOrgDetail && (
            <section className="rounded-xl border border-zinc-800 bg-zinc-900/50">
              <div className="flex items-center justify-between border-b border-zinc-800 px-4 py-3">
                <h2 className="text-sm font-semibold text-zinc-100">
                  FIFO Credit Grants —{" "}
                  <span className="font-mono text-emerald-400">{selectedOrgDetail.org_id}</span>
                </h2>
                <span className="font-mono text-[11px] text-zinc-500">
                  Burn order: priority ASC, expires_at ASC
                </span>
              </div>
              <div className="overflow-x-auto">
                <table className="w-full text-left text-xs">
                  <thead className="border-b border-zinc-800/80 text-[11px] uppercase tracking-wider text-zinc-500">
                    <tr>
                      <th className="px-4 py-2.5">Grant ID</th>
                      <th className="px-4 py-2.5">Type</th>
                      <th className="px-4 py-2.5 text-right">Initial</th>
                      <th className="px-4 py-2.5 text-right">Remaining</th>
                      <th className="px-4 py-2.5">Expires</th>
                    </tr>
                  </thead>
                  <tbody className="divide-y divide-zinc-800/60 font-mono tabular-nums">
                    {selectedOrgDetail.grants.length === 0 ? (
                      <tr>
                        <td colSpan={5} className="px-4 py-5 text-center font-sans text-zinc-500">
                          No credit grants for this organization.
                        </td>
                      </tr>
                    ) : (
                      selectedOrgDetail.grants.map((g) => (
                        <tr
                          key={g.id}
                          onClick={() =>
                            g.journal_entry_id && setHighlightedJournalId(g.journal_entry_id)
                          }
                          className="cursor-pointer hover:bg-zinc-800/30"
                        >
                          <td className="px-4 py-2 text-zinc-400">{g.id}</td>
                          <td className="px-4 py-2">
                            <span
                              className={`rounded px-1.5 py-0.5 text-[10px] font-semibold ${
                                g.grant_type === "PROMOTIONAL"
                                  ? "bg-purple-500/15 text-purple-300"
                                  : "bg-sky-500/15 text-sky-300"
                              }`}
                            >
                              {g.grant_type} (P{g.priority})
                            </span>
                          </td>
                          <td className="px-4 py-2 text-right text-zinc-400">
                            {formatNanosUsd(g.initial_nanos_str ?? g.initial_nanos)}
                          </td>
                          <td className="px-4 py-2 text-right font-medium text-emerald-300">
                            {formatNanosUsd(g.remaining_nanos_str ?? g.remaining_nanos)}
                          </td>
                          <td className="px-4 py-2 text-zinc-500">
                            {g.expires_at ? g.expires_at.slice(0, 10) : "Never"}
                          </td>
                        </tr>
                      ))
                    )}
                  </tbody>
                </table>
              </div>
            </section>
          )}

          {/* Tabbed Holds / Usage Events / FinOps Spend / Reconciliation History */}
          <section className="rounded-xl border border-zinc-800 bg-zinc-900/50">
            <div className="flex flex-wrap items-center justify-between gap-2 border-b border-zinc-800 px-4 py-3">
              <div className="flex flex-wrap gap-1.5">
                {(
                  [
                    ["holds", `Pre-Flight Holds (${holds.length})`],
                    ["usage", `Usage Events (${usageEvents.length})`],
                    ["finops", `FinOps by Model (${usageSummary?.groups.length ?? 0})`],
                    ["recon", `Recon History (${reconRuns.length})`],
                  ] as const
                ).map(([tab, label]) => (
                  <button
                    key={tab}
                    type="button"
                    onClick={() => setActivityTab(tab)}
                    className={`rounded-md px-2.5 py-1 text-xs font-medium transition ${
                      activityTab === tab
                        ? "bg-zinc-800 text-zinc-100"
                        : "text-zinc-400 hover:text-zinc-200"
                    }`}
                  >
                    {label}
                  </button>
                ))}
              </div>
              <span className="font-mono text-[11px] text-zinc-500">
                Click row to highlight journal entry
              </span>
            </div>

            {activityTab === "holds" && (
              <div className="overflow-x-auto">
                <table className="w-full text-left text-xs">
                  <thead className="border-b border-zinc-800/80 text-[11px] uppercase tracking-wider text-zinc-500">
                    <tr>
                      <th className="px-4 py-2.5">Hold</th>
                      <th className="px-4 py-2.5">Model / Deployment</th>
                      <th className="px-4 py-2.5">Status</th>
                      <th className="px-4 py-2.5 text-right">Reserved</th>
                      <th className="px-4 py-2.5 text-right">Settled / Actions</th>
                    </tr>
                  </thead>
                  <tbody className="divide-y divide-zinc-800/60 font-mono tabular-nums">
                    {holds.length === 0 ? (
                      <tr>
                        <td colSpan={5} className="px-4 py-5 text-center font-sans text-zinc-500">
                          No credit holds recorded yet.
                        </td>
                      </tr>
                    ) : (
                      holds.map((h) => (
                        <tr
                          key={h.hold_id}
                          onClick={() =>
                            setHighlightedJournalId(
                              h.settlement_journal_id ?? h.hold_journal_id ?? null,
                            )
                          }
                          className="cursor-pointer hover:bg-zinc-800/30"
                        >
                          <td className="px-4 py-2">
                            <div className="text-zinc-200">{h.hold_id}</div>
                            <div className="text-[10px] text-zinc-500">{h.org_id}</div>
                          </td>
                          <td className="px-4 py-2">
                            <div className="text-zinc-300">{h.model}</div>
                            <div className="text-[10px] text-zinc-500">
                              {h.provider ?? "custom"}
                              {h.deployment ? ` · ${h.deployment}` : ""}
                            </div>
                          </td>
                          <td className="px-4 py-2">
                            <StatusBadge status={h.status} />
                          </td>
                          <td className="px-4 py-2 text-right text-amber-300">
                            {formatNanosUsd(h.held_nanos_str ?? h.held_nanos)}
                          </td>
                          <td className="px-4 py-2 text-right">
                            {h.status === "ACTIVE" ? (
                              <div className="inline-flex gap-1.5">
                                <button
                                  type="button"
                                  onClick={(e) => {
                                    e.stopPropagation();
                                    void handleQuickSettleHold(h);
                                  }}
                                  className="rounded bg-emerald-600/80 px-2 py-0.5 text-[10px] font-semibold text-white hover:bg-emerald-500"
                                >
                                  Settle
                                </button>
                                <button
                                  type="button"
                                  onClick={(e) => {
                                    e.stopPropagation();
                                    void handleQuickReleaseHold(h);
                                  }}
                                  className="rounded bg-zinc-700 px-2 py-0.5 text-[10px] font-semibold text-zinc-200 hover:bg-zinc-600"
                                >
                                  Release
                                </button>
                              </div>
                            ) : (
                              <span className="text-emerald-300">
                                {formatNanosUsd(h.settled_nanos_str ?? h.settled_nanos)}
                              </span>
                            )}
                          </td>
                        </tr>
                      ))
                    )}
                  </tbody>
                </table>
              </div>
            )}

            {activityTab === "usage" && (
              <div className="overflow-x-auto">
                <table className="w-full text-left text-xs">
                  <thead className="border-b border-zinc-800/80 text-[11px] uppercase tracking-wider text-zinc-500">
                    <tr>
                      <th className="px-4 py-2.5">Event</th>
                      <th className="px-4 py-2.5">Provider / Model</th>
                      <th className="px-4 py-2.5">Units (In / Out / Reas / GPU)</th>
                      <th className="px-4 py-2.5 text-right">Cost</th>
                    </tr>
                  </thead>
                  <tbody className="divide-y divide-zinc-800/60 font-mono tabular-nums">
                    {usageEvents.length === 0 ? (
                      <tr>
                        <td colSpan={4} className="px-4 py-5 text-center font-sans text-zinc-500">
                          No usage events metered yet.
                        </td>
                      </tr>
                    ) : (
                      usageEvents.map((ev) => (
                        <tr
                          key={ev.event_id}
                          onClick={() => setHighlightedJournalId(ev.journal_entry_id)}
                          className="cursor-pointer hover:bg-zinc-800/30"
                        >
                          <td className="px-4 py-2">
                            <div className="text-zinc-200">{ev.event_id}</div>
                            <div className="text-[10px] text-zinc-500">{ev.org_id}</div>
                          </td>
                          <td className="px-4 py-2">
                            <div className="text-zinc-300">{ev.model}</div>
                            <div className="text-[10px] text-zinc-500">
                              {ev.provider ?? "custom"} · {ev.deployment ?? "cloud-api"}
                            </div>
                          </td>
                          <td className="px-4 py-2 text-zinc-400">
                            <div>
                              {ev.input_tokens.toLocaleString()} in /{" "}
                              {ev.output_tokens.toLocaleString()} out
                            </div>
                            <div className="text-[10px] text-zinc-500">
                              {(ev.reasoning_tokens ?? 0) > 0
                                ? `${(ev.reasoning_tokens ?? 0).toLocaleString()} reas · `
                                : ""}
                              {ev.cache_read_input_tokens > 0
                                ? `${ev.cache_read_input_tokens.toLocaleString()} cache · `
                                : ""}
                              {(ev.compute_ms ?? 0) > 0
                                ? `${(ev.compute_ms ?? 0).toLocaleString()} ms GPU`
                                : "0 ms"}
                            </div>
                          </td>
                          <td className="px-4 py-2 text-right text-emerald-300">
                            {formatNanosUsd(ev.computed_cost_nanos_str ?? ev.computed_cost_nanos)}
                          </td>
                        </tr>
                      ))
                    )}
                  </tbody>
                </table>
              </div>
            )}

            {activityTab === "finops" && (
              <div className="overflow-x-auto">
                <table className="w-full text-left text-xs">
                  <thead className="border-b border-zinc-800/80 text-[11px] uppercase tracking-wider text-zinc-500">
                    <tr>
                      <th className="px-4 py-2.5">Provider / Model</th>
                      <th className="px-4 py-2.5">Deployment</th>
                      <th className="px-4 py-2.5 text-right">Calls</th>
                      <th className="px-4 py-2.5 text-right">Tokens + GPU</th>
                      <th className="px-4 py-2.5 text-right">Total Spend</th>
                    </tr>
                  </thead>
                  <tbody className="divide-y divide-zinc-800/60 font-mono tabular-nums">
                    {!usageSummary || usageSummary.groups.length === 0 ? (
                      <tr>
                        <td colSpan={5} className="px-4 py-5 text-center font-sans text-zinc-500">
                          No multi-provider / OSS spend recorded yet.
                        </td>
                      </tr>
                    ) : (
                      usageSummary.groups.map((g) => (
                        <tr
                          key={`${g.provider}:${g.model}:${g.deployment}`}
                          className="hover:bg-zinc-800/30"
                        >
                          <td className="px-4 py-2">
                            <div className="text-zinc-200">{g.model}</div>
                            <div className="text-[10px] text-sky-300">{g.provider}</div>
                          </td>
                          <td className="px-4 py-2 text-zinc-400">{g.deployment}</td>
                          <td className="px-4 py-2 text-right text-zinc-300">
                            {g.event_count.toLocaleString()}
                          </td>
                          <td className="px-4 py-2 text-right text-zinc-400">
                            <div>
                              {(
                                g.input_tokens +
                                g.output_tokens +
                                g.reasoning_tokens +
                                g.cached_tokens
                              ).toLocaleString()}{" "}
                              tok
                            </div>
                            {g.compute_ms > 0 && (
                              <div className="text-[10px] text-purple-300">
                                {(g.compute_ms / 1000).toFixed(2)}s GPU
                              </div>
                            )}
                          </td>
                          <td className="px-4 py-2 text-right font-medium text-emerald-300">
                            {formatNanosUsd(g.total_cost_nanos_str ?? g.total_cost_nanos)}
                          </td>
                        </tr>
                      ))
                    )}
                  </tbody>
                </table>
              </div>
            )}

            {activityTab === "recon" && (
              <div className="overflow-x-auto">
                <table className="w-full text-left text-xs">
                  <thead className="border-b border-zinc-800/80 text-[11px] uppercase tracking-wider text-zinc-500">
                    <tr>
                      <th className="px-4 py-2.5">Run</th>
                      <th className="px-4 py-2.5">Status</th>
                      <th className="px-4 py-2.5 text-right">Usage Δ</th>
                      <th className="px-4 py-2.5 text-right">Stripe Δ</th>
                      <th className="px-4 py-2.5 text-right">Holds Δ</th>
                      <th className="px-4 py-2.5 text-right">Grants Δ</th>
                    </tr>
                  </thead>
                  <tbody className="divide-y divide-zinc-800/60 font-mono tabular-nums">
                    {reconRuns.length === 0 ? (
                      <tr>
                        <td colSpan={6} className="px-4 py-5 text-center font-sans text-zinc-500">
                          No reconciliation runs yet.
                        </td>
                      </tr>
                    ) : (
                      reconRuns.map((r) => (
                        <tr key={r.run_id} className="hover:bg-zinc-800/30">
                          <td className="px-4 py-2 text-zinc-300">{r.run_id}</td>
                          <td className="px-4 py-2">
                            <StatusBadge status={r.status} />
                          </td>
                          <td className="px-4 py-2 text-right text-zinc-400">
                            {r.usage_vs_ledger_diff_nanos}
                          </td>
                          <td className="px-4 py-2 text-right text-zinc-400">
                            {r.stripe_vs_ledger_diff_nanos}
                          </td>
                          <td className="px-4 py-2 text-right text-zinc-400">
                            {r.active_holds_diff_nanos}
                          </td>
                          <td className="px-4 py-2 text-right text-zinc-400">
                            {r.grant_backing_diff_nanos}
                          </td>
                        </tr>
                      ))
                    )}
                  </tbody>
                </table>
              </div>
            )}
          </section>
        </div>

        {/* Right 5 columns: Immutable Double-Entry Journal & Universal AI/OSS Pricing Catalog */}
        <div className="space-y-6 lg:col-span-5">
          <section className="rounded-xl border border-zinc-800 bg-zinc-900/50">
            <div className="flex items-center justify-between border-b border-zinc-800 px-4 py-3">
              <h2 className="text-sm font-semibold text-zinc-100">Double-Entry Journal Feed</h2>
              <span className="font-mono text-[11px] text-zinc-500">
                Append-only · ΣDr = ΣCr
              </span>
            </div>
            <div className="max-h-[560px] divide-y divide-zinc-800/70 overflow-y-auto">
              {entries.length === 0 ? (
                <div className="px-4 py-8 text-center text-xs text-zinc-500">
                  No journal entries yet.
                </div>
              ) : (
                entries.map((entry) => {
                  const isHighlighted = highlightedJournalId === entry.id;
                  return (
                    <div
                      key={entry.id}
                      className={`px-4 py-3 transition ${
                        isHighlighted
                          ? "bg-emerald-500/10 ring-1 ring-inset ring-emerald-500/40"
                          : ""
                      }`}
                    >
                      <div className="flex items-center justify-between gap-2">
                        <div className="flex items-center gap-1.5">
                          <span className="rounded bg-zinc-800 px-1.5 py-0.5 font-mono text-[10px] font-semibold text-zinc-200">
                            {entry.entry_type}
                          </span>
                          <span className="font-mono text-[10px] text-zinc-500">{entry.id}</span>
                        </div>
                        <span className="font-mono text-[10px] text-zinc-500">
                          {formatShortTime(entry.effective_at)}
                        </span>
                      </div>
                      <p className="mt-1 truncate text-xs text-zinc-300">{entry.description}</p>
                      <div className="mt-2 space-y-1 rounded-md bg-zinc-950/80 p-2 font-mono text-[11px] tabular-nums">
                        {entry.lines.map((ln, idx) => (
                          <div
                            key={`${entry.id}-${ln.account_id}-${idx}`}
                            className="flex items-center justify-between gap-2"
                          >
                            <div className="flex min-w-0 items-center gap-2">
                              <span
                                className={`w-12 shrink-0 text-[10px] font-semibold ${
                                  ln.side === "DEBIT" ? "text-amber-300" : "text-emerald-300"
                                }`}
                              >
                                {ln.side}
                              </span>
                              <span className="truncate text-zinc-400">{ln.account_id}</span>
                            </div>
                            <span className="shrink-0 text-zinc-200">
                              {formatNanosUsd(ln.amount_nanos_str ?? ln.amount_nanos)}
                            </span>
                          </div>
                        ))}
                      </div>
                    </div>
                  );
                })
              )}
            </div>
          </section>

          {/* Effective-Dated Universal AI & OSS Pricing Catalog */}
          <section className="rounded-xl border border-zinc-800 bg-zinc-900/50">
            <div className="flex items-center justify-between border-b border-zinc-800 px-4 py-3">
              <h2 className="text-sm font-semibold text-zinc-100">
                Effective-Dated AI &amp; OSS Pricing Catalog
              </h2>
              <span className="font-mono text-[11px] text-zinc-500">nanos/tok · nanos/ms</span>
            </div>
            <div className="max-h-[520px] divide-y divide-zinc-800/60 overflow-y-auto">
              {pricing.map((p) => {
                const computeNanos = p.compute_nanos_per_ms ?? 0;
                const isZeroFree =
                  p.input_nanos_per_token === 0 &&
                  p.output_nanos_per_token === 0 &&
                  computeNanos === 0;
                return (
                  <div key={p.id} className="px-4 py-3 text-xs">
                    <div className="flex flex-wrap items-center justify-between gap-1.5">
                      <div>
                        <span className="font-mono font-semibold text-zinc-100">{p.model}</span>
                        <span className="ml-2 font-mono text-[10px] text-sky-300">
                          {p.provider ?? "custom"}
                        </span>
                      </div>
                      <div className="flex items-center gap-1.5">
                        <StatusBadge status={p.billing_mode ?? "PER_TOKEN"} />
                        {p.batch_discount_bps > 0 && (
                          <span className="rounded bg-zinc-800 px-1.5 py-0.5 font-mono text-[10px] text-zinc-400">
                            Batch -{(p.batch_discount_bps / 100).toFixed(0)}%
                          </span>
                        )}
                      </div>
                    </div>

                    {isZeroFree ? (
                      <p className="mt-1.5 font-mono text-[11px] text-emerald-400">
                        $0.00 Free Local / OSS Dev Telemetry (no zero-amount ledger lines)
                      </p>
                    ) : (
                      <div className="mt-1.5 grid grid-cols-2 gap-x-4 gap-y-1 font-mono text-[11px] tabular-nums text-zinc-400">
                        {(p.input_nanos_per_token > 0 || p.output_nanos_per_token > 0) && (
                          <>
                            <div>In: {p.input_nanos_per_token.toLocaleString()} n/tok</div>
                            <div>Out: {p.output_nanos_per_token.toLocaleString()} n/tok</div>
                            <div>
                              Reas:{" "}
                              {(
                                p.reasoning_nanos_per_token || p.output_nanos_per_token
                              ).toLocaleString()}{" "}
                              n/tok
                            </div>
                            <div>Cache R: {p.cache_read_nanos_per_token.toLocaleString()} n/tok</div>
                          </>
                        )}
                        {computeNanos > 0 && (
                          <div className="col-span-2 text-purple-300">
                            GPU Compute: {computeNanos.toLocaleString()} n/ms (
                            {formatGpuHourlyFromNanosPerMs(computeNanos)})
                          </div>
                        )}
                      </div>
                    )}
                  </div>
                );
              })}
            </div>
          </section>
        </div>
      </div>
    </div>
  );
}
