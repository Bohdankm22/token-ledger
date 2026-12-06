"use client";

import { useCallback, useEffect, useState } from "react";
import {
  Activity,
  AlertTriangle,
  CheckCircle2,
  Clock,
  Flame,
  Lock,
  RefreshCw,
  Scale,
  ShieldAlert,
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
} from "@/lib/api";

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

function StatusBadge({ status }: { status: string }) {
  const styles: Record<string, string> = {
    ACTIVE: "bg-amber-500/15 text-amber-300 border-amber-500/30",
    SETTLED: "bg-emerald-500/15 text-emerald-300 border-emerald-500/30",
    RELEASED: "bg-zinc-700/40 text-zinc-300 border-zinc-600/40",
    EXPIRED: "bg-rose-500/15 text-rose-300 border-rose-500/30",
    CLEAN: "bg-emerald-500/15 text-emerald-300 border-emerald-500/30",
    FROZEN: "bg-rose-500/15 text-rose-300 border-rose-500/30",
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

export default function ConsolePage() {
  const [overview, setOverview] = useState<LedgerOverview | null>(null);
  const [orgs, setOrgs] = useState<OrgSummary[]>([]);
  const [selectedOrgId, setSelectedOrgId] = useState<string | null>(null);
  const [selectedOrgDetail, setSelectedOrgDetail] = useState<OrgDetail | null>(null);
  const [holds, setHolds] = useState<HoldItem[]>([]);
  const [entries, setEntries] = useState<JournalEntryItem[]>([]);
  const [pricing, setPricing] = useState<PricingVersionItem[]>([]);
  const [recon, setRecon] = useState<ReconciliationResult | null>(null);
  const [lastAction, setLastAction] = useState<{
    title: string;
    payload: Record<string, unknown>;
  } | null>(null);
  const [busyAction, setBusyAction] = useState<string | null>(null);
  const [error, setError] = useState<string | null>(null);

  const refreshAll = useCallback(async (orgToInspect?: string | null) => {
    try {
      setError(null);
      const [ov, orgRes, holdsRes, entriesRes, pricingRes] = await Promise.all([
        api.getOverview(),
        api.listOrgs(),
        api.listHolds(20),
        api.listEntries(20),
        api.listPricing(),
      ]);
      setOverview(ov);
      setOrgs(orgRes.orgs);
      setHolds(holdsRes.holds);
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
  }, [selectedOrgId]);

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

  const runSimulation = async (scenario: ChaosScenario, label: string, orgId: string) => {
    setBusyAction(scenario);
    try {
      const res = await api.simulateChaos(scenario, orgId, 60);
      setLastAction({ title: label, payload: res });
      await refreshAll(orgId);
    } catch (err) {
      setError(err instanceof Error ? err.message : "Simulation failed");
    } finally {
      setBusyAction(null);
    }
  };

  const handleRunReconciliation = async () => {
    setBusyAction("reconcile");
    try {
      const res = await api.runReconciliation();
      setRecon(res);
      setLastAction({
        title: "3-Way Financial Reconciliation",
        payload: res as unknown as Record<string, unknown>,
      });
      await refreshAll(selectedOrgId);
    } catch (err) {
      setError(err instanceof Error ? err.message : "Reconciliation failed");
    } finally {
      setBusyAction(null);
    }
  };

  const handleSweepHolds = async () => {
    setBusyAction("sweep");
    try {
      const res = await api.sweepExpiredHolds();
      setLastAction({ title: "TTL Expired Hold Sweeper", payload: res });
      await refreshAll(selectedOrgId);
    } catch (err) {
      setError(err instanceof Error ? err.message : "Hold sweep failed");
    } finally {
      setBusyAction(null);
    }
  };

  const balanced = overview?.invariants.balanced ?? true;
  const stripeClearing = overview?.system_accounts["sys:stripe_clearing"]?.balance_nanos ?? 0;
  const usageRevenue = overview?.system_accounts["sys:usage_revenue"]?.balance_nanos ?? 0;
  const chargebackLoss = overview?.system_accounts["sys:chargeback_loss"]?.balance_nanos ?? 0;

  return (
    <div className="mx-auto max-w-7xl px-4 py-6 sm:px-6 lg:px-8">
      {/* Header */}
      <header className="mb-6 flex flex-col gap-4 border-b border-zinc-800/80 pb-5 lg:flex-row lg:items-center lg:justify-between">
        <div>
          <div className="flex items-center gap-2.5">
            <div className="flex h-8 w-8 items-center justify-center rounded-lg bg-emerald-500/15 ring-1 ring-emerald-500/30">
              <Scale className="h-4 w-4 text-emerald-400" />
            </div>
            <h1 className="text-xl font-semibold tracking-tight text-zinc-100">
              TokenLedger Console
            </h1>
            <span className="rounded-md border border-zinc-800 bg-zinc-900 px-2 py-0.5 font-mono text-[11px] text-zinc-400">
              BIGINT nanodollars (10⁻⁹ USD)
            </span>
          </div>
          <p className="mt-1.5 text-sm text-zinc-400">
            Double-entry LLM metering, pre-flight credit holds, FIFO grant burn &amp; 3-way Stripe
            reconciliation
          </p>
        </div>

        <div className="flex flex-wrap items-center gap-2.5">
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
                  ? `INVARIANT OK · Δ ${overview.invariants.imbalance_nanos} nanos`
                  : `DRIFT DETECTED · Δ ${overview.invariants.imbalance_nanos}`}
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
            onClick={() => void handleSweepHolds()}
            disabled={busyAction !== null}
            className="inline-flex items-center gap-1.5 rounded-lg border border-zinc-700 bg-zinc-900 px-3 py-1.5 text-xs font-medium text-zinc-200 transition hover:border-zinc-500 hover:bg-zinc-800 disabled:opacity-50"
          >
            <Clock className="h-3.5 w-3.5 text-amber-400" />
            Sweep TTL Holds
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
              <p className="font-medium">Could not reach TokenLedger API at {API_BASE_URL}</p>
              <p className="mt-1 font-mono text-xs text-rose-300/80">{error}</p>
              <p className="mt-2 text-xs text-zinc-300">
                Start the API locally with{" "}
                <code className="rounded bg-zinc-900 px-1.5 py-0.5 font-mono text-emerald-300">
                  make dev-api
                </code>{" "}
                or run the full PostgreSQL 16 stack with{" "}
                <code className="rounded bg-zinc-900 px-1.5 py-0.5 font-mono text-emerald-300">
                  docker compose up --build
                </code>
                .
              </p>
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
            sys:usage_revenue · {overview?.counts.usage_events ?? 0} usage events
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
            sys:chargeback_loss · dispute write-offs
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
            drift: {overview?.invariants.materialized_drift_nanos ?? 0} nanos ·{" "}
            {recon ? `recon: ${recon.status}` : `${overview?.counts.credit_grants ?? 0} grants`}
          </p>
        </div>
      </section>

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
                "60× Concurrent Claude Hold + Settle Storm",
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
                "Chargeback Dispute & Auto-Freeze Lifecycle",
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
              Processes $50 top-up → dispute.created (auto-freezes org) → dispute.lost (books
              chargeback expense).
            </span>
          </button>
        </div>

        {lastAction && (
          <div className="mt-4 rounded-lg border border-zinc-800 bg-zinc-950 p-3">
            <div className="mb-1.5 flex items-center justify-between">
              <span className="text-xs font-semibold text-zinc-200">{lastAction.title}</span>
              <span className="font-mono text-[11px] text-emerald-400">VERIFIED</span>
            </div>
            <pre className="max-h-44 overflow-auto font-mono text-[11px] leading-relaxed text-zinc-300">
              {JSON.stringify(lastAction.payload, null, 2)}
            </pre>
          </div>
        )}
      </section>

      {/* Main Two-Column Inspector */}
      <div className="grid grid-cols-1 gap-6 lg:grid-cols-12">
        {/* Left 7 columns: Organizations, Grants, Holds */}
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
                        No organizations yet — click a chaos simulator scenario above to populate
                        live data.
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
                            {formatNanosUsd(o.prepaid_credits_nanos)}
                          </td>
                          <td className="px-4 py-2.5 text-right text-amber-300">
                            {formatNanosUsd(o.held_credits_nanos)}
                          </td>
                          <td className="px-4 py-2.5 text-right text-zinc-300">
                            {formatNanosUsd(o.postpaid_ar_nanos)}
                          </td>
                          <td className="px-4 py-2.5 text-right text-rose-300">
                            {formatNanosUsd(o.disputed_ar_nanos)}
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
                        <tr key={g.id} className="hover:bg-zinc-800/30">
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
                            ${g.initial_usd}
                          </td>
                          <td className="px-4 py-2 text-right font-medium text-emerald-300">
                            ${g.remaining_usd}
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

          {/* Pre-Flight Credit Holds */}
          <section className="rounded-xl border border-zinc-800 bg-zinc-900/50">
            <div className="flex items-center justify-between border-b border-zinc-800 px-4 py-3">
              <h2 className="text-sm font-semibold text-zinc-100">
                Recent Pre-Flight Holds (HOLD → SETTLE / RELEASE)
              </h2>
              <span className="font-mono text-[11px] text-zinc-500">Latest {holds.length}</span>
            </div>
            <div className="overflow-x-auto">
              <table className="w-full text-left text-xs">
                <thead className="border-b border-zinc-800/80 text-[11px] uppercase tracking-wider text-zinc-500">
                  <tr>
                    <th className="px-4 py-2.5">Hold</th>
                    <th className="px-4 py-2.5">Model</th>
                    <th className="px-4 py-2.5">Status</th>
                    <th className="px-4 py-2.5 text-right">Reserved</th>
                    <th className="px-4 py-2.5 text-right">Settled</th>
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
                      <tr key={h.hold_id} className="hover:bg-zinc-800/30">
                        <td className="px-4 py-2">
                          <div className="text-zinc-200">{h.hold_id}</div>
                          <div className="text-[10px] text-zinc-500">{h.org_id}</div>
                        </td>
                        <td className="px-4 py-2 text-zinc-300">{h.model}</td>
                        <td className="px-4 py-2">
                          <StatusBadge status={h.status} />
                        </td>
                        <td className="px-4 py-2 text-right text-amber-300">${h.held_usd}</td>
                        <td className="px-4 py-2 text-right text-emerald-300">
                          ${h.settled_usd}
                        </td>
                      </tr>
                    ))
                  )}
                </tbody>
              </table>
            </div>
          </section>
        </div>

        {/* Right 5 columns: Immutable Double-Entry Journal & Pricing Catalog */}
        <div className="space-y-6 lg:col-span-5">
          {/* Immutable Double-Entry Journal Entries */}
          <section className="rounded-xl border border-zinc-800 bg-zinc-900/50">
            <div className="flex items-center justify-between border-b border-zinc-800 px-4 py-3">
              <h2 className="text-sm font-semibold text-zinc-100">Double-Entry Journal Feed</h2>
              <span className="font-mono text-[11px] text-zinc-500">
                Append-only · ΣDr = ΣCr
              </span>
            </div>
            <div className="max-h-[540px] divide-y divide-zinc-800/70 overflow-y-auto">
              {entries.length === 0 ? (
                <div className="px-4 py-8 text-center text-xs text-zinc-500">
                  No journal entries yet.
                </div>
              ) : (
                entries.map((entry) => (
                  <div key={entry.id} className="px-4 py-3">
                    <div className="flex items-center justify-between gap-2">
                      <span className="rounded bg-zinc-800 px-1.5 py-0.5 font-mono text-[10px] font-semibold text-zinc-200">
                        {entry.entry_type}
                      </span>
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
                          <span className="shrink-0 text-zinc-200">${ln.amount_usd}</span>
                        </div>
                      ))}
                    </div>
                  </div>
                ))
              )}
            </div>
          </section>

          {/* Effective-Dated Pricing Catalog */}
          <section className="rounded-xl border border-zinc-800 bg-zinc-900/50">
            <div className="flex items-center justify-between border-b border-zinc-800 px-4 py-3">
              <h2 className="text-sm font-semibold text-zinc-100">
                Effective-Dated Claude Pricing Catalog
              </h2>
              <span className="font-mono text-[11px] text-zinc-500">nanos / token</span>
            </div>
            <div className="divide-y divide-zinc-800/60">
              {pricing.map((p) => (
                <div key={p.id} className="px-4 py-3 text-xs">
                  <div className="flex items-center justify-between">
                    <span className="font-mono font-semibold text-zinc-100">{p.model}</span>
                    <span className="rounded bg-zinc-800 px-1.5 py-0.5 font-mono text-[10px] text-zinc-400">
                      Batch -{(p.batch_discount_bps / 100).toFixed(0)}%
                    </span>
                  </div>
                  <div className="mt-1.5 grid grid-cols-2 gap-x-4 gap-y-1 font-mono text-[11px] tabular-nums text-zinc-400">
                    <div>In: {p.input_nanos_per_token.toLocaleString()} n/tok</div>
                    <div>Out: {p.output_nanos_per_token.toLocaleString()} n/tok</div>
                    <div>Cache W: {p.cache_write_nanos_per_token.toLocaleString()}</div>
                    <div>Cache R: {p.cache_read_nanos_per_token.toLocaleString()}</div>
                  </div>
                </div>
              ))}
            </div>
          </section>
        </div>
      </div>
    </div>
  );
}
