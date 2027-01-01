import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";

import { describe, expect, it } from "vitest";

import {
  MeteredAnthropic,
  MeteredGemini,
  MeteredOpenAI,
  NANO_PER_USD,
  RetryDeadLetterQueue,
  TOKEN_LEDGER_SIGNATURE_HEADER,
  TokenLedgerApiError,
  TokenLedgerClient,
  createTokenLedgerMiddleware,
  extractUsage,
  meterInference,
  nanosToUsdString,
  parseNanos,
  signWebhookPayload,
  usdToNanos,
  verifyWebhookSignature,
  type IngestUsagePayload,
} from "../src/index.js";

interface MockLedgerCall {
  method: string;
  path: string;
  body: Record<string, unknown> | null;
  headers: Record<string, string>;
}

function createMockLedgerFetch() {
  const calls: MockLedgerCall[] = [];
  let holdCounter = 0;
  let eventCounter = 0;
  let failIngestAttemptsRemaining = 0;
  let nextHoldError: { status: number; error: string; detail: string } | null =
    null;

  const fetchImpl: typeof fetch = async (input, init) => {
    const url = new URL(typeof input === "string" ? input : input.toString());
    const method = init?.method ?? "GET";
    const rawHeaders = (init?.headers ?? {}) as Record<string, string>;
    const body =
      typeof init?.body === "string"
        ? (JSON.parse(init.body) as Record<string, unknown>)
        : null;

    calls.push({
      method,
      path: url.pathname,
      body,
      headers: rawHeaders,
    });

    if (method === "POST" && url.pathname === "/v1/holds") {
      if (nextHoldError) {
        const err = nextHoldError;
        nextHoldError = null;
        return new Response(
          JSON.stringify({ error: err.error, detail: err.detail }),
          { status: err.status, headers: { "Content-Type": "application/json" } },
        );
      }
      holdCounter += 1;
      const holdId = `hld_mock_${holdCounter}`;
      const estTokens =
        Number(body?.["estimated_input_tokens"] ?? 0) +
        Number(body?.["max_output_tokens"] ?? 0) +
        Number(body?.["estimated_reasoning_tokens"] ?? 0);
      return new Response(
        JSON.stringify({
          hold_id: holdId,
          org_id: body?.["org_id"],
          project_id: body?.["project_id"] ?? null,
          end_user_id: body?.["end_user_id"] ?? null,
          agent_run_id: body?.["agent_run_id"] ?? null,
          agent_run_limit_nanos: 0,
          estimated_tokens: estTokens,
          metadata: body?.["metadata"] ?? null,
          model: body?.["model"],
          provider: body?.["provider"] ?? "openai",
          deployment: body?.["deployment"] ?? "cloud-api",
          status: "ACTIVE",
          held_nanos: 15_000_000,
          held_nanos_str: "15000000",
          held_prepaid_nanos: 15_000_000,
          held_postpaid_nanos: 0,
          held_usd: "0.015000",
          expires_at: "2026-12-15T12:05:00Z",
          hold_journal_id: "je_hold_1",
        }),
        { status: 201, headers: { "Content-Type": "application/json" } },
      );
    }

    if (
      method === "POST" &&
      url.pathname.startsWith("/v1/holds/") &&
      url.pathname.endsWith("/release")
    ) {
      const holdId = url.pathname.split("/")[3];
      return new Response(
        JSON.stringify({
          hold_id: holdId,
          status: "RELEASED",
          held_nanos: 15_000_000,
          settlement_journal_id: "je_rel_1",
        }),
        { status: 200, headers: { "Content-Type": "application/json" } },
      );
    }

    if (method === "POST" && url.pathname === "/v1/usage/events") {
      if (failIngestAttemptsRemaining > 0) {
        failIngestAttemptsRemaining -= 1;
        return new Response(
          JSON.stringify({ error: "unavailable", detail: "ledger restarting" }),
          { status: 503, headers: { "Content-Type": "application/json" } },
        );
      }
      eventCounter += 1;
      const inTok = Number(body?.["input_tokens"] ?? 0);
      const outTok = Number(body?.["output_tokens"] ?? 0);
      const costNanos = BigInt(inTok) * 2000n + BigInt(outTok) * 8000n;
      return new Response(
        JSON.stringify({
          event_id: `ue_mock_${eventCounter}`,
          idempotent_replay: false,
          org_id: body?.["org_id"],
          project_id: body?.["project_id"] ?? null,
          end_user_id: body?.["end_user_id"] ?? null,
          agent_run_id: body?.["agent_run_id"] ?? null,
          metadata: body?.["metadata"] ?? null,
          model: body?.["model"],
          provider: body?.["provider"] ?? "openai",
          deployment: body?.["deployment"] ?? "cloud-api",
          pricing_version_id: "pv_mock_1",
          computed_cost_nanos: Number(costNanos),
          computed_cost_nanos_str: costNanos.toString(),
          computed_cost_usd: nanosToUsdString(costNanos),
          journal_entry_id: costNanos > 0n ? `je_settle_${eventCounter}` : null,
          hold_id: body?.["hold_id"] ?? null,
        }),
        { status: 201, headers: { "Content-Type": "application/json" } },
      );
    }

    if (method === "GET" && url.pathname.endsWith("/summary")) {
      // Return enterprise balance exceeding Number.MAX_SAFE_INTEGER (~$25M = 25_000_000_123_456_789 nanos)
      return new Response(
        JSON.stringify({
          org_id: "org_enterprise_whale",
          prepaid_credits_nanos: 25000000123456788, // truncated JS number
          prepaid_credits_nanos_str: "25000000123456789", // exact BigInt string!
          held_credits_nanos: 0,
          held_credits_nanos_str: "0",
          available_to_spend_nanos: 25000000123456788,
          available_to_spend_nanos_str: "25000000123456789",
        }),
        { status: 200, headers: { "Content-Type": "application/json" } },
      );
    }

    if (method === "POST" && url.pathname === "/v1/orgs/org_ent_ts/pricing-overrides") {
      return new Response(
        JSON.stringify({
          id: "po_ts_mock_1",
          org_id: "org_ent_ts",
          model: body?.["model"] ?? "*",
          contract_discount_bps: body?.["contract_discount_bps"] ?? 0,
          effective_from: body?.["effective_from"],
        }),
        { status: 201, headers: { "Content-Type": "application/json" } },
      );
    }

    if (method === "GET" && url.pathname === "/v1/orgs/org_ent_ts/pricing-overrides") {
      return new Response(
        JSON.stringify({
          org_id: "org_ent_ts",
          pricing_overrides: [{ id: "po_ts_mock_1", model: "gpt-4.1" }],
        }),
        { status: 200, headers: { "Content-Type": "application/json" } },
      );
    }

    if (
      method === "POST" &&
      (url.pathname === "/v1/orgs/org_ent_ts/volume-tiers" ||
        url.pathname === "/v1/pricing/volume-tiers")
    ) {
      return new Response(
        JSON.stringify({
          org_id: url.pathname.includes("org_ent_ts") ? "org_ent_ts" : null,
          period_type: body?.["period_type"] ?? "MONTHLY",
          volume_tiers: body?.["tiers"] ?? [],
        }),
        { status: 201, headers: { "Content-Type": "application/json" } },
      );
    }

    if (
      method === "GET" &&
      (url.pathname === "/v1/orgs/org_ent_ts/volume-tiers" ||
        url.pathname === "/v1/pricing/volume-tiers")
    ) {
      return new Response(
        JSON.stringify({
          org_id: url.pathname.includes("org_ent_ts") ? "org_ent_ts" : null,
          volume_tiers: [{ id: "vdt_ts_1", min_spend_usd: "0.000000", discount_bps: 0 }],
        }),
        { status: 200, headers: { "Content-Type": "application/json" } },
      );
    }

    if (method === "POST" && url.pathname === "/v1/pricing/estimate") {
      return new Response(
        JSON.stringify({
          model: body?.["model"],
          org_id: body?.["org_id"] ?? null,
          is_byok: body?.["is_byok"] ?? false,
          pricing_version_id: "pv_mock_1",
          pricing_override_id: body?.["org_id"] ? "po_ts_mock_1" : null,
          estimated_cost_nanos: body?.["is_byok"] ? 15_000_000 : 300_000_000,
          estimated_cost_nanos_str: body?.["is_byok"] ? "15000000" : "300000000",
          estimated_cost_usd: body?.["is_byok"] ? "0.015000" : "0.300000",
          upstream_cogs_nanos: body?.["is_byok"] ? 0 : 200_000_000,
          gross_margin_nanos: body?.["is_byok"] ? 15_000_000 : 100_000_000,
          gross_margin_bps: body?.["is_byok"] ? 10_000 : 3333,
        }),
        { status: 200, headers: { "Content-Type": "application/json" } },
      );
    }

    if (method === "GET" && url.pathname === "/v1/finops/margins") {
      return new Response(
        JSON.stringify({
          group_by: url.searchParams.get("group_by") ?? "org",
          groups: [
            {
              org_id: "org_ent_ts",
              event_count: 10,
              byok_event_count: 3,
              underwater_event_count: 0,
              revenue_nanos: 1_250_000_000,
              upstream_cogs_nanos: 1_000_000_000,
              gross_margin_nanos: 250_000_000,
              gross_margin_bps: 2000,
            },
          ],
          totals: {
            revenue_nanos: 1_250_000_000,
            upstream_cogs_nanos: 1_000_000_000,
            gross_margin_nanos: 250_000_000,
            gross_margin_bps: 2000,
          },
        }),
        { status: 200, headers: { "Content-Type": "application/json" } },
      );
    }

    if (method === "POST" && url.pathname === "/v1/ledger/checkpoints") {
      return new Response(
        JSON.stringify({
          checkpoint_batch_id: "ckb_ts_mock_1",
          cutoff_at: body?.["cutoff_at"] ?? "2026-08-01T12:00:00+00:00",
          watermark_line_id: 420,
          checkpoint_count: 4,
          checkpoints: [
            {
              checkpoint_id: 1,
              checkpoint_batch_id: "ckb_ts_mock_1",
              account_id: "org:org_ent_ts:prepaid_credits",
              org_id: body?.["org_id"] ?? "org_ent_ts",
              cutoff_at: body?.["cutoff_at"] ?? "2026-08-01T12:00:00+00:00",
              watermark_line_id: 420,
              is_pure_id_prefix: true,
              balance_nanos: 25000000123456788,
              balance_nanos_str: "25000000123456789",
              balance_usd: "25000000.123457",
              line_count: 210,
            },
          ],
        }),
        { status: 201, headers: { "Content-Type": "application/json" } },
      );
    }

    if (method === "GET" && url.pathname === "/v1/ledger/checkpoints") {
      return new Response(
        JSON.stringify({
          checkpoints: [
            {
              checkpoint_id: 1,
              checkpoint_batch_id: "ckb_ts_mock_1",
              account_id: "org:org_ent_ts:prepaid_credits",
              org_id: url.searchParams.get("org_id") ?? "org_ent_ts",
              watermark_line_id: 420,
              is_pure_id_prefix: true,
              balance_nanos_str: "25000000123456789",
              line_count: 210,
            },
          ],
          limit: Number(url.searchParams.get("limit") ?? 100),
          offset: Number(url.searchParams.get("offset") ?? 0),
        }),
        { status: 200, headers: { "Content-Type": "application/json" } },
      );
    }

    if (
      method === "GET" &&
      url.pathname.startsWith("/v1/ledger/accounts/") &&
      url.pathname.endsWith("/point-in-time")
    ) {
      const encodedAccount = url.pathname
        .replace("/v1/ledger/accounts/", "")
        .replace("/point-in-time", "");
      const accountId = decodeURIComponent(encodedAccount);
      return new Response(
        JSON.stringify({
          account_id: accountId,
          as_of: url.searchParams.get("as_of") ?? "2026-08-01T12:05:00+00:00",
          balance_nanos: 25000000123450000,
          balance_nanos_str: "25000000123450001",
          balance_usd: "25000000.123450",
          replay_plan: {
            accounts_evaluated: 1,
            checkpoints_used: 1,
            checkpoint_lines_skipped: 210,
            delta_lines_scanned: 3,
            used_pure_id_range: true,
          },
        }),
        { status: 200, headers: { "Content-Type": "application/json" } },
      );
    }

    if (method === "GET" && url.pathname === "/v1/admin/schema/migrations") {
      return new Response(
        JSON.stringify({
          dialect: "postgresql",
          applied_count: 2,
          pending_count: 0,
          skipped_count: 0,
          checksum_mismatches: [],
          applied: [
            { version: "001", name: "initial_schema" },
            { version: "002", name: "schema_migrations_and_partition_audit" },
          ],
          pending: [],
          skipped: [],
        }),
        { status: 200, headers: { "Content-Type": "application/json" } },
      );
    }

    if (method === "POST" && url.pathname === "/v1/admin/schema/migrations/apply") {
      return new Response(
        JSON.stringify({
          dialect: "postgresql",
          applied_now_count: 0,
          applied_now: [],
          already_applied: ["001", "002"],
          skipped: [],
        }),
        { status: 200, headers: { "Content-Type": "application/json" } },
      );
    }

    if (method === "GET" && url.pathname === "/v1/admin/storage/partitions") {
      return new Response(
        JSON.stringify({
          dialect: "postgresql",
          tables: [
            {
              table_name: url.searchParams.get("table_name") ?? "ledger_lines",
              partition_column: "created_at",
              is_partitioned: true,
              partition_count: 4,
              partitions: [{ partition_name: "ledger_lines_y2026m09", is_default: false }],
            },
          ],
        }),
        { status: 200, headers: { "Content-Type": "application/json" } },
      );
    }

    if (method === "POST" && url.pathname === "/v1/admin/storage/partitions/ensure") {
      return new Response(
        JSON.stringify({
          table_name: body?.["table_name"] ?? "ledger_lines",
          schema: "public",
          dialect: "postgresql",
          dry_run: Boolean(body?.["dry_run"]),
          created: ["ledger_lines_y2026m10", "ledger_lines_y2026m11"],
          existing: ["ledger_lines_y2026m09"],
          planned_ddl: [
            "CREATE TABLE IF NOT EXISTS ledger_lines_y2026m10 PARTITION OF ledger_lines FOR VALUES FROM ('2026-10-01T00:00:00+00:00') TO ('2026-11-01T00:00:00+00:00')",
          ],
        }),
        { status: 200, headers: { "Content-Type": "application/json" } },
      );
    }

    if (method === "GET" && url.pathname === "/v1/admin/admission/leases") {
      return new Response(
        JSON.stringify({
          backend: "quota_lease",
          tranche_size_nanos: 1_000_000_000,
          active_lease_count: 1,
          metrics: {
            local_authorizations: 420,
            local_releases: 12,
            tranche_refills: 1,
            db_fallbacks: 0,
            revocations: 0,
          },
          leases: [
            {
              lease_id: "lse_mock_1",
              org_id: url.searchParams.get("org_id") ?? "org_ent_ts",
              available_nanos: 580_000_000,
            },
          ],
        }),
        { status: 200, headers: { "Content-Type": "application/json" } },
      );
    }

    if (
      method === "POST" &&
      url.pathname.startsWith("/v1/admin/admission/leases/") &&
      url.pathname.endsWith("/revoke")
    ) {
      const orgId = decodeURIComponent(
        url.pathname.replace("/v1/admin/admission/leases/", "").replace("/revoke", ""),
      );
      return new Response(
        JSON.stringify({
          org_id: orgId,
          reason: body?.["reason"] ?? "admin_revoked",
          revoked_leases: 1,
          released_unencumbered_nanos: 580_000_000,
          in_flight_preserved_nanos: 20_000_000,
        }),
        { status: 200, headers: { "Content-Type": "application/json" } },
      );
    }

    if (method === "POST" && url.pathname === "/v1/usage/events/buffered") {
      return new Response(
        JSON.stringify({
          status: "buffered",
          idempotency_key: body?.["idempotency_key"],
          accepted: true,
          idempotent_replay: false,
          pending_count: 1,
        }),
        { status: 202, headers: { "Content-Type": "application/json" } },
      );
    }

    if (method === "GET" && url.pathname === "/v1/admin/rollup/stats") {
      return new Response(
        JSON.stringify({
          sink_backend: "in_memory",
          window_seconds: 60,
          pending_events: 1,
          flushes_completed: 2,
          total_events_settled: 2000,
          total_rollup_journals: 2,
          write_amplification_reduction_x: 1000.0,
        }),
        { status: 200, headers: { "Content-Type": "application/json" } },
      );
    }

    if (method === "POST" && url.pathname === "/v1/admin/rollup/flush") {
      return new Response(
        JSON.stringify({
          drained_events: 1,
          settled_events: 1,
          idempotent_replays_skipped: 0,
          rollup_journals_posted: 1,
          total_revenue_nanos: 2_000_000,
          total_revenue_usd: "0.002000",
          write_amplification_reduction_x: 1.0,
          remaining_pending: 0,
          buckets: [{ org_id: "org_ent_ts", model: "gpt-4.1", event_count: 1 }],
        }),
        { status: 200, headers: { "Content-Type": "application/json" } },
      );
    }

    if (method === "POST" && url.pathname === "/v1/orgs/org_ent_ts/invoices/close") {
      return new Response(
        JSON.stringify({
          invoice_id: "inv_ts_mock_1",
          invoice_number: "INV-202605-ABCDEF01",
          idempotency_key: body?.["idempotency_key"] ?? null,
          org_id: "org_ent_ts",
          currency: "usd",
          status: "FINALIZED",
          period_start: body?.["period_start"],
          period_end: body?.["period_end"],
          due_at: "2026-07-01T00:00:00+00:00",
          opening_ar_nanos: 0,
          opening_ar_usd: "0.000000",
          gross_usage_nanos: 15000000123456788,
          gross_usage_usd: "15000000.123457",
          volume_discount_nanos: 0,
          volume_discount_usd: "0.000000",
          total_usage_nanos: 15000000123456788,
          total_usage_nanos_str: "15000000123456789",
          total_usage_usd: "15000000.123457",
          prepaid_applied_nanos: 0,
          prepaid_applied_usd: "0.000000",
          postpaid_ar_accrued_nanos: 15000000123456788,
          postpaid_ar_accrued_usd: "15000000.123457",
          other_ar_adjustments_nanos: 0,
          period_ar_payments_nanos: 0,
          closing_ar_nanos: 15000000123456788,
          closing_ar_nanos_str: "15000000123456789",
          closing_ar_usd: "15000000.123457",
          amount_due_nanos: 15000000123456788,
          amount_due_nanos_str: "15000000123456789",
          amount_due_usd: "15000000.123457",
          amount_due_cents: 1500000012,
          ar_reconciliation_diff_nanos: 0,
          line_item_count: 1,
          usage_event_count: 1200,
          stripe_invoice_id: null,
          payment_journal_entry_id: null,
          void_reason: null,
          finalized_at: "2026-06-01T00:00:05+00:00",
          paid_at: null,
          voided_at: null,
          idempotent_replay: false,
          line_items: [
            {
              id: "ili_ts_mock_1",
              invoice_id: "inv_ts_mock_1",
              org_id: "org_ent_ts",
              provider: "openai",
              model: "gpt-4.1",
              deployment: "cloud-api",
              pricing_version_id: "pv_mock_1",
              description: "openai/gpt-4.1 (cloud-api, pv_mock_1) — 1200 req",
              event_count: 1200,
              net_amount_nanos: 15000000123456788,
              net_amount_nanos_str: "15000000123456789",
              amount_cents: 1500000012,
            },
          ],
          stripe_payload: {
            invoice: { amount_due: 1500000012, customer: body?.["stripe_customer_id"] ?? null },
            invoice_items: [{ amount: 1500000012 }],
          },
        }),
        { status: 201, headers: { "Content-Type": "application/json" } },
      );
    }

    if (method === "GET" && url.pathname === "/v1/orgs/org_ent_ts/invoices") {
      return new Response(
        JSON.stringify({
          org_id: "org_ent_ts",
          invoices: [{ invoice_id: "inv_ts_mock_1", status: "FINALIZED", amount_due_cents: 1500000012 }],
          limit: 50,
          offset: 0,
        }),
        { status: 200, headers: { "Content-Type": "application/json" } },
      );
    }

    if (method === "GET" && url.pathname === "/v1/invoices/inv_ts_mock_1") {
      return new Response(
        JSON.stringify({
          invoice_id: "inv_ts_mock_1",
          invoice_number: "INV-202605-ABCDEF01",
          org_id: "org_ent_ts",
          status: "FINALIZED",
          amount_due_nanos: 15000000123456788,
          amount_due_nanos_str: "15000000123456789",
          amount_due_cents: 1500000012,
          ar_reconciliation_diff_nanos: 0,
        }),
        { status: 200, headers: { "Content-Type": "application/json" } },
      );
    }

    if (method === "POST" && url.pathname === "/v1/invoices/inv_ts_mock_1/void") {
      return new Response(
        JSON.stringify({
          invoice_id: "inv_ts_mock_1",
          org_id: "org_ent_ts",
          status: "VOID",
          void_reason: body?.["reason"] ?? "admin_voided",
          amount_due_nanos: 15000000123456788,
          amount_due_nanos_str: "15000000123456789",
          amount_due_cents: 1500000012,
        }),
        { status: 200, headers: { "Content-Type": "application/json" } },
      );
    }

    if (
      (method === "PUT" || method === "GET") &&
      url.pathname === "/v1/orgs/org_ent_ts/auto-topup"
    ) {
      return new Response(
        JSON.stringify({
          org_id: "org_ent_ts",
          configured: true,
          is_enabled: true,
          auto_topup_threshold_nanos: 10000000000,
          auto_topup_threshold_nanos_str: "10000000000",
          auto_topup_threshold_usd: "10.000000",
          auto_topup_amount_nanos: 50000000000,
          auto_topup_amount_nanos_str: "50000000000",
          auto_topup_amount_usd: "50.000000",
          monthly_topup_cap_nanos: 15000000000000000,
          monthly_topup_cap_nanos_str: "15000000000000001",
          monthly_topup_cap_usd: "15000000.000000",
          cooldown_seconds: 300,
          is_in_flight: false,
          active_attempt_id: null,
          available_prepaid_nanos: 5000000000,
          available_prepaid_nanos_str: "5000000000",
          available_prepaid_usd: "5.000000",
          monthly_used_nanos: 50000000000,
          monthly_used_usd: "50.000000",
        }),
        { status: 200, headers: { "Content-Type": "application/json" } },
      );
    }

    if (method === "POST" && url.pathname === "/v1/orgs/org_ent_ts/auto-topup/evaluate") {
      return new Response(
        JSON.stringify({
          org_id: "org_ent_ts",
          triggered: true,
          skip_reason: null,
          attempt: {
            attempt_id: "atu_ts_mock_1",
            status: "CHARGING",
            requested_amount_nanos: 50000000000,
            requested_amount_nanos_str: "50000000000",
            requested_amount_cents: 5000,
          },
        }),
        { status: 200, headers: { "Content-Type": "application/json" } },
      );
    }

    if (method === "GET" && url.pathname === "/v1/orgs/org_ent_ts/auto-topup/attempts") {
      return new Response(
        JSON.stringify({
          org_id: "org_ent_ts",
          attempts: [
            {
              attempt_id: "atu_ts_mock_1",
              idempotency_key: "autotopup:org_ent_ts:atu_ts_mock_1",
              org_id: "org_ent_ts",
              trigger_source: "manual_evaluate",
              trigger_reference_id: null,
              available_balance_nanos: 5000000000,
              threshold_nanos: 10000000000,
              requested_amount_nanos: 50000000000,
              requested_amount_nanos_str: "50000000000",
              requested_amount_usd: "50.000000",
              requested_amount_cents: 5000,
              currency: "usd",
              status: "SUCCEEDED",
              stripe_payment_intent_id: "pi_ts_mock_1",
              stripe_event_id: "evt_ts_mock_1",
              journal_entry_id: "je_ts_mock_1",
              failure_code: null,
              failure_reason: null,
              created_at: "2026-06-01T00:00:00Z",
              updated_at: "2026-06-01T00:00:01Z",
              completed_at: "2026-06-01T00:00:01Z",
            },
          ],
          limit: 50,
          offset: 0,
        }),
        { status: 200, headers: { "Content-Type": "application/json" } },
      );
    }

    if (method === "POST" && url.pathname === "/v1/orgs/org_ent_ts/auto-topup/release-lock") {
      return new Response(
        JSON.stringify({
          org_id: "org_ent_ts",
          configured: true,
          is_enabled: true,
          is_in_flight: false,
          active_attempt_id: null,
          available_prepaid_nanos: 5000000000,
          available_prepaid_nanos_str: "5000000000",
          available_prepaid_usd: "5.000000",
          monthly_used_nanos: 0,
          monthly_used_usd: "0.000000",
        }),
        { status: 200, headers: { "Content-Type": "application/json" } },
      );
    }

    if (method === "POST" && url.pathname === "/v1/orgs/org_ent_ts/credit-memos") {
      return new Response(
        JSON.stringify({
          credit_memo_id: "cm_ts_mock_1",
          idempotency_key: body?.["idempotency_key"],
          org_id: "org_ent_ts",
          memo_type: body?.["memo_type"] ?? "AR_CREDIT_MEMO",
          reason_code: body?.["reason_code"] ?? "SLA_BREACH",
          reason_detail: body?.["reason_detail"] ?? "SLA adjustment",
          operator_id: "ak_finance_ops",
          invoice_id: body?.["invoice_id"] ?? null,
          reference_id: body?.["reference_id"] ?? null,
          amount_nanos: 12000000000000000,
          amount_nanos_str: "12000000000000001",
          amount_usd: "12000000.000000",
          tax_adjustment_nanos: 1000000000000000,
          tax_adjustment_nanos_str: "1000000000000000",
          tax_adjustment_usd: "1000000.000000",
          total_adjustment_nanos: 13000000000000000,
          total_adjustment_nanos_str: "13000000000000001",
          total_adjustment_usd: "13000000.000000",
          credit_grant_id: null,
          journal_entry_id: "je_cm_ts_1",
          effective_at: "2026-06-15T00:00:00+00:00",
          created_at: "2026-06-15T00:00:00+00:00",
          idempotent_replay: false,
        }),
        { status: 201, headers: { "Content-Type": "application/json" } },
      );
    }

    if (
      method === "GET" &&
      (url.pathname === "/v1/orgs/org_ent_ts/credit-memos" || url.pathname === "/v1/credit-memos")
    ) {
      return new Response(
        JSON.stringify({
          org_id: "org_ent_ts",
          credit_memos: [
            {
              credit_memo_id: "cm_ts_mock_1",
              idempotency_key: "cm_ts_idem_1",
              org_id: "org_ent_ts",
              memo_type: "AR_CREDIT_MEMO",
              reason_code: "SLA_BREACH",
              reason_detail: "SLA adjustment",
              operator_id: "ak_finance_ops",
              invoice_id: null,
              reference_id: "INC-100",
              amount_nanos: 12000000000000000,
              amount_nanos_str: "12000000000000001",
              amount_usd: "12000000.000000",
              tax_adjustment_nanos: 1000000000000000,
              tax_adjustment_nanos_str: "1000000000000000",
              tax_adjustment_usd: "1000000.000000",
              total_adjustment_nanos: 13000000000000000,
              total_adjustment_nanos_str: "13000000000000001",
              total_adjustment_usd: "13000000.000000",
              credit_grant_id: null,
              journal_entry_id: "je_cm_ts_1",
              effective_at: "2026-06-15T00:00:00+00:00",
              created_at: "2026-06-15T00:00:00+00:00",
            },
          ],
          limit: 50,
          offset: 0,
        }),
        { status: 200, headers: { "Content-Type": "application/json" } },
      );
    }

    if (method === "GET" && url.pathname === "/v1/credit-memos/cm_ts_mock_1") {
      return new Response(
        JSON.stringify({
          credit_memo_id: "cm_ts_mock_1",
          idempotency_key: "cm_ts_idem_1",
          org_id: "org_ent_ts",
          memo_type: "AR_CREDIT_MEMO",
          reason_code: "SLA_BREACH",
          reason_detail: "SLA adjustment",
          operator_id: "ak_finance_ops",
          invoice_id: null,
          reference_id: "INC-100",
          amount_nanos: 12000000000000000,
          amount_nanos_str: "12000000000000001",
          amount_usd: "12000000.000000",
          tax_adjustment_nanos: 1000000000000000,
          tax_adjustment_nanos_str: "1000000000000000",
          tax_adjustment_usd: "1000000.000000",
          total_adjustment_nanos: 13000000000000000,
          total_adjustment_nanos_str: "13000000000000001",
          total_adjustment_usd: "13000000.000000",
          credit_grant_id: null,
          journal_entry_id: "je_cm_ts_1",
          effective_at: "2026-06-15T00:00:00+00:00",
          created_at: "2026-06-15T00:00:00+00:00",
        }),
        { status: 200, headers: { "Content-Type": "application/json" } },
      );
    }

    return new Response(JSON.stringify({ error: "not_found", detail: url.pathname }), {
      status: 404,
      headers: { "Content-Type": "application/json" },
    });
  };

  return {
    fetchImpl,
    calls,
    setFailIngestAttempts(n: number) {
      failIngestAttemptsRemaining = n;
    },
    setNextHoldError(status: number, error: string, detail: string) {
      nextHoldError = { status, error, detail };
    },
  };
}

describe("BigInt nanodollar money precision", () => {
  it("preserves exact precision above Number.MAX_SAFE_INTEGER and rounds half-up", () => {
    expect(usdToNanos("1")).toBe(NANO_PER_USD);
    expect(usdToNanos("0.0000003125")).toBe(313n);
    expect(nanosToUsdString(313n, 9)).toBe("0.000000313");
    expect(nanosToUsdString(1_500_000_000n)).toBe("1.500000");

    const whaleNanos = usdToNanos("25000000.123456789");
    expect(whaleNanos).toBe(25_000_000_123_456_789n);
    expect(whaleNanos > BigInt(Number.MAX_SAFE_INTEGER)).toBe(true);
    expect(nanosToUsdString(whaleNanos, 9)).toBe("25000000.123456789");
  });

  it("rejects floating-point or unsafe JS numbers", () => {
    expect(() => usdToNanos(1.25 as unknown as string)).toThrow(TypeError);
    expect(() => usdToNanos("-0.01")).toThrow(RangeError);
    expect(() => parseNanos(12.34)).toThrow(RangeError);
    expect(() => parseNanos(Number.MAX_SAFE_INTEGER + 2)).toThrow(RangeError);
  });
});

describe("extractUsage cross-provider double-charge prevention", () => {
  it("subtracts inclusive cached & reasoning tokens for OpenAI, vLLM/DeepSeek, Gemini, and Vercel AI SDK, while keeping Anthropic disjoint", () => {
    // 1. OpenAI Chat Completions (prompt_tokens=1000 includes 400 cached; completion_tokens=500 includes 300 reasoning)
    const oai = extractUsage({
      id: "chatcmpl_1",
      usage: {
        prompt_tokens: 1000,
        completion_tokens: 500,
        prompt_tokens_details: { cached_tokens: 400 },
        completion_tokens_details: { reasoning_tokens: 300 },
      },
    });
    expect(oai).toMatchObject({
      inputTokens: 600,
      cacheReadInputTokens: 400,
      outputTokens: 200,
      reasoningTokens: 300,
      provider: "openai",
      requestId: "chatcmpl_1",
    });

    // 2. OpenAI Responses API
    const oaiResp = extractUsage({
      id: "resp_99",
      object: "response",
      usage: {
        input_tokens: 800,
        input_tokens_details: { cached_tokens: 500 },
        output_tokens: 400,
        output_tokens_details: { reasoning_tokens: 250 },
      },
    });
    expect(oaiResp).toMatchObject({
      inputTokens: 300,
      cacheReadInputTokens: 500,
      outputTokens: 150,
      reasoningTokens: 250,
      provider: "openai",
    });

    // 3. Anthropic Messages API (disjoint — must NOT subtract cached tokens from input_tokens!)
    const claude = extractUsage({
      id: "msg_claude_1",
      type: "message",
      usage: {
        input_tokens: 600,
        cache_creation_input_tokens: 250,
        cache_read_input_tokens: 400,
        output_tokens: 200,
      },
    });
    expect(claude).toMatchObject({
      inputTokens: 600,
      cacheCreationInputTokens: 250,
      cacheReadInputTokens: 400,
      outputTokens: 200,
      provider: "anthropic",
    });

    // 4. Google `@google/genai` JS SDK camelCase `usageMetadata`
    const gemini = extractUsage(
      {
        responseId: "gem_1",
        usageMetadata: {
          promptTokenCount: 1200,
          cachedContentTokenCount: 500,
          candidatesTokenCount: 180,
          thoughtsTokenCount: 320,
        },
      },
      { elapsedMs: 420 },
    );
    expect(gemini).toMatchObject({
      inputTokens: 700,
      cacheReadInputTokens: 500,
      outputTokens: 180,
      reasoningTokens: 320,
      computeMs: 420,
      provider: "google",
    });

    // 5. Native Ollama (`/api/chat` nanoseconds duration -> milliseconds)
    const ollama = extractUsage({
      prompt_eval_count: 350,
      eval_count: 90,
      total_duration: 1_250_000_000,
    });
    expect(ollama).toMatchObject({
      inputTokens: 350,
      outputTokens: 90,
      computeMs: 1250,
      provider: "ollama-local",
    });

    // 6. Vercel AI SDK v5 (`inputTokens` / `outputTokens` / `cachedInputTokens` / `reasoningTokens`)
    const vercelV5 = extractUsage({
      usage: {
        inputTokens: 1000,
        outputTokens: 600,
        cachedInputTokens: 700,
        reasoningTokens: 400,
      },
      providerMetadata: { openai: {} },
    });
    expect(vercelV5).toMatchObject({
      inputTokens: 300,
      cacheReadInputTokens: 700,
      outputTokens: 200,
      reasoningTokens: 400,
      provider: "openai",
    });
  });
});

describe("TokenLedgerClient, Vercel AI SDK Middleware & Streaming Provider Wrappers", () => {
  it("deserializes BigInt balances above MAX_SAFE_INTEGER and surfaces typed 429 errors", async () => {
    const mock = createMockLedgerFetch();
    const ledger = new TokenLedgerClient({
      baseUrl: "https://ledger.internal",
      apiKey: "tl_live_12345678_secret",
      fetchImpl: mock.fetchImpl,
    });

    const summary = await ledger.getOrgSummary("org_enterprise_whale");
    expect(summary.prepaid_credits_bigint).toBe(25_000_000_123_456_789n);
    expect(mock.calls[0]?.headers["X-API-Key"]).toBe("tl_live_12345678_secret");

    mock.setNextHoldError(429, "velocity_limit_exceeded", "Hourly token cap reached");
    await expect(
      ledger.placeHold({
        orgId: "org_acme",
        model: "gpt-4.1",
        idempotencyKey: "hold_429",
        estimatedMaxUsd: "0.10",
      }),
    ).rejects.toMatchObject({
      name: "TokenLedgerApiError",
      statusCode: 429,
      errorCode: "velocity_limit_exceeded",
    } satisfies Partial<TokenLedgerApiError>);
  });

  it("executes Vercel AI SDK wrapGenerate & wrapStream with zero buffering and releases holds on stream errors", async () => {
    const mock = createMockLedgerFetch();
    const ledger = new TokenLedgerClient({ fetchImpl: mock.fetchImpl });
    const settledEvents: Array<{ costBigInt: bigint; inputTokens: number }> = [];

    const middleware = createTokenLedgerMiddleware({
      ledger,
      orgId: "org_default",
      projectId: "proj_default",
      specificationVersion: "v2",
      onSettled: (settlement, usage) => {
        if (settlement) {
          settledEvents.push({
            costBigInt: settlement.computed_cost_nanos_bigint,
            inputTokens: usage.inputTokens,
          });
        }
      },
    });
    expect(middleware.specificationVersion).toBe("v2");

    // 1. wrapGenerate with per-request multi-tenant `providerOptions.tokenLedger` override
    const genRes = await middleware.wrapGenerate({
      model: { modelId: "gpt-4.1", provider: "openai.chat" },
      params: {
        maxOutputTokens: 512,
        providerOptions: {
          tokenLedger: {
            orgId: "org_tenant_42",
            projectId: "proj_nextjs",
            endUserId: "usr_alice",
            agentRunId: "run_step_1",
          },
        },
      },
      doGenerate: async () => ({
        text: "Hello from metered Vercel AI SDK!",
        usage: {
          promptTokens: 500,
          completionTokens: 120,
        },
        providerMetadata: {
          openai: { cachedPromptTokens: 200, reasoningTokens: 20 },
        },
      }),
    });
    expect(genRes.text).toBe("Hello from metered Vercel AI SDK!");
    expect(settledEvents).toHaveLength(1);
    expect(settledEvents[0]?.inputTokens).toBe(300);

    const lastUsageCall = mock.calls.find((c) => c.path === "/v1/usage/events");
    expect(lastUsageCall?.body).toMatchObject({
      org_id: "org_tenant_42",
      project_id: "proj_nextjs",
      end_user_id: "usr_alice",
      agent_run_id: "run_step_1",
      input_tokens: 300,
      cache_read_input_tokens: 200,
      output_tokens: 100,
      reasoning_tokens: 20,
      hold_id: "hld_mock_1",
    });

    // 2. wrapStream forwards chunks immediately and settles on `finish`
    const sourceStream = new ReadableStream({
      start(controller) {
        controller.enqueue({ type: "response-metadata", id: "resp_stream_1" });
        controller.enqueue({ type: "text-delta", textDelta: "Double-" });
        controller.enqueue({ type: "text-delta", textDelta: "entry!" });
        controller.enqueue({
          type: "finish",
          finishReason: "stop",
          usage: { inputTokens: 250, outputTokens: 50, cachedInputTokens: 50 },
        });
        controller.close();
      },
    });

    const wrapped = await middleware.wrapStream({
      model: { modelId: "gpt-4.1", provider: "openai.chat" },
      params: { maxTokens: 256 },
      doStream: async () => ({ stream: sourceStream }),
    });

    const chunks: string[] = [];
    const reader = wrapped.stream.getReader();
    while (true) {
      const { done, value } = await reader.read();
      if (done) break;
      if (value.type === "text-delta") {
        chunks.push(String(value["textDelta"]));
      }
    }
    expect(chunks.join("")).toBe("Double-entry!");
    expect(settledEvents).toHaveLength(2);
    expect(settledEvents[1]?.inputTokens).toBe(200);

    // 3. wrapStream encountering an `error` part releases the pre-flight hold cleanly
    const errorStream = new ReadableStream({
      start(controller) {
        controller.enqueue({ type: "text-delta", textDelta: "Partial..." });
        controller.enqueue({ type: "error", error: new Error("upstream 503") });
        controller.close();
      },
    });
    const wrappedErr = await middleware.wrapStream({
      model: { modelId: "claude-sonnet-4-5", provider: "anthropic.messages" },
      params: { maxTokens: 256 },
      doStream: async () => ({ stream: errorStream }),
    });
    const errReader = wrappedErr.stream.getReader();
    while (!(await errReader.read()).done) {
      // consume
    }
    const releaseCall = mock.calls.find((c) => c.path === "/v1/holds/hld_mock_3/release");
    expect(releaseCall?.body?.["reason"]).toBe("vercel_stream_error_part");
  });

  it("supports MeteredOpenAI streaming + early abort release, MeteredAnthropic, MeteredGemini, and meterInference", async () => {
    const mock = createMockLedgerFetch();
    const ledger = new TokenLedgerClient({ fetchImpl: mock.fetchImpl });

    // 1. MeteredOpenAI streaming + early break releases hold!
    const fakeOpenAi = {
      chat: {
        completions: {
          create: async () =>
            (async function* () {
              yield { choices: [{ delta: { content: "A" } }] };
              yield { choices: [{ delta: { content: "B" } }] };
              yield {
                choices: [],
                usage: { prompt_tokens: 100, completion_tokens: 20 },
              };
            })(),
        },
      },
    };
    const meteredOai = new MeteredOpenAI(fakeOpenAi, ledger, { orgId: "org_stream" });
    const abortedRun = await meteredOai.chatStream({ model: "gpt-4.1", max_tokens: 100 });
    for await (const _chunk of abortedRun.stream) {
      break; // Consumer aborts after first token!
    }
    expect(
      mock.calls.some(
        (c) =>
          c.path === `/v1/holds/${abortedRun.holdId}/release` &&
          c.body?.["reason"] === "client_stream_aborted",
      ),
    ).toBe(true);

    // 2. MeteredAnthropic & MeteredGemini
    const meteredClaude = new MeteredAnthropic(
      {
        messages: {
          create: async () => ({
            id: "msg_1",
            type: "message",
            usage: {
              input_tokens: 200,
              cache_read_input_tokens: 800,
              output_tokens: 50,
            },
          }),
        },
      },
      ledger,
      { orgId: "org_claude" },
    );
    const claudeRes = await meteredClaude.messagesCreate({
      model: "claude-sonnet-4-5",
      max_tokens: 200,
    });
    expect(claudeRes.settlement?.hold_id).toBe("hld_mock_2");

    const meteredGem = new MeteredGemini(
      {
        models: {
          generateContent: async () => ({
            usageMetadata: {
              promptTokenCount: 300,
              cachedContentTokenCount: 100,
              candidatesTokenCount: 60,
            },
          }),
        },
      },
      ledger,
      { orgId: "org_gem" },
    );
    const gemRes = await meteredGem.generateContent({ model: "gemini-2.5-pro" });
    expect(gemRes.settlement?.provider).toBe("google");

    // 3. meterInference custom GPU session releases hold on upstream throw without masking error
    await expect(
      meterInference(
        ledger,
        {
          orgId: "org_gpu",
          model: "meta-llama/Llama-3.3-70B-Instruct-GPU",
          estimatedComputeMs: 5000,
          useHold: true,
        },
        async () => {
          throw new Error("CUDA out of memory");
        },
      ),
    ).rejects.toThrow("CUDA out of memory");
    expect(
      mock.calls.some(
        (c) =>
          c.path === "/v1/holds/hld_mock_4/release" &&
          c.body?.["reason"] === "upstream_inference_error",
      ),
    ).toBe(true);
  });

  it("manages enterprise custom rate cards, graduated volume discount tiers, and tenant-scoped cost estimates", async () => {
    const mock = createMockLedgerFetch();
    const ledger = new TokenLedgerClient({ fetchImpl: mock.fetchImpl });

    const override = await ledger.createPricingOverride({
      orgId: "org_ent_ts",
      model: "gpt-4.1",
      description: "Enterprise GPT-4.1 rate card",
      inputUsdPerMtok: "1.00",
      outputUsdPerMtok: "4.00",
      contractDiscountBps: 1000,
      effectiveFrom: "2026-01-01T00:00:00Z",
    });
    expect(override["id"]).toBe("po_ts_mock_1");

    const listedOv = await ledger.listPricingOverrides("org_ent_ts");
    expect((listedOv["pricing_overrides"] as unknown[]).length).toBe(1);

    const tiers = await ledger.createVolumeTiers({
      orgId: "org_ent_ts",
      periodType: "MONTHLY",
      tiers: [
        { min_spend_usd: "0.00", discount_bps: 0 },
        { min_spend_usd: "100.00", discount_bps: 2000 },
      ],
      effectiveFrom: "2026-01-01T00:00:00Z",
    });
    expect((tiers["volume_tiers"] as unknown[]).length).toBe(2);

    const globalTiers = await ledger.listVolumeTiers();
    expect(globalTiers["org_id"]).toBeNull();

    const est = await ledger.estimateCost({
      model: "gpt-4.1",
      orgId: "org_ent_ts",
      inputTokens: 100_000,
      outputTokens: 50_000,
    });
    expect(est.estimated_cost_nanos_bigint).toBe(300_000_000n);
    expect(est["pricing_override_id"]).toBe("po_ts_mock_1");

    const byokEst = await ledger.estimateCost({
      model: "gpt-4.1",
      orgId: "org_ent_ts",
      inputTokens: 100_000,
      outputTokens: 50_000,
      isByok: true,
    });
    expect(byokEst.estimated_cost_nanos_bigint).toBe(15_000_000n);
    expect(byokEst["upstream_cogs_nanos"]).toBe(0);

    const margins = await ledger.getGrossMarginAnalytics({
      groupBy: "provider",
      orgId: "org_ent_ts",
    });
    expect(margins["group_by"]).toBe("provider");
    expect((margins["totals"] as Record<string, unknown>)["gross_margin_bps"]).toBe(2000);
  });

  it("creates balance checkpoints and queries O(delta) point-in-time balances with BigInt precision", async () => {
    const mock = createMockLedgerFetch();
    const ledger = new TokenLedgerClient({ fetchImpl: mock.fetchImpl });

    const created = await ledger.createCheckpoints({
      cutoffAt: "2026-08-01T12:00:00Z",
      orgId: "org_ent_ts",
    });
    expect(created["checkpoint_batch_id"]).toBe("ckb_ts_mock_1");
    expect(created["checkpoint_count"]).toBe(4);

    const listed = await ledger.listCheckpoints({ orgId: "org_ent_ts", limit: 25 });
    expect((listed["checkpoints"] as unknown[]).length).toBe(1);

    const pit = await ledger.getPointInTimeBalance("org:org_ent_ts:prepaid_credits", {
      asOf: "2026-08-01T12:05:00Z",
    });
    expect(pit.account_id).toBe("org:org_ent_ts:prepaid_credits");
    expect(pit.balance_nanos_bigint).toBe(25_000_000_123_450_001n);
    expect(pit.replay_plan).toEqual({
      accounts_evaluated: 1,
      checkpoints_used: 1,
      checkpoint_lines_skipped: 210,
      delta_lines_scanned: 3,
      used_pure_id_range: true,
    });
  });

  it("inspects schema migrations and manages PostgreSQL monthly storage partitions", async () => {
    const mock = createMockLedgerFetch();
    const ledger = new TokenLedgerClient({ fetchImpl: mock.fetchImpl });

    const migStatus = await ledger.getSchemaMigrations();
    expect(migStatus["applied_count"]).toBe(2);
    expect(migStatus["pending_count"]).toBe(0);

    const migApply = await ledger.applySchemaMigrations();
    expect(migApply["already_applied"]).toEqual(["001", "002"]);

    const parts = await ledger.listStoragePartitions({ tableName: "ledger_lines" });
    expect((parts["tables"] as Array<Record<string, unknown>>)[0]?.["is_partitioned"]).toBe(true);

    const ensured = await ledger.ensureStoragePartitions({
      tableName: "ledger_lines",
      referenceTime: "2026-09-15T00:00:00Z",
      monthsAhead: 2,
      dryRun: true,
    });
    expect(ensured["dry_run"]).toBe(true);
    expect(ensured["created"]).toEqual(["ledger_lines_y2026m10", "ledger_lines_y2026m11"]);
  });

  it("inspects and revokes hot-path quota tranche leases via admin API", async () => {
    const mock = createMockLedgerFetch();
    const ledger = new TokenLedgerClient({ fetchImpl: mock.fetchImpl });

    const stats = await ledger.getAdmissionLeases({ orgId: "org_ent_ts" });
    expect(stats["backend"]).toBe("quota_lease");
    expect((stats["metrics"] as Record<string, unknown>)["local_authorizations"]).toBe(420);

    const revoked = await ledger.revokeAdmissionLeases("org_ent_ts", {
      reason: "chargeback_freeze",
      markFrozen: true,
    });
    expect(revoked["org_id"]).toBe("org_ent_ts");
    expect(revoked["revoked_leases"]).toBe(1);
    expect(revoked["released_unencumbered_nanos"]).toBe(580_000_000);
  });

  it("buffers usage events off the hot path and flushes micro-batched rollup journals", async () => {
    const mock = createMockLedgerFetch();
    const ledger = new TokenLedgerClient({ fetchImpl: mock.fetchImpl });

    const buf = await ledger.bufferUsage({
      org_id: "org_ent_ts",
      idempotency_key: "buf_ts_1",
      request_id: "req_buf_ts_1",
      model: "gpt-4.1",
      input_tokens: 500,
      output_tokens: 125,
    });
    expect(buf["status"]).toBe("buffered");
    expect(buf["accepted"]).toBe(true);

    const stats = await ledger.getRollupStats();
    expect(stats["write_amplification_reduction_x"]).toBe(1000);

    const flushed = await ledger.flushUsageRollups({ maxEvents: 5000 });
    expect(flushed["settled_events"]).toBe(1);
    expect(flushed["rollup_journals_posted"]).toBe(1);
  });

  it("closes postpaid billing periods with BigInt nanodollar precision, lists, inspects & voids invoices", async () => {
    const mock = createMockLedgerFetch();
    const ledger = new TokenLedgerClient({ fetchImpl: mock.fetchImpl });

    const inv = await ledger.closeBillingPeriod({
      orgId: "org_ent_ts",
      periodStart: "2026-05-01T00:00:00Z",
      periodEnd: "2026-06-01T00:00:00Z",
      idempotencyKey: "close_may_ts",
      stripeCustomerId: "cus_ts_whale",
    });
    expect(inv.invoice_id).toBe("inv_ts_mock_1");
    expect(inv.status).toBe("FINALIZED");
    expect(inv.amount_due_nanos_bigint).toBe(15_000_000_123_456_789n);
    expect(inv.ar_reconciliation_diff_nanos).toBe(0);
    expect(inv.line_items).toHaveLength(1);

    const listed = await ledger.listInvoices({ orgId: "org_ent_ts" });
    expect((listed["invoices"] as unknown[]).length).toBe(1);

    const fetched = await ledger.getInvoice("inv_ts_mock_1");
    expect(fetched.amount_due_nanos_bigint).toBe(15_000_000_123_456_789n);

    const voided = await ledger.voidInvoice("inv_ts_mock_1", { reason: "rate_card_adjustment" });
    expect(voided.status).toBe("VOID");
    expect(voided.void_reason).toBe("rate_card_adjustment");
  });

  it("configures prepaid auto-topup policies with BigInt precision, evaluates, lists attempts & releases locks", async () => {
    const mock = createMockLedgerFetch();
    const ledger = new TokenLedgerClient({ fetchImpl: mock.fetchImpl });

    const cfg = await ledger.configureAutoTopup({
      orgId: "org_ent_ts",
      autoTopupThresholdUsd: "10.00",
      autoTopupAmountUsd: "50.00",
      monthlyTopupCapUsd: "15000000.00",
      cooldownSeconds: 300,
      stripeCustomerId: "cus_ts_atu",
      stripePaymentMethodId: "pm_ts_atu",
    });
    expect(cfg.configured).toBe(true);
    expect(cfg.auto_topup_amount_nanos_bigint).toBe(50_000_000_000n);
    expect(cfg.monthly_topup_cap_nanos_bigint).toBe(15_000_000_000_000_001n);

    const status = await ledger.getAutoTopupStatus("org_ent_ts");
    expect(status.available_prepaid_nanos_bigint).toBe(5_000_000_000n);

    const evaluated = await ledger.evaluateAutoTopup("org_ent_ts", {
      triggerReferenceId: "ts_manual_1",
    });
    expect(evaluated["triggered"]).toBe(true);

    const attempts = await ledger.listAutoTopupAttempts("org_ent_ts");
    expect(attempts.attempts).toHaveLength(1);
    expect(attempts.attempts[0]?.requested_amount_nanos_bigint).toBe(50_000_000_000n);

    const released = await ledger.releaseAutoTopupLock("org_ent_ts", { reason: "ops_clear" });
    expect(released.is_in_flight).toBe(false);
  });

  it("issues auditable credit memos with BigInt adjustment precision and queries credit memo history", async () => {
    const mock = createMockLedgerFetch();
    const ledger = new TokenLedgerClient({ fetchImpl: mock.fetchImpl });

    const created = await ledger.createCreditMemo({
      orgId: "org_ent_ts",
      memoType: "AR_CREDIT_MEMO",
      amountUsd: "12000000.00",
      taxAdjustmentUsd: "1000000.00",
      reasonCode: "SLA_BREACH",
      reasonDetail: "Regional outage SLA credit",
      idempotencyKey: "cm_ts_idem_1",
      referenceId: "INC-100",
    });
    expect(created.credit_memo_id).toBe("cm_ts_mock_1");
    expect(created.operator_id).toBe("ak_finance_ops");
    expect(created.amount_nanos_bigint).toBe(12_000_000_000_000_001n);
    expect(created.total_adjustment_nanos_bigint).toBe(13_000_000_000_000_001n);

    const listed = await ledger.listCreditMemos({ orgId: "org_ent_ts", reasonCode: "SLA_BREACH" });
    expect(listed.credit_memos).toHaveLength(1);
    expect(listed.credit_memos[0]?.total_adjustment_nanos_bigint).toBe(13_000_000_000_000_001n);

    const fetched = await ledger.getCreditMemo("cm_ts_mock_1");
    expect(fetched.amount_nanos_bigint).toBe(12_000_000_000_000_001n);
  });
});

describe("Durable JSONL Dead-Letter Queue & HMAC-SHA256 Webhook Verifier", () => {
  it("persists failed settlements to disk across restarts and drains idempotently on replay", async () => {
    const dir = await mkdtemp(join(tmpdir(), "tl-ts-dlq-"));
    const dlqPath = join(dir, "unsettled.jsonl");
    try {
      const mock = createMockLedgerFetch();
      mock.setFailIngestAttempts(3); // Force all 2 retry attempts to fail into JSONL DLQ
      const ledger = new TokenLedgerClient({ fetchImpl: mock.fetchImpl });
      const dlq1 = new RetryDeadLetterQueue({
        maxAttempts: 2,
        baseBackoffMs: 1,
        storagePath: dlqPath,
      });

      const res = await meterInference(
        ledger,
        {
          orgId: "org_dlq",
          model: "gpt-4.1",
          useHold: false,
          dlq: dlq1,
        },
        async (session) => {
          session.recordUsage({ inputTokens: 400, outputTokens: 100 });
          return "completed-inference";
        },
      );
      expect(res.result).toBe("completed-inference");
      expect(res.settlement).toBeNull();
      expect(dlq1.deadLetters).toHaveLength(1);

      // Simulate process restart with a brand-new DLQ instance pointing to `dlqPath`
      mock.setFailIngestAttempts(0);
      const dlqRestarted = new RetryDeadLetterQueue({ storagePath: dlqPath });
      const drained = await dlqRestarted.replayAll({
        sender: (p) => ledger.ingestUsage(p as unknown as IngestUsagePayload),
      });
      expect(drained).toBe(1);
      expect(dlqRestarted.deadLetters).toHaveLength(0);
    } finally {
      await rm(dir, { recursive: true, force: true });
    }
  });

  it("verifies valid X-TokenLedger-Signature HMAC-SHA256 headers and rejects tampering or replays", () => {
    const secret = "whsec_tl_typescript_test_secret_1234";
    const rawBody = JSON.stringify({
      id: "evt_tl_abc123",
      type: "budget.cap_exceeded",
      org_id: "org_acme",
      data: { error_code: "spend_cap_exceeded" },
    });
    const sig = signWebhookPayload(rawBody, secret, 1_800_000_000);
    expect(TOKEN_LEDGER_SIGNATURE_HEADER).toBe("X-TokenLedger-Signature");

    const verified = verifyWebhookSignature<{ id: string; type: string }>(
      rawBody,
      sig,
      secret,
      { nowEpochSeconds: 1_800_000_050 },
    );
    expect(verified.type).toBe("budget.cap_exceeded");

    expect(() =>
      verifyWebhookSignature(`${rawBody} `, sig, secret, {
        nowEpochSeconds: 1_800_000_050,
      }),
    ).toThrow("HMAC-SHA256 signature verification failed");

    expect(() =>
      verifyWebhookSignature(rawBody, sig, secret, {
        toleranceSeconds: 60,
        nowEpochSeconds: 1_800_005_000,
      }),
    ).toThrow("outside replay tolerance window");
  });
});
