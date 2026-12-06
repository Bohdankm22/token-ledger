# ADR 0004: Hybrid Stripe Integration, Chargeback Auto-Freeze & 3-Way Reconciliation

- **Status:** Accepted
- **Date:** 2026-12-05

## Context

Stripe excels as a payment processor, card vault, tax engine, and invoice issuer — but Stripe is **not** designed to serve as a sub-50ms synchronous balance enforcer for real-time LLM token consumption, nor does Stripe maintain internal double-entry accounting for promotional grants, pre-flight holds, or deferred revenue recognition.

Furthermore, AI APIs are a prime target for stolen-card fraud ("LLM jacking"): attackers top up `$500` via Stripe, burn `$500` of Opus tokens in 10 minutes, and trigger a chargeback days later.

## Decision

Adopt a **Hybrid Architecture**: Stripe owns external money movement, while `TokenLedger` is the internal system of record for balances, holds, revenue recognition, and fraud containment.

1. **Signed, Replay-Protected, Idempotent Stripe Webhooks (`POST /v1/webhooks/stripe`):**
   - Verifies `Stripe-Signature` (`t=<ts>,v1=<hmac_sha256>`) using constant-time `hmac.compare_digest` with a configurable timestamp tolerance window (default 300s) to block replay attacks.
   - Records every Stripe `event.id` in `stripe_events` (`UNIQUE(stripe_event_id)`) inside the same transaction as its double-entry journal entry, turning concurrent duplicate webhook storms into no-op replays.

2. **Full Payment & Dispute Lifecycle Mapping:**
   - `invoice.paid` / `payment_intent.succeeded`: `DEBIT sys:stripe_clearing`, `CREDIT org:<id>:prepaid_credits` + creates a `PREPAID` credit grant.
   - `charge.refunded`: `DEBIT org:<id>:prepaid_credits`, `CREDIT sys:stripe_clearing` + deducts remaining grant backing.
   - `charge.dispute.created`: Moves disputed value from `sys:stripe_clearing` into `org:<id>:disputed_ar` and **atomically sets `organizations.is_frozen = true`**, blocking all new pre-flight holds instantaneously to stop ongoing token burn.
   - `charge.dispute.won`: Reverses `disputed_ar` back to `sys:stripe_clearing` and unfreezes the organization.
   - `charge.dispute.lost`: Reclassifies `disputed_ar` into `sys:chargeback_loss` (`EXPENSE`).

3. **Automated 3-Way Financial Reconciliation (`POST /v1/reconciliation/run`):**
   Every reconciliation run verifies five independent financial assertions and persists an auditable `ReconciliationRun` record (`CLEAN` vs `DISCREPANCY_FOUND`):
   1. **Global Double-Entry Identity:** `SUM(ledger_lines.DEBIT) == SUM(ledger_lines.CREDIT)` and `SUM(|materialized - replayed|) == 0`.
   2. **Usage Metering ↔ Ledger Revenue:** `SUM(usage_events.computed_cost_nanos) == sys:usage_revenue.balance_nanos`.
   3. **Stripe Net Settled ↔ Ledger Clearing:** Internal Stripe events net (and optional external Stripe balance report) matches `sys:stripe_clearing + SUM(disputed_ar) + sys:chargeback_loss`.
   4. **Active Holds ↔ Held Liability:** `SUM(credit_holds WHERE status='ACTIVE') == SUM(org:*:held_credits)`.
   5. **Grant Backing Identity:** `SUM(prepaid_credits + held_credits) == SUM(credit_grants.remaining_nanos)`.

## Consequences

- **Pros:** Combines Stripe's payment rails with real-time financial control; stops chargeback bleed in milliseconds; catches any divergence across billing, usage, and payment pipelines automatically.
- **Cons:** Requires disciplined webhook secret rotation and periodic reconciliation alerting in production (e.g., PagerDuty on any non-`CLEAN` run).
