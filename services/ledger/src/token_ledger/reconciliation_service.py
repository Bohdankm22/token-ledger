"""Continuous 3-way financial reconciliation engine.

Cross-checks four independent sources of truth before month-end close:
1. Global double-entry identity: SUM(debits) == SUM(credits) and materialized == replayed balances.
2. Usage Events <-> Recognized Revenue: SUM(usage_events.computed_cost_nanos) vs. usage/settlement
   credits posted to `sys:usage_revenue`.
3. Stripe Cash Flows <-> Stripe Clearing Ledger: Net Stripe webhook flows (+ direct non-Stripe
   prepaid grants) vs. `sys:stripe_clearing`, plus optional external Stripe payout export check.
4. Active Credit Holds <-> Held Credits Liability: SUM(ACTIVE holds) vs. SUM(org:*:held_credits).
"""

from __future__ import annotations

import json
import uuid
from dataclasses import dataclass

from sqlalchemy import select

from token_ledger.db import Database
from token_ledger.ledger_service import (
    SYS_STRIPE_CLEARING,
    SYS_USAGE_REVENUE,
    LedgerService,
)
from token_ledger.models import (
    CreditGrant,
    CreditHold,
    JournalEntry,
    LedgerAccount,
    LedgerLine,
    ReconciliationRun,
    StripeEvent,
    UsageEvent,
)


@dataclass(frozen=True)
class ReconciliationReport:
    run: ReconciliationRun
    details: dict[str, object]


class ReconciliationService:
    def __init__(self, db: Database, ledger: LedgerService) -> None:
        self.db = db
        self.ledger = ledger

    async def run_reconciliation(
        self,
        *,
        external_stripe_net_settled_nanos: int | None = None,
    ) -> ReconciliationReport:
        invariants = await self.ledger.verify_global_invariants()

        async with self.db.session_factory() as session:
            # 1. Raw Usage Events vs. Ledger usage revenue credits
            usage_events = (await session.execute(select(UsageEvent))).scalars().all()
            raw_usage_total = sum(ev.computed_cost_nanos for ev in usage_events)

            usage_rev_rows = (
                await session.execute(
                    select(LedgerLine.side, LedgerLine.amount_nanos, JournalEntry.entry_type)
                    .join(JournalEntry, LedgerLine.journal_entry_id == JournalEntry.id)
                    .where(LedgerLine.account_id == SYS_USAGE_REVENUE)
                )
            ).all()
            ledger_usage_revenue = sum(
                amt
                for side, amt, etype in usage_rev_rows
                if side == "CREDIT" and etype in ("USAGE_CHARGE", "CREDIT_HOLD_SETTLE")
            )
            unexpected_rev_debits = sum(amt for side, amt, _ in usage_rev_rows if side == "DEBIT")
            usage_diff = raw_usage_total - (ledger_usage_revenue - unexpected_rev_debits)

            # 2. Stripe Events (+ direct prepaid grants) vs. sys:stripe_clearing
            stripe_events = (await session.execute(select(StripeEvent))).scalars().all()
            stripe_webhook_net = 0
            stripe_journal_ids = set()
            for se in stripe_events:
                if se.journal_entry_id:
                    stripe_journal_ids.add(se.journal_entry_id)
                if se.event_type in (
                    "invoice.paid",
                    "payment_intent.succeeded",
                    "charge.dispute.won",
                ):
                    stripe_webhook_net += se.amount_nanos
                elif se.event_type in ("charge.refunded", "charge.dispute.created"):
                    stripe_webhook_net -= se.amount_nanos

            # Direct prepaid grants posted outside Stripe webhooks also debit sys:stripe_clearing
            grants = (await session.execute(select(CreditGrant))).scalars().all()
            direct_prepaid_grants = sum(
                g.initial_nanos
                for g in grants
                if g.grant_type == "PREPAID" and g.journal_entry_id not in stripe_journal_ids
            )
            expected_clearing = stripe_webhook_net + direct_prepaid_grants
            clearing_acc = await session.get(LedgerAccount, SYS_STRIPE_CLEARING)
            actual_clearing = clearing_acc.balance_nanos if clearing_acc else 0

            if external_stripe_net_settled_nanos is not None:
                # Finance provided actual Stripe settlement export — detect any missing/unprocessed webhooks!
                stripe_diff = (
                    external_stripe_net_settled_nanos + direct_prepaid_grants
                ) - actual_clearing
            else:
                stripe_diff = expected_clearing - actual_clearing

            # 3. Active Holds vs. SUM(org:*:held_credits)
            active_holds = (
                (await session.execute(select(CreditHold).where(CreditHold.status == "ACTIVE")))
                .scalars()
                .all()
            )
            active_holds_sum = sum(h.held_prepaid_nanos for h in active_holds)

            held_accs = (
                (
                    await session.execute(
                        select(LedgerAccount).where(LedgerAccount.id.like("org:%:held_credits"))
                    )
                )
                .scalars()
                .all()
            )
            ledger_held_sum = sum(a.balance_nanos for a in held_accs)
            holds_diff = active_holds_sum - ledger_held_sum

            # 4. Grant remaining conservation check: prepaid + held vs SUM(grants.remaining)
            prepaid_accs = (
                (
                    await session.execute(
                        select(LedgerAccount).where(LedgerAccount.id.like("org:%:prepaid_credits"))
                    )
                )
                .scalars()
                .all()
            )
            ledger_prepaid_sum = sum(a.balance_nanos for a in prepaid_accs)
            grants_remaining_sum = sum(g.remaining_nanos for g in grants)
            grant_backing_diff = (ledger_prepaid_sum + ledger_held_sum) - grants_remaining_sum

        is_clean = (
            bool(invariants["balanced"])
            and usage_diff == 0
            and stripe_diff == 0
            and holds_diff == 0
            and grant_backing_diff == 0
        )

        details: dict[str, object] = {
            "ledger_invariants": invariants,
            "usage_events_count": len(usage_events),
            "raw_usage_total_nanos": raw_usage_total,
            "ledger_usage_revenue_nanos": ledger_usage_revenue,
            "usage_vs_ledger_diff_nanos": usage_diff,
            "stripe_events_count": len(stripe_events),
            "stripe_webhook_net_nanos": stripe_webhook_net,
            "direct_prepaid_grants_nanos": direct_prepaid_grants,
            "actual_stripe_clearing_nanos": actual_clearing,
            "external_stripe_net_settled_nanos": external_stripe_net_settled_nanos,
            "stripe_vs_ledger_diff_nanos": stripe_diff,
            "active_holds_count": len(active_holds),
            "active_holds_sum_nanos": active_holds_sum,
            "ledger_held_sum_nanos": ledger_held_sum,
            "active_holds_diff_nanos": holds_diff,
            "grant_backing_diff_nanos": grant_backing_diff,
        }

        async with self.db.transaction(lock_keys=["reconciliation"]) as session:
            run = ReconciliationRun(
                id=f"rec_{uuid.uuid4().hex[:16]}",
                status="CLEAN" if is_clean else "DISCREPANCY_FOUND",
                ledger_invariant_ok=bool(invariants["balanced"]),
                usage_vs_ledger_diff_nanos=usage_diff,
                stripe_vs_ledger_diff_nanos=stripe_diff,
                active_holds_diff_nanos=holds_diff,
                grant_backing_diff_nanos=grant_backing_diff,
                report_json=json.dumps(details),
            )
            session.add(run)
            await session.flush()
            return ReconciliationReport(run=run, details=details)

    async def list_runs(self, limit: int = 20) -> list[ReconciliationRun]:
        async with self.db.session_factory() as session:
            rows = (
                (
                    await session.execute(
                        select(ReconciliationRun)
                        .order_by(ReconciliationRun.created_at.desc())
                        .limit(limit)
                    )
                )
                .scalars()
                .all()
            )
            return list(rows)
