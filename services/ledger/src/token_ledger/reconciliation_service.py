"""Continuous 3-way (5-assertion) financial reconciliation engine.

Executes inside a single consistent `REPEATABLE READ READ ONLY` snapshot (no `READ COMMITTED`
phantom discrepancies under live traffic) using pure SQL aggregations (no O(N) full-table loads):
1. Global double-entry identity: SUM(debits) == SUM(credits) and materialized == replayed balances.
2. Usage Events <-> Recognized Revenue: SUM(usage_events.computed_cost_nanos) == sys:usage_revenue
   (with zero unexpected debits on sys:usage_revenue).
3. Stripe Cash Flows <-> Stripe Clearing Ledger: Net Stripe webhook flows (+ direct non-Stripe
   prepaid grants) vs. `sys:stripe_clearing`, plus optional external Stripe payout export check.
4. Active Credit Holds <-> Held Credits Liability: SUM(ACTIVE holds.held_prepaid_nanos) ==
   SUM(org:*:held_credits).
5. Grant Backing Identity: SUM(org:*:prepaid_credits + org:*:held_credits) ==
   SUM(credit_grants.remaining_nanos).
"""

from __future__ import annotations

import json
import uuid
from dataclasses import dataclass

from sqlalchemy import case, func, select

from token_ledger.db import Database
from token_ledger.ledger_service import (
    SYS_INFERENCE_COGS,
    SYS_PROVIDER_PAYABLE,
    SYS_STRIPE_CLEARING,
    SYS_TAX_PAYABLE,
    SYS_USAGE_REVENUE,
    LedgerService,
    system_account_filter,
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
from token_ledger.money import compute_gross_margin_bps
from token_ledger.webhook_dispatcher import EVENT_RECONCILIATION_DISCREPANCY, WebhookDispatcher


@dataclass(frozen=True)
class ReconciliationReport:
    run: ReconciliationRun
    details: dict[str, object]


class ReconciliationService:
    def __init__(
        self,
        db: Database,
        ledger: LedgerService,
        webhooks: WebhookDispatcher | None = None,
    ) -> None:
        self.db = db
        self.ledger = ledger
        self.webhooks = webhooks

    async def run_reconciliation(
        self,
        *,
        external_stripe_net_settled_nanos: int | None = None,
    ) -> ReconciliationReport:
        async with self.db.read_snapshot() as session:
            invariants = await self.ledger.verify_global_invariants_in_session(session)

            # 1. Raw Usage Events vs. Ledger usage revenue & upstream COGS (SQL aggregates)
            usage_stats = (
                await session.execute(
                    select(
                        func.count(UsageEvent.id),
                        func.coalesce(func.sum(UsageEvent.computed_cost_nanos), 0),
                        func.coalesce(func.sum(UsageEvent.upstream_cogs_nanos), 0),
                        func.coalesce(func.sum(UsageEvent.gross_margin_nanos), 0),
                    )
                )
            ).one()
            usage_events_count = int(usage_stats[0] or 0)
            raw_usage_total = int(usage_stats[1] or 0)
            raw_cogs_total = int(usage_stats[2] or 0)
            raw_gross_margin_total = int(usage_stats[3] or 0)

            rev_credit_expr = func.coalesce(
                func.sum(
                    case(
                        (
                            (LedgerLine.side == "CREDIT")
                            & (
                                JournalEntry.entry_type.in_(
                                    ("USAGE_CHARGE", "CREDIT_HOLD_SETTLE", "USAGE_ROLLUP_SETTLE")
                                )
                            ),
                            LedgerLine.amount_nanos,
                        ),
                        else_=0,
                    )
                ),
                0,
            )
            rev_debit_expr = func.coalesce(
                func.sum(
                    case(
                        (LedgerLine.side == "DEBIT", LedgerLine.amount_nanos),
                        else_=0,
                    )
                ),
                0,
            )
            rev_stats = (
                await session.execute(
                    select(rev_credit_expr, rev_debit_expr)
                    .join(JournalEntry, LedgerLine.journal_entry_id == JournalEntry.id)
                    .where(system_account_filter(LedgerLine.account_id, SYS_USAGE_REVENUE))
                )
            ).one()
            ledger_usage_revenue = int(rev_stats[0] or 0)
            unexpected_rev_debits = int(rev_stats[1] or 0)
            usage_diff = raw_usage_total - (ledger_usage_revenue - unexpected_rev_debits)

            # 1b. Upstream Inference COGS & Provider Payable Conservation
            cogs_debit_expr = func.coalesce(
                func.sum(
                    case(
                        (
                            (LedgerLine.side == "DEBIT")
                            & (
                                JournalEntry.entry_type.in_(
                                    (
                                        "USAGE_CHARGE",
                                        "USAGE_COGS",
                                        "CREDIT_HOLD_SETTLE",
                                        "CREDIT_HOLD_SETTLE_ZERO",
                                        "USAGE_ROLLUP_SETTLE",
                                    )
                                )
                            ),
                            LedgerLine.amount_nanos,
                        ),
                        else_=0,
                    )
                ),
                0,
            )
            cogs_credit_expr = func.coalesce(
                func.sum(
                    case(
                        (LedgerLine.side == "CREDIT", LedgerLine.amount_nanos),
                        else_=0,
                    )
                ),
                0,
            )
            cogs_stats = (
                await session.execute(
                    select(cogs_debit_expr, cogs_credit_expr)
                    .join(JournalEntry, LedgerLine.journal_entry_id == JournalEntry.id)
                    .where(system_account_filter(LedgerLine.account_id, SYS_INFERENCE_COGS))
                )
            ).one()
            ledger_inference_cogs = int(cogs_stats[0] or 0)
            unexpected_cogs_credits = int(cogs_stats[1] or 0)

            actual_provider_payable = int(
                (
                    await session.execute(
                        select(func.coalesce(func.sum(LedgerAccount.balance_nanos), 0)).where(
                            system_account_filter(LedgerAccount.id, SYS_PROVIDER_PAYABLE)
                        )
                    )
                ).scalar_one()
                or 0
            )

            cogs_vs_expense = raw_cogs_total - (ledger_inference_cogs - unexpected_cogs_credits)
            cogs_vs_payable = raw_cogs_total - actual_provider_payable
            margin_identity_diff = (raw_usage_total - raw_cogs_total) - raw_gross_margin_total
            cogs_diff = (
                cogs_vs_expense
                if cogs_vs_expense != 0
                else (cogs_vs_payable if cogs_vs_payable != 0 else margin_identity_diff)
            )

            # 2. Stripe Events (+ direct prepaid grants) vs. sys:stripe_clearing
            stripe_net_expr = func.coalesce(
                func.sum(
                    case(
                        (
                            StripeEvent.event_type.in_(
                                ("invoice.paid", "payment_intent.succeeded", "charge.dispute.won")
                            ),
                            StripeEvent.amount_nanos,
                        ),
                        (
                            StripeEvent.event_type.in_(
                                ("charge.refunded", "charge.dispute.created")
                            ),
                            -StripeEvent.amount_nanos,
                        ),
                        else_=0,
                    )
                ),
                0,
            )
            stripe_stats = (
                await session.execute(select(func.count(StripeEvent.id), stripe_net_expr))
            ).one()
            stripe_events_count = int(stripe_stats[0] or 0)
            stripe_webhook_net = int(stripe_stats[1] or 0)

            direct_prepaid_grants = int(
                (
                    await session.execute(
                        select(func.coalesce(func.sum(CreditGrant.initial_nanos), 0))
                        .outerjoin(
                            StripeEvent,
                            StripeEvent.journal_entry_id == CreditGrant.journal_entry_id,
                        )
                        .where(
                            CreditGrant.grant_type == "PREPAID",
                            StripeEvent.id.is_(None),
                        )
                    )
                ).scalar_one()
                or 0
            )
            direct_grant_tax_nanos = int(
                (
                    await session.execute(
                        select(func.coalesce(func.sum(LedgerLine.amount_nanos), 0))
                        .join(JournalEntry, LedgerLine.journal_entry_id == JournalEntry.id)
                        .where(
                            LedgerLine.account_id == SYS_TAX_PAYABLE,
                            LedgerLine.side == "CREDIT",
                            JournalEntry.entry_type == "CREDIT_GRANT_PREPAID",
                        )
                    )
                ).scalar_one()
                or 0
            )
            actual_tax_payable_nanos = int(
                (
                    await session.execute(
                        select(func.coalesce(LedgerAccount.balance_nanos, 0)).where(
                            LedgerAccount.id == SYS_TAX_PAYABLE
                        )
                    )
                ).scalar_one_or_none()
                or 0
            )
            expected_clearing = stripe_webhook_net + direct_prepaid_grants + direct_grant_tax_nanos
            actual_clearing = int(
                (
                    await session.execute(
                        select(func.coalesce(func.sum(LedgerAccount.balance_nanos), 0)).where(
                            system_account_filter(LedgerAccount.id, SYS_STRIPE_CLEARING)
                        )
                    )
                ).scalar_one()
                or 0
            )

            if external_stripe_net_settled_nanos is not None:
                stripe_diff = (
                    external_stripe_net_settled_nanos
                    + direct_prepaid_grants
                    + direct_grant_tax_nanos
                ) - actual_clearing
            else:
                stripe_diff = expected_clearing - actual_clearing

            # 3. Active Holds (prepaid portion) vs. SUM(org:*:held_credits)
            hold_stats = (
                await session.execute(
                    select(
                        func.count(CreditHold.id),
                        func.coalesce(func.sum(CreditHold.held_prepaid_nanos), 0),
                        func.coalesce(func.sum(CreditHold.held_postpaid_nanos), 0),
                    ).where(CreditHold.status == "ACTIVE")
                )
            ).one()
            active_holds_count = int(hold_stats[0] or 0)
            active_holds_prepaid_sum = int(hold_stats[1] or 0)
            active_holds_postpaid_sum = int(hold_stats[2] or 0)

            ledger_held_sum = int(
                (
                    await session.execute(
                        select(func.coalesce(func.sum(LedgerAccount.balance_nanos), 0)).where(
                            LedgerAccount.id.like("org:%:held_credits")
                        )
                    )
                ).scalar_one()
                or 0
            )
            holds_diff = active_holds_prepaid_sum - ledger_held_sum

            # 4. Grant backing conservation: SUM(prepaid + held) == SUM(grants.remaining)
            ledger_prepaid_sum = int(
                (
                    await session.execute(
                        select(func.coalesce(func.sum(LedgerAccount.balance_nanos), 0)).where(
                            LedgerAccount.id.like("org:%:prepaid_credits")
                        )
                    )
                ).scalar_one()
                or 0
            )
            grants_remaining_sum = int(
                (
                    await session.execute(
                        select(func.coalesce(func.sum(CreditGrant.remaining_nanos), 0))
                    )
                ).scalar_one()
                or 0
            )
            grant_backing_diff = (ledger_prepaid_sum + ledger_held_sum) - grants_remaining_sum

        checkpoint_drift = int(invariants.get("checkpoint_drift_nanos", 0))
        is_clean = (
            bool(invariants["balanced"])
            and checkpoint_drift == 0
            and usage_diff == 0
            and cogs_diff == 0
            and stripe_diff == 0
            and holds_diff == 0
            and grant_backing_diff == 0
        )

        details: dict[str, object] = {
            "ledger_invariants": invariants,
            "checkpoint_drift_nanos": checkpoint_drift,
            "usage_events_count": usage_events_count,
            "raw_usage_total_nanos": raw_usage_total,
            "ledger_usage_revenue_nanos": ledger_usage_revenue,
            "unexpected_revenue_debits_nanos": unexpected_rev_debits,
            "usage_vs_ledger_diff_nanos": usage_diff,
            "raw_cogs_total_nanos": raw_cogs_total,
            "ledger_inference_cogs_nanos": ledger_inference_cogs,
            "unexpected_cogs_credits_nanos": unexpected_cogs_credits,
            "actual_provider_payable_nanos": actual_provider_payable,
            "gross_margin_total_nanos": raw_gross_margin_total,
            "gross_margin_bps": compute_gross_margin_bps(raw_usage_total, raw_cogs_total),
            "cogs_vs_ledger_diff_nanos": cogs_diff,
            "stripe_events_count": stripe_events_count,
            "stripe_webhook_net_nanos": stripe_webhook_net,
            "direct_prepaid_grants_nanos": direct_prepaid_grants,
            "direct_grant_tax_nanos": direct_grant_tax_nanos,
            "actual_tax_payable_nanos": actual_tax_payable_nanos,
            "actual_stripe_clearing_nanos": actual_clearing,
            "external_stripe_net_settled_nanos": external_stripe_net_settled_nanos,
            "stripe_vs_ledger_diff_nanos": stripe_diff,
            "active_holds_count": active_holds_count,
            "active_holds_sum_nanos": active_holds_prepaid_sum,
            "active_holds_postpaid_sum_nanos": active_holds_postpaid_sum,
            "ledger_held_sum_nanos": ledger_held_sum,
            "active_holds_diff_nanos": holds_diff,
            "grant_backing_diff_nanos": grant_backing_diff,
        }

        pending_wh_ids: list[str] = []
        async with self.db.transaction(lock_keys=["reconciliation"]) as session:
            run = ReconciliationRun(
                id=f"rec_{uuid.uuid4().hex[:16]}",
                status="CLEAN" if is_clean else "DISCREPANCY_FOUND",
                ledger_invariant_ok=bool(invariants["balanced"]),
                usage_vs_ledger_diff_nanos=usage_diff,
                stripe_vs_ledger_diff_nanos=stripe_diff,
                active_holds_diff_nanos=holds_diff,
                grant_backing_diff_nanos=grant_backing_diff,
                cogs_vs_ledger_diff_nanos=cogs_diff,
                report_json=json.dumps(details),
            )
            session.add(run)
            await session.flush()
            if not is_clean and self.webhooks is not None:
                pending_wh_ids = await self.webhooks.enqueue_event_in_tx(
                    session,
                    event_type=EVENT_RECONCILIATION_DISCREPANCY,
                    org_id=None,
                    dedupe_key=f"recon_discrepancy:{run.id}",
                    data={
                        "run_id": run.id,
                        "status": run.status,
                        "ledger_invariant_ok": run.ledger_invariant_ok,
                        "usage_vs_ledger_diff_nanos": usage_diff,
                        "stripe_vs_ledger_diff_nanos": stripe_diff,
                        "active_holds_diff_nanos": holds_diff,
                        "grant_backing_diff_nanos": grant_backing_diff,
                        "cogs_vs_ledger_diff_nanos": cogs_diff,
                    },
                )

        if pending_wh_ids and self.webhooks is not None:
            await self.webhooks.deliver_by_ids(pending_wh_ids)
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
