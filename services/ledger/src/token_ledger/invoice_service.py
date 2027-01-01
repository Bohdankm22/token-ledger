"""Postpaid billing period close, immutable line-item invoice generator & Stripe payload builder.

Closes an organization's half-open UTC billing window `[period_start, period_end)` into immutable
`billing_invoices` and `invoice_line_items` grouped by `(provider, model, deployment,
pricing_version_id)`, reconciling directly against `org:<id>:postpaid_ar`:

    opening_ar + (total_usage - prepaid_applied) + other_ar_adjustments - period_ar_payments
        == closing_ar  (with `ar_reconciliation_diff_nanos == 0` verified against `ledger_lines`)

Generates Stripe-ready `invoice` + `invoice_items` payloads in exact integer USD cents with an
explicit sub-cent rounding reconciliation item whenever summed rounded line items differ from the
invoice total by >= 1 cent, guaranteeing `SUM(invoice_items[*].amount) == invoice.amount_due`.
"""

from __future__ import annotations

import json
import uuid
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

from sqlalchemy import case, func, select

from token_ledger.db import Database
from token_ledger.errors import (
    EntityNotFoundError,
    InvalidInvoiceStateError,
    InvalidRequestError,
    InvoiceConflictError,
    TenantIsolationError,
)
from token_ledger.ledger_service import (
    SYS_TAX_PAYABLE,
    LedgerService,
    PostingLine,
    org_postpaid_ar_account,
)
from token_ledger.models import (
    BillingInvoice,
    InvoiceLineItem,
    JournalEntry,
    LedgerLine,
    Organization,
    UsageEvent,
)
from token_ledger.money import compute_tax_nanos, nanos_to_cents_half_up, nanos_to_usd_str

_USAGE_AR_ENTRY_TYPES = ("USAGE_CHARGE", "CREDIT_HOLD_SETTLE", "USAGE_ROLLUP_SETTLE")


def _utcnow() -> datetime:
    return datetime.now(UTC)


def _norm(dt: datetime | None) -> datetime:
    if dt is None:
        return _utcnow()
    if dt.tzinfo is None:
        return dt.replace(tzinfo=UTC)
    return dt.astimezone(UTC)


@dataclass(frozen=True)
class InvoiceRecord:
    invoice: BillingInvoice
    line_items: list[InvoiceLineItem]
    stripe_payload: dict[str, object]
    idempotent_replay: bool = False


def _format_line_description(
    *,
    provider: str,
    model: str,
    deployment: str,
    pricing_version_id: str,
    event_count: int,
    input_tokens: int,
    output_tokens: int,
    compute_ms: int,
) -> str:
    parts = [f"{provider}/{model} ({deployment}, {pricing_version_id}) — {event_count} req"]
    total_tok = input_tokens + output_tokens
    if total_tok > 0:
        parts.append(f"{total_tok:,} tok")
    if compute_ms > 0:
        parts.append(f"{compute_ms:,} ms GPU")
    return " · ".join(parts)[:500]


def build_stripe_invoice_payload(
    *,
    invoice_id: str,
    invoice_number: str,
    org_id: str,
    org_name: str,
    currency: str,
    period_start: datetime,
    period_end: datetime,
    due_at: datetime,
    line_items: list[InvoiceLineItem],
    opening_ar_nanos: int,
    prepaid_applied_nanos: int,
    other_ar_adjustments_nanos: int,
    period_ar_payments_nanos: int,
    amount_due_nanos: int,
    amount_due_cents: int,
    tax_rate_bps: int = 0,
    tax_nanos: int = 0,
    stripe_customer_id: str | None = None,
) -> dict[str, object]:
    """Build a Stripe-API-ready invoice & invoice_items payload with exact cent conservation."""
    p_start_ts = int(period_start.timestamp())
    p_end_ts = int(period_end.timestamp())
    due_ts = int(due_at.timestamp())

    stripe_items: list[dict[str, object]] = []
    for li in line_items:
        stripe_items.append(
            {
                "currency": currency,
                "amount": li.amount_cents,
                "description": li.description,
                "period": {"start": p_start_ts, "end": p_end_ts},
                "metadata": {
                    "invoice_id": invoice_id,
                    "line_item_id": li.id,
                    "org_id": org_id,
                    "provider": li.provider,
                    "model": li.model,
                    "deployment": li.deployment,
                    "pricing_version_id": li.pricing_version_id,
                    "event_count": str(li.event_count),
                    "net_amount_nanos": str(li.net_amount_nanos),
                },
            }
        )

    if prepaid_applied_nanos > 0:
        prepaid_cents = nanos_to_cents_half_up(prepaid_applied_nanos)
        if prepaid_cents > 0:
            stripe_items.append(
                {
                    "currency": currency,
                    "amount": -prepaid_cents,
                    "description": f"Prepaid credits applied (-${nanos_to_usd_str(prepaid_applied_nanos)})",
                    "period": {"start": p_start_ts, "end": p_end_ts},
                    "metadata": {
                        "invoice_id": invoice_id,
                        "org_id": org_id,
                        "adjustment_type": "prepaid_credits_applied",
                        "amount_nanos": str(-prepaid_applied_nanos),
                    },
                }
            )

    if opening_ar_nanos != 0:
        opening_cents = nanos_to_cents_half_up(opening_ar_nanos)
        if opening_cents != 0:
            stripe_items.append(
                {
                    "currency": currency,
                    "amount": opening_cents,
                    "description": "Prior period unpaid balance carried forward",
                    "period": {"start": p_start_ts, "end": p_end_ts},
                    "metadata": {
                        "invoice_id": invoice_id,
                        "org_id": org_id,
                        "adjustment_type": "opening_ar_carryforward",
                        "amount_nanos": str(opening_ar_nanos),
                    },
                }
            )

    if other_ar_adjustments_nanos > 0:
        other_cents = nanos_to_cents_half_up(other_ar_adjustments_nanos)
        if other_cents > 0:
            stripe_items.append(
                {
                    "currency": currency,
                    "amount": other_cents,
                    "description": "Other accounts receivable adjustments",
                    "period": {"start": p_start_ts, "end": p_end_ts},
                    "metadata": {
                        "invoice_id": invoice_id,
                        "org_id": org_id,
                        "adjustment_type": "other_ar_adjustments",
                        "amount_nanos": str(other_ar_adjustments_nanos),
                    },
                }
            )

    if period_ar_payments_nanos > 0:
        paid_cents = nanos_to_cents_half_up(period_ar_payments_nanos)
        if paid_cents > 0:
            stripe_items.append(
                {
                    "currency": currency,
                    "amount": -paid_cents,
                    "description": "Payments & AR offsets applied during period",
                    "period": {"start": p_start_ts, "end": p_end_ts},
                    "metadata": {
                        "invoice_id": invoice_id,
                        "org_id": org_id,
                        "adjustment_type": "period_ar_payments",
                        "amount_nanos": str(-period_ar_payments_nanos),
                    },
                }
            )

    if tax_nanos > 0:
        tax_cents = nanos_to_cents_half_up(tax_nanos)
        if tax_cents > 0:
            rate_pct = f"{tax_rate_bps / 100:.2f}%"
            stripe_items.append(
                {
                    "currency": currency,
                    "amount": tax_cents,
                    "description": f"Tax / VAT ({rate_pct})",
                    "period": {"start": p_start_ts, "end": p_end_ts},
                    "metadata": {
                        "invoice_id": invoice_id,
                        "org_id": org_id,
                        "adjustment_type": "tax_vat",
                        "tax_rate_bps": str(tax_rate_bps),
                        "tax_nanos": str(tax_nanos),
                    },
                }
            )

    # Guarantee exact integer cent conservation: SUM(invoice_items[*].amount) == amount_due_cents
    summed_cents = sum(int(item["amount"]) for item in stripe_items)  # type: ignore[arg-type]
    rounding_delta = amount_due_cents - summed_cents
    if rounding_delta != 0:
        stripe_items.append(
            {
                "currency": currency,
                "amount": rounding_delta,
                "description": "Sub-cent nanodollar rounding reconciliation",
                "period": {"start": p_start_ts, "end": p_end_ts},
                "metadata": {
                    "invoice_id": invoice_id,
                    "org_id": org_id,
                    "adjustment_type": "sub_cent_rounding_reconciliation",
                    "rounding_delta_cents": str(rounding_delta),
                },
            }
        )

    invoice_obj: dict[str, object] = {
        "customer": stripe_customer_id,
        "currency": currency,
        "collection_method": "send_invoice",
        "due_date": due_ts,
        "auto_advance": True,
        "description": (
            f"TokenLedger usage invoice {invoice_number} for {org_name} "
            f"({period_start.date().isoformat()} to {period_end.date().isoformat()})"
        ),
        "amount_due": amount_due_cents,
        "amount_due_nanos": str(amount_due_nanos),
        "tax": nanos_to_cents_half_up(tax_nanos) if tax_nanos > 0 else 0,
        "metadata": {
            "org_id": org_id,
            "invoice_id": invoice_id,
            "invoice_number": invoice_number,
            "period_start": period_start.isoformat(),
            "period_end": period_end.isoformat(),
            "tax_rate_bps": str(tax_rate_bps),
            "tax_nanos": str(tax_nanos),
        },
    }
    return {
        "api_version": "2024-06-20",
        "idempotency_key": f"stripe_inv:{invoice_id}",
        "invoice": invoice_obj,
        "invoice_items": stripe_items,
    }


def serialize_line_item(li: InvoiceLineItem) -> dict[str, object]:
    return {
        "id": li.id,
        "invoice_id": li.invoice_id,
        "org_id": li.org_id,
        "provider": li.provider,
        "model": li.model,
        "deployment": li.deployment,
        "pricing_version_id": li.pricing_version_id,
        "description": li.description,
        "event_count": li.event_count,
        "input_tokens": li.input_tokens,
        "output_tokens": li.output_tokens,
        "reasoning_tokens": li.reasoning_tokens,
        "cache_creation_input_tokens": li.cache_creation_input_tokens,
        "cache_read_input_tokens": li.cache_read_input_tokens,
        "compute_ms": li.compute_ms,
        "tool_calls": li.tool_calls,
        "image_count": li.image_count,
        "image_kilopixels": li.image_kilopixels,
        "audio_input_ms": li.audio_input_ms,
        "audio_output_ms": li.audio_output_ms,
        "video_ms": li.video_ms,
        "embedding_tokens": li.embedding_tokens,
        "gross_amount_nanos": li.gross_amount_nanos,
        "gross_amount_nanos_str": str(li.gross_amount_nanos),
        "gross_amount_usd": nanos_to_usd_str(li.gross_amount_nanos),
        "volume_discount_nanos": li.volume_discount_nanos,
        "volume_discount_usd": nanos_to_usd_str(li.volume_discount_nanos),
        "net_amount_nanos": li.net_amount_nanos,
        "net_amount_nanos_str": str(li.net_amount_nanos),
        "net_amount_usd": nanos_to_usd_str(li.net_amount_nanos),
        "amount_cents": li.amount_cents,
    }


def serialize_invoice(
    inv: BillingInvoice,
    *,
    line_items: list[InvoiceLineItem] | None = None,
    include_stripe_payload: bool = True,
    idempotent_replay: bool | None = None,
) -> dict[str, object]:
    out: dict[str, object] = {
        "invoice_id": inv.id,
        "invoice_number": inv.invoice_number,
        "idempotency_key": inv.idempotency_key,
        "org_id": inv.org_id,
        "currency": inv.currency,
        "status": inv.status,
        "period_start": _norm(inv.period_start).isoformat(),
        "period_end": _norm(inv.period_end).isoformat(),
        "due_at": _norm(inv.due_at).isoformat(),
        "opening_ar_nanos": inv.opening_ar_nanos,
        "opening_ar_usd": nanos_to_usd_str(inv.opening_ar_nanos),
        "gross_usage_nanos": inv.gross_usage_nanos,
        "gross_usage_usd": nanos_to_usd_str(inv.gross_usage_nanos),
        "volume_discount_nanos": inv.volume_discount_nanos,
        "volume_discount_usd": nanos_to_usd_str(inv.volume_discount_nanos),
        "total_usage_nanos": inv.total_usage_nanos,
        "total_usage_nanos_str": str(inv.total_usage_nanos),
        "total_usage_usd": nanos_to_usd_str(inv.total_usage_nanos),
        "prepaid_applied_nanos": inv.prepaid_applied_nanos,
        "prepaid_applied_usd": nanos_to_usd_str(inv.prepaid_applied_nanos),
        "postpaid_ar_accrued_nanos": inv.postpaid_ar_accrued_nanos,
        "postpaid_ar_accrued_usd": nanos_to_usd_str(inv.postpaid_ar_accrued_nanos),
        "other_ar_adjustments_nanos": inv.other_ar_adjustments_nanos,
        "period_ar_payments_nanos": inv.period_ar_payments_nanos,
        "tax_rate_bps": inv.tax_rate_bps,
        "tax_nanos": inv.tax_nanos,
        "tax_nanos_str": str(inv.tax_nanos),
        "tax_usd": nanos_to_usd_str(inv.tax_nanos),
        "closing_ar_nanos": inv.closing_ar_nanos,
        "closing_ar_nanos_str": str(inv.closing_ar_nanos),
        "closing_ar_usd": nanos_to_usd_str(inv.closing_ar_nanos),
        "amount_due_nanos": inv.amount_due_nanos,
        "amount_due_nanos_str": str(inv.amount_due_nanos),
        "amount_due_usd": nanos_to_usd_str(inv.amount_due_nanos),
        "amount_due_cents": inv.amount_due_cents,
        "ar_reconciliation_diff_nanos": inv.ar_reconciliation_diff_nanos,
        "line_item_count": inv.line_item_count,
        "usage_event_count": inv.usage_event_count,
        "stripe_invoice_id": inv.stripe_invoice_id,
        "payment_journal_entry_id": inv.payment_journal_entry_id,
        "tax_journal_entry_id": inv.tax_journal_entry_id,
        "tax_reversal_journal_entry_id": inv.tax_reversal_journal_entry_id,
        "void_reason": inv.void_reason,
        "finalized_at": _norm(inv.finalized_at).isoformat(),
        "paid_at": _norm(inv.paid_at).isoformat() if inv.paid_at else None,
        "voided_at": _norm(inv.voided_at).isoformat() if inv.voided_at else None,
    }
    if idempotent_replay is not None:
        out["idempotent_replay"] = idempotent_replay
    if line_items is not None:
        out["line_items"] = [serialize_line_item(li) for li in line_items]
    if include_stripe_payload:
        out["stripe_payload"] = json.loads(inv.stripe_payload_json)
    return out


class InvoiceService:
    """Closes postpaid billing periods into immutable line-item invoices reconciled to AR."""

    def __init__(self, db: Database, ledger: LedgerService | None = None) -> None:
        self.db = db
        self.ledger = ledger

    async def close_billing_period(
        self,
        *,
        org_id: str,
        period_start: datetime,
        period_end: datetime,
        due_days: int = 30,
        idempotency_key: str | None = None,
        stripe_customer_id: str | None = None,
        currency: str = "usd",
        tax_rate_bps: int = 0,
        now: datetime | None = None,
    ) -> InvoiceRecord:
        p_start = _norm(period_start)
        p_end = _norm(period_end)
        if p_end <= p_start:
            raise InvalidRequestError("period_end must be strictly greater than period_start.")
        if not (0 <= due_days <= 365):
            raise InvalidRequestError("due_days must be between 0 and 365.")
        if not (0 <= tax_rate_bps <= 10_000):
            raise InvalidRequestError("tax_rate_bps must be between 0 and 10000.")
        norm_currency = currency.strip().lower()
        if norm_currency != "usd":
            raise InvalidRequestError(f"Unsupported invoice currency '{currency}'; expected 'usd'.")

        ts = _norm(now)
        ar_acc_id = org_postpaid_ar_account(org_id)
        lock_keys = [f"invoice:{org_id}", org_id, ar_acc_id]
        if tax_rate_bps > 0:
            lock_keys.append(SYS_TAX_PAYABLE)

        async with self.db.transaction(lock_keys=lock_keys) as session:
            org = await session.get(Organization, org_id)
            if org is None:
                raise EntityNotFoundError(f"Organization not found: {org_id}")

            # 1. Idempotency check by key
            if idempotency_key is not None:
                by_key = (
                    await session.execute(
                        select(BillingInvoice).where(
                            BillingInvoice.idempotency_key == idempotency_key
                        )
                    )
                ).scalar_one_or_none()
                if by_key is not None:
                    if (
                        by_key.org_id != org_id
                        or _norm(by_key.period_start) != p_start
                        or _norm(by_key.period_end) != p_end
                    ):
                        raise InvoiceConflictError(
                            f"Idempotency key '{idempotency_key}' already bound to a different "
                            "organization or billing period."
                        )
                    existing_lines = list(
                        (
                            await session.execute(
                                select(InvoiceLineItem)
                                .where(InvoiceLineItem.invoice_id == by_key.id)
                                .order_by(
                                    InvoiceLineItem.provider.asc(),
                                    InvoiceLineItem.model.asc(),
                                    InvoiceLineItem.deployment.asc(),
                                    InvoiceLineItem.pricing_version_id.asc(),
                                )
                            )
                        )
                        .scalars()
                        .all()
                    )
                    return InvoiceRecord(
                        invoice=by_key,
                        line_items=existing_lines,
                        stripe_payload=json.loads(by_key.stripe_payload_json),
                        idempotent_replay=True,
                    )

            # 2. Check existing non-VOID invoices for exact replay or period overlap conflict
            existing_non_void = list(
                (
                    await session.execute(
                        select(BillingInvoice).where(
                            BillingInvoice.org_id == org_id,
                            BillingInvoice.status != "VOID",
                        )
                    )
                )
                .scalars()
                .all()
            )
            for ex in existing_non_void:
                ex_start = _norm(ex.period_start)
                ex_end = _norm(ex.period_end)
                if ex_start == p_start and ex_end == p_end:
                    existing_lines = list(
                        (
                            await session.execute(
                                select(InvoiceLineItem)
                                .where(InvoiceLineItem.invoice_id == ex.id)
                                .order_by(
                                    InvoiceLineItem.provider.asc(),
                                    InvoiceLineItem.model.asc(),
                                    InvoiceLineItem.deployment.asc(),
                                    InvoiceLineItem.pricing_version_id.asc(),
                                )
                            )
                        )
                        .scalars()
                        .all()
                    )
                    return InvoiceRecord(
                        invoice=ex,
                        line_items=existing_lines,
                        stripe_payload=json.loads(ex.stripe_payload_json),
                        idempotent_replay=True,
                    )
                if ex_start < p_end and ex_end > p_start:
                    raise InvoiceConflictError(
                        f"Billing period [{p_start.isoformat()}, {p_end.isoformat()}) overlaps "
                        f"existing finalized invoice '{ex.invoice_number}' "
                        f"[{ex_start.isoformat()}, {ex_end.isoformat()})."
                    )

            # 3. Aggregate usage line items grouped by (provider, model, deployment, pricing_version_id)
            grouped_rows = (
                await session.execute(
                    select(
                        UsageEvent.provider,
                        UsageEvent.model,
                        UsageEvent.deployment,
                        UsageEvent.pricing_version_id,
                        func.count(UsageEvent.id),
                        func.coalesce(func.sum(UsageEvent.input_tokens), 0),
                        func.coalesce(func.sum(UsageEvent.output_tokens), 0),
                        func.coalesce(func.sum(UsageEvent.reasoning_tokens), 0),
                        func.coalesce(func.sum(UsageEvent.cache_creation_input_tokens), 0),
                        func.coalesce(func.sum(UsageEvent.cache_read_input_tokens), 0),
                        func.coalesce(func.sum(UsageEvent.compute_ms), 0),
                        func.coalesce(func.sum(UsageEvent.tool_calls), 0),
                        func.coalesce(func.sum(UsageEvent.image_count), 0),
                        func.coalesce(func.sum(UsageEvent.image_kilopixels), 0),
                        func.coalesce(func.sum(UsageEvent.audio_input_ms), 0),
                        func.coalesce(func.sum(UsageEvent.audio_output_ms), 0),
                        func.coalesce(func.sum(UsageEvent.video_ms), 0),
                        func.coalesce(func.sum(UsageEvent.embedding_tokens), 0),
                        func.coalesce(func.sum(UsageEvent.computed_cost_nanos), 0),
                        func.coalesce(func.sum(UsageEvent.volume_discount_nanos), 0),
                    )
                    .where(
                        UsageEvent.org_id == org_id,
                        UsageEvent.event_timestamp >= p_start,
                        UsageEvent.event_timestamp < p_end,
                    )
                    .group_by(
                        UsageEvent.provider,
                        UsageEvent.model,
                        UsageEvent.deployment,
                        UsageEvent.pricing_version_id,
                    )
                    .order_by(
                        UsageEvent.provider.asc(),
                        UsageEvent.model.asc(),
                        UsageEvent.deployment.asc(),
                        UsageEvent.pricing_version_id.asc(),
                    )
                )
            ).all()

            # 4. Reconcile directly against `org:<id>:postpaid_ar` (ASSET / normal_side=DEBIT)
            signed_ar = case(
                (LedgerLine.side == "DEBIT", LedgerLine.amount_nanos),
                else_=-LedgerLine.amount_nanos,
            )
            opening_ar_nanos = int(
                (
                    await session.execute(
                        select(func.coalesce(func.sum(signed_ar), 0))
                        .join(JournalEntry, LedgerLine.journal_entry_id == JournalEntry.id)
                        .where(
                            LedgerLine.account_id == ar_acc_id,
                            JournalEntry.effective_at < p_start,
                        )
                    )
                ).scalar_one()
                or 0
            )
            ledger_closing_ar_nanos = int(
                (
                    await session.execute(
                        select(func.coalesce(func.sum(signed_ar), 0))
                        .join(JournalEntry, LedgerLine.journal_entry_id == JournalEntry.id)
                        .where(
                            LedgerLine.account_id == ar_acc_id,
                            JournalEntry.effective_at < p_end,
                        )
                    )
                ).scalar_one()
                or 0
            )

            period_ar_stats = (
                await session.execute(
                    select(
                        func.coalesce(
                            func.sum(
                                case(
                                    (
                                        (LedgerLine.side == "DEBIT")
                                        & (JournalEntry.entry_type.in_(_USAGE_AR_ENTRY_TYPES)),
                                        LedgerLine.amount_nanos,
                                    ),
                                    else_=0,
                                )
                            ),
                            0,
                        ),
                        func.coalesce(
                            func.sum(
                                case(
                                    (
                                        (LedgerLine.side == "DEBIT")
                                        & (~JournalEntry.entry_type.in_(_USAGE_AR_ENTRY_TYPES)),
                                        LedgerLine.amount_nanos,
                                    ),
                                    else_=0,
                                )
                            ),
                            0,
                        ),
                        func.coalesce(
                            func.sum(
                                case(
                                    (LedgerLine.side == "CREDIT", LedgerLine.amount_nanos),
                                    else_=0,
                                )
                            ),
                            0,
                        ),
                    )
                    .join(JournalEntry, LedgerLine.journal_entry_id == JournalEntry.id)
                    .where(
                        LedgerLine.account_id == ar_acc_id,
                        JournalEntry.effective_at >= p_start,
                        JournalEntry.effective_at < p_end,
                    )
                )
            ).one()
            usage_ar_accrued_nanos = int(period_ar_stats[0] or 0)
            other_ar_adjustments_nanos = int(period_ar_stats[1] or 0)
            period_ar_payments_nanos = int(period_ar_stats[2] or 0)

            pre_tax_closing_ar_nanos = (
                opening_ar_nanos
                + usage_ar_accrued_nanos
                + other_ar_adjustments_nanos
                - period_ar_payments_nanos
            )

            # 5. Materialize immutable invoice & line items
            invoice_id = f"inv_{uuid.uuid4().hex[:16]}"
            invoice_number = f"INV-{p_start.strftime('%Y%m')}-{uuid.uuid4().hex[:8].upper()}"
            due_at = p_end + timedelta(days=due_days)

            # Accrue Tax / VAT liability onto org:<id>:postpaid_ar + sys:tax_payable if configured
            pre_tax_due = max(0, pre_tax_closing_ar_nanos)
            tax_nanos = compute_tax_nanos(pre_tax_due, tax_rate_bps) if tax_rate_bps > 0 else 0
            tax_journal_entry_id: str | None = None
            if tax_nanos > 0:
                if self.ledger is None:
                    raise InvalidRequestError(
                        "InvoiceService requires LedgerService to accrue invoice tax/VAT."
                    )
                tax_eff = p_end - timedelta(microseconds=1)
                tax_entry = await self.ledger.post_entry_in_tx(
                    session,
                    entry_type="INVOICE_TAX_ACCRUAL",
                    description=(
                        f"Invoice {invoice_number} tax/VAT ({tax_rate_bps} bps) for {org_id}"
                    ),
                    org_id=org_id,
                    reference_id=invoice_id,
                    idempotency_key=f"inv_tax:{invoice_id}",
                    effective_at=tax_eff,
                    lines=[
                        PostingLine(ar_acc_id, "DEBIT", tax_nanos),
                        PostingLine(SYS_TAX_PAYABLE, "CREDIT", tax_nanos),
                    ],
                )
                tax_journal_entry_id = tax_entry.id
                ledger_closing_ar_nanos += tax_nanos

            closing_ar_nanos = pre_tax_closing_ar_nanos + tax_nanos
            ar_reconciliation_diff_nanos = closing_ar_nanos - ledger_closing_ar_nanos

            line_items: list[InvoiceLineItem] = []
            total_usage_nanos = 0
            total_volume_discount_nanos = 0
            total_event_count = 0

            for row in grouped_rows:
                provider = str(row[0])
                model = str(row[1])
                deployment = str(row[2])
                pricing_version_id = str(row[3])
                ev_cnt = int(row[4] or 0)
                in_tok = int(row[5] or 0)
                out_tok = int(row[6] or 0)
                reas_tok = int(row[7] or 0)
                cw_tok = int(row[8] or 0)
                cr_tok = int(row[9] or 0)
                comp_ms = int(row[10] or 0)
                tools = int(row[11] or 0)
                img_cnt = int(row[12] or 0)
                img_kpx = int(row[13] or 0)
                aud_in = int(row[14] or 0)
                aud_out = int(row[15] or 0)
                vid_ms = int(row[16] or 0)
                emb_tok = int(row[17] or 0)
                net_nanos = int(row[18] or 0)
                vol_disc = int(row[19] or 0)
                gross_nanos = net_nanos + vol_disc

                total_event_count += ev_cnt
                total_usage_nanos += net_nanos
                total_volume_discount_nanos += vol_disc

                line_items.append(
                    InvoiceLineItem(
                        id=f"ili_{uuid.uuid4().hex[:16]}",
                        invoice_id=invoice_id,
                        org_id=org_id,
                        provider=provider,
                        model=model,
                        deployment=deployment,
                        pricing_version_id=pricing_version_id,
                        description=_format_line_description(
                            provider=provider,
                            model=model,
                            deployment=deployment,
                            pricing_version_id=pricing_version_id,
                            event_count=ev_cnt,
                            input_tokens=in_tok,
                            output_tokens=out_tok,
                            compute_ms=comp_ms,
                        ),
                        event_count=ev_cnt,
                        input_tokens=in_tok,
                        output_tokens=out_tok,
                        reasoning_tokens=reas_tok,
                        cache_creation_input_tokens=cw_tok,
                        cache_read_input_tokens=cr_tok,
                        compute_ms=comp_ms,
                        tool_calls=tools,
                        image_count=img_cnt,
                        image_kilopixels=img_kpx,
                        audio_input_ms=aud_in,
                        audio_output_ms=aud_out,
                        video_ms=vid_ms,
                        embedding_tokens=emb_tok,
                        gross_amount_nanos=gross_nanos,
                        volume_discount_nanos=vol_disc,
                        net_amount_nanos=net_nanos,
                        amount_cents=nanos_to_cents_half_up(net_nanos),
                        created_at=ts,
                    )
                )

            gross_usage_nanos = total_usage_nanos + total_volume_discount_nanos
            prepaid_applied_nanos = max(0, total_usage_nanos - usage_ar_accrued_nanos)
            amount_due_nanos = max(0, closing_ar_nanos)
            amount_due_cents = nanos_to_cents_half_up(amount_due_nanos)

            stripe_payload = build_stripe_invoice_payload(
                invoice_id=invoice_id,
                invoice_number=invoice_number,
                org_id=org_id,
                org_name=org.name,
                currency=norm_currency,
                period_start=p_start,
                period_end=p_end,
                due_at=due_at,
                line_items=line_items,
                opening_ar_nanos=opening_ar_nanos,
                prepaid_applied_nanos=prepaid_applied_nanos,
                other_ar_adjustments_nanos=other_ar_adjustments_nanos,
                period_ar_payments_nanos=period_ar_payments_nanos,
                amount_due_nanos=amount_due_nanos,
                amount_due_cents=amount_due_cents,
                tax_rate_bps=tax_rate_bps,
                tax_nanos=tax_nanos,
                stripe_customer_id=stripe_customer_id,
            )

            invoice = BillingInvoice(
                id=invoice_id,
                invoice_number=invoice_number,
                idempotency_key=idempotency_key,
                org_id=org_id,
                currency=norm_currency,
                status="FINALIZED",
                period_start=p_start,
                period_end=p_end,
                due_at=due_at,
                opening_ar_nanos=opening_ar_nanos,
                gross_usage_nanos=gross_usage_nanos,
                volume_discount_nanos=total_volume_discount_nanos,
                total_usage_nanos=total_usage_nanos,
                prepaid_applied_nanos=prepaid_applied_nanos,
                postpaid_ar_accrued_nanos=usage_ar_accrued_nanos,
                other_ar_adjustments_nanos=other_ar_adjustments_nanos,
                period_ar_payments_nanos=period_ar_payments_nanos,
                tax_rate_bps=tax_rate_bps,
                tax_nanos=tax_nanos,
                closing_ar_nanos=closing_ar_nanos,
                amount_due_nanos=amount_due_nanos,
                amount_due_cents=amount_due_cents,
                ar_reconciliation_diff_nanos=ar_reconciliation_diff_nanos,
                line_item_count=len(line_items),
                usage_event_count=total_event_count,
                stripe_payload_json=json.dumps(stripe_payload, separators=(",", ":")),
                tax_journal_entry_id=tax_journal_entry_id,
                finalized_at=ts,
                created_at=ts,
            )
            session.add(invoice)
            await session.flush()
            if line_items:
                session.add_all(line_items)
                await session.flush()

            return InvoiceRecord(
                invoice=invoice,
                line_items=line_items,
                stripe_payload=stripe_payload,
                idempotent_replay=False,
            )

    async def get_invoice(
        self,
        invoice_id: str,
        *,
        expected_org_id: str | None = None,
    ) -> InvoiceRecord:
        async with self.db.session_factory() as session:
            inv = await session.get(BillingInvoice, invoice_id)
            if inv is None:
                raise EntityNotFoundError(f"Invoice not found: {invoice_id}")
            if expected_org_id is not None and inv.org_id != expected_org_id:
                raise TenantIsolationError(
                    f"Invoice '{invoice_id}' belongs to org '{inv.org_id}', "
                    f"not '{expected_org_id}'."
                )
            lines = list(
                (
                    await session.execute(
                        select(InvoiceLineItem)
                        .where(InvoiceLineItem.invoice_id == inv.id)
                        .order_by(
                            InvoiceLineItem.provider.asc(),
                            InvoiceLineItem.model.asc(),
                            InvoiceLineItem.deployment.asc(),
                            InvoiceLineItem.pricing_version_id.asc(),
                        )
                    )
                )
                .scalars()
                .all()
            )
            return InvoiceRecord(
                invoice=inv,
                line_items=lines,
                stripe_payload=json.loads(inv.stripe_payload_json),
            )

    async def list_invoices(
        self,
        *,
        org_id: str | None = None,
        status: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> list[BillingInvoice]:
        async with self.db.session_factory() as session:
            stmt = (
                select(BillingInvoice)
                .order_by(BillingInvoice.period_start.desc(), BillingInvoice.created_at.desc())
                .limit(limit)
                .offset(offset)
            )
            if org_id is not None:
                stmt = stmt.where(BillingInvoice.org_id == org_id)
            if status is not None:
                stmt = stmt.where(BillingInvoice.status == status)
            return list((await session.execute(stmt)).scalars().all())

    async def mark_invoice_paid(
        self,
        invoice_id: str,
        *,
        stripe_invoice_id: str | None = None,
        payment_journal_entry_id: str | None = None,
        paid_at: datetime | None = None,
    ) -> InvoiceRecord:
        ts = _norm(paid_at)
        async with self.db.transaction(lock_keys=[f"invoice:state:{invoice_id}"]) as session:
            inv = await session.get(BillingInvoice, invoice_id)
            if inv is None:
                raise EntityNotFoundError(f"Invoice not found: {invoice_id}")
            if inv.status == "PAID":
                pass
            elif inv.status != "FINALIZED":
                raise InvalidInvoiceStateError(
                    f"Invoice '{invoice_id}' cannot be marked PAID from status '{inv.status}'."
                )
            else:
                inv.status = "PAID"
                inv.paid_at = ts
                if stripe_invoice_id is not None:
                    inv.stripe_invoice_id = stripe_invoice_id
                if payment_journal_entry_id is not None:
                    inv.payment_journal_entry_id = payment_journal_entry_id
                await session.flush()
        return await self.get_invoice(invoice_id)

    async def void_invoice(
        self,
        invoice_id: str,
        *,
        reason: str = "admin_voided",
        now: datetime | None = None,
    ) -> InvoiceRecord:
        ts = _norm(now)
        async with self.db.session_factory() as peek_session:
            peek_inv = await peek_session.get(BillingInvoice, invoice_id)
            if peek_inv is None:
                raise EntityNotFoundError(f"Invoice not found: {invoice_id}")
            peek_org_id = peek_inv.org_id

        ar_acc_id = org_postpaid_ar_account(peek_org_id)
        lock_keys = [f"invoice:state:{invoice_id}", f"invoice:{peek_org_id}", ar_acc_id]
        if peek_inv.tax_nanos > 0:
            lock_keys.append(SYS_TAX_PAYABLE)

        async with self.db.transaction(lock_keys=lock_keys) as session:
            inv = await session.get(BillingInvoice, invoice_id)
            if inv is None:
                raise EntityNotFoundError(f"Invoice not found: {invoice_id}")
            if inv.status == "VOID":
                pass
            elif inv.status != "FINALIZED":
                raise InvalidInvoiceStateError(
                    f"Invoice '{invoice_id}' cannot be voided from status '{inv.status}'."
                )
            else:
                if (
                    inv.tax_nanos > 0
                    and inv.tax_journal_entry_id is not None
                    and inv.tax_reversal_journal_entry_id is None
                    and self.ledger is not None
                ):
                    accs = await self.ledger.lock_accounts(session, [ar_acc_id, SYS_TAX_PAYABLE])
                    reversible_tax = min(
                        inv.tax_nanos,
                        max(0, accs[SYS_TAX_PAYABLE].balance_nanos),
                    )
                    if reversible_tax > 0:
                        rev_eff = _norm(inv.period_end) - timedelta(microseconds=1)
                        rev_entry = await self.ledger.post_entry_in_tx(
                            session,
                            entry_type="INVOICE_TAX_REVERSAL",
                            description=(
                                f"Reverse tax/VAT on voided invoice {inv.invoice_number} ({reason})"
                            ),
                            org_id=inv.org_id,
                            reference_id=inv.id,
                            idempotency_key=f"inv_tax_rev:{inv.id}",
                            effective_at=rev_eff,
                            lines=[
                                PostingLine(SYS_TAX_PAYABLE, "DEBIT", reversible_tax),
                                PostingLine(ar_acc_id, "CREDIT", reversible_tax),
                            ],
                            locked_accounts=accs,
                        )
                        inv.tax_reversal_journal_entry_id = rev_entry.id

                inv.status = "VOID"
                inv.void_reason = reason
                inv.voided_at = ts
                await session.flush()
        return await self.get_invoice(invoice_id)
