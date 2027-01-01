"""Signed Stripe webhook processor and dispute/chargeback accounting engine.

Implements Stripe's `Stripe-Signature: t=...,v1=...` HMAC-SHA256 verification and
idempotent double-entry accounting across:
- `invoice.paid` / `payment_intent.succeeded` (settles postpaid AR first, then issues prepaid grant)
- `charge.refunded` (reverses unheld PREPAID grants cleanly, books refund contra-revenue up to
  actual recognized org usage, and records customer AR if refunded funds are still locked in holds)
- `charge.dispute.created` (reclassifies clearing funds to disputed AR; optional auto-freeze)
- `charge.dispute.won` (returns funds to Stripe clearing and unfreezes org)
- `charge.dispute.lost` (claws back unspent PREPAID credits first so `sys:chargeback_loss`
  reflects true unrecovered consumption loss and deferred revenue is never overstated)
"""

from __future__ import annotations

import hashlib
import hmac
import json
import time
import uuid
from dataclasses import dataclass
from datetime import UTC, datetime

from sqlalchemy import func, or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from token_ledger.admission_backend import HoldAdmissionBackend
from token_ledger.db import Database
from token_ledger.errors import EntityNotFoundError, InvalidRequestError, WebhookSignatureError
from token_ledger.ledger_service import (
    SYS_CHARGEBACK_LOSS,
    SYS_REFUND_CONTRA_REVENUE,
    SYS_TAX_PAYABLE,
    LedgerService,
    PostingLine,
    org_disputed_ar_account,
    org_postpaid_ar_account,
    org_prepaid_account,
)
from token_ledger.models import (
    AutoTopupAttempt,
    AutoTopupConfig,
    BillingInvoice,
    CreditGrant,
    JournalEntry,
    LedgerLine,
    Organization,
    StripeEvent,
    UsageEvent,
)
from token_ledger.money import (
    cents_to_nanos,
    compute_proportional_tax_nanos,
    compute_tax_from_gross_nanos,
    nanos_to_usd_str,
)
from token_ledger.webhook_dispatcher import EVENT_ORG_FROZEN, WebhookDispatcher


def sign_stripe_payload(payload: bytes, secret: str, timestamp: int | None = None) -> str:
    """Create a valid Stripe-Signature header value (useful for tests and local simulator)."""
    ts = int(time.time()) if timestamp is None else timestamp
    signed_payload = f"{ts}.".encode() + payload
    sig = hmac.new(secret.encode("utf-8"), signed_payload, hashlib.sha256).hexdigest()
    return f"t={ts},v1={sig}"


def verify_stripe_signature(
    payload: bytes,
    signature_header: str,
    secret: str,
    tolerance_seconds: int = 300,
    now_epoch: int | None = None,
) -> None:
    """Verify Stripe HMAC-SHA256 signature with constant-time comparison and replay window."""
    if not signature_header:
        raise WebhookSignatureError("Missing Stripe-Signature header.")

    parts: dict[str, list[str]] = {}
    for chunk in signature_header.split(","):
        if "=" not in chunk:
            continue
        k, v = chunk.strip().split("=", 1)
        parts.setdefault(k, []).append(v)

    if "t" not in parts or "v1" not in parts:
        raise WebhookSignatureError("Malformed Stripe-Signature header.")

    try:
        ts = int(parts["t"][0])
    except ValueError as exc:
        raise WebhookSignatureError("Invalid timestamp in Stripe-Signature header.") from exc

    now = int(time.time()) if now_epoch is None else now_epoch
    if tolerance_seconds > 0 and abs(now - ts) > tolerance_seconds:
        raise WebhookSignatureError("Stripe webhook timestamp outside replay tolerance window.")

    expected = hmac.new(
        secret.encode("utf-8"), f"{ts}.".encode() + payload, hashlib.sha256
    ).hexdigest()
    if not any(hmac.compare_digest(expected, candidate) for candidate in parts["v1"]):
        raise WebhookSignatureError("Stripe webhook HMAC signature verification failed.")


@dataclass(frozen=True)
class StripeWebhookResult:
    event: StripeEvent
    idempotent_replay: bool


class StripeService:
    def __init__(
        self,
        db: Database,
        ledger: LedgerService,
        webhook_secret: str,
        *,
        require_custom_secret: bool = False,
        webhooks: WebhookDispatcher | None = None,
        admission_backend: HoldAdmissionBackend | None = None,
    ) -> None:
        self.db = db
        self.ledger = ledger
        self.webhook_secret = webhook_secret
        self.require_custom_secret = require_custom_secret
        self.webhooks = webhooks
        self.admission = admission_backend

    async def _lock_prepaid_grants(self, session: AsyncSession, org_id: str) -> list[CreditGrant]:
        stmt = (
            select(CreditGrant)
            .where(
                CreditGrant.org_id == org_id,
                CreditGrant.grant_type == "PREPAID",
                CreditGrant.remaining_nanos > 0,
            )
            .order_by(CreditGrant.created_at.desc())
        )
        if not self.db.is_sqlite:
            stmt = stmt.with_for_update()
        return list((await session.execute(stmt)).scalars().all())

    @staticmethod
    def _cut_grants(grants: list[CreditGrant], amount_nanos: int) -> None:
        rem = amount_nanos
        for g in grants:
            if rem <= 0:
                break
            cut = min(g.remaining_nanos, rem)
            g.remaining_nanos -= cut
            rem -= cut

    async def _org_refundable_usage_nanos(self, session: AsyncSession, org_id: str) -> int:
        recognized = int(
            (
                await session.execute(
                    select(func.coalesce(func.sum(UsageEvent.computed_cost_nanos), 0)).where(
                        UsageEvent.org_id == org_id
                    )
                )
            ).scalar_one()
            or 0
        )
        already_refunded = int(
            (
                await session.execute(
                    select(func.coalesce(func.sum(LedgerLine.amount_nanos), 0))
                    .join(JournalEntry, LedgerLine.journal_entry_id == JournalEntry.id)
                    .where(
                        JournalEntry.org_id == org_id,
                        LedgerLine.account_id == SYS_REFUND_CONTRA_REVENUE,
                        LedgerLine.side == "DEBIT",
                    )
                )
            ).scalar_one()
            or 0
        )
        return max(0, recognized - already_refunded)

    @staticmethod
    def _extract_payment_tax_nanos(
        data_obj: dict[str, object],
        metadata: dict[str, object],
        gross_nanos: int,
    ) -> int:
        raw_tax = data_obj.get("tax")
        if raw_tax is not None and int(str(raw_tax)) > 0:
            return cents_to_nanos(int(str(raw_tax)))

        tax_amounts = data_obj.get("total_tax_amounts")
        if isinstance(tax_amounts, list) and tax_amounts:
            total_cents = sum(
                int(str(item.get("amount", 0)))
                for item in tax_amounts
                if isinstance(item, dict) and item.get("amount") is not None
            )
            if total_cents > 0:
                return cents_to_nanos(total_cents)

        if metadata.get("tax_nanos") is not None:
            val = int(str(metadata["tax_nanos"]))
            if val < 0:
                raise InvalidRequestError("metadata.tax_nanos cannot be negative")
            return val
        if metadata.get("tax_cents") is not None:
            val = int(str(metadata["tax_cents"]))
            if val < 0:
                raise InvalidRequestError("metadata.tax_cents cannot be negative")
            return cents_to_nanos(val)
        if metadata.get("tax_rate_bps") is not None:
            bps = int(str(metadata["tax_rate_bps"]))
            if not (0 <= bps <= 10_000):
                raise InvalidRequestError("metadata.tax_rate_bps must be between 0 and 10000")
            return compute_tax_from_gross_nanos(gross_nanos, bps)
        return 0

    async def _resolve_refund_tax_nanos_in_tx(
        self,
        session: AsyncSession,
        *,
        org_id: str,
        data_obj: dict[str, object],
        metadata: dict[str, object],
        stripe_object_id: str,
        refund_gross_nanos: int,
    ) -> tuple[int, str | None]:
        """Compute proportional tax reversal for a full or partial Stripe refund."""
        candidate_refs = [
            str(ref)
            for ref in (
                metadata.get("original_payment_id"),
                data_obj.get("charge"),
                data_obj.get("payment_intent"),
                data_obj.get("invoice"),
                stripe_object_id,
            )
            if ref
        ]
        primary_ref = candidate_refs[0] if candidate_refs else stripe_object_id

        # 1. Explicit tax reversal override from Stripe Tax / caller metadata
        if metadata.get("tax_refund_nanos") is not None:
            val = int(str(metadata["tax_refund_nanos"]))
            if val < 0:
                raise InvalidRequestError("metadata.tax_refund_nanos cannot be negative")
            return val, primary_ref
        if metadata.get("tax_refund_cents") is not None:
            val = int(str(metadata["tax_refund_cents"]))
            if val < 0:
                raise InvalidRequestError("metadata.tax_refund_cents cannot be negative")
            return cents_to_nanos(val), primary_ref

        # 2. Match original taxed Stripe payment to reverse exact proportional tax
        if candidate_refs:
            orig = (
                await session.execute(
                    select(StripeEvent)
                    .where(
                        StripeEvent.org_id == org_id,
                        StripeEvent.event_type.in_(("invoice.paid", "payment_intent.succeeded")),
                        StripeEvent.tax_nanos > 0,
                        or_(
                            StripeEvent.stripe_object_id.in_(candidate_refs),
                            StripeEvent.stripe_charge_id.in_(candidate_refs),
                        ),
                    )
                    .order_by(StripeEvent.processed_at.desc())
                    .limit(1)
                )
            ).scalar_one_or_none()
            if orig is not None and orig.amount_nanos > 0:
                orig_keys = [k for k in (orig.stripe_object_id, orig.stripe_charge_id) if k]
                prior_stats = (
                    await session.execute(
                        select(
                            func.coalesce(func.sum(StripeEvent.amount_nanos), 0),
                            func.coalesce(func.sum(StripeEvent.tax_nanos), 0),
                        ).where(
                            StripeEvent.org_id == org_id,
                            StripeEvent.event_type == "charge.refunded",
                            or_(
                                StripeEvent.stripe_object_id.in_(orig_keys),
                                StripeEvent.stripe_charge_id.in_(orig_keys),
                            ),
                        )
                    )
                ).one()
                prior_gross = int(prior_stats[0] or 0)
                prior_tax = int(prior_stats[1] or 0)
                remaining_tax = max(0, orig.tax_nanos - prior_tax)
                if remaining_tax <= 0:
                    return 0, orig.stripe_charge_id or orig.stripe_object_id
                if prior_gross + refund_gross_nanos >= orig.amount_nanos:
                    return min(remaining_tax, refund_gross_nanos), (
                        orig.stripe_charge_id or orig.stripe_object_id
                    )
                prop = compute_proportional_tax_nanos(
                    refund_gross_nanos, orig.tax_nanos, orig.amount_nanos
                )
                return min(prop, remaining_tax), orig.stripe_charge_id or orig.stripe_object_id

        # 3. Fallback: explicit tax_rate_bps on refund metadata
        if metadata.get("tax_rate_bps") is not None:
            bps = int(str(metadata["tax_rate_bps"]))
            if not (0 <= bps <= 10_000):
                raise InvalidRequestError("metadata.tax_rate_bps must be between 0 and 10000")
            return compute_tax_from_gross_nanos(refund_gross_nanos, bps), primary_ref

        return 0, primary_ref

    async def process_webhook(
        self,
        *,
        raw_body: bytes,
        signature_header: str,
        skip_timestamp_check: bool = False,
    ) -> StripeWebhookResult:
        if self.require_custom_secret and self.webhook_secret in ("", "whsec_local_dev_secret"):
            raise WebhookSignatureError(
                "Production environment requires a non-default STRIPE_WEBHOOK_SECRET."
            )
        verify_stripe_signature(
            raw_body,
            signature_header,
            self.webhook_secret,
            tolerance_seconds=0 if skip_timestamp_check else 300,
        )
        try:
            payload = json.loads(raw_body.decode("utf-8"))
            stripe_event_id = str(payload["id"])
            event_type = str(payload["type"])
        except (UnicodeDecodeError, json.JSONDecodeError, KeyError, TypeError) as exc:
            raise InvalidRequestError(f"Malformed Stripe webhook payload: {exc}") from exc
        data_obj = payload.get("data", {}).get("object", {})
        metadata = data_obj.get("metadata", {}) or {}
        org_id = metadata.get("org_id")
        stripe_object_id = str(data_obj.get("id", stripe_event_id))

        amount_cents = int(
            data_obj.get("amount_paid")
            or data_obj.get("amount_refunded")
            or data_obj.get("amount")
            or 0
        )
        amount_nanos = cents_to_nanos(amount_cents)
        if amount_nanos <= 0:
            raise InvalidRequestError(
                f"Stripe event {stripe_event_id} has non-positive amount: {amount_cents}"
            )
        if not org_id:
            raise InvalidRequestError(f"Stripe event {stripe_event_id} missing metadata.org_id")

        linked_invoice_id = metadata.get("invoice_id")
        linked_attempt_id = metadata.get("auto_topup_attempt_id")
        clearing_acc_id = self.ledger.stripe_clearing_shard(stripe_event_id)
        lock_keys = [
            f"stripe:{stripe_event_id}",
            org_id,
            clearing_acc_id,
            SYS_REFUND_CONTRA_REVENUE,
            SYS_CHARGEBACK_LOSS,
            SYS_TAX_PAYABLE,
            org_prepaid_account(org_id),
            org_postpaid_ar_account(org_id),
            org_disputed_ar_account(org_id),
        ]
        if linked_invoice_id:
            lock_keys.append(f"invoice:state:{linked_invoice_id}")
        if event_type in (
            "invoice.paid",
            "payment_intent.succeeded",
            "payment_intent.payment_failed",
        ):
            lock_keys.append(f"auto_topup:{org_id}")

        pending_wh_ids: list[str] = []
        freeze_action: str | None = None  # "freeze" | "unfreeze"
        now = datetime.now(UTC)
        async with self.db.transaction(lock_keys=lock_keys) as session:
            existing = (
                await session.execute(
                    select(StripeEvent).where(StripeEvent.stripe_event_id == stripe_event_id)
                )
            ).scalar_one_or_none()
            if existing is not None:
                return StripeWebhookResult(event=existing, idempotent_replay=True)

            org = await session.get(Organization, org_id)
            if org is None:
                raise EntityNotFoundError(f"Organization not found for Stripe event: {org_id}")

            journal_id: str | None = None
            recorded_tax_nanos = 0
            recorded_charge_ref: str | None = None

            if event_type in ("invoice.paid", "payment_intent.succeeded"):
                # Deduplicate if an auto-topup PaymentIntent already settled via sync or prior webhook
                linked_attempt: AutoTopupAttempt | None = None
                if linked_attempt_id:
                    linked_attempt = await session.get(AutoTopupAttempt, str(linked_attempt_id))
                elif stripe_object_id.startswith("pi_"):
                    linked_attempt = (
                        await session.execute(
                            select(AutoTopupAttempt).where(
                                AutoTopupAttempt.stripe_payment_intent_id == stripe_object_id
                            )
                        )
                    ).scalar_one_or_none()
                if (
                    linked_attempt is not None
                    and linked_attempt.org_id == org_id
                    and linked_attempt.status == "SUCCEEDED"
                    and linked_attempt.journal_entry_id is not None
                ):
                    prior_ev = (
                        await session.execute(
                            select(StripeEvent).where(
                                StripeEvent.journal_entry_id == linked_attempt.journal_entry_id
                            )
                        )
                    ).scalar_one_or_none()
                    if prior_ev is not None:
                        return StripeWebhookResult(event=prior_ev, idempotent_replay=True)

                # Extract tax/VAT component if present; skip cash-basis tax booking when a linked
                # postpaid BillingInvoice ALREADY accrued tax onto postpaid_ar + sys:tax_payable.
                linked_inv: BillingInvoice | None = None
                if linked_invoice_id:
                    linked_inv = await session.get(BillingInvoice, str(linked_invoice_id))
                invoice_already_accrued_tax = (
                    linked_inv is not None
                    and linked_inv.org_id == org_id
                    and linked_inv.tax_journal_entry_id is not None
                )
                collected_tax_nanos = (
                    0
                    if invoice_already_accrued_tax
                    else self._extract_payment_tax_nanos(data_obj, metadata, amount_nanos)
                )
                if collected_tax_nanos >= amount_nanos:
                    raise InvalidRequestError(
                        f"Stripe event {stripe_event_id} tax ({collected_tax_nanos}) must be "
                        f"strictly less than gross payment ({amount_nanos})."
                    )
                recorded_tax_nanos = collected_tax_nanos
                recorded_charge_ref = str(
                    data_obj.get("charge") or data_obj.get("payment_intent") or stripe_object_id
                )

                ar_acc_id = org_postpaid_ar_account(org_id)
                prepaid_acc_id = org_prepaid_account(org_id)
                acc_ids_to_lock = [ar_acc_id, prepaid_acc_id, clearing_acc_id]
                if collected_tax_nanos > 0:
                    acc_ids_to_lock.append(SYS_TAX_PAYABLE)
                accs = await self.ledger.lock_accounts(session, acc_ids_to_lock)

                net_payment_nanos = amount_nanos - collected_tax_nanos
                ar_owed = max(0, accs[ar_acc_id].balance_nanos)
                ar_payment = min(net_payment_nanos, ar_owed)
                prepaid_topup = net_payment_nanos - ar_payment

                lines = [PostingLine(clearing_acc_id, "DEBIT", amount_nanos)]
                if collected_tax_nanos > 0:
                    lines.append(PostingLine(SYS_TAX_PAYABLE, "CREDIT", collected_tax_nanos))
                if ar_payment > 0:
                    lines.append(PostingLine(ar_acc_id, "CREDIT", ar_payment))
                if prepaid_topup > 0:
                    lines.append(PostingLine(prepaid_acc_id, "CREDIT", prepaid_topup))

                entry = await self.ledger.post_entry_in_tx(
                    session,
                    entry_type="STRIPE_PAYMENT_SETTLED",
                    description=f"Stripe {event_type} ({stripe_object_id}) for {org_id}",
                    org_id=org_id,
                    reference_id=stripe_object_id,
                    idempotency_key=f"stripe:{stripe_event_id}",
                    effective_at=now,
                    lines=lines,
                    locked_accounts=accs,
                )
                journal_id = entry.id

                if prepaid_topup > 0:
                    session.add(
                        CreditGrant(
                            id=f"cg_{uuid.uuid4().hex[:16]}",
                            org_id=org_id,
                            grant_type="PREPAID",
                            priority=10,
                            initial_nanos=prepaid_topup,
                            remaining_nanos=prepaid_topup,
                            effective_at=now,
                            expires_at=None,
                            journal_entry_id=entry.id,
                        )
                    )

                # If Stripe payment covers a finalized BillingInvoice, atomically mark it PAID
                if (
                    linked_inv is not None
                    and linked_inv.org_id == org_id
                    and linked_inv.status == "FINALIZED"
                    and amount_cents >= linked_inv.amount_due_cents
                ):
                    linked_inv.status = "PAID"
                    linked_inv.paid_at = now
                    linked_inv.stripe_invoice_id = stripe_object_id
                    linked_inv.payment_journal_entry_id = entry.id

                # If Stripe payment settles an in-flight AutoTopupAttempt, mark SUCCEEDED & release lock
                if (
                    linked_attempt is not None
                    and linked_attempt.org_id == org_id
                    and linked_attempt.status in ("PENDING", "CHARGING")
                ):
                    linked_attempt.status = "SUCCEEDED"
                    linked_attempt.stripe_payment_intent_id = stripe_object_id
                    linked_attempt.stripe_event_id = stripe_event_id
                    linked_attempt.journal_entry_id = entry.id
                    linked_attempt.completed_at = now
                    linked_attempt.updated_at = now
                    cfg = await session.get(AutoTopupConfig, org_id)
                    if cfg is not None:
                        if cfg.active_attempt_id == linked_attempt.id:
                            cfg.active_attempt_id = None
                            cfg.in_flight_lock_expires_at = None
                        cfg.last_succeeded_at = now
                        cfg.last_failure_reason = None
                        cfg.updated_at = now

            elif event_type == "payment_intent.payment_failed":
                # Declined off-session charge moves $0 in ledger, fails the attempt & releases lock
                journal_id = None
                last_err = data_obj.get("last_payment_error") or {}
                err_code = str(
                    (last_err.get("code") if isinstance(last_err, dict) else None)
                    or "payment_failed"
                )
                err_msg = str(
                    (last_err.get("message") if isinstance(last_err, dict) else None)
                    or "Stripe PaymentIntent failed"
                )[:500]

                failed_attempt: AutoTopupAttempt | None = None
                if linked_attempt_id:
                    failed_attempt = await session.get(AutoTopupAttempt, str(linked_attempt_id))
                elif stripe_object_id.startswith("pi_"):
                    failed_attempt = (
                        await session.execute(
                            select(AutoTopupAttempt).where(
                                AutoTopupAttempt.stripe_payment_intent_id == stripe_object_id
                            )
                        )
                    ).scalar_one_or_none()
                if (
                    failed_attempt is not None
                    and failed_attempt.org_id == org_id
                    and failed_attempt.status in ("PENDING", "CHARGING")
                ):
                    failed_attempt.status = "FAILED"
                    failed_attempt.stripe_payment_intent_id = stripe_object_id
                    failed_attempt.stripe_event_id = stripe_event_id
                    failed_attempt.failure_code = err_code
                    failed_attempt.failure_reason = err_msg
                    failed_attempt.completed_at = now
                    failed_attempt.updated_at = now
                    cfg = await session.get(AutoTopupConfig, org_id)
                    if cfg is not None:
                        if cfg.active_attempt_id == failed_attempt.id:
                            cfg.active_attempt_id = None
                            cfg.in_flight_lock_expires_at = None
                        cfg.last_failed_at = now
                        cfg.last_failure_reason = err_msg
                        cfg.updated_at = now

            elif event_type == "charge.refunded":
                prepaid_acc_id = org_prepaid_account(org_id)
                ar_acc_id = org_postpaid_ar_account(org_id)
                accs = await self.ledger.lock_accounts(
                    session,
                    [
                        ar_acc_id,
                        prepaid_acc_id,
                        SYS_REFUND_CONTRA_REVENUE,
                        SYS_TAX_PAYABLE,
                        clearing_acc_id,
                    ],
                )
                prepaid_grants = await self._lock_prepaid_grants(session, org_id)
                prepaid_grants_sum = sum(g.remaining_nanos for g in prepaid_grants)

                # Compute proportional tax reversal (explicit, linked-payment ratio, or tax_rate_bps)
                tax_refund_nanos, matched_charge_ref = await self._resolve_refund_tax_nanos_in_tx(
                    session,
                    org_id=org_id,
                    data_obj=data_obj,
                    metadata=metadata,
                    stripe_object_id=stripe_object_id,
                    refund_gross_nanos=amount_nanos,
                )
                available_tax_liability = max(0, accs[SYS_TAX_PAYABLE].balance_nanos)
                tax_refund_nanos = min(tax_refund_nanos, amount_nanos, available_tax_liability)
                recorded_tax_nanos = tax_refund_nanos
                recorded_charge_ref = matched_charge_ref
                net_refund_nanos = amount_nanos - tax_refund_nanos

                # Only reverse up to unheld PREPAID balance backed by actual PREPAID grants
                refundable_from_prepaid = min(
                    net_refund_nanos,
                    max(0, accs[prepaid_acc_id].balance_nanos),
                    prepaid_grants_sum,
                )
                remainder = net_refund_nanos - refundable_from_prepaid

                # Any remainder up to actual recognized org usage books to contra-revenue;
                # anything still uncovered (e.g., locked in active holds) books to customer AR.
                refundable_usage = (
                    await self._org_refundable_usage_nanos(session, org_id) if remainder > 0 else 0
                )
                from_contra_revenue = min(remainder, refundable_usage)
                to_customer_ar = remainder - from_contra_revenue

                lines = [PostingLine(clearing_acc_id, "CREDIT", amount_nanos)]
                if tax_refund_nanos > 0:
                    lines.append(PostingLine(SYS_TAX_PAYABLE, "DEBIT", tax_refund_nanos))
                if refundable_from_prepaid > 0:
                    lines.append(PostingLine(prepaid_acc_id, "DEBIT", refundable_from_prepaid))
                if from_contra_revenue > 0:
                    lines.append(
                        PostingLine(SYS_REFUND_CONTRA_REVENUE, "DEBIT", from_contra_revenue)
                    )
                if to_customer_ar > 0:
                    lines.append(PostingLine(ar_acc_id, "DEBIT", to_customer_ar))

                entry = await self.ledger.post_entry_in_tx(
                    session,
                    entry_type="STRIPE_REFUND",
                    description=f"Stripe refund ({stripe_object_id}) for {org_id}",
                    org_id=org_id,
                    reference_id=stripe_object_id,
                    idempotency_key=f"stripe:{stripe_event_id}",
                    effective_at=now,
                    lines=lines,
                    locked_accounts=accs,
                )
                journal_id = entry.id

                if refundable_from_prepaid > 0:
                    self._cut_grants(prepaid_grants, refundable_from_prepaid)

            elif event_type == "charge.dispute.created":
                entry = await self.ledger.post_entry_in_tx(
                    session,
                    entry_type="STRIPE_DISPUTE_OPENED",
                    description=f"Stripe dispute opened ({stripe_object_id}) for {org_id}",
                    org_id=org_id,
                    reference_id=stripe_object_id,
                    idempotency_key=f"stripe:{stripe_event_id}",
                    effective_at=now,
                    lines=[
                        PostingLine(org_disputed_ar_account(org_id), "DEBIT", amount_nanos),
                        PostingLine(clearing_acc_id, "CREDIT", amount_nanos),
                    ],
                )
                journal_id = entry.id
                if metadata.get("auto_freeze", "true").lower() == "true":
                    was_frozen = org.is_frozen
                    org.is_frozen = True
                    freeze_action = "freeze"
                    if not was_frozen and self.webhooks is not None:
                        pending_wh_ids.extend(
                            await self.webhooks.enqueue_event_in_tx(
                                session,
                                event_type=EVENT_ORG_FROZEN,
                                org_id=org_id,
                                dedupe_key=f"org_frozen:{org_id}:stripe:{stripe_event_id}",
                                occurred_at=now,
                                data={
                                    "org_id": org_id,
                                    "reason": "stripe_dispute_created",
                                    "stripe_event_id": stripe_event_id,
                                    "stripe_object_id": stripe_object_id,
                                    "disputed_amount_nanos": amount_nanos,
                                    "disputed_amount_usd": nanos_to_usd_str(amount_nanos),
                                },
                            )
                        )

            elif event_type == "charge.dispute.won":
                entry = await self.ledger.post_entry_in_tx(
                    session,
                    entry_type="STRIPE_DISPUTE_WON",
                    description=f"Stripe dispute won ({stripe_object_id}) for {org_id}",
                    org_id=org_id,
                    reference_id=stripe_object_id,
                    idempotency_key=f"stripe:{stripe_event_id}",
                    effective_at=now,
                    lines=[
                        PostingLine(clearing_acc_id, "DEBIT", amount_nanos),
                        PostingLine(org_disputed_ar_account(org_id), "CREDIT", amount_nanos),
                    ],
                )
                journal_id = entry.id
                org.is_frozen = False
                freeze_action = "unfreeze"

            elif event_type == "charge.dispute.lost":
                disputed_acc_id = org_disputed_ar_account(org_id)
                prepaid_acc_id = org_prepaid_account(org_id)
                accs = await self.ledger.lock_accounts(
                    session, [disputed_acc_id, prepaid_acc_id, SYS_CHARGEBACK_LOSS]
                )
                prepaid_grants = await self._lock_prepaid_grants(session, org_id)
                prepaid_grants_sum = sum(g.remaining_nanos for g in prepaid_grants)

                # Claw back any remaining unspent PREPAID credits first so deferred revenue
                # isn't overstated and chargeback_loss reflects true unrecovered consumption.
                clawback_prepaid = min(
                    amount_nanos,
                    max(0, accs[prepaid_acc_id].balance_nanos),
                    prepaid_grants_sum,
                )
                net_loss = amount_nanos - clawback_prepaid

                lines = [PostingLine(disputed_acc_id, "CREDIT", amount_nanos)]
                if clawback_prepaid > 0:
                    lines.append(PostingLine(prepaid_acc_id, "DEBIT", clawback_prepaid))
                if net_loss > 0:
                    lines.append(PostingLine(SYS_CHARGEBACK_LOSS, "DEBIT", net_loss))

                entry = await self.ledger.post_entry_in_tx(
                    session,
                    entry_type="STRIPE_DISPUTE_LOST",
                    description=f"Stripe dispute lost / chargeback ({stripe_object_id}) for {org_id}",
                    org_id=org_id,
                    reference_id=stripe_object_id,
                    idempotency_key=f"stripe:{stripe_event_id}",
                    effective_at=now,
                    lines=lines,
                    locked_accounts=accs,
                )
                journal_id = entry.id
                if clawback_prepaid > 0:
                    self._cut_grants(prepaid_grants, clawback_prepaid)
            else:
                raise InvalidRequestError(f"Unsupported Stripe event type: {event_type}")

            rec = StripeEvent(
                id=f"se_{uuid.uuid4().hex[:16]}",
                stripe_event_id=stripe_event_id,
                event_type=event_type,
                org_id=org_id,
                amount_nanos=amount_nanos,
                tax_nanos=recorded_tax_nanos,
                stripe_object_id=stripe_object_id,
                stripe_charge_id=recorded_charge_ref,
                status="PROCESSED",
                journal_entry_id=journal_id,
                raw_payload=raw_body.decode("utf-8"),
            )
            session.add(rec)
            await session.flush()

        if self.admission is not None:
            if freeze_action == "freeze":
                await self.admission.revoke_org_leases(
                    org_id,
                    reason=f"stripe_dispute_created:{stripe_event_id}",
                    mark_frozen=True,
                )
            elif freeze_action == "unfreeze":
                await self.admission.unfreeze_org(org_id)

        if pending_wh_ids and self.webhooks is not None:
            await self.webhooks.deliver_by_ids(pending_wh_ids, now=now)
        return StripeWebhookResult(event=rec, idempotent_replay=False)
