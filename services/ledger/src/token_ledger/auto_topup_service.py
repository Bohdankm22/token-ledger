"""Automated prepaid low-balance auto-topup engine with cooldown locks & pluggable Stripe charging.

Architecture & safety guarantees:
- **Exact Integer Nanodollars:** `auto_topup_threshold_nanos`, `auto_topup_amount_nanos`, and
  `monthly_topup_cap_nanos` are exact 64-bit integer nanodollars; top-up amounts align strictly to
  whole USD cents (`NANO_PER_CENT`) so Stripe PaymentIntent charges match ledger postings with zero
  sub-cent rounding drift.
- **Two-Phase Unlocked Execution:**
  1. Phase 1 acquires an ACID DB lock (`auto_topup:<org_id>`) to check frozen status, available
     prepaid headroom, in-flight lock lease, cooldown timer, and calendar-UTC monthly top-up cap,
     persisting a `PENDING` `AutoTopupAttempt` and setting `active_attempt_id` + lease expiry.
  2. Phase 2 invokes the pluggable `AutoTopupCharger` (e.g. `StripePaymentIntentCharger` with
     `Idempotency-Key: <attempt.idempotency_key>`) **strictly outside** all database locks.
  3. Phase 3 records `CHARGING` / `FAILED` (without clobbering terminal states if a Stripe webhook
     raced ahead) or triggers unified `StripeService` settlement for synchronous adapters.
- **Frozen-Org & Concurrency Storm Protection:** Chargeback-frozen orgs are never auto-charged, and
  50+ concurrent holds/usage events crossing the threshold trigger at most ONE charge attempt.
"""

from __future__ import annotations

import json
import logging
import uuid
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Literal, Protocol

import httpx
from sqlalchemy import func, select

from token_ledger.db import Database
from token_ledger.errors import EntityNotFoundError, InvalidRequestError
from token_ledger.ledger_service import org_postpaid_ar_account, org_prepaid_account
from token_ledger.models import (
    AutoTopupAttempt,
    AutoTopupConfig,
    LedgerAccount,
    Organization,
)
from token_ledger.money import NANO_PER_CENT, nanos_to_usd_str
from token_ledger.stripe_service import StripeService, sign_stripe_payload

logger = logging.getLogger(__name__)


def _utcnow() -> datetime:
    return datetime.now(UTC)


def _norm(dt: datetime | None) -> datetime:
    if dt is None:
        return _utcnow()
    if dt.tzinfo is None:
        return dt.replace(tzinfo=UTC)
    return dt.astimezone(UTC)


def _utc_month_bounds(ts: datetime) -> tuple[datetime, datetime]:
    norm_ts = _norm(ts)
    start = norm_ts.replace(day=1, hour=0, minute=0, second=0, microsecond=0)
    if start.month == 12:
        end = start.replace(year=start.year + 1, month=1)
    else:
        end = start.replace(month=start.month + 1)
    return start, end


@dataclass(frozen=True)
class AutoTopupChargeRequest:
    attempt_id: str
    idempotency_key: str
    org_id: str
    amount_cents: int
    amount_nanos: int
    currency: str
    stripe_customer_id: str | None
    stripe_payment_method_id: str | None
    metadata: dict[str, str]


@dataclass(frozen=True)
class AutoTopupChargeResult:
    status: Literal["processing", "succeeded", "failed"]
    stripe_payment_intent_id: str | None = None
    stripe_event_id: str | None = None
    failure_code: str | None = None
    failure_reason: str | None = None
    settle_via_webhook: bool = True


class AutoTopupCharger(Protocol):
    """Pluggable off-session payment charger invoked outside ledger DB locks."""

    async def charge(self, req: AutoTopupChargeRequest) -> AutoTopupChargeResult: ...


class DeferredWebhookCharger:
    """Default charger when no Stripe secret key is configured: enters CHARGING awaiting webhook."""

    async def charge(self, req: AutoTopupChargeRequest) -> AutoTopupChargeResult:
        return AutoTopupChargeResult(
            status="processing",
            stripe_payment_intent_id=f"pi_auto_{req.attempt_id}",
            settle_via_webhook=True,
        )


class StripePaymentIntentCharger:
    """Production Stripe PaymentIntents API adapter (`POST /v1/payment_intents`, off-session)."""

    def __init__(
        self,
        *,
        secret_key: str,
        api_base_url: str = "https://api.stripe.com",
        timeout_seconds: float = 15.0,
        settle_via_webhook: bool = True,
        http_client: httpx.AsyncClient | None = None,
    ) -> None:
        self.secret_key = secret_key
        self.api_base_url = api_base_url.rstrip("/")
        self.timeout_seconds = timeout_seconds
        self.settle_via_webhook = settle_via_webhook
        self._http_client = http_client

    async def charge(self, req: AutoTopupChargeRequest) -> AutoTopupChargeResult:
        if not req.stripe_customer_id or not req.stripe_payment_method_id:
            return AutoTopupChargeResult(
                status="failed",
                failure_code="missing_payment_method",
                failure_reason=(
                    "Auto-topup requires both stripe_customer_id and stripe_payment_method_id."
                ),
            )

        form_data: dict[str, str] = {
            "amount": str(req.amount_cents),
            "currency": req.currency,
            "customer": req.stripe_customer_id,
            "payment_method": req.stripe_payment_method_id,
            "confirm": "true",
            "off_session": "true",
            "description": f"TokenLedger auto-topup for {req.org_id} ({req.attempt_id})",
        }
        for k, v in req.metadata.items():
            form_data[f"metadata[{k}]"] = v

        headers = {
            "Authorization": f"Bearer {self.secret_key}",
            "Idempotency-Key": req.idempotency_key,
        }
        url = f"{self.api_base_url}/v1/payment_intents"

        try:
            if self._http_client is not None:
                resp = await self._http_client.post(url, data=form_data, headers=headers)
            else:
                async with httpx.AsyncClient(timeout=self.timeout_seconds) as client:
                    resp = await client.post(url, data=form_data, headers=headers)
        except httpx.HTTPError as exc:
            return AutoTopupChargeResult(
                status="failed",
                failure_code="stripe_network_error",
                failure_reason=str(exc)[:500],
            )

        try:
            payload = resp.json()
        except ValueError:
            payload = {}

        if resp.status_code >= 400:
            err = payload.get("error", {}) if isinstance(payload, dict) else {}
            pi_obj = err.get("payment_intent", {}) if isinstance(err, dict) else {}
            return AutoTopupChargeResult(
                status="failed",
                stripe_payment_intent_id=(
                    str(pi_obj["id"]) if isinstance(pi_obj, dict) and pi_obj.get("id") else None
                ),
                failure_code=str(err.get("code") or f"stripe_http_{resp.status_code}"),
                failure_reason=str(err.get("message") or resp.text or "Stripe charge rejected")[
                    :500
                ],
            )

        pi_id = str(payload.get("id") or f"pi_auto_{req.attempt_id}")
        pi_status = str(payload.get("status") or "processing")
        if pi_status == "succeeded":
            return AutoTopupChargeResult(
                status="succeeded",
                stripe_payment_intent_id=pi_id,
                settle_via_webhook=self.settle_via_webhook,
            )
        if pi_status in ("processing", "requires_capture"):
            return AutoTopupChargeResult(
                status="processing",
                stripe_payment_intent_id=pi_id,
                settle_via_webhook=True,
            )
        return AutoTopupChargeResult(
            status="failed",
            stripe_payment_intent_id=pi_id,
            failure_code=f"stripe_status_{pi_status}",
            failure_reason=f"Stripe PaymentIntent ended in non-off-session status '{pi_status}'.",
        )


@dataclass(frozen=True)
class AutoTopupDecision:
    triggered: bool
    skip_reason: str | None = None
    attempt: AutoTopupAttempt | None = None
    available_balance_nanos: int = 0
    threshold_nanos: int = 0


def serialize_auto_topup_config(
    cfg: AutoTopupConfig,
    *,
    available_prepaid_nanos: int | None = None,
    monthly_used_nanos: int | None = None,
    cooldown_remaining_seconds: int | None = None,
) -> dict[str, object]:
    out: dict[str, object] = {
        "org_id": cfg.org_id,
        "is_enabled": cfg.is_enabled,
        "auto_topup_threshold_nanos": cfg.auto_topup_threshold_nanos,
        "auto_topup_threshold_nanos_str": str(cfg.auto_topup_threshold_nanos),
        "auto_topup_threshold_usd": nanos_to_usd_str(cfg.auto_topup_threshold_nanos),
        "auto_topup_amount_nanos": cfg.auto_topup_amount_nanos,
        "auto_topup_amount_nanos_str": str(cfg.auto_topup_amount_nanos),
        "auto_topup_amount_usd": nanos_to_usd_str(cfg.auto_topup_amount_nanos),
        "monthly_topup_cap_nanos": cfg.monthly_topup_cap_nanos,
        "monthly_topup_cap_nanos_str": str(cfg.monthly_topup_cap_nanos),
        "monthly_topup_cap_usd": nanos_to_usd_str(cfg.monthly_topup_cap_nanos),
        "cooldown_seconds": cfg.cooldown_seconds,
        "currency": cfg.currency,
        "stripe_customer_id": cfg.stripe_customer_id,
        "stripe_payment_method_id": cfg.stripe_payment_method_id,
        "active_attempt_id": cfg.active_attempt_id,
        "is_in_flight": cfg.active_attempt_id is not None,
        "in_flight_lock_expires_at": (
            _norm(cfg.in_flight_lock_expires_at).isoformat()
            if cfg.in_flight_lock_expires_at
            else None
        ),
        "last_triggered_at": (
            _norm(cfg.last_triggered_at).isoformat() if cfg.last_triggered_at else None
        ),
        "last_succeeded_at": (
            _norm(cfg.last_succeeded_at).isoformat() if cfg.last_succeeded_at else None
        ),
        "last_failed_at": _norm(cfg.last_failed_at).isoformat() if cfg.last_failed_at else None,
        "last_failure_reason": cfg.last_failure_reason,
        "created_at": _norm(cfg.created_at).isoformat(),
        "updated_at": _norm(cfg.updated_at).isoformat(),
    }
    if available_prepaid_nanos is not None:
        out["available_prepaid_nanos"] = available_prepaid_nanos
        out["available_prepaid_nanos_str"] = str(available_prepaid_nanos)
        out["available_prepaid_usd"] = nanos_to_usd_str(available_prepaid_nanos)
    if monthly_used_nanos is not None:
        out["monthly_used_nanos"] = monthly_used_nanos
        out["monthly_used_nanos_str"] = str(monthly_used_nanos)
        out["monthly_used_usd"] = nanos_to_usd_str(monthly_used_nanos)
        if cfg.monthly_topup_cap_nanos > 0:
            rem = max(0, cfg.monthly_topup_cap_nanos - monthly_used_nanos)
            out["monthly_remaining_cap_nanos"] = rem
            out["monthly_remaining_cap_usd"] = nanos_to_usd_str(rem)
        else:
            out["monthly_remaining_cap_nanos"] = None
            out["monthly_remaining_cap_usd"] = None
    if cooldown_remaining_seconds is not None:
        out["cooldown_remaining_seconds"] = cooldown_remaining_seconds
    return out


def serialize_auto_topup_attempt(att: AutoTopupAttempt) -> dict[str, object]:
    return {
        "attempt_id": att.id,
        "idempotency_key": att.idempotency_key,
        "org_id": att.org_id,
        "trigger_source": att.trigger_source,
        "trigger_reference_id": att.trigger_reference_id,
        "available_balance_nanos": att.available_balance_nanos,
        "available_balance_usd": nanos_to_usd_str(att.available_balance_nanos),
        "threshold_nanos": att.threshold_nanos,
        "threshold_usd": nanos_to_usd_str(att.threshold_nanos),
        "requested_amount_nanos": att.requested_amount_nanos,
        "requested_amount_nanos_str": str(att.requested_amount_nanos),
        "requested_amount_usd": nanos_to_usd_str(att.requested_amount_nanos),
        "requested_amount_cents": att.requested_amount_cents,
        "currency": att.currency,
        "status": att.status,
        "stripe_payment_intent_id": att.stripe_payment_intent_id,
        "stripe_event_id": att.stripe_event_id,
        "journal_entry_id": att.journal_entry_id,
        "failure_code": att.failure_code,
        "failure_reason": att.failure_reason,
        "created_at": _norm(att.created_at).isoformat(),
        "updated_at": _norm(att.updated_at).isoformat(),
        "completed_at": _norm(att.completed_at).isoformat() if att.completed_at else None,
    }


class AutoTopupService:
    """Manages per-org low-balance auto-topup configuration, cooldown locks & charging."""

    def __init__(
        self,
        db: Database,
        stripe: StripeService,
        *,
        charger: AutoTopupCharger | None = None,
        in_flight_ttl_seconds: int = 600,
    ) -> None:
        self.db = db
        self.stripe = stripe
        self.charger: AutoTopupCharger = charger or DeferredWebhookCharger()
        self.in_flight_ttl_seconds = in_flight_ttl_seconds

    def set_charger(self, charger: AutoTopupCharger) -> None:
        self.charger = charger

    async def configure_org(
        self,
        *,
        org_id: str,
        auto_topup_threshold_nanos: int,
        auto_topup_amount_nanos: int,
        monthly_topup_cap_nanos: int = 0,
        cooldown_seconds: int = 300,
        is_enabled: bool = True,
        stripe_customer_id: str | None = None,
        stripe_payment_method_id: str | None = None,
        currency: str = "usd",
        now: datetime | None = None,
    ) -> AutoTopupConfig:
        if auto_topup_threshold_nanos < 0:
            raise InvalidRequestError("auto_topup_threshold_nanos cannot be negative.")
        if auto_topup_amount_nanos < 0:
            raise InvalidRequestError("auto_topup_amount_nanos cannot be negative.")
        if monthly_topup_cap_nanos < 0:
            raise InvalidRequestError("monthly_topup_cap_nanos cannot be negative.")
        if cooldown_seconds < 0:
            raise InvalidRequestError("cooldown_seconds cannot be negative.")

        norm_currency = currency.strip().lower()
        if norm_currency != "usd":
            raise InvalidRequestError(f"Unsupported currency '{currency}'; expected 'usd'.")

        if is_enabled:
            if auto_topup_amount_nanos < NANO_PER_CENT:
                raise InvalidRequestError(
                    "auto_topup_amount_nanos must be at least $0.01 (10,000,000 nanos) when enabled."
                )
            if auto_topup_amount_nanos % NANO_PER_CENT != 0:
                raise InvalidRequestError(
                    "auto_topup_amount_nanos must be a whole-cent USD amount (multiple of 10,000,000 nanos)."
                )
            if monthly_topup_cap_nanos > 0 and monthly_topup_cap_nanos < NANO_PER_CENT:
                raise InvalidRequestError(
                    "monthly_topup_cap_nanos must be 0 (uncapped) or at least $0.01."
                )

        ts = _norm(now)
        async with self.db.transaction(lock_keys=[f"auto_topup:{org_id}", org_id]) as session:
            org = await session.get(Organization, org_id)
            if org is None:
                raise EntityNotFoundError(f"Organization not found: {org_id}")

            cfg = await session.get(AutoTopupConfig, org_id)
            if cfg is None:
                cfg = AutoTopupConfig(
                    org_id=org_id,
                    is_enabled=is_enabled,
                    auto_topup_threshold_nanos=auto_topup_threshold_nanos,
                    auto_topup_amount_nanos=auto_topup_amount_nanos,
                    monthly_topup_cap_nanos=monthly_topup_cap_nanos,
                    cooldown_seconds=cooldown_seconds,
                    currency=norm_currency,
                    stripe_customer_id=stripe_customer_id,
                    stripe_payment_method_id=stripe_payment_method_id,
                    created_at=ts,
                    updated_at=ts,
                )
                session.add(cfg)
            else:
                cfg.is_enabled = is_enabled
                cfg.auto_topup_threshold_nanos = auto_topup_threshold_nanos
                cfg.auto_topup_amount_nanos = auto_topup_amount_nanos
                cfg.monthly_topup_cap_nanos = monthly_topup_cap_nanos
                cfg.cooldown_seconds = cooldown_seconds
                cfg.currency = norm_currency
                if stripe_customer_id is not None:
                    cfg.stripe_customer_id = stripe_customer_id
                if stripe_payment_method_id is not None:
                    cfg.stripe_payment_method_id = stripe_payment_method_id
                cfg.updated_at = ts
            await session.flush()
            return cfg

    async def get_config(self, org_id: str) -> AutoTopupConfig | None:
        async with self.db.session_factory() as session:
            return await session.get(AutoTopupConfig, org_id)

    async def get_status(
        self,
        org_id: str,
        *,
        as_of: datetime | None = None,
    ) -> dict[str, object]:
        ts = _norm(as_of)
        month_start, month_end = _utc_month_bounds(ts)
        async with self.db.session_factory() as session:
            org = await session.get(Organization, org_id)
            if org is None:
                raise EntityNotFoundError(f"Organization not found: {org_id}")
            cfg = await session.get(AutoTopupConfig, org_id)
            prepaid_acc = await session.get(LedgerAccount, org_prepaid_account(org_id))
            postpaid_acc = await session.get(LedgerAccount, org_postpaid_ar_account(org_id))
            prepaid_bal = prepaid_acc.balance_nanos if prepaid_acc else 0
            postpaid_ar = postpaid_acc.balance_nanos if postpaid_acc else 0
            ar_deficit = max(0, postpaid_ar - org.postpaid_credit_limit_nanos)
            avail_prepaid = max(0, prepaid_bal - ar_deficit)

            used_month = int(
                (
                    await session.execute(
                        select(
                            func.coalesce(func.sum(AutoTopupAttempt.requested_amount_nanos), 0)
                        ).where(
                            AutoTopupAttempt.org_id == org_id,
                            AutoTopupAttempt.created_at >= month_start,
                            AutoTopupAttempt.created_at < month_end,
                            AutoTopupAttempt.status.in_(("PENDING", "CHARGING", "SUCCEEDED")),
                        )
                    )
                ).scalar_one()
                or 0
            )
            if cfg is None:
                return {
                    "org_id": org_id,
                    "configured": False,
                    "is_enabled": False,
                    "available_prepaid_nanos": avail_prepaid,
                    "available_prepaid_nanos_str": str(avail_prepaid),
                    "available_prepaid_usd": nanos_to_usd_str(avail_prepaid),
                    "monthly_used_nanos": used_month,
                    "monthly_used_usd": nanos_to_usd_str(used_month),
                }

            cooldown_rem = 0
            if cfg.cooldown_seconds > 0 and cfg.last_triggered_at is not None:
                elapsed = (ts - _norm(cfg.last_triggered_at)).total_seconds()
                if elapsed < cfg.cooldown_seconds:
                    cooldown_rem = max(0, int(cfg.cooldown_seconds - elapsed))

            data = serialize_auto_topup_config(
                cfg,
                available_prepaid_nanos=avail_prepaid,
                monthly_used_nanos=used_month,
                cooldown_remaining_seconds=cooldown_rem,
            )
            data["configured"] = True
            return data

    async def list_attempts(
        self,
        *,
        org_id: str | None = None,
        status: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> list[AutoTopupAttempt]:
        async with self.db.session_factory() as session:
            stmt = (
                select(AutoTopupAttempt)
                .order_by(AutoTopupAttempt.created_at.desc())
                .limit(limit)
                .offset(offset)
            )
            if org_id is not None:
                stmt = stmt.where(AutoTopupAttempt.org_id == org_id)
            if status is not None:
                stmt = stmt.where(AutoTopupAttempt.status == status)
            return list((await session.execute(stmt)).scalars().all())

    async def release_in_flight_lock(
        self,
        org_id: str,
        *,
        reason: str = "admin_released",
        now: datetime | None = None,
    ) -> AutoTopupConfig:
        ts = _norm(now)
        async with self.db.transaction(lock_keys=[f"auto_topup:{org_id}", org_id]) as session:
            cfg = await session.get(AutoTopupConfig, org_id)
            if cfg is None:
                raise EntityNotFoundError(f"Auto-topup config not found for org: {org_id}")
            if cfg.active_attempt_id is not None:
                att = await session.get(AutoTopupAttempt, cfg.active_attempt_id)
                if att is not None and att.status in ("PENDING", "CHARGING"):
                    att.status = "CANCELED"
                    att.failure_code = "lock_released"
                    att.failure_reason = reason
                    att.completed_at = ts
                    att.updated_at = ts
            cfg.active_attempt_id = None
            cfg.in_flight_lock_expires_at = None
            cfg.updated_at = ts
            await session.flush()
            return cfg

    async def maybe_trigger(
        self,
        *,
        org_id: str,
        trigger_source: str,
        trigger_reference_id: str | None = None,
        now: datetime | None = None,
    ) -> AutoTopupDecision:
        """Evaluate balance, locks, cooldown & monthly cap; charge unlocked if eligible."""
        # Fast lock-free short-circuit for orgs without an enabled auto-topup rule
        async with self.db.session_factory() as peek_session:
            peek_enabled = (
                await peek_session.execute(
                    select(AutoTopupConfig.is_enabled).where(AutoTopupConfig.org_id == org_id)
                )
            ).scalar_one_or_none()
            if not peek_enabled:
                return AutoTopupDecision(triggered=False, skip_reason="disabled")

        ts = _norm(now)
        month_start, month_end = _utc_month_bounds(ts)
        prepaid_acc_id = org_prepaid_account(org_id)
        postpaid_acc_id = org_postpaid_ar_account(org_id)

        # --- Phase 1: ACID admission & in-flight cooldown lock acquisition ---
        charge_req: AutoTopupChargeRequest | None = None
        attempt_id: str | None = None
        avail_prepaid = 0
        threshold_nanos = 0

        async with self.db.transaction(
            lock_keys=[f"auto_topup:{org_id}", org_id, prepaid_acc_id, postpaid_acc_id]
        ) as session:
            cfg = await session.get(AutoTopupConfig, org_id)
            if cfg is None or not cfg.is_enabled:
                return AutoTopupDecision(triggered=False, skip_reason="disabled")

            org = await session.get(Organization, org_id)
            if org is None:
                return AutoTopupDecision(triggered=False, skip_reason="org_not_found")
            if org.is_frozen:
                return AutoTopupDecision(triggered=False, skip_reason="org_frozen")

            threshold_nanos = cfg.auto_topup_threshold_nanos
            prepaid_acc = await session.get(LedgerAccount, prepaid_acc_id)
            postpaid_acc = await session.get(LedgerAccount, postpaid_acc_id)
            prepaid_bal = prepaid_acc.balance_nanos if prepaid_acc else 0
            postpaid_ar = postpaid_acc.balance_nanos if postpaid_acc else 0
            ar_deficit = max(0, postpaid_ar - org.postpaid_credit_limit_nanos)
            avail_prepaid = max(0, prepaid_bal - ar_deficit)

            if avail_prepaid > threshold_nanos:
                return AutoTopupDecision(
                    triggered=False,
                    skip_reason="above_threshold",
                    available_balance_nanos=avail_prepaid,
                    threshold_nanos=threshold_nanos,
                )

            # In-flight lock check (prevents concurrent double-charge storms)
            if cfg.active_attempt_id is not None:
                active_att = await session.get(AutoTopupAttempt, cfg.active_attempt_id)
                if active_att is not None and active_att.status in ("PENDING", "CHARGING"):
                    lock_exp = (
                        _norm(cfg.in_flight_lock_expires_at)
                        if cfg.in_flight_lock_expires_at is not None
                        else None
                    )
                    if lock_exp is None or lock_exp > ts:
                        return AutoTopupDecision(
                            triggered=False,
                            skip_reason="in_flight_locked",
                            attempt=active_att,
                            available_balance_nanos=avail_prepaid,
                            threshold_nanos=threshold_nanos,
                        )
                    # Lease expired: expire the stale lock so recovery can proceed
                    active_att.status = "FAILED"
                    active_att.failure_code = "in_flight_lock_expired"
                    active_att.failure_reason = (
                        "In-flight auto-topup lock expired before settlement."
                    )
                    active_att.completed_at = ts
                    active_att.updated_at = ts
                cfg.active_attempt_id = None
                cfg.in_flight_lock_expires_at = None

            # Cooldown lock check
            if cfg.cooldown_seconds > 0 and cfg.last_triggered_at is not None:
                elapsed = (ts - _norm(cfg.last_triggered_at)).total_seconds()
                if elapsed < cfg.cooldown_seconds:
                    return AutoTopupDecision(
                        triggered=False,
                        skip_reason="cooldown_active",
                        available_balance_nanos=avail_prepaid,
                        threshold_nanos=threshold_nanos,
                    )

            # Calendar UTC monthly top-up cap check
            charge_nanos = (cfg.auto_topup_amount_nanos // NANO_PER_CENT) * NANO_PER_CENT
            if cfg.monthly_topup_cap_nanos > 0:
                used_this_month = int(
                    (
                        await session.execute(
                            select(
                                func.coalesce(func.sum(AutoTopupAttempt.requested_amount_nanos), 0)
                            ).where(
                                AutoTopupAttempt.org_id == org_id,
                                AutoTopupAttempt.created_at >= month_start,
                                AutoTopupAttempt.created_at < month_end,
                                AutoTopupAttempt.status.in_(("PENDING", "CHARGING", "SUCCEEDED")),
                            )
                        )
                    ).scalar_one()
                    or 0
                )
                remaining_cap = max(0, cfg.monthly_topup_cap_nanos - used_this_month)
                charge_nanos = (min(charge_nanos, remaining_cap) // NANO_PER_CENT) * NANO_PER_CENT
                if charge_nanos < NANO_PER_CENT:
                    return AutoTopupDecision(
                        triggered=False,
                        skip_reason="monthly_cap_exceeded",
                        available_balance_nanos=avail_prepaid,
                        threshold_nanos=threshold_nanos,
                    )

            if charge_nanos < NANO_PER_CENT:
                return AutoTopupDecision(
                    triggered=False,
                    skip_reason="invalid_amount",
                    available_balance_nanos=avail_prepaid,
                    threshold_nanos=threshold_nanos,
                )

            charge_cents = charge_nanos // NANO_PER_CENT
            attempt_id = f"atu_{uuid.uuid4().hex[:16]}"
            idem_key = f"autotopup:{org_id}:{attempt_id}"

            attempt = AutoTopupAttempt(
                id=attempt_id,
                idempotency_key=idem_key,
                org_id=org_id,
                trigger_source=trigger_source,
                trigger_reference_id=trigger_reference_id,
                available_balance_nanos=avail_prepaid,
                threshold_nanos=threshold_nanos,
                requested_amount_nanos=charge_nanos,
                requested_amount_cents=charge_cents,
                currency=cfg.currency,
                status="PENDING",
                created_at=ts,
                updated_at=ts,
            )
            session.add(attempt)
            cfg.active_attempt_id = attempt_id
            cfg.in_flight_lock_expires_at = ts + timedelta(
                seconds=max(self.in_flight_ttl_seconds, cfg.cooldown_seconds)
            )
            cfg.last_triggered_at = ts
            cfg.updated_at = ts
            await session.flush()

            charge_req = AutoTopupChargeRequest(
                attempt_id=attempt_id,
                idempotency_key=idem_key,
                org_id=org_id,
                amount_cents=charge_cents,
                amount_nanos=charge_nanos,
                currency=cfg.currency,
                stripe_customer_id=cfg.stripe_customer_id,
                stripe_payment_method_id=cfg.stripe_payment_method_id,
                metadata={
                    "org_id": org_id,
                    "auto_topup_attempt_id": attempt_id,
                    "auto_topup_idempotency_key": idem_key,
                    "trigger_source": trigger_source,
                },
            )

        # --- Phase 2: Execute external Stripe charge strictly OUTSIDE DB locks ---
        assert charge_req is not None and attempt_id is not None
        try:
            charge_res = await self.charger.charge(charge_req)
        except Exception as exc:  # noqa: BLE001
            logger.exception("Auto-topup charger failed for org=%s attempt=%s", org_id, attempt_id)
            charge_res = AutoTopupChargeResult(
                status="failed",
                failure_code="charger_exception",
                failure_reason=str(exc)[:500],
            )

        # --- Phase 3: Persist attempt state or drive unified StripeService settlement ---
        if charge_res.status == "failed":
            async with self.db.transaction(lock_keys=[f"auto_topup:{org_id}"]) as session:
                att = await session.get(AutoTopupAttempt, attempt_id)
                cfg = await session.get(AutoTopupConfig, org_id)
                if att is not None and att.status not in ("SUCCEEDED", "FAILED", "CANCELED"):
                    att.status = "FAILED"
                    if charge_res.stripe_payment_intent_id is not None:
                        att.stripe_payment_intent_id = charge_res.stripe_payment_intent_id
                    att.failure_code = charge_res.failure_code or "charge_failed"
                    att.failure_reason = charge_res.failure_reason or "Auto-topup charge failed"
                    att.completed_at = ts
                    att.updated_at = ts
                if cfg is not None:
                    if cfg.active_attempt_id == attempt_id:
                        cfg.active_attempt_id = None
                        cfg.in_flight_lock_expires_at = None
                    cfg.last_failed_at = ts
                    cfg.last_failure_reason = (
                        charge_res.failure_reason or charge_res.failure_code or "charge_failed"
                    )
                    cfg.updated_at = ts
                await session.flush()
                return AutoTopupDecision(
                    triggered=True,
                    attempt=att,
                    available_balance_nanos=avail_prepaid,
                    threshold_nanos=threshold_nanos,
                )

        pi_id = charge_res.stripe_payment_intent_id or f"pi_auto_{attempt_id}"
        async with self.db.transaction(lock_keys=[f"auto_topup:{org_id}"]) as session:
            att = await session.get(AutoTopupAttempt, attempt_id)
            if att is not None and att.status == "PENDING":
                att.status = "CHARGING"
                att.stripe_payment_intent_id = pi_id
                att.updated_at = ts
                await session.flush()

        if charge_res.status == "succeeded" and not charge_res.settle_via_webhook:
            # Synchronous settlement path: route through the exact same idempotent StripeService
            # double-entry clearing + PREPAID grant pipeline so zero code is duplicated.
            synth_event_id = charge_res.stripe_event_id or f"evt_atu_{attempt_id}"
            raw_payload = json.dumps(
                {
                    "id": synth_event_id,
                    "type": "payment_intent.succeeded",
                    "data": {
                        "object": {
                            "id": pi_id,
                            "amount": charge_req.amount_cents,
                            "metadata": {
                                "org_id": org_id,
                                "auto_topup_attempt_id": attempt_id,
                            },
                        }
                    },
                }
            ).encode("utf-8")
            sig = sign_stripe_payload(raw_payload, self.stripe.webhook_secret)
            await self.stripe.process_webhook(
                raw_body=raw_payload,
                signature_header=sig,
                skip_timestamp_check=True,
            )

        async with self.db.session_factory() as session:
            final_att = await session.get(AutoTopupAttempt, attempt_id)
        return AutoTopupDecision(
            triggered=True,
            attempt=final_att,
            available_balance_nanos=avail_prepaid,
            threshold_nanos=threshold_nanos,
        )

    async def maybe_trigger_best_effort(
        self,
        *,
        org_id: str,
        trigger_source: str,
        trigger_reference_id: str | None = None,
        now: datetime | None = None,
    ) -> AutoTopupDecision | None:
        """Best-effort hook for holds/metering so external payment errors never abort core writes."""
        try:
            return await self.maybe_trigger(
                org_id=org_id,
                trigger_source=trigger_source,
                trigger_reference_id=trigger_reference_id,
                now=now,
            )
        except Exception:  # noqa: BLE001
            logger.exception(
                "Non-fatal auto-topup trigger error for org=%s source=%s",
                org_id,
                trigger_source,
            )
            return None
