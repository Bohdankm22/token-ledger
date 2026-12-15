"""Signed outbound FinOps & governance alert webhook dispatcher with transactional outbox & retries.

Supports per-organization (`org_id = 'org_...'`) and global system-wide (`org_id IS NULL`)
subscriptions across five canonical alert events:
- `budget.soft_alert_reached`
- `budget.cap_exceeded`
- `credits.low_balance`
- `org.frozen`
- `reconciliation.discrepancy_found`

Security & reliability guarantees:
- **HMAC-SHA256 Signatures:** Every delivery signs `f"{unix_ts}.".encode() + payload_bytes` with the
  endpoint's secret in `X-TokenLedger-Signature: t=<ts>,v1=<hex_hmac_sha256>`.
- **Idempotent Deduplication:** Deterministic `event_id` (`evt_tl_<24hex>`) and `UNIQUE(endpoint_id,
  dedupe_key)` prevent duplicate alert storms across retries or repeated threshold checks.
- **Unlocked HTTP Dispatch & Exponential Backoff:** Outbox rows are persisted inside ACID DB
  transactions, while network HTTP `POST` calls always execute *outside* ledger/org locks. Failed
  deliveries (`4xx`/`5xx`/network timeouts) transition to `RETRYING` with `2^(attempt-1) *
  base_backoff_seconds` delay, and move to `DEAD_LETTER` once `attempt_count >= max_attempts`.
"""

from __future__ import annotations

import hashlib
import hmac
import json
import secrets
import time
import uuid
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime, timedelta
from typing import Any
from urllib.parse import urlparse

import httpx
from sqlalchemy import delete, func, or_, select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from token_ledger.budget_service import compute_period_window, measure_window_usage_in_tx
from token_ledger.db import Database
from token_ledger.errors import (
    EntityNotFoundError,
    InvalidRequestError,
    WebhookSignatureError,
)
from token_ledger.ledger_service import org_postpaid_ar_account, org_prepaid_account
from token_ledger.models import (
    BudgetPolicy,
    CreditGrant,
    CreditHold,
    LedgerAccount,
    Organization,
    WebhookDelivery,
    WebhookEndpoint,
)
from token_ledger.money import nanos_to_usd_str

EVENT_BUDGET_SOFT_ALERT = "budget.soft_alert_reached"
EVENT_BUDGET_CAP_EXCEEDED = "budget.cap_exceeded"
EVENT_CREDITS_LOW_BALANCE = "credits.low_balance"
EVENT_ORG_FROZEN = "org.frozen"
EVENT_RECONCILIATION_DISCREPANCY = "reconciliation.discrepancy_found"

VALID_OUTBOUND_EVENTS: tuple[str, ...] = (
    EVENT_BUDGET_SOFT_ALERT,
    EVENT_BUDGET_CAP_EXCEEDED,
    EVENT_CREDITS_LOW_BALANCE,
    EVENT_ORG_FROZEN,
    EVENT_RECONCILIATION_DISCREPANCY,
)

SIGNATURE_HEADER = "X-TokenLedger-Signature"

WebhookTransport = Callable[[str, bytes, dict[str, str]], Awaitable[tuple[int, str]]]


def _norm(dt: datetime | None) -> datetime:
    if dt is None:
        return datetime.now(UTC)
    if dt.tzinfo is None:
        return dt.replace(tzinfo=UTC)
    return dt.astimezone(UTC)


def sign_outbound_webhook(payload: bytes, secret: str, timestamp: int | None = None) -> str:
    """Create `X-TokenLedger-Signature: t=<epoch>,v1=<hmac_sha256>` header value."""
    ts = int(time.time()) if timestamp is None else timestamp
    signed_bytes = f"{ts}.".encode() + payload
    digest = hmac.new(secret.encode("utf-8"), signed_bytes, hashlib.sha256).hexdigest()
    return f"t={ts},v1={digest}"


def verify_outbound_webhook(
    payload: bytes,
    signature_header: str,
    secret: str,
    *,
    tolerance_seconds: int = 300,
    now_epoch: int | None = None,
) -> dict[str, Any]:
    """Verify `X-TokenLedger-Signature` with constant-time comparison and return parsed JSON."""
    if not signature_header:
        raise WebhookSignatureError("Missing X-TokenLedger-Signature header.")

    parts: dict[str, list[str]] = {}
    for chunk in signature_header.split(","):
        if "=" not in chunk:
            continue
        k, v = chunk.strip().split("=", 1)
        parts.setdefault(k, []).append(v)

    if "t" not in parts or "v1" not in parts:
        raise WebhookSignatureError("Malformed X-TokenLedger-Signature header.")

    try:
        ts = int(parts["t"][0])
    except ValueError as exc:
        raise WebhookSignatureError("Invalid timestamp in X-TokenLedger-Signature.") from exc

    now = int(time.time()) if now_epoch is None else now_epoch
    if tolerance_seconds > 0 and abs(now - ts) > tolerance_seconds:
        raise WebhookSignatureError("Webhook timestamp outside replay tolerance window.")

    expected = hmac.new(
        secret.encode("utf-8"),
        f"{ts}.".encode() + payload,
        hashlib.sha256,
    ).hexdigest()
    if not any(hmac.compare_digest(expected, candidate) for candidate in parts["v1"]):
        raise WebhookSignatureError("Webhook HMAC-SHA256 signature verification failed.")

    try:
        loaded = json.loads(payload.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise InvalidRequestError(f"Malformed webhook JSON payload: {exc}") from exc
    if not isinstance(loaded, dict):
        raise InvalidRequestError("Webhook payload root must be a JSON object.")
    return loaded


def _validate_url(url: str) -> str:
    clean = url.strip()
    parsed = urlparse(clean)
    if parsed.scheme not in ("http", "https") or not parsed.netloc:
        raise InvalidRequestError(
            "Webhook endpoint URL must use http:// or https:// with a valid host."
        )
    return clean


def _normalize_events(events: list[str] | None) -> str:
    if not events or "*" in events:
        if events:
            for ev in events:
                if ev != "*" and ev not in VALID_OUTBOUND_EVENTS:
                    raise InvalidRequestError(
                        f"Unsupported webhook event '{ev}'; expected '*' or one of {VALID_OUTBOUND_EVENTS}."
                    )
        return "*"
    cleaned = sorted({e.strip() for e in events if e.strip()})
    if not cleaned:
        return "*"
    for ev in cleaned:
        if ev not in VALID_OUTBOUND_EVENTS:
            raise InvalidRequestError(
                f"Unsupported webhook event '{ev}'; expected '*' or one of {VALID_OUTBOUND_EVENTS}."
            )
    return ",".join(cleaned)


def parse_subscribed_events(events_csv: str) -> list[str]:
    if not events_csv or events_csv.strip() == "*":
        return ["*"]
    return [e for e in events_csv.split(",") if e]


def endpoint_matches_event(endpoint: WebhookEndpoint, event_type: str) -> bool:
    if not endpoint.is_active:
        return False
    if endpoint.events_csv == "*":
        return True
    return event_type in endpoint.events_csv.split(",")


def compute_deterministic_event_id(
    *,
    event_type: str,
    org_id: str | None,
    dedupe_key: str,
) -> str:
    raw = f"{event_type}:{org_id or 'system'}:{dedupe_key}".encode()
    return f"evt_tl_{hashlib.sha256(raw).hexdigest()[:24]}"


def serialize_endpoint(ep: WebhookEndpoint, *, include_secret: bool = False) -> dict[str, object]:
    secret_preview = (
        ep.signing_secret[:13] + "..." if len(ep.signing_secret) > 16 else "whsec_redacted"
    )
    out: dict[str, object] = {
        "endpoint_id": ep.id,
        "org_id": ep.org_id,
        "url": ep.url,
        "description": ep.description,
        "events": parse_subscribed_events(ep.events_csv),
        "is_active": ep.is_active,
        "signing_secret_preview": secret_preview,
        "created_at": ep.created_at.isoformat(),
    }
    if include_secret:
        out["signing_secret"] = ep.signing_secret
    return out


def serialize_delivery(d: WebhookDelivery) -> dict[str, object]:
    return {
        "delivery_id": d.id,
        "event_id": d.event_id,
        "endpoint_id": d.endpoint_id,
        "org_id": d.org_id,
        "event_type": d.event_type,
        "dedupe_key": d.dedupe_key,
        "status": d.status,
        "attempt_count": d.attempt_count,
        "max_attempts": d.max_attempts,
        "last_status_code": d.last_status_code,
        "last_error": d.last_error,
        "payload": json.loads(d.payload_json),
        "next_attempt_at": d.next_attempt_at.isoformat(),
        "delivered_at": d.delivered_at.isoformat() if d.delivered_at else None,
        "created_at": d.created_at.isoformat(),
    }


class WebhookDispatcher:
    def __init__(
        self,
        db: Database,
        *,
        transport: WebhookTransport | None = None,
        default_max_attempts: int = 5,
        base_backoff_seconds: int = 15,
        timeout_seconds: float = 5.0,
    ) -> None:
        self.db = db
        self.transport = transport
        self.default_max_attempts = default_max_attempts
        self.base_backoff_seconds = base_backoff_seconds
        self.timeout_seconds = timeout_seconds

    async def _default_http_transport(
        self, url: str, body: bytes, headers: dict[str, str]
    ) -> tuple[int, str]:
        async with httpx.AsyncClient(timeout=self.timeout_seconds) as client:
            resp = await client.post(url, content=body, headers=headers)
            return resp.status_code, resp.text[:256]

    async def create_endpoint(
        self,
        *,
        url: str,
        org_id: str | None = None,
        events: list[str] | None = None,
        description: str = "",
        signing_secret: str | None = None,
    ) -> WebhookEndpoint:
        clean_url = _validate_url(url)
        events_csv = _normalize_events(events)
        secret = (
            signing_secret.strip()
            if signing_secret and signing_secret.strip()
            else f"whsec_tl_{secrets.token_hex(24)}"
        )
        if len(secret) < 12:
            raise InvalidRequestError("Webhook signing_secret must be at least 12 characters.")

        lock_keys = [org_id] if org_id else ["sys:webhooks"]
        async with self.db.transaction(lock_keys=lock_keys) as session:
            if org_id is not None and await session.get(Organization, org_id) is None:
                raise EntityNotFoundError(f"Organization not found: {org_id}")
            ep = WebhookEndpoint(
                id=f"wh_{uuid.uuid4().hex[:16]}",
                org_id=org_id,
                url=clean_url,
                description=description.strip()[:256],
                signing_secret=secret,
                events_csv=events_csv,
                is_active=True,
            )
            session.add(ep)
            await session.flush()
            return ep

    async def list_endpoints(self, *, org_id: str | None = None) -> list[WebhookEndpoint]:
        async with self.db.session_factory() as session:
            if org_id is not None and await session.get(Organization, org_id) is None:
                raise EntityNotFoundError(f"Organization not found: {org_id}")
            stmt = select(WebhookEndpoint).order_by(
                WebhookEndpoint.created_at.asc(), WebhookEndpoint.id.asc()
            )
            if org_id is not None:
                stmt = stmt.where(WebhookEndpoint.org_id == org_id)
            return list((await session.execute(stmt)).scalars().all())

    async def set_endpoint_active(
        self,
        *,
        endpoint_id: str,
        is_active: bool,
        expected_org_id: str | None = None,
    ) -> WebhookEndpoint:
        lock_keys = [expected_org_id] if expected_org_id else ["sys:webhooks"]
        async with self.db.transaction(lock_keys=lock_keys) as session:
            ep = await session.get(WebhookEndpoint, endpoint_id)
            if ep is None or (expected_org_id is not None and ep.org_id != expected_org_id):
                raise EntityNotFoundError(f"Webhook endpoint not found: {endpoint_id}")
            ep.is_active = is_active
            await session.flush()
            return ep

    async def delete_endpoint(
        self,
        *,
        endpoint_id: str,
        expected_org_id: str | None = None,
    ) -> None:
        lock_keys = [expected_org_id] if expected_org_id else ["sys:webhooks"]
        async with self.db.transaction(lock_keys=lock_keys) as session:
            ep = await session.get(WebhookEndpoint, endpoint_id)
            if ep is None or (expected_org_id is not None and ep.org_id != expected_org_id):
                raise EntityNotFoundError(f"Webhook endpoint not found: {endpoint_id}")
            await session.execute(
                delete(WebhookDelivery).where(WebhookDelivery.endpoint_id == endpoint_id)
            )
            await session.delete(ep)
            await session.flush()

    async def get_active_endpoints_in_tx(
        self,
        session: AsyncSession,
        *,
        org_id: str | None,
    ) -> list[WebhookEndpoint]:
        stmt = select(WebhookEndpoint).where(WebhookEndpoint.is_active.is_(True))
        if org_id is None:
            stmt = stmt.where(WebhookEndpoint.org_id.is_(None))
        else:
            stmt = stmt.where(
                or_(WebhookEndpoint.org_id == org_id, WebhookEndpoint.org_id.is_(None))
            )
        stmt = stmt.order_by(WebhookEndpoint.created_at.asc(), WebhookEndpoint.id.asc())
        return list((await session.execute(stmt)).scalars().all())

    async def enqueue_event_in_tx(
        self,
        session: AsyncSession,
        *,
        event_type: str,
        dedupe_key: str,
        data: dict[str, Any],
        org_id: str | None = None,
        occurred_at: datetime | None = None,
        endpoints: list[WebhookEndpoint] | None = None,
    ) -> list[str]:
        """Insert idempotent `PENDING` outbox deliveries inside an active transaction."""
        if event_type not in VALID_OUTBOUND_EVENTS:
            raise InvalidRequestError(f"Unsupported outbound webhook event_type: {event_type}")

        candidates = (
            endpoints
            if endpoints is not None
            else await self.get_active_endpoints_in_tx(session, org_id=org_id)
        )
        matching = [ep for ep in candidates if endpoint_matches_event(ep, event_type)]
        if not matching:
            return []

        ts = _norm(occurred_at)
        event_id = compute_deterministic_event_id(
            event_type=event_type,
            org_id=org_id,
            dedupe_key=dedupe_key,
        )
        envelope = {
            "id": event_id,
            "type": event_type,
            "org_id": org_id,
            "created_at": ts.isoformat(),
            "data": data,
        }
        payload_json = json.dumps(envelope, sort_keys=True, separators=(",", ":"))

        created_ids: list[str] = []
        for ep in matching:
            existing_id = (
                await session.execute(
                    select(WebhookDelivery.id).where(
                        WebhookDelivery.endpoint_id == ep.id,
                        WebhookDelivery.dedupe_key == dedupe_key,
                    )
                )
            ).scalar_one_or_none()
            if existing_id is not None:
                continue

            deliv = WebhookDelivery(
                id=f"whd_{uuid.uuid4().hex[:18]}",
                event_id=event_id,
                endpoint_id=ep.id,
                org_id=org_id,
                event_type=event_type,
                dedupe_key=dedupe_key,
                payload_json=payload_json,
                status="PENDING",
                attempt_count=0,
                max_attempts=self.default_max_attempts,
                next_attempt_at=ts,
                created_at=ts,
            )
            session.add(deliv)
            created_ids.append(deliv.id)

        if created_ids:
            await session.flush()
        return created_ids

    async def emit_event(
        self,
        *,
        event_type: str,
        dedupe_key: str,
        data: dict[str, Any],
        org_id: str | None = None,
        occurred_at: datetime | None = None,
    ) -> list[dict[str, object]]:
        """Persist an outbox event in its own committed transaction, then attempt delivery."""
        lock_key = f"wh_dedupe:{org_id or 'sys'}:{dedupe_key}"
        delivery_ids: list[str] = []
        try:
            async with self.db.transaction(lock_keys=[lock_key]) as session:
                delivery_ids = await self.enqueue_event_in_tx(
                    session,
                    event_type=event_type,
                    dedupe_key=dedupe_key,
                    data=data,
                    org_id=org_id,
                    occurred_at=occurred_at,
                )
        except IntegrityError:
            return []

        if not delivery_ids:
            return []
        return await self.deliver_by_ids(delivery_ids, now=occurred_at)

    async def deliver_by_ids(
        self,
        delivery_ids: list[str],
        *,
        now: datetime | None = None,
    ) -> list[dict[str, object]]:
        """Execute outbound HTTP POSTs outside ledger locks and record retry/backoff state."""
        if not delivery_ids:
            return []

        ts = _norm(now)
        epoch_ts = int(ts.timestamp())
        sender = self.transport or self._default_http_transport
        outcomes: list[dict[str, object]] = []

        for did in delivery_ids:
            async with self.db.session_factory() as session:
                deliv = await session.get(WebhookDelivery, did)
                if deliv is None or deliv.status in ("DELIVERED", "DEAD_LETTER"):
                    continue
                ep = await session.get(WebhookEndpoint, deliv.endpoint_id)
                if ep is None or not ep.is_active:
                    continue
                target_url = ep.url
                secret = ep.signing_secret
                payload_bytes = deliv.payload_json.encode("utf-8")
                headers = {
                    "Content-Type": "application/json",
                    SIGNATURE_HEADER: sign_outbound_webhook(
                        payload_bytes, secret, timestamp=epoch_ts
                    ),
                    "X-TokenLedger-Event": deliv.event_type,
                    "X-TokenLedger-Event-Id": deliv.event_id,
                    "X-TokenLedger-Delivery-Id": deliv.id,
                }

            status_code: int | None = None
            err_msg: str | None = None
            try:
                code, excerpt = await sender(target_url, payload_bytes, headers)
                status_code = int(code)
                if not (200 <= status_code < 300):
                    err_msg = f"HTTP {status_code}: {excerpt}" if excerpt else f"HTTP {status_code}"
            except Exception as exc:
                err_msg = f"{type(exc).__name__}: {exc}"

            async with self.db.transaction(lock_keys=[f"whd:{did}"]) as session:
                deliv = await session.get(WebhookDelivery, did)
                if deliv is None or deliv.status in ("DELIVERED", "DEAD_LETTER"):
                    continue
                deliv.attempt_count += 1
                deliv.last_status_code = status_code
                if err_msg is None:
                    deliv.status = "DELIVERED"
                    deliv.last_error = None
                    deliv.delivered_at = ts
                elif deliv.attempt_count >= deliv.max_attempts:
                    deliv.status = "DEAD_LETTER"
                    deliv.last_error = err_msg[:500]
                else:
                    backoff = self.base_backoff_seconds * (2 ** (deliv.attempt_count - 1))
                    deliv.status = "RETRYING"
                    deliv.last_error = err_msg[:500]
                    deliv.next_attempt_at = ts + timedelta(seconds=backoff)
                await session.flush()
                outcomes.append(serialize_delivery(deliv))

        return outcomes

    async def dispatch_due_deliveries(
        self,
        *,
        as_of: datetime | None = None,
        limit: int = 100,
    ) -> list[dict[str, object]]:
        """Sweep due `PENDING` / `RETRYING` deliveries whose `next_attempt_at <= as_of`."""
        ts = _norm(as_of)
        async with self.db.session_factory() as session:
            due_ids = list(
                (
                    await session.execute(
                        select(WebhookDelivery.id)
                        .where(
                            WebhookDelivery.status.in_(("PENDING", "RETRYING")),
                            WebhookDelivery.next_attempt_at <= ts,
                        )
                        .order_by(WebhookDelivery.next_attempt_at.asc())
                        .limit(limit)
                    )
                )
                .scalars()
                .all()
            )
        return await self.deliver_by_ids(due_ids, now=ts)

    async def list_deliveries(
        self,
        *,
        org_id: str | None = None,
        endpoint_id: str | None = None,
        event_type: str | None = None,
        status: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> list[WebhookDelivery]:
        async with self.db.session_factory() as session:
            stmt = (
                select(WebhookDelivery)
                .order_by(WebhookDelivery.created_at.desc(), WebhookDelivery.id.desc())
                .limit(limit)
                .offset(offset)
            )
            if org_id is not None:
                stmt = stmt.where(WebhookDelivery.org_id == org_id)
            if endpoint_id is not None:
                stmt = stmt.where(WebhookDelivery.endpoint_id == endpoint_id)
            if event_type is not None:
                stmt = stmt.where(WebhookDelivery.event_type == event_type)
            if status is not None:
                stmt = stmt.where(WebhookDelivery.status == status)
            return list((await session.execute(stmt)).scalars().all())


async def evaluate_org_finops_alerts_in_tx(
    session: AsyncSession,
    dispatcher: WebhookDispatcher | None,
    *,
    org: Organization,
    project_id: str | None = None,
    as_of: datetime | None = None,
) -> list[str]:
    """Check soft-alert & low-balance thresholds inside a committed tx; zero cost if no webhooks."""
    if dispatcher is None:
        return []
    endpoints = await dispatcher.get_active_endpoints_in_tx(session, org_id=org.id)
    if not endpoints:
        return []

    ts = _norm(as_of)
    delivery_ids: list[str] = []

    wants_soft_alert = any(endpoint_matches_event(ep, EVENT_BUDGET_SOFT_ALERT) for ep in endpoints)
    wants_low_balance = org.low_balance_threshold_nanos > 0 and any(
        endpoint_matches_event(ep, EVENT_CREDITS_LOW_BALANCE) for ep in endpoints
    )
    if not wants_soft_alert and not wants_low_balance:
        return []

    hold_sums = (
        await session.execute(
            select(
                func.coalesce(func.sum(CreditHold.held_nanos), 0),
                func.coalesce(func.sum(CreditHold.held_postpaid_nanos), 0),
            ).where(
                CreditHold.org_id == org.id,
                CreditHold.status == "ACTIVE",
            )
        )
    ).one()
    active_holds_total = int(hold_sums[0] or 0)
    active_held_postpaid = int(hold_sums[1] or 0)

    if wants_soft_alert:
        eff_org_spend = org.cumulative_spend_nanos + active_holds_total
        if (
            org.spend_limit_nanos > 0
            and eff_org_spend * 10_000 >= org.spend_limit_nanos * org.soft_alert_threshold_bps
        ):
            delivery_ids.extend(
                await dispatcher.enqueue_event_in_tx(
                    session,
                    event_type=EVENT_BUDGET_SOFT_ALERT,
                    org_id=org.id,
                    dedupe_key=(
                        f"soft_alert:org:{org.id}:limit:{org.spend_limit_nanos}"
                        f":bps:{org.soft_alert_threshold_bps}"
                    ),
                    occurred_at=ts,
                    endpoints=endpoints,
                    data={
                        "scope": "organization",
                        "org_id": org.id,
                        "effective_spend_nanos": eff_org_spend,
                        "effective_spend_usd": nanos_to_usd_str(eff_org_spend),
                        "spend_limit_nanos": org.spend_limit_nanos,
                        "spend_limit_usd": nanos_to_usd_str(org.spend_limit_nanos),
                        "soft_alert_threshold_bps": org.soft_alert_threshold_bps,
                        "utilization_bps": (eff_org_spend * 10_000) // org.spend_limit_nanos,
                    },
                )
            )

        bp_stmt = select(BudgetPolicy).where(
            BudgetPolicy.org_id == org.id,
            BudgetPolicy.is_enabled.is_(True),
            BudgetPolicy.max_spend_nanos > 0,
        )
        if project_id is None:
            bp_stmt = bp_stmt.where(BudgetPolicy.project_id.is_(None))
        else:
            bp_stmt = bp_stmt.where(
                or_(BudgetPolicy.project_id.is_(None), BudgetPolicy.project_id == project_id)
            )
        policies = list((await session.execute(bp_stmt)).scalars().all())
        for policy in policies:
            window = compute_period_window(policy.period_type, policy.window_mode, as_of=ts)
            snap = await measure_window_usage_in_tx(
                session,
                org_id=org.id,
                project_id=policy.project_id,
                window=window,
            )
            if (
                snap.effective_spend_nanos * 10_000
                >= policy.max_spend_nanos * org.soft_alert_threshold_bps
            ):
                win_tag = (
                    window.window_start.isoformat()
                    if policy.window_mode == "CALENDAR_UTC"
                    else window.window_end.strftime("%Y-%m-%dT%H")
                )
                delivery_ids.extend(
                    await dispatcher.enqueue_event_in_tx(
                        session,
                        event_type=EVENT_BUDGET_SOFT_ALERT,
                        org_id=org.id,
                        dedupe_key=(
                            f"soft_alert:policy:{policy.id}:win:{win_tag}"
                            f":limit:{policy.max_spend_nanos}:bps:{org.soft_alert_threshold_bps}"
                        ),
                        occurred_at=ts,
                        endpoints=endpoints,
                        data={
                            "scope": "budget_policy",
                            "org_id": org.id,
                            "project_id": policy.project_id,
                            "policy_id": policy.id,
                            "policy_name": policy.name,
                            "period_type": policy.period_type,
                            "window_mode": policy.window_mode,
                            "effective_spend_nanos": snap.effective_spend_nanos,
                            "effective_spend_usd": nanos_to_usd_str(snap.effective_spend_nanos),
                            "spend_limit_nanos": policy.max_spend_nanos,
                            "spend_limit_usd": nanos_to_usd_str(policy.max_spend_nanos),
                            "soft_alert_threshold_bps": org.soft_alert_threshold_bps,
                            "utilization_bps": (snap.effective_spend_nanos * 10_000)
                            // policy.max_spend_nanos,
                            "window_start": window.window_start.isoformat(),
                            "window_end": window.window_end.isoformat(),
                        },
                    )
                )

    if wants_low_balance:
        prepaid_acc = await session.get(LedgerAccount, org_prepaid_account(org.id))
        postpaid_acc = await session.get(LedgerAccount, org_postpaid_ar_account(org.id))
        prepaid_bal = max(0, prepaid_acc.balance_nanos if prepaid_acc else 0)
        postpaid_ar = postpaid_acc.balance_nanos if postpaid_acc else 0
        ar_deficit = max(0, postpaid_ar - org.postpaid_credit_limit_nanos)
        rem_postpaid = max(0, org.postpaid_credit_limit_nanos - postpaid_ar - active_held_postpaid)
        available_spend = max(0, prepaid_bal - ar_deficit) + rem_postpaid

        if available_spend <= org.low_balance_threshold_nanos:
            total_funded = int(
                (
                    await session.execute(
                        select(func.coalesce(func.sum(CreditGrant.initial_nanos), 0)).where(
                            CreditGrant.org_id == org.id
                        )
                    )
                ).scalar_one()
                or 0
            )
            delivery_ids.extend(
                await dispatcher.enqueue_event_in_tx(
                    session,
                    event_type=EVENT_CREDITS_LOW_BALANCE,
                    org_id=org.id,
                    dedupe_key=(
                        f"low_balance:{org.id}:thresh:{org.low_balance_threshold_nanos}"
                        f":funded:{total_funded}"
                    ),
                    occurred_at=ts,
                    endpoints=endpoints,
                    data={
                        "org_id": org.id,
                        "available_to_spend_nanos": available_spend,
                        "available_to_spend_usd": nanos_to_usd_str(available_spend),
                        "low_balance_threshold_nanos": org.low_balance_threshold_nanos,
                        "low_balance_threshold_usd": nanos_to_usd_str(
                            org.low_balance_threshold_nanos
                        ),
                        "prepaid_credits_nanos": prepaid_bal,
                    },
                )
            )

    return delivery_ids
