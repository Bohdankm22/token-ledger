"""Pre-flight credit reservation engine (HOLD -> SETTLE / RELEASE / EXPIRE).

Applies payment-card authorization-hold semantics to streaming LLM & agentic AI calls:
1. Before launching an LLM call, reserve worst-case estimated budget (`HOLD`) across
   unexpired prepaid credits (`prepaid_credits -> held_credits`) and/or enterprise postpaid
   credit-line headroom (`held_postpaid_nanos`), enforcing `is_frozen` and `spend_limit_nanos`.
2. When the stream finishes, atomically `SETTLE` exact token cost:
   - Enforces hold ownership (`hold.org_id == org_id`).
   - Permits capturing already-authorized holds even if `org.is_frozen` flipped mid-stream.
   - Releases unused prepaid surplus or draws extra prepaid/postpaid funding on overage.
3. If the client crashes or cancels before settlement, `RELEASE` or the SQL-pushed TTL
   `sweep_expired_holds` job returns held funds cleanly so customer balances are never stranded.
"""

from __future__ import annotations

import uuid
from datetime import UTC, datetime, timedelta
from typing import Any

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from token_ledger.attribution_service import (
    canonicalize_metadata,
    lock_and_check_attribution_in_tx,
)
from token_ledger.budget_service import check_budget_policies_in_tx
from token_ledger.credits_service import CreditsService
from token_ledger.db import Database
from token_ledger.errors import (
    EntityNotFoundError,
    HoldOwnershipError,
    InsufficientCreditsError,
    InvalidHoldStateError,
    InvalidRequestError,
    OrganizationFrozenError,
    SpendCapExceededError,
    VelocityLimitExceededError,
)
from token_ledger.ledger_service import (
    LedgerService,
    PostingLine,
    org_held_account,
    org_postpaid_ar_account,
    org_prepaid_account,
)
from token_ledger.models import CreditHold, Organization
from token_ledger.webhook_dispatcher import (
    EVENT_BUDGET_CAP_EXCEEDED,
    WebhookDispatcher,
    evaluate_org_finops_alerts_in_tx,
)


def _utcnow() -> datetime:
    return datetime.now(UTC)


def _norm(dt: datetime) -> datetime:
    if dt.tzinfo is None:
        return dt.replace(tzinfo=UTC)
    return dt.astimezone(UTC)


class HoldsService:
    def __init__(
        self,
        db: Database,
        ledger: LedgerService,
        credits: CreditsService,
        default_ttl_seconds: int = 300,
        webhooks: WebhookDispatcher | None = None,
    ) -> None:
        self.db = db
        self.ledger = ledger
        self.credits = credits
        self.default_ttl_seconds = default_ttl_seconds
        self.webhooks = webhooks

    async def place_hold(
        self,
        *,
        org_id: str,
        model: str,
        estimated_max_nanos: int,
        idempotency_key: str,
        ttl_seconds: int | None = None,
        now: datetime | None = None,
        provider: str = "custom",
        deployment: str | None = None,
        project_id: str | None = None,
        end_user_id: str | None = None,
        agent_run_id: str | None = None,
        agent_run_limit_nanos: int = 0,
        estimated_tokens: int = 0,
        is_byok: bool = False,
        metadata: dict[str, Any] | None = None,
    ) -> CreditHold:
        if estimated_max_nanos <= 0:
            raise InvalidRequestError("estimated_max_nanos must be positive")
        if estimated_tokens < 0:
            raise InvalidRequestError("estimated_tokens cannot be negative")
        meta_json = canonicalize_metadata(metadata)

        ts = _norm(now) if now is not None else _utcnow()
        ttl = ttl_seconds if ttl_seconds is not None else self.default_ttl_seconds
        prepaid_acc_id = org_prepaid_account(org_id)
        held_acc_id = org_held_account(org_id)
        postpaid_acc_id = org_postpaid_ar_account(org_id)

        lock_keys = [
            org_id,
            prepaid_acc_id,
            held_acc_id,
            postpaid_acc_id,
        ]
        if project_id:
            lock_keys.append(f"proj:{project_id}")
        if agent_run_id:
            lock_keys.append(f"agent_run:{org_id}:{agent_run_id}")
        pending_wh_ids: list[str] = []
        try:
            async with self.db.transaction(lock_keys=lock_keys) as session:
                existing = (
                    await session.execute(
                        select(CreditHold).where(CreditHold.idempotency_key == idempotency_key)
                    )
                ).scalar_one_or_none()
                if existing is not None:
                    return existing

                org = await session.get(Organization, org_id)
                if org is None:
                    raise EntityNotFoundError(f"Organization not found: {org_id}")
                if org.is_frozen:
                    raise OrganizationFrozenError(f"Organization {org_id} is frozen.")

                _, effective_run_limit = await lock_and_check_attribution_in_tx(
                    session,
                    is_sqlite=self.db.is_sqlite,
                    org_id=org_id,
                    requested_nanos=estimated_max_nanos,
                    project_id=project_id,
                    agent_run_id=agent_run_id,
                    agent_run_limit_nanos=agent_run_limit_nanos,
                    enforce_caps=True,
                )
                await check_budget_policies_in_tx(
                    session,
                    org_id=org_id,
                    project_id=project_id,
                    requested_nanos=estimated_max_nanos,
                    requested_tokens=estimated_tokens,
                    requested_requests=1,
                    as_of=ts,
                )

                # Lazily expire past-due promo/prepaid grants BEFORE evaluating available balance
                await self.credits.expire_org_grants_in_tx(session, org_id=org_id, as_of=ts)

                accs = await self.ledger.lock_accounts(
                    session, [prepaid_acc_id, held_acc_id, postpaid_acc_id]
                )
                available_prepaid = max(0, accs[prepaid_acc_id].balance_nanos)
                postpaid_ar = accs[postpaid_acc_id].balance_nanos

                active_hold_sums = (
                    await session.execute(
                        select(
                            func.coalesce(func.sum(CreditHold.held_nanos), 0),
                            func.coalesce(func.sum(CreditHold.held_postpaid_nanos), 0),
                        ).where(CreditHold.org_id == org_id, CreditHold.status == "ACTIVE")
                    )
                ).one()
                active_holds_total = int(active_hold_sums[0] or 0)
                active_held_postpaid = int(active_hold_sums[1] or 0)

                # Enforce spend cap across cumulative settled spend + active holds + this hold
                if (
                    org.spend_limit_nanos > 0
                    and org.cumulative_spend_nanos + active_holds_total + estimated_max_nanos
                    > org.spend_limit_nanos
                ):
                    raise SpendCapExceededError(
                        f"Org {org_id} would exceed hard spend cap ({org.spend_limit_nanos} nanos)."
                    )

                # Block new holds if org has an uncovered AR deficit exceeding its postpaid credit line
                ar_deficit = max(0, postpaid_ar - org.postpaid_credit_limit_nanos)
                effective_prepaid = max(0, available_prepaid - ar_deficit)
                remaining_postpaid = max(
                    0, org.postpaid_credit_limit_nanos - postpaid_ar - active_held_postpaid
                )

                if effective_prepaid + remaining_postpaid < estimated_max_nanos:
                    raise InsufficientCreditsError(
                        f"Insufficient credits for hold on {org_id}: "
                        f"requested={estimated_max_nanos}, available_prepaid={effective_prepaid}, "
                        f"remaining_postpaid={remaining_postpaid}"
                    )

                held_prepaid_nanos = min(estimated_max_nanos, effective_prepaid)
                held_postpaid_nanos = estimated_max_nanos - held_prepaid_nanos

                hold_journal_id: str | None = None
                if held_prepaid_nanos > 0:
                    entry = await self.ledger.post_entry_in_tx(
                        session,
                        entry_type="CREDIT_HOLD_PLACE",
                        description=f"Pre-flight credit hold for {model} ({org_id})",
                        org_id=org_id,
                        idempotency_key=f"hold_place:{idempotency_key}",
                        effective_at=ts,
                        lines=[
                            PostingLine(prepaid_acc_id, "DEBIT", held_prepaid_nanos),
                            PostingLine(held_acc_id, "CREDIT", held_prepaid_nanos),
                        ],
                        locked_accounts=accs,
                    )
                    hold_journal_id = entry.id

                hold = CreditHold(
                    id=f"hld_{uuid.uuid4().hex[:16]}",
                    idempotency_key=idempotency_key,
                    org_id=org_id,
                    project_id=project_id,
                    end_user_id=end_user_id,
                    agent_run_id=agent_run_id,
                    agent_run_limit_nanos=effective_run_limit,
                    metadata_json=meta_json,
                    model=model,
                    provider=provider,
                    deployment=deployment,
                    is_byok=is_byok,
                    estimated_tokens=estimated_tokens,
                    held_nanos=estimated_max_nanos,
                    held_prepaid_nanos=held_prepaid_nanos,
                    held_postpaid_nanos=held_postpaid_nanos,
                    settled_nanos=0,
                    status="ACTIVE",
                    hold_journal_id=hold_journal_id,
                    expires_at=ts + timedelta(seconds=ttl),
                    created_at=ts,
                )
                session.add(hold)
                await session.flush()
                pending_wh_ids = await evaluate_org_finops_alerts_in_tx(
                    session,
                    self.webhooks,
                    org=org,
                    project_id=project_id,
                    as_of=ts,
                )
        except (SpendCapExceededError, VelocityLimitExceededError) as exc:
            if self.webhooks is not None:
                await self.webhooks.emit_event(
                    event_type=EVENT_BUDGET_CAP_EXCEEDED,
                    org_id=org_id,
                    dedupe_key=f"cap_exceeded:{org_id}:hold:{idempotency_key}",
                    occurred_at=ts,
                    data={
                        "org_id": org_id,
                        "project_id": project_id,
                        "agent_run_id": agent_run_id,
                        "source": "place_hold",
                        "idempotency_key": idempotency_key,
                        "model": model,
                        "provider": provider,
                        "requested_nanos": estimated_max_nanos,
                        "requested_tokens": estimated_tokens,
                        "error_code": exc.error_code,
                        "reason": exc.message,
                    },
                )
            raise

        if pending_wh_ids and self.webhooks is not None:
            await self.webhooks.deliver_by_ids(pending_wh_ids, now=ts)
        return hold

    async def settle_hold_in_tx(
        self,
        session: AsyncSession,
        *,
        hold_id: str,
        actual_cost_nanos: int,
        upstream_cogs_nanos: int = 0,
        reference_id: str,
        routing_key: str | None = None,
        effective_at: datetime | None = None,
        expected_org_id: str | None = None,
    ) -> tuple[CreditHold, str | None]:
        """Atomically settle an ACTIVE hold (and accrue any upstream COGS) inside an existing tx."""
        if actual_cost_nanos < 0 or upstream_cogs_nanos < 0:
            raise InvalidRequestError(
                "actual_cost_nanos and upstream_cogs_nanos cannot be negative"
            )

        ts = _norm(effective_at) if effective_at is not None else _utcnow()
        stmt = select(CreditHold).where(CreditHold.id == hold_id)
        if not self.db.is_sqlite:
            stmt = stmt.with_for_update()
        hold = (await session.execute(stmt)).scalar_one_or_none()
        if hold is None:
            raise EntityNotFoundError(f"Hold not found: {hold_id}")
        if expected_org_id is not None and hold.org_id != expected_org_id:
            raise HoldOwnershipError(
                f"Hold {hold_id} belongs to org '{hold.org_id}', not '{expected_org_id}'."
            )
        if hold.status != "ACTIVE":
            raise InvalidHoldStateError(
                f"Hold {hold_id} cannot be settled from state '{hold.status}'."
            )

        org_id = hold.org_id
        prepaid_acc_id = org_prepaid_account(org_id)
        held_acc_id = org_held_account(org_id)
        postpaid_acc_id = org_postpaid_ar_account(org_id)
        eff_routing_key = routing_key or hold.idempotency_key or reference_id or hold_id
        rev_acc_id, cogs_acc_id, payable_acc_id = self.ledger.usage_shard_accounts(eff_routing_key)

        if actual_cost_nanos == 0:
            journal_id: str | None = None
            zero_lines: list[PostingLine] = []
            if hold.held_prepaid_nanos > 0:
                zero_lines.append(PostingLine(held_acc_id, "DEBIT", hold.held_prepaid_nanos))
                zero_lines.append(PostingLine(prepaid_acc_id, "CREDIT", hold.held_prepaid_nanos))
            if upstream_cogs_nanos > 0:
                zero_lines.append(PostingLine(cogs_acc_id, "DEBIT", upstream_cogs_nanos))
                zero_lines.append(PostingLine(payable_acc_id, "CREDIT", upstream_cogs_nanos))
            if zero_lines:
                entry = await self.ledger.post_entry_in_tx(
                    session,
                    entry_type="CREDIT_HOLD_SETTLE_ZERO",
                    description=f"Zero-revenue settlement for hold {hold.id} (cogs={upstream_cogs_nanos})",
                    org_id=org_id,
                    reference_id=reference_id,
                    idempotency_key=f"hold_settle:{hold.id}",
                    effective_at=ts,
                    lines=zero_lines,
                )
                journal_id = entry.id
            hold.settled_nanos = 0
            hold.status = "SETTLED"
            hold.settlement_journal_id = journal_id
            hold.resolved_at = ts
            await session.flush()
            if hold.held_prepaid_nanos > 0:
                await self.credits.expire_org_grants_in_tx(session, org_id=org_id, as_of=ts)
                await self.credits.offset_excess_ar_from_prepaid_in_tx(
                    session, org_id=org_id, effective_at=ts
                )
            return hold, journal_id

        # Allocate FIFO grants valid when the hold was authorized (`hold.created_at`)
        # and permit settling already-authorized holds even if org was frozen mid-stream.
        alloc = await self.credits.allocate_usage_funding_in_tx(
            session,
            org_id=org_id,
            amount_nanos=actual_cost_nanos,
            as_of=ts,
            allow_postpaid=True,
            from_held_nanos=hold.held_prepaid_nanos,
            from_held_postpaid_nanos=hold.held_postpaid_nanos,
            allow_frozen_settlement=True,
            grant_validity_as_of=_norm(hold.created_at),
        )

        lines: list[PostingLine] = [
            PostingLine(rev_acc_id, "CREDIT", actual_cost_nanos),
        ]
        if hold.held_prepaid_nanos > 0:
            lines.append(PostingLine(held_acc_id, "DEBIT", hold.held_prepaid_nanos))

        # Reconcile held_prepaid_nanos vs prepaid_nanos actually consumed
        if alloc.prepaid_nanos < hold.held_prepaid_nanos:
            surplus = hold.held_prepaid_nanos - alloc.prepaid_nanos
            lines.append(PostingLine(prepaid_acc_id, "CREDIT", surplus))
        elif alloc.prepaid_nanos > hold.held_prepaid_nanos:
            extra_prepaid = alloc.prepaid_nanos - hold.held_prepaid_nanos
            lines.append(PostingLine(prepaid_acc_id, "DEBIT", extra_prepaid))

        if alloc.postpaid_nanos > 0:
            lines.append(PostingLine(postpaid_acc_id, "DEBIT", alloc.postpaid_nanos))
        if upstream_cogs_nanos > 0:
            lines.append(PostingLine(cogs_acc_id, "DEBIT", upstream_cogs_nanos))
            lines.append(PostingLine(payable_acc_id, "CREDIT", upstream_cogs_nanos))

        entry = await self.ledger.post_entry_in_tx(
            session,
            entry_type="CREDIT_HOLD_SETTLE",
            description=f"Settled hold {hold.id} for {hold.model} ({actual_cost_nanos} nanos)",
            org_id=org_id,
            reference_id=reference_id,
            idempotency_key=f"hold_settle:{hold.id}",
            effective_at=ts,
            lines=lines,
        )
        hold.settled_nanos = actual_cost_nanos
        hold.status = "SETTLED"
        hold.settlement_journal_id = entry.id
        hold.resolved_at = ts
        await session.flush()

        # If unused prepaid surplus returned to prepaid_credits, expire past-due grants / offset AR
        if alloc.prepaid_nanos < hold.held_prepaid_nanos:
            await self.credits.expire_org_grants_in_tx(session, org_id=org_id, as_of=ts)
            await self.credits.offset_excess_ar_from_prepaid_in_tx(
                session, org_id=org_id, effective_at=ts
            )

        return hold, entry.id

    async def settle_hold(
        self,
        *,
        hold_id: str,
        actual_cost_nanos: int,
        upstream_cogs_nanos: int = 0,
        reference_id: str = "manual_settlement",
        routing_key: str | None = None,
        effective_at: datetime | None = None,
        expected_org_id: str | None = None,
    ) -> CreditHold:
        org_id = expected_org_id
        hold_idem: str | None = None
        if org_id is None or routing_key is None:
            async with self.db.session_factory() as s:
                h = await s.get(CreditHold, hold_id)
                if h is None:
                    raise EntityNotFoundError(f"Hold not found: {hold_id}")
                if org_id is None:
                    org_id = h.org_id
                hold_idem = h.idempotency_key

        eff_routing_key = routing_key or hold_idem or reference_id or hold_id
        rev_acc_id, cogs_acc_id, payable_acc_id = self.ledger.usage_shard_accounts(eff_routing_key)

        lock_keys = [
            org_id,
            hold_id,
            org_prepaid_account(org_id),
            org_held_account(org_id),
            org_postpaid_ar_account(org_id),
            rev_acc_id,
            cogs_acc_id,
            payable_acc_id,
        ]
        async with self.db.transaction(lock_keys=lock_keys) as session:
            hold, _ = await self.settle_hold_in_tx(
                session,
                hold_id=hold_id,
                actual_cost_nanos=actual_cost_nanos,
                upstream_cogs_nanos=upstream_cogs_nanos,
                reference_id=reference_id,
                routing_key=eff_routing_key,
                effective_at=effective_at,
                expected_org_id=expected_org_id,
            )
            return hold

    async def release_hold(
        self,
        *,
        hold_id: str,
        reason: str = "client_released",
        mark_expired: bool = False,
        now: datetime | None = None,
        expected_org_id: str | None = None,
    ) -> CreditHold:
        ts = _norm(now) if now is not None else _utcnow()
        org_id = expected_org_id
        if org_id is None:
            async with self.db.session_factory() as s:
                h = await s.get(CreditHold, hold_id)
                if h is None:
                    raise EntityNotFoundError(f"Hold not found: {hold_id}")
                org_id = h.org_id

        prepaid_acc_id = org_prepaid_account(org_id)
        held_acc_id = org_held_account(org_id)
        postpaid_acc_id = org_postpaid_ar_account(org_id)
        async with self.db.transaction(
            lock_keys=[org_id, hold_id, prepaid_acc_id, held_acc_id, postpaid_acc_id]
        ) as session:
            stmt = select(CreditHold).where(CreditHold.id == hold_id)
            if not self.db.is_sqlite:
                stmt = stmt.with_for_update()
            hold = (await session.execute(stmt)).scalar_one_or_none()
            if hold is None:
                raise EntityNotFoundError(f"Hold not found: {hold_id}")
            if expected_org_id is not None and hold.org_id != expected_org_id:
                raise HoldOwnershipError(
                    f"Hold {hold_id} belongs to org '{hold.org_id}', not '{expected_org_id}'."
                )
            if hold.status in ("RELEASED", "EXPIRED"):
                return hold
            if hold.status != "ACTIVE":
                raise InvalidHoldStateError(
                    f"Hold {hold_id} cannot be released from state '{hold.status}'."
                )

            target_status = "EXPIRED" if mark_expired else "RELEASED"
            settlement_journal_id: str | None = None
            if hold.held_prepaid_nanos > 0:
                entry = await self.ledger.post_entry_in_tx(
                    session,
                    entry_type=f"CREDIT_HOLD_{target_status}",
                    description=f"Hold {hold.id} {target_status.lower()} ({reason})",
                    org_id=hold.org_id,
                    reference_id=hold.id,
                    idempotency_key=f"hold_release:{hold.id}",
                    effective_at=ts,
                    lines=[
                        PostingLine(held_acc_id, "DEBIT", hold.held_prepaid_nanos),
                        PostingLine(prepaid_acc_id, "CREDIT", hold.held_prepaid_nanos),
                    ],
                )
                settlement_journal_id = entry.id

            hold.status = target_status
            hold.settlement_journal_id = settlement_journal_id
            hold.resolved_at = ts
            await session.flush()

            if hold.held_prepaid_nanos > 0:
                await self.credits.expire_org_grants_in_tx(session, org_id=hold.org_id, as_of=ts)
                await self.credits.offset_excess_ar_from_prepaid_in_tx(
                    session, org_id=hold.org_id, effective_at=ts
                )
            return hold

    async def sweep_expired_holds(
        self, as_of: datetime | None = None, batch_size: int = 500
    ) -> list[CreditHold]:
        """Expire ACTIVE holds whose `expires_at <= as_of` using SQL index pushdown."""
        now = _norm(as_of) or _utcnow()
        async with self.db.session_factory() as session:
            stmt = (
                select(CreditHold.id, CreditHold.org_id)
                .where(CreditHold.status == "ACTIVE", CreditHold.expires_at <= now)
                .order_by(CreditHold.expires_at.asc())
                .limit(batch_size)
            )
            if not self.db.is_sqlite:
                stmt = stmt.with_for_update(skip_locked=True)
            expired_rows = (await session.execute(stmt)).all()

        swept: list[CreditHold] = []
        for hid, oid in expired_rows:
            try:
                swept.append(
                    await self.release_hold(
                        hold_id=hid,
                        reason="ttl_expired",
                        mark_expired=True,
                        now=now,
                        expected_org_id=oid,
                    )
                )
            except InvalidHoldStateError:
                continue
        return swept
