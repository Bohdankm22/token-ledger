"""Pre-flight credit reservation engine (HOLD -> SETTLE / RELEASE / EXPIRE).

Applies payment-card authorization-hold semantics to streaming LLM & agentic AI calls:
1. Before launching an LLM call, reserve worst-case estimated budget (`HOLD`),
   moving funds from `org:{id}:prepaid_credits` -> `org:{id}:held_credits`.
2. When the stream finishes, atomically `SETTLE` exact token cost:
   - If actual <= held: credit `sys:usage_revenue` with actual and release surplus back to prepaid.
   - If actual > held: consume the full hold + draw additional prepaid/postpaid funds for overage.
   - If actual == 0: cleanly release the entire hold back to prepaid.
3. If the client crashes or cancels before settlement, `RELEASE` or the TTL `sweep_expired_holds`
   job returns held funds to `org:{id}:prepaid_credits` so customer balances are never stranded.
"""

from __future__ import annotations

import uuid
from datetime import UTC, datetime, timedelta

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from token_ledger.credits_service import CreditsService
from token_ledger.db import Database
from token_ledger.errors import (
    EntityNotFoundError,
    HoldOwnershipError,
    InsufficientCreditsError,
    InvalidHoldStateError,
    OrganizationFrozenError,
)
from token_ledger.ledger_service import (
    SYS_USAGE_REVENUE,
    LedgerService,
    PostingLine,
    org_held_account,
    org_postpaid_ar_account,
    org_prepaid_account,
)
from token_ledger.models import CreditHold, Organization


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
    ) -> None:
        self.db = db
        self.ledger = ledger
        self.credits = credits
        self.default_ttl_seconds = default_ttl_seconds

    async def place_hold(
        self,
        *,
        org_id: str,
        model: str,
        estimated_max_nanos: int,
        idempotency_key: str,
        ttl_seconds: int | None = None,
        now: datetime | None = None,
    ) -> CreditHold:
        if estimated_max_nanos <= 0:
            raise ValueError("estimated_max_nanos must be positive")

        ts = _norm(now) if now is not None else _utcnow()
        ttl = ttl_seconds if ttl_seconds is not None else self.default_ttl_seconds
        prepaid_acc_id = org_prepaid_account(org_id)
        held_acc_id = org_held_account(org_id)

        async with self.db.transaction(lock_keys=[org_id, prepaid_acc_id, held_acc_id]) as session:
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

            # Lazily sweep expired grants before checking spendable balance
            await self.credits.expire_org_grants_in_tx(session, org_id=org_id, as_of=ts)

            accs = await self.ledger.lock_accounts(session, [prepaid_acc_id, held_acc_id])
            available_prepaid = accs[prepaid_acc_id].balance_nanos
            if available_prepaid < estimated_max_nanos:
                raise InsufficientCreditsError(
                    f"Insufficient prepaid credits for hold on {org_id}: "
                    f"requested={estimated_max_nanos}, available={available_prepaid}"
                )

            entry = await self.ledger.post_entry_in_tx(
                session,
                entry_type="CREDIT_HOLD_PLACE",
                description=f"Pre-flight credit hold for {model} ({org_id})",
                org_id=org_id,
                idempotency_key=f"hold_place:{idempotency_key}",
                effective_at=ts,
                lines=[
                    PostingLine(prepaid_acc_id, "DEBIT", estimated_max_nanos),
                    PostingLine(held_acc_id, "CREDIT", estimated_max_nanos),
                ],
            )
            hold = CreditHold(
                id=f"hld_{uuid.uuid4().hex[:16]}",
                idempotency_key=idempotency_key,
                org_id=org_id,
                model=model,
                held_nanos=estimated_max_nanos,
                settled_nanos=0,
                status="ACTIVE",
                hold_journal_id=entry.id,
                expires_at=ts + timedelta(seconds=ttl),
                created_at=ts,
            )
            session.add(hold)
            await session.flush()
            return hold

    async def settle_hold_in_tx(
        self,
        session: AsyncSession,
        *,
        hold_id: str,
        actual_cost_nanos: int,
        reference_id: str,
        effective_at: datetime | None = None,
        expected_org_id: str | None = None,
    ) -> tuple[CreditHold, str]:
        """Atomically settle an ACTIVE hold inside an existing transaction."""
        if actual_cost_nanos < 0:
            raise ValueError("actual_cost_nanos cannot be negative")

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

        if actual_cost_nanos == 0:
            # Release full hold back to prepaid
            entry = await self.ledger.post_entry_in_tx(
                session,
                entry_type="CREDIT_HOLD_SETTLE_ZERO",
                description=f"Zero-cost settlement release for hold {hold.id}",
                org_id=org_id,
                reference_id=reference_id,
                idempotency_key=f"hold_settle:{hold.id}",
                effective_at=ts,
                lines=[
                    PostingLine(held_acc_id, "DEBIT", hold.held_nanos),
                    PostingLine(prepaid_acc_id, "CREDIT", hold.held_nanos),
                ],
            )
            hold.settled_nanos = 0
            hold.status = "SETTLED"
            hold.settlement_journal_id = entry.id
            hold.resolved_at = ts
            await session.flush()
            await self.credits.expire_org_grants_in_tx(session, org_id=org_id, as_of=ts)
            return hold, entry.id

        # Allocate FIFO grants valid when the hold was authorized (`hold.created_at`);
        # permit capturing already-authorized ACTIVE holds even if org froze mid-stream.
        alloc = await self.credits.allocate_usage_funding_in_tx(
            session,
            org_id=org_id,
            amount_nanos=actual_cost_nanos,
            as_of=ts,
            allow_postpaid=True,
            from_held_nanos=hold.held_nanos,
            allow_frozen_settlement=True,
            grant_validity_as_of=_norm(hold.created_at),
        )

        lines: list[PostingLine] = [
            PostingLine(held_acc_id, "DEBIT", hold.held_nanos),
            PostingLine(SYS_USAGE_REVENUE, "CREDIT", actual_cost_nanos),
        ]
        # Reconcile held_nanos vs prepaid_nanos actually consumed
        if alloc.prepaid_nanos < hold.held_nanos:
            surplus = hold.held_nanos - alloc.prepaid_nanos
            lines.append(PostingLine(prepaid_acc_id, "CREDIT", surplus))
        elif alloc.prepaid_nanos > hold.held_nanos:
            extra_prepaid = alloc.prepaid_nanos - hold.held_nanos
            lines.append(PostingLine(prepaid_acc_id, "DEBIT", extra_prepaid))

        if alloc.postpaid_nanos > 0:
            lines.append(PostingLine(postpaid_acc_id, "DEBIT", alloc.postpaid_nanos))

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
        if alloc.prepaid_nanos < hold.held_nanos:
            await self.credits.expire_org_grants_in_tx(session, org_id=org_id, as_of=ts)
        return hold, entry.id

    async def settle_hold(
        self,
        *,
        hold_id: str,
        actual_cost_nanos: int,
        reference_id: str = "manual_settlement",
        effective_at: datetime | None = None,
        expected_org_id: str | None = None,
    ) -> CreditHold:
        # Look up org_id first for deterministic lock keys
        async with self.db.session_factory() as s:
            h = await s.get(CreditHold, hold_id)
            if h is None:
                raise EntityNotFoundError(f"Hold not found: {hold_id}")
            org_id = h.org_id

        lock_keys = [
            org_id,
            hold_id,
            org_prepaid_account(org_id),
            org_held_account(org_id),
            org_postpaid_ar_account(org_id),
            SYS_USAGE_REVENUE,
        ]
        async with self.db.transaction(lock_keys=lock_keys) as session:
            hold, _ = await self.settle_hold_in_tx(
                session,
                hold_id=hold_id,
                actual_cost_nanos=actual_cost_nanos,
                reference_id=reference_id,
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
        async with self.db.session_factory() as s:
            h = await s.get(CreditHold, hold_id)
            if h is None:
                raise EntityNotFoundError(f"Hold not found: {hold_id}")
            org_id = h.org_id

        prepaid_acc_id = org_prepaid_account(org_id)
        held_acc_id = org_held_account(org_id)
        async with self.db.transaction(
            lock_keys=[org_id, hold_id, prepaid_acc_id, held_acc_id]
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
            entry = await self.ledger.post_entry_in_tx(
                session,
                entry_type=f"CREDIT_HOLD_{target_status}",
                description=f"Hold {hold.id} {target_status.lower()} ({reason})",
                org_id=org_id,
                reference_id=hold.id,
                idempotency_key=f"hold_release:{hold.id}",
                effective_at=ts,
                lines=[
                    PostingLine(held_acc_id, "DEBIT", hold.held_nanos),
                    PostingLine(prepaid_acc_id, "CREDIT", hold.held_nanos),
                ],
            )
            hold.status = target_status
            hold.settlement_journal_id = entry.id
            hold.resolved_at = ts
            await session.flush()
            await self.credits.expire_org_grants_in_tx(session, org_id=hold.org_id, as_of=ts)
            return hold

    async def sweep_expired_holds(self, as_of: datetime | None = None) -> list[CreditHold]:
        """Expire all ACTIVE holds whose `expires_at <= as_of`, returning funds to prepaid."""
        now = _norm(as_of) if as_of is not None else _utcnow()
        async with self.db.session_factory() as session:
            active_holds = (
                (await session.execute(select(CreditHold).where(CreditHold.status == "ACTIVE")))
                .scalars()
                .all()
            )
            expired_ids = [h.id for h in active_holds if _norm(h.expires_at) <= now]

        swept: list[CreditHold] = []
        for hid in expired_ids:
            try:
                swept.append(
                    await self.release_hold(
                        hold_id=hid, reason="ttl_expired", mark_expired=True, now=now
                    )
                )
            except InvalidHoldStateError:
                # Hold was concurrently settled right before sweep locked it — safe no-op
                continue
        return swept
