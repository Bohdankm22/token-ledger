"""Credit grants, FIFO expiration drawdown, grant expiry sweeper, and spend-cap circuit breaker."""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from datetime import UTC, datetime

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from token_ledger.db import Database
from token_ledger.errors import (
    EntityNotFoundError,
    InsufficientCreditsError,
    InvalidRequestError,
    OrganizationFrozenError,
    SpendCapExceededError,
)
from token_ledger.ledger_service import (
    SYS_EXPIRED_CREDIT_BREAKAGE,
    SYS_PROMO_EXPENSE,
    LedgerService,
    PostingLine,
    org_postpaid_ar_account,
    org_prepaid_account,
)
from token_ledger.models import CreditGrant, CreditHold, Organization


def _utcnow() -> datetime:
    return datetime.now(UTC)


def _norm(dt: datetime | None) -> datetime | None:
    if dt is None:
        return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=UTC)
    return dt.astimezone(UTC)


@dataclass(frozen=True)
class FundingAllocation:
    prepaid_nanos: int
    postpaid_nanos: int
    grants_debited: list[tuple[str, int]]


@dataclass(frozen=True)
class GrantExpirationResult:
    grant_id: str
    org_id: str
    expired_nanos: int
    journal_entry_id: str


class CreditsService:
    def __init__(self, db: Database, ledger: LedgerService) -> None:
        self.db = db
        self.ledger = ledger

    async def grant_credits(
        self,
        *,
        org_id: str,
        amount_nanos: int,
        grant_type: str = "PREPAID",
        expires_at: datetime | None = None,
        idempotency_key: str | None = None,
        reference_id: str | None = None,
        effective_at: datetime | None = None,
    ) -> CreditGrant:
        if amount_nanos <= 0:
            raise InvalidRequestError("Grant amount must be positive")
        if grant_type not in ("PREPAID", "PROMOTIONAL"):
            raise InvalidRequestError(f"Unsupported grant_type: {grant_type}")

        routing_key = idempotency_key or reference_id or f"grant:{org_id}:{uuid.uuid4().hex}"
        debit_account = (
            SYS_PROMO_EXPENSE
            if grant_type == "PROMOTIONAL"
            else self.ledger.stripe_clearing_shard(routing_key)
        )
        credit_account = org_prepaid_account(org_id)
        priority = 1 if grant_type == "PROMOTIONAL" else 10
        eff = _norm(effective_at) or _utcnow()

        async with self.db.transaction(
            lock_keys=[org_id, debit_account, credit_account]
        ) as session:
            org = await session.get(Organization, org_id)
            if org is None:
                raise EntityNotFoundError(f"Organization not found: {org_id}")

            entry = await self.ledger.post_entry_in_tx(
                session,
                entry_type=f"CREDIT_GRANT_{grant_type}",
                description=f"{grant_type.title()} credit grant for {org_id}",
                org_id=org_id,
                reference_id=reference_id,
                idempotency_key=idempotency_key,
                effective_at=eff,
                lines=[
                    PostingLine(debit_account, "DEBIT", amount_nanos),
                    PostingLine(credit_account, "CREDIT", amount_nanos),
                ],
            )
            existing_grant = (
                await session.execute(
                    select(CreditGrant).where(CreditGrant.journal_entry_id == entry.id)
                )
            ).scalar_one_or_none()
            if existing_grant is not None:
                return existing_grant

            grant = CreditGrant(
                id=f"cg_{uuid.uuid4().hex[:16]}",
                org_id=org_id,
                grant_type=grant_type,
                priority=priority,
                initial_nanos=amount_nanos,
                remaining_nanos=amount_nanos,
                effective_at=eff,
                expires_at=_norm(expires_at),
                journal_entry_id=entry.id,
            )
            session.add(grant)
            await session.flush()
            return grant

    async def expire_org_grants_in_tx(
        self,
        session: AsyncSession,
        *,
        org_id: str,
        as_of: datetime | None = None,
    ) -> list[GrantExpirationResult]:
        """Reverse expired grants out of `org:<id>:prepaid_credits` up to unheld prepaid balance.

        Preserves `prepaid + held == SUM(credit_grants.remaining_nanos)` and prevents expired
        promotional grants from authorizing new holds or causing infinite free-compute loops.
        """
        now = _norm(as_of) or _utcnow()
        stmt = (
            select(CreditGrant)
            .where(
                CreditGrant.org_id == org_id,
                CreditGrant.remaining_nanos > 0,
                CreditGrant.expires_at.is_not(None),
                CreditGrant.expires_at <= now,
            )
            .order_by(CreditGrant.expires_at.asc(), CreditGrant.created_at.asc())
        )
        if not self.db.is_sqlite:
            stmt = stmt.with_for_update()

        expired_grants = list((await session.execute(stmt)).scalars().all())
        if not expired_grants:
            return []

        prepaid_acc_id = org_prepaid_account(org_id)
        accs = await self.ledger.lock_accounts(session, [prepaid_acc_id])
        unheld_prepaid = max(0, accs[prepaid_acc_id].balance_nanos)
        if unheld_prepaid <= 0:
            return []

        results: list[GrantExpirationResult] = []
        for g in expired_grants:
            if unheld_prepaid <= 0:
                break
            expire_amt = min(g.remaining_nanos, unheld_prepaid)
            if expire_amt <= 0:
                continue
            contra_account = (
                SYS_PROMO_EXPENSE if g.grant_type == "PROMOTIONAL" else SYS_EXPIRED_CREDIT_BREAKAGE
            )
            g.remaining_nanos -= expire_amt
            unheld_prepaid -= expire_amt
            entry = await self.ledger.post_entry_in_tx(
                session,
                entry_type="CREDIT_GRANT_EXPIRED",
                description=f"Expired {g.grant_type.lower()} grant {g.id} for {org_id}",
                org_id=org_id,
                reference_id=g.id,
                effective_at=now,
                lines=[
                    PostingLine(prepaid_acc_id, "DEBIT", expire_amt),
                    PostingLine(contra_account, "CREDIT", expire_amt),
                ],
                locked_accounts=accs,
            )
            results.append(
                GrantExpirationResult(
                    grant_id=g.id,
                    org_id=org_id,
                    expired_nanos=expire_amt,
                    journal_entry_id=entry.id,
                )
            )
        await session.flush()
        return results

    async def sweep_expired_grants(
        self, as_of: datetime | None = None
    ) -> list[GrantExpirationResult]:
        """Sweep all organizations with expired grants whose `expires_at <= as_of`."""
        now = _norm(as_of) or _utcnow()
        async with self.db.session_factory() as session:
            org_ids = (
                (
                    await session.execute(
                        select(CreditGrant.org_id)
                        .distinct()
                        .where(
                            CreditGrant.remaining_nanos > 0,
                            CreditGrant.expires_at.is_not(None),
                            CreditGrant.expires_at <= now,
                        )
                    )
                )
                .scalars()
                .all()
            )

        swept: list[GrantExpirationResult] = []
        for org_id in org_ids:
            lock_keys = [
                org_id,
                org_prepaid_account(org_id),
                SYS_PROMO_EXPENSE,
                SYS_EXPIRED_CREDIT_BREAKAGE,
            ]
            async with self.db.transaction(lock_keys=lock_keys) as session:
                swept.extend(await self.expire_org_grants_in_tx(session, org_id=org_id, as_of=now))
        return swept

    async def offset_excess_ar_from_prepaid_in_tx(
        self,
        session: AsyncSession,
        *,
        org_id: str,
        effective_at: datetime | None = None,
    ) -> int:
        """If `postpaid_ar` exceeds `postpaid_credit_limit_nanos` (e.g., refund under active hold),
        automatically apply newly available unheld `PREPAID` credits toward the deficit.
        """
        org = await session.get(Organization, org_id)
        if org is None:
            return 0
        ar_acc_id = org_postpaid_ar_account(org_id)
        prepaid_acc_id = org_prepaid_account(org_id)
        accs = await self.ledger.lock_accounts(session, [ar_acc_id, prepaid_acc_id])

        excess_ar = max(0, accs[ar_acc_id].balance_nanos - org.postpaid_credit_limit_nanos)
        unheld_prepaid = max(0, accs[prepaid_acc_id].balance_nanos)
        if excess_ar <= 0 or unheld_prepaid <= 0:
            return 0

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
        grants = list((await session.execute(stmt)).scalars().all())
        prepaid_grant_sum = sum(g.remaining_nanos for g in grants)
        offset = min(excess_ar, unheld_prepaid, prepaid_grant_sum)
        if offset <= 0:
            return 0

        rem = offset
        for g in grants:
            if rem <= 0:
                break
            cut = min(g.remaining_nanos, rem)
            g.remaining_nanos -= cut
            rem -= cut

        await self.ledger.post_entry_in_tx(
            session,
            entry_type="AR_PREPAID_OFFSET",
            description=f"Auto-offset refund/AR deficit from released prepaid credits for {org_id}",
            org_id=org_id,
            effective_at=_norm(effective_at) or _utcnow(),
            lines=[
                PostingLine(prepaid_acc_id, "DEBIT", offset),
                PostingLine(ar_acc_id, "CREDIT", offset),
            ],
            locked_accounts=accs,
        )
        return offset

    async def allocate_usage_funding_in_tx(
        self,
        session: AsyncSession,
        *,
        org_id: str,
        amount_nanos: int,
        as_of: datetime | None = None,
        allow_postpaid: bool = True,
        from_held_nanos: int = 0,
        from_held_postpaid_nanos: int = 0,
        allow_frozen_settlement: bool = False,
        grant_validity_as_of: datetime | None = None,
    ) -> FundingAllocation:
        """Allocate exact funding for `amount_nanos`:
        1. Reject frozen orgs on new/unheld charges (allow settling already-authorized holds).
        2. Lazily expire past-due grants on unheld charges.
        3. Drawdown CreditGrants FIFO (promotional first, earliest expiry first).
        4. Spill shortfall to postpaid AR within available postpaid credit headroom.
        5. Enforce hard `spend_limit_nanos` across total cumulative spend (prepaid + postpaid).
        """
        now = _norm(as_of) or _utcnow()
        grant_cutoff = _norm(grant_validity_as_of) or now

        org = await session.get(Organization, org_id)
        if org is None:
            raise EntityNotFoundError(f"Organization not found: {org_id}")
        if org.is_frozen and not allow_frozen_settlement:
            raise OrganizationFrozenError(f"Organization {org_id} is frozen.")

        # On unheld usage, lazily sweep expired grants so expired promo balances cannot be spent
        if from_held_nanos == 0 and from_held_postpaid_nanos == 0:
            await self.expire_org_grants_in_tx(session, org_id=org_id, as_of=now)

        prepaid_acc_id = org_prepaid_account(org_id)
        postpaid_acc_id = org_postpaid_ar_account(org_id)
        accs = await self.ledger.lock_accounts(session, [prepaid_acc_id, postpaid_acc_id])

        # Hard spend cap applies to cumulative org usage + active holds (both prepaid and postpaid)
        if not allow_frozen_settlement and org.spend_limit_nanos > 0:
            active_org_holds = int(
                (
                    await session.execute(
                        select(func.coalesce(func.sum(CreditHold.held_nanos), 0)).where(
                            CreditHold.org_id == org_id,
                            CreditHold.status == "ACTIVE",
                        )
                    )
                ).scalar_one()
                or 0
            )
            if org.cumulative_spend_nanos + active_org_holds + amount_nanos > org.spend_limit_nanos:
                raise SpendCapExceededError(
                    f"Org {org_id} hit hard spend cap ({org.spend_limit_nanos} nanos)."
                )

        # Available prepaid backing includes any active prepaid hold being settled right now
        available_prepaid = max(0, accs[prepaid_acc_id].balance_nanos) + from_held_nanos
        prepaid_portion = min(amount_nanos, available_prepaid)
        postpaid_portion = amount_nanos - prepaid_portion

        if postpaid_portion > 0:
            if not allow_postpaid:
                raise InsufficientCreditsError(
                    f"Org {org_id} has insufficient prepaid credits "
                    f"(needed={amount_nanos}, available={available_prepaid})."
                )
            active_held_postpaid = int(
                (
                    await session.execute(
                        select(func.coalesce(func.sum(CreditHold.held_postpaid_nanos), 0)).where(
                            CreditHold.org_id == org_id,
                            CreditHold.status == "ACTIVE",
                        )
                    )
                ).scalar_one()
                or 0
            )
            other_held_postpaid = max(0, active_held_postpaid - from_held_postpaid_nanos)
            remaining_credit_line = (
                org.postpaid_credit_limit_nanos
                - accs[postpaid_acc_id].balance_nanos
                - other_held_postpaid
            )
            if postpaid_portion > remaining_credit_line:
                raise InsufficientCreditsError(
                    f"Org {org_id} exceeded prepaid + postpaid limit "
                    f"(needed={amount_nanos}, prepaid={available_prepaid}, "
                    f"remaining_postpaid={remaining_credit_line})."
                )

        # FIFO drawdown across active grants valid as of `grant_cutoff`
        stmt = (
            select(CreditGrant)
            .where(CreditGrant.org_id == org_id, CreditGrant.remaining_nanos > 0)
            .order_by(CreditGrant.priority.asc(), CreditGrant.created_at.asc())
        )
        if not self.db.is_sqlite:
            stmt = stmt.with_for_update()

        grants = list((await session.execute(stmt)).scalars().all())
        active_grants = [
            g
            for g in grants
            if g.expires_at is None or _norm(g.expires_at) > grant_cutoff  # type: ignore[operator]
        ]
        active_grants.sort(
            key=lambda g: (
                g.priority,
                _norm(g.expires_at)
                if g.expires_at is not None
                else datetime.max.replace(tzinfo=UTC),
                _norm(g.created_at) or now,
            )
        )

        to_draw = prepaid_portion
        debited: list[tuple[str, int]] = []
        for g in active_grants:
            if to_draw <= 0:
                break
            take = min(g.remaining_nanos, to_draw)
            g.remaining_nanos -= take
            to_draw -= take
            debited.append((g.id, take))

        if to_draw > 0:
            raise InsufficientCreditsError(
                f"Org {org_id} lacks unexpired credit grants to cover {prepaid_portion} nanos "
                f"(shortfall={to_draw})."
            )

        await session.flush()
        return FundingAllocation(
            prepaid_nanos=prepaid_portion,
            postpaid_nanos=postpaid_portion,
            grants_debited=debited,
        )

    async def list_grants(self, org_id: str) -> list[CreditGrant]:
        async with self.db.session_factory() as session:
            rows = (
                (
                    await session.execute(
                        select(CreditGrant)
                        .where(CreditGrant.org_id == org_id)
                        .order_by(CreditGrant.priority.asc(), CreditGrant.created_at.asc())
                    )
                )
                .scalars()
                .all()
            )
            return list(rows)
