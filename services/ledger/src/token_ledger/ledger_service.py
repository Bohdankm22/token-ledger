"""Core double-entry bookkeeping engine with deadlock-free account lock ordering."""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from datetime import UTC, datetime

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from token_ledger.db import Database
from token_ledger.errors import EntityNotFoundError, UnbalancedEntryError
from token_ledger.models import CreditHold, JournalEntry, LedgerAccount, LedgerLine, Organization

SYS_STRIPE_CLEARING = "sys:stripe_clearing"
SYS_PROMO_EXPENSE = "sys:promo_marketing_expense"
SYS_USAGE_REVENUE = "sys:usage_revenue"
SYS_CHARGEBACK_LOSS = "sys:chargeback_loss"
SYS_REFUND_CONTRA_REVENUE = "sys:refund_contra_revenue"
SYS_EXPIRED_CREDIT_BREAKAGE = "sys:expired_credit_breakage"

SYSTEM_ACCOUNTS: list[tuple[str, str, str]] = [
    (SYS_STRIPE_CLEARING, "ASSET", "DEBIT"),
    (SYS_PROMO_EXPENSE, "EXPENSE", "DEBIT"),
    (SYS_USAGE_REVENUE, "REVENUE", "CREDIT"),
    (SYS_CHARGEBACK_LOSS, "EXPENSE", "DEBIT"),
    (SYS_REFUND_CONTRA_REVENUE, "EXPENSE", "DEBIT"),
    (SYS_EXPIRED_CREDIT_BREAKAGE, "REVENUE", "CREDIT"),
]


def org_prepaid_account(org_id: str) -> str:
    return f"org:{org_id}:prepaid_credits"


def org_held_account(org_id: str) -> str:
    return f"org:{org_id}:held_credits"


def org_postpaid_ar_account(org_id: str) -> str:
    return f"org:{org_id}:postpaid_ar"


def org_disputed_ar_account(org_id: str) -> str:
    return f"org:{org_id}:disputed_ar"


@dataclass(frozen=True)
class PostingLine:
    account_id: str
    side: str  # "DEBIT" | "CREDIT"
    amount_nanos: int


def _utcnow() -> datetime:
    return datetime.now(UTC)


def _normalize_dt(dt: datetime | None) -> datetime:
    if dt is None:
        return _utcnow()
    if dt.tzinfo is None:
        return dt.replace(tzinfo=UTC)
    return dt.astimezone(UTC)


class LedgerService:
    def __init__(self, db: Database) -> None:
        self.db = db

    async def bootstrap_system_accounts(self) -> None:
        async with self.db.transaction(lock_keys=[a[0] for a in SYSTEM_ACCOUNTS]) as session:
            for acc_id, acc_type, normal_side in SYSTEM_ACCOUNTS:
                existing = await session.get(LedgerAccount, acc_id)
                if existing is None:
                    session.add(
                        LedgerAccount(
                            id=acc_id,
                            org_id=None,
                            account_type=acc_type,
                            normal_side=normal_side,
                            balance_nanos=0,
                            version=0,
                        )
                    )

    async def create_organization(
        self,
        *,
        org_id: str,
        name: str,
        spend_limit_nanos: int = 0,
        postpaid_credit_limit_nanos: int = 0,
        soft_alert_threshold_bps: int = 8000,
    ) -> Organization:
        acc_defs = [
            (org_prepaid_account(org_id), "LIABILITY", "CREDIT"),
            (org_held_account(org_id), "LIABILITY", "CREDIT"),
            (org_postpaid_ar_account(org_id), "ASSET", "DEBIT"),
            (org_disputed_ar_account(org_id), "ASSET", "DEBIT"),
        ]
        async with self.db.transaction(lock_keys=[org_id, *[a[0] for a in acc_defs]]) as session:
            org = await session.get(Organization, org_id)
            if org is None:
                org = Organization(
                    id=org_id,
                    name=name,
                    spend_limit_nanos=spend_limit_nanos,
                    postpaid_credit_limit_nanos=postpaid_credit_limit_nanos,
                    soft_alert_threshold_bps=soft_alert_threshold_bps,
                )
                session.add(org)
                await session.flush()

            for acc_id, acc_type, normal_side in acc_defs:
                if await session.get(LedgerAccount, acc_id) is None:
                    session.add(
                        LedgerAccount(
                            id=acc_id,
                            org_id=org_id,
                            account_type=acc_type,
                            normal_side=normal_side,
                            balance_nanos=0,
                            version=0,
                        )
                    )
            return org

    async def lock_accounts(
        self, session: AsyncSession, account_ids: list[str]
    ) -> dict[str, LedgerAccount]:
        """Load and row-lock accounts in deterministic sorted order to prevent deadlocks."""
        ordered_ids = sorted(set(account_ids))
        stmt = (
            select(LedgerAccount)
            .where(LedgerAccount.id.in_(ordered_ids))
            .order_by(LedgerAccount.id.asc())
        )
        if not self.db.is_sqlite:
            stmt = stmt.with_for_update()

        rows = (await session.execute(stmt)).scalars().all()
        found = {a.id: a for a in rows}
        missing = [aid for aid in ordered_ids if aid not in found]
        if missing:
            raise EntityNotFoundError(f"Ledger accounts not found: {missing}")
        return found

    async def post_entry_in_tx(
        self,
        session: AsyncSession,
        *,
        entry_type: str,
        description: str,
        lines: list[PostingLine],
        org_id: str | None = None,
        reference_id: str | None = None,
        idempotency_key: str | None = None,
        effective_at: datetime | None = None,
    ) -> JournalEntry:
        """Atomically validate and post a balanced double-entry journal within an active tx."""
        if len(lines) < 2:
            raise UnbalancedEntryError("A double-entry journal requires at least two lines.")

        total_debits = 0
        total_credits = 0
        for line in lines:
            if line.amount_nanos <= 0:
                raise UnbalancedEntryError(
                    f"Ledger line amount must be positive, got {line.amount_nanos}"
                )
            if line.side == "DEBIT":
                total_debits += line.amount_nanos
            elif line.side == "CREDIT":
                total_credits += line.amount_nanos
            else:
                raise UnbalancedEntryError(f"Invalid ledger side: {line.side}")

        if total_debits != total_credits:
            raise UnbalancedEntryError(
                f"Journal entry unbalanced: debits={total_debits} != credits={total_credits}"
            )

        if idempotency_key is not None:
            existing = (
                await session.execute(
                    select(JournalEntry).where(JournalEntry.idempotency_key == idempotency_key)
                )
            ).scalar_one_or_none()
            if existing is not None:
                return existing

        accounts = await self.lock_accounts(session, [line.account_id for line in lines])
        entry = JournalEntry(
            id=f"je_{uuid.uuid4().hex[:20]}",
            idempotency_key=idempotency_key,
            entry_type=entry_type,
            org_id=org_id,
            reference_id=reference_id,
            description=description,
            effective_at=_normalize_dt(effective_at),
        )
        session.add(entry)
        await session.flush()

        for line in lines:
            acc = accounts[line.account_id]
            delta = line.amount_nanos if line.side == acc.normal_side else -line.amount_nanos
            acc.balance_nanos += delta
            session.add(
                LedgerLine(
                    journal_entry_id=entry.id,
                    account_id=acc.id,
                    side=line.side,
                    amount_nanos=line.amount_nanos,
                )
            )
        await session.flush()
        return entry

    async def get_account_balance(self, account_id: str) -> int:
        async with self.db.session_factory() as session:
            acc = await session.get(LedgerAccount, account_id)
            if acc is None:
                raise EntityNotFoundError(f"Account not found: {account_id}")
            return acc.balance_nanos

    async def get_point_in_time_balance(self, account_id: str, as_of: datetime) -> int:
        """Reconstruct exact historical balance at `as_of` from immutable ledger lines."""
        cutoff = _normalize_dt(as_of)
        async with self.db.session_factory() as session:
            acc = await session.get(LedgerAccount, account_id)
            if acc is None:
                raise EntityNotFoundError(f"Account not found: {account_id}")
            rows = (
                await session.execute(
                    select(LedgerLine.side, LedgerLine.amount_nanos, JournalEntry.effective_at)
                    .join(JournalEntry, LedgerLine.journal_entry_id == JournalEntry.id)
                    .where(LedgerLine.account_id == account_id)
                )
            ).all()
            bal = 0
            for side, amt, eff in rows:
                if _normalize_dt(eff) <= cutoff:
                    bal += amt if side == acc.normal_side else -amt
            return bal

    async def get_org_summary(self, org_id: str) -> dict[str, int | bool | str]:
        async with self.db.session_factory() as session:
            org = await session.get(Organization, org_id)
            if org is None:
                raise EntityNotFoundError(f"Organization not found: {org_id}")
            accs = (
                (await session.execute(select(LedgerAccount).where(LedgerAccount.org_id == org_id)))
                .scalars()
                .all()
            )
            by_id = {a.id: a.balance_nanos for a in accs}
            prepaid = by_id.get(org_prepaid_account(org_id), 0)
            held = by_id.get(org_held_account(org_id), 0)
            postpaid_ar = by_id.get(org_postpaid_ar_account(org_id), 0)
            disputed_ar = by_id.get(org_disputed_ar_account(org_id), 0)
            held_postpaid = int(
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
            remaining_postpaid = max(
                0, org.postpaid_credit_limit_nanos - postpaid_ar - held_postpaid
            )
            ar_deficit = max(0, postpaid_ar - org.postpaid_credit_limit_nanos)
            available_spend = max(0, prepaid - ar_deficit) + remaining_postpaid
            soft_alert = org.spend_limit_nanos > 0 and (org.cumulative_spend_nanos * 10_000) >= (
                org.spend_limit_nanos * org.soft_alert_threshold_bps
            )
            return {
                "org_id": org.id,
                "name": org.name,
                "is_frozen": org.is_frozen,
                "prepaid_credits_nanos": prepaid,
                "held_credits_nanos": held,
                "held_postpaid_nanos": held_postpaid,
                "postpaid_ar_nanos": postpaid_ar,
                "disputed_ar_nanos": disputed_ar,
                "postpaid_credit_limit_nanos": org.postpaid_credit_limit_nanos,
                "spend_limit_nanos": org.spend_limit_nanos,
                "cumulative_spend_nanos": org.cumulative_spend_nanos,
                "soft_alert_triggered": soft_alert,
                "available_to_spend_nanos": available_spend,
            }

    async def verify_global_invariants(self) -> dict[str, int | bool]:
        """Verify fundamental double-entry accounting identities across the entire ledger."""
        async with self.db.session_factory() as session:
            lines = (await session.execute(select(LedgerLine))).scalars().all()
            total_debits = sum(ln.amount_nanos for ln in lines if ln.side == "DEBIT")
            total_credits = sum(ln.amount_nanos for ln in lines if ln.side == "CREDIT")

            # Also verify every account's materialized balance matches replay of its lines
            accs = (await session.execute(select(LedgerAccount))).scalars().all()
            replayed: dict[str, int] = {a.id: 0 for a in accs}
            normals = {a.id: a.normal_side for a in accs}
            for ln in lines:
                delta = ln.amount_nanos if ln.side == normals[ln.account_id] else -ln.amount_nanos
                replayed[ln.account_id] += delta

            materialized_drift = sum(abs(a.balance_nanos - replayed[a.id]) for a in accs)
            return {
                "balanced": (total_debits == total_credits) and (materialized_drift == 0),
                "total_debits_nanos": total_debits,
                "total_credits_nanos": total_credits,
                "imbalance_nanos": total_debits - total_credits,
                "materialized_drift_nanos": materialized_drift,
                "line_count": len(lines),
            }
