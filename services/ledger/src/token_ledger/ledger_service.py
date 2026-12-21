"""Core double-entry bookkeeping engine with deadlock-free account lock ordering."""

from __future__ import annotations

import hashlib
import uuid
from dataclasses import dataclass
from datetime import UTC, datetime

from sqlalchemy import case, func, or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from token_ledger.db import Database
from token_ledger.errors import EntityNotFoundError, InvalidRequestError, UnbalancedEntryError
from token_ledger.models import CreditHold, JournalEntry, LedgerAccount, LedgerLine, Organization

SYS_STRIPE_CLEARING = "sys:stripe_clearing"
SYS_PROMO_EXPENSE = "sys:promo_marketing_expense"
SYS_USAGE_REVENUE = "sys:usage_revenue"
SYS_INFERENCE_COGS = "sys:inference_cogs"
SYS_PROVIDER_PAYABLE = "sys:provider_payable"
SYS_CHARGEBACK_LOSS = "sys:chargeback_loss"
SYS_REFUND_CONTRA_REVENUE = "sys:refund_contra_revenue"
SYS_EXPIRED_CREDIT_BREAKAGE = "sys:expired_credit_breakage"

DEFAULT_USAGE_REVENUE_SHARDS = 64
DEFAULT_STRIPE_CLEARING_SHARDS = 16

SYSTEM_ACCOUNTS: list[tuple[str, str, str]] = [
    (SYS_STRIPE_CLEARING, "ASSET", "DEBIT"),
    (SYS_PROMO_EXPENSE, "EXPENSE", "DEBIT"),
    (SYS_USAGE_REVENUE, "REVENUE", "CREDIT"),
    (SYS_INFERENCE_COGS, "EXPENSE", "DEBIT"),
    (SYS_PROVIDER_PAYABLE, "LIABILITY", "CREDIT"),
    (SYS_CHARGEBACK_LOSS, "EXPENSE", "DEBIT"),
    (SYS_REFUND_CONTRA_REVENUE, "EXPENSE", "DEBIT"),
    (SYS_EXPIRED_CREDIT_BREAKAGE, "REVENUE", "CREDIT"),
]

SYSTEM_ACCOUNT_META: dict[str, tuple[str, str]] = {
    acc_id: (acc_type, normal_side) for acc_id, acc_type, normal_side in SYSTEM_ACCOUNTS
}

SHARDED_USAGE_ACCOUNTS: tuple[str, ...] = (
    SYS_USAGE_REVENUE,
    SYS_INFERENCE_COGS,
    SYS_PROVIDER_PAYABLE,
)
SHARDED_SYSTEM_ACCOUNT_BASES: frozenset[str] = frozenset(
    (*SHARDED_USAGE_ACCOUNTS, SYS_STRIPE_CLEARING)
)


def deterministic_shard_index(routing_key: str, shard_count: int) -> int:
    """Compute cross-process deterministic shard index via SHA-256 (`0 <= idx < shard_count`)."""
    if shard_count <= 1:
        return 0
    digest = hashlib.sha256(routing_key.encode("utf-8")).digest()
    return int.from_bytes(digest[:8], "big") % shard_count


def format_sharded_account_id(base_account_id: str, shard_idx: int, shard_count: int) -> str:
    if shard_count <= 1:
        return base_account_id
    width = max(2, len(str(shard_count - 1)))
    return f"{base_account_id}:{shard_idx:0{width}d}"


def logical_system_account_id(account_id: str) -> str:
    """Map physical shard ID (`sys:usage_revenue:07`) back to its logical parent (`sys:usage_revenue`)."""
    for base in SHARDED_SYSTEM_ACCOUNT_BASES:
        if account_id == base or account_id.startswith(f"{base}:"):
            return base
    return account_id


def is_confidential_cogs_account(account_id: str) -> bool:
    return logical_system_account_id(account_id) in (SYS_INFERENCE_COGS, SYS_PROVIDER_PAYABLE)


def system_account_filter(column, base_account_id: str):  # type: ignore[no-untyped-def]
    """SQL predicate matching both a logical base system account and all of its `:NN` shards."""
    return or_(column == base_account_id, column.like(f"{base_account_id}:%"))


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
    def __init__(
        self,
        db: Database,
        *,
        usage_revenue_shards: int = DEFAULT_USAGE_REVENUE_SHARDS,
        stripe_clearing_shards: int = DEFAULT_STRIPE_CLEARING_SHARDS,
    ) -> None:
        if usage_revenue_shards < 1 or stripe_clearing_shards < 1:
            raise ValueError("Shard counts must be >= 1")
        self.db = db
        self.usage_revenue_shards = usage_revenue_shards
        self.stripe_clearing_shards = stripe_clearing_shards

    def usage_shard_accounts(self, routing_key: str) -> tuple[str, str, str]:
        """Deterministically route usage revenue, COGS, and provider payable to a co-located shard."""
        idx = deterministic_shard_index(routing_key, self.usage_revenue_shards)
        n = self.usage_revenue_shards
        return (
            format_sharded_account_id(SYS_USAGE_REVENUE, idx, n),
            format_sharded_account_id(SYS_INFERENCE_COGS, idx, n),
            format_sharded_account_id(SYS_PROVIDER_PAYABLE, idx, n),
        )

    def usage_revenue_shard(self, routing_key: str) -> str:
        idx = deterministic_shard_index(routing_key, self.usage_revenue_shards)
        return format_sharded_account_id(SYS_USAGE_REVENUE, idx, self.usage_revenue_shards)

    def stripe_clearing_shard(self, routing_key: str) -> str:
        idx = deterministic_shard_index(routing_key, self.stripe_clearing_shards)
        return format_sharded_account_id(SYS_STRIPE_CLEARING, idx, self.stripe_clearing_shards)

    def _expected_system_account_rows(self) -> list[tuple[str, str, str]]:
        rows: list[tuple[str, str, str]] = []
        for acc_id, acc_type, normal_side in SYSTEM_ACCOUNTS:
            # Always materialize the logical root account row as well as physical shard rows
            rows.append((acc_id, acc_type, normal_side))
            if acc_id in SHARDED_USAGE_ACCOUNTS and self.usage_revenue_shards > 1:
                for idx in range(self.usage_revenue_shards):
                    rows.append(
                        (
                            format_sharded_account_id(acc_id, idx, self.usage_revenue_shards),
                            acc_type,
                            normal_side,
                        )
                    )
            elif acc_id == SYS_STRIPE_CLEARING and self.stripe_clearing_shards > 1:
                for idx in range(self.stripe_clearing_shards):
                    rows.append(
                        (
                            format_sharded_account_id(acc_id, idx, self.stripe_clearing_shards),
                            acc_type,
                            normal_side,
                        )
                    )
        return rows

    async def bootstrap_system_accounts(self) -> None:
        expected = self._expected_system_account_rows()
        async with self.db.transaction(lock_keys=["bootstrap:system_accounts"]) as session:
            existing_ids = set(
                (
                    await session.execute(
                        select(LedgerAccount.id).where(LedgerAccount.org_id.is_(None))
                    )
                )
                .scalars()
                .all()
            )
            to_create = [
                LedgerAccount(
                    id=acc_id,
                    org_id=None,
                    account_type=acc_type,
                    normal_side=normal_side,
                    balance_nanos=0,
                    version=0,
                )
                for acc_id, acc_type, normal_side in expected
                if acc_id not in existing_ids
            ]
            if to_create:
                session.add_all(to_create)

    async def create_organization(
        self,
        *,
        org_id: str,
        name: str,
        spend_limit_nanos: int = 0,
        postpaid_credit_limit_nanos: int = 0,
        low_balance_threshold_nanos: int = 0,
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
                    cumulative_spend_nanos=0,
                    postpaid_credit_limit_nanos=postpaid_credit_limit_nanos,
                    low_balance_threshold_nanos=low_balance_threshold_nanos,
                    soft_alert_threshold_bps=soft_alert_threshold_bps,
                )
                session.add(org)
                await session.flush()
            else:
                if spend_limit_nanos > 0:
                    org.spend_limit_nanos = spend_limit_nanos
                if postpaid_credit_limit_nanos > 0:
                    org.postpaid_credit_limit_nanos = postpaid_credit_limit_nanos
                if low_balance_threshold_nanos > 0:
                    org.low_balance_threshold_nanos = low_balance_threshold_nanos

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

    async def set_organization_frozen(
        self,
        *,
        org_id: str,
        is_frozen: bool,
    ) -> tuple[Organization, bool]:
        """Set `org.is_frozen` and return `(org, newly_frozen)`."""
        async with self.db.transaction(lock_keys=[org_id]) as session:
            org = await session.get(Organization, org_id)
            if org is None:
                raise EntityNotFoundError(f"Organization not found: {org_id}")
            newly_frozen = is_frozen and not org.is_frozen
            org.is_frozen = is_frozen
            await session.flush()
            return org, newly_frozen

    async def update_organization_alerts(
        self,
        *,
        org_id: str,
        spend_limit_nanos: int | None = None,
        low_balance_threshold_nanos: int | None = None,
        soft_alert_threshold_bps: int | None = None,
    ) -> Organization:
        if spend_limit_nanos is not None and spend_limit_nanos < 0:
            raise InvalidRequestError("spend_limit_nanos must be >= 0.")
        if low_balance_threshold_nanos is not None and low_balance_threshold_nanos < 0:
            raise InvalidRequestError("low_balance_threshold_nanos must be >= 0.")
        if soft_alert_threshold_bps is not None and not (0 <= soft_alert_threshold_bps <= 10_000):
            raise InvalidRequestError("soft_alert_threshold_bps must be between 0 and 10000.")
        async with self.db.transaction(lock_keys=[org_id]) as session:
            org = await session.get(Organization, org_id)
            if org is None:
                raise EntityNotFoundError(f"Organization not found: {org_id}")
            if spend_limit_nanos is not None:
                org.spend_limit_nanos = spend_limit_nanos
            if low_balance_threshold_nanos is not None:
                org.low_balance_threshold_nanos = low_balance_threshold_nanos
            if soft_alert_threshold_bps is not None:
                org.soft_alert_threshold_bps = soft_alert_threshold_bps
            await session.flush()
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
        locked_accounts: dict[str, LedgerAccount] | None = None,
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

        needed_ids = sorted({line.account_id for line in lines})
        accounts: dict[str, LedgerAccount] = {}
        if locked_accounts:
            accounts.update(locked_accounts)
        unloaded_ids = [aid for aid in needed_ids if aid not in accounts]
        if unloaded_ids:
            accounts.update(await self.lock_accounts(session, unloaded_ids))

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
            if account_id in SHARDED_SYSTEM_ACCOUNT_BASES:
                row = (
                    await session.execute(
                        select(
                            func.count(LedgerAccount.id),
                            func.coalesce(func.sum(LedgerAccount.balance_nanos), 0),
                        ).where(system_account_filter(LedgerAccount.id, account_id))
                    )
                ).one()
                if int(row[0] or 0) == 0:
                    raise EntityNotFoundError(f"Account not found: {account_id}")
                return int(row[1] or 0)

            acc = await session.get(LedgerAccount, account_id)
            if acc is None:
                raise EntityNotFoundError(f"Account not found: {account_id}")
            return acc.balance_nanos

    async def get_point_in_time_balance(self, account_id: str, as_of: datetime) -> int:
        """Reconstruct exact historical balance at `as_of` via SQL aggregation (aggregates shards for logical bases)."""
        cutoff = _normalize_dt(as_of)
        async with self.db.session_factory() as session:
            if account_id in SHARDED_SYSTEM_ACCOUNT_BASES:
                cnt = int(
                    (
                        await session.execute(
                            select(func.count(LedgerAccount.id)).where(
                                system_account_filter(LedgerAccount.id, account_id)
                            )
                        )
                    ).scalar_one()
                    or 0
                )
                if cnt == 0:
                    raise EntityNotFoundError(f"Account not found: {account_id}")
                _, normal_side = SYSTEM_ACCOUNT_META[account_id]
                acc_predicate = system_account_filter(LedgerLine.account_id, account_id)
            else:
                acc = await session.get(LedgerAccount, account_id)
                if acc is None:
                    raise EntityNotFoundError(f"Account not found: {account_id}")
                normal_side = acc.normal_side
                acc_predicate = LedgerLine.account_id == account_id

            signed_amount = case(
                (LedgerLine.side == normal_side, LedgerLine.amount_nanos),
                else_=-LedgerLine.amount_nanos,
            )
            stmt = (
                select(func.coalesce(func.sum(signed_amount), 0))
                .join(JournalEntry, LedgerLine.journal_entry_id == JournalEntry.id)
                .where(
                    acc_predicate,
                    JournalEntry.effective_at <= cutoff,
                )
            )
            result = await session.execute(stmt)
            return int(result.scalar_one() or 0)

    async def get_aggregated_system_accounts_in_session(
        self, session: AsyncSession
    ) -> tuple[dict[str, int], dict[str, dict[str, int]]]:
        """Aggregate sharded system accounts into unified logical balances + per-base shard stats."""
        sys_rows = (
            (await session.execute(select(LedgerAccount).where(LedgerAccount.org_id.is_(None))))
            .scalars()
            .all()
        )
        logical_totals: dict[str, int] = {acc_id: 0 for acc_id, _, _ in SYSTEM_ACCOUNTS}
        shard_stats: dict[str, dict[str, int]] = {
            base: {"configured_shards": 0, "active_nonzero_shards": 0, "total_balance_nanos": 0}
            for base in sorted(SHARDED_SYSTEM_ACCOUNT_BASES)
        }
        for acc in sys_rows:
            logical_id = logical_system_account_id(acc.id)
            logical_totals[logical_id] = logical_totals.get(logical_id, 0) + acc.balance_nanos
            if logical_id in shard_stats and acc.id != logical_id:
                st = shard_stats[logical_id]
                st["configured_shards"] += 1
                st["total_balance_nanos"] += acc.balance_nanos
                if acc.balance_nanos != 0:
                    st["active_nonzero_shards"] += 1
        for base in shard_stats:
            if shard_stats[base]["configured_shards"] == 0:
                shard_stats[base]["configured_shards"] = 1
                shard_stats[base]["total_balance_nanos"] = logical_totals.get(base, 0)
                if logical_totals.get(base, 0) != 0:
                    shard_stats[base]["active_nonzero_shards"] = 1
        return logical_totals, shard_stats

    def _build_org_summary(
        self,
        org: Organization,
        by_id: dict[str, int],
        held_postpaid: int,
    ) -> dict[str, int | bool | str]:
        prepaid = by_id.get(org_prepaid_account(org.id), 0)
        held = by_id.get(org_held_account(org.id), 0)
        postpaid_ar = by_id.get(org_postpaid_ar_account(org.id), 0)
        disputed_ar = by_id.get(org_disputed_ar_account(org.id), 0)
        remaining_postpaid = max(0, org.postpaid_credit_limit_nanos - postpaid_ar - held_postpaid)
        # If an org has excess postpaid_ar above its credit limit (e.g. refund shortfall),
        # net spendable balance cannot exceed available headroom.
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
            "low_balance_threshold_nanos": org.low_balance_threshold_nanos,
            "soft_alert_threshold_bps": org.soft_alert_threshold_bps,
            "spend_limit_nanos": org.spend_limit_nanos,
            "cumulative_spend_nanos": org.cumulative_spend_nanos,
            "soft_alert_triggered": soft_alert,
            "available_to_spend_nanos": available_spend,
            "prepaid_credits_nanos_str": str(prepaid),
            "held_credits_nanos_str": str(held),
            "held_postpaid_nanos_str": str(held_postpaid),
            "postpaid_ar_nanos_str": str(postpaid_ar),
            "disputed_ar_nanos_str": str(disputed_ar),
            "available_to_spend_nanos_str": str(available_spend),
        }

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
            return self._build_org_summary(org, by_id, held_postpaid)

    async def list_org_summaries(
        self, *, limit: int = 50, offset: int = 0
    ) -> list[dict[str, int | bool | str]]:
        """Fetch paginated org summaries in 3 constant SQL queries (no N+1)."""
        async with self.db.session_factory() as session:
            orgs = (
                (
                    await session.execute(
                        select(Organization)
                        .order_by(Organization.created_at.desc())
                        .limit(limit)
                        .offset(offset)
                    )
                )
                .scalars()
                .all()
            )
            if not orgs:
                return []

            org_ids = [o.id for o in orgs]
            accs = (
                (
                    await session.execute(
                        select(LedgerAccount).where(LedgerAccount.org_id.in_(org_ids))
                    )
                )
                .scalars()
                .all()
            )
            by_org: dict[str, dict[str, int]] = {}
            for a in accs:
                if a.org_id is not None:
                    by_org.setdefault(a.org_id, {})[a.id] = a.balance_nanos

            held_pp_rows = (
                await session.execute(
                    select(
                        CreditHold.org_id,
                        func.coalesce(func.sum(CreditHold.held_postpaid_nanos), 0),
                    )
                    .where(CreditHold.org_id.in_(org_ids), CreditHold.status == "ACTIVE")
                    .group_by(CreditHold.org_id)
                )
            ).all()
            held_pp_by_org = {row[0]: int(row[1] or 0) for row in held_pp_rows}

            return [
                self._build_org_summary(
                    o,
                    by_org.get(o.id, {}),
                    held_pp_by_org.get(o.id, 0),
                )
                for o in orgs
            ]

    async def verify_global_invariants_in_session(
        self, session: AsyncSession
    ) -> dict[str, int | bool | str]:
        """Verify fundamental double-entry accounting identities via SQL aggregation."""
        debit_expr = func.coalesce(
            func.sum(case((LedgerLine.side == "DEBIT", LedgerLine.amount_nanos), else_=0)), 0
        )
        credit_expr = func.coalesce(
            func.sum(case((LedgerLine.side == "CREDIT", LedgerLine.amount_nanos), else_=0)), 0
        )
        line_stats = (
            await session.execute(select(func.count(LedgerLine.id), debit_expr, credit_expr))
        ).one()
        line_count = int(line_stats[0] or 0)
        total_debits = int(line_stats[1] or 0)
        total_credits = int(line_stats[2] or 0)

        signed_line = case(
            (LedgerLine.id.is_(None), 0),
            (LedgerLine.side == LedgerAccount.normal_side, LedgerLine.amount_nanos),
            else_=-LedgerLine.amount_nanos,
        )
        replay_rows = (
            await session.execute(
                select(
                    LedgerAccount.balance_nanos,
                    func.coalesce(func.sum(signed_line), 0),
                )
                .outerjoin(LedgerLine, LedgerLine.account_id == LedgerAccount.id)
                .group_by(LedgerAccount.id, LedgerAccount.balance_nanos, LedgerAccount.normal_side)
            )
        ).all()

        materialized_drift = sum(
            abs(int(bal) - int(replayed or 0)) for bal, replayed in replay_rows
        )
        imbalance = total_debits - total_credits
        return {
            "balanced": (imbalance == 0) and (materialized_drift == 0),
            "total_debits_nanos": total_debits,
            "total_credits_nanos": total_credits,
            "total_debits_nanos_str": str(total_debits),
            "total_credits_nanos_str": str(total_credits),
            "imbalance_nanos": imbalance,
            "imbalance_nanos_str": str(imbalance),
            "materialized_drift_nanos": materialized_drift,
            "materialized_drift_nanos_str": str(materialized_drift),
            "line_count": line_count,
        }

    async def verify_global_invariants(self) -> dict[str, int | bool | str]:
        """Verify global ledger invariants inside a consistent snapshot transaction."""
        async with self.db.read_snapshot() as session:
            return await self.verify_global_invariants_in_session(session)
