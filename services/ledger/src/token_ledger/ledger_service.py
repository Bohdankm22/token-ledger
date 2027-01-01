"""Core double-entry bookkeeping engine with deadlock-free account lock ordering."""

from __future__ import annotations

import hashlib
import uuid
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import UTC, datetime

from sqlalchemy import case, func, or_, select, text
from sqlalchemy.ext.asyncio import AsyncSession

from token_ledger.db import Database
from token_ledger.errors import (
    CheckpointConflictError,
    EntityNotFoundError,
    InvalidRequestError,
    UnbalancedEntryError,
)
from token_ledger.models import (
    AccountBalanceCheckpoint,
    CreditHold,
    JournalEntry,
    LedgerAccount,
    LedgerLine,
    Organization,
)

SYS_STRIPE_CLEARING = "sys:stripe_clearing"
SYS_PROMO_EXPENSE = "sys:promo_marketing_expense"
SYS_USAGE_REVENUE = "sys:usage_revenue"
SYS_INFERENCE_COGS = "sys:inference_cogs"
SYS_PROVIDER_PAYABLE = "sys:provider_payable"
SYS_CHARGEBACK_LOSS = "sys:chargeback_loss"
SYS_REFUND_CONTRA_REVENUE = "sys:refund_contra_revenue"
SYS_EXPIRED_CREDIT_BREAKAGE = "sys:expired_credit_breakage"
SYS_TAX_PAYABLE = "sys:tax_payable"
SYS_CREDIT_MEMO_ALLOWANCE = "sys:credit_memo_allowance"
SYS_BAD_DEBT_WRITEOFF = "sys:bad_debt_writeoff"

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
    (SYS_TAX_PAYABLE, "LIABILITY", "CREDIT"),
    (SYS_CREDIT_MEMO_ALLOWANCE, "EXPENSE", "DEBIT"),
    (SYS_BAD_DEBT_WRITEOFF, "EXPENSE", "DEBIT"),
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


@dataclass(frozen=True)
class PointInTimeBalancePlan:
    """Execution telemetry and exact balance from O(delta) checkpoint + delta replay."""

    account_id: str
    as_of: datetime
    balance_nanos: int
    accounts_evaluated: int
    checkpoints_used: int
    checkpoint_lines_skipped: int
    delta_lines_scanned: int
    used_pure_id_range: bool


def _chunked(items: list[str], size: int = 400) -> list[list[str]]:
    return [items[i : i + size] for i in range(0, len(items), size)]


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
        self._freeze_listeners: list[Callable[[str, bool], Awaitable[None]]] = []

    def register_freeze_listener(self, listener: Callable[[str, bool], Awaitable[None]]) -> None:
        """Register an async hook invoked immediately after `org.is_frozen` commits."""
        self._freeze_listeners.append(listener)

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

        for listener in self._freeze_listeners:
            await listener(org_id, is_frozen)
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

    async def create_checkpoints(
        self,
        *,
        cutoff_at: datetime | None = None,
        org_id: str | None = None,
        account_ids: list[str] | None = None,
    ) -> list[AccountBalanceCheckpoint]:
        """Persist immutable closed-window account balance checkpoints in O(delta) time.

        Acquires `SHARE MODE` on `ledger_lines` on PostgreSQL (serialized on SQLite via write lock)
        so zero uncommitted `BIGSERIAL` sequence gaps exist below `watermark_line_id`.
        """
        cutoff = _normalize_dt(cutoff_at)
        if account_ids is not None and len(account_ids) == 0:
            raise InvalidRequestError("account_ids cannot be empty when provided.")

        async with self.db.transaction(lock_keys=["ledger:checkpoints"]) as session:
            if not self.db.is_sqlite:
                await session.execute(text("LOCK TABLE ledger_lines IN SHARE MODE"))

            if org_id is not None and await session.get(Organization, org_id) is None:
                raise EntityNotFoundError(f"Organization not found: {org_id}")

            if account_ids is not None:
                requested = sorted({a.strip() for a in account_ids if a and a.strip()})
                if not requested:
                    raise InvalidRequestError("account_ids cannot be empty when provided.")
                sharded_bases = [a for a in requested if a in SHARDED_SYSTEM_ACCOUNT_BASES]
                exact_ids = [a for a in requested if a not in SHARDED_SYSTEM_ACCOUNT_BASES]
                predicates = []
                if exact_ids:
                    predicates.append(LedgerAccount.id.in_(exact_ids))
                for base in sharded_bases:
                    predicates.append(system_account_filter(LedgerAccount.id, base))
                target_accs = list(
                    (
                        await session.execute(
                            select(LedgerAccount)
                            .where(or_(*predicates))
                            .order_by(LedgerAccount.id.asc())
                        )
                    )
                    .scalars()
                    .all()
                )
                found_ids = {a.id for a in target_accs}
                missing_exact = [a for a in exact_ids if a not in found_ids]
                missing_bases = [
                    b
                    for b in sharded_bases
                    if not any(fid == b or fid.startswith(f"{b}:") for fid in found_ids)
                ]
                if missing_exact or missing_bases:
                    raise EntityNotFoundError(
                        f"Ledger accounts not found: {missing_exact + missing_bases}"
                    )
                if org_id is not None:
                    mismatched = [a.id for a in target_accs if a.org_id != org_id]
                    if mismatched:
                        raise InvalidRequestError(
                            f"Accounts {mismatched} do not belong to organization '{org_id}'."
                        )
            else:
                stmt = select(LedgerAccount).order_by(LedgerAccount.id.asc())
                if org_id is not None:
                    stmt = stmt.where(LedgerAccount.org_id == org_id)
                target_accs = list((await session.execute(stmt)).scalars().all())

            if not target_accs:
                return []

            watermark_line_id = int(
                (
                    await session.execute(select(func.coalesce(func.max(LedgerLine.id), 0)))
                ).scalar_one()
                or 0
            )

            latest_by_acc: dict[str, AccountBalanceCheckpoint] = {}
            for chunk in _chunked([a.id for a in target_accs]):
                latest_subq = (
                    select(
                        AccountBalanceCheckpoint.account_id,
                        func.max(AccountBalanceCheckpoint.id).label("max_id"),
                    )
                    .where(AccountBalanceCheckpoint.account_id.in_(chunk))
                    .group_by(AccountBalanceCheckpoint.account_id)
                    .subquery()
                )
                rows = (
                    (
                        await session.execute(
                            select(AccountBalanceCheckpoint).join(
                                latest_subq,
                                AccountBalanceCheckpoint.id == latest_subq.c.max_id,
                            )
                        )
                    )
                    .scalars()
                    .all()
                )
                for r in rows:
                    latest_by_acc[r.account_id] = r

            for acc in target_accs:
                prev = latest_by_acc.get(acc.id)
                if prev is not None:
                    prev_cutoff = _normalize_dt(prev.cutoff_at)
                    if cutoff < prev_cutoff:
                        raise CheckpointConflictError(
                            f"Account '{acc.id}' already has a newer checkpoint at "
                            f"{prev_cutoff.isoformat()} (requested cutoff {cutoff.isoformat()})."
                        )

            to_compute_by_wm: dict[int, list[LedgerAccount]] = {}
            base_state: dict[str, tuple[int, int]] = {}
            reused: dict[str, AccountBalanceCheckpoint] = {}

            for acc in target_accs:
                prev = latest_by_acc.get(acc.id)
                if (
                    prev is not None
                    and _normalize_dt(prev.cutoff_at) == cutoff
                    and prev.watermark_line_id == watermark_line_id
                ):
                    reused[acc.id] = prev
                    continue

                if prev is not None and prev.is_pure_id_prefix:
                    base_wm = prev.watermark_line_id
                    base_state[acc.id] = (prev.balance_nanos, prev.line_count)
                else:
                    base_wm = 0
                    base_state[acc.id] = (0, 0)
                to_compute_by_wm.setdefault(base_wm, []).append(acc)

            delta_stats: dict[str, tuple[int, int, int]] = {}
            signed_line = case(
                (
                    JournalEntry.effective_at <= cutoff,
                    case(
                        (LedgerLine.side == LedgerAccount.normal_side, LedgerLine.amount_nanos),
                        else_=-LedgerLine.amount_nanos,
                    ),
                ),
                else_=0,
            )
            included_cnt_expr = func.coalesce(
                func.sum(case((JournalEntry.effective_at <= cutoff, 1), else_=0)), 0
            )
            after_cutoff_cnt_expr = func.coalesce(
                func.sum(case((JournalEntry.effective_at > cutoff, 1), else_=0)), 0
            )

            for base_wm, acc_group in to_compute_by_wm.items():
                if watermark_line_id <= base_wm:
                    continue
                for chunk in _chunked([a.id for a in acc_group]):
                    agg_rows = (
                        await session.execute(
                            select(
                                LedgerLine.account_id,
                                func.coalesce(func.sum(signed_line), 0),
                                included_cnt_expr,
                                after_cutoff_cnt_expr,
                            )
                            .join(LedgerAccount, LedgerAccount.id == LedgerLine.account_id)
                            .join(JournalEntry, JournalEntry.id == LedgerLine.journal_entry_id)
                            .where(
                                LedgerLine.account_id.in_(chunk),
                                LedgerLine.id > base_wm,
                                LedgerLine.id <= watermark_line_id,
                            )
                            .group_by(LedgerLine.account_id)
                        )
                    ).all()
                    for row in agg_rows:
                        delta_stats[str(row[0])] = (
                            int(row[1] or 0),
                            int(row[2] or 0),
                            int(row[3] or 0),
                        )

            batch_id = f"ckb_{uuid.uuid4().hex[:16]}"
            created_by_acc: dict[str, AccountBalanceCheckpoint] = {}
            new_rows: list[AccountBalanceCheckpoint] = []

            for acc in target_accs:
                if acc.id in reused:
                    continue
                b_bal, b_cnt = base_state[acc.id]
                d_bal, d_cnt, after_cnt = delta_stats.get(acc.id, (0, 0, 0))
                ckpt = AccountBalanceCheckpoint(
                    checkpoint_batch_id=batch_id,
                    account_id=acc.id,
                    org_id=acc.org_id,
                    cutoff_at=cutoff,
                    watermark_line_id=watermark_line_id,
                    is_pure_id_prefix=(after_cnt == 0),
                    balance_nanos=b_bal + d_bal,
                    line_count=b_cnt + d_cnt,
                )
                new_rows.append(ckpt)
                created_by_acc[acc.id] = ckpt

            if new_rows:
                session.add_all(new_rows)
                await session.flush()

            return [reused.get(acc.id) or created_by_acc[acc.id] for acc in target_accs]

    async def list_checkpoints(
        self,
        *,
        org_id: str | None = None,
        account_id: str | None = None,
        checkpoint_batch_id: str | None = None,
        exclude_system: bool = False,
        limit: int = 100,
        offset: int = 0,
    ) -> list[AccountBalanceCheckpoint]:
        async with self.db.session_factory() as session:
            stmt = (
                select(AccountBalanceCheckpoint)
                .order_by(
                    AccountBalanceCheckpoint.cutoff_at.desc(),
                    AccountBalanceCheckpoint.id.desc(),
                )
                .limit(limit)
                .offset(offset)
            )
            if org_id is not None:
                stmt = stmt.where(AccountBalanceCheckpoint.org_id == org_id)
            elif exclude_system:
                stmt = stmt.where(AccountBalanceCheckpoint.org_id.is_not(None))
            if account_id is not None:
                if account_id in SHARDED_SYSTEM_ACCOUNT_BASES:
                    stmt = stmt.where(
                        system_account_filter(AccountBalanceCheckpoint.account_id, account_id)
                    )
                else:
                    stmt = stmt.where(AccountBalanceCheckpoint.account_id == account_id)
            if checkpoint_batch_id is not None:
                stmt = stmt.where(
                    AccountBalanceCheckpoint.checkpoint_batch_id == checkpoint_batch_id
                )
            return list((await session.execute(stmt)).scalars().all())

    async def get_point_in_time_balance_with_plan(
        self, account_id: str, as_of: datetime
    ) -> PointInTimeBalancePlan:
        """Reconstruct exact historical balance at `as_of` in O(delta) from latest checkpoint <= `as_of`."""
        cutoff = _normalize_dt(as_of)
        async with self.db.read_snapshot() as session:
            if account_id in SHARDED_SYSTEM_ACCOUNT_BASES:
                target_accs = list(
                    (
                        await session.execute(
                            select(LedgerAccount)
                            .where(system_account_filter(LedgerAccount.id, account_id))
                            .order_by(LedgerAccount.id.asc())
                        )
                    )
                    .scalars()
                    .all()
                )
                if not target_accs:
                    raise EntityNotFoundError(f"Account not found: {account_id}")
                _, normal_side = SYSTEM_ACCOUNT_META[account_id]
            else:
                acc = await session.get(LedgerAccount, account_id)
                if acc is None:
                    raise EntityNotFoundError(f"Account not found: {account_id}")
                target_accs = [acc]
                normal_side = acc.normal_side

            target_ids = [a.id for a in target_accs]
            ckpt_by_acc: dict[str, AccountBalanceCheckpoint] = {}
            for chunk in _chunked(target_ids):
                latest_subq = (
                    select(
                        AccountBalanceCheckpoint.account_id,
                        func.max(AccountBalanceCheckpoint.id).label("max_id"),
                    )
                    .where(
                        AccountBalanceCheckpoint.account_id.in_(chunk),
                        AccountBalanceCheckpoint.cutoff_at <= cutoff,
                    )
                    .group_by(AccountBalanceCheckpoint.account_id)
                    .subquery()
                )
                rows = (
                    (
                        await session.execute(
                            select(AccountBalanceCheckpoint).join(
                                latest_subq,
                                AccountBalanceCheckpoint.id == latest_subq.c.max_id,
                            )
                        )
                    )
                    .scalars()
                    .all()
                )
                for r in rows:
                    ckpt_by_acc[r.account_id] = r

            total_balance = 0
            checkpoint_lines_skipped = 0
            delta_lines_scanned = 0
            uncheckpointed_ids: list[str] = []
            pure_groups: dict[int, list[str]] = {}
            mixed_groups: dict[tuple[int, datetime], list[str]] = {}

            for aid in target_ids:
                ckpt = ckpt_by_acc.get(aid)
                if ckpt is None:
                    uncheckpointed_ids.append(aid)
                    continue
                total_balance += ckpt.balance_nanos
                checkpoint_lines_skipped += ckpt.line_count
                if ckpt.is_pure_id_prefix:
                    pure_groups.setdefault(ckpt.watermark_line_id, []).append(aid)
                else:
                    mixed_groups.setdefault(
                        (ckpt.watermark_line_id, _normalize_dt(ckpt.cutoff_at)), []
                    ).append(aid)

            signed_amount = case(
                (LedgerLine.side == normal_side, LedgerLine.amount_nanos),
                else_=-LedgerLine.amount_nanos,
            )

            for wm_id, group_ids in pure_groups.items():
                for chunk in _chunked(group_ids):
                    row = (
                        await session.execute(
                            select(
                                func.coalesce(func.sum(signed_amount), 0),
                                func.count(LedgerLine.id),
                            )
                            .join(JournalEntry, LedgerLine.journal_entry_id == JournalEntry.id)
                            .where(
                                LedgerLine.account_id.in_(chunk),
                                LedgerLine.id > wm_id,
                                JournalEntry.effective_at <= cutoff,
                            )
                        )
                    ).one()
                    total_balance += int(row[0] or 0)
                    delta_lines_scanned += int(row[1] or 0)

            for (wm_id, ckpt_cutoff), group_ids in mixed_groups.items():
                for chunk in _chunked(group_ids):
                    row = (
                        await session.execute(
                            select(
                                func.coalesce(func.sum(signed_amount), 0),
                                func.count(LedgerLine.id),
                            )
                            .join(JournalEntry, LedgerLine.journal_entry_id == JournalEntry.id)
                            .where(
                                LedgerLine.account_id.in_(chunk),
                                JournalEntry.effective_at <= cutoff,
                                or_(
                                    LedgerLine.id > wm_id,
                                    JournalEntry.effective_at > ckpt_cutoff,
                                ),
                            )
                        )
                    ).one()
                    total_balance += int(row[0] or 0)
                    delta_lines_scanned += int(row[1] or 0)

            for chunk in _chunked(uncheckpointed_ids):
                row = (
                    await session.execute(
                        select(
                            func.coalesce(func.sum(signed_amount), 0),
                            func.count(LedgerLine.id),
                        )
                        .join(JournalEntry, LedgerLine.journal_entry_id == JournalEntry.id)
                        .where(
                            LedgerLine.account_id.in_(chunk),
                            JournalEntry.effective_at <= cutoff,
                        )
                    )
                ).one()
                total_balance += int(row[0] or 0)
                delta_lines_scanned += int(row[1] or 0)

            checkpoints_used = len(ckpt_by_acc)
            return PointInTimeBalancePlan(
                account_id=account_id,
                as_of=cutoff,
                balance_nanos=total_balance,
                accounts_evaluated=len(target_ids),
                checkpoints_used=checkpoints_used,
                checkpoint_lines_skipped=checkpoint_lines_skipped,
                delta_lines_scanned=delta_lines_scanned,
                used_pure_id_range=(checkpoints_used == len(target_ids))
                and (len(mixed_groups) == 0),
            )

    async def get_point_in_time_balance(self, account_id: str, as_of: datetime) -> int:
        """Reconstruct exact historical balance at `as_of` via O(delta) checkpoint + delta replay."""
        plan = await self.get_point_in_time_balance_with_plan(account_id, as_of)
        return plan.balance_nanos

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
        """Verify fundamental double-entry accounting identities using O(delta) checkpoint replay."""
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

        accs = list((await session.execute(select(LedgerAccount))).scalars().all())
        latest_subq = (
            select(
                AccountBalanceCheckpoint.account_id,
                func.max(AccountBalanceCheckpoint.id).label("max_id"),
            )
            .group_by(AccountBalanceCheckpoint.account_id)
            .subquery()
        )
        latest_ckpts = (
            (
                await session.execute(
                    select(AccountBalanceCheckpoint).join(
                        latest_subq,
                        AccountBalanceCheckpoint.id == latest_subq.c.max_id,
                    )
                )
            )
            .scalars()
            .all()
        )
        ckpt_by_acc = {c.account_id: c for c in latest_ckpts}

        uncheckpointed_ids: list[str] = []
        pure_groups: dict[int, list[str]] = {}
        mixed_groups: dict[tuple[int, datetime], list[str]] = {}

        for acc in accs:
            ckpt = ckpt_by_acc.get(acc.id)
            if ckpt is None:
                uncheckpointed_ids.append(acc.id)
            elif ckpt.is_pure_id_prefix:
                pure_groups.setdefault(ckpt.watermark_line_id, []).append(acc.id)
            else:
                mixed_groups.setdefault(
                    (ckpt.watermark_line_id, _normalize_dt(ckpt.cutoff_at)), []
                ).append(acc.id)

        signed_line = case(
            (LedgerLine.side == LedgerAccount.normal_side, LedgerLine.amount_nanos),
            else_=-LedgerLine.amount_nanos,
        )
        delta_sum_by_acc: dict[str, int] = {}
        delta_cnt_by_acc: dict[str, int] = {}

        for wm_id, group_ids in pure_groups.items():
            for chunk in _chunked(group_ids):
                rows = (
                    await session.execute(
                        select(
                            LedgerLine.account_id,
                            func.coalesce(func.sum(signed_line), 0),
                            func.count(LedgerLine.id),
                        )
                        .join(LedgerAccount, LedgerAccount.id == LedgerLine.account_id)
                        .where(
                            LedgerLine.account_id.in_(chunk),
                            LedgerLine.id > wm_id,
                        )
                        .group_by(LedgerLine.account_id)
                    )
                ).all()
                for row in rows:
                    delta_sum_by_acc[str(row[0])] = int(row[1] or 0)
                    delta_cnt_by_acc[str(row[0])] = int(row[2] or 0)

        for (wm_id, ckpt_cutoff), group_ids in mixed_groups.items():
            for chunk in _chunked(group_ids):
                rows = (
                    await session.execute(
                        select(
                            LedgerLine.account_id,
                            func.coalesce(func.sum(signed_line), 0),
                            func.count(LedgerLine.id),
                        )
                        .join(LedgerAccount, LedgerAccount.id == LedgerLine.account_id)
                        .join(JournalEntry, JournalEntry.id == LedgerLine.journal_entry_id)
                        .where(
                            LedgerLine.account_id.in_(chunk),
                            or_(
                                LedgerLine.id > wm_id,
                                JournalEntry.effective_at > ckpt_cutoff,
                            ),
                        )
                        .group_by(LedgerLine.account_id)
                    )
                ).all()
                for row in rows:
                    delta_sum_by_acc[str(row[0])] = int(row[1] or 0)
                    delta_cnt_by_acc[str(row[0])] = int(row[2] or 0)

        for chunk in _chunked(uncheckpointed_ids):
            rows = (
                await session.execute(
                    select(
                        LedgerLine.account_id,
                        func.coalesce(func.sum(signed_line), 0),
                        func.count(LedgerLine.id),
                    )
                    .join(LedgerAccount, LedgerAccount.id == LedgerLine.account_id)
                    .where(LedgerLine.account_id.in_(chunk))
                    .group_by(LedgerLine.account_id)
                )
            ).all()
            for row in rows:
                delta_sum_by_acc[str(row[0])] = int(row[1] or 0)
                delta_cnt_by_acc[str(row[0])] = int(row[2] or 0)

        materialized_drift = 0
        checkpoint_drift = 0
        checkpoint_lines_skipped = 0
        delta_lines_scanned = 0

        for acc in accs:
            ckpt = ckpt_by_acc.get(acc.id)
            if ckpt is not None:
                replayed = ckpt.balance_nanos + delta_sum_by_acc.get(acc.id, 0)
                drift = abs(acc.balance_nanos - replayed)
                materialized_drift += drift
                checkpoint_drift += drift
                checkpoint_lines_skipped += ckpt.line_count
                delta_lines_scanned += delta_cnt_by_acc.get(acc.id, 0)
            else:
                replayed = delta_sum_by_acc.get(acc.id, 0)
                materialized_drift += abs(acc.balance_nanos - replayed)
                delta_lines_scanned += delta_cnt_by_acc.get(acc.id, 0)

        imbalance = total_debits - total_credits
        return {
            "balanced": (imbalance == 0) and (materialized_drift == 0) and (checkpoint_drift == 0),
            "total_debits_nanos": total_debits,
            "total_credits_nanos": total_credits,
            "total_debits_nanos_str": str(total_debits),
            "total_credits_nanos_str": str(total_credits),
            "imbalance_nanos": imbalance,
            "imbalance_nanos_str": str(imbalance),
            "materialized_drift_nanos": materialized_drift,
            "materialized_drift_nanos_str": str(materialized_drift),
            "checkpoint_drift_nanos": checkpoint_drift,
            "checkpoint_drift_nanos_str": str(checkpoint_drift),
            "checkpointed_accounts": len(ckpt_by_acc),
            "checkpoint_lines_skipped": checkpoint_lines_skipped,
            "delta_lines_scanned": delta_lines_scanned,
            "line_count": line_count,
        }

    async def verify_global_invariants(self) -> dict[str, int | bool | str]:
        """Verify global ledger invariants inside a consistent snapshot transaction."""
        async with self.db.read_snapshot() as session:
            return await self.verify_global_invariants_in_session(session)
