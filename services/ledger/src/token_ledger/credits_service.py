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
    TenantIsolationError,
)
from token_ledger.ledger_service import (
    SYS_BAD_DEBT_WRITEOFF,
    SYS_CREDIT_MEMO_ALLOWANCE,
    SYS_EXPIRED_CREDIT_BREAKAGE,
    SYS_PROMO_EXPENSE,
    SYS_TAX_PAYABLE,
    LedgerService,
    PostingLine,
    org_postpaid_ar_account,
    org_prepaid_account,
)
from token_ledger.models import BillingInvoice, CreditGrant, CreditHold, CreditMemo, Organization
from token_ledger.money import compute_tax_nanos, nanos_to_usd_str

VALID_CREDIT_MEMO_TYPES: tuple[str, ...] = ("PREPAID_CREDIT", "AR_CREDIT_MEMO", "AR_WRITEOFF")
VALID_CREDIT_MEMO_REASON_CODES: tuple[str, ...] = (
    "SLA_BREACH",
    "BILLING_ERROR",
    "SERVICE_OUTAGE",
    "GOODWILL",
    "BAD_DEBT_WRITEOFF",
    "DUPLICATE_CHARGE",
    "CONTRACT_ADJUSTMENT",
)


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


@dataclass(frozen=True)
class CreditMemoResult:
    memo: CreditMemo
    grant: CreditGrant | None
    idempotent_replay: bool = False


def serialize_credit_memo(
    memo: CreditMemo,
    *,
    idempotent_replay: bool | None = None,
) -> dict[str, object]:
    eff = _norm(memo.effective_at) or _utcnow()
    created = _norm(memo.created_at) or _utcnow()
    total_nanos = memo.amount_nanos + memo.tax_adjustment_nanos
    out: dict[str, object] = {
        "credit_memo_id": memo.id,
        "idempotency_key": memo.idempotency_key,
        "org_id": memo.org_id,
        "memo_type": memo.memo_type,
        "reason_code": memo.reason_code,
        "reason_detail": memo.reason_detail,
        "operator_id": memo.operator_id,
        "invoice_id": memo.invoice_id,
        "reference_id": memo.reference_id,
        "amount_nanos": memo.amount_nanos,
        "amount_nanos_str": str(memo.amount_nanos),
        "amount_usd": nanos_to_usd_str(memo.amount_nanos),
        "tax_adjustment_nanos": memo.tax_adjustment_nanos,
        "tax_adjustment_nanos_str": str(memo.tax_adjustment_nanos),
        "tax_adjustment_usd": nanos_to_usd_str(memo.tax_adjustment_nanos),
        "total_adjustment_nanos": total_nanos,
        "total_adjustment_nanos_str": str(total_nanos),
        "total_adjustment_usd": nanos_to_usd_str(total_nanos),
        "credit_grant_id": memo.credit_grant_id,
        "journal_entry_id": memo.journal_entry_id,
        "effective_at": eff.isoformat(),
        "created_at": created.isoformat(),
    }
    if idempotent_replay is not None:
        out["idempotent_replay"] = idempotent_replay
    return out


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
        tax_rate_bps: int = 0,
        tax_nanos: int = 0,
    ) -> CreditGrant:
        if amount_nanos <= 0:
            raise InvalidRequestError("Grant amount must be positive")
        if grant_type not in ("PREPAID", "PROMOTIONAL"):
            raise InvalidRequestError(f"Unsupported grant_type: {grant_type}")
        if tax_rate_bps < 0 or tax_rate_bps > 10_000:
            raise InvalidRequestError("tax_rate_bps must be between 0 and 10000")
        if tax_nanos < 0:
            raise InvalidRequestError("tax_nanos cannot be negative")
        if tax_rate_bps > 0 and tax_nanos > 0:
            raise InvalidRequestError("Specify either tax_rate_bps or tax_nanos, not both.")
        computed_tax = tax_nanos if tax_nanos > 0 else compute_tax_nanos(amount_nanos, tax_rate_bps)
        if computed_tax > 0 and grant_type != "PREPAID":
            raise InvalidRequestError("Tax/VAT liability can only be collected on PREPAID top-ups.")

        routing_key = idempotency_key or reference_id or f"grant:{org_id}:{uuid.uuid4().hex}"
        debit_account = (
            SYS_PROMO_EXPENSE
            if grant_type == "PROMOTIONAL"
            else self.ledger.stripe_clearing_shard(routing_key)
        )
        credit_account = org_prepaid_account(org_id)
        priority = 1 if grant_type == "PROMOTIONAL" else 10
        eff = _norm(effective_at) or _utcnow()

        lock_keys = [org_id, debit_account, credit_account]
        if computed_tax > 0:
            lock_keys.append(SYS_TAX_PAYABLE)

        async with self.db.transaction(lock_keys=lock_keys) as session:
            org = await session.get(Organization, org_id)
            if org is None:
                raise EntityNotFoundError(f"Organization not found: {org_id}")

            lines = [
                PostingLine(debit_account, "DEBIT", amount_nanos + computed_tax),
                PostingLine(credit_account, "CREDIT", amount_nanos),
            ]
            if computed_tax > 0:
                lines.append(PostingLine(SYS_TAX_PAYABLE, "CREDIT", computed_tax))

            entry = await self.ledger.post_entry_in_tx(
                session,
                entry_type=f"CREDIT_GRANT_{grant_type}",
                description=(
                    f"{grant_type.title()} credit grant for {org_id}"
                    + (f" (+${nanos_to_usd_str(computed_tax)} tax)" if computed_tax > 0 else "")
                ),
                org_id=org_id,
                reference_id=reference_id,
                idempotency_key=idempotency_key,
                effective_at=eff,
                lines=lines,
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
            if g.grant_type == "PROMOTIONAL":
                contra_account = SYS_PROMO_EXPENSE
            elif g.grant_type == "CREDIT_MEMO":
                contra_account = SYS_CREDIT_MEMO_ALLOWANCE
            else:
                contra_account = SYS_EXPIRED_CREDIT_BREAKAGE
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
                SYS_CREDIT_MEMO_ALLOWANCE,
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

    async def issue_credit_memo(
        self,
        *,
        org_id: str,
        memo_type: str,
        amount_nanos: int,
        reason_code: str,
        reason_detail: str,
        operator_id: str,
        idempotency_key: str,
        tax_adjustment_nanos: int = 0,
        invoice_id: str | None = None,
        reference_id: str | None = None,
        expires_at: datetime | None = None,
        effective_at: datetime | None = None,
    ) -> CreditMemoResult:
        """Post an operator-authenticated, append-only credit memo or bad-debt AR write-off."""
        if memo_type not in VALID_CREDIT_MEMO_TYPES:
            raise InvalidRequestError(
                f"Invalid memo_type '{memo_type}'; expected one of {VALID_CREDIT_MEMO_TYPES}."
            )
        if reason_code not in VALID_CREDIT_MEMO_REASON_CODES:
            raise InvalidRequestError(
                f"Invalid reason_code '{reason_code}'; expected one of "
                f"{VALID_CREDIT_MEMO_REASON_CODES}."
            )
        clean_detail = reason_detail.strip()
        if len(clean_detail) < 3:
            raise InvalidRequestError("reason_detail must be at least 3 characters.")
        clean_operator = operator_id.strip()
        if not clean_operator:
            raise InvalidRequestError("operator_id is required for auditable credit memos.")
        clean_idem = idempotency_key.strip()
        if not clean_idem:
            raise InvalidRequestError("idempotency_key is required for credit memos.")
        if amount_nanos <= 0:
            raise InvalidRequestError("Credit memo amount_nanos must be positive.")
        if tax_adjustment_nanos < 0:
            raise InvalidRequestError("tax_adjustment_nanos cannot be negative.")
        if memo_type == "PREPAID_CREDIT" and tax_adjustment_nanos > 0:
            raise InvalidRequestError(
                "PREPAID_CREDIT memos cannot include tax_adjustment_nanos; use AR_CREDIT_MEMO "
                "or AR_WRITEOFF to reverse uncollected tax on AR."
            )

        eff = _norm(effective_at) or _utcnow()
        prepaid_acc_id = org_prepaid_account(org_id)
        ar_acc_id = org_postpaid_ar_account(org_id)
        expense_acc_id = (
            SYS_BAD_DEBT_WRITEOFF if memo_type == "AR_WRITEOFF" else SYS_CREDIT_MEMO_ALLOWANCE
        )

        lock_keys = [
            f"credit_memo:{clean_idem}",
            org_id,
            prepaid_acc_id,
            ar_acc_id,
            expense_acc_id,
        ]
        if tax_adjustment_nanos > 0:
            lock_keys.append(SYS_TAX_PAYABLE)

        async with self.db.transaction(lock_keys=lock_keys) as session:
            existing = (
                await session.execute(
                    select(CreditMemo).where(CreditMemo.idempotency_key == clean_idem)
                )
            ).scalar_one_or_none()
            if existing is not None:
                if (
                    existing.org_id != org_id
                    or existing.memo_type != memo_type
                    or existing.amount_nanos != amount_nanos
                    or existing.tax_adjustment_nanos != tax_adjustment_nanos
                ):
                    raise InvalidRequestError(
                        f"Idempotency key '{clean_idem}' already used for a different credit memo."
                    )
                existing_grant = (
                    await session.get(CreditGrant, existing.credit_grant_id)
                    if existing.credit_grant_id
                    else None
                )
                return CreditMemoResult(
                    memo=existing,
                    grant=existing_grant,
                    idempotent_replay=True,
                )

            org = await session.get(Organization, org_id)
            if org is None:
                raise EntityNotFoundError(f"Organization not found: {org_id}")

            if invoice_id is not None:
                inv = await session.get(BillingInvoice, invoice_id)
                if inv is None:
                    raise EntityNotFoundError(f"Invoice not found: {invoice_id}")
                if inv.org_id != org_id:
                    raise TenantIsolationError(
                        f"Invoice '{invoice_id}' belongs to org '{inv.org_id}', not '{org_id}'."
                    )

            grant: CreditGrant | None = None
            if memo_type == "PREPAID_CREDIT":
                accs = await self.ledger.lock_accounts(session, [expense_acc_id, prepaid_acc_id])
                entry = await self.ledger.post_entry_in_tx(
                    session,
                    entry_type="CREDIT_MEMO_GRANT",
                    description=(
                        f"Credit memo ({reason_code}) by {clean_operator} for {org_id}: "
                        f"{clean_detail}"
                    ),
                    org_id=org_id,
                    reference_id=reference_id or invoice_id,
                    idempotency_key=f"cm:{clean_idem}",
                    effective_at=eff,
                    lines=[
                        PostingLine(expense_acc_id, "DEBIT", amount_nanos),
                        PostingLine(prepaid_acc_id, "CREDIT", amount_nanos),
                    ],
                    locked_accounts=accs,
                )
                grant = CreditGrant(
                    id=f"cg_{uuid.uuid4().hex[:16]}",
                    org_id=org_id,
                    grant_type="CREDIT_MEMO",
                    priority=5,
                    initial_nanos=amount_nanos,
                    remaining_nanos=amount_nanos,
                    effective_at=eff,
                    expires_at=_norm(expires_at),
                    journal_entry_id=entry.id,
                )
                session.add(grant)
                await session.flush()
            else:
                acc_ids = [expense_acc_id, ar_acc_id]
                if tax_adjustment_nanos > 0:
                    acc_ids.append(SYS_TAX_PAYABLE)
                accs = await self.ledger.lock_accounts(session, acc_ids)

                total_ar_reduction = amount_nanos + tax_adjustment_nanos
                current_ar = max(0, accs[ar_acc_id].balance_nanos)
                if total_ar_reduction > current_ar:
                    raise InvalidRequestError(
                        f"Total AR adjustment ({total_ar_reduction} nanos) exceeds org '{org_id}' "
                        f"current postpaid_ar balance ({current_ar} nanos)."
                    )
                if tax_adjustment_nanos > 0:
                    current_tax = max(0, accs[SYS_TAX_PAYABLE].balance_nanos)
                    if tax_adjustment_nanos > current_tax:
                        raise InvalidRequestError(
                            f"tax_adjustment_nanos ({tax_adjustment_nanos}) exceeds current "
                            f"sys:tax_payable balance ({current_tax})."
                        )

                lines = [
                    PostingLine(expense_acc_id, "DEBIT", amount_nanos),
                    PostingLine(ar_acc_id, "CREDIT", total_ar_reduction),
                ]
                if tax_adjustment_nanos > 0:
                    lines.append(PostingLine(SYS_TAX_PAYABLE, "DEBIT", tax_adjustment_nanos))

                entry_type = (
                    "AR_BAD_DEBT_WRITEOFF" if memo_type == "AR_WRITEOFF" else "AR_CREDIT_MEMO"
                )
                entry = await self.ledger.post_entry_in_tx(
                    session,
                    entry_type=entry_type,
                    description=(
                        f"{memo_type} ({reason_code}) by {clean_operator} for {org_id}: "
                        f"{clean_detail}"
                    ),
                    org_id=org_id,
                    reference_id=reference_id or invoice_id,
                    idempotency_key=f"cm:{clean_idem}",
                    effective_at=eff,
                    lines=lines,
                    locked_accounts=accs,
                )

            memo = CreditMemo(
                id=f"cm_{uuid.uuid4().hex[:16]}",
                idempotency_key=clean_idem,
                org_id=org_id,
                memo_type=memo_type,
                reason_code=reason_code,
                reason_detail=clean_detail,
                operator_id=clean_operator,
                invoice_id=invoice_id,
                reference_id=reference_id,
                amount_nanos=amount_nanos,
                tax_adjustment_nanos=tax_adjustment_nanos,
                credit_grant_id=grant.id if grant is not None else None,
                journal_entry_id=entry.id,
                effective_at=eff,
                created_at=_utcnow(),
            )
            session.add(memo)
            await session.flush()
            return CreditMemoResult(memo=memo, grant=grant, idempotent_replay=False)

    async def get_credit_memo(
        self,
        memo_id: str,
        *,
        expected_org_id: str | None = None,
    ) -> CreditMemo:
        async with self.db.session_factory() as session:
            memo = await session.get(CreditMemo, memo_id)
            if memo is None:
                raise EntityNotFoundError(f"Credit memo not found: {memo_id}")
            if expected_org_id is not None and memo.org_id != expected_org_id:
                raise TenantIsolationError(
                    f"Credit memo '{memo_id}' belongs to org '{memo.org_id}', "
                    f"not '{expected_org_id}'."
                )
            return memo

    async def list_credit_memos(
        self,
        *,
        org_id: str | None = None,
        memo_type: str | None = None,
        reason_code: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> list[CreditMemo]:
        async with self.db.session_factory() as session:
            stmt = (
                select(CreditMemo)
                .order_by(CreditMemo.created_at.desc())
                .limit(limit)
                .offset(offset)
            )
            if org_id is not None:
                stmt = stmt.where(CreditMemo.org_id == org_id)
            if memo_type is not None:
                stmt = stmt.where(CreditMemo.memo_type == memo_type)
            if reason_code is not None:
                stmt = stmt.where(CreditMemo.reason_code == reason_code)
            return list((await session.execute(stmt)).scalars().all())
