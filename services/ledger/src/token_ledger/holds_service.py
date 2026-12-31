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
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from token_ledger.auto_topup_service import AutoTopupService

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from token_ledger.admission_backend import (
    TRANCHE_BACKING_MODEL,
    HoldAdmissionBackend,
    HoldAdmissionRequest,
    LeasedHoldRecord,
    LeasedSettlementOutcome,
    PostgresHoldAdmissionBackend,
    is_leased_hold_id,
)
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
from token_ledger.models import BudgetPolicy, CreditHold, Organization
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
        admission_backend: HoldAdmissionBackend | None = None,
        auto_topup: AutoTopupService | None = None,
    ) -> None:
        self.db = db
        self.ledger = ledger
        self.credits = credits
        self.default_ttl_seconds = default_ttl_seconds
        self.webhooks = webhooks
        self.auto_topup = auto_topup
        self.admission: HoldAdmissionBackend = admission_backend or PostgresHoldAdmissionBackend()
        self.admission.bind_holds_service(self)

    def resolve_backing_hold_id(self, hold_id: str | None) -> str | None:
        if hold_id is None or not is_leased_hold_id(hold_id):
            return None
        return self.admission.resolve_backing_hold_id(hold_id)

    async def peek_hold_in_session(
        self, session: AsyncSession, hold_id: str
    ) -> CreditHold | LeasedHoldRecord | None:
        if is_leased_hold_id(hold_id):
            return self.admission.peek_leased_hold(hold_id)
        return await session.get(CreditHold, hold_id)

    async def commit_leased_settlements(self, outcomes: list[LeasedSettlementOutcome]) -> None:
        if outcomes:
            await self.admission.commit_leased_settlements(outcomes)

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

        req = HoldAdmissionRequest(
            org_id=org_id,
            model=model,
            estimated_max_nanos=estimated_max_nanos,
            idempotency_key=idempotency_key,
            ttl_seconds=ttl,
            now=ts,
            provider=provider,
            deployment=deployment,
            project_id=project_id,
            end_user_id=end_user_id,
            agent_run_id=agent_run_id,
            agent_run_limit_nanos=agent_run_limit_nanos,
            estimated_tokens=estimated_tokens,
            is_byok=is_byok,
            metadata_json=meta_json,
        )
        return await self.admission.place_hold(req)

    async def _acquire_tranche_backing_hold_db(
        self,
        *,
        org_id: str,
        min_required_nanos: int,
        desired_tranche_nanos: int,
        backing_ttl_seconds: int,
        now: datetime,
    ) -> CreditHold | None:
        """Lease a bounded prepaid micro-tranche from PostgreSQL (`prepaid_credits -> held_credits`).

        Returns `None` (signaling direct DB fallback) when the organization has active periodic
        `BudgetPolicy` rules or relies on a postpaid credit line rather than prepaid credits.
        """
        prepaid_acc_id = org_prepaid_account(org_id)
        held_acc_id = org_held_account(org_id)
        postpaid_acc_id = org_postpaid_ar_account(org_id)
        lock_keys = [org_id, prepaid_acc_id, held_acc_id, postpaid_acc_id]

        async with self.db.transaction(lock_keys=lock_keys) as session:
            org = await session.get(Organization, org_id)
            if org is None:
                raise EntityNotFoundError(f"Organization not found: {org_id}")
            if org.is_frozen:
                raise OrganizationFrozenError(f"Organization {org_id} is frozen.")

            active_policies = int(
                (
                    await session.execute(
                        select(func.count(BudgetPolicy.id)).where(
                            BudgetPolicy.org_id == org_id,
                            BudgetPolicy.is_enabled.is_(True),
                        )
                    )
                ).scalar_one()
                or 0
            )
            if active_policies > 0:
                return None

            await self.credits.expire_org_grants_in_tx(session, org_id=org_id, as_of=now)

            accs = await self.ledger.lock_accounts(
                session, [prepaid_acc_id, held_acc_id, postpaid_acc_id]
            )
            available_prepaid = max(0, accs[prepaid_acc_id].balance_nanos)
            postpaid_ar = accs[postpaid_acc_id].balance_nanos

            active_holds_total = int(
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

            spend_headroom = (
                org.spend_limit_nanos - org.cumulative_spend_nanos - active_holds_total
                if org.spend_limit_nanos > 0
                else desired_tranche_nanos
            )
            if org.spend_limit_nanos > 0 and spend_headroom < min_required_nanos:
                raise SpendCapExceededError(
                    f"Org {org_id} would exceed hard spend cap ({org.spend_limit_nanos} nanos)."
                )

            ar_deficit = max(0, postpaid_ar - org.postpaid_credit_limit_nanos)
            effective_prepaid = max(0, available_prepaid - ar_deficit)
            tranche_nanos = min(desired_tranche_nanos, effective_prepaid, max(0, spend_headroom))

            if tranche_nanos < min_required_nanos:
                if org.postpaid_credit_limit_nanos > 0:
                    return None
                raise InsufficientCreditsError(
                    f"Insufficient prepaid credits for quota tranche on {org_id}: "
                    f"requested={min_required_nanos}, available_prepaid={effective_prepaid}"
                )

            tranche_idem = f"tranche:{org_id}:{uuid.uuid4().hex[:16]}"
            entry = await self.ledger.post_entry_in_tx(
                session,
                entry_type="CREDIT_HOLD_PLACE",
                description=f"Quota tranche lease backing hold ({org_id}, {tranche_nanos} nanos)",
                org_id=org_id,
                idempotency_key=f"hold_place:{tranche_idem}",
                effective_at=now,
                lines=[
                    PostingLine(prepaid_acc_id, "DEBIT", tranche_nanos),
                    PostingLine(held_acc_id, "CREDIT", tranche_nanos),
                ],
                locked_accounts=accs,
            )
            backing = CreditHold(
                id=f"hld_{uuid.uuid4().hex[:16]}",
                idempotency_key=tranche_idem,
                org_id=org_id,
                model=TRANCHE_BACKING_MODEL,
                provider="internal",
                deployment="quota-lease",
                is_byok=False,
                estimated_tokens=0,
                held_nanos=tranche_nanos,
                held_prepaid_nanos=tranche_nanos,
                held_postpaid_nanos=0,
                settled_nanos=0,
                status="ACTIVE",
                hold_journal_id=entry.id,
                expires_at=now + timedelta(seconds=backing_ttl_seconds),
                created_at=now,
            )
            session.add(backing)
            await session.flush()

        if self.auto_topup is not None:
            await self.auto_topup.maybe_trigger_best_effort(
                org_id=org_id,
                trigger_source="quota_tranche_lease",
                trigger_reference_id=backing.id,
                now=now,
            )
        return backing

    async def _shrink_backing_hold_db(
        self,
        *,
        hold_id: str,
        release_nanos: int,
        reason: str,
        now: datetime,
        expected_org_id: str | None = None,
    ) -> int:
        """Partially (or completely) release unencumbered headroom on a tranche backing hold."""
        if release_nanos <= 0:
            return 0
        ts = _norm(now)
        org_id = expected_org_id
        if org_id is None:
            async with self.db.session_factory() as s:
                h = await s.get(CreditHold, hold_id)
                if h is None:
                    return 0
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
            if hold is None or hold.status != "ACTIVE" or hold.held_prepaid_nanos <= 0:
                return 0
            if expected_org_id is not None and hold.org_id != expected_org_id:
                raise HoldOwnershipError(
                    f"Hold {hold_id} belongs to org '{hold.org_id}', not '{expected_org_id}'."
                )

            actual_release = min(release_nanos, hold.held_prepaid_nanos)
            is_full_release = actual_release >= hold.held_prepaid_nanos
            entry = await self.ledger.post_entry_in_tx(
                session,
                entry_type="CREDIT_HOLD_RELEASED"
                if is_full_release
                else "CREDIT_HOLD_PARTIAL_RELEASE",
                description=(
                    f"Quota tranche backing hold {hold.id} "
                    f"{'released' if is_full_release else 'shrunk'} ({reason})"
                ),
                org_id=hold.org_id,
                reference_id=hold.id,
                idempotency_key=f"hold_shrink:{hold.id}:{uuid.uuid4().hex[:12]}",
                effective_at=ts,
                lines=[
                    PostingLine(held_acc_id, "DEBIT", actual_release),
                    PostingLine(prepaid_acc_id, "CREDIT", actual_release),
                ],
            )
            if is_full_release:
                hold.status = "RELEASED"
                hold.settlement_journal_id = entry.id
                hold.resolved_at = ts
            else:
                hold.held_prepaid_nanos -= actual_release
                hold.held_nanos -= actual_release
            await session.flush()

            await self.credits.expire_org_grants_in_tx(session, org_id=hold.org_id, as_of=ts)
            await self.credits.offset_excess_ar_from_prepaid_in_tx(
                session, org_id=hold.org_id, effective_at=ts
            )
            return actual_release

    async def _place_hold_db(self, req: HoldAdmissionRequest) -> CreditHold:
        org_id = req.org_id
        model = req.model
        estimated_max_nanos = req.estimated_max_nanos
        idempotency_key = req.idempotency_key
        ts = req.now
        ttl = req.ttl_seconds
        provider = req.provider
        deployment = req.deployment
        project_id = req.project_id
        end_user_id = req.end_user_id
        agent_run_id = req.agent_run_id
        agent_run_limit_nanos = req.agent_run_limit_nanos
        estimated_tokens = req.estimated_tokens
        is_byok = req.is_byok
        meta_json = req.metadata_json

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
        except InsufficientCreditsError:
            if self.auto_topup is not None:
                await self.auto_topup.maybe_trigger_best_effort(
                    org_id=org_id,
                    trigger_source="hold_insufficient_credits",
                    trigger_reference_id=idempotency_key,
                    now=ts,
                )
            raise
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
        if self.auto_topup is not None:
            await self.auto_topup.maybe_trigger_best_effort(
                org_id=org_id,
                trigger_source="place_hold",
                trigger_reference_id=hold.id,
                now=ts,
            )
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
        if is_leased_hold_id(hold_id):
            return await self._settle_leased_hold_in_tx(
                session,
                sub_hold_id=hold_id,
                actual_cost_nanos=actual_cost_nanos,
                upstream_cogs_nanos=upstream_cogs_nanos,
                reference_id=reference_id,
                routing_key=routing_key,
                ts=ts,
                expected_org_id=expected_org_id,
            )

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

    async def _settle_leased_hold_in_tx(
        self,
        session: AsyncSession,
        *,
        sub_hold_id: str,
        actual_cost_nanos: int,
        upstream_cogs_nanos: int,
        reference_id: str,
        routing_key: str | None,
        ts: datetime,
        expected_org_id: str | None,
    ) -> tuple[CreditHold, str | None]:
        sub = self.admission.peek_leased_hold(sub_hold_id)
        if sub is None:
            raise EntityNotFoundError(f"Hold not found: {sub_hold_id}")
        if expected_org_id is not None and sub.org_id != expected_org_id:
            raise HoldOwnershipError(
                f"Hold {sub_hold_id} belongs to org '{sub.org_id}', not '{expected_org_id}'."
            )
        if sub.status != "ACTIVE":
            raise InvalidHoldStateError(
                f"Hold {sub_hold_id} cannot be settled from state '{sub.status}'."
            )

        stmt = select(CreditHold).where(CreditHold.id == sub.backing_hold_id)
        if not self.db.is_sqlite:
            stmt = stmt.with_for_update()
        backing = (await session.execute(stmt)).scalar_one_or_none()
        if backing is None:
            raise EntityNotFoundError(f"Backing hold not found: {sub.backing_hold_id}")

        org_id = sub.org_id
        prepaid_acc_id = org_prepaid_account(org_id)
        held_acc_id = org_held_account(org_id)
        postpaid_acc_id = org_postpaid_ar_account(org_id)
        eff_routing_key = routing_key or sub.idempotency_key or reference_id or sub_hold_id
        rev_acc_id, cogs_acc_id, payable_acc_id = self.ledger.usage_shard_accounts(eff_routing_key)

        backing_avail = backing.held_prepaid_nanos if backing.status == "ACTIVE" else 0
        drawn_from_backing = min(actual_cost_nanos, sub.held_nanos, backing_avail)

        if actual_cost_nanos == 0:
            journal_id: str | None = None
            if upstream_cogs_nanos > 0:
                entry = await self.ledger.post_entry_in_tx(
                    session,
                    entry_type="CREDIT_HOLD_SETTLE_ZERO",
                    description=f"Zero-revenue settlement for leased hold {sub.id} (cogs={upstream_cogs_nanos})",
                    org_id=org_id,
                    reference_id=reference_id,
                    idempotency_key=f"hold_settle:{sub.id}",
                    effective_at=ts,
                    lines=[
                        PostingLine(cogs_acc_id, "DEBIT", upstream_cogs_nanos),
                        PostingLine(payable_acc_id, "CREDIT", upstream_cogs_nanos),
                    ],
                )
                journal_id = entry.id
            session.info.setdefault("pending_leased_settlements", []).append(
                LeasedSettlementOutcome(
                    sub_hold_id=sub.id,
                    backing_hold_id=backing.id,
                    org_id=org_id,
                    reserved_nanos=sub.held_nanos,
                    drawn_from_backing_nanos=0,
                    actual_cost_nanos=0,
                    settlement_journal_id=journal_id,
                    resolved_at=ts,
                )
            )
            res_hold = sub.to_credit_hold()
            res_hold.status = "SETTLED"
            res_hold.settled_nanos = 0
            res_hold.settlement_journal_id = journal_id
            res_hold.resolved_at = ts
            return res_hold, journal_id

        alloc = await self.credits.allocate_usage_funding_in_tx(
            session,
            org_id=org_id,
            amount_nanos=actual_cost_nanos,
            as_of=ts,
            allow_postpaid=True,
            from_held_nanos=drawn_from_backing,
            from_held_postpaid_nanos=0,
            allow_frozen_settlement=True,
            grant_validity_as_of=_norm(sub.created_at),
        )

        lines: list[PostingLine] = [
            PostingLine(rev_acc_id, "CREDIT", actual_cost_nanos),
        ]
        if drawn_from_backing > 0:
            lines.append(PostingLine(held_acc_id, "DEBIT", drawn_from_backing))

        if alloc.prepaid_nanos < drawn_from_backing:
            surplus = drawn_from_backing - alloc.prepaid_nanos
            lines.append(PostingLine(prepaid_acc_id, "CREDIT", surplus))
        elif alloc.prepaid_nanos > drawn_from_backing:
            extra_prepaid = alloc.prepaid_nanos - drawn_from_backing
            lines.append(PostingLine(prepaid_acc_id, "DEBIT", extra_prepaid))

        if alloc.postpaid_nanos > 0:
            lines.append(PostingLine(postpaid_acc_id, "DEBIT", alloc.postpaid_nanos))
        if upstream_cogs_nanos > 0:
            lines.append(PostingLine(cogs_acc_id, "DEBIT", upstream_cogs_nanos))
            lines.append(PostingLine(payable_acc_id, "CREDIT", upstream_cogs_nanos))

        entry = await self.ledger.post_entry_in_tx(
            session,
            entry_type="CREDIT_HOLD_SETTLE",
            description=f"Settled leased hold {sub.id} for {sub.model} ({actual_cost_nanos} nanos)",
            org_id=org_id,
            reference_id=reference_id,
            idempotency_key=f"hold_settle:{sub.id}",
            effective_at=ts,
            lines=lines,
        )

        backing.settled_nanos += actual_cost_nanos
        backing.settlement_journal_id = entry.id
        if drawn_from_backing > 0 and backing.status == "ACTIVE":
            if drawn_from_backing >= backing.held_prepaid_nanos:
                backing.status = "SETTLED"
                backing.resolved_at = ts
            else:
                backing.held_prepaid_nanos -= drawn_from_backing
                backing.held_nanos -= drawn_from_backing
        await session.flush()

        session.info.setdefault("pending_leased_settlements", []).append(
            LeasedSettlementOutcome(
                sub_hold_id=sub.id,
                backing_hold_id=backing.id,
                org_id=org_id,
                reserved_nanos=sub.held_nanos,
                drawn_from_backing_nanos=drawn_from_backing,
                actual_cost_nanos=actual_cost_nanos,
                settlement_journal_id=entry.id,
                resolved_at=ts,
            )
        )
        res_hold = sub.to_credit_hold()
        res_hold.status = "SETTLED"
        res_hold.settled_nanos = actual_cost_nanos
        res_hold.settlement_journal_id = entry.id
        res_hold.resolved_at = ts
        return res_hold, entry.id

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
        backing_hold_id = self.resolve_backing_hold_id(hold_id)
        if is_leased_hold_id(hold_id):
            sub = self.admission.peek_leased_hold(hold_id)
            if sub is None:
                raise EntityNotFoundError(f"Hold not found: {hold_id}")
            if org_id is None:
                org_id = sub.org_id
            hold_idem = sub.idempotency_key
            backing_hold_id = sub.backing_hold_id
        elif org_id is None or routing_key is None:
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
            backing_hold_id or hold_id,
            org_prepaid_account(org_id),
            org_held_account(org_id),
            org_postpaid_ar_account(org_id),
            rev_acc_id,
            cogs_acc_id,
            payable_acc_id,
        ]
        pending_leased: list[LeasedSettlementOutcome] = []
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
            pending_leased = list(session.info.pop("pending_leased_settlements", []))
        if pending_leased:
            await self.commit_leased_settlements(pending_leased)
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
        return await self.admission.release_hold(
            hold_id=hold_id,
            reason=reason,
            mark_expired=mark_expired,
            now=ts,
            expected_org_id=expected_org_id,
        )

    async def _release_hold_db(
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
        """Expire ACTIVE leased & DB holds whose `expires_at <= as_of`."""
        now = _norm(as_of) if as_of is not None else _utcnow()
        return await self.admission.sweep_expired(as_of=now, batch_size=batch_size)

    async def _sweep_expired_db(
        self, as_of: datetime | None = None, batch_size: int = 500
    ) -> list[CreditHold]:
        """Expire ACTIVE DB holds whose `expires_at <= as_of` using SQL index pushdown."""
        now = _norm(as_of) if as_of is not None else _utcnow()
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
                    await self._release_hold_db(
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
