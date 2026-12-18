"""Periodic & rolling budget policies (`HOURLY` / `DAILY` / `WEEKLY` / `MONTHLY`) and velocity caps.

Generalizes budget enforcement beyond lifetime `cumulative_spend_nanos` by evaluating active
organization-wide and project-scoped `BudgetPolicy` rules inside the same serialized ACID
transactions as pre-flight holds (`HoldsService.place_hold`) and unheld usage ingestion
(`MeteringService.ingest_usage`).

Design properties:
- **Zero-cron auto-reset:** `CALENDAR_UTC` (`HOURLY`, `DAILY`, ISO Monday `WEEKLY`, UTC 1st-of-month
  `MONTHLY`) and trailing `ROLLING` windows aggregate settled `UsageEvent`s + in-flight `ACTIVE`
  `CreditHold`s within the active window under `org_id` / `proj:{project_id}` serialization locks.
  Crossing a UTC period boundary resets effective spend, token, and request counters instantaneously
  with zero background worker lag or counter-drift risk.
- **Multi-dimensional quotas:** Each policy can enforce `max_spend_nanos` (`402 spend_cap_exceeded`),
  `max_tokens` (`429 velocity_limit_exceeded`), and/or `max_requests` (`429 velocity_limit_exceeded`),
  protecting both paid cloud APIs and `$0.00` self-hosted OSS GPU clusters.
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

from sqlalchemy import func, or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from token_ledger.db import Database
from token_ledger.errors import (
    EntityNotFoundError,
    InvalidRequestError,
    ProjectOwnershipError,
    SpendCapExceededError,
    VelocityLimitExceededError,
)
from token_ledger.models import BudgetPolicy, CreditHold, Organization, Project, UsageEvent
from token_ledger.money import nanos_to_usd_str

VALID_PERIOD_TYPES = ("HOURLY", "DAILY", "WEEKLY", "MONTHLY")
VALID_WINDOW_MODES = ("CALENDAR_UTC", "ROLLING")

_ROLLING_DELTAS: dict[str, timedelta] = {
    "HOURLY": timedelta(hours=1),
    "DAILY": timedelta(days=1),
    "WEEKLY": timedelta(days=7),
    "MONTHLY": timedelta(days=30),
}


def _norm(dt: datetime | None) -> datetime:
    if dt is None:
        return datetime.now(UTC)
    if dt.tzinfo is None:
        return dt.replace(tzinfo=UTC)
    return dt.astimezone(UTC)


@dataclass(frozen=True)
class PeriodWindow:
    period_type: str
    window_mode: str
    window_start: datetime
    window_end: datetime
    start_inclusive: bool


@dataclass(frozen=True)
class WindowUsageSnapshot:
    window: PeriodWindow
    settled_spend_nanos: int
    held_spend_nanos: int
    settled_tokens: int
    held_tokens: int
    settled_requests: int
    active_hold_requests: int

    @property
    def effective_spend_nanos(self) -> int:
        return self.settled_spend_nanos + self.held_spend_nanos

    @property
    def effective_tokens(self) -> int:
        return self.settled_tokens + self.held_tokens

    @property
    def effective_requests(self) -> int:
        return self.settled_requests + self.active_hold_requests


def compute_period_window(
    period_type: str,
    window_mode: str = "CALENDAR_UTC",
    as_of: datetime | None = None,
) -> PeriodWindow:
    """Compute exact UTC `[window_start, window_end)` (calendar) or `(window_start, window_end]` (rolling)."""
    if period_type not in VALID_PERIOD_TYPES:
        raise InvalidRequestError(
            f"Unsupported period_type '{period_type}'; expected one of {VALID_PERIOD_TYPES}."
        )
    if window_mode not in VALID_WINDOW_MODES:
        raise InvalidRequestError(
            f"Unsupported window_mode '{window_mode}'; expected one of {VALID_WINDOW_MODES}."
        )
    ts = _norm(as_of)

    if window_mode == "ROLLING":
        delta = _ROLLING_DELTAS[period_type]
        return PeriodWindow(
            period_type=period_type,
            window_mode=window_mode,
            window_start=ts - delta,
            window_end=ts,
            start_inclusive=False,
        )

    if period_type == "HOURLY":
        start = ts.replace(minute=0, second=0, microsecond=0)
        end = start + timedelta(hours=1)
    elif period_type == "DAILY":
        start = ts.replace(hour=0, minute=0, second=0, microsecond=0)
        end = start + timedelta(days=1)
    elif period_type == "WEEKLY":
        day_start = ts.replace(hour=0, minute=0, second=0, microsecond=0)
        start = day_start - timedelta(days=day_start.weekday())
        end = start + timedelta(days=7)
    else:  # MONTHLY
        start = ts.replace(day=1, hour=0, minute=0, second=0, microsecond=0)
        if start.month == 12:
            end = start.replace(year=start.year + 1, month=1)
        else:
            end = start.replace(month=start.month + 1)

    return PeriodWindow(
        period_type=period_type,
        window_mode=window_mode,
        window_start=start,
        window_end=end,
        start_inclusive=True,
    )


async def measure_window_usage_in_tx(
    session: AsyncSession,
    *,
    org_id: str,
    project_id: str | None,
    window: PeriodWindow,
) -> WindowUsageSnapshot:
    """Aggregate settled usage events and in-flight ACTIVE holds within `window`."""
    total_tokens_expr = (
        UsageEvent.input_tokens
        + UsageEvent.output_tokens
        + UsageEvent.reasoning_tokens
        + UsageEvent.cache_creation_input_tokens
        + UsageEvent.cache_read_input_tokens
        + UsageEvent.embedding_tokens
    )
    usage_stmt = select(
        func.count(UsageEvent.id),
        func.coalesce(func.sum(UsageEvent.computed_cost_nanos), 0),
        func.coalesce(func.sum(total_tokens_expr), 0),
    ).where(UsageEvent.org_id == org_id)
    if project_id is not None:
        usage_stmt = usage_stmt.where(UsageEvent.project_id == project_id)
    if window.start_inclusive:
        usage_stmt = usage_stmt.where(
            UsageEvent.event_timestamp >= window.window_start,
            UsageEvent.event_timestamp < window.window_end,
        )
    else:
        usage_stmt = usage_stmt.where(
            UsageEvent.event_timestamp > window.window_start,
            UsageEvent.event_timestamp <= window.window_end,
        )

    u_cnt, u_cost, u_tok = (await session.execute(usage_stmt)).one()

    holds_stmt = select(
        func.count(CreditHold.id),
        func.coalesce(func.sum(CreditHold.held_nanos), 0),
        func.coalesce(func.sum(CreditHold.estimated_tokens), 0),
    ).where(
        CreditHold.org_id == org_id,
        CreditHold.status == "ACTIVE",
    )
    if project_id is not None:
        holds_stmt = holds_stmt.where(CreditHold.project_id == project_id)
    if window.start_inclusive:
        holds_stmt = holds_stmt.where(
            CreditHold.created_at >= window.window_start,
            CreditHold.created_at < window.window_end,
        )
    else:
        holds_stmt = holds_stmt.where(
            CreditHold.created_at > window.window_start,
            CreditHold.created_at <= window.window_end,
        )

    h_cnt, h_cost, h_tok = (await session.execute(holds_stmt)).one()

    return WindowUsageSnapshot(
        window=window,
        settled_spend_nanos=int(u_cost or 0),
        held_spend_nanos=int(h_cost or 0),
        settled_tokens=int(u_tok or 0),
        held_tokens=int(h_tok or 0),
        settled_requests=int(u_cnt or 0),
        active_hold_requests=int(h_cnt or 0),
    )


async def check_budget_policies_in_tx(
    session: AsyncSession,
    *,
    org_id: str,
    project_id: str | None = None,
    requested_nanos: int = 0,
    requested_tokens: int = 0,
    requested_requests: int = 1,
    as_of: datetime | None = None,
) -> None:
    """Enforce all active org-wide and project-scoped periodic/rolling budget & velocity policies."""
    if requested_nanos < 0 or requested_tokens < 0 or requested_requests < 0:
        raise InvalidRequestError("Budget check quantities cannot be negative.")

    ts = _norm(as_of)
    stmt = select(BudgetPolicy).where(
        BudgetPolicy.org_id == org_id,
        BudgetPolicy.is_enabled.is_(True),
    )
    if project_id is None:
        stmt = stmt.where(BudgetPolicy.project_id.is_(None))
    else:
        stmt = stmt.where(
            or_(BudgetPolicy.project_id.is_(None), BudgetPolicy.project_id == project_id)
        )
    stmt = stmt.order_by(BudgetPolicy.created_at.asc(), BudgetPolicy.id.asc())

    policies = list((await session.execute(stmt)).scalars().all())
    if not policies:
        return

    cache: dict[tuple[str | None, str, str], WindowUsageSnapshot] = {}
    for policy in policies:
        key = (policy.project_id, policy.period_type, policy.window_mode)
        snap = cache.get(key)
        if snap is None:
            window = compute_period_window(policy.period_type, policy.window_mode, as_of=ts)
            snap = await measure_window_usage_in_tx(
                session,
                org_id=org_id,
                project_id=policy.project_id,
                window=window,
            )
            cache[key] = snap

        scope_label = (
            f"project '{policy.project_id}'" if policy.project_id is not None else f"org '{org_id}'"
        )

        if (
            policy.max_spend_nanos > 0
            and requested_nanos > 0
            and snap.effective_spend_nanos + requested_nanos > policy.max_spend_nanos
        ):
            raise SpendCapExceededError(
                f"Budget policy '{policy.name}' ({policy.id}, {policy.period_type} "
                f"{policy.window_mode}) exceeded for {scope_label}: "
                f"effective_spend={snap.effective_spend_nanos} + requested={requested_nanos} "
                f"> max_spend_nanos={policy.max_spend_nanos}."
            )

        if (
            policy.max_tokens > 0
            and requested_tokens > 0
            and snap.effective_tokens + requested_tokens > policy.max_tokens
        ):
            raise VelocityLimitExceededError(
                f"Token velocity cap '{policy.name}' ({policy.id}, {policy.period_type} "
                f"{policy.window_mode}) exceeded for {scope_label}: "
                f"effective_tokens={snap.effective_tokens} + requested={requested_tokens} "
                f"> max_tokens={policy.max_tokens}."
            )

        if (
            policy.max_requests > 0
            and requested_requests > 0
            and snap.effective_requests + requested_requests > policy.max_requests
        ):
            raise VelocityLimitExceededError(
                f"Request velocity cap '{policy.name}' ({policy.id}, {policy.period_type} "
                f"{policy.window_mode}) exceeded for {scope_label}: "
                f"effective_requests={snap.effective_requests} + requested={requested_requests} "
                f"> max_requests={policy.max_requests}."
            )


def _utilization_bps(used: int, limit: int) -> int | None:
    if limit <= 0:
        return None
    return (used * 10_000) // limit


def format_policy_status(policy: BudgetPolicy, snap: WindowUsageSnapshot) -> dict[str, object]:
    rem_spend: int | None = None
    if policy.max_spend_nanos > 0:
        rem_spend = max(0, policy.max_spend_nanos - snap.effective_spend_nanos)

    rem_tokens: int | None = None
    if policy.max_tokens > 0:
        rem_tokens = max(0, policy.max_tokens - snap.effective_tokens)

    rem_requests: int | None = None
    if policy.max_requests > 0:
        rem_requests = max(0, policy.max_requests - snap.effective_requests)

    return {
        "policy_id": policy.id,
        "org_id": policy.org_id,
        "project_id": policy.project_id,
        "name": policy.name,
        "period_type": policy.period_type,
        "window_mode": policy.window_mode,
        "is_enabled": policy.is_enabled,
        "max_spend_nanos": policy.max_spend_nanos,
        "max_spend_nanos_str": str(policy.max_spend_nanos),
        "max_spend_usd": nanos_to_usd_str(policy.max_spend_nanos),
        "max_tokens": policy.max_tokens,
        "max_requests": policy.max_requests,
        "window_start": snap.window.window_start.isoformat(),
        "window_end": snap.window.window_end.isoformat(),
        "settled_spend_nanos": snap.settled_spend_nanos,
        "settled_spend_usd": nanos_to_usd_str(snap.settled_spend_nanos),
        "held_spend_nanos": snap.held_spend_nanos,
        "held_spend_usd": nanos_to_usd_str(snap.held_spend_nanos),
        "effective_spend_nanos": snap.effective_spend_nanos,
        "effective_spend_nanos_str": str(snap.effective_spend_nanos),
        "effective_spend_usd": nanos_to_usd_str(snap.effective_spend_nanos),
        "remaining_spend_nanos": rem_spend,
        "remaining_spend_nanos_str": str(rem_spend) if rem_spend is not None else None,
        "remaining_spend_usd": nanos_to_usd_str(rem_spend) if rem_spend is not None else None,
        "spend_utilization_bps": _utilization_bps(
            snap.effective_spend_nanos, policy.max_spend_nanos
        ),
        "settled_tokens": snap.settled_tokens,
        "held_tokens": snap.held_tokens,
        "effective_tokens": snap.effective_tokens,
        "remaining_tokens": rem_tokens,
        "token_utilization_bps": _utilization_bps(snap.effective_tokens, policy.max_tokens),
        "settled_requests": snap.settled_requests,
        "active_hold_requests": snap.active_hold_requests,
        "effective_requests": snap.effective_requests,
        "remaining_requests": rem_requests,
        "request_utilization_bps": _utilization_bps(snap.effective_requests, policy.max_requests),
        "created_at": policy.created_at.isoformat(),
    }


class BudgetService:
    def __init__(self, db: Database) -> None:
        self.db = db

    async def create_policy(
        self,
        *,
        org_id: str,
        name: str,
        period_type: str,
        window_mode: str = "CALENDAR_UTC",
        project_id: str | None = None,
        max_spend_nanos: int = 0,
        max_tokens: int = 0,
        max_requests: int = 0,
        is_enabled: bool = True,
        policy_id: str | None = None,
        as_of: datetime | None = None,
    ) -> dict[str, object]:
        clean_name = name.strip()
        if not clean_name:
            raise InvalidRequestError("Budget policy name must be non-empty.")
        clean_period = period_type.strip().upper()
        clean_mode = window_mode.strip().upper()
        # Validate period_type & window_mode eagerly
        window = compute_period_window(clean_period, clean_mode, as_of=as_of)

        if max_spend_nanos < 0 or max_tokens < 0 or max_requests < 0:
            raise InvalidRequestError("max_spend_nanos, max_tokens, and max_requests must be >= 0.")
        if max_spend_nanos == 0 and max_tokens == 0 and max_requests == 0:
            raise InvalidRequestError(
                "At least one limit (max_spend_usd, max_tokens, or max_requests) must be > 0."
            )

        clean_proj = project_id.strip() if project_id is not None else None
        if clean_proj == "":
            clean_proj = None
        pid = policy_id.strip() if policy_id else f"bp_{uuid.uuid4().hex[:16]}"

        lock_keys = [org_id]
        if clean_proj:
            lock_keys.append(f"proj:{clean_proj}")

        async with self.db.transaction(lock_keys=lock_keys) as session:
            if await session.get(Organization, org_id) is None:
                raise EntityNotFoundError(f"Organization not found: {org_id}")
            if clean_proj is not None:
                proj = await session.get(Project, clean_proj)
                if proj is None:
                    raise EntityNotFoundError(f"Project not found: {clean_proj}")
                if proj.org_id != org_id:
                    raise ProjectOwnershipError(
                        f"Project '{clean_proj}' belongs to org '{proj.org_id}', not '{org_id}'."
                    )

            existing = await session.get(BudgetPolicy, pid)
            if existing is not None:
                if existing.org_id != org_id:
                    raise InvalidRequestError(
                        f"Budget policy '{pid}' already exists under another organization."
                    )
                existing.project_id = clean_proj
                existing.name = clean_name
                existing.period_type = clean_period
                existing.window_mode = clean_mode
                existing.max_spend_nanos = max_spend_nanos
                existing.max_tokens = max_tokens
                existing.max_requests = max_requests
                existing.is_enabled = is_enabled
                policy = existing
            else:
                policy = BudgetPolicy(
                    id=pid,
                    org_id=org_id,
                    project_id=clean_proj,
                    name=clean_name,
                    period_type=clean_period,
                    window_mode=clean_mode,
                    max_spend_nanos=max_spend_nanos,
                    max_tokens=max_tokens,
                    max_requests=max_requests,
                    is_enabled=is_enabled,
                )
                session.add(policy)

            await session.flush()
            snap = await measure_window_usage_in_tx(
                session,
                org_id=org_id,
                project_id=clean_proj,
                window=window,
            )
            return format_policy_status(policy, snap)

    async def set_policy_enabled(
        self,
        *,
        org_id: str,
        policy_id: str,
        is_enabled: bool,
        as_of: datetime | None = None,
    ) -> dict[str, object]:
        async with self.db.transaction(lock_keys=[org_id]) as session:
            policy = await session.get(BudgetPolicy, policy_id)
            if policy is None or policy.org_id != org_id:
                raise EntityNotFoundError(
                    f"Budget policy '{policy_id}' not found for organization '{org_id}'."
                )
            policy.is_enabled = is_enabled
            await session.flush()
            window = compute_period_window(policy.period_type, policy.window_mode, as_of=as_of)
            snap = await measure_window_usage_in_tx(
                session,
                org_id=org_id,
                project_id=policy.project_id,
                window=window,
            )
            return format_policy_status(policy, snap)

    async def delete_policy(self, *, org_id: str, policy_id: str) -> None:
        async with self.db.transaction(lock_keys=[org_id]) as session:
            policy = await session.get(BudgetPolicy, policy_id)
            if policy is None or policy.org_id != org_id:
                raise EntityNotFoundError(
                    f"Budget policy '{policy_id}' not found for organization '{org_id}'."
                )
            await session.delete(policy)
            await session.flush()

    async def list_policy_statuses(
        self,
        *,
        org_id: str,
        project_id: str | None = None,
        as_of: datetime | None = None,
    ) -> list[dict[str, object]]:
        ts = _norm(as_of)
        async with self.db.session_factory() as session:
            if await session.get(Organization, org_id) is None:
                raise EntityNotFoundError(f"Organization not found: {org_id}")
            stmt = select(BudgetPolicy).where(BudgetPolicy.org_id == org_id)
            if project_id is not None:
                stmt = stmt.where(
                    or_(BudgetPolicy.project_id.is_(None), BudgetPolicy.project_id == project_id)
                )
            stmt = stmt.order_by(BudgetPolicy.created_at.asc(), BudgetPolicy.id.asc())
            policies = list((await session.execute(stmt)).scalars().all())
            if not policies:
                return []

            cache: dict[tuple[str | None, str, str], WindowUsageSnapshot] = {}
            results: list[dict[str, object]] = []
            for policy in policies:
                key = (policy.project_id, policy.period_type, policy.window_mode)
                snap = cache.get(key)
                if snap is None:
                    window = compute_period_window(policy.period_type, policy.window_mode, as_of=ts)
                    snap = await measure_window_usage_in_tx(
                        session,
                        org_id=org_id,
                        project_id=policy.project_id,
                        window=window,
                    )
                    cache[key] = snap
                results.append(format_policy_status(policy, snap))
            return results
