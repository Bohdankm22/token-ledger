"""Hierarchical cost attribution (Projects, End-Users, Agent-Runs & Metadata) and circuit breakers.

Enforces sub-organization budget envelopes inside the same serialized ACID transactions as
pre-flight credit holds and usage settlements:
- **Projects (`projects`):** Per-workspace/team hard spend caps (`spend_limit_nanos`), default
  per-agent-run budgets (`default_agent_run_limit_nanos`), and instant `is_frozen` kill-switches
  that halt new holds while permitting already-authorized in-flight streams to settle cleanly.
- **Agent-Run Circuit Breakers (`agent_run_id`):** Bounds total cumulative settled spend + active
  holds across all multi-step LLM/tool calls sharing an `agent_run_id` so runaway agent loops abort
  with `402 spend_cap_exceeded` before draining an organization's wallet.
- **End-User & Structured Metadata Tags (`end_user_id`, `metadata_json`):** Sub-tenant FinOps
  attribution without fragmenting organization-level double-entry accounts or Stripe clearing.
"""

from __future__ import annotations

import json
from typing import Any

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from token_ledger.db import Database
from token_ledger.errors import (
    EntityNotFoundError,
    InvalidRequestError,
    ProjectFrozenError,
    ProjectOwnershipError,
    SpendCapExceededError,
)
from token_ledger.models import CreditHold, Organization, Project, UsageEvent
from token_ledger.money import nanos_to_usd_str

MAX_METADATA_BYTES = 8_192


def canonicalize_metadata(metadata: dict[str, Any] | None) -> str | None:
    if metadata is None:
        return None
    if not isinstance(metadata, dict):
        raise InvalidRequestError("metadata must be a JSON object dictionary.")
    try:
        encoded = json.dumps(metadata, sort_keys=True, separators=(",", ":"))
    except (TypeError, ValueError) as exc:
        raise InvalidRequestError(f"metadata is not JSON-serializable: {exc}") from exc
    if len(encoded.encode("utf-8")) > MAX_METADATA_BYTES:
        raise InvalidRequestError(f"metadata exceeds {MAX_METADATA_BYTES}-byte limit.")
    return encoded


def parse_metadata(raw_json: str | None) -> dict[str, Any] | None:
    if not raw_json:
        return None
    loaded = json.loads(raw_json)
    return loaded if isinstance(loaded, dict) else None


async def lock_and_check_attribution_in_tx(
    session: AsyncSession,
    *,
    is_sqlite: bool,
    org_id: str,
    requested_nanos: int,
    project_id: str | None = None,
    agent_run_id: str | None = None,
    agent_run_limit_nanos: int = 0,
    enforce_caps: bool = True,
) -> tuple[Project | None, int]:
    """Validate project ownership, freeze state, project spend cap, and agent-run circuit breaker."""
    if agent_run_limit_nanos < 0:
        raise InvalidRequestError("agent_run_limit_nanos cannot be negative.")

    proj: Project | None = None
    if project_id is not None:
        stmt = select(Project).where(Project.id == project_id)
        if not is_sqlite:
            stmt = stmt.with_for_update()
        proj = (await session.execute(stmt)).scalar_one_or_none()
        if proj is None:
            raise EntityNotFoundError(f"Project not found: {project_id}")
        if proj.org_id != org_id:
            raise ProjectOwnershipError(
                f"Project '{project_id}' belongs to org '{proj.org_id}', not '{org_id}'."
            )
        if enforce_caps:
            if proj.is_frozen:
                raise ProjectFrozenError(f"Project '{project_id}' is frozen.")
            if proj.spend_limit_nanos > 0:
                active_proj_holds = int(
                    (
                        await session.execute(
                            select(func.coalesce(func.sum(CreditHold.held_nanos), 0)).where(
                                CreditHold.org_id == org_id,
                                CreditHold.project_id == project_id,
                                CreditHold.status == "ACTIVE",
                            )
                        )
                    ).scalar_one()
                    or 0
                )
                if (
                    proj.cumulative_spend_nanos + active_proj_holds + requested_nanos
                    > proj.spend_limit_nanos
                ):
                    raise SpendCapExceededError(
                        f"Project '{project_id}' would exceed hard spend cap "
                        f"({proj.spend_limit_nanos} nanos)."
                    )

    effective_run_limit = 0
    if agent_run_id:
        prior_limit = int(
            (
                await session.execute(
                    select(func.coalesce(func.max(CreditHold.agent_run_limit_nanos), 0)).where(
                        CreditHold.org_id == org_id,
                        CreditHold.agent_run_id == agent_run_id,
                    )
                )
            ).scalar_one()
            or 0
        )
        if agent_run_limit_nanos > 0:
            effective_run_limit = (
                min(agent_run_limit_nanos, prior_limit)
                if prior_limit > 0
                else agent_run_limit_nanos
            )
        elif prior_limit > 0:
            effective_run_limit = prior_limit
        elif proj is not None and proj.default_agent_run_limit_nanos > 0:
            effective_run_limit = proj.default_agent_run_limit_nanos

        if enforce_caps and effective_run_limit > 0:
            settled_run_spend = int(
                (
                    await session.execute(
                        select(func.coalesce(func.sum(UsageEvent.computed_cost_nanos), 0)).where(
                            UsageEvent.org_id == org_id,
                            UsageEvent.agent_run_id == agent_run_id,
                        )
                    )
                ).scalar_one()
                or 0
            )
            active_run_holds = int(
                (
                    await session.execute(
                        select(func.coalesce(func.sum(CreditHold.held_nanos), 0)).where(
                            CreditHold.org_id == org_id,
                            CreditHold.agent_run_id == agent_run_id,
                            CreditHold.status == "ACTIVE",
                        )
                    )
                ).scalar_one()
                or 0
            )
            if settled_run_spend + active_run_holds + requested_nanos > effective_run_limit:
                raise SpendCapExceededError(
                    f"Agent run '{agent_run_id}' would exceed agent-run spend cap "
                    f"({effective_run_limit} nanos)."
                )

    return proj, effective_run_limit


def _format_project_summary(proj: Project, active_holds_nanos: int) -> dict[str, object]:
    remaining_budget: int | None = None
    if proj.spend_limit_nanos > 0:
        remaining_budget = max(
            0, proj.spend_limit_nanos - proj.cumulative_spend_nanos - active_holds_nanos
        )
    return {
        "project_id": proj.id,
        "org_id": proj.org_id,
        "name": proj.name,
        "is_frozen": proj.is_frozen,
        "spend_limit_nanos": proj.spend_limit_nanos,
        "spend_limit_nanos_str": str(proj.spend_limit_nanos),
        "spend_limit_usd": nanos_to_usd_str(proj.spend_limit_nanos),
        "cumulative_spend_nanos": proj.cumulative_spend_nanos,
        "cumulative_spend_nanos_str": str(proj.cumulative_spend_nanos),
        "cumulative_spend_usd": nanos_to_usd_str(proj.cumulative_spend_nanos),
        "active_holds_nanos": active_holds_nanos,
        "active_holds_nanos_str": str(active_holds_nanos),
        "active_holds_usd": nanos_to_usd_str(active_holds_nanos),
        "remaining_budget_nanos": remaining_budget,
        "remaining_budget_nanos_str": str(remaining_budget)
        if remaining_budget is not None
        else None,
        "remaining_budget_usd": nanos_to_usd_str(remaining_budget)
        if remaining_budget is not None
        else None,
        "default_agent_run_limit_nanos": proj.default_agent_run_limit_nanos,
        "default_agent_run_limit_nanos_str": str(proj.default_agent_run_limit_nanos),
        "default_agent_run_limit_usd": nanos_to_usd_str(proj.default_agent_run_limit_nanos),
        "metadata": parse_metadata(proj.metadata_json),
        "created_at": proj.created_at.isoformat(),
    }


class AttributionService:
    def __init__(self, db: Database) -> None:
        self.db = db

    async def create_or_update_project(
        self,
        *,
        org_id: str,
        project_id: str,
        name: str,
        spend_limit_nanos: int = 0,
        default_agent_run_limit_nanos: int = 0,
        metadata: dict[str, Any] | None = None,
    ) -> Project:
        clean_id = project_id.strip()
        clean_name = name.strip()
        if not clean_id or not clean_name:
            raise InvalidRequestError("project_id and name must be non-empty.")
        if spend_limit_nanos < 0 or default_agent_run_limit_nanos < 0:
            raise InvalidRequestError("Project spend limits must be >= 0.")
        meta_json = canonicalize_metadata(metadata)

        async with self.db.transaction(lock_keys=[org_id, f"proj:{clean_id}"]) as session:
            org = await session.get(Organization, org_id)
            if org is None:
                raise EntityNotFoundError(f"Organization not found: {org_id}")

            existing = await session.get(Project, clean_id)
            if existing is not None:
                if existing.org_id != org_id:
                    raise ProjectOwnershipError(
                        f"Project '{clean_id}' already belongs to another organization."
                    )
                existing.name = clean_name
                existing.spend_limit_nanos = spend_limit_nanos
                existing.default_agent_run_limit_nanos = default_agent_run_limit_nanos
                if metadata is not None:
                    existing.metadata_json = meta_json
                await session.flush()
                return existing

            proj = Project(
                id=clean_id,
                org_id=org_id,
                name=clean_name,
                spend_limit_nanos=spend_limit_nanos,
                cumulative_spend_nanos=0,
                default_agent_run_limit_nanos=default_agent_run_limit_nanos,
                is_frozen=False,
                metadata_json=meta_json,
            )
            session.add(proj)
            await session.flush()
            return proj

    async def set_project_frozen(
        self,
        *,
        org_id: str,
        project_id: str,
        is_frozen: bool,
    ) -> Project:
        async with self.db.transaction(lock_keys=[org_id, f"proj:{project_id}"]) as session:
            proj = await session.get(Project, project_id)
            if proj is None:
                raise EntityNotFoundError(f"Project not found: {project_id}")
            if proj.org_id != org_id:
                raise ProjectOwnershipError(
                    f"Project '{project_id}' belongs to org '{proj.org_id}', not '{org_id}'."
                )
            proj.is_frozen = is_frozen
            await session.flush()
            return proj

    async def get_project_summary(
        self,
        *,
        org_id: str,
        project_id: str,
    ) -> dict[str, object]:
        async with self.db.session_factory() as session:
            proj = await session.get(Project, project_id)
            if proj is None:
                raise EntityNotFoundError(f"Project not found: {project_id}")
            if proj.org_id != org_id:
                raise ProjectOwnershipError(
                    f"Project '{project_id}' belongs to org '{proj.org_id}', not '{org_id}'."
                )
            active_holds = int(
                (
                    await session.execute(
                        select(func.coalesce(func.sum(CreditHold.held_nanos), 0)).where(
                            CreditHold.org_id == org_id,
                            CreditHold.project_id == project_id,
                            CreditHold.status == "ACTIVE",
                        )
                    )
                ).scalar_one()
                or 0
            )
            return _format_project_summary(proj, active_holds)

    async def list_project_summaries(self, *, org_id: str) -> list[dict[str, object]]:
        async with self.db.session_factory() as session:
            if await session.get(Organization, org_id) is None:
                raise EntityNotFoundError(f"Organization not found: {org_id}")
            projects = (
                (
                    await session.execute(
                        select(Project)
                        .where(Project.org_id == org_id)
                        .order_by(Project.created_at.desc())
                    )
                )
                .scalars()
                .all()
            )
            if not projects:
                return []
            hold_rows = (
                await session.execute(
                    select(
                        CreditHold.project_id,
                        func.coalesce(func.sum(CreditHold.held_nanos), 0),
                    )
                    .where(
                        CreditHold.org_id == org_id,
                        CreditHold.project_id.in_([p.id for p in projects]),
                        CreditHold.status == "ACTIVE",
                    )
                    .group_by(CreditHold.project_id)
                )
            ).all()
            holds_by_proj = {str(r[0]): int(r[1] or 0) for r in hold_rows if r[0] is not None}
            return [_format_project_summary(p, holds_by_proj.get(p.id, 0)) for p in projects]
