"""At-least-once, out-of-order, idempotent AI & OSS usage metering service.

Guarantees:
- Retrying the same `(idempotency_key, payload)` safely returns the original `UsageEvent`
  without double-charging.
- Reusing an `idempotency_key` with a different payload raises `409 IdempotencyConflictError`.
- Late-arriving / out-of-order events are priced using the pricing version effective at
  `event_timestamp`, NOT ingestion time.
- If `hold_id` is provided, usage ingestion atomically settles the pre-flight hold, inherits
  hierarchical attribution tags (`project_id`, `end_user_id`, `agent_run_id`, `metadata`), and
  posts the ledger journal inside a single ACID transaction.
- Zero-cost local OSS telemetry events (e.g., `ollama/llama-3.2-3b` @ `$0.00`) are durably
  recorded for FinOps observability without posting zero-amount ledger lines, keeping double-entry
  and 5-assertion reconciliation strictly `CLEAN`.
"""

from __future__ import annotations

import hashlib
import json
import uuid
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from typing import Any

from sqlalchemy import func, select

from token_ledger.attribution_service import (
    canonicalize_metadata,
    lock_and_check_attribution_in_tx,
)
from token_ledger.budget_service import check_budget_policies_in_tx, compute_period_window
from token_ledger.credits_service import CreditsService
from token_ledger.db import Database
from token_ledger.errors import (
    EntityNotFoundError,
    IdempotencyConflictError,
    InvalidRequestError,
    OrganizationFrozenError,
    SpendCapExceededError,
    VelocityLimitExceededError,
)
from token_ledger.holds_service import HoldsService
from token_ledger.ledger_service import (
    SYS_USAGE_REVENUE,
    LedgerService,
    PostingLine,
    org_held_account,
    org_postpaid_ar_account,
    org_prepaid_account,
)
from token_ledger.models import Organization, UsageEvent
from token_ledger.money import (
    BPS_DENOMINATOR,
    UsageCostBreakdown,
    apply_graduated_volume_discount,
    compute_usage_cost,
    megapixels_to_kilopixels,
    nanos_to_usd_str,
)
from token_ledger.pricing_service import PricingService
from token_ledger.webhook_dispatcher import (
    EVENT_BUDGET_CAP_EXCEEDED,
    WebhookDispatcher,
    evaluate_org_finops_alerts_in_tx,
)

VALID_SUMMARY_GROUP_BY = ("model", "project", "end_user", "agent_run")


def _norm(dt: datetime | None) -> datetime:
    if dt is None:
        return datetime.now(UTC)
    if dt.tzinfo is None:
        return dt.replace(tzinfo=UTC)
    return dt.astimezone(UTC)


def compute_payload_hash(
    *,
    org_id: str,
    request_id: str,
    model: str,
    input_tokens: int,
    output_tokens: int,
    reasoning_tokens: int = 0,
    cache_creation_input_tokens: int = 0,
    cache_read_input_tokens: int = 0,
    compute_ms: int = 0,
    tool_calls: int = 0,
    image_count: int = 0,
    image_kilopixels: int = 0,
    audio_input_ms: int = 0,
    audio_output_ms: int = 0,
    video_ms: int = 0,
    embedding_tokens: int = 0,
    is_batch: bool = False,
    hold_id: str | None = None,
    event_timestamp: datetime | None = None,
    deployment: str = "cloud-api",
    provider: str | None = None,
    project_id: str | None = None,
    end_user_id: str | None = None,
    agent_run_id: str | None = None,
    metadata_json: str | None = None,
) -> str:
    canonical = json.dumps(
        {
            "org_id": org_id,
            "project_id": project_id,
            "end_user_id": end_user_id,
            "agent_run_id": agent_run_id,
            "metadata_json": metadata_json,
            "request_id": request_id,
            "model": model,
            "provider": provider,
            "deployment": deployment,
            "input_tokens": input_tokens,
            "output_tokens": output_tokens,
            "reasoning_tokens": reasoning_tokens,
            "cache_creation_input_tokens": cache_creation_input_tokens,
            "cache_read_input_tokens": cache_read_input_tokens,
            "compute_ms": compute_ms,
            "tool_calls": tool_calls,
            "image_count": image_count,
            "image_kilopixels": image_kilopixels,
            "audio_input_ms": audio_input_ms,
            "audio_output_ms": audio_output_ms,
            "video_ms": video_ms,
            "embedding_tokens": embedding_tokens,
            "is_batch": is_batch,
            "hold_id": hold_id,
            "event_timestamp": _norm(event_timestamp).isoformat()
            if event_timestamp is not None
            else None,
        },
        sort_keys=True,
        separators=(",", ":"),
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


@dataclass(frozen=True)
class MeteringResult:
    event: UsageEvent
    idempotent_replay: bool
    breakdown: UsageCostBreakdown | None


class MeteringService:
    def __init__(
        self,
        db: Database,
        ledger: LedgerService,
        credits: CreditsService,
        holds: HoldsService,
        pricing: PricingService,
        webhooks: WebhookDispatcher | None = None,
    ) -> None:
        self.db = db
        self.ledger = ledger
        self.credits = credits
        self.holds = holds
        self.pricing = pricing
        self.webhooks = webhooks

    async def ingest_usage(
        self,
        *,
        org_id: str,
        idempotency_key: str,
        request_id: str,
        model: str,
        input_tokens: int = 0,
        output_tokens: int = 0,
        reasoning_tokens: int = 0,
        cache_creation_input_tokens: int = 0,
        cache_read_input_tokens: int = 0,
        compute_ms: int = 0,
        tool_calls: int = 0,
        image_count: int = 0,
        image_kilopixels: int = 0,
        image_megapixels: str | None = None,
        audio_input_ms: int = 0,
        audio_output_ms: int = 0,
        video_ms: int = 0,
        embedding_tokens: int = 0,
        is_batch: bool = False,
        hold_id: str | None = None,
        event_timestamp: datetime | None = None,
        deployment: str = "cloud-api",
        provider: str | None = None,
        project_id: str | None = None,
        end_user_id: str | None = None,
        agent_run_id: str | None = None,
        agent_run_limit_nanos: int = 0,
        metadata: dict[str, Any] | None = None,
    ) -> MeteringResult:
        eff_ts = _norm(event_timestamp)
        meta_json = canonicalize_metadata(metadata)
        try:
            resolved_kpx = image_kilopixels + (
                megapixels_to_kilopixels(image_megapixels) if image_megapixels is not None else 0
            )
        except (TypeError, ValueError, ArithmeticError) as exc:
            raise InvalidRequestError(f"Invalid image_megapixels: {exc}") from exc

        payload_hash = compute_payload_hash(
            org_id=org_id,
            request_id=request_id,
            model=model,
            input_tokens=input_tokens,
            output_tokens=output_tokens,
            reasoning_tokens=reasoning_tokens,
            cache_creation_input_tokens=cache_creation_input_tokens,
            cache_read_input_tokens=cache_read_input_tokens,
            compute_ms=compute_ms,
            tool_calls=tool_calls,
            image_count=image_count,
            image_kilopixels=resolved_kpx,
            audio_input_ms=audio_input_ms,
            audio_output_ms=audio_output_ms,
            video_ms=video_ms,
            embedding_tokens=embedding_tokens,
            is_batch=is_batch,
            hold_id=hold_id,
            event_timestamp=event_timestamp,
            deployment=deployment,
            provider=provider,
            project_id=project_id,
            end_user_id=end_user_id,
            agent_run_id=agent_run_id,
            metadata_json=meta_json,
        )

        # Resolve effective-dated rate + tenant enterprise PricingOverride before entering write lock
        pv, override, rate = await self.pricing.resolve_rate_with_override(
            model, eff_ts, org_id=org_id
        )
        resolved_provider = provider or pv.provider
        try:
            pre_tier_breakdown = compute_usage_cost(
                rate,
                input_tokens=input_tokens,
                output_tokens=output_tokens,
                reasoning_tokens=reasoning_tokens,
                cache_creation_input_tokens=cache_creation_input_tokens,
                cache_read_input_tokens=cache_read_input_tokens,
                compute_ms=compute_ms,
                tool_calls=tool_calls,
                image_count=image_count,
                image_kilopixels=resolved_kpx,
                audio_input_ms=audio_input_ms,
                audio_output_ms=audio_output_ms,
                video_ms=video_ms,
                embedding_tokens=embedding_tokens,
                is_batch=is_batch,
            )
        except ValueError as exc:
            raise InvalidRequestError(str(exc)) from exc
        breakdown = pre_tier_breakdown

        lock_keys = [
            org_id,
            f"idem:{idempotency_key}",
            org_prepaid_account(org_id),
            org_held_account(org_id),
            org_postpaid_ar_account(org_id),
            SYS_USAGE_REVENUE,
        ]
        if hold_id:
            lock_keys.append(hold_id)
        if project_id:
            lock_keys.append(f"proj:{project_id}")
        if agent_run_id:
            lock_keys.append(f"agent_run:{org_id}:{agent_run_id}")

        total_event_tokens = (
            input_tokens
            + output_tokens
            + reasoning_tokens
            + cache_creation_input_tokens
            + cache_read_input_tokens
            + embedding_tokens
        )
        pending_wh_ids: list[str] = []
        try:
            async with self.db.transaction(lock_keys=lock_keys) as session:
                existing = (
                    await session.execute(
                        select(UsageEvent).where(UsageEvent.idempotency_key == idempotency_key)
                    )
                ).scalar_one_or_none()
                if existing is not None:
                    if existing.payload_hash != payload_hash:
                        raise IdempotencyConflictError(
                            f"Idempotency key '{idempotency_key}' already used with a different payload."
                        )
                    replay_bd = replace(
                        pre_tier_breakdown,
                        total_nanos=existing.computed_cost_nanos,
                        volume_discount_nanos=existing.volume_discount_nanos,
                        applied_discount_bps=existing.applied_discount_bps,
                    )
                    return MeteringResult(
                        event=existing, idempotent_replay=True, breakdown=replay_bd
                    )

                org = await session.get(Organization, org_id)
                if org is None:
                    raise EntityNotFoundError(f"Organization not found: {org_id}")

                vol_period, brackets = await self.pricing.get_active_volume_brackets_in_tx(
                    session, org_id=org_id, as_of=eff_ts
                )
                vol_disc_nanos = 0
                if brackets and pre_tier_breakdown.total_nanos > 0 and vol_period is not None:
                    win = compute_period_window(vol_period, "CALENDAR_UTC", as_of=eff_ts)
                    prior_gross = int(
                        (
                            await session.execute(
                                select(
                                    func.coalesce(
                                        func.sum(
                                            UsageEvent.computed_cost_nanos
                                            + UsageEvent.volume_discount_nanos
                                        ),
                                        0,
                                    )
                                ).where(
                                    UsageEvent.org_id == org_id,
                                    UsageEvent.event_timestamp >= win.window_start,
                                    UsageEvent.event_timestamp < win.window_end,
                                    UsageEvent.event_timestamp <= eff_ts,
                                )
                            )
                        ).scalar_one()
                        or 0
                    )
                    final_total, vol_disc_nanos, vol_eff_bps = apply_graduated_volume_discount(
                        pre_tier_breakdown.total_nanos,
                        prior_window_gross_nanos=prior_gross,
                        brackets=brackets,
                    )
                    if vol_disc_nanos == 0:
                        combined_bps = rate.contract_discount_bps
                    elif rate.contract_discount_bps == 0:
                        combined_bps = vol_eff_bps
                    else:
                        pre_contract_gross = (
                            pre_tier_breakdown.total_nanos
                            + pre_tier_breakdown.contract_discount_nanos
                        )
                        total_disc = pre_tier_breakdown.contract_discount_nanos + vol_disc_nanos
                        combined_bps = (
                            min(
                                BPS_DENOMINATOR,
                                (total_disc * BPS_DENOMINATOR) // pre_contract_gross,
                            )
                            if pre_contract_gross > 0
                            else 0
                        )
                    breakdown = replace(
                        pre_tier_breakdown,
                        total_nanos=final_total,
                        volume_discount_nanos=vol_disc_nanos,
                        applied_discount_bps=combined_bps,
                    )

                journal_id: str | None = None
                if hold_id is not None:
                    settled_hold, journal_id = await self.holds.settle_hold_in_tx(
                        session,
                        hold_id=hold_id,
                        actual_cost_nanos=breakdown.total_nanos,
                        reference_id=request_id,
                        effective_at=eff_ts,
                        expected_org_id=org_id,
                    )
                    if (
                        project_id is not None
                        and settled_hold.project_id is not None
                        and project_id != settled_hold.project_id
                    ):
                        raise InvalidRequestError(
                            f"Usage event project_id '{project_id}' conflicts with "
                            f"hold project_id '{settled_hold.project_id}'."
                        )
                    resolved_project_id = (
                        project_id if project_id is not None else settled_hold.project_id
                    )
                    resolved_end_user_id = (
                        end_user_id if end_user_id is not None else settled_hold.end_user_id
                    )
                    resolved_agent_run_id = (
                        agent_run_id if agent_run_id is not None else settled_hold.agent_run_id
                    )
                    resolved_meta_json = (
                        meta_json if meta_json is not None else settled_hold.metadata_json
                    )
                    proj, _ = await lock_and_check_attribution_in_tx(
                        session,
                        is_sqlite=self.db.is_sqlite,
                        org_id=org_id,
                        requested_nanos=breakdown.total_nanos,
                        project_id=resolved_project_id,
                        agent_run_id=resolved_agent_run_id,
                        enforce_caps=False,
                    )
                else:
                    resolved_project_id = project_id
                    resolved_end_user_id = end_user_id
                    resolved_agent_run_id = agent_run_id
                    resolved_meta_json = meta_json
                    proj, _ = await lock_and_check_attribution_in_tx(
                        session,
                        is_sqlite=self.db.is_sqlite,
                        org_id=org_id,
                        requested_nanos=breakdown.total_nanos,
                        project_id=resolved_project_id,
                        agent_run_id=resolved_agent_run_id,
                        agent_run_limit_nanos=agent_run_limit_nanos,
                        enforce_caps=True,
                    )
                    await check_budget_policies_in_tx(
                        session,
                        org_id=org_id,
                        project_id=resolved_project_id,
                        requested_nanos=breakdown.total_nanos,
                        requested_tokens=total_event_tokens,
                        requested_requests=1,
                        as_of=eff_ts,
                    )
                    if breakdown.total_nanos == 0:
                        if org.is_frozen:
                            raise OrganizationFrozenError(f"Organization {org_id} is frozen.")
                        journal_id = None
                    else:
                        alloc = await self.credits.allocate_usage_funding_in_tx(
                            session,
                            org_id=org_id,
                            amount_nanos=breakdown.total_nanos,
                            as_of=eff_ts,
                            allow_postpaid=True,
                        )
                        lines: list[PostingLine] = [
                            PostingLine(SYS_USAGE_REVENUE, "CREDIT", breakdown.total_nanos),
                        ]
                        if alloc.prepaid_nanos > 0:
                            lines.append(
                                PostingLine(
                                    org_prepaid_account(org_id), "DEBIT", alloc.prepaid_nanos
                                )
                            )
                        if alloc.postpaid_nanos > 0:
                            lines.append(
                                PostingLine(
                                    org_postpaid_ar_account(org_id), "DEBIT", alloc.postpaid_nanos
                                )
                            )

                        entry = await self.ledger.post_entry_in_tx(
                            session,
                            entry_type="USAGE_CHARGE",
                            description=f"AI usage charge {resolved_provider}/{model} ({deployment}) req={request_id}",
                            org_id=org_id,
                            reference_id=request_id,
                            idempotency_key=f"usage:{idempotency_key}",
                            effective_at=eff_ts,
                            lines=lines,
                        )
                        journal_id = entry.id

                org.cumulative_spend_nanos += breakdown.total_nanos
                if proj is not None:
                    proj.cumulative_spend_nanos += breakdown.total_nanos

                ev = UsageEvent(
                    id=f"ue_{uuid.uuid4().hex[:18]}",
                    idempotency_key=idempotency_key,
                    payload_hash=payload_hash,
                    org_id=org_id,
                    project_id=resolved_project_id,
                    end_user_id=resolved_end_user_id,
                    agent_run_id=resolved_agent_run_id,
                    metadata_json=resolved_meta_json,
                    request_id=request_id,
                    model=model,
                    provider=resolved_provider,
                    deployment=deployment,
                    pricing_version_id=pv.id,
                    pricing_override_id=override.id if override is not None else None,
                    input_tokens=input_tokens,
                    output_tokens=output_tokens,
                    reasoning_tokens=reasoning_tokens,
                    cache_creation_input_tokens=cache_creation_input_tokens,
                    cache_read_input_tokens=cache_read_input_tokens,
                    compute_ms=compute_ms,
                    tool_calls=tool_calls,
                    image_count=image_count,
                    image_kilopixels=resolved_kpx,
                    audio_input_ms=audio_input_ms,
                    audio_output_ms=audio_output_ms,
                    video_ms=video_ms,
                    embedding_tokens=embedding_tokens,
                    is_batch=is_batch,
                    applied_discount_bps=breakdown.applied_discount_bps,
                    volume_discount_nanos=vol_disc_nanos,
                    computed_cost_nanos=breakdown.total_nanos,
                    hold_id=hold_id,
                    journal_entry_id=journal_id,
                    event_timestamp=eff_ts,
                )
                session.add(ev)
                await session.flush()
                pending_wh_ids = await evaluate_org_finops_alerts_in_tx(
                    session,
                    self.webhooks,
                    org=org,
                    project_id=resolved_project_id,
                    as_of=eff_ts,
                )
        except (SpendCapExceededError, VelocityLimitExceededError) as exc:
            if self.webhooks is not None:
                await self.webhooks.emit_event(
                    event_type=EVENT_BUDGET_CAP_EXCEEDED,
                    org_id=org_id,
                    dedupe_key=f"cap_exceeded:{org_id}:usage:{idempotency_key}",
                    occurred_at=eff_ts,
                    data={
                        "org_id": org_id,
                        "project_id": project_id,
                        "agent_run_id": agent_run_id,
                        "source": "ingest_usage",
                        "idempotency_key": idempotency_key,
                        "request_id": request_id,
                        "model": model,
                        "provider": resolved_provider,
                        "requested_nanos": breakdown.total_nanos,
                        "requested_tokens": total_event_tokens,
                        "error_code": exc.error_code,
                        "reason": exc.message,
                    },
                )
            raise

        if pending_wh_ids and self.webhooks is not None:
            await self.webhooks.deliver_by_ids(pending_wh_ids, now=eff_ts)
        return MeteringResult(event=ev, idempotent_replay=False, breakdown=breakdown)

    async def get_usage_summary(
        self,
        *,
        org_id: str | None = None,
        project_id: str | None = None,
        end_user_id: str | None = None,
        agent_run_id: str | None = None,
        group_by: str = "model",
    ) -> dict[str, object]:
        """Aggregate usage telemetry and spend by model, project, end-user, or agent-run."""
        if group_by not in VALID_SUMMARY_GROUP_BY:
            raise InvalidRequestError(
                f"Unsupported group_by '{group_by}'; expected one of {VALID_SUMMARY_GROUP_BY}."
            )

        cost_sum = func.coalesce(func.sum(UsageEvent.computed_cost_nanos), 0).label("total_cost")
        cnt_col = func.count(UsageEvent.id).label("event_count")

        if group_by == "model":
            dim_cols: tuple[Any, ...] = (
                UsageEvent.provider,
                UsageEvent.model,
                UsageEvent.deployment,
            )
        elif group_by == "project":
            dim_cols = (UsageEvent.project_id,)
        elif group_by == "end_user":
            dim_cols = (UsageEvent.end_user_id,)
        else:
            dim_cols = (UsageEvent.agent_run_id,)

        metric_cols = (
            cnt_col,
            func.coalesce(func.sum(UsageEvent.input_tokens), 0),
            func.coalesce(func.sum(UsageEvent.output_tokens), 0),
            func.coalesce(func.sum(UsageEvent.reasoning_tokens), 0),
            func.coalesce(func.sum(UsageEvent.cache_creation_input_tokens), 0),
            func.coalesce(func.sum(UsageEvent.cache_read_input_tokens), 0),
            func.coalesce(func.sum(UsageEvent.compute_ms), 0),
            func.coalesce(func.sum(UsageEvent.tool_calls), 0),
            cost_sum,
            func.coalesce(func.sum(UsageEvent.image_count), 0),
            func.coalesce(func.sum(UsageEvent.image_kilopixels), 0),
            func.coalesce(func.sum(UsageEvent.audio_input_ms), 0),
            func.coalesce(func.sum(UsageEvent.audio_output_ms), 0),
            func.coalesce(func.sum(UsageEvent.video_ms), 0),
            func.coalesce(func.sum(UsageEvent.embedding_tokens), 0),
            func.coalesce(func.sum(UsageEvent.volume_discount_nanos), 0),
        )

        stmt = (
            select(*dim_cols, *metric_cols)
            .group_by(*dim_cols)
            .order_by(cost_sum.desc(), cnt_col.desc())
        )
        if org_id:
            stmt = stmt.where(UsageEvent.org_id == org_id)
        if project_id:
            stmt = stmt.where(UsageEvent.project_id == project_id)
        if end_user_id:
            stmt = stmt.where(UsageEvent.end_user_id == end_user_id)
        if agent_run_id:
            stmt = stmt.where(UsageEvent.agent_run_id == agent_run_id)

        async with self.db.session_factory() as session:
            rows = (await session.execute(stmt)).all()

        offset = len(dim_cols)
        groups: list[dict[str, object]] = []
        tot_events = 0
        tot_in = 0
        tot_out = 0
        tot_reas = 0
        tot_cached = 0
        tot_comp_ms = 0
        tot_tools = 0
        tot_img_cnt = 0
        tot_img_kpx = 0
        tot_aud_in_ms = 0
        tot_aud_out_ms = 0
        tot_vid_ms = 0
        tot_emb_tok = 0
        tot_vol_disc = 0
        tot_cost = 0

        for row in rows:
            ev_count = int(row[offset + 0] or 0)
            in_tok = int(row[offset + 1] or 0)
            out_tok = int(row[offset + 2] or 0)
            reas_tok = int(row[offset + 3] or 0)
            cw_tok = int(row[offset + 4] or 0)
            cr_tok = int(row[offset + 5] or 0)
            cached_tok = cw_tok + cr_tok
            comp_ms = int(row[offset + 6] or 0)
            tools = int(row[offset + 7] or 0)
            cost_nanos = int(row[offset + 8] or 0)
            img_cnt = int(row[offset + 9] or 0)
            img_kpx = int(row[offset + 10] or 0)
            aud_in_ms = int(row[offset + 11] or 0)
            aud_out_ms = int(row[offset + 12] or 0)
            vid_ms = int(row[offset + 13] or 0)
            emb_tok = int(row[offset + 14] or 0)
            vol_disc = int(row[offset + 15] or 0)

            tot_events += ev_count
            tot_in += in_tok
            tot_out += out_tok
            tot_reas += reas_tok
            tot_cached += cached_tok
            tot_comp_ms += comp_ms
            tot_tools += tools
            tot_img_cnt += img_cnt
            tot_img_kpx += img_kpx
            tot_aud_in_ms += aud_in_ms
            tot_aud_out_ms += aud_out_ms
            tot_vid_ms += vid_ms
            tot_emb_tok += emb_tok
            tot_vol_disc += vol_disc
            tot_cost += cost_nanos

            if group_by == "model":
                dim_dict: dict[str, object] = {
                    "provider": str(row[0]),
                    "model": str(row[1]),
                    "deployment": str(row[2]),
                }
            elif group_by == "project":
                dim_dict = {"project_id": str(row[0]) if row[0] is not None else None}
            elif group_by == "end_user":
                dim_dict = {"end_user_id": str(row[0]) if row[0] is not None else None}
            else:
                dim_dict = {"agent_run_id": str(row[0]) if row[0] is not None else None}

            groups.append(
                {
                    **dim_dict,
                    "event_count": ev_count,
                    "input_tokens": in_tok,
                    "output_tokens": out_tok,
                    "reasoning_tokens": reas_tok,
                    "cache_creation_input_tokens": cw_tok,
                    "cache_read_input_tokens": cr_tok,
                    "cached_tokens": cached_tok,
                    "compute_ms": comp_ms,
                    "tool_calls": tools,
                    "image_count": img_cnt,
                    "image_kilopixels": img_kpx,
                    "audio_input_ms": aud_in_ms,
                    "audio_output_ms": aud_out_ms,
                    "video_ms": vid_ms,
                    "embedding_tokens": emb_tok,
                    "volume_discount_nanos": vol_disc,
                    "volume_discount_usd": nanos_to_usd_str(vol_disc),
                    "total_cost_nanos": cost_nanos,
                    "total_cost_nanos_str": str(cost_nanos),
                    "total_cost_usd": nanos_to_usd_str(cost_nanos),
                }
            )

        return {
            "org_id": org_id,
            "group_by": group_by,
            "groups": groups,
            "totals": {
                "event_count": tot_events,
                "input_tokens": tot_in,
                "output_tokens": tot_out,
                "reasoning_tokens": tot_reas,
                "cached_tokens": tot_cached,
                "compute_ms": tot_comp_ms,
                "tool_calls": tot_tools,
                "image_count": tot_img_cnt,
                "image_kilopixels": tot_img_kpx,
                "audio_input_ms": tot_aud_in_ms,
                "audio_output_ms": tot_aud_out_ms,
                "video_ms": tot_vid_ms,
                "embedding_tokens": tot_emb_tok,
                "volume_discount_nanos": tot_vol_disc,
                "volume_discount_usd": nanos_to_usd_str(tot_vol_disc),
                "total_cost_nanos": tot_cost,
                "total_cost_nanos_str": str(tot_cost),
                "total_cost_usd": nanos_to_usd_str(tot_cost),
            },
        }
