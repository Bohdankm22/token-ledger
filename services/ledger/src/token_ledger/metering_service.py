"""At-least-once, out-of-order, idempotent LLM usage metering service.

Guarantees:
- Retrying the same `(idempotency_key, payload)` safely returns the original `UsageEvent`
  without double-charging.
- Reusing an `idempotency_key` with a different payload raises `409 IdempotencyConflictError`.
- Late-arriving / out-of-order events are priced using the pricing version effective at
  `event_timestamp`, NOT ingestion time.
- If `hold_id` is provided, usage ingestion atomically settles the pre-flight hold and posts
  the ledger journal inside a single ACID transaction.
"""

from __future__ import annotations

import hashlib
import json
import uuid
from dataclasses import dataclass
from datetime import UTC, datetime

from sqlalchemy import select

from token_ledger.credits_service import CreditsService
from token_ledger.db import Database
from token_ledger.errors import EntityNotFoundError, IdempotencyConflictError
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
from token_ledger.money import UsageCostBreakdown, compute_claude_usage_cost
from token_ledger.pricing_service import PricingService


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
    cache_creation_input_tokens: int,
    cache_read_input_tokens: int,
    tool_calls: int,
    is_batch: bool,
    hold_id: str | None,
    event_timestamp: datetime | None,
) -> str:
    canonical = json.dumps(
        {
            "org_id": org_id,
            "request_id": request_id,
            "model": model,
            "input_tokens": input_tokens,
            "output_tokens": output_tokens,
            "cache_creation_input_tokens": cache_creation_input_tokens,
            "cache_read_input_tokens": cache_read_input_tokens,
            "tool_calls": tool_calls,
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
    ) -> None:
        self.db = db
        self.ledger = ledger
        self.credits = credits
        self.holds = holds
        self.pricing = pricing

    async def ingest_usage(
        self,
        *,
        org_id: str,
        idempotency_key: str,
        request_id: str,
        model: str,
        input_tokens: int,
        output_tokens: int,
        cache_creation_input_tokens: int = 0,
        cache_read_input_tokens: int = 0,
        tool_calls: int = 0,
        is_batch: bool = False,
        hold_id: str | None = None,
        event_timestamp: datetime | None = None,
    ) -> MeteringResult:
        eff_ts = _norm(event_timestamp)
        payload_hash = compute_payload_hash(
            org_id=org_id,
            request_id=request_id,
            model=model,
            input_tokens=input_tokens,
            output_tokens=output_tokens,
            cache_creation_input_tokens=cache_creation_input_tokens,
            cache_read_input_tokens=cache_read_input_tokens,
            tool_calls=tool_calls,
            is_batch=is_batch,
            hold_id=hold_id,
            event_timestamp=event_timestamp,
        )

        # Resolve effective-dated rate before entering write lock
        pv, rate = await self.pricing.resolve_rate(model, eff_ts)
        breakdown = compute_claude_usage_cost(
            rate,
            input_tokens=input_tokens,
            output_tokens=output_tokens,
            cache_creation_input_tokens=cache_creation_input_tokens,
            cache_read_input_tokens=cache_read_input_tokens,
            tool_calls=tool_calls,
            is_batch=is_batch,
        )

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
                return MeteringResult(event=existing, idempotent_replay=True, breakdown=breakdown)

            journal_id: str | None
            if hold_id is not None:
                _, journal_id = await self.holds.settle_hold_in_tx(
                    session,
                    hold_id=hold_id,
                    actual_cost_nanos=breakdown.total_nanos,
                    reference_id=request_id,
                    effective_at=eff_ts,
                    expected_org_id=org_id,
                )
            else:
                if breakdown.total_nanos == 0:
                    # Zero-token event still needs an auditable zero-cost marker? Keep ledger strictly positive:
                    # Post a 0-cost event only if total_nanos > 0; otherwise reject zero-unit billing events.
                    raise ValueError("Usage event must have non-zero billable cost")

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
                        PostingLine(org_prepaid_account(org_id), "DEBIT", alloc.prepaid_nanos)
                    )
                if alloc.postpaid_nanos > 0:
                    lines.append(
                        PostingLine(org_postpaid_ar_account(org_id), "DEBIT", alloc.postpaid_nanos)
                    )

                entry = await self.ledger.post_entry_in_tx(
                    session,
                    entry_type="USAGE_CHARGE",
                    description=f"LLM usage charge {model} req={request_id}",
                    org_id=org_id,
                    reference_id=request_id,
                    idempotency_key=f"usage:{idempotency_key}",
                    effective_at=eff_ts,
                    lines=lines,
                )
                journal_id = entry.id

            org = await session.get(Organization, org_id)
            if org is None:
                raise EntityNotFoundError(f"Organization not found: {org_id}")
            org.cumulative_spend_nanos += breakdown.total_nanos

            ev = UsageEvent(
                id=f"ue_{uuid.uuid4().hex[:18]}",
                idempotency_key=idempotency_key,
                payload_hash=payload_hash,
                org_id=org_id,
                request_id=request_id,
                model=model,
                pricing_version_id=pv.id,
                input_tokens=input_tokens,
                output_tokens=output_tokens,
                cache_creation_input_tokens=cache_creation_input_tokens,
                cache_read_input_tokens=cache_read_input_tokens,
                tool_calls=tool_calls,
                is_batch=is_batch,
                computed_cost_nanos=breakdown.total_nanos,
                hold_id=hold_id,
                journal_entry_id=journal_id,
                event_timestamp=eff_ts,
            )
            session.add(ev)
            await session.flush()
            return MeteringResult(event=ev, idempotent_replay=False, breakdown=breakdown)
