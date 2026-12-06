from __future__ import annotations

from datetime import UTC, datetime

import pytest

from token_ledger.api import LedgerContainer
from token_ledger.errors import IdempotencyConflictError
from token_ledger.money import usd_to_nanos


async def test_usage_idempotency_replay_and_409_conflict(container: LedgerContainer) -> None:
    await container.ledger.create_organization(org_id="org_idem", name="Idem Corp")
    await container.credits.grant_credits(org_id="org_idem", amount_nanos=usd_to_nanos("20.00"))
    ts = datetime(2026, 12, 5, 14, 0, tzinfo=UTC)

    first = await container.metering.ingest_usage(
        org_id="org_idem",
        idempotency_key="idem_key_001",
        request_id="req_001",
        model="claude-sonnet-4-5",
        input_tokens=10_000,
        output_tokens=2_000,
        event_timestamp=ts,
    )
    assert not first.idempotent_replay

    # Exact retry -> returns original event, does NOT charge twice
    replay = await container.metering.ingest_usage(
        org_id="org_idem",
        idempotency_key="idem_key_001",
        request_id="req_001",
        model="claude-sonnet-4-5",
        input_tokens=10_000,
        output_tokens=2_000,
        event_timestamp=ts,
    )
    assert replay.idempotent_replay
    assert replay.event.id == first.event.id
    assert replay.event.journal_entry_id == first.event.journal_entry_id

    summary = await container.ledger.get_org_summary("org_idem")
    assert (
        summary["prepaid_credits_nanos"] == usd_to_nanos("20.00") - first.event.computed_cost_nanos
    )

    # Same key with altered token count -> 409 Conflict
    with pytest.raises(IdempotencyConflictError):
        await container.metering.ingest_usage(
            org_id="org_idem",
            idempotency_key="idem_key_001",
            request_id="req_001",
            model="claude-sonnet-4-5",
            input_tokens=99_999,
            output_tokens=2_000,
            event_timestamp=ts,
        )
