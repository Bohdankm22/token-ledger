from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest

from token_ledger.api import LedgerContainer
from token_ledger.errors import UnbalancedEntryError
from token_ledger.ledger_service import SYS_STRIPE_CLEARING, PostingLine, org_prepaid_account
from token_ledger.money import (
    TokenPricingRate,
    compute_claude_usage_cost,
    nanos_to_usd_str,
    usd_per_mtok_to_nanos_per_token,
    usd_to_nanos,
)


def test_float_inputs_rejected() -> None:
    with pytest.raises(TypeError):
        usd_to_nanos(1.23)  # type: ignore[arg-type]
    with pytest.raises(TypeError):
        usd_per_mtok_to_nanos_per_token(3.0)  # type: ignore[arg-type]


def test_claude_exact_nanodollar_pricing_cache_long_context_and_batch() -> None:
    haiku = TokenPricingRate(
        model="claude-haiku-4-5",
        input_nanos_per_token=usd_per_mtok_to_nanos_per_token("0.80"),  # 800 nanos/tok
        output_nanos_per_token=usd_per_mtok_to_nanos_per_token("4.00"),  # 4000 nanos/tok
        cache_write_nanos_per_token=usd_per_mtok_to_nanos_per_token("1.00"),  # 1000 nanos/tok
        cache_read_nanos_per_token=usd_per_mtok_to_nanos_per_token("0.08"),  # 80 nanos/tok
        tool_call_nanos=usd_to_nanos("0.01"),
        batch_discount_bps=5000,
        long_context_threshold=200_000,
        long_context_multiplier_bps=20_000,
    )
    # 1M cache_read tokens at $0.08/MTok with 50% batch discount -> exact $0.04 (40,000,000 nanos)
    bd = compute_claude_usage_cost(
        haiku,
        input_tokens=0,
        output_tokens=0,
        cache_read_input_tokens=100_000,
        is_batch=True,
    )
    assert bd.total_nanos == 4_000_000  # exact $0.004000
    assert nanos_to_usd_str(bd.total_nanos) == "0.004000"
    assert not bd.long_context_applied
    assert bd.batch_discount_applied

    # Long context (>200k prompt tokens) doubles token costs
    bd_long = compute_claude_usage_cost(
        haiku,
        input_tokens=200_001,
        output_tokens=1_000,
        tool_calls=2,
    )
    assert bd_long.long_context_applied
    expected = (200_001 * 800 * 2) + (1_000 * 4_000 * 2) + (2 * usd_to_nanos("0.01"))
    assert bd_long.total_nanos == expected


async def test_unbalanced_journal_rejected_and_point_in_time_balance(
    container: LedgerContainer,
) -> None:
    await container.ledger.create_organization(org_id="org_pit", name="PIT Corp")
    t1 = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)
    t2 = t1 + timedelta(hours=2)

    await container.credits.grant_credits(
        org_id="org_pit", amount_nanos=usd_to_nanos("100.00"), effective_at=t1
    )
    await container.credits.grant_credits(
        org_id="org_pit", amount_nanos=usd_to_nanos("50.00"), effective_at=t2
    )

    prepaid_id = org_prepaid_account("org_pit")
    assert await container.ledger.get_point_in_time_balance(prepaid_id, t1) == usd_to_nanos(
        "100.00"
    )
    assert await container.ledger.get_point_in_time_balance(prepaid_id, t2) == usd_to_nanos(
        "150.00"
    )

    with pytest.raises(UnbalancedEntryError):
        async with container.db.transaction() as session:
            await container.ledger.post_entry_in_tx(
                session,
                entry_type="BAD",
                description="unbalanced",
                lines=[
                    PostingLine(SYS_STRIPE_CLEARING, "DEBIT", 100),
                    PostingLine(prepaid_id, "CREDIT", 99),
                ],
            )


async def test_effective_dated_pricing_for_late_arriving_events(container: LedgerContainer) -> None:
    await container.ledger.create_organization(org_id="org_late", name="Late Events Co")
    await container.credits.grant_credits(org_id="org_late", amount_nanos=usd_to_nanos("100.00"))

    cutoff = datetime(2026, 12, 1, 0, 0, tzinfo=UTC)
    # Cut Sonnet price in half starting Dec 1 00:00 UTC
    new_pv = await container.pricing.publish_pricing_version(
        model="claude-sonnet-4-5",
        input_usd_per_mtok="1.50",
        output_usd_per_mtok="7.50",
        cache_write_usd_per_mtok="1.875",
        cache_read_usd_per_mtok="0.15",
        effective_from=cutoff,
    )

    # Event from 23:59 BEFORE price drop arrives late -> must use old $3.00/MTok rate!
    old_res = await container.metering.ingest_usage(
        org_id="org_late",
        idempotency_key="late_before_cutoff",
        request_id="req_before",
        model="claude-sonnet-4-5",
        input_tokens=100_000,
        output_tokens=0,
        event_timestamp=cutoff - timedelta(minutes=1),
    )
    # Event AFTER cutoff -> uses new $1.50/MTok rate!
    new_res = await container.metering.ingest_usage(
        org_id="org_late",
        idempotency_key="after_cutoff",
        request_id="req_after",
        model="claude-sonnet-4-5",
        input_tokens=100_000,
        output_tokens=0,
        event_timestamp=cutoff + timedelta(minutes=1),
    )

    assert old_res.event.pricing_version_id == "pv_claude_sonnet_4_v1"
    assert old_res.event.computed_cost_nanos == usd_to_nanos("0.30")
    assert new_res.event.pricing_version_id == new_pv.id
    assert new_res.event.computed_cost_nanos == usd_to_nanos("0.15")


async def test_db_append_only_triggers_and_optimistic_version_guard(
    container: LedgerContainer,
) -> None:
    from sqlalchemy import select, text
    from sqlalchemy.exc import DBAPIError

    from token_ledger.models import LedgerAccount, LedgerLine

    await container.ledger.create_organization(org_id="org_trig", name="Trigger Corp")
    await container.credits.grant_credits(org_id="org_trig", amount_nanos=usd_to_nanos("10.00"))

    prepaid_id = org_prepaid_account("org_trig")
    async with container.db.session_factory() as session:
        acc = await session.get(LedgerAccount, prepaid_id)
        assert acc is not None
        assert acc.version >= 1
        line = (await session.execute(select(LedgerLine).limit(1))).scalar_one()

    with pytest.raises(DBAPIError):
        async with container.db.engine.begin() as conn:
            await conn.execute(
                text("UPDATE ledger_lines SET amount_nanos = 1 WHERE id = :id"),
                {"id": line.id},
            )

    with pytest.raises(DBAPIError):
        async with container.db.engine.begin() as conn:
            await conn.execute(
                text("DELETE FROM journal_entries WHERE id = :id"),
                {"id": line.journal_entry_id},
            )

    # On PostgreSQL, also prove the deferred CONSTRAINT TRIGGER rejects unbalanced SQL inserts
    if not container.db.is_sqlite:
        with pytest.raises(DBAPIError):
            async with container.db.engine.begin() as conn:
                await conn.execute(
                    text(
                        "INSERT INTO journal_entries (id, entry_type, description, effective_at) "
                        "VALUES ('je_bad_trigger', 'BAD', 'unbalanced raw sql', NOW())"
                    )
                )
                await conn.execute(
                    text(
                        "INSERT INTO ledger_lines (journal_entry_id, account_id, side, amount_nanos) "
                        "VALUES ('je_bad_trigger', :acc, 'DEBIT', 100)"
                    ),
                    {"acc": prepaid_id},
                )


async def test_pricing_cache_populates_and_invalidates_on_publish(
    container: LedgerContainer,
) -> None:
    t1 = datetime(2026, 12, 1, 12, 0, tzinfo=UTC)
    pv1, rate1 = await container.pricing.resolve_rate("claude-sonnet-4-5", t1)
    assert "claude-sonnet-4-5" in container.pricing._cache
    assert rate1.input_nanos_per_token == 3_000

    cutoff = datetime(2026, 12, 2, 0, 0, tzinfo=UTC)
    pv2 = await container.pricing.publish_pricing_version(
        model="claude-sonnet-4-5",
        input_usd_per_mtok="2.00",
        output_usd_per_mtok="10.00",
        cache_write_usd_per_mtok="2.50",
        cache_read_usd_per_mtok="0.20",
        effective_from=cutoff,
    )
    assert "claude-sonnet-4-5" not in container.pricing._cache

    resolved_old, _ = await container.pricing.resolve_rate("claude-sonnet-4-5", t1)
    resolved_new, rate_new = await container.pricing.resolve_rate(
        "claude-sonnet-4-5", cutoff + timedelta(minutes=1)
    )
    assert resolved_old.id == pv1.id
    assert resolved_new.id == pv2.id
    assert rate_new.input_nanos_per_token == 2_000
