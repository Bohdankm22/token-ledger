from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest

from token_ledger.api import LedgerContainer
from token_ledger.errors import (
    HoldOwnershipError,
    InsufficientCreditsError,
    InvalidHoldStateError,
    OrganizationFrozenError,
    SpendCapExceededError,
)
from token_ledger.money import usd_to_nanos


async def test_fifo_expiring_promo_credits_burn_before_prepaid(container: LedgerContainer) -> None:
    await container.ledger.create_organization(org_id="org_fifo", name="FIFO Labs")
    now = datetime(2026, 12, 5, 12, 0, tzinfo=UTC)

    g_prepaid = await container.credits.grant_credits(
        org_id="org_fifo",
        amount_nanos=usd_to_nanos("10.00"),
        grant_type="PREPAID",
        effective_at=now,
    )
    g_promo_later = await container.credits.grant_credits(
        org_id="org_fifo",
        amount_nanos=usd_to_nanos("2.00"),
        grant_type="PROMOTIONAL",
        expires_at=now + timedelta(days=30),
        effective_at=now,
    )
    g_promo_soon = await container.credits.grant_credits(
        org_id="org_fifo",
        amount_nanos=usd_to_nanos("1.50"),
        grant_type="PROMOTIONAL",
        expires_at=now + timedelta(days=3),
        effective_at=now,
    )

    # Spend $4.00 via Claude Sonnet (input=1M -> $3.00, output=66,667 -> ~$1.00; use exact 1M input + 200k input? Let's use 1M input ($3) + 0? No, use 100k output ($1.50) + 500k input ($1.50) = $3.00? Note long context >200k!)
    # Use 100k input ($0.30) + 100k output ($1.50) = $1.80 -> drains $1.50 promo_soon + $0.30 promo_later!
    res = await container.metering.ingest_usage(
        org_id="org_fifo",
        idempotency_key="fifo_u1",
        request_id="req_fifo_1",
        model="claude-sonnet-4-5",
        input_tokens=100_000,
        output_tokens=100_000,
        event_timestamp=now + timedelta(minutes=5),
    )
    assert res.event.computed_cost_nanos == usd_to_nanos("1.80")

    grants = {g.id: g.remaining_nanos for g in await container.credits.list_grants("org_fifo")}
    assert grants[g_promo_soon.id] == 0
    assert grants[g_promo_later.id] == usd_to_nanos("1.70")
    assert grants[g_prepaid.id] == usd_to_nanos("10.00")


async def test_preflight_hold_settle_release_and_ttl_expiry(container: LedgerContainer) -> None:
    await container.ledger.create_organization(org_id="org_hld", name="Hold Corp")
    await container.credits.grant_credits(org_id="org_hld", amount_nanos=usd_to_nanos("5.00"))
    t0 = datetime(2026, 12, 5, 10, 0, tzinfo=UTC)

    # 1. Place $2.00 hold -> prepaid becomes $3.00, held becomes $2.00
    h1 = await container.holds.place_hold(
        org_id="org_hld",
        model="claude-sonnet-4-5",
        estimated_max_nanos=usd_to_nanos("2.00"),
        idempotency_key="h1",
        ttl_seconds=60,
        now=t0,
    )
    s1 = await container.ledger.get_org_summary("org_hld")
    assert s1["prepaid_credits_nanos"] == usd_to_nanos("3.00")
    assert s1["held_credits_nanos"] == usd_to_nanos("2.00")

    # 2. Settle h1 via usage costing $0.45 -> $1.55 released back to prepaid ($4.55 total)
    await container.metering.ingest_usage(
        org_id="org_hld",
        idempotency_key="u_h1",
        request_id="req_h1",
        model="claude-sonnet-4-5",
        input_tokens=50_000,  # $0.15
        output_tokens=20_000,  # $0.30
        hold_id=h1.id,
        event_timestamp=t0 + timedelta(seconds=10),
    )
    s2 = await container.ledger.get_org_summary("org_hld")
    assert s2["prepaid_credits_nanos"] == usd_to_nanos("4.55")
    assert s2["held_credits_nanos"] == 0

    # Re-settling an already settled hold must fail cleanly
    with pytest.raises(InvalidHoldStateError):
        await container.holds.settle_hold(hold_id=h1.id, actual_cost_nanos=100)

    # 3. Place $4.00 hold -> trying a second $1.00 hold fails (only $0.55 left)
    h2 = await container.holds.place_hold(
        org_id="org_hld",
        model="claude-opus-4-5",
        estimated_max_nanos=usd_to_nanos("4.00"),
        idempotency_key="h2",
        ttl_seconds=30,
        now=t0,
    )
    with pytest.raises(InsufficientCreditsError):
        await container.holds.place_hold(
            org_id="org_hld",
            model="claude-opus-4-5",
            estimated_max_nanos=usd_to_nanos("1.00"),
            idempotency_key="h3_over_budget",
            ttl_seconds=30,
            now=t0,
        )

    # 4. TTL sweeper expires h2 after 31s -> full $4.55 restored
    swept = await container.holds.sweep_expired_holds(as_of=t0 + timedelta(seconds=31))
    assert len(swept) == 1 and swept[0].id == h2.id and swept[0].status == "EXPIRED"
    s3 = await container.ledger.get_org_summary("org_hld")
    assert s3["prepaid_credits_nanos"] == usd_to_nanos("4.55")
    assert s3["held_credits_nanos"] == 0

    recon = await container.reconciliation.run_reconciliation()
    assert recon.run.status == "CLEAN"


async def test_cross_org_hold_hijacking_rejected(container: LedgerContainer) -> None:
    await container.ledger.create_organization(org_id="org_victim", name="Victim Co")
    await container.ledger.create_organization(org_id="org_attacker", name="Attacker Co")
    await container.credits.grant_credits(org_id="org_victim", amount_nanos=usd_to_nanos("20.00"))

    victim_hold = await container.holds.place_hold(
        org_id="org_victim",
        model="claude-sonnet-4-5",
        estimated_max_nanos=usd_to_nanos("5.00"),
        idempotency_key="victim_h1",
    )

    with pytest.raises(HoldOwnershipError):
        await container.metering.ingest_usage(
            org_id="org_attacker",
            idempotency_key="hijack_u1",
            request_id="req_hijack",
            model="claude-sonnet-4-5",
            input_tokens=10_000,
            output_tokens=2_000,
            hold_id=victim_hold.id,
        )

    with pytest.raises(HoldOwnershipError):
        await container.holds.release_hold(
            hold_id=victim_hold.id,
            reason="hijack_release",
            expected_org_id="org_attacker",
        )

    victim_summary = await container.ledger.get_org_summary("org_victim")
    assert victim_summary["prepaid_credits_nanos"] == usd_to_nanos("15.00")
    assert victim_summary["held_credits_nanos"] == usd_to_nanos("5.00")


async def test_frozen_org_captures_inflight_active_hold_but_blocks_new_holds(
    container: LedgerContainer,
) -> None:
    import json

    from token_ledger.stripe_service import sign_stripe_payload

    await container.ledger.create_organization(org_id="org_freeze_cap", name="Freeze Capture Co")
    await container.credits.grant_credits(
        org_id="org_freeze_cap", amount_nanos=usd_to_nanos("50.00")
    )

    inflight_hold = await container.holds.place_hold(
        org_id="org_freeze_cap",
        model="claude-sonnet-4-5",
        estimated_max_nanos=usd_to_nanos("2.00"),
        idempotency_key="inflight_h1",
    )

    raw = json.dumps(
        {
            "id": "evt_disp_midstream",
            "type": "charge.dispute.created",
            "data": {
                "object": {
                    "id": "dp_mid",
                    "amount": 5000,
                    "metadata": {"org_id": "org_freeze_cap", "auto_freeze": "true"},
                }
            },
        }
    ).encode()
    await container.stripe.process_webhook(
        raw_body=raw,
        signature_header=sign_stripe_payload(raw, container.stripe.webhook_secret),
    )

    with pytest.raises(OrganizationFrozenError):
        await container.holds.place_hold(
            org_id="org_freeze_cap",
            model="claude-sonnet-4-5",
            estimated_max_nanos=usd_to_nanos("1.00"),
            idempotency_key="blocked_after_freeze",
        )
    with pytest.raises(OrganizationFrozenError):
        await container.metering.ingest_usage(
            org_id="org_freeze_cap",
            idempotency_key="unheld_after_freeze",
            request_id="req_unheld_frozen",
            model="claude-sonnet-4-5",
            input_tokens=10_000,
            output_tokens=1_000,
        )

    res = await container.metering.ingest_usage(
        org_id="org_freeze_cap",
        idempotency_key="inflight_u1",
        request_id="req_inflight_1",
        model="claude-sonnet-4-5",
        input_tokens=100_000,
        output_tokens=20_000,
        hold_id=inflight_hold.id,
    )
    assert res.event.computed_cost_nanos == usd_to_nanos("0.60")
    summary = await container.ledger.get_org_summary("org_freeze_cap")
    assert summary["is_frozen"] is True
    assert summary["held_credits_nanos"] == 0
    assert summary["prepaid_credits_nanos"] == usd_to_nanos("49.40")

    recon = await container.reconciliation.run_reconciliation()
    assert recon.run.status == "CLEAN"


async def test_expired_promo_grant_swept_and_blocks_free_compute_loop(
    container: LedgerContainer,
) -> None:
    await container.ledger.create_organization(org_id="org_exp_promo", name="Promo Expiry Co")
    t0 = datetime(2026, 12, 1, 10, 0, tzinfo=UTC)
    exp = t0 + timedelta(days=7)

    await container.credits.grant_credits(
        org_id="org_exp_promo",
        amount_nanos=usd_to_nanos("10.00"),
        grant_type="PROMOTIONAL",
        effective_at=t0,
        expires_at=exp,
    )

    h_valid = await container.holds.place_hold(
        org_id="org_exp_promo",
        model="claude-sonnet-4-5",
        estimated_max_nanos=usd_to_nanos("2.00"),
        idempotency_key="h_before_exp",
        now=exp - timedelta(seconds=10),
    )
    await container.metering.ingest_usage(
        org_id="org_exp_promo",
        idempotency_key="u_after_exp",
        request_id="req_mid_exp",
        model="claude-sonnet-4-5",
        input_tokens=100_000,
        output_tokens=0,
        hold_id=h_valid.id,
        event_timestamp=exp + timedelta(seconds=5),
    )
    summary = await container.ledger.get_org_summary("org_exp_promo")
    assert summary["prepaid_credits_nanos"] == 0
    assert summary["held_credits_nanos"] == 0

    with pytest.raises(InsufficientCreditsError):
        await container.holds.place_hold(
            org_id="org_exp_promo",
            model="claude-sonnet-4-5",
            estimated_max_nanos=usd_to_nanos("1.00"),
            idempotency_key="h_after_exp",
            now=exp + timedelta(minutes=1),
        )

    await container.ledger.create_organization(org_id="org_exp_sweep", name="Sweep Co")
    await container.credits.grant_credits(
        org_id="org_exp_sweep",
        amount_nanos=usd_to_nanos("5.00"),
        grant_type="PROMOTIONAL",
        effective_at=t0,
        expires_at=exp,
    )
    swept = await container.credits.sweep_expired_grants(as_of=exp + timedelta(seconds=1))
    assert len(swept) == 1
    assert swept[0].expired_nanos == usd_to_nanos("5.00")
    assert (await container.ledger.get_org_summary("org_exp_sweep"))["prepaid_credits_nanos"] == 0

    recon = await container.reconciliation.run_reconciliation()
    assert recon.run.status == "CLEAN"
    assert recon.run.grant_backing_diff_nanos == 0


async def test_postpaid_holds_and_prepaid_spend_limit_cap(container: LedgerContainer) -> None:
    await container.ledger.create_organization(
        org_id="org_ent_postpaid",
        name="Enterprise Postpaid",
        postpaid_credit_limit_nanos=usd_to_nanos("50.00"),
    )
    h_pp = await container.holds.place_hold(
        org_id="org_ent_postpaid",
        model="claude-sonnet-4-5",
        estimated_max_nanos=usd_to_nanos("30.00"),
        idempotency_key="pp_h1",
    )
    assert h_pp.held_prepaid_nanos == 0
    assert h_pp.held_postpaid_nanos == usd_to_nanos("30.00")

    with pytest.raises(InsufficientCreditsError):
        await container.holds.place_hold(
            org_id="org_ent_postpaid",
            model="claude-sonnet-4-5",
            estimated_max_nanos=usd_to_nanos("25.00"),
            idempotency_key="pp_h2_over",
        )

    await container.metering.ingest_usage(
        org_id="org_ent_postpaid",
        idempotency_key="pp_u1",
        request_id="req_pp_1",
        model="claude-sonnet-4-5",
        input_tokens=100_000,
        output_tokens=100_000,
        hold_id=h_pp.id,
    )
    pp_summary = await container.ledger.get_org_summary("org_ent_postpaid")
    assert pp_summary["postpaid_ar_nanos"] == usd_to_nanos("1.80")
    assert pp_summary["held_postpaid_nanos"] == 0
    assert pp_summary["cumulative_spend_nanos"] == usd_to_nanos("1.80")

    await container.ledger.create_organization(
        org_id="org_capped",
        name="Capped Prepaid Co",
        spend_limit_nanos=usd_to_nanos("2.00"),
        soft_alert_threshold_bps=8000,
    )
    await container.credits.grant_credits(org_id="org_capped", amount_nanos=usd_to_nanos("100.00"))

    await container.metering.ingest_usage(
        org_id="org_capped",
        idempotency_key="cap_u1",
        request_id="req_cap_1",
        model="claude-sonnet-4-5",
        input_tokens=100_000,
        output_tokens=100_000,
    )
    cap_summary = await container.ledger.get_org_summary("org_capped")
    assert cap_summary["soft_alert_triggered"] is True

    with pytest.raises(SpendCapExceededError):
        await container.holds.place_hold(
            org_id="org_capped",
            model="claude-sonnet-4-5",
            estimated_max_nanos=usd_to_nanos("0.50"),
            idempotency_key="cap_h_over",
        )

    recon = await container.reconciliation.run_reconciliation()
    assert recon.run.status == "CLEAN"
