from __future__ import annotations

import asyncio
import json

import pytest

from token_ledger.api import LedgerContainer
from token_ledger.errors import OrganizationFrozenError, WebhookSignatureError
from token_ledger.ledger_service import (
    SYS_CHARGEBACK_LOSS,
    SYS_STRIPE_CLEARING,
    SYS_USAGE_REVENUE,
)
from token_ledger.money import usd_to_nanos
from token_ledger.stripe_service import sign_stripe_payload


def _make_signed(secret: str, event: dict[str, object]) -> tuple[bytes, str]:
    raw = json.dumps(event).encode("utf-8")
    return raw, sign_stripe_payload(raw, secret)


async def test_stripe_signature_validation_and_duplicate_webhook_storm(
    container: LedgerContainer,
) -> None:
    await container.ledger.create_organization(
        org_id="org_strp", name="Stripe Co", postpaid_credit_limit_nanos=usd_to_nanos("50.00")
    )
    secret = container.stripe.webhook_secret

    raw, _ = _make_signed(
        secret,
        {
            "id": "evt_bad_sig",
            "type": "invoice.paid",
            "data": {
                "object": {"id": "in_1", "amount_paid": 1000, "metadata": {"org_id": "org_strp"}}
            },
        },
    )
    with pytest.raises(WebhookSignatureError):
        await container.stripe.process_webhook(raw_body=raw, signature_header="t=123,v1=deadbeef")

    raw_ok, sig_ok = _make_signed(
        secret,
        {
            "id": "evt_paid_40",
            "type": "invoice.paid",
            "data": {
                "object": {"id": "in_40", "amount_paid": 4000, "metadata": {"org_id": "org_strp"}}
            },
        },
    )
    results = await asyncio.gather(
        *[
            container.stripe.process_webhook(raw_body=raw_ok, signature_header=sig_ok)
            for _ in range(15)
        ]
    )
    assert sum(1 for r in results if not r.idempotent_replay) == 1
    assert sum(1 for r in results if r.idempotent_replay) == 14

    summary = await container.ledger.get_org_summary("org_strp")
    assert summary["prepaid_credits_nanos"] == usd_to_nanos("40.00")
    assert await container.ledger.get_account_balance(SYS_STRIPE_CLEARING) == usd_to_nanos("40.00")


async def test_refund_dispute_freeze_and_three_way_reconciliation(
    container: LedgerContainer,
) -> None:
    await container.ledger.create_organization(org_id="org_disp", name="Dispute Co")
    secret = container.stripe.webhook_secret

    # 1. Invoice paid $100
    raw, sig = _make_signed(
        secret,
        {
            "id": "evt_p100",
            "type": "invoice.paid",
            "data": {
                "object": {"id": "in_100", "amount_paid": 10000, "metadata": {"org_id": "org_disp"}}
            },
        },
    )
    await container.stripe.process_webhook(raw_body=raw, signature_header=sig)

    # 2. Org burns $60.00 of Opus tokens (leaving $40.00 unspent prepaid)
    await container.metering.ingest_usage(
        org_id="org_disp",
        idempotency_key="disp_burn_60",
        request_id="req_disp_60",
        model="claude-opus-4-5",
        input_tokens=0,
        output_tokens=800_000,
    )

    # 3. Partial refund $20 -> prepaid drops to $20, clearing drops to $80
    raw, sig = _make_signed(
        secret,
        {
            "id": "evt_r20",
            "type": "charge.refunded",
            "data": {
                "object": {
                    "id": "ch_20",
                    "amount_refunded": 2000,
                    "metadata": {"org_id": "org_disp"},
                }
            },
        },
    )
    await container.stripe.process_webhook(raw_body=raw, signature_header=sig)
    assert (await container.ledger.get_org_summary("org_disp"))[
        "prepaid_credits_nanos"
    ] == usd_to_nanos("20.00")

    # 4. Dispute opened $30 -> org automatically frozen!
    raw, sig = _make_signed(
        secret,
        {
            "id": "evt_d30",
            "type": "charge.dispute.created",
            "data": {
                "object": {
                    "id": "dp_30",
                    "amount": 3000,
                    "metadata": {"org_id": "org_disp", "auto_freeze": "true"},
                }
            },
        },
    )
    await container.stripe.process_webhook(raw_body=raw, signature_header=sig)

    with pytest.raises(OrganizationFrozenError):
        await container.holds.place_hold(
            org_id="org_disp",
            model="claude-sonnet-4-5",
            estimated_max_nanos=usd_to_nanos("1.00"),
            idempotency_key="blocked_frozen",
        )

    # 5. Dispute lost $30 -> claws back $20 unspent prepaid + books $10 real chargeback loss!
    raw, sig = _make_signed(
        secret,
        {
            "id": "evt_d30_lost",
            "type": "charge.dispute.lost",
            "data": {"object": {"id": "dp_30", "amount": 3000, "metadata": {"org_id": "org_disp"}}},
        },
    )
    await container.stripe.process_webhook(raw_body=raw, signature_header=sig)
    assert (await container.ledger.get_org_summary("org_disp"))["prepaid_credits_nanos"] == 0
    assert await container.ledger.get_account_balance(SYS_CHARGEBACK_LOSS) == usd_to_nanos("10.00")
    assert await container.ledger.get_account_balance(SYS_STRIPE_CLEARING) == usd_to_nanos("50.00")

    # 6. Three-way reconciliation CLEAN with matching $50 external Stripe payout
    clean = await container.reconciliation.run_reconciliation(
        external_stripe_net_settled_nanos=usd_to_nanos("50.00")
    )
    assert clean.run.status == "CLEAN"
    assert clean.run.stripe_vs_ledger_diff_nanos == 0
    assert clean.run.grant_backing_diff_nanos == 0

    # 7. Simulate missing webhook: external Stripe export says $50.01 -> 1-cent discrepancy caught!
    bad = await container.reconciliation.run_reconciliation(
        external_stripe_net_settled_nanos=usd_to_nanos("50.01")
    )
    assert bad.run.status == "DISCREPANCY_FOUND"
    assert bad.run.stripe_vs_ledger_diff_nanos == usd_to_nanos("0.01")


async def test_stripe_refund_during_active_hold_preserves_invariants_and_offsets_ar(
    container: LedgerContainer,
) -> None:
    await container.ledger.create_organization(org_id="org_ref_hold", name="Refund Hold Co")
    secret = container.stripe.webhook_secret

    raw, sig = _make_signed(
        secret,
        {
            "id": "evt_rh_pay100",
            "type": "invoice.paid",
            "data": {
                "object": {
                    "id": "in_rh100",
                    "amount_paid": 10000,
                    "metadata": {"org_id": "org_ref_hold"},
                }
            },
        },
    )
    await container.stripe.process_webhook(raw_body=raw, signature_header=sig)

    hold = await container.holds.place_hold(
        org_id="org_ref_hold",
        model="claude-opus-4-5",
        estimated_max_nanos=usd_to_nanos("80.00"),
        idempotency_key="rh_h80",
    )

    raw, sig = _make_signed(
        secret,
        {
            "id": "evt_rh_ref50",
            "type": "charge.refunded",
            "data": {
                "object": {
                    "id": "ch_rh50",
                    "amount_refunded": 5000,
                    "metadata": {"org_id": "org_ref_hold"},
                }
            },
        },
    )
    await container.stripe.process_webhook(raw_body=raw, signature_header=sig)

    assert await container.ledger.get_account_balance(SYS_USAGE_REVENUE) == 0
    mid = await container.ledger.get_org_summary("org_ref_hold")
    assert mid["prepaid_credits_nanos"] == 0
    assert mid["held_credits_nanos"] == usd_to_nanos("80.00")
    assert mid["postpaid_ar_nanos"] == usd_to_nanos("30.00")
    assert (await container.reconciliation.run_reconciliation()).run.status == "CLEAN"

    await container.holds.release_hold(hold_id=hold.id, reason="upstream_cancelled")
    after = await container.ledger.get_org_summary("org_ref_hold")
    assert after["prepaid_credits_nanos"] == usd_to_nanos("50.00")
    assert after["held_credits_nanos"] == 0
    assert after["postpaid_ar_nanos"] == 0
    assert await container.ledger.get_account_balance(SYS_STRIPE_CLEARING) == usd_to_nanos("50.00")

    recon = await container.reconciliation.run_reconciliation()
    assert recon.run.status == "CLEAN"
    assert recon.run.grant_backing_diff_nanos == 0


async def test_live_concurrent_reconciliation_no_phantom_discrepancies(
    container: LedgerContainer,
) -> None:
    await container.ledger.create_organization(org_id="org_live_rec", name="Live Recon Co")
    await container.credits.grant_credits(
        org_id="org_live_rec", amount_nanos=usd_to_nanos("100.00")
    )

    async def writer(idx: int) -> None:
        h = await container.holds.place_hold(
            org_id="org_live_rec",
            model="claude-haiku-4-5",
            estimated_max_nanos=usd_to_nanos("0.20"),
            idempotency_key=f"lr_h_{idx}",
        )
        await container.metering.ingest_usage(
            org_id="org_live_rec",
            idempotency_key=f"lr_u_{idx}",
            request_id=f"req_lr_{idx}",
            model="claude-haiku-4-5",
            input_tokens=5_000,
            output_tokens=1_000,
            hold_id=h.id,
        )

    async def reconciler() -> list[str]:
        statuses: list[str] = []
        for _ in range(10):
            rep = await container.reconciliation.run_reconciliation()
            statuses.append(rep.run.status)
        return statuses

    _, statuses = await asyncio.gather(
        asyncio.gather(*[writer(i) for i in range(40)]),
        reconciler(),
    )
    assert all(s == "CLEAN" for s in statuses)
