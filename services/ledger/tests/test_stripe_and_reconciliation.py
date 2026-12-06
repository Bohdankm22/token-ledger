from __future__ import annotations

import asyncio
import json

import pytest

from token_ledger.api import LedgerContainer
from token_ledger.errors import OrganizationFrozenError, WebhookSignatureError
from token_ledger.ledger_service import SYS_CHARGEBACK_LOSS, SYS_STRIPE_CLEARING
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

    # 15 concurrent copies of the SAME invoice.paid webhook ($40.00) -> credited ONCE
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

    # 2. Partial refund $20 -> prepaid drops to $80, clearing drops to $80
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
    ] == usd_to_nanos("80.00")

    # 3. Dispute opened $30 -> org automatically frozen!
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

    # 4. Dispute lost $30 -> chargeback loss expense = $30, disputed AR = 0
    raw, sig = _make_signed(
        secret,
        {
            "id": "evt_d30_lost",
            "type": "charge.dispute.lost",
            "data": {"object": {"id": "dp_30", "amount": 3000, "metadata": {"org_id": "org_disp"}}},
        },
    )
    await container.stripe.process_webhook(raw_body=raw, signature_header=sig)
    assert await container.ledger.get_account_balance(SYS_CHARGEBACK_LOSS) == usd_to_nanos("30.00")
    assert await container.ledger.get_account_balance(SYS_STRIPE_CLEARING) == usd_to_nanos("50.00")

    # 5. Three-way reconciliation CLEAN with matching $50 external Stripe payout
    clean = await container.reconciliation.run_reconciliation(
        external_stripe_net_settled_nanos=usd_to_nanos("50.00")
    )
    assert clean.run.status == "CLEAN"
    assert clean.run.stripe_vs_ledger_diff_nanos == 0

    # 6. Simulate missing webhook: external Stripe export says $50.01 -> 1-cent discrepancy caught!
    bad = await container.reconciliation.run_reconciliation(
        external_stripe_net_settled_nanos=usd_to_nanos("50.01")
    )
    assert bad.run.status == "DISCREPANCY_FOUND"
    assert bad.run.stripe_vs_ledger_diff_nanos == usd_to_nanos("0.01")
