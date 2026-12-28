"""Day 16 tests: Postpaid billing period close, immutable line-item invoices & Stripe payloads."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta

import httpx
import pytest
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError

from token_ledger.api import LedgerContainer
from token_ledger.errors import (
    InvalidInvoiceStateError,
    InvoiceConflictError,
)
from token_ledger.ledger_service import org_postpaid_ar_account
from token_ledger.money import NANO_PER_CENT, nanos_to_cents_half_up, usd_to_nanos
from token_ledger.stripe_service import sign_stripe_payload
from token_ledger_sdk import TokenLedgerClient


async def test_postpaid_period_close_line_item_grouping_ar_reconciliation_and_stripe_paid_loop(
    container: LedgerContainer,
) -> None:
    # 1. Exact integer half-up cent rounding checks (zero floating point)
    assert nanos_to_cents_half_up(0) == 0
    assert nanos_to_cents_half_up(4_999_999) == 0
    assert nanos_to_cents_half_up(5_000_000) == 1
    assert nanos_to_cents_half_up(15_000_000) == 2
    assert nanos_to_cents_half_up(-5_000_000) == -1
    assert nanos_to_cents_half_up(-4_999_999) == 0

    # Use UTC windows anchored around `now` so Month 1 is strictly closed and Month 2 brackets
    # the live Stripe `invoice.paid` webhook timestamp cleanly.
    now = datetime.now(UTC).replace(microsecond=0)
    m1_start = now - timedelta(days=45)
    m1_mid = now - timedelta(days=30)
    m1_end = now - timedelta(days=15)
    m2_end = now + timedelta(days=15)

    org_id = "org_ent_postpaid"
    await container.ledger.create_organization(
        org_id=org_id,
        name="Enterprise Postpaid Corp",
        postpaid_credit_limit_nanos=usd_to_nanos("500.00"),
    )

    # Grant $5.00 prepaid at start of Month 1 to prove hybrid prepaid + postpaid AR accounting
    await container.credits.grant_credits(
        org_id=org_id,
        amount_nanos=usd_to_nanos("5.00"),
        grant_type="PREPAID",
        idempotency_key="inv_test_prepaid_grant",
        effective_at=m1_start + timedelta(minutes=1),
    )

    # Publish a mid-month price update for gpt-4.1 so Month 1 produces 2 distinct pricing versions
    pv_gpt_v2 = await container.pricing.publish_pricing_version(
        model="gpt-4.1",
        provider="openai",
        billing_mode="PER_TOKEN",
        input_usd_per_mtok="3.00",
        output_usd_per_mtok="12.00",
        effective_from=m1_mid,
    )

    # Month 1 Event A1 & A2: gpt-4.1 under v1 ($2/M in, $8/M out) -> 2 events grouped into 1 line
    # 1M input ($2.00) + 500k output ($4.00) = $6.00 each -> $12.00 total
    e_a1 = await container.metering.ingest_usage(
        org_id=org_id,
        idempotency_key="m1_gpt_v1_1",
        request_id="req_m1_1",
        model="gpt-4.1",
        provider="openai",
        deployment="cloud-api",
        input_tokens=1_000_000,
        output_tokens=500_000,
        event_timestamp=m1_start + timedelta(days=2),
    )
    e_a2 = await container.metering.ingest_usage(
        org_id=org_id,
        idempotency_key="m1_gpt_v1_2",
        request_id="req_m1_2",
        model="gpt-4.1",
        provider="openai",
        deployment="cloud-api",
        input_tokens=1_000_000,
        output_tokens=500_000,
        event_timestamp=m1_start + timedelta(days=5),
    )
    assert e_a1.event.pricing_version_id == e_a2.event.pricing_version_id

    # Month 1 Event B: gpt-4.1 under v2 ($3/M in, $12/M out) on same deployment -> separate line!
    # 1M input ($3.00) + 250k output ($3.00) = $6.00
    e_b = await container.metering.ingest_usage(
        org_id=org_id,
        idempotency_key="m1_gpt_v2_1",
        request_id="req_m1_3",
        model="gpt-4.1",
        provider="openai",
        deployment="cloud-api",
        input_tokens=1_000_000,
        output_tokens=250_000,
        event_timestamp=m1_mid + timedelta(days=1),
    )
    assert e_b.event.pricing_version_id == pv_gpt_v2.id
    assert e_b.event.pricing_version_id != e_a1.event.pricing_version_id

    # Month 1 Event C, D, E: three sub-cent fractional lines across different models/deployments
    # Each costs $0.004 (4,000,000 nanos -> rounds to 0 cents individually), while 3 * $0.004 =
    # $0.012 (12,000,000 nanos -> adds +1 cent to invoice total!), forcing an explicit Stripe
    # sub-cent rounding reconciliation line item!
    # claude-sonnet-4-5 ($3/M in, $15/M out): 800 in ($0.0024) + 100 out ($0.0015) = $0.0039
    e_c = await container.metering.ingest_usage(
        org_id=org_id,
        idempotency_key="m1_claude_subcent",
        request_id="req_m1_4",
        model="claude-sonnet-4-5",
        provider="anthropic",
        deployment="cloud-api",
        input_tokens=800,
        output_tokens=100,
        event_timestamp=m1_mid + timedelta(days=2),
    )
    # gpt-4.1 on dedicated deployment (separate grouping key from cloud-api):
    # v2 ($3/M in, $12/M out): 1,000 in ($0.003) + 100 out ($0.0012) = $0.0042
    e_d = await container.metering.ingest_usage(
        org_id=org_id,
        idempotency_key="m1_gpt_dedicated_subcent",
        request_id="req_m1_5",
        model="gpt-4.1",
        provider="openai",
        deployment="dedicated-us-east",
        input_tokens=1_000,
        output_tokens=100,
        event_timestamp=m1_mid + timedelta(days=3),
    )
    # Self-hosted GPU ($3.60/hr = 1,000 nanos/ms): 4,000 ms = $0.0040
    e_e = await container.metering.ingest_usage(
        org_id=org_id,
        idempotency_key="m1_gpu_subcent",
        request_id="req_m1_6",
        model="oss/llama-3.3-70b-vllm-h100",
        provider="self-hosted-vllm",
        deployment="vllm-h100-west",
        compute_ms=4_000,
        event_timestamp=m1_mid + timedelta(days=4),
    )
    # Total sub-cent usage: 3,900,000 + 4,200,000 + 4,000,000 = 12,100,000 nanos ($0.0121 -> +1¢)
    expected_m1_usage = (
        e_a1.event.computed_cost_nanos
        + e_a2.event.computed_cost_nanos
        + e_b.event.computed_cost_nanos
        + e_c.event.computed_cost_nanos
        + e_d.event.computed_cost_nanos
        + e_e.event.computed_cost_nanos
    )
    assert expected_m1_usage == usd_to_nanos("18.0121")

    # Month 2 Event (strictly outside Month 1 [m1_start, m1_end) — must NOT leak onto Month 1!)
    e_m2 = await container.metering.ingest_usage(
        org_id=org_id,
        idempotency_key="m2_usage_1",
        request_id="req_m2_1",
        model="gpt-4.1",
        provider="openai",
        deployment="cloud-api",
        input_tokens=1_000_000,
        output_tokens=0,
        event_timestamp=m1_end + timedelta(days=1),
    )
    assert e_m2.event.computed_cost_nanos == usd_to_nanos("3.00")

    # 2. Close Month 1 billing period
    rec1 = await container.invoices.close_billing_period(
        org_id=org_id,
        period_start=m1_start,
        period_end=m1_end,
        due_days=30,
        idempotency_key="close_ent_m1",
        stripe_customer_id="cus_ent_postpaid_01",
    )
    assert rec1.idempotent_replay is False
    inv1 = rec1.invoice
    assert inv1.status == "FINALIZED"
    assert inv1.usage_event_count == 6
    assert inv1.line_item_count == 5  # 5 distinct (provider, model, deployment, pricing_version_id)
    assert inv1.opening_ar_nanos == 0
    assert inv1.total_usage_nanos == expected_m1_usage
    assert inv1.prepaid_applied_nanos == usd_to_nanos("5.00")
    assert inv1.postpaid_ar_accrued_nanos == expected_m1_usage - usd_to_nanos("5.00")
    assert inv1.closing_ar_nanos == usd_to_nanos("13.0121")
    assert inv1.amount_due_nanos == usd_to_nanos("13.0121")
    assert inv1.amount_due_cents == 1301
    assert inv1.ar_reconciliation_diff_nanos == 0

    # Cross-check closing_ar_nanos directly against point-in-time ledger balance of postpaid_ar!
    ar_bal_at_m1_end = await container.ledger.get_point_in_time_balance(
        org_postpaid_ar_account(org_id),
        m1_end - timedelta(microseconds=1),
    )
    assert inv1.closing_ar_nanos == ar_bal_at_m1_end

    # Verify exact line-item grouping & token/nanodollar sums
    assert sum(li.net_amount_nanos for li in rec1.line_items) == inv1.total_usage_nanos
    assert sum(li.event_count for li in rec1.line_items) == 6
    group_keys = {
        (li.provider, li.model, li.deployment, li.pricing_version_id): li for li in rec1.line_items
    }
    gpt_v1_line = group_keys[("openai", "gpt-4.1", "cloud-api", e_a1.event.pricing_version_id)]
    assert gpt_v1_line.event_count == 2
    assert gpt_v1_line.input_tokens == 2_000_000
    assert gpt_v1_line.output_tokens == 1_000_000
    assert gpt_v1_line.net_amount_nanos == usd_to_nanos("12.00")
    assert gpt_v1_line.amount_cents == 1200

    # Verify Stripe payload exact integer cent conservation + sub-cent rounding reconciliation line!
    sp1 = rec1.stripe_payload
    sp_invoice = sp1["invoice"]
    sp_items = sp1["invoice_items"]
    assert isinstance(sp_invoice, dict)
    assert isinstance(sp_items, list)
    assert sp_invoice["customer"] == "cus_ent_postpaid_01"
    assert sp_invoice["amount_due"] == 1301
    assert sp_invoice["metadata"]["invoice_id"] == inv1.id
    assert sum(int(item["amount"]) for item in sp_items) == sp_invoice["amount_due"] == 1301
    assert any(
        item["metadata"].get("adjustment_type") == "sub_cent_rounding_reconciliation"
        and item["amount"] == 1
        for item in sp_items
    )

    # 3. Idempotent replay (by key AND by exact period) + overlapping period conflict rejection
    replay_by_key = await container.invoices.close_billing_period(
        org_id=org_id,
        period_start=m1_start,
        period_end=m1_end,
        idempotency_key="close_ent_m1",
    )
    assert replay_by_key.idempotent_replay is True
    assert replay_by_key.invoice.id == inv1.id

    replay_by_period = await container.invoices.close_billing_period(
        org_id=org_id,
        period_start=m1_start,
        period_end=m1_end,
    )
    assert replay_by_period.idempotent_replay is True
    assert replay_by_period.invoice.id == inv1.id

    with pytest.raises(InvoiceConflictError):
        await container.invoices.close_billing_period(
            org_id=org_id,
            period_start=m1_mid,
            period_end=m1_end + timedelta(days=5),
        )

    with pytest.raises(InvoiceConflictError):
        await container.invoices.close_billing_period(
            org_id=org_id,
            period_start=m1_end,
            period_end=m2_end,
            idempotency_key="close_ent_m1",
        )

    # 4. Partial Stripe payment does NOT prematurely mark invoice PAID; full payment DOES!
    partial_raw = json.dumps(
        {
            "id": "evt_inv_partial_1",
            "type": "invoice.paid",
            "data": {
                "object": {
                    "id": "in_stripe_partial",
                    "amount_paid": 100,  # $1.00 < $13.01 due
                    "metadata": {"org_id": org_id, "invoice_id": inv1.id},
                }
            },
        }
    ).encode()
    await container.stripe.process_webhook(
        raw_body=partial_raw,
        signature_header=sign_stripe_payload(partial_raw, "whsec_test_secret"),
    )
    still_fin = await container.invoices.get_invoice(inv1.id)
    assert still_fin.invoice.status == "FINALIZED"

    full_raw = json.dumps(
        {
            "id": "evt_inv_paid_1",
            "type": "invoice.paid",
            "data": {
                "object": {
                    "id": "in_stripe_may_1",
                    "amount_paid": inv1.amount_due_cents,  # $13.01
                    "metadata": {"org_id": org_id, "invoice_id": inv1.id},
                }
            },
        }
    ).encode()
    paid_wh = await container.stripe.process_webhook(
        raw_body=full_raw,
        signature_header=sign_stripe_payload(full_raw, "whsec_test_secret"),
    )
    paid_rec = await container.invoices.get_invoice(inv1.id)
    assert paid_rec.invoice.status == "PAID"
    assert paid_rec.invoice.stripe_invoice_id == "in_stripe_may_1"
    assert paid_rec.invoice.payment_journal_entry_id == paid_wh.event.journal_entry_id
    assert paid_rec.invoice.paid_at is not None

    # 5. Close Month 2: opening AR carries forward from Month 1, payments offset AR, zero drift!
    rec2 = await container.invoices.close_billing_period(
        org_id=org_id,
        period_start=m1_end,
        period_end=m2_end,
        idempotency_key="close_ent_m2",
    )
    inv2 = rec2.invoice
    assert inv2.opening_ar_nanos == inv1.closing_ar_nanos
    assert inv2.total_usage_nanos == usd_to_nanos("3.00")
    assert inv2.period_ar_payments_nanos == (100 + inv1.amount_due_cents) * NANO_PER_CENT
    assert inv2.ar_reconciliation_diff_nanos == 0
    assert inv2.closing_ar_nanos == (
        inv2.opening_ar_nanos + inv2.postpaid_ar_accrued_nanos - inv2.period_ar_payments_nanos
    )
    sp2_items = rec2.stripe_payload["invoice_items"]
    sp2_inv = rec2.stripe_payload["invoice"]
    assert isinstance(sp2_items, list) and isinstance(sp2_inv, dict)
    assert (
        sum(int(i["amount"]) for i in sp2_items) == sp2_inv["amount_due"] == inv2.amount_due_cents
    )

    recon = await container.reconciliation.run_reconciliation()
    assert recon.run.status == "CLEAN"


async def test_invoice_void_reclose_and_db_immutability_triggers(
    container: LedgerContainer,
) -> None:
    now = datetime.now(UTC).replace(microsecond=0)
    p_start = now - timedelta(days=30)
    p_end = now

    org_id = "org_inv_immutable"
    await container.ledger.create_organization(
        org_id=org_id,
        name="Immutable Invoice Corp",
        postpaid_credit_limit_nanos=usd_to_nanos("200.00"),
    )
    await container.metering.ingest_usage(
        org_id=org_id,
        idempotency_key="imm_u_1",
        request_id="req_imm_1",
        model="gpt-4.1",
        provider="openai",
        input_tokens=500_000,
        output_tokens=100_000,
        event_timestamp=p_start + timedelta(days=5),
    )

    rec = await container.invoices.close_billing_period(
        org_id=org_id,
        period_start=p_start,
        period_end=p_end,
        idempotency_key="imm_close_1",
    )
    inv_id = rec.invoice.id
    line_id = rec.line_items[0].id

    # 1. Database triggers block mutating invoice_line_items & billing_invoices financial fields
    with pytest.raises(DBAPIError):
        async with container.db.session_factory() as session:
            await session.execute(
                text("UPDATE invoice_line_items SET net_amount_nanos = 0 WHERE id = :lid"),
                {"lid": line_id},
            )
            await session.commit()

    with pytest.raises(DBAPIError):
        async with container.db.session_factory() as session:
            await session.execute(
                text("DELETE FROM invoice_line_items WHERE id = :lid"),
                {"lid": line_id},
            )
            await session.commit()

    with pytest.raises(DBAPIError):
        async with container.db.session_factory() as session:
            await session.execute(
                text("UPDATE billing_invoices SET amount_due_nanos = 0 WHERE id = :iid"),
                {"iid": inv_id},
            )
            await session.commit()

    with pytest.raises(DBAPIError):
        async with container.db.session_factory() as session:
            await session.execute(
                text("DELETE FROM billing_invoices WHERE id = :iid"),
                {"iid": inv_id},
            )
            await session.commit()

    # 2. Voiding a FINALIZED invoice allows cleanly re-closing the exact same period
    voided = await container.invoices.void_invoice(inv_id, reason="rate_card_correction")
    assert voided.invoice.status == "VOID"
    assert voided.invoice.void_reason == "rate_card_correction"
    assert voided.invoice.voided_at is not None

    # Cannot mark a VOID invoice as PAID
    with pytest.raises(InvalidInvoiceStateError):
        await container.invoices.mark_invoice_paid(inv_id)

    reclosed = await container.invoices.close_billing_period(
        org_id=org_id,
        period_start=p_start,
        period_end=p_end,
        idempotency_key="imm_close_2",
    )
    assert reclosed.idempotent_replay is False
    assert reclosed.invoice.id != inv_id
    assert reclosed.invoice.amount_due_nanos == rec.invoice.amount_due_nanos

    # 3. Marking the replacement invoice PAID blocks subsequent voiding (409)
    paid = await container.invoices.mark_invoice_paid(
        reclosed.invoice.id,
        stripe_invoice_id="in_manual_wire_01",
    )
    assert paid.invoice.status == "PAID"
    assert paid.invoice.stripe_invoice_id == "in_manual_wire_01"

    with pytest.raises(InvalidInvoiceStateError):
        await container.invoices.void_invoice(reclosed.invoice.id, reason="too_late")


async def test_invoicing_rest_api_python_sdk_and_tenant_isolation(
    api_client: httpx.AsyncClient,
) -> None:
    admin_sdk = TokenLedgerClient(http_client=api_client)
    await admin_sdk.create_org(
        org_id="org_inv_a",
        name="Invoice Tenant A",
        postpaid_credit_limit_usd="100.00",
    )
    await admin_sdk.create_org(
        org_id="org_inv_b",
        name="Invoice Tenant B",
        postpaid_credit_limit_usd="100.00",
    )

    p_start = "2026-04-01T00:00:00Z"
    p_end = "2026-05-01T00:00:00Z"
    await admin_sdk.ingest_usage(
        {
            "org_id": "org_inv_a",
            "idempotency_key": "api_inv_a_1",
            "request_id": "req_a_1",
            "model": "gpt-4.1",
            "provider": "openai",
            "input_tokens": 500_000,
            "output_tokens": 250_000,
            "event_timestamp": "2026-04-10T12:00:00Z",
        }
    )
    await admin_sdk.ingest_usage(
        {
            "org_id": "org_inv_b",
            "idempotency_key": "api_inv_b_1",
            "request_id": "req_b_1",
            "model": "gpt-4.1",
            "provider": "openai",
            "input_tokens": 250_000,
            "output_tokens": 0,
            "event_timestamp": "2026-04-12T12:00:00Z",
        }
    )

    inv_a = await admin_sdk.close_billing_period(
        org_id="org_inv_a",
        period_start=p_start,
        period_end=p_end,
        idempotency_key="close_api_a",
        stripe_customer_id="cus_a",
    )
    inv_b = await admin_sdk.close_billing_period(
        org_id="org_inv_b",
        period_start=p_start,
        period_end=p_end,
        idempotency_key="close_api_b",
    )
    assert inv_a["amount_due_usd"] == "3.000000"
    assert inv_a["amount_due_cents"] == 300
    assert inv_a["ar_reconciliation_diff_nanos"] == 0
    assert len(inv_a["line_items"]) == 1
    assert inv_a["stripe_payload"]["invoice"]["amount_due"] == 300

    # Issue tenant A read-only key and enforce strict multi-tenant isolation & RBAC
    key_a = await admin_sdk.create_api_key(
        name="Tenant A Billing Viewer",
        org_id="org_inv_a",
        scopes=["org:read"],
    )
    tenant_a_sdk = TokenLedgerClient(http_client=api_client, api_key=key_a["api_key"])

    listed_a = await tenant_a_sdk.list_invoices(org_id="org_inv_a")
    assert len(listed_a["invoices"]) == 1
    assert listed_a["invoices"][0]["invoice_id"] == inv_a["invoice_id"]

    # Global /v1/invoices auto-filters to tenant A only
    listed_global_a = await tenant_a_sdk.list_invoices()
    assert [i["invoice_id"] for i in listed_global_a["invoices"]] == [inv_a["invoice_id"]]

    # Tenant A can fetch own invoice detail
    fetched_a = await tenant_a_sdk.get_invoice(inv_a["invoice_id"])
    assert fetched_a["invoice_id"] == inv_a["invoice_id"]

    # Tenant A CANNOT read tenant B's invoice (403 tenant_isolation_violation)
    resp_cross_get = await api_client.get(
        f"/v1/invoices/{inv_b['invoice_id']}",
        headers={"X-API-Key": key_a["api_key"]},
    )
    assert resp_cross_get.status_code == 403
    assert resp_cross_get.json()["error"] == "tenant_isolation_violation"

    resp_cross_list = await api_client.get(
        "/v1/orgs/org_inv_b/invoices",
        headers={"X-API-Key": key_a["api_key"]},
    )
    assert resp_cross_list.status_code == 403
    assert resp_cross_list.json()["error"] == "tenant_isolation_violation"

    # Tenant A CANNOT close, void, or mark-paid invoices (403 insufficient_scope)
    for path, body in (
        (
            "/v1/orgs/org_inv_a/invoices/close",
            {"period_start": "2026-05-01T00:00:00Z", "period_end": "2026-06-01T00:00:00Z"},
        ),
        (f"/v1/invoices/{inv_a['invoice_id']}/void", {"reason": "unauth"}),
        (f"/v1/invoices/{inv_a['invoice_id']}/mark-paid", {}),
    ):
        r = await api_client.post(path, json=body, headers={"X-API-Key": key_a["api_key"]})
        assert r.status_code == 403
        assert r.json()["error"] == "insufficient_scope"

    # Admin marks A paid and voids B via SDK
    paid_a = await admin_sdk.mark_invoice_paid(
        inv_a["invoice_id"],
        stripe_invoice_id="in_api_a_paid",
    )
    assert paid_a["status"] == "PAID"

    voided_b = await admin_sdk.void_invoice(inv_b["invoice_id"], reason="billing_dispute")
    assert voided_b["status"] == "VOID"
    assert voided_b["void_reason"] == "billing_dispute"
