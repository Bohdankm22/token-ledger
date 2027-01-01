"""Day 18 tests: Tax/VAT liability (`sys:tax_payable`), proportional refund reversals & credit memos."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta

import httpx
import pytest
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError

from token_ledger.api import LedgerContainer
from token_ledger.errors import InvalidRequestError
from token_ledger.ledger_service import (
    SYS_BAD_DEBT_WRITEOFF,
    SYS_CREDIT_MEMO_ALLOWANCE,
    SYS_TAX_PAYABLE,
    org_postpaid_ar_account,
)
from token_ledger.money import (
    compute_proportional_tax_nanos,
    compute_tax_from_gross_nanos,
    compute_tax_nanos,
    usd_to_nanos,
)
from token_ledger.stripe_service import sign_stripe_payload
from token_ledger_sdk import TokenLedgerClient


async def test_taxed_topups_stripe_proportional_partial_refunds_and_reconciliation(
    container: LedgerContainer,
) -> None:
    # 1. Exact integer tax & proportional tax math (zero floats)
    assert compute_tax_nanos(usd_to_nanos("100.00"), 825) == usd_to_nanos("8.25")
    assert compute_tax_from_gross_nanos(usd_to_nanos("120.00"), 2000) == usd_to_nanos("20.00")
    assert compute_proportional_tax_nanos(
        usd_to_nanos("30.00"), usd_to_nanos("20.00"), usd_to_nanos("120.00")
    ) == usd_to_nanos("5.00")

    org_id = "org_tax_vat"
    await container.ledger.create_organization(org_id=org_id, name="Taxed VAT Corp")

    # 2. Direct admin taxed prepaid top-up: $100.00 credits + 8.25% ($8.25) sales tax
    await container.credits.grant_credits(
        org_id=org_id,
        amount_nanos=usd_to_nanos("100.00"),
        grant_type="PREPAID",
        tax_rate_bps=825,
        idempotency_key="direct_taxed_topup_1",
    )
    summary_1 = await container.ledger.get_org_summary(org_id)
    assert summary_1["prepaid_credits_nanos"] == usd_to_nanos("100.00")
    tax_bal_1 = await container.ledger.get_account_balance(SYS_TAX_PAYABLE)
    assert tax_bal_1 == usd_to_nanos("8.25")

    recon_1 = await container.reconciliation.run_reconciliation()
    assert recon_1.run.status == "CLEAN"
    assert recon_1.details["actual_tax_payable_nanos"] == usd_to_nanos("8.25")
    assert recon_1.details["direct_grant_tax_nanos"] == usd_to_nanos("8.25")

    # 3. Stripe taxed top-up: $120.00 gross ($100.00 prepaid + $20.00 EU VAT)
    pay_raw = json.dumps(
        {
            "id": "evt_tax_eu_pay_1",
            "type": "payment_intent.succeeded",
            "data": {
                "object": {
                    "id": "pi_tax_eu_1",
                    "charge": "ch_tax_eu_1",
                    "amount": 12000,
                    "metadata": {"org_id": org_id, "tax_cents": "2000"},
                }
            },
        }
    ).encode("utf-8")
    await container.stripe.process_webhook(
        raw_body=pay_raw,
        signature_header=sign_stripe_payload(pay_raw, "whsec_test_secret"),
    )
    summary_2 = await container.ledger.get_org_summary(org_id)
    # Customer wallet gets ONLY $100.00 net, never the $20.00 collected VAT!
    assert summary_2["prepaid_credits_nanos"] == usd_to_nanos("200.00")
    assert await container.ledger.get_account_balance(SYS_TAX_PAYABLE) == usd_to_nanos("28.25")

    # 4. Sequential partial Stripe refunds against `ch_tax_eu_1`:
    # Refund A: $30.00 gross (25% of $120) -> reverses $5.00 tax + $25.00 prepaid!
    ref_a_raw = json.dumps(
        {
            "id": "evt_tax_eu_ref_a",
            "type": "charge.refunded",
            "data": {
                "object": {
                    "id": "ch_tax_eu_1",
                    "payment_intent": "pi_tax_eu_1",
                    "amount_refunded": 3000,
                    "metadata": {"org_id": org_id},
                }
            },
        }
    ).encode("utf-8")
    await container.stripe.process_webhook(
        raw_body=ref_a_raw,
        signature_header=sign_stripe_payload(ref_a_raw, "whsec_test_secret"),
    )
    assert await container.ledger.get_account_balance(SYS_TAX_PAYABLE) == usd_to_nanos("23.25")
    assert (await container.ledger.get_org_summary(org_id))[
        "prepaid_credits_nanos"
    ] == usd_to_nanos("175.00")

    # Refund B: remaining $90.00 gross (75% of $120) -> reverses exact remaining $15.00 tax + $75.00 prepaid!
    ref_b_raw = json.dumps(
        {
            "id": "evt_tax_eu_ref_b",
            "type": "charge.refunded",
            "data": {
                "object": {
                    "id": "ch_tax_eu_1",
                    "payment_intent": "pi_tax_eu_1",
                    "amount_refunded": 9000,
                    "metadata": {"org_id": org_id},
                }
            },
        }
    ).encode("utf-8")
    await container.stripe.process_webhook(
        raw_body=ref_b_raw,
        signature_header=sign_stripe_payload(ref_b_raw, "whsec_test_secret"),
    )
    assert await container.ledger.get_account_balance(SYS_TAX_PAYABLE) == usd_to_nanos("8.25")
    assert (await container.ledger.get_org_summary(org_id))[
        "prepaid_credits_nanos"
    ] == usd_to_nanos("100.00")

    recon_final = await container.reconciliation.run_reconciliation()
    assert recon_final.run.status == "CLEAN"


async def test_taxed_postpaid_invoice_close_paid_no_double_tax_and_void_tax_reversal(
    container: LedgerContainer,
) -> None:
    now = datetime.now(UTC).replace(microsecond=0)
    m1_start = now - timedelta(days=35)
    m1_end = now - timedelta(days=5)

    org_id = "org_inv_tax"
    await container.ledger.create_organization(
        org_id=org_id,
        name="Taxed Invoice Corp",
        postpaid_credit_limit_nanos=usd_to_nanos("500.00"),
    )

    # Accrue exactly $100.00 postpaid usage (gpt-4.1: 10M in ($20) + 10M out ($80) = $100.00)
    await container.metering.ingest_usage(
        org_id=org_id,
        idempotency_key="inv_tax_u1",
        request_id="req_inv_tax_1",
        model="gpt-4.1",
        provider="openai",
        input_tokens=10_000_000,
        output_tokens=10_000_000,
        event_timestamp=m1_start + timedelta(days=10),
    )

    # 1. Close Month 1 with 8.25% tax -> $100.00 usage + $8.25 tax = $108.25 due
    rec1 = await container.invoices.close_billing_period(
        org_id=org_id,
        period_start=m1_start,
        period_end=m1_end,
        tax_rate_bps=825,
        idempotency_key="inv_tax_close_1",
    )
    inv1 = rec1.invoice
    assert inv1.tax_rate_bps == 825
    assert inv1.tax_nanos == usd_to_nanos("8.25")
    assert inv1.closing_ar_nanos == usd_to_nanos("108.25")
    assert inv1.amount_due_cents == 10825
    assert inv1.ar_reconciliation_diff_nanos == 0
    assert inv1.tax_journal_entry_id is not None
    assert await container.ledger.get_account_balance(SYS_TAX_PAYABLE) == usd_to_nanos("8.25")
    assert await container.ledger.get_account_balance(
        org_postpaid_ar_account(org_id)
    ) == usd_to_nanos("108.25")

    sp1_items = rec1.stripe_payload["invoice_items"]
    sp1_inv = rec1.stripe_payload["invoice"]
    assert isinstance(sp1_items, list) and isinstance(sp1_inv, dict)
    assert sp1_inv["tax"] == 825
    assert sum(int(i["amount"]) for i in sp1_items) == sp1_inv["amount_due"] == 10825
    assert any(
        i["metadata"].get("adjustment_type") == "tax_vat" and i["amount"] == 825 for i in sp1_items
    )

    # 2. Void Invoice #1 -> uncollected $8.25 tax liability & AR MUST reverse cleanly to $0 / $100!
    voided = await container.invoices.void_invoice(inv1.id, reason="wrong_tax_jurisdiction")
    assert voided.invoice.status == "VOID"
    assert voided.invoice.tax_reversal_journal_entry_id is not None
    assert await container.ledger.get_account_balance(SYS_TAX_PAYABLE) == 0
    assert await container.ledger.get_account_balance(
        org_postpaid_ar_account(org_id)
    ) == usd_to_nanos("100.00")

    # 3. Re-close Month 1 with corrected 10.00% tax -> $110.00 due, AR diff == 0
    rec2 = await container.invoices.close_billing_period(
        org_id=org_id,
        period_start=m1_start,
        period_end=m1_end,
        tax_rate_bps=1000,
        idempotency_key="inv_tax_close_2",
    )
    inv2 = rec2.invoice
    assert inv2.tax_nanos == usd_to_nanos("10.00")
    assert inv2.closing_ar_nanos == usd_to_nanos("110.00")
    assert inv2.amount_due_cents == 11000
    assert inv2.ar_reconciliation_diff_nanos == 0
    assert await container.ledger.get_account_balance(SYS_TAX_PAYABLE) == usd_to_nanos("10.00")

    # 4. Stripe `invoice.paid` for $110.00 (with `tax: 1000`) MUST settle AR without double-booking tax!
    paid_raw = json.dumps(
        {
            "id": "evt_inv_tax_paid_2",
            "type": "invoice.paid",
            "data": {
                "object": {
                    "id": "in_stripe_tax_2",
                    "amount_paid": 11000,
                    "tax": 1000,
                    "metadata": {"org_id": org_id, "invoice_id": inv2.id},
                }
            },
        }
    ).encode("utf-8")
    await container.stripe.process_webhook(
        raw_body=paid_raw,
        signature_header=sign_stripe_payload(paid_raw, "whsec_test_secret"),
    )
    refetched = await container.invoices.get_invoice(inv2.id)
    assert refetched.invoice.status == "PAID"
    assert await container.ledger.get_account_balance(org_postpaid_ar_account(org_id)) == 0
    assert await container.ledger.get_account_balance(SYS_TAX_PAYABLE) == usd_to_nanos("10.00")

    recon = await container.reconciliation.run_reconciliation()
    assert recon.run.status == "CLEAN"


async def test_auditable_credit_memos_ar_writeoffs_and_append_only_triggers(
    container: LedgerContainer,
) -> None:
    org_id = "org_cm_audit"
    await container.ledger.create_organization(
        org_id=org_id,
        name="Credit Memo Audit Corp",
        postpaid_credit_limit_nanos=usd_to_nanos("500.00"),
    )

    # 1. Issue PREPAID_CREDIT memo ($25.00 SLA outage credit) + verify idempotent replay
    cm1 = await container.credits.issue_credit_memo(
        org_id=org_id,
        memo_type="PREPAID_CREDIT",
        amount_nanos=usd_to_nanos("25.00"),
        reason_code="SLA_BREACH",
        reason_detail="US-East latency SLA breach on 2026-06-15 (INC-402)",
        operator_id="ak_ops_alice",
        idempotency_key="cm_sla_inc_402",
        reference_id="INC-402",
    )
    assert cm1.idempotent_replay is False
    assert cm1.grant is not None
    assert cm1.grant.grant_type == "CREDIT_MEMO"
    assert cm1.grant.priority == 5
    assert await container.ledger.get_account_balance(SYS_CREDIT_MEMO_ALLOWANCE) == usd_to_nanos(
        "25.00"
    )
    assert (await container.ledger.get_org_summary(org_id))[
        "prepaid_credits_nanos"
    ] == usd_to_nanos("25.00")

    cm1_replay = await container.credits.issue_credit_memo(
        org_id=org_id,
        memo_type="PREPAID_CREDIT",
        amount_nanos=usd_to_nanos("25.00"),
        reason_code="SLA_BREACH",
        reason_detail="US-East latency SLA breach on 2026-06-15 (INC-402)",
        operator_id="ak_ops_alice",
        idempotency_key="cm_sla_inc_402",
    )
    assert cm1_replay.idempotent_replay is True
    assert cm1_replay.memo.id == cm1.memo.id

    # 2. Database append-only triggers block UPDATE & DELETE on `credit_memos`!
    with pytest.raises(DBAPIError):
        async with container.db.session_factory() as session:
            await session.execute(
                text("UPDATE credit_memos SET amount_nanos = 1 WHERE id = :mid"),
                {"mid": cm1.memo.id},
            )
            await session.commit()

    with pytest.raises(DBAPIError):
        async with container.db.session_factory() as session:
            await session.execute(
                text("DELETE FROM credit_memos WHERE id = :mid"),
                {"mid": cm1.memo.id},
            )
            await session.commit()

    # 3. Spend $125.00 usage -> consumes $25.00 CREDIT_MEMO grant + accrues $100.00 postpaid AR
    now = datetime.now(UTC).replace(microsecond=0)
    await container.metering.ingest_usage(
        org_id=org_id,
        idempotency_key="cm_burn_125",
        request_id="req_cm_125",
        model="gpt-4.1",
        provider="openai",
        input_tokens=12_500_000,
        output_tokens=12_500_000,
        event_timestamp=now - timedelta(days=10),
    )
    inv_rec = await container.invoices.close_billing_period(
        org_id=org_id,
        period_start=now - timedelta(days=20),
        period_end=now - timedelta(days=1),
        tax_rate_bps=1000,  # +$10.00 tax -> $110.00 AR total
        idempotency_key="cm_inv_close",
    )
    assert inv_rec.invoice.closing_ar_nanos == usd_to_nanos("110.00")

    # 4. Issue AR_CREDIT_MEMO ($40.00 net + $4.00 tax reversal) linked to the invoice
    cm_ar = await container.credits.issue_credit_memo(
        org_id=org_id,
        memo_type="AR_CREDIT_MEMO",
        amount_nanos=usd_to_nanos("40.00"),
        tax_adjustment_nanos=usd_to_nanos("4.00"),
        reason_code="BILLING_ERROR",
        reason_detail="Double-metered retry batch waived per billing ticket #881",
        operator_id="ak_ops_bob",
        idempotency_key="cm_ar_881",
        invoice_id=inv_rec.invoice.id,
        reference_id="TICKET-881",
    )
    assert cm_ar.memo.invoice_id == inv_rec.invoice.id
    assert await container.ledger.get_account_balance(
        org_postpaid_ar_account(org_id)
    ) == usd_to_nanos("66.00")
    assert await container.ledger.get_account_balance(SYS_TAX_PAYABLE) == usd_to_nanos("6.00")
    assert await container.ledger.get_account_balance(SYS_CREDIT_MEMO_ALLOWANCE) == usd_to_nanos(
        "65.00"
    )

    # Cannot adjust more than remaining AR
    with pytest.raises(InvalidRequestError):
        await container.credits.issue_credit_memo(
            org_id=org_id,
            memo_type="AR_WRITEOFF",
            amount_nanos=usd_to_nanos("100.00"),
            reason_code="BAD_DEBT_WRITEOFF",
            reason_detail="Too large write-off",
            operator_id="ak_ops_bob",
            idempotency_key="cm_too_big",
        )

    # 5. Write off remaining uncollectible AR ($60.00 net + $6.00 tax reversal -> AR == $0, tax == $0)
    await container.credits.issue_credit_memo(
        org_id=org_id,
        memo_type="AR_WRITEOFF",
        amount_nanos=usd_to_nanos("60.00"),
        tax_adjustment_nanos=usd_to_nanos("6.00"),
        reason_code="BAD_DEBT_WRITEOFF",
        reason_detail="Customer bankruptcy Chapter 7 final write-off",
        operator_id="ak_cfo_carol",
        idempotency_key="cm_writeoff_ch7",
        invoice_id=inv_rec.invoice.id,
    )
    assert await container.ledger.get_account_balance(org_postpaid_ar_account(org_id)) == 0
    assert await container.ledger.get_account_balance(SYS_TAX_PAYABLE) == 0
    assert await container.ledger.get_account_balance(SYS_BAD_DEBT_WRITEOFF) == usd_to_nanos(
        "60.00"
    )

    recon = await container.reconciliation.run_reconciliation()
    assert recon.run.status == "CLEAN"


async def test_tax_and_credit_memos_rest_api_python_sdk_and_rbac_isolation(
    api_client: httpx.AsyncClient,
) -> None:
    admin_sdk = TokenLedgerClient(http_client=api_client)
    await admin_sdk.create_org(
        org_id="org_cm_a", name="CM Org A", postpaid_credit_limit_usd="200.00"
    )
    await admin_sdk.create_org(
        org_id="org_cm_b", name="CM Org B", postpaid_credit_limit_usd="200.00"
    )

    # Issue a dedicated named admin key so we can verify operator_id provenance on the memo
    ops_key = await admin_sdk.create_api_key(name="Finance Ops Admin", scopes=["admin:*"])
    ops_sdk = TokenLedgerClient(http_client=api_client, api_key=ops_key["api_key"])

    # Taxed grant via Python SDK
    await ops_sdk.grant_credits(
        org_id="org_cm_a",
        amount_usd="50.00",
        grant_type="PREPAID",
        tax_rate_bps=800,
        idempotency_key="sdk_tax_grant_1",
    )

    # Create credit memos on org A & org B
    memo_a = await ops_sdk.create_credit_memo(
        org_id="org_cm_a",
        memo_type="PREPAID_CREDIT",
        amount_usd="15.00",
        reason_code="SERVICE_OUTAGE",
        reason_detail="Gateway outage compensation",
        idempotency_key="sdk_cm_a_1",
        reference_id="INC-999",
    )
    assert memo_a["operator_id"] == ops_key["key_id"]
    assert memo_a["amount_usd"] == "15.000000"
    assert memo_a["credit_grant_id"] is not None

    memo_b = await ops_sdk.create_credit_memo(
        org_id="org_cm_b",
        memo_type="PREPAID_CREDIT",
        amount_usd="10.00",
        reason_code="GOODWILL",
        reason_detail="Enterprise onboarding goodwill credit",
        idempotency_key="sdk_cm_b_1",
    )

    # Tenant A read-only key can read own memos, CANNOT read org B, CANNOT issue memos!
    key_a = await admin_sdk.create_api_key(
        name="Tenant A CM Reader",
        org_id="org_cm_a",
        scopes=["org:read"],
    )
    tenant_a_sdk = TokenLedgerClient(http_client=api_client, api_key=key_a["api_key"])

    own_list = await tenant_a_sdk.list_credit_memos(org_id="org_cm_a")
    assert [m["credit_memo_id"] for m in own_list["credit_memos"]] == [memo_a["credit_memo_id"]]

    global_list = await tenant_a_sdk.list_credit_memos()
    assert [m["credit_memo_id"] for m in global_list["credit_memos"]] == [memo_a["credit_memo_id"]]

    fetched = await tenant_a_sdk.get_credit_memo(memo_a["credit_memo_id"])
    assert fetched["reason_code"] == "SERVICE_OUTAGE"

    # Cross-org reads fail 403 tenant_isolation_violation
    r_cross_get = await api_client.get(
        f"/v1/credit-memos/{memo_b['credit_memo_id']}",
        headers={"X-API-Key": key_a["api_key"]},
    )
    assert r_cross_get.status_code == 403
    assert r_cross_get.json()["error"] == "tenant_isolation_violation"

    r_cross_list = await api_client.get(
        "/v1/orgs/org_cm_b/credit-memos",
        headers={"X-API-Key": key_a["api_key"]},
    )
    assert r_cross_list.status_code == 403
    assert r_cross_list.json()["error"] == "tenant_isolation_violation"

    # Non-admin POST fails 403 insufficient_scope
    r_post = await api_client.post(
        "/v1/orgs/org_cm_a/credit-memos",
        json={
            "memo_type": "PREPAID_CREDIT",
            "amount_usd": "5.00",
            "reason_code": "GOODWILL",
            "reason_detail": "Unauthorized self-credit attempt",
            "idempotency_key": "unauth_cm_1",
        },
        headers={"X-API-Key": key_a["api_key"]},
    )
    assert r_post.status_code == 403
    assert r_post.json()["error"] == "insufficient_scope"
