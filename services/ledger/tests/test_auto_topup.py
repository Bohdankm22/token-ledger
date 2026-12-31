"""Day 17 tests: Automated prepaid low-balance auto-topup engine, cooldown locks & Stripe charging."""

from __future__ import annotations

import asyncio
import json
from datetime import UTC, datetime, timedelta
from urllib.parse import parse_qs

import httpx
import pytest

from token_ledger.api import LedgerContainer
from token_ledger.auto_topup_service import (
    AutoTopupChargeRequest,
    AutoTopupChargeResult,
    DeferredWebhookCharger,
    StripePaymentIntentCharger,
)
from token_ledger.errors import InsufficientCreditsError, InvalidRequestError
from token_ledger.money import usd_to_nanos
from token_ledger.stripe_service import sign_stripe_payload
from token_ledger_sdk import TokenLedgerClient


class _SyncSimulatedCharger:
    """Async pluggable charger with artificial latency to stress-test concurrency locks."""

    def __init__(self, *, delay_seconds: float = 0.02, fail_next: bool = False) -> None:
        self.delay_seconds = delay_seconds
        self.fail_next = fail_next
        self.calls: list[AutoTopupChargeRequest] = []

    async def charge(self, req: AutoTopupChargeRequest) -> AutoTopupChargeResult:
        self.calls.append(req)
        if self.delay_seconds > 0:
            await asyncio.sleep(self.delay_seconds)
        if self.fail_next:
            self.fail_next = False
            return AutoTopupChargeResult(
                status="failed",
                stripe_payment_intent_id=f"pi_fail_{len(self.calls)}",
                failure_code="card_declined",
                failure_reason="Your card was declined.",
            )
        return AutoTopupChargeResult(
            status="succeeded",
            stripe_payment_intent_id=f"pi_sync_{req.attempt_id}",
            stripe_event_id=f"evt_sync_{req.attempt_id}",
            settle_via_webhook=False,
        )


async def test_auto_topup_triggers_on_hold_with_stripe_payment_intent_charger_and_webhook(
    container: LedgerContainer,
) -> None:
    stripe_http_calls: list[dict[str, object]] = []

    def _mock_stripe_handler(request: httpx.Request) -> httpx.Response:
        form = {k: v[0] for k, v in parse_qs(request.content.decode("utf-8")).items()}
        stripe_http_calls.append(
            {
                "url": str(request.url),
                "auth": request.headers.get("Authorization"),
                "idempotency_key": request.headers.get("Idempotency-Key"),
                "form": form,
            }
        )
        return httpx.Response(
            200,
            json={
                "id": f"pi_live_mock_{len(stripe_http_calls)}",
                "object": "payment_intent",
                "status": "processing",
                "amount": int(form["amount"]),
                "currency": form["currency"],
            },
        )

    mock_http = httpx.AsyncClient(transport=httpx.MockTransport(_mock_stripe_handler))
    try:
        container.auto_topup.set_charger(
            StripePaymentIntentCharger(
                secret_key="sk_test_tokenledger_auto",
                api_base_url="https://api.stripe.test",
                settle_via_webhook=True,
                http_client=mock_http,
            )
        )

        org_id = "org_auto_stripe"
        await container.ledger.create_organization(org_id=org_id, name="Auto Topup Stripe Org")
        await container.credits.grant_credits(
            org_id=org_id,
            amount_nanos=usd_to_nanos("12.00"),
            grant_type="PREPAID",
            idempotency_key="auto_seed_12",
        )

        # Sub-cent amount must be rejected to keep Stripe cents == ledger nanos exact
        with pytest.raises(InvalidRequestError):
            await container.auto_topup.configure_org(
                org_id=org_id,
                auto_topup_threshold_nanos=usd_to_nanos("10.00"),
                auto_topup_amount_nanos=usd_to_nanos("0.005"),
            )

        await container.auto_topup.configure_org(
            org_id=org_id,
            auto_topup_threshold_nanos=usd_to_nanos("10.00"),
            auto_topup_amount_nanos=usd_to_nanos("25.00"),
            monthly_topup_cap_nanos=usd_to_nanos("60.00"),
            cooldown_seconds=300,
            stripe_customer_id="cus_auto_01",
            stripe_payment_method_id="pm_card_visa_01",
        )

        # 1. Hold $1.00 -> available $11.00 > $10.00 threshold -> MUST NOT trigger
        await container.holds.place_hold(
            org_id=org_id,
            model="gpt-4.1",
            estimated_max_nanos=usd_to_nanos("1.00"),
            idempotency_key="auto_hold_above",
        )
        assert len(stripe_http_calls) == 0

        # 2. Hold $2.00 -> available $9.00 <= $10.00 threshold -> AUTOMATICALLY triggers Stripe PI!
        h2 = await container.holds.place_hold(
            org_id=org_id,
            model="gpt-4.1",
            estimated_max_nanos=usd_to_nanos("2.00"),
            idempotency_key="auto_hold_cross",
        )
        assert len(stripe_http_calls) == 1
        call = stripe_http_calls[0]
        assert call["url"] == "https://api.stripe.test/v1/payment_intents"
        assert call["auth"] == "Bearer sk_test_tokenledger_auto"
        form = call["form"]
        assert isinstance(form, dict)
        assert form["amount"] == "2500"
        assert form["currency"] == "usd"
        assert form["customer"] == "cus_auto_01"
        assert form["payment_method"] == "pm_card_visa_01"
        assert form["confirm"] == "true"
        assert form["off_session"] == "true"
        assert form["metadata[org_id]"] == org_id
        attempt_id = str(form["metadata[auto_topup_attempt_id]"])
        assert call["idempotency_key"] == form["metadata[auto_topup_idempotency_key]"]

        status_in_flight = await container.auto_topup.get_status(org_id)
        assert status_in_flight["is_in_flight"] is True
        assert status_in_flight["active_attempt_id"] == attempt_id

        # 3. 20 concurrent triggers while CHARGING MUST be blocked by the in-flight lock!
        storm = await asyncio.gather(
            *[
                container.auto_topup.maybe_trigger(
                    org_id=org_id,
                    trigger_source="storm_check",
                    trigger_reference_id=f"s_{i}",
                )
                for i in range(20)
            ]
        )
        assert all(not d.triggered and d.skip_reason == "in_flight_locked" for d in storm)
        assert len(stripe_http_calls) == 1

        # 4. Deliver signed Stripe `payment_intent.succeeded` webhook -> credits wallet + clears lock
        wh_raw = json.dumps(
            {
                "id": "evt_pi_auto_ok_1",
                "type": "payment_intent.succeeded",
                "data": {
                    "object": {
                        "id": "pi_live_mock_1",
                        "amount": 2500,
                        "metadata": {
                            "org_id": org_id,
                            "auto_topup_attempt_id": attempt_id,
                        },
                    }
                },
            }
        ).encode("utf-8")
        wh_res = await container.stripe.process_webhook(
            raw_body=wh_raw,
            signature_header=sign_stripe_payload(wh_raw, "whsec_test_secret"),
        )
        assert wh_res.idempotent_replay is False

        # Replaying the exact same PI under a DIFFERENT Stripe event ID must NOT double-credit!
        dup_pi_raw = json.dumps(
            {
                "id": "evt_pi_auto_duplicate_different_id",
                "type": "payment_intent.succeeded",
                "data": {
                    "object": {
                        "id": "pi_live_mock_1",
                        "amount": 2500,
                        "metadata": {
                            "org_id": org_id,
                            "auto_topup_attempt_id": attempt_id,
                        },
                    }
                },
            }
        ).encode("utf-8")
        dup_res = await container.stripe.process_webhook(
            raw_body=dup_pi_raw,
            signature_header=sign_stripe_payload(dup_pi_raw, "whsec_test_secret"),
        )
        assert dup_res.idempotent_replay is True

        summary = await container.ledger.get_org_summary(org_id)
        # Started $12 - $3 held + $25 auto-topup = $34.00 available prepaid!
        assert summary["prepaid_credits_nanos"] == usd_to_nanos("34.00")
        assert summary["held_credits_nanos"] == usd_to_nanos("3.00")

        attempts = await container.auto_topup.list_attempts(org_id=org_id)
        assert len(attempts) == 1
        assert attempts[0].id == attempt_id
        assert attempts[0].status == "SUCCEEDED"
        assert attempts[0].trigger_source == "place_hold"
        assert attempts[0].trigger_reference_id == h2.id
        assert attempts[0].journal_entry_id == wh_res.event.journal_entry_id

        status_after = await container.auto_topup.get_status(org_id)
        assert status_after["is_in_flight"] is False
        assert status_after["active_attempt_id"] is None
        assert status_after["monthly_used_nanos"] == usd_to_nanos("25.00")
        assert status_after["monthly_remaining_cap_nanos"] == usd_to_nanos("35.00")

        recon = await container.reconciliation.run_reconciliation()
        assert recon.run.status == "CLEAN"
    finally:
        await mock_http.aclose()


async def test_auto_topup_concurrency_storm_cooldown_monthly_cap_declines_and_frozen_guard(
    container: LedgerContainer,
) -> None:
    charger = _SyncSimulatedCharger(delay_seconds=0.02)
    container.auto_topup.set_charger(charger)

    org_id = "org_auto_storm"
    await container.ledger.create_organization(org_id=org_id, name="Auto Storm Org")
    await container.credits.grant_credits(
        org_id=org_id,
        amount_nanos=usd_to_nanos("4.00"),
        grant_type="PREPAID",
        idempotency_key="storm_seed_4",
    )

    t0 = datetime(2026, 6, 10, 12, 0, 0, tzinfo=UTC)
    await container.auto_topup.configure_org(
        org_id=org_id,
        auto_topup_threshold_nanos=usd_to_nanos("10.00"),
        auto_topup_amount_nanos=usd_to_nanos("25.00"),
        monthly_topup_cap_nanos=usd_to_nanos("40.00"),
        cooldown_seconds=300,
        now=t0,
    )

    # 1. 30 concurrent triggers while below threshold ($4 <= $10): EXACTLY ONE charge executes!
    decisions = await asyncio.gather(
        *[
            container.auto_topup.maybe_trigger(
                org_id=org_id,
                trigger_source="concurrent_test",
                trigger_reference_id=f"c_{i}",
                now=t0,
            )
            for i in range(30)
        ]
    )
    triggered = [d for d in decisions if d.triggered]
    assert len(triggered) == 1
    assert len(charger.calls) == 1
    assert triggered[0].attempt is not None
    assert triggered[0].attempt.status == "SUCCEEDED"

    summary1 = await container.ledger.get_org_summary(org_id)
    assert summary1["prepaid_credits_nanos"] == usd_to_nanos("29.00")

    # 2. Drain $22 via hold so balance drops back to $7.00 <= $10.00; inside cooldown -> skipped!
    await container.holds.place_hold(
        org_id=org_id,
        model="gpt-4.1",
        estimated_max_nanos=usd_to_nanos("22.00"),
        idempotency_key="storm_drain_22",
        now=t0 + timedelta(seconds=60),
    )
    cd_dec = await container.auto_topup.maybe_trigger(
        org_id=org_id,
        trigger_source="cooldown_check",
        now=t0 + timedelta(seconds=60),
    )
    assert cd_dec.triggered is False
    assert cd_dec.skip_reason == "cooldown_active"
    assert len(charger.calls) == 1

    # 3. Past cooldown (+400s): monthly cap ($40 - $25 used) clamps charge cleanly to $15.00!
    clamped_dec = await container.auto_topup.maybe_trigger(
        org_id=org_id,
        trigger_source="cap_clamp_check",
        now=t0 + timedelta(seconds=400),
    )
    assert clamped_dec.triggered is True
    assert clamped_dec.attempt is not None
    assert clamped_dec.attempt.status == "SUCCEEDED"
    assert clamped_dec.attempt.requested_amount_nanos == usd_to_nanos("15.00")
    assert clamped_dec.attempt.requested_amount_cents == 1500
    assert len(charger.calls) == 2

    # 4. Drain again past cooldown: monthly cap ($40 / $40) exhausted -> monthly_cap_exceeded!
    await container.holds.place_hold(
        org_id=org_id,
        model="gpt-4.1",
        estimated_max_nanos=usd_to_nanos("15.00"),
        idempotency_key="storm_drain_15",
        now=t0 + timedelta(seconds=800),
    )
    cap_dec = await container.auto_topup.maybe_trigger(
        org_id=org_id,
        trigger_source="cap_exhausted",
        now=t0 + timedelta(seconds=800),
    )
    assert cap_dec.triggered is False
    assert cap_dec.skip_reason == "monthly_cap_exceeded"
    assert len(charger.calls) == 2

    # 5. Next calendar UTC month (July 1): monthly cap resets cleanly!
    t_july = datetime(2026, 7, 1, 0, 5, 0, tzinfo=UTC)
    # Test deferred webhook + `payment_intent.payment_failed` lifecycle in July!
    container.auto_topup.set_charger(DeferredWebhookCharger())
    fail_trigger = await container.auto_topup.maybe_trigger(
        org_id=org_id,
        trigger_source="july_reset",
        now=t_july,
    )
    assert fail_trigger.triggered is True
    assert fail_trigger.attempt is not None
    assert fail_trigger.attempt.status == "CHARGING"
    failed_att_id = fail_trigger.attempt.id
    failed_pi_id = fail_trigger.attempt.stripe_payment_intent_id

    fail_wh_raw = json.dumps(
        {
            "id": "evt_pi_declined_1",
            "type": "payment_intent.payment_failed",
            "data": {
                "object": {
                    "id": failed_pi_id,
                    "amount": 2500,
                    "metadata": {"org_id": org_id, "auto_topup_attempt_id": failed_att_id},
                    "last_payment_error": {
                        "code": "card_declined",
                        "message": "Insufficient funds on card.",
                    },
                }
            },
        }
    ).encode("utf-8")
    await container.stripe.process_webhook(
        raw_body=fail_wh_raw,
        signature_header=sign_stripe_payload(fail_wh_raw, "whsec_test_secret"),
    )

    july_status = await container.auto_topup.get_status(org_id, as_of=t_july)
    assert july_status["is_in_flight"] is False
    assert july_status["last_failure_reason"] == "Insufficient funds on card."
    # Failed attempts do NOT consume monthly cap headroom!
    assert july_status["monthly_used_nanos"] == 0

    # 6. Chargeback-frozen org MUST NEVER be auto-charged!
    await container.ledger.set_organization_frozen(org_id=org_id, is_frozen=True)
    frozen_dec = await container.auto_topup.maybe_trigger(
        org_id=org_id,
        trigger_source="frozen_check",
        now=t_july + timedelta(seconds=600),
    )
    assert frozen_dec.triggered is False
    assert frozen_dec.skip_reason == "org_frozen"

    recon = await container.reconciliation.run_reconciliation()
    assert recon.run.status == "CLEAN"


async def test_auto_topup_triggers_on_metering_usage_and_insufficient_credits_hold(
    container: LedgerContainer,
) -> None:
    charger = _SyncSimulatedCharger(delay_seconds=0.0)
    container.auto_topup.set_charger(charger)

    org_id = "org_auto_meter"
    await container.ledger.create_organization(org_id=org_id, name="Auto Meter Org")
    await container.credits.grant_credits(
        org_id=org_id,
        amount_nanos=usd_to_nanos("6.00"),
        grant_type="PREPAID",
        idempotency_key="meter_seed_6",
    )
    await container.auto_topup.configure_org(
        org_id=org_id,
        auto_topup_threshold_nanos=usd_to_nanos("5.00"),
        auto_topup_amount_nanos=usd_to_nanos("20.00"),
        cooldown_seconds=0,
    )

    # 1. Usage ingestion pulls balance from $6.00 -> $4.00 <= $5.00 -> triggers $20.00 top-up!
    # gpt-4.1: 1M input tokens = $2.00
    await container.metering.ingest_usage(
        org_id=org_id,
        idempotency_key="auto_meter_u1",
        request_id="req_auto_u1",
        model="gpt-4.1",
        provider="openai",
        input_tokens=1_000_000,
        output_tokens=0,
    )
    assert len(charger.calls) == 1
    s1 = await container.ledger.get_org_summary(org_id)
    assert s1["prepaid_credits_nanos"] == usd_to_nanos("24.00")

    # 2. Drain to $1.00, then request a $5.00 hold -> fails 402 AND triggers auto-topup!
    await container.holds.place_hold(
        org_id=org_id,
        model="gpt-4.1",
        estimated_max_nanos=usd_to_nanos("23.00"),
        idempotency_key="drain_23",
    )
    # That hold dropped available to $1.00 <= $5.00, triggering refill #2 -> $21.00 available.
    assert len(charger.calls) == 2

    # Raise threshold & request oversized $25.00 hold -> raises InsufficientCreditsError AND refills!
    await container.auto_topup.configure_org(
        org_id=org_id,
        auto_topup_threshold_nanos=usd_to_nanos("22.00"),
        auto_topup_amount_nanos=usd_to_nanos("20.00"),
        cooldown_seconds=0,
    )
    with pytest.raises(InsufficientCreditsError):
        await container.holds.place_hold(
            org_id=org_id,
            model="gpt-4.1",
            estimated_max_nanos=usd_to_nanos("25.00"),
            idempotency_key="oversized_25",
        )
    assert len(charger.calls) == 3

    # Retry succeeds immediately because auto-topup refilled the wallet from $21 -> $41!
    retry_hold = await container.holds.place_hold(
        org_id=org_id,
        model="gpt-4.1",
        estimated_max_nanos=usd_to_nanos("25.00"),
        idempotency_key="oversized_25_retry",
    )
    assert retry_hold.status == "ACTIVE"

    recon = await container.reconciliation.run_reconciliation()
    assert recon.run.status == "CLEAN"


async def test_auto_topup_rest_api_python_sdk_and_rbac_isolation(
    api_client: httpx.AsyncClient,
) -> None:
    admin_sdk = TokenLedgerClient(http_client=api_client)
    await admin_sdk.create_org(org_id="org_atu_a", name="AutoTopup A")
    await admin_sdk.create_org(org_id="org_atu_b", name="AutoTopup B")

    # Unconfigured org returns configured=False
    unconf = await admin_sdk.get_auto_topup_status(org_id="org_atu_a")
    assert unconf["configured"] is False
    assert unconf["is_enabled"] is False

    # Configure auto-topup on org A via Python SDK
    cfg = await admin_sdk.configure_auto_topup(
        org_id="org_atu_a",
        auto_topup_threshold_usd="10.00",
        auto_topup_amount_usd="50.00",
        monthly_topup_cap_usd="200.00",
        cooldown_seconds=120,
        stripe_customer_id="cus_api_a",
        stripe_payment_method_id="pm_api_a",
    )
    assert cfg["configured"] is True
    assert cfg["auto_topup_threshold_usd"] == "10.000000"
    assert cfg["auto_topup_amount_usd"] == "50.000000"
    assert cfg["monthly_topup_cap_usd"] == "200.000000"

    # Evaluate triggers a CHARGING attempt (default DeferredWebhookCharger)
    ev = await admin_sdk.evaluate_auto_topup(org_id="org_atu_a", trigger_reference_id="ops_check_1")
    assert ev["triggered"] is True
    assert ev["attempt"]["status"] == "CHARGING"
    assert ev["attempt"]["requested_amount_cents"] == 5000

    # Release stuck in-flight lock via admin SDK
    released = await admin_sdk.release_auto_topup_lock(org_id="org_atu_a", reason="test_reset")
    assert released["is_in_flight"] is False

    attempts = await admin_sdk.list_auto_topup_attempts(org_id="org_atu_a")
    assert len(attempts["attempts"]) == 1
    assert attempts["attempts"][0]["status"] == "CANCELED"

    # RBAC & tenant isolation for org A read-only key
    key_a = await admin_sdk.create_api_key(
        name="Tenant A AutoTopup Reader",
        org_id="org_atu_a",
        scopes=["org:read"],
    )
    tenant_a_sdk = TokenLedgerClient(http_client=api_client, api_key=key_a["api_key"])
    st_a = await tenant_a_sdk.get_auto_topup_status(org_id="org_atu_a")
    assert st_a["org_id"] == "org_atu_a"
    att_a = await tenant_a_sdk.list_auto_topup_attempts(org_id="org_atu_a")
    assert len(att_a["attempts"]) == 1

    # Cross-org reads fail 403 tenant_isolation_violation
    for path in ("/v1/orgs/org_atu_b/auto-topup", "/v1/orgs/org_atu_b/auto-topup/attempts"):
        r = await api_client.get(path, headers={"X-API-Key": key_a["api_key"]})
        assert r.status_code == 403
        assert r.json()["error"] == "tenant_isolation_violation"

    # Non-admin mutations fail 403 insufficient_scope
    for method, path, body in (
        (
            "PUT",
            "/v1/orgs/org_atu_a/auto-topup",
            {"auto_topup_threshold_usd": "5.00", "auto_topup_amount_usd": "10.00"},
        ),
        ("POST", "/v1/orgs/org_atu_a/auto-topup/evaluate", {}),
        ("POST", "/v1/orgs/org_atu_a/auto-topup/release-lock", {}),
    ):
        r = await api_client.request(
            method, path, json=body, headers={"X-API-Key": key_a["api_key"]}
        )
        assert r.status_code == 403
        assert r.json()["error"] == "insufficient_scope"
