from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from typing import Any

import httpx
import pytest

from token_ledger.api import LedgerContainer
from token_ledger.errors import SpendCapExceededError, WebhookSignatureError
from token_ledger.money import usd_to_nanos
from token_ledger.stripe_service import sign_stripe_payload
from token_ledger.webhook_dispatcher import (
    SIGNATURE_HEADER,
    verify_outbound_webhook,
)
from token_ledger_sdk import TokenLedgerClient, verify_webhook_signature


@pytest.mark.asyncio
async def test_all_five_signed_finops_events_hmac_verification_and_dedupe_on_container(
    container: LedgerContainer,
) -> None:
    received: list[tuple[str, bytes, dict[str, str]]] = []

    async def _capture_transport(url: str, body: bytes, headers: dict[str, str]) -> tuple[int, str]:
        received.append((url, body, headers))
        return 200, "accepted"

    container.webhooks.transport = _capture_transport

    # Create tenant with $1.00 lifetime spend cap (80% soft alert = $0.80) and $4.15 low-balance alert
    org_id = "org_wh_acme"
    await container.ledger.create_organization(
        org_id=org_id,
        name="Acme Webhook Tenant",
        spend_limit_nanos=usd_to_nanos("1.00"),
        low_balance_threshold_nanos=usd_to_nanos("4.15"),
        soft_alert_threshold_bps=8000,
    )
    await container.credits.grant_credits(org_id=org_id, amount_nanos=usd_to_nanos("5.00"))

    org_secret = "whsec_tl_acme_secret_key_012345"
    sys_secret = "whsec_tl_system_ops_key_678901"
    org_ep = await container.webhooks.create_endpoint(
        org_id=org_id,
        url="https://hooks.acme.example/finops",
        events=["*"],
        description="Acme all-FinOps alerts",
        signing_secret=org_secret,
    )
    sys_ep = await container.webhooks.create_endpoint(
        org_id=None,
        url="https://hooks.platform.example/ops",
        events=["reconciliation.discrepancy_found", "org.frozen"],
        description="Global platform ops pager",
        signing_secret=sys_secret,
    )
    assert org_ep.org_id == org_id
    assert sys_ep.org_id is None

    # 1 & 2. Place $0.85 hold -> crosses 80% soft alert ($0.85 >= $0.80) AND drops available
    # balance from $5.00 to $4.15 (<= $4.15 low-balance threshold), emitting both signed events!
    t0 = datetime(2026, 12, 14, 18, 0, 0, tzinfo=UTC)
    await container.holds.place_hold(
        org_id=org_id,
        model="gpt-4.1",
        estimated_max_nanos=usd_to_nanos("0.85"),
        idempotency_key="wh_h1_soft_and_low",
        now=t0,
    )

    org_events = [
        verify_outbound_webhook(
            body,
            headers[SIGNATURE_HEADER],
            org_secret,
            now_epoch=int(t0.timestamp()),
        )
        for url, body, headers in received
        if url == org_ep.url
    ]
    assert {e["type"] for e in org_events} == {
        "budget.soft_alert_reached",
        "credits.low_balance",
    }
    # Also verify via standalone zero-dependency SDK helper + tamper & replay checks
    first_url, first_body, first_headers = received[0]
    assert first_url == org_ep.url
    sdk_verified = verify_webhook_signature(
        first_body,
        first_headers[SIGNATURE_HEADER],
        org_secret,
        now_epoch=int(t0.timestamp()),
    )
    assert sdk_verified["org_id"] == org_id
    with pytest.raises(WebhookSignatureError):
        verify_outbound_webhook(
            first_body + b" ",
            first_headers[SIGNATURE_HEADER],
            org_secret,
            now_epoch=int(t0.timestamp()),
        )
    with pytest.raises(ValueError, match="outside replay tolerance"):
        verify_webhook_signature(
            first_body,
            first_headers[SIGNATURE_HEADER],
            org_secret,
            tolerance_seconds=60,
            now_epoch=int(t0.timestamp()) + 3600,
        )

    # Deduplication proof: a second $0.05 hold stays above soft alert & below low-balance
    # threshold in the same funding epoch -> ZERO duplicate alerts emitted!
    count_before_h2 = len(received)
    await container.holds.place_hold(
        org_id=org_id,
        model="gpt-4.1",
        estimated_max_nanos=usd_to_nanos("0.05"),
        idempotency_key="wh_h2_deduped",
        now=t0 + timedelta(seconds=5),
    )
    assert len(received) == count_before_h2

    # 3. `budget.cap_exceeded`: $0.20 hold exceeds $1.00 cap ($0.90 + $0.20 > $1.00).
    # Charge rolls back cleanly, while `budget.cap_exceeded` is durably persisted & delivered!
    with pytest.raises(SpendCapExceededError):
        await container.holds.place_hold(
            org_id=org_id,
            model="gpt-4.1",
            estimated_max_nanos=usd_to_nanos("0.20"),
            idempotency_key="wh_h3_cap_breach",
            now=t0 + timedelta(seconds=10),
        )
    assert len(received) == count_before_h2 + 1
    cap_payload = verify_outbound_webhook(
        received[-1][1],
        received[-1][2][SIGNATURE_HEADER],
        org_secret,
        now_epoch=int((t0 + timedelta(seconds=10)).timestamp()),
    )
    assert cap_payload["type"] == "budget.cap_exceeded"
    assert cap_payload["data"]["error_code"] == "spend_cap_exceeded"

    # Retrying the exact same rejected idempotency_key does not emit a duplicate cap alert
    with pytest.raises(SpendCapExceededError):
        await container.holds.place_hold(
            org_id=org_id,
            model="gpt-4.1",
            estimated_max_nanos=usd_to_nanos("0.20"),
            idempotency_key="wh_h3_cap_breach",
            now=t0 + timedelta(seconds=11),
        )
    assert len(received) == count_before_h2 + 1

    # 4. `org.frozen`: Stripe dispute webhook auto-freezes org and notifies BOTH org & system endpoints
    dispute_raw = json.dumps(
        {
            "id": "evt_stripe_disp_wh1",
            "type": "charge.dispute.created",
            "data": {
                "object": {
                    "id": "dp_wh_1",
                    "amount": 500,
                    "metadata": {"org_id": org_id, "auto_freeze": "true"},
                }
            },
        }
    ).encode("utf-8")
    await container.stripe.process_webhook(
        raw_body=dispute_raw,
        signature_header=sign_stripe_payload(dispute_raw, "whsec_test_secret"),
    )
    frozen_deliveries = [
        (url, json.loads(body.decode("utf-8")))
        for url, body, _ in received
        if json.loads(body.decode("utf-8"))["type"] == "org.frozen"
    ]
    assert {u for u, _ in frozen_deliveries} == {org_ep.url, sys_ep.url}
    assert frozen_deliveries[0][1]["data"]["reason"] == "stripe_dispute_created"

    # 5. `reconciliation.discrepancy_found`: simulated external Stripe payout mismatch alerts ONLY
    # the global system endpoint (never leaking platform reconciliation internals to org endpoints!)
    rep_mismatch = await container.reconciliation.run_reconciliation(
        external_stripe_net_settled_nanos=usd_to_nanos("999.00")
    )
    assert rep_mismatch.run.status == "DISCREPANCY_FOUND"
    recon_deliveries = [
        (url, body, headers)
        for url, body, headers in received
        if headers["X-TokenLedger-Event"] == "reconciliation.discrepancy_found"
    ]
    assert len(recon_deliveries) == 1
    assert recon_deliveries[0][0] == sys_ep.url
    verified_recon = verify_outbound_webhook(
        recon_deliveries[0][1],
        recon_deliveries[0][2][SIGNATURE_HEADER],
        sys_secret,
    )
    assert verified_recon["data"]["run_id"] == rep_mismatch.run.id

    # Underlying ledger double-entry books remain 100% CLEAN
    rep_clean = await container.reconciliation.run_reconciliation()
    assert rep_clean.run.status == "CLEAN"


@pytest.mark.asyncio
async def test_exponential_backoff_retry_recovery_and_dead_letter_transitions(
    container: LedgerContainer,
) -> None:
    container.webhooks.default_max_attempts = 3
    container.webhooks.base_backoff_seconds = 10

    call_counts: dict[str, int] = {}

    async def _flaky_transport(url: str, _body: bytes, _headers: dict[str, str]) -> tuple[int, str]:
        call_counts[url] = call_counts.get(url, 0) + 1
        attempt = call_counts[url]
        if "recovering" in url:
            if attempt == 1:
                return 503, "upstream overloaded"
            if attempt == 2:
                raise httpx.ConnectError("connection reset by peer")
            return 200, "recovered"
        return 500, "permanent receiver bug"

    container.webhooks.transport = _flaky_transport

    org_id = "org_wh_retry"
    await container.ledger.create_organization(org_id=org_id, name="Retry Org")
    ep_recover = await container.webhooks.create_endpoint(
        org_id=org_id,
        url="https://hooks.retry.example/recovering",
        events=["org.frozen"],
    )
    ep_dead = await container.webhooks.create_endpoint(
        org_id=org_id,
        url="https://hooks.retry.example/always-500",
        events=["org.frozen"],
    )

    t0 = datetime(2026, 12, 14, 20, 0, 0, tzinfo=UTC)
    first_outcomes = await container.webhooks.emit_event(
        event_type="org.frozen",
        org_id=org_id,
        dedupe_key="retry_test_freeze_1",
        occurred_at=t0,
        data={"org_id": org_id, "reason": "security_review"},
    )
    by_ep = {str(d["endpoint_id"]): d for d in first_outcomes}
    assert by_ep[ep_recover.id]["status"] == "RETRYING"
    assert by_ep[ep_recover.id]["attempt_count"] == 1
    assert by_ep[ep_recover.id]["last_status_code"] == 503
    assert by_ep[ep_recover.id]["next_attempt_at"] == (t0 + timedelta(seconds=10)).isoformat()

    # Sweep at t0 + 5s -> not due yet (0 dispatched)
    early = await container.webhooks.dispatch_due_deliveries(as_of=t0 + timedelta(seconds=5))
    assert early == []

    # Sweep at t0 + 10s -> attempt #2 fails -> exponential backoff schedules t0 + 10s + 20s = t0 + 30s!
    second = await container.webhooks.dispatch_due_deliveries(as_of=t0 + timedelta(seconds=10))
    by_ep_2 = {str(d["endpoint_id"]): d for d in second}
    assert by_ep_2[ep_recover.id]["status"] == "RETRYING"
    assert by_ep_2[ep_recover.id]["attempt_count"] == 2
    assert "ConnectError" in str(by_ep_2[ep_recover.id]["last_error"])
    assert by_ep_2[ep_recover.id]["next_attempt_at"] == (t0 + timedelta(seconds=30)).isoformat()

    # Sweep at t0 + 30s -> attempt #3: ep_recover succeeds (`DELIVERED`), ep_dead hits max_attempts (`DEAD_LETTER`)
    third = await container.webhooks.dispatch_due_deliveries(as_of=t0 + timedelta(seconds=30))
    by_ep_3 = {str(d["endpoint_id"]): d for d in third}
    assert by_ep_3[ep_recover.id]["status"] == "DELIVERED"
    assert by_ep_3[ep_recover.id]["attempt_count"] == 3
    assert by_ep_3[ep_recover.id]["last_error"] is None
    assert by_ep_3[ep_recover.id]["delivered_at"] == (t0 + timedelta(seconds=30)).isoformat()

    assert by_ep_3[ep_dead.id]["status"] == "DEAD_LETTER"
    assert by_ep_3[ep_dead.id]["attempt_count"] == 3

    # DEAD_LETTER deliveries are never retried on future sweeps
    fourth = await container.webhooks.dispatch_due_deliveries(as_of=t0 + timedelta(hours=2))
    assert fourth == []


@pytest.mark.asyncio
async def test_webhook_http_api_sdk_rbac_tenant_isolation_and_lifecycle(
    api_client: httpx.AsyncClient,
) -> None:
    app_container: LedgerContainer = api_client._transport.app.state.container  # type: ignore[attr-defined]
    delivered_requests: list[dict[str, Any]] = []

    async def _ok_transport(url: str, body: bytes, headers: dict[str, str]) -> tuple[int, str]:
        delivered_requests.append(
            {
                "url": url,
                "headers": headers,
                "json": json.loads(body.decode("utf-8")),
                "raw": body,
            }
        )
        return 200, "ok"

    app_container.webhooks.transport = _ok_transport

    await api_client.post("/v1/orgs", json={"org_id": "org_wh_a", "name": "Tenant A"})
    await api_client.post("/v1/orgs", json={"org_id": "org_wh_b", "name": "Tenant B"})
    await api_client.post("/v1/orgs/org_wh_a/credits", json={"amount_usd": "10.00"})

    sdk = TokenLedgerClient(base_url="http://testserver", http_client=api_client)

    # Register org webhook via SDK; verify secret is returned on create and redacted on list
    created_ep = await sdk.create_webhook_endpoint(
        org_id="org_wh_a",
        url="https://alerts.tenanta.example/tokenledger",
        events=["credits.low_balance", "org.frozen"],
        description="Tenant A PagerDuty Bridge",
    )
    secret = str(created_ep["signing_secret"])
    ep_id = str(created_ep["endpoint_id"])
    assert secret.startswith("whsec_tl_")

    listed_eps = await sdk.list_webhook_endpoints(org_id="org_wh_a")
    assert len(listed_eps["endpoints"]) == 1
    assert "signing_secret" not in listed_eps["endpoints"][0]
    assert str(listed_eps["endpoints"][0]["signing_secret_preview"]).startswith("whsec_tl_")

    # Configure low-balance threshold ($9.50) via SDK -> $1.00 usage drops balance to $9.00 -> alert!
    updated_org = await sdk.update_org_alerts(
        org_id="org_wh_a",
        low_balance_threshold_usd="9.50",
        soft_alert_threshold_bps=7500,
    )
    assert updated_org["low_balance_threshold_nanos"] == usd_to_nanos("9.50")

    await api_client.post(
        "/v1/usage/events",
        json={
            "org_id": "org_wh_a",
            "idempotency_key": "wh_api_u1",
            "request_id": "req_wh_api_1",
            "model": "gpt-4.1",
            "input_tokens": 500_000,
            "output_tokens": 0,
        },
    )  # $1.00 charge -> $9.00 left <= $9.50 threshold

    # Admin freeze via SDK also emits signed `org.frozen`
    frozen_summary = await sdk.freeze_org(
        org_id="org_wh_a",
        is_frozen=True,
        reason="manual_compliance_hold",
        idempotency_key="freeze_a_1",
    )
    assert frozen_summary["is_frozen"] is True
    assert len(delivered_requests) == 2

    for req in delivered_requests:
        verified = verify_webhook_signature(
            req["raw"],
            req["headers"][SIGNATURE_HEADER],
            secret,
        )
        assert verified["org_id"] == "org_wh_a"

    # RBAC & tenant boundary checks using org-scoped `org:read` key
    ro_key = await sdk.create_api_key(
        name="Tenant A Webhook Reader",
        org_id="org_wh_a",
        scopes=["org:read"],
    )
    ro_headers = {"Authorization": f"Bearer {ro_key['api_key']}"}

    r_own_deliv = await api_client.get(
        "/v1/orgs/org_wh_a/webhooks/deliveries",
        headers=ro_headers,
    )
    assert r_own_deliv.status_code == 200
    assert len(r_own_deliv.json()["deliveries"]) == 2

    r_other_deliv = await api_client.get(
        "/v1/orgs/org_wh_b/webhooks/deliveries",
        headers=ro_headers,
    )
    assert r_other_deliv.status_code == 403
    assert r_other_deliv.json()["error"] == "tenant_isolation_violation"

    r_create_denied = await api_client.post(
        "/v1/orgs/org_wh_a/webhooks",
        headers=ro_headers,
        json={"url": "https://evil.example/hook"},
    )
    assert r_create_denied.status_code == 403
    assert r_create_denied.json()["error"] == "insufficient_scope"

    # Toggle inactive & delete endpoint via SDK
    toggled = await sdk.toggle_webhook_endpoint(
        org_id="org_wh_a",
        endpoint_id=ep_id,
        is_active=False,
    )
    assert toggled["is_active"] is False

    deleted = await sdk.delete_webhook_endpoint(org_id="org_wh_a", endpoint_id=ep_id)
    assert deleted == {"deleted": True, "endpoint_id": ep_id, "org_id": "org_wh_a"}
