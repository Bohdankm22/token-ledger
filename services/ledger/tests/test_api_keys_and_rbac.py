from __future__ import annotations

from datetime import UTC, datetime, timedelta

import httpx
import pytest
from sqlalchemy import select

from token_ledger.api import LedgerContainer, create_app
from token_ledger.auth_service import hash_api_key
from token_ledger.config import Settings
from token_ledger.errors import UnauthorizedError
from token_ledger.models import ApiKey
from token_ledger_sdk import TokenLedgerClient


@pytest.mark.asyncio
async def test_scoped_api_key_sha256_storage_and_least_privilege_rbac(
    api_client: httpx.AsyncClient,
    container: LedgerContainer,
) -> None:
    await api_client.post("/v1/orgs", json={"org_id": "org_rbac", "name": "RBAC Labs"})
    await api_client.post("/v1/orgs/org_rbac/credits", json={"amount_usd": "10.00"})

    # 1. Org-scoped keys cannot request global admin:* privilege
    bad_admin = await api_client.post(
        "/v1/orgs/org_rbac/api-keys",
        json={"name": "illegal-admin", "scopes": ["admin:*"]},
    )
    assert bad_admin.status_code == 400
    assert bad_admin.json()["error"] == "invalid_request"

    # 2. Issue an inference-only worker key (holds:write + usage:write, NO org:read)
    r_worker = await api_client.post(
        "/v1/orgs/org_rbac/api-keys",
        json={"name": "vllm-worker-1", "scopes": ["holds:write", "usage:write"]},
    )
    assert r_worker.status_code == 201
    worker_body = r_worker.json()
    worker_secret = worker_body["api_key"]
    worker_id = worker_body["key_id"]
    assert worker_secret.startswith(f"{worker_body['key_prefix']}_")
    assert worker_body["key_prefix"].startswith("tl_live_")
    assert worker_body["last_used_at"] is None

    # Verify plaintext secret is NEVER persisted at rest in SQL — only SHA-256 hex digest
    # (Exercises container.auth directly so CI tests api_keys on both SQLite WAL & PostgreSQL 16)
    await container.ledger.create_organization(org_id="org_pg_auth", name="PG Auth Check")
    pg_issued = await container.auth.create_api_key(
        name="pg-direct-key", org_id="org_pg_auth", scopes=["holds:write", "org:read"]
    )
    async with container.db.session_factory() as session:
        stored = (
            await session.execute(select(ApiKey).where(ApiKey.id == pg_issued.record.id))
        ).scalar_one()
        assert stored.key_hash == hash_api_key(pg_issued.plaintext_key)
        assert pg_issued.plaintext_key not in stored.key_hash
    principal = await container.auth.authenticate_token(pg_issued.plaintext_key)
    assert principal.org_id == "org_pg_auth"
    assert principal.scopes == frozenset({"holds:write", "org:read"})

    worker_headers = {"X-API-Key": worker_secret}

    # Worker can place hold, estimate cost, and settle usage
    r_est = await api_client.post(
        "/v1/pricing/estimate",
        headers=worker_headers,
        json={"model": "gpt-4.1", "input_tokens": 5_000, "output_tokens": 1_000},
    )
    assert r_est.status_code == 200

    r_hold = await api_client.post(
        "/v1/holds",
        headers=worker_headers,
        json={
            "org_id": "org_rbac",
            "model": "gpt-4.1",
            "estimated_max_usd": "0.25",
            "idempotency_key": "rbac_h1",
        },
    )
    assert r_hold.status_code == 201

    r_use = await api_client.post(
        "/v1/usage/events",
        headers=worker_headers,
        json={
            "org_id": "org_rbac",
            "idempotency_key": "rbac_u1",
            "request_id": "req_rbac_1",
            "model": "gpt-4.1",
            "input_tokens": 5_000,
            "output_tokens": 1_000,
            "hold_id": r_hold.json()["hold_id"],
        },
    )
    assert r_use.status_code == 201

    # Worker CANNOT read org summary (missing org:read) or grant credits (missing admin:*)
    r_forbidden_read = await api_client.get("/v1/orgs/org_rbac/summary", headers=worker_headers)
    assert r_forbidden_read.status_code == 403
    assert r_forbidden_read.json()["error"] == "insufficient_scope"

    r_forbidden_grant = await api_client.post(
        "/v1/orgs/org_rbac/credits",
        headers=worker_headers,
        json={"amount_usd": "100.00"},
    )
    assert r_forbidden_grant.status_code == 403
    assert r_forbidden_grant.json()["error"] == "insufficient_scope"

    # 3. Issue a read-only FinOps key (org:read) & verify last_used_at was recorded on worker key
    r_reader = await api_client.post(
        "/v1/orgs/org_rbac/api-keys",
        json={"name": "finops-dashboard", "scopes": ["org:read"]},
    )
    assert r_reader.status_code == 201
    reader_headers = {"Authorization": f"Bearer {r_reader.json()['api_key']}"}

    r_keys_list = await api_client.get("/v1/orgs/org_rbac/api-keys", headers=reader_headers)
    assert r_keys_list.status_code == 200
    listed_by_id = {k["key_id"]: k for k in r_keys_list.json()["api_keys"]}
    assert "api_key" not in listed_by_id[worker_id]
    assert "key_hash" not in listed_by_id[worker_id]
    assert listed_by_id[worker_id]["last_used_at"] is not None

    # Reader CANNOT place holds or run global reconciliation
    assert (
        await api_client.post(
            "/v1/holds",
            headers=reader_headers,
            json={
                "org_id": "org_rbac",
                "model": "gpt-4.1",
                "estimated_max_usd": "0.10",
                "idempotency_key": "rbac_reader_hold",
            },
        )
    ).status_code == 403
    assert (
        await api_client.post("/v1/reconciliation/run", headers=reader_headers)
    ).status_code == 403

    # 4. Global read-only auditor key (org_id=None, scopes=["org:read"]) can read orgs, cannot mutate
    r_auditor = await api_client.post(
        "/v1/api-keys",
        json={"name": "soc2-global-auditor", "org_id": None, "scopes": ["org:read"]},
    )
    assert r_auditor.status_code == 201
    auditor_headers = {"X-API-Key": r_auditor.json()["api_key"]}
    assert (
        await api_client.get("/v1/orgs/org_rbac/summary", headers=auditor_headers)
    ).status_code == 200
    assert (
        await api_client.post(
            "/v1/orgs",
            headers=auditor_headers,
            json={"org_id": "org_unauth", "name": "Blocked"},
        )
    ).status_code == 403


@pytest.mark.asyncio
async def test_strict_cross_tenant_org_boundary_isolation(
    api_client: httpx.AsyncClient,
) -> None:
    for oid in ("org_alpha", "org_beta"):
        await api_client.post("/v1/orgs", json={"org_id": oid, "name": f"Tenant {oid}"})
        await api_client.post(f"/v1/orgs/{oid}/credits", json={"amount_usd": "10.00"})

    key_alpha = (
        await api_client.post("/v1/orgs/org_alpha/api-keys", json={"name": "alpha-default"})
    ).json()["api_key"]
    key_beta = (
        await api_client.post("/v1/orgs/org_beta/api-keys", json={"name": "beta-default"})
    ).json()["api_key"]

    alpha_h = {"X-API-Key": key_alpha}
    beta_h = {"X-API-Key": key_beta}

    # Beta places a legitimate hold and usage event
    beta_hold = (
        await api_client.post(
            "/v1/holds",
            headers=beta_h,
            json={
                "org_id": "org_beta",
                "model": "gpt-4.1",
                "estimated_max_usd": "0.50",
                "idempotency_key": "beta_h_active",
            },
        )
    ).json()
    await api_client.post(
        "/v1/usage/events",
        headers=beta_h,
        json={
            "org_id": "org_beta",
            "idempotency_key": "beta_u_1",
            "request_id": "req_beta_1",
            "model": "gpt-4.1",
            "input_tokens": 2_000,
            "output_tokens": 500,
        },
    )
    await api_client.post(
        "/v1/usage/events",
        headers=alpha_h,
        json={
            "org_id": "org_alpha",
            "idempotency_key": "alpha_u_1",
            "request_id": "req_alpha_1",
            "model": "gpt-4.1",
            "input_tokens": 1_000,
            "output_tokens": 250,
        },
    )

    # Alpha CANNOT place holds, ingest usage, release Beta's hold, or read Beta's endpoints
    r_cross_hold = await api_client.post(
        "/v1/holds",
        headers=alpha_h,
        json={
            "org_id": "org_beta",
            "model": "gpt-4.1",
            "estimated_max_usd": "0.50",
            "idempotency_key": "hijack_hold",
        },
    )
    assert r_cross_hold.status_code == 403
    assert r_cross_hold.json()["error"] == "tenant_isolation_violation"

    # Even when omitting body.org_id, Alpha cannot release Beta's hold!
    r_cross_release = await api_client.post(
        f"/v1/holds/{beta_hold['hold_id']}/release",
        headers=alpha_h,
        json={"reason": "malicious_release"},
    )
    assert r_cross_release.status_code == 403
    assert r_cross_release.json()["error"] == "hold_org_mismatch"

    assert (
        await api_client.post(
            "/v1/usage/events",
            headers=alpha_h,
            json={
                "org_id": "org_beta",
                "idempotency_key": "hijack_usage",
                "request_id": "req_hijack",
                "model": "gpt-4.1",
                "input_tokens": 10_000,
                "output_tokens": 2_000,
            },
        )
    ).status_code == 403

    for path in (
        "/v1/orgs/org_beta/summary",
        "/v1/orgs/org_beta/api-keys",
        "/v1/holds?org_id=org_beta",
        "/v1/usage/events?org_id=org_beta",
        "/v1/usage/summary?org_id=org_beta",
        "/v1/ledger/entries?org_id=org_beta",
    ):
        resp = await api_client.get(path, headers=alpha_h)
        assert resp.status_code == 403, f"Expected 403 on {path}, got {resp.status_code}"
        assert resp.json()["error"] == "tenant_isolation_violation"

    # Unfiltered list/summary calls by Alpha automatically filter strictly to org_alpha
    orgs_alpha = (await api_client.get("/v1/orgs", headers=alpha_h)).json()["orgs"]
    assert [o["org_id"] for o in orgs_alpha] == ["org_alpha"]

    events_alpha = (await api_client.get("/v1/usage/events", headers=alpha_h)).json()["events"]
    assert len(events_alpha) == 1
    assert events_alpha[0]["org_id"] == "org_alpha"

    finops_alpha = (await api_client.get("/v1/usage/summary", headers=alpha_h)).json()
    assert finops_alpha["org_id"] == "org_alpha"
    assert finops_alpha["totals"]["event_count"] == 1

    entries_alpha = (await api_client.get("/v1/ledger/entries", headers=alpha_h)).json()["entries"]
    assert all(e["org_id"] == "org_alpha" for e in entries_alpha)


@pytest.mark.asyncio
async def test_api_key_revocation_rotation_expiry_require_auth_and_sdk_helpers(tmp_path) -> None:  # type: ignore[no-untyped-def]
    cfg = Settings(
        database_url=f"sqlite+aiosqlite:///{tmp_path / 'rbac_lifecycle.db'}",
        require_auth=True,
        api_key="root_bootstrap_secret",
    )
    app = create_app(cfg)
    c: LedgerContainer = app.state.container
    await c.db.init_schema()
    await c.ledger.bootstrap_system_accounts()
    await c.pricing.bootstrap_default_catalog()
    try:
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as pool:
            # Unauthenticated call rejected with 401
            assert (await pool.get("/v1/orgs")).status_code == 401

            admin_sdk = TokenLedgerClient(http_client=pool, api_key="root_bootstrap_secret")
            who_root = await admin_sdk.whoami()
            assert who_root["is_admin"] is True
            assert who_root["auth_source"] == "root_env"

            await pool.post(
                "/v1/orgs",
                headers={"X-API-Key": "root_bootstrap_secret"},
                json={"org_id": "org_rot", "name": "Rotation Co"},
            )
            await pool.post(
                "/v1/orgs/org_rot/credits",
                headers={"X-API-Key": "root_bootstrap_secret"},
                json={"amount_usd": "5.00"},
            )

            expires_future = (datetime.now(UTC) + timedelta(hours=2)).isoformat()
            issued = await admin_sdk.create_api_key(
                name="prod-inference",
                org_id="org_rot",
                expires_at=expires_future,
            )
            k1_id = issued["key_id"]
            k1_secret = issued["api_key"]

            # Tenant SDK sharing the same httpx pool authenticates independently via per-request headers
            tenant_sdk_v1 = TokenLedgerClient(http_client=pool, api_key=k1_secret)
            who_v1 = await tenant_sdk_v1.whoami()
            assert who_v1["org_id"] == "org_rot"
            assert who_v1["is_admin"] is False

            # Time-travel expiry verification in AuthService
            with pytest.raises(UnauthorizedError, match="expired"):
                await c.auth.authenticate_token(
                    k1_secret, now=datetime.now(UTC) + timedelta(hours=3)
                )

            # Atomic rotation: old key revoked immediately, new key inherits org & works immediately
            rotated = await admin_sdk.rotate_api_key(k1_id, name="prod-inference-v2")
            k2_id = rotated["key_id"]
            k2_secret = rotated["api_key"]
            assert rotated["rotated_from_id"] == k1_id

            with pytest.raises(httpx.HTTPStatusError) as exc_old:
                await tenant_sdk_v1.whoami()
            assert exc_old.value.response.status_code == 401

            # Rotating an already-revoked key fails cleanly with 400
            r_double_rot = await pool.post(
                f"/v1/api-keys/{k1_id}/rotate",
                headers={"X-API-Key": "root_bootstrap_secret"},
                json={},
            )
            assert r_double_rot.status_code == 400

            tenant_sdk_v2 = TokenLedgerClient(http_client=pool, api_key=k2_secret)
            async with tenant_sdk_v2.meter_inference(
                org_id="org_rot",
                model="oss/llama-3.3-70b-vllm-h100",
                deployment="k8s-gpu",
                estimated_compute_ms=5_000,
            ) as sess:
                sess.record_usage(input_tokens=1_000, output_tokens=500, compute_ms=2_000)
            assert sess.settlement is not None
            assert sess.settlement["computed_cost_usd"] == "0.002000"

            # Revoke v2 key -> 401 immediately
            rev = await admin_sdk.revoke_api_key(k2_id)
            assert rev["status"] == "REVOKED"
            with pytest.raises(httpx.HTTPStatusError) as exc_rev:
                await tenant_sdk_v2.whoami()
            assert exc_rev.value.response.status_code == 401

            # Reconciliation remains strictly CLEAN
            recon = (
                await pool.post(
                    "/v1/reconciliation/run",
                    headers={"X-API-Key": "root_bootstrap_secret"},
                    json={},
                )
            ).json()
            assert recon["status"] == "CLEAN"
    finally:
        await c.db.dispose()
