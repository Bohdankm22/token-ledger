from __future__ import annotations

import httpx
import pytest

from token_ledger.config import Settings
from token_ledger.db import normalize_database_url


def test_normalize_database_url_across_cloud_postgres_and_sqlite_providers() -> None:
    # 1. Heroku / Render / Railway / Fly.io postgres:// URL with sslmode=require
    url, args = normalize_database_url(
        "postgres://u:p@db.example.internal:5432/tokenledger?sslmode=require"
    )
    assert url == "postgresql+asyncpg://u:p@db.example.internal:5432/tokenledger"
    assert args == {"ssl": "require"}

    # 2. Neon serverless Postgres URL with sslmode=require & channel_binding=require + extra params
    neon_url, neon_args = normalize_database_url(
        "postgresql://neondb_owner:secret@ep-cool-sky.us-east-2.aws.neon.tech/neondb"
        "?sslmode=verify-full&channel_binding=require&application_name=token-ledger"
    )
    assert neon_url == (
        "postgresql+asyncpg://neondb_owner:secret@ep-cool-sky.us-east-2.aws.neon.tech/neondb"
        "?application_name=token-ledger"
    )
    assert neon_args == {"ssl": "verify-full"}

    # 3. Internal VPC / Kubernetes cluster with sslmode=disable and psycopg2 scheme
    k8s_url, k8s_args = normalize_database_url(
        "postgresql+psycopg2://tl:pw@postgres.default.svc.cluster.local:5432/tl?sslmode=disable"
    )
    assert k8s_url == "postgresql+asyncpg://tl:pw@postgres.default.svc.cluster.local:5432/tl"
    assert k8s_args == {"ssl": False}

    # 4. Plain sqlite:/// URL auto-upgraded to sqlite+aiosqlite:///
    sq_url, sq_args = normalize_database_url("sqlite:///./local_test.db")
    assert sq_url == "sqlite+aiosqlite:///./local_test.db"
    assert sq_args == {}


def test_settings_accepts_ledger_api_key_env_alias(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("LEDGER_API_KEY", "tl_live_env_secret_999")
    cfg = Settings(_env_file=None)  # type: ignore[call-arg]
    assert cfg.api_key == "tl_live_env_secret_999"


@pytest.mark.asyncio
async def test_health_and_readiness_probes_accessible_without_api_key(tmp_path) -> None:  # type: ignore[no-untyped-def]
    from token_ledger.api import LedgerContainer, create_app

    # Pass plain `sqlite:///` (not `sqlite+aiosqlite:///`) to prove Database() auto-normalizes it end-to-end
    cfg = Settings(
        database_url=f"sqlite:///{tmp_path / 'ready_probe.db'}",
        api_key="tl_probe_guard_key",
    )
    app = create_app(cfg)
    c: LedgerContainer = app.state.container
    await c.db.init_schema()
    try:
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
            r_health = await client.get("/health")
            assert r_health.status_code == 200
            assert r_health.json()["status"] == "ok"

            r_ready = await client.get("/ready")
            assert r_ready.status_code == 200
            assert r_ready.json() == {"status": "ready", "database": "sqlite"}

            # Protected endpoints still enforce LEDGER_API_KEY
            assert (await client.get("/v1/pricing")).status_code == 401
            assert (
                await client.get("/v1/pricing", headers={"X-API-Key": "tl_probe_guard_key"})
            ).status_code == 200
    finally:
        await c.db.dispose()
