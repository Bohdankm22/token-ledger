from __future__ import annotations

import os
from collections.abc import AsyncIterator
from pathlib import Path

import httpx
import pytest

from token_ledger.api import LedgerContainer, build_container, create_app
from token_ledger.config import Settings


@pytest.fixture
async def container(tmp_path: Path) -> AsyncIterator[LedgerContainer]:
    db_url = os.environ.get("TEST_DATABASE_URL") or f"sqlite+aiosqlite:///{tmp_path / 'test.db'}"
    cfg = Settings(
        database_url=db_url,
        stripe_webhook_secret="whsec_test_secret",
        default_hold_ttl_seconds=60,
    )
    c = build_container(cfg)
    if not c.db.is_sqlite:
        await c.db.reset_schema()
    else:
        await c.db.init_schema()
    await c.ledger.bootstrap_system_accounts()
    await c.pricing.bootstrap_default_catalog()
    yield c
    await c.db.dispose()


@pytest.fixture
async def api_client(tmp_path: Path) -> AsyncIterator[httpx.AsyncClient]:
    cfg = Settings(
        database_url=f"sqlite+aiosqlite:///{tmp_path / 'api_test.db'}",
        stripe_webhook_secret="whsec_test_secret",
        default_hold_ttl_seconds=60,
    )
    app = create_app(cfg)
    c: LedgerContainer = app.state.container
    await c.db.init_schema()
    await c.ledger.bootstrap_system_accounts()
    await c.pricing.bootstrap_default_catalog()
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
        yield client
    await c.db.dispose()
