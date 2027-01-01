"""Day 13 tests: versioned schema migration engine & PostgreSQL 16 declarative monthly partitioning."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from pathlib import Path

import httpx
import pytest
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError

from token_ledger.api import LedgerContainer
from token_ledger.errors import (
    InvalidRequestError,
    MigrationChecksumMismatchError,
    PartitionSafetyError,
)
from token_ledger.migrations import (
    MigrationRunner,
    compute_migration_checksum,
    discover_migrations,
    parse_migration_dialect,
    split_sql_statements,
)
from token_ledger.models import Base
from token_ledger.money import usd_to_nanos
from token_ledger.partition_manager import (
    MonthRange,
    PartitionManager,
    build_detach_partition_ddl,
    build_monthly_partition_ddl,
    build_partitioned_table_ddl,
    iter_month_ranges,
    parse_partition_bound,
    validate_pg_identifier,
)
from token_ledger_sdk import TokenLedgerClient


async def test_sql_splitter_and_migration_runner_lifecycle_checksum_and_idempotency(
    container: LedgerContainer,
    tmp_path: Path,
) -> None:
    # 1. Verify PostgreSQL-aware SQL statement splitter (comments, quotes, nested /* */, $$ & $fn$)
    complex_sql = """
    -- Leading comment with ; semicolon
    CREATE TABLE sample_a (id TEXT PRIMARY KEY, label TEXT DEFAULT 'a;b''c');
    /* Outer comment /* nested ; comment */ still comment */
    CREATE OR REPLACE FUNCTION sample_fn() RETURNS TRIGGER AS $fn$
    BEGIN
        RAISE EXCEPTION 'err; %', TG_TABLE_NAME;
        RETURN NULL;
    END;
    $fn$ LANGUAGE plpgsql;
    CREATE TABLE "quoted;table" (id INTEGER);
    -- Trailing comment only;
    """
    stmts = split_sql_statements(complex_sql)
    assert len(stmts) == 3
    assert "DEFAULT 'a;b''c'" in stmts[0]
    assert "$fn$" in stmts[1] and "RETURN NULL;" in stmts[1]
    assert '"quoted;table"' in stmts[2]

    assert parse_migration_dialect("-- @dialect: postgresql\nSELECT 1;") == "postgresql"
    assert parse_migration_dialect("-- @dialect: sqlite\nSELECT 1;") == "sqlite"
    assert parse_migration_dialect("SELECT 1;") == "any"
    assert compute_migration_checksum("SELECT 1;\r\n") == compute_migration_checksum("SELECT 1;\n")

    # 2. Validation guards for invalid filenames & duplicate versions
    bad_dir = tmp_path / "bad_migs"
    bad_dir.mkdir()
    (bad_dir / "not_numbered.sql").write_text("SELECT 1;", encoding="utf-8")
    with pytest.raises(InvalidRequestError):
        discover_migrations(bad_dir)

    dup_dir = tmp_path / "dup_migs"
    dup_dir.mkdir()
    (dup_dir / "001_first.sql").write_text("SELECT 1;", encoding="utf-8")
    (dup_dir / "001_second.sql").write_text("SELECT 2;", encoding="utf-8")
    with pytest.raises(InvalidRequestError):
        discover_migrations(dup_dir)

    # 3. End-to-end forward migration runner on isolated temporary migrations directory
    migs_dir = tmp_path / "migs"
    migs_dir.mkdir()
    mig_001 = migs_dir / "001_create_mig_alpha.sql"
    mig_002 = migs_dir / "002_create_mig_beta.sql"
    mig_003 = migs_dir / "003_pg_only_index.sql"

    mig_001.write_text(
        """
        -- @dialect: any
        CREATE TABLE IF NOT EXISTS mig_test_alpha (
            id TEXT PRIMARY KEY,
            note TEXT NOT NULL DEFAULT 'ok;val'
        );
        INSERT INTO mig_test_alpha (id, note) VALUES ('a1', 'hello;world');
        """,
        encoding="utf-8",
    )
    mig_002.write_text(
        """
        -- @dialect: any
        CREATE TABLE IF NOT EXISTS mig_test_beta (
            id TEXT PRIMARY KEY,
            alpha_id TEXT NOT NULL REFERENCES mig_test_alpha(id)
        );
        INSERT INTO mig_test_beta (id, alpha_id) VALUES ('b1', 'a1');
        """,
        encoding="utf-8",
    )
    mig_003.write_text(
        """
        -- @dialect: postgresql
        CREATE INDEX IF NOT EXISTS idx_mig_test_beta_alpha ON mig_test_beta (alpha_id);
        """,
        encoding="utf-8",
    )

    runner = MigrationRunner(container.db, migrations_dir=migs_dir)
    try:
        # Apply up to target_version="001" first
        r1 = await runner.apply_migrations(target_version="001")
        assert [a.version for a in r1.applied_now] == ["001"]
        assert r1.already_applied == []

        status_mid = await runner.get_status()
        assert [a.version for a in status_mid.applied] == ["001"]
        if container.db.is_sqlite:
            assert [p.version for p in status_mid.pending] == ["002"]
            assert [s.version for s in status_mid.skipped] == ["003"]
        else:
            assert [p.version for p in status_mid.pending] == ["002", "003"]
            assert status_mid.skipped == []

        # Apply remaining forward migrations
        r2 = await runner.apply_migrations()
        if container.db.is_sqlite:
            assert [a.version for a in r2.applied_now] == ["002"]
            assert r2.already_applied == ["001"]
            assert r2.skipped == ["003"]
        else:
            assert [a.version for a in r2.applied_now] == ["002", "003"]
            assert r2.already_applied == ["001"]
            assert r2.skipped == []

        # Verify rows inserted by 001 & 002 are present
        async with container.db.session_factory() as session:
            row = (
                await session.execute(
                    text(
                        "SELECT a.note, b.id FROM mig_test_alpha a "
                        "JOIN mig_test_beta b ON b.alpha_id = a.id"
                    )
                )
            ).one()
            assert row[0] == "hello;world"
            assert row[1] == "b1"

        # Re-running is 100% idempotent
        r3 = await runner.apply_migrations()
        assert r3.applied_now == []
        expected_applied = ["001", "002"] if container.db.is_sqlite else ["001", "002", "003"]
        assert r3.already_applied == expected_applied

        # Modifying an already-applied migration file fails checksum validation (409)
        mig_001.write_text(
            mig_001.read_text(encoding="utf-8") + "\n-- tampered\n",
            encoding="utf-8",
        )
        tampered_status = await runner.get_status()
        assert len(tampered_status.checksum_mismatches) == 1
        assert tampered_status.checksum_mismatches[0]["version"] == "001"

        with pytest.raises(MigrationChecksumMismatchError):
            await runner.apply_migrations()
    finally:
        async with container.db.engine.begin() as conn:
            await conn.exec_driver_sql("DROP TABLE IF EXISTS mig_test_beta")
            await conn.exec_driver_sql("DROP TABLE IF EXISTS mig_test_alpha")


async def test_repo_migrations_from_empty_database_and_ledger_roundtrip(
    container: LedgerContainer,
) -> None:
    if not container.db.is_sqlite:
        # On PostgreSQL 16: drop every table & trigger function so `services/ledger/migrations/`
        # builds the entire production schema from scratch with ZERO `Base.metadata.create_all`!
        async with container.db.engine.begin() as conn:
            await conn.run_sync(Base.metadata.drop_all)
            await conn.exec_driver_sql("DROP FUNCTION IF EXISTS prevent_ledger_mutation() CASCADE")
            await conn.exec_driver_sql(
                "DROP FUNCTION IF EXISTS prevent_invoice_financial_mutation() CASCADE"
            )
            await conn.exec_driver_sql(
                "DROP FUNCTION IF EXISTS enforce_journal_entry_balanced() CASCADE"
            )

        run_rep = await container.db.run_migrations()
        assert [a.version for a in run_rep.applied_now] == [
            "001",
            "002",
            "003",
            "004",
            "005",
            "006",
        ]
        assert run_rep.skipped == []

        # Second call is idempotent
        repeat_rep = await container.db.run_migrations()
        assert repeat_rep.applied_now == []
        assert repeat_rep.already_applied == ["001", "002", "003", "004", "005", "006"]

        # Full ledger + checkpoint + reconciliation roundtrip on migration-bootstrapped Postgres 16
        await container.ledger.bootstrap_system_accounts()
        await container.pricing.bootstrap_default_catalog()
        await container.ledger.create_organization(org_id="org_mig_pg", name="Migration PG Org")
        await container.credits.grant_credits(
            org_id="org_mig_pg",
            amount_nanos=usd_to_nanos("25.00"),
            grant_type="PREPAID",
            idempotency_key="mig_pg_grant_1",
        )
        await container.metering.ingest_usage(
            org_id="org_mig_pg",
            idempotency_key="mig_pg_usage_1",
            request_id="req_mig_pg_1",
            model="gpt-4.1",
            provider="openai",
            input_tokens=500,
            output_tokens=125,
        )
        await container.ledger.create_checkpoints(org_id="org_mig_pg")
        recon = await container.reconciliation.run_reconciliation()
        assert recon.run.status == "CLEAN"
        assert recon.details["checkpoint_drift_nanos"] == 0
    else:
        # On SQLite WAL: 001 & 006 are PostgreSQL-only skipped; 002..005 apply cleanly & idempotently
        run_rep = await container.db.run_migrations()
        assert [a.version for a in run_rep.applied_now] == ["002", "003", "004", "005"]
        assert run_rep.skipped == ["001", "006"]

        repeat_rep = await container.db.run_migrations()
        assert repeat_rep.applied_now == []
        assert repeat_rep.already_applied == ["002", "003", "004", "005"]
        assert repeat_rep.skipped == ["001", "006"]


async def test_partition_ddl_math_and_postgresql_declarative_monthly_partitioning(
    container: LedgerContainer,
) -> None:
    # 1. Pure monthly range math, year wraparound, bound parsing, & SQL identifier validation
    ref = datetime(2026, 11, 15, 10, 30, tzinfo=UTC)
    ranges = iter_month_ranges(ref, months_back=1, months_ahead=2)
    assert [(r.year, r.month, r.suffix) for r in ranges] == [
        (2026, 10, "y2026m10"),
        (2026, 11, "y2026m11"),
        (2026, 12, "y2026m12"),
        (2027, 1, "y2027m01"),
    ]
    assert MonthRange(2026, 12).end_utc == datetime(2027, 1, 1, 0, 0, tzinfo=UTC)
    assert MonthRange(2026, 12).partition_name("ledger_lines") == "ledger_lines_y2026m12"

    assert parse_partition_bound("DEFAULT") == (True, None, None)
    is_def, b_start, b_end = parse_partition_bound(
        "FOR VALUES FROM ('2026-06-01 00:00:00+00') TO ('2026-07-01 00:00:00+00')"
    )
    assert is_def is False
    assert b_start == datetime(2026, 6, 1, tzinfo=UTC)
    assert b_end == datetime(2026, 7, 1, tzinfo=UTC)

    with pytest.raises(InvalidRequestError):
        validate_pg_identifier("ledger_lines; DROP TABLE organizations;")

    ll_ddl = build_partitioned_table_ddl("ledger_lines")
    assert any("PARTITION BY RANGE (created_at)" in s for s in ll_ddl)
    assert any("PRIMARY KEY (id, created_at)" in s for s in ll_ddl)
    assert any("CREATE CONSTRAINT TRIGGER trg_ledger_lines_balanced" in s for s in ll_ddl)

    ue_ddl = build_partitioned_table_ddl("usage_events")
    assert any("PARTITION BY RANGE (event_timestamp)" in s for s in ue_ddl)
    assert any("PRIMARY KEY (id, event_timestamp)" in s for s in ue_ddl)

    month_ddl = build_monthly_partition_ddl("ledger_lines", MonthRange(2026, 6))
    assert any("PARTITION OF ledger_lines" in s for s in month_ddl)
    assert any("trg_ledger_lines_balanced" in s for s in month_ddl)
    assert (
        build_detach_partition_ddl("ledger_lines", "ledger_lines_y2026m06", concurrently=True)
        == "ALTER TABLE ledger_lines DETACH PARTITION ledger_lines_y2026m06 CONCURRENTLY"
    )

    pm = PartitionManager(container.db)

    # Dry-run works identically on both SQLite WAL and PostgreSQL 16
    dry_res = await pm.ensure_monthly_partitions(
        "ledger_lines",
        reference_time=datetime(2026, 6, 15, tzinfo=UTC),
        months_back=0,
        months_ahead=2,
        dry_run=True,
    )
    assert dry_res.dry_run is True
    assert dry_res.created == [
        "ledger_lines_y2026m06",
        "ledger_lines_y2026m07",
        "ledger_lines_y2026m08",
    ]
    assert len(dry_res.planned_ddl) >= 3

    if container.db.is_sqlite:
        assert await pm.is_table_partitioned("ledger_lines") is False
        assert await pm.list_partitions("ledger_lines") == []
        with pytest.raises(InvalidRequestError):
            await pm.ensure_monthly_partitions("ledger_lines", dry_run=False)
        return

    # 2. Live PostgreSQL 16 declarative monthly partitioning proof in isolated schema `tl_part_test`
    test_schema = "tl_part_test"
    ref_mid = datetime(2026, 6, 15, 12, 0, tzinfo=UTC)
    try:
        async with container.db.engine.begin() as conn:
            await conn.exec_driver_sql(f"DROP SCHEMA IF EXISTS {test_schema} CASCADE")

        boot = await pm.bootstrap_partitioned_tables(
            tables=("ledger_lines", "usage_events"),
            schema=test_schema,
            include_foreign_keys=False,
            reference_time=ref_mid,
            months_back=1,
            months_ahead=2,
        )
        assert "ledger_lines_default" in boot["ledger_lines"]
        assert "ledger_lines_y2026m05" in boot["ledger_lines"]
        assert "usage_events_y2026m06" in boot["usage_events"]

        assert await pm.is_table_partitioned("ledger_lines", schema=test_schema) is True
        assert await pm.is_table_partitioned("usage_events", schema=test_schema) is True

        # Ensure rolling horizon extends cleanly (+2 additional months) and records maintenance audit
        ens = await pm.ensure_monthly_partitions(
            "ledger_lines",
            reference_time=ref_mid,
            months_back=1,
            months_ahead=4,
            schema=test_schema,
        )
        assert ens.created == ["ledger_lines_y2026m09", "ledger_lines_y2026m10"]
        assert "ledger_lines_y2026m05" in ens.existing
        assert "ledger_lines_y2026m08" in ens.existing

        # Insert balanced 2-line journal entries in May 2026 and June 2026
        async with container.db.session_factory() as session, session.begin():
            await session.execute(
                text(
                    f"""
                    INSERT INTO {test_schema}.ledger_lines
                        (journal_entry_id, account_id, side, amount_nanos, created_at)
                    VALUES
                        ('je_may_1', 'org:acme:prepaid_credits', 'DEBIT', 5000000, '2026-05-15T12:00:00Z'),
                        ('je_may_1', 'sys:usage_revenue:00', 'CREDIT', 5000000, '2026-05-15T12:00:00Z'),
                        ('je_jun_1', 'org:acme:prepaid_credits', 'DEBIT', 7000000, '2026-06-15T12:00:00Z'),
                        ('je_jun_1', 'sys:usage_revenue:00', 'CREDIT', 7000000, '2026-06-15T12:00:00Z')
                    """
                )
            )
            await session.execute(
                text(
                    f"""
                    INSERT INTO {test_schema}.usage_events
                        (id, idempotency_key, payload_hash, org_id, request_id, model,
                         pricing_version_id, computed_cost_nanos, upstream_cogs_nanos,
                         gross_margin_nanos, event_timestamp)
                    VALUES
                        ('ue_may', 'idem_may', 'hash1', 'org_acme', 'req1', 'gpt-4.1',
                         'pv1', 5000000, 3000000, 2000000, '2026-05-15T12:00:00Z'),
                        ('ue_jun', 'idem_jun', 'hash2', 'org_acme', 'req2', 'gpt-4.1',
                         'pv1', 7000000, 4000000, 3000000, '2026-06-15T12:00:00Z')
                    """
                )
            )

        # Verify physical routing into distinct monthly child partitions + EXPLAIN partition pruning!
        async with container.db.session_factory() as session:
            may_ll = int(
                (
                    await session.execute(
                        text(f"SELECT COUNT(*) FROM {test_schema}.ledger_lines_y2026m05")
                    )
                ).scalar_one()
            )
            jun_ll = int(
                (
                    await session.execute(
                        text(f"SELECT COUNT(*) FROM {test_schema}.ledger_lines_y2026m06")
                    )
                ).scalar_one()
            )
            assert may_ll == 2
            assert jun_ll == 2

            explain_ll = (
                await session.execute(
                    text(
                        f"EXPLAIN (FORMAT JSON) SELECT * FROM {test_schema}.ledger_lines "
                        "WHERE created_at >= TIMESTAMPTZ '2026-06-01T00:00:00Z' "
                        "AND created_at < TIMESTAMPTZ '2026-07-01T00:00:00Z'"
                    )
                )
            ).scalar_one()
            explain_ll_str = json.dumps(explain_ll)
            assert "ledger_lines_y2026m06" in explain_ll_str
            assert "ledger_lines_y2026m05" not in explain_ll_str
            assert "ledger_lines_default" not in explain_ll_str

            explain_ue = (
                await session.execute(
                    text(
                        f"EXPLAIN (FORMAT JSON) SELECT * FROM {test_schema}.usage_events "
                        "WHERE event_timestamp >= TIMESTAMPTZ '2026-06-01T00:00:00Z' "
                        "AND event_timestamp < TIMESTAMPTZ '2026-07-01T00:00:00Z'"
                    )
                )
            ).scalar_one()
            explain_ue_str = json.dumps(explain_ue)
            assert "usage_events_y2026m06" in explain_ue_str
            assert "usage_events_y2026m05" not in explain_ue_str

        # Verify append-only trigger inheritance on child partitions (UPDATE & DELETE blocked)
        with pytest.raises(DBAPIError):
            async with container.db.session_factory() as session:
                await session.execute(
                    text(
                        f"UPDATE {test_schema}.ledger_lines SET amount_nanos = 1 "
                        "WHERE journal_entry_id = 'je_jun_1'"
                    )
                )
                await session.commit()

        with pytest.raises(DBAPIError):
            async with container.db.session_factory() as session:
                await session.execute(
                    text(
                        f"DELETE FROM {test_schema}.ledger_lines WHERE journal_entry_id = 'je_jun_1'"
                    )
                )
                await session.commit()

        # Verify deferred balanced-journal constraint trigger installed on leaf child partition
        with pytest.raises(DBAPIError):
            async with container.db.session_factory() as session:
                await session.execute(
                    text(
                        f"""
                        INSERT INTO {test_schema}.ledger_lines
                            (journal_entry_id, account_id, side, amount_nanos, created_at)
                        VALUES
                            ('je_unbalanced', 'org:acme:prepaid_credits', 'DEBIT', 999, '2026-06-20T00:00:00Z')
                        """
                    )
                )
                await session.commit()

        # Verify Day 12 checkpoint safety guard on `detach_partitions_before`!
        async with container.db.session_factory() as session, session.begin():
            await session.execute(
                text(
                    f"""
                    CREATE TABLE {test_schema}.account_balance_checkpoints (
                        id BIGSERIAL PRIMARY KEY,
                        account_id TEXT NOT NULL,
                        cutoff_at TIMESTAMPTZ NOT NULL,
                        watermark_line_id BIGINT NOT NULL,
                        is_pure_id_prefix BOOLEAN NOT NULL DEFAULT TRUE
                    )
                    """
                )
            )

        # Without checkpoints covering May 2026 accounts, detach MUST refuse with PartitionSafetyError
        with pytest.raises(PartitionSafetyError):
            await pm.detach_partitions_before(
                "ledger_lines",
                cutoff_before=datetime(2026, 6, 1, tzinfo=UTC),
                schema=test_schema,
                require_checkpoint_coverage=True,
            )

        # Insert pure-prefix checkpoints covering all accounts in May 2026 partition
        async with container.db.session_factory() as session, session.begin():
            max_may_id = int(
                (
                    await session.execute(
                        text(f"SELECT MAX(id) FROM {test_schema}.ledger_lines_y2026m05")
                    )
                ).scalar_one()
            )
            await session.execute(
                text(
                    f"""
                    INSERT INTO {test_schema}.account_balance_checkpoints
                        (account_id, cutoff_at, watermark_line_id, is_pure_id_prefix)
                    VALUES
                        ('org:acme:prepaid_credits', '2026-06-01T00:00:00Z', :wm, TRUE),
                        ('sys:usage_revenue:00', '2026-06-01T00:00:00Z', :wm, TRUE)
                    """
                ),
                {"wm": max_may_id},
            )

        # Now detaching May 2026 succeeds cleanly while preserving detached table for archival!
        det_ll = await pm.detach_partitions_before(
            "ledger_lines",
            cutoff_before=datetime(2026, 6, 1, tzinfo=UTC),
            schema=test_schema,
            require_checkpoint_coverage=True,
        )
        assert det_ll.detached == ["ledger_lines_y2026m05"]
        remaining_ll = {
            p.partition_name for p in await pm.list_partitions("ledger_lines", schema=test_schema)
        }
        assert "ledger_lines_y2026m05" not in remaining_ll
        assert "ledger_lines_y2026m06" in remaining_ll

        # PostgreSQL forbids `DETACH PARTITION CONCURRENTLY` while a DEFAULT partition exists
        with pytest.raises(InvalidRequestError, match="DEFAULT partition"):
            await pm.detach_partitions_before(
                "usage_events",
                cutoff_before=datetime(2026, 6, 1, tzinfo=UTC),
                schema=test_schema,
                concurrently=True,
            )

        # Detaching the DEFAULT partition enables live `DETACH PARTITION CONCURRENTLY` (AUTOCOMMIT)
        async with container.db.engine.begin() as conn:
            await conn.exec_driver_sql(
                f"ALTER TABLE {test_schema}.usage_events "
                f"DETACH PARTITION {test_schema}.usage_events_default"
            )
        det_ue = await pm.detach_partitions_before(
            "usage_events",
            cutoff_before=datetime(2026, 6, 1, tzinfo=UTC),
            schema=test_schema,
            concurrently=True,
        )
        assert det_ue.detached == ["usage_events_y2026m05"]
        async with container.db.session_factory() as session:
            archived_ll_cnt = int(
                (
                    await session.execute(
                        text(f"SELECT COUNT(*) FROM {test_schema}.ledger_lines_y2026m05")
                    )
                ).scalar_one()
            )
            assert archived_ll_cnt == 2
    finally:
        async with container.db.engine.begin() as conn:
            await conn.exec_driver_sql(f"DROP SCHEMA IF EXISTS {test_schema} CASCADE")


async def test_admin_schema_migrations_and_storage_partitions_api_and_rbac(
    api_client: httpx.AsyncClient,
) -> None:
    admin_sdk = TokenLedgerClient(http_client=api_client)
    await admin_sdk.create_org(org_id="org_admin_ops", name="Admin Ops Org")

    # 1. Inspect & apply migrations via REST API / Python SDK
    status_before = await admin_sdk.get_schema_migrations()
    assert status_before["dialect"] == "sqlite"
    assert status_before["pending_count"] == 4
    assert status_before["skipped_count"] == 2

    applied = await admin_sdk.apply_schema_migrations()
    assert applied["applied_now_count"] == 4
    assert [a["version"] for a in applied["applied_now"]] == ["002", "003", "004", "005"]

    status_after = await admin_sdk.get_schema_migrations()
    assert status_after["applied_count"] == 4
    assert status_after["pending_count"] == 0
    assert status_after["checksum_mismatches"] == []

    # 2. Inspect storage partition status & dry-run monthly DDL generation
    parts = await admin_sdk.list_storage_partitions()
    assert parts["dialect"] == "sqlite"
    assert [t["table_name"] for t in parts["tables"]] == ["ledger_lines", "usage_events"]

    ens_dry = await admin_sdk.ensure_storage_partitions(
        table_name="ledger_lines",
        reference_time="2026-09-10T00:00:00Z",
        months_back=0,
        months_ahead=2,
        dry_run=True,
    )
    assert ens_dry["dry_run"] is True
    assert ens_dry["created"] == [
        "ledger_lines_y2026m09",
        "ledger_lines_y2026m10",
        "ledger_lines_y2026m11",
    ]
    assert len(ens_dry["planned_ddl"]) >= 3

    # 3. Tenant-scoped API keys must be rejected with 403 on all /v1/admin/* endpoints
    issued = await admin_sdk.create_api_key(
        name="Tenant Reader",
        org_id="org_admin_ops",
        scopes=["org:read"],
    )
    tenant_headers = {"X-API-Key": issued["api_key"]}
    for method, path, body in (
        ("GET", "/v1/admin/schema/migrations", None),
        ("POST", "/v1/admin/schema/migrations/apply", {}),
        ("GET", "/v1/admin/storage/partitions", None),
        (
            "POST",
            "/v1/admin/storage/partitions/ensure",
            {"table_name": "ledger_lines", "dry_run": True},
        ),
    ):
        resp = await api_client.request(method, path, json=body, headers=tenant_headers)
        assert resp.status_code == 403
        assert resp.json()["error"] == "insufficient_scope"
