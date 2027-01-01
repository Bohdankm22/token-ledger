"""Dual-driver async database engine: PostgreSQL (asyncpg) in production + SQLite WAL locally.

Concurrency & integrity design:
- On PostgreSQL: batches sorted transaction-scoped advisory locks into a single round-trip
  (`unnest(...) WITH ORDINALITY ORDER BY ord`) + row-level `SELECT ... FOR UPDATE` + DB-enforced
  append-only & deferred double-entry balance triggers.
- On SQLite (local/in-process mode): mirrors deterministic lock ordering via an in-process async
  lock manager + SQLite WAL + append-only triggers so 500-concurrency chaos tests run
  deterministically with zero external dependencies.
- Snapshot reads (`read_snapshot()`): uses `REPEATABLE READ READ ONLY` on PostgreSQL and write-lock
  isolation on SQLite so live reconciliation never sees cross-query `READ COMMITTED` skew.
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Iterable
from contextlib import asynccontextmanager
from pathlib import Path
from typing import TYPE_CHECKING
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

from sqlalchemy import Text, bindparam, event, text
from sqlalchemy.dialects.postgresql import ARRAY as PG_ARRAY
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)

from token_ledger.models import Base

if TYPE_CHECKING:
    from token_ledger.migrations import MigrationRunReport, MigrationStatusReport

_SQLITE_TRIGGERS = (
    """
    CREATE TRIGGER IF NOT EXISTS trg_journal_entries_no_update
    BEFORE UPDATE ON journal_entries
    BEGIN
        SELECT RAISE(ABORT, 'journal_entries is append-only; UPDATE is prohibited');
    END;
    """,
    """
    CREATE TRIGGER IF NOT EXISTS trg_journal_entries_no_delete
    BEFORE DELETE ON journal_entries
    BEGIN
        SELECT RAISE(ABORT, 'journal_entries is append-only; DELETE is prohibited');
    END;
    """,
    """
    CREATE TRIGGER IF NOT EXISTS trg_ledger_lines_no_update
    BEFORE UPDATE ON ledger_lines
    BEGIN
        SELECT RAISE(ABORT, 'ledger_lines is append-only; UPDATE is prohibited');
    END;
    """,
    """
    CREATE TRIGGER IF NOT EXISTS trg_ledger_lines_no_delete
    BEFORE DELETE ON ledger_lines
    BEGIN
        SELECT RAISE(ABORT, 'ledger_lines is append-only; DELETE is prohibited');
    END;
    """,
    """
    CREATE TRIGGER IF NOT EXISTS trg_checkpoints_no_update
    BEFORE UPDATE ON account_balance_checkpoints
    BEGIN
        SELECT RAISE(ABORT, 'account_balance_checkpoints is append-only; UPDATE is prohibited');
    END;
    """,
    """
    CREATE TRIGGER IF NOT EXISTS trg_checkpoints_no_delete
    BEFORE DELETE ON account_balance_checkpoints
    BEGIN
        SELECT RAISE(ABORT, 'account_balance_checkpoints is append-only; DELETE is prohibited');
    END;
    """,
    """
    CREATE TRIGGER IF NOT EXISTS trg_invoice_lines_no_update
    BEFORE UPDATE ON invoice_line_items
    BEGIN
        SELECT RAISE(ABORT, 'invoice_line_items is append-only; UPDATE is prohibited');
    END;
    """,
    """
    CREATE TRIGGER IF NOT EXISTS trg_invoice_lines_no_delete
    BEFORE DELETE ON invoice_line_items
    BEGIN
        SELECT RAISE(ABORT, 'invoice_line_items is append-only; DELETE is prohibited');
    END;
    """,
    """
    CREATE TRIGGER IF NOT EXISTS trg_billing_invoices_no_delete
    BEFORE DELETE ON billing_invoices
    BEGIN
        SELECT RAISE(ABORT, 'billing_invoices cannot be deleted; void instead');
    END;
    """,
    """
    CREATE TRIGGER IF NOT EXISTS trg_billing_invoices_immutable_amounts
    BEFORE UPDATE ON billing_invoices
    WHEN OLD.org_id != NEW.org_id
      OR OLD.period_start != NEW.period_start
      OR OLD.period_end != NEW.period_end
      OR OLD.total_usage_nanos != NEW.total_usage_nanos
      OR OLD.tax_rate_bps != NEW.tax_rate_bps
      OR OLD.tax_nanos != NEW.tax_nanos
      OR OLD.closing_ar_nanos != NEW.closing_ar_nanos
      OR OLD.amount_due_nanos != NEW.amount_due_nanos
      OR OLD.amount_due_cents != NEW.amount_due_cents
    BEGIN
        SELECT RAISE(ABORT, 'billing_invoices financial fields are immutable after finalization');
    END;
    """,
    """
    CREATE TRIGGER IF NOT EXISTS trg_credit_memos_no_update
    BEFORE UPDATE ON credit_memos
    BEGIN
        SELECT RAISE(ABORT, 'credit_memos is append-only; UPDATE is prohibited');
    END;
    """,
    """
    CREATE TRIGGER IF NOT EXISTS trg_credit_memos_no_delete
    BEFORE DELETE ON credit_memos
    BEGIN
        SELECT RAISE(ABORT, 'credit_memos is append-only; DELETE is prohibited');
    END;
    """,
)

_POSTGRES_TRIGGER_STATEMENTS = (
    """
    CREATE OR REPLACE FUNCTION prevent_ledger_mutation()
    RETURNS TRIGGER AS $$
    BEGIN
        RAISE EXCEPTION '% is append-only; % is prohibited', TG_TABLE_NAME, TG_OP;
    END;
    $$ LANGUAGE plpgsql;
    """,
    "DROP TRIGGER IF EXISTS trg_journal_entries_append_only ON journal_entries;",
    """
    CREATE TRIGGER trg_journal_entries_append_only
    BEFORE UPDATE OR DELETE ON journal_entries
    FOR EACH ROW EXECUTE FUNCTION prevent_ledger_mutation();
    """,
    "DROP TRIGGER IF EXISTS trg_ledger_lines_append_only ON ledger_lines;",
    """
    CREATE TRIGGER trg_ledger_lines_append_only
    BEFORE UPDATE OR DELETE ON ledger_lines
    FOR EACH ROW EXECUTE FUNCTION prevent_ledger_mutation();
    """,
    "DROP TRIGGER IF EXISTS trg_checkpoints_append_only ON account_balance_checkpoints;",
    """
    CREATE TRIGGER trg_checkpoints_append_only
    BEFORE UPDATE OR DELETE ON account_balance_checkpoints
    FOR EACH ROW EXECUTE FUNCTION prevent_ledger_mutation();
    """,
    "DROP TRIGGER IF EXISTS trg_invoice_lines_append_only ON invoice_line_items;",
    """
    CREATE TRIGGER trg_invoice_lines_append_only
    BEFORE UPDATE OR DELETE ON invoice_line_items
    FOR EACH ROW EXECUTE FUNCTION prevent_ledger_mutation();
    """,
    "DROP TRIGGER IF EXISTS trg_billing_invoices_no_delete ON billing_invoices;",
    """
    CREATE TRIGGER trg_billing_invoices_no_delete
    BEFORE DELETE ON billing_invoices
    FOR EACH ROW EXECUTE FUNCTION prevent_ledger_mutation();
    """,
    """
    CREATE OR REPLACE FUNCTION prevent_invoice_financial_mutation()
    RETURNS TRIGGER AS $$
    BEGIN
        IF OLD.org_id IS DISTINCT FROM NEW.org_id
            OR OLD.period_start IS DISTINCT FROM NEW.period_start
            OR OLD.period_end IS DISTINCT FROM NEW.period_end
            OR OLD.total_usage_nanos IS DISTINCT FROM NEW.total_usage_nanos
            OR OLD.tax_rate_bps IS DISTINCT FROM NEW.tax_rate_bps
            OR OLD.tax_nanos IS DISTINCT FROM NEW.tax_nanos
            OR OLD.closing_ar_nanos IS DISTINCT FROM NEW.closing_ar_nanos
            OR OLD.amount_due_nanos IS DISTINCT FROM NEW.amount_due_nanos
            OR OLD.amount_due_cents IS DISTINCT FROM NEW.amount_due_cents THEN
            RAISE EXCEPTION 'billing_invoices financial fields are immutable after finalization';
        END IF;
        RETURN NEW;
    END;
    $$ LANGUAGE plpgsql;
    """,
    "DROP TRIGGER IF EXISTS trg_billing_invoices_immutable_amounts ON billing_invoices;",
    """
    CREATE TRIGGER trg_billing_invoices_immutable_amounts
    BEFORE UPDATE ON billing_invoices
    FOR EACH ROW EXECUTE FUNCTION prevent_invoice_financial_mutation();
    """,
    "DROP TRIGGER IF EXISTS trg_credit_memos_append_only ON credit_memos;",
    """
    CREATE TRIGGER trg_credit_memos_append_only
    BEFORE UPDATE OR DELETE ON credit_memos
    FOR EACH ROW EXECUTE FUNCTION prevent_ledger_mutation();
    """,
    """
    CREATE OR REPLACE FUNCTION enforce_journal_entry_balanced()
    RETURNS TRIGGER AS $$
    DECLARE
        v_count INTEGER;
        v_net BIGINT;
    BEGIN
        SELECT
            COUNT(*),
            COALESCE(SUM(CASE WHEN side = 'DEBIT' THEN amount_nanos ELSE -amount_nanos END), 0)
        INTO v_count, v_net
        FROM ledger_lines
        WHERE journal_entry_id = NEW.journal_entry_id;

        IF v_count < 2 OR v_net <> 0 THEN
            RAISE EXCEPTION 'Journal entry % unbalanced at commit (lines=%, net_nanos=%)',
                NEW.journal_entry_id, v_count, v_net;
        END IF;
        RETURN NULL;
    END;
    $$ LANGUAGE plpgsql;
    """,
    "DROP TRIGGER IF EXISTS trg_ledger_lines_balanced ON ledger_lines;",
    """
    CREATE CONSTRAINT TRIGGER trg_ledger_lines_balanced
    AFTER INSERT ON ledger_lines
    DEFERRABLE INITIALLY DEFERRED
    FOR EACH ROW EXECUTE FUNCTION enforce_journal_entry_balanced();
    """,
)

_PG_BATCH_LOCK_STMT = text(
    "SELECT pg_advisory_xact_lock(hashtextextended(s.k, 0)) "
    "FROM (SELECT k FROM unnest(:keys) WITH ORDINALITY AS t(k, ord) ORDER BY ord) AS s"
).bindparams(bindparam("keys", type_=PG_ARRAY(Text)))


class AccountLockManager:
    """Deterministic lock-ordering manager for SQLite mode (mirrors Postgres SELECT FOR UPDATE)."""

    def __init__(self) -> None:
        self._locks: dict[str, asyncio.Lock] = {}
        self._meta_lock = asyncio.Lock()

    async def _get_lock(self, key: str) -> asyncio.Lock:
        async with self._meta_lock:
            lock = self._locks.get(key)
            if lock is None:
                lock = asyncio.Lock()
                self._locks[key] = lock
            return lock

    @asynccontextmanager
    async def acquire_sorted(self, keys: Iterable[str]) -> AsyncIterator[None]:
        sorted_keys = sorted(set(keys))
        acquired: list[asyncio.Lock] = []
        try:
            for key in sorted_keys:
                lock = await self._get_lock(key)
                await lock.acquire()
                acquired.append(lock)
            yield
        finally:
            for lock in reversed(acquired):
                lock.release()


def normalize_database_url(raw_url: str) -> tuple[str, dict[str, object]]:
    """Normalize cloud-provider database URLs (`postgres://`, `?sslmode=...`, `sqlite:///`)
    into async SQLAlchemy DSNs + driver `connect_args` for deploy-anywhere portability.

    Handles standard DSNs injected by Render, Railway, Neon, Supabase, Fly.io, Heroku,
    AWS RDS, GCP Cloud SQL, Azure Database for PostgreSQL, Kubernetes Secrets, and SQLite.
    """
    url = raw_url.strip()
    if url.startswith("postgres://"):
        url = "postgresql+asyncpg://" + url[len("postgres://") :]
    elif url.startswith("postgresql://"):
        url = "postgresql+asyncpg://" + url[len("postgresql://") :]
    elif url.startswith("postgresql+psycopg2://"):
        url = "postgresql+asyncpg://" + url[len("postgresql+psycopg2://") :]
    elif url.startswith("postgresql+psycopg://"):
        url = "postgresql+asyncpg://" + url[len("postgresql+psycopg://") :]
    elif url.startswith("sqlite://") and not url.startswith("sqlite+aiosqlite://"):
        url = "sqlite+aiosqlite://" + url[len("sqlite://") :]

    connect_args: dict[str, object] = {}
    if url.startswith("postgresql+asyncpg://"):
        parts = urlsplit(url)
        if parts.query:
            kept_params: list[tuple[str, str]] = []
            for key, val in parse_qsl(parts.query, keep_blank_values=True):
                k_lower = key.lower()
                if k_lower == "sslmode":
                    v_lower = val.lower()
                    if v_lower == "disable":
                        connect_args["ssl"] = False
                    elif v_lower in ("allow", "prefer", "require", "verify-ca", "verify-full"):
                        connect_args["ssl"] = v_lower
                elif k_lower == "channel_binding":
                    # Neon appends channel_binding=require which libpq uses but asyncpg rejects
                    continue
                else:
                    kept_params.append((key, val))
            url = urlunsplit(
                (
                    parts.scheme,
                    parts.netloc,
                    parts.path,
                    urlencode(kept_params),
                    parts.fragment,
                )
            )
    return url, connect_args


class Database:
    def __init__(
        self,
        database_url: str,
        *,
        pool_size: int = 20,
        max_overflow: int = 30,
    ) -> None:
        normalized_url, extra_connect_args = normalize_database_url(database_url)
        self.database_url = normalized_url
        self.is_sqlite = normalized_url.startswith("sqlite")
        if self.is_sqlite:
            self.engine: AsyncEngine = create_async_engine(
                normalized_url,
                echo=False,
                pool_pre_ping=True,
                connect_args={"timeout": 30, **extra_connect_args},
            )
        else:
            self.engine = create_async_engine(
                normalized_url,
                echo=False,
                pool_pre_ping=True,
                pool_size=pool_size,
                max_overflow=max_overflow,
                pool_timeout=60,
                connect_args=extra_connect_args,
            )
        if self.is_sqlite:

            @event.listens_for(self.engine.sync_engine, "connect")
            def _set_sqlite_pragmas(dbapi_conn, _conn_record):  # type: ignore[no-untyped-def]
                cursor = dbapi_conn.cursor()
                cursor.execute("PRAGMA journal_mode=WAL;")
                cursor.execute("PRAGMA foreign_keys=ON;")
                cursor.execute("PRAGMA busy_timeout=30000;")
                cursor.close()

        self.session_factory = async_sessionmaker(
            self.engine,
            class_=AsyncSession,
            expire_on_commit=False,
        )
        self.lock_manager = AccountLockManager()
        self._sqlite_write_lock = asyncio.Lock()

    async def _install_triggers(self, conn) -> None:  # type: ignore[no-untyped-def]
        stmts = _SQLITE_TRIGGERS if self.is_sqlite else _POSTGRES_TRIGGER_STATEMENTS
        for sql in stmts:
            await conn.execute(text(sql))

    async def init_schema(self) -> None:
        async with self.engine.begin() as conn:
            await conn.run_sync(Base.metadata.create_all)
            await self._install_triggers(conn)

    async def reset_schema(self) -> None:
        async with self.engine.begin() as conn:
            await conn.run_sync(Base.metadata.drop_all)
            await conn.run_sync(Base.metadata.create_all)
            await self._install_triggers(conn)

    async def run_migrations(
        self,
        *,
        migrations_dir: Path | str | None = None,
        target_version: str | None = None,
    ) -> MigrationRunReport:
        """Apply pending versioned SQL migrations tracked in `schema_migrations`."""
        from token_ledger.migrations import MigrationRunner

        runner = MigrationRunner(self, migrations_dir=migrations_dir)
        return await runner.apply_migrations(target_version=target_version)

    async def get_migration_status(
        self,
        *,
        migrations_dir: Path | str | None = None,
    ) -> MigrationStatusReport:
        """Inspect applied, pending, skipped, and mismatched schema migrations."""
        from token_ledger.migrations import MigrationRunner

        runner = MigrationRunner(self, migrations_dir=migrations_dir)
        return await runner.get_status()

    async def ping(self) -> bool:
        """Execute a lightweight `SELECT 1` connectivity check for `/ready` probes."""
        try:
            async with self.engine.connect() as conn:
                await conn.execute(text("SELECT 1"))
            return True
        except Exception:  # noqa: BLE001
            return False

    async def dispose(self) -> None:
        await self.engine.dispose()

    @asynccontextmanager
    async def transaction(self, lock_keys: Iterable[str] = ()) -> AsyncIterator[AsyncSession]:
        """Execute a serialized, deadlock-free ACID transaction.

        On PostgreSQL, transaction-scoped advisory locks (`pg_advisory_xact_lock`) are acquired
        in deterministic sorted order in a single round-trip before row mutations (plus
        `SELECT ... FOR UPDATE` on ledger accounts), eliminating deadlocks and duplicate races.
        On SQLite, the per-database write lock + sorted key locks provide identical linearizability.
        """
        if self.is_sqlite:
            async with (
                self._sqlite_write_lock,
                self.lock_manager.acquire_sorted(lock_keys),
                self.session_factory() as session,
                session.begin(),
            ):
                yield session
        else:
            sorted_keys = sorted(set(lock_keys))
            async with self.session_factory() as session, session.begin():
                if sorted_keys:
                    await session.execute(_PG_BATCH_LOCK_STMT, {"keys": sorted_keys})
                yield session

    @asynccontextmanager
    async def read_snapshot(self) -> AsyncIterator[AsyncSession]:
        """Execute multi-query reads under a single consistent point-in-time snapshot.

        Prevents `READ COMMITTED` phantom discrepancies during live reconciliation.
        """
        if self.is_sqlite:
            async with (
                self._sqlite_write_lock,
                self.session_factory() as session,
                session.begin(),
            ):
                yield session
        else:
            async with self.session_factory() as session, session.begin():
                await session.execute(
                    text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
                )
                yield session
