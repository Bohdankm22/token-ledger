"""Dual-driver async database engine: PostgreSQL (asyncpg) in production + SQLite WAL locally.

Concurrency design:
- On PostgreSQL: uses row-level `SELECT ... FOR UPDATE` ordered deterministically by account_id
  inside ACID transactions to prevent deadlocks and lost updates across multiple API replicas.
- On SQLite (local/in-process mode): mirrors the exact same deterministic account_id lock order
  using an in-process async lock manager plus SQLite WAL + busy_timeout so 500-concurrency
  chaos tests run deterministically with zero external dependencies.
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Iterable
from contextlib import asynccontextmanager

from sqlalchemy import event, text
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)

from token_ledger.models import Base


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


class Database:
    def __init__(self, database_url: str) -> None:
        self.database_url = database_url
        self.is_sqlite = database_url.startswith("sqlite")
        if self.is_sqlite:
            self.engine: AsyncEngine = create_async_engine(
                database_url,
                echo=False,
                pool_pre_ping=True,
                connect_args={"timeout": 30},
            )
        else:
            self.engine = create_async_engine(
                database_url,
                echo=False,
                pool_pre_ping=True,
                pool_size=20,
                max_overflow=30,
                pool_timeout=60,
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

    async def init_schema(self) -> None:
        async with self.engine.begin() as conn:
            await conn.run_sync(Base.metadata.create_all)

    async def reset_schema(self) -> None:
        async with self.engine.begin() as conn:
            await conn.run_sync(Base.metadata.drop_all)
            await conn.run_sync(Base.metadata.create_all)

    async def dispose(self) -> None:
        await self.engine.dispose()

    @asynccontextmanager
    async def transaction(self, lock_keys: Iterable[str] = ()) -> AsyncIterator[AsyncSession]:
        """Execute a serialized, deadlock-free ACID transaction.

        On PostgreSQL, transaction-scoped advisory locks (`pg_advisory_xact_lock`) are acquired
        in sorted key order before row mutations (plus `SELECT ... FOR UPDATE` on ledger accounts),
        eliminating deadlocks and duplicate-insert races across multiple API replicas.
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
                for key in sorted_keys:
                    await session.execute(
                        text("SELECT pg_advisory_xact_lock(hashtextextended(:k, 0))"),
                        {"k": key},
                    )
                yield session
