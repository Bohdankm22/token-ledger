"""Versioned forward SQL schema migration engine with SHA-256 tamper/drift detection.

Design guarantees:
- Ordered discovery of `<version>_<name>.sql` files with strict numeric/lexical ordering.
- PostgreSQL-aware SQL statement splitter handling `--` comments, nested `/* ... */` comments,
  `'...'` strings, `"..."` identifiers, and PostgreSQL `$tag$...$tag$` dollar-quoted bodies
  (such as PL/pgSQL trigger functions) so each statement executes cleanly via `exec_driver_sql`.
- Checksum verification (`SHA-256`) rejects silently edited already-applied migration files
  (`MigrationChecksumMismatchError`, HTTP 409) before executing any pending migration.
- Dialect directives (`-- @dialect: postgresql | sqlite | any`) allow PostgreSQL-only DDL files
  (e.g., `BIGSERIAL` / `plpgsql` / `fillfactor`) to coexist cleanly with cross-dialect migrations.
- Each pending migration executes inside an isolated ACID transaction guarded by a serialized
  migration lock (`pg_advisory_xact_lock` on PostgreSQL, write lock on SQLite).
"""

from __future__ import annotations

import hashlib
import re
import time
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING

from sqlalchemy import select

from token_ledger.errors import InvalidRequestError, MigrationChecksumMismatchError
from token_ledger.models import SchemaMigration

if TYPE_CHECKING:
    from token_ledger.db import Database

_MIGRATION_FILENAME_RE = re.compile(r"^(?P<version>\d+)_(?P<name>[A-Za-z0-9][A-Za-z0-9_\-]*)\.sql$")
_DIALECT_DIRECTIVE_RE = re.compile(
    r"^\s*--\s*@dialect\s*:\s*(?P<dialect>postgresql|postgres|sqlite|any)\s*$",
    re.IGNORECASE,
)
_DOLLAR_TAG_RE = re.compile(r"\$(?:[A-Za-z_][A-Za-z0-9_]*)?\$")

_ENSURE_SCHEMA_MIGRATIONS_SQL = """
CREATE TABLE IF NOT EXISTS schema_migrations (
    version TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    checksum_sha256 TEXT NOT NULL,
    execution_ms INTEGER NOT NULL DEFAULT 0 CHECK (execution_ms >= 0),
    applied_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT CURRENT_TIMESTAMP
)
"""


def _utcnow() -> datetime:
    return datetime.now(UTC)


def _norm_dt(dt: datetime) -> datetime:
    if dt.tzinfo is None:
        return dt.replace(tzinfo=UTC)
    return dt.astimezone(UTC)


def default_migrations_dir() -> Path:
    """Resolve the repository or container `migrations/` directory."""
    candidates = (
        Path(__file__).resolve().parents[2] / "migrations",
        Path.cwd() / "migrations",
        Path.cwd() / "services" / "ledger" / "migrations",
        Path("/app/migrations"),
    )
    for candidate in candidates:
        if candidate.is_dir():
            return candidate
    return candidates[0]


def normalize_sql_for_checksum(sql: str) -> str:
    """Normalize line endings (`CRLF`/`CR` -> `LF`) so checksums are OS-independent."""
    return sql.replace("\r\n", "\n").replace("\r", "\n")


def compute_migration_checksum(sql: str) -> str:
    """Compute deterministic SHA-256 hex digest of normalized migration SQL."""
    normalized = normalize_sql_for_checksum(sql)
    return hashlib.sha256(normalized.encode("utf-8")).hexdigest()


def parse_migration_dialect(sql: str) -> str:
    """Extract optional `-- @dialect: postgresql|sqlite|any` directive from SQL header comments."""
    for line in normalize_sql_for_checksum(sql).splitlines()[:25]:
        match = _DIALECT_DIRECTIVE_RE.match(line)
        if match:
            val = match.group("dialect").lower()
            return "postgresql" if val in ("postgresql", "postgres") else val
    return "any"


def _strip_sql_comments(sql: str) -> str:
    """Strip `--` and nested `/* ... */` comments outside literals to detect empty statements."""
    out: list[str] = []
    i = 0
    n = len(sql)
    in_single = False
    in_double = False
    dollar_tag: str | None = None
    block_depth = 0

    while i < n:
        ch = sql[i]
        nxt = sql[i + 1] if i + 1 < n else ""

        if block_depth > 0:
            if ch == "/" and nxt == "*":
                block_depth += 1
                i += 2
            elif ch == "*" and nxt == "/":
                block_depth -= 1
                i += 2
            else:
                i += 1
            continue

        if dollar_tag is not None:
            if sql.startswith(dollar_tag, i):
                out.append(dollar_tag)
                i += len(dollar_tag)
                dollar_tag = None
            else:
                out.append(ch)
                i += 1
            continue

        if in_single:
            out.append(ch)
            if ch == "'" and nxt == "'":
                out.append(nxt)
                i += 2
            elif ch == "'":
                in_single = False
                i += 1
            else:
                i += 1
            continue

        if in_double:
            out.append(ch)
            if ch == '"' and nxt == '"':
                out.append(nxt)
                i += 2
            elif ch == '"':
                in_double = False
                i += 1
            else:
                i += 1
            continue

        if ch == "-" and nxt == "-":
            nl = sql.find("\n", i + 2)
            if nl == -1:
                break
            i = nl + 1
            continue

        if ch == "/" and nxt == "*":
            block_depth = 1
            i += 2
            continue

        if ch == "'":
            in_single = True
            out.append(ch)
            i += 1
            continue

        if ch == '"':
            in_double = True
            out.append(ch)
            i += 1
            continue

        if ch == "$":
            m = _DOLLAR_TAG_RE.match(sql, i)
            if m:
                dollar_tag = m.group(0)
                out.append(dollar_tag)
                i = m.end()
                continue

        out.append(ch)
        i += 1

    return "".join(out)


def split_sql_statements(sql: str) -> list[str]:
    """Split a SQL script into executable statements, preserving PostgreSQL `$$` dollar quotes."""
    text_sql = normalize_sql_for_checksum(sql)
    statements: list[str] = []
    buf: list[str] = []
    i = 0
    n = len(text_sql)
    in_single = False
    in_double = False
    dollar_tag: str | None = None
    block_depth = 0
    in_line_comment = False

    while i < n:
        ch = text_sql[i]
        nxt = text_sql[i + 1] if i + 1 < n else ""

        if in_line_comment:
            buf.append(ch)
            if ch == "\n":
                in_line_comment = False
            i += 1
            continue

        if block_depth > 0:
            if ch == "/" and nxt == "*":
                block_depth += 1
                buf.append("/*")
                i += 2
            elif ch == "*" and nxt == "/":
                block_depth -= 1
                buf.append("*/")
                i += 2
            else:
                buf.append(ch)
                i += 1
            continue

        if dollar_tag is not None:
            if text_sql.startswith(dollar_tag, i):
                buf.append(dollar_tag)
                i += len(dollar_tag)
                dollar_tag = None
            else:
                buf.append(ch)
                i += 1
            continue

        if in_single:
            buf.append(ch)
            if ch == "'" and nxt == "'":
                buf.append(nxt)
                i += 2
            elif ch == "'":
                in_single = False
                i += 1
            else:
                i += 1
            continue

        if in_double:
            buf.append(ch)
            if ch == '"' and nxt == '"':
                buf.append(nxt)
                i += 2
            elif ch == '"':
                in_double = False
                i += 1
            else:
                i += 1
            continue

        if ch == "-" and nxt == "-":
            in_line_comment = True
            buf.append("--")
            i += 2
            continue

        if ch == "/" and nxt == "*":
            block_depth = 1
            buf.append("/*")
            i += 2
            continue

        if ch == "'":
            in_single = True
            buf.append(ch)
            i += 1
            continue

        if ch == '"':
            in_double = True
            buf.append(ch)
            i += 1
            continue

        if ch == "$":
            m = _DOLLAR_TAG_RE.match(text_sql, i)
            if m:
                dollar_tag = m.group(0)
                buf.append(dollar_tag)
                i = m.end()
                continue

        if ch == ";":
            raw_stmt = "".join(buf).strip()
            if raw_stmt and _strip_sql_comments(raw_stmt).strip():
                statements.append(raw_stmt)
            buf = []
            i += 1
            continue

        buf.append(ch)
        i += 1

    trailing = "".join(buf).strip()
    if trailing and _strip_sql_comments(trailing).strip():
        statements.append(trailing)
    return statements


@dataclass(frozen=True)
class MigrationFile:
    version: str
    numeric_version: int
    name: str
    path: Path
    dialect: str
    sql: str
    checksum_sha256: str


@dataclass(frozen=True)
class AppliedMigrationInfo:
    version: str
    name: str
    checksum_sha256: str
    execution_ms: int
    applied_at: datetime


@dataclass(frozen=True)
class MigrationStatusReport:
    dialect: str
    migrations_dir: str
    applied: list[AppliedMigrationInfo]
    pending: list[MigrationFile]
    skipped: list[MigrationFile]
    checksum_mismatches: list[dict[str, str]]


@dataclass(frozen=True)
class MigrationRunReport:
    dialect: str
    applied_now: list[AppliedMigrationInfo]
    already_applied: list[str]
    skipped: list[str]


def discover_migrations(migrations_dir: Path | str | None = None) -> list[MigrationFile]:
    """Discover and deterministically order all `<version>_<name>.sql` migration files."""
    directory = Path(migrations_dir) if migrations_dir is not None else default_migrations_dir()
    if not directory.is_dir():
        raise InvalidRequestError(f"Migrations directory does not exist: {directory}")

    discovered: list[MigrationFile] = []
    seen_versions: dict[str, Path] = {}

    for entry in sorted(directory.iterdir(), key=lambda p: p.name):
        if not entry.is_file() or entry.suffix.lower() != ".sql":
            continue
        match = _MIGRATION_FILENAME_RE.match(entry.name)
        if not match:
            raise InvalidRequestError(
                f"Invalid migration filename '{entry.name}'; expected '<digits>_<name>.sql'."
            )
        version = match.group("version")
        name = match.group("name")
        if version in seen_versions:
            raise InvalidRequestError(
                f"Duplicate migration version '{version}': '{seen_versions[version].name}' "
                f"and '{entry.name}'."
            )
        seen_versions[version] = entry
        sql_text = entry.read_text(encoding="utf-8")
        discovered.append(
            MigrationFile(
                version=version,
                numeric_version=int(version),
                name=name,
                path=entry,
                dialect=parse_migration_dialect(sql_text),
                sql=sql_text,
                checksum_sha256=compute_migration_checksum(sql_text),
            )
        )

    discovered.sort(key=lambda m: (m.numeric_version, m.version, m.path.name))
    return discovered


class MigrationRunner:
    """Transactional forward-only SQL schema migration runner with checksum verification."""

    def __init__(
        self,
        db: Database,
        *,
        migrations_dir: Path | str | None = None,
    ) -> None:
        self.db = db
        self.migrations_dir = (
            Path(migrations_dir) if migrations_dir is not None else default_migrations_dir()
        )

    @property
    def dialect(self) -> str:
        return "sqlite" if self.db.is_sqlite else "postgresql"

    def _is_applicable(self, migration: MigrationFile) -> bool:
        return migration.dialect == "any" or migration.dialect == self.dialect

    async def ensure_tracking_table(self) -> None:
        async with self.db.transaction(lock_keys=["schema:migrations"]) as session:
            conn = await session.connection()
            await conn.exec_driver_sql(_ENSURE_SCHEMA_MIGRATIONS_SQL)

    async def get_status(self) -> MigrationStatusReport:
        await self.ensure_tracking_table()
        files = discover_migrations(self.migrations_dir)
        async with self.db.session_factory() as session:
            rows = list(
                (
                    await session.execute(
                        select(SchemaMigration).order_by(SchemaMigration.version.asc())
                    )
                )
                .scalars()
                .all()
            )
        applied_by_ver = {
            r.version: AppliedMigrationInfo(
                version=r.version,
                name=r.name,
                checksum_sha256=r.checksum_sha256,
                execution_ms=r.execution_ms,
                applied_at=_norm_dt(r.applied_at),
            )
            for r in rows
        }

        pending: list[MigrationFile] = []
        skipped: list[MigrationFile] = []
        mismatches: list[dict[str, str]] = []

        for mf in files:
            existing = applied_by_ver.get(mf.version)
            if existing is not None:
                if existing.checksum_sha256 != mf.checksum_sha256:
                    mismatches.append(
                        {
                            "version": mf.version,
                            "name": mf.name,
                            "recorded_checksum": existing.checksum_sha256,
                            "current_checksum": mf.checksum_sha256,
                        }
                    )
                continue
            if self._is_applicable(mf):
                pending.append(mf)
            else:
                skipped.append(mf)

        return MigrationStatusReport(
            dialect=self.dialect,
            migrations_dir=str(self.migrations_dir),
            applied=sorted(
                applied_by_ver.values(),
                key=lambda a: (int(a.version) if a.version.isdigit() else 0, a.version),
            ),
            pending=pending,
            skipped=skipped,
            checksum_mismatches=mismatches,
        )

    async def apply_migrations(
        self,
        *,
        target_version: str | None = None,
    ) -> MigrationRunReport:
        """Apply all pending forward migrations up to `target_version` (inclusive if given)."""
        await self.ensure_tracking_table()
        files = discover_migrations(self.migrations_dir)
        if target_version is not None:
            if not target_version.strip().isdigit():
                raise InvalidRequestError(
                    f"target_version must be numeric digits, got '{target_version}'."
                )
            target_num: int | None = int(target_version.strip())
        else:
            target_num = None

        status_before = await self.get_status()
        if status_before.checksum_mismatches:
            first = status_before.checksum_mismatches[0]
            raise MigrationChecksumMismatchError(
                f"Applied migration {first['version']}_{first['name']} was modified on disk "
                f"(recorded={first['recorded_checksum'][:12]}..., "
                f"current={first['current_checksum'][:12]}...)."
            )

        applied_now: list[AppliedMigrationInfo] = []
        already_applied: list[str] = []
        skipped: list[str] = []

        for mf in files:
            if target_num is not None and mf.numeric_version > target_num:
                break
            if not self._is_applicable(mf):
                skipped.append(mf.version)
                continue

            async with self.db.transaction(lock_keys=["schema:migrations"]) as session:
                existing = (
                    await session.execute(
                        select(SchemaMigration).where(SchemaMigration.version == mf.version)
                    )
                ).scalar_one_or_none()
                if existing is not None:
                    if existing.checksum_sha256 != mf.checksum_sha256:
                        raise MigrationChecksumMismatchError(
                            f"Applied migration {mf.version}_{mf.name} checksum mismatch "
                            f"(recorded={existing.checksum_sha256[:12]}..., "
                            f"current={mf.checksum_sha256[:12]}...)."
                        )
                    already_applied.append(mf.version)
                    continue

                started_ns = time.perf_counter_ns()
                conn = await session.connection()
                for stmt in split_sql_statements(mf.sql):
                    await conn.exec_driver_sql(stmt)
                elapsed_ms = max(0, (time.perf_counter_ns() - started_ns) // 1_000_000)

                applied_ts = _utcnow()
                session.add(
                    SchemaMigration(
                        version=mf.version,
                        name=mf.name,
                        checksum_sha256=mf.checksum_sha256,
                        execution_ms=elapsed_ms,
                        applied_at=applied_ts,
                    )
                )
                await session.flush()
                applied_now.append(
                    AppliedMigrationInfo(
                        version=mf.version,
                        name=mf.name,
                        checksum_sha256=mf.checksum_sha256,
                        execution_ms=elapsed_ms,
                        applied_at=applied_ts,
                    )
                )

        return MigrationRunReport(
            dialect=self.dialect,
            applied_now=applied_now,
            already_applied=already_applied,
            skipped=skipped,
        )
