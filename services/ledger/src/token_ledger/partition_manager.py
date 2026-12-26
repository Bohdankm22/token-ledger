"""PostgreSQL 16 declarative monthly range-partitioning manager for append-heavy ledger tables.

Supports monthly `PARTITION BY RANGE` lifecycle management for:
- `ledger_lines` partitioned by `created_at` (`PRIMARY KEY (id, created_at)`)
- `usage_events` partitioned by `event_timestamp` (`PRIMARY KEY (id, event_timestamp)`)

PostgreSQL 16 invariants enforced automatically:
1. Every `PRIMARY KEY` and `UNIQUE` constraint on a partitioned parent includes the partition key.
2. Row-level `BEFORE UPDATE OR DELETE` append-only triggers live on the partitioned parent and are
   automatically inherited by every monthly & `DEFAULT` child partition.
3. Deferred `AFTER INSERT` balanced-journal `CONSTRAINT TRIGGER`s (which PostgreSQL forbids on
   partitioned parents) are attached automatically to every leaf `ledger_lines` child partition
   (monthly and `DEFAULT`) at creation time.
4. `detach_partitions_before()` for `ledger_lines` verifies Day 12 `account_balance_checkpoints`
   coverage (`is_pure_id_prefix = TRUE AND cutoff_at >= range_end AND watermark_line_id >= ll.id`)
   before detaching any historical month, preventing accidental loss of uncheckpointed history.
"""

from __future__ import annotations

import json
import re
import uuid
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import UTC, datetime

from sqlalchemy import text

from token_ledger.db import Database
from token_ledger.errors import InvalidRequestError, PartitionSafetyError
from token_ledger.models import PartitionMaintenanceLog

_IDENT_RE = re.compile(r"^[a-z_][a-z0-9_]{0,62}$")
_RANGE_BOUND_RE = re.compile(
    r"FOR\s+VALUES\s+FROM\s+\('([^']+)'\)\s+TO\s+\('([^']+)'\)",
    re.IGNORECASE,
)
_SHORT_TZ_RE = re.compile(r"([+-]\d{2})$")


@dataclass(frozen=True)
class PartitionedTableSpec:
    table_name: str
    partition_column: str
    requires_ledger_triggers: bool
    description: str


PARTITIONED_TABLE_SPECS: dict[str, PartitionedTableSpec] = {
    "ledger_lines": PartitionedTableSpec(
        table_name="ledger_lines",
        partition_column="created_at",
        requires_ledger_triggers=True,
        description="Immutable double-entry ledger lines partitioned monthly by created_at",
    ),
    "usage_events": PartitionedTableSpec(
        table_name="usage_events",
        partition_column="event_timestamp",
        requires_ledger_triggers=False,
        description="Metered AI/GPU usage events partitioned monthly by event_timestamp",
    ),
}


def _utcnow() -> datetime:
    return datetime.now(UTC)


def _norm_dt(dt: datetime | None) -> datetime:
    if dt is None:
        return _utcnow()
    if dt.tzinfo is None:
        return dt.replace(tzinfo=UTC)
    return dt.astimezone(UTC)


def validate_pg_identifier(name: str, label: str = "identifier") -> str:
    if not _IDENT_RE.match(name):
        raise InvalidRequestError(
            f"Invalid PostgreSQL {label} '{name}'; must match {_IDENT_RE.pattern}."
        )
    return name


def get_table_spec(table_name: str) -> PartitionedTableSpec:
    spec = PARTITIONED_TABLE_SPECS.get(table_name)
    if spec is None:
        supported = ", ".join(sorted(PARTITIONED_TABLE_SPECS))
        raise InvalidRequestError(
            f"Unsupported partition target '{table_name}'; supported tables: {supported}."
        )
    return spec


def _qualify(name: str, schema: str | None) -> str:
    validate_pg_identifier(name, "object_name")
    if schema is None:
        return name
    validate_pg_identifier(schema, "schema")
    return f"{schema}.{name}"


@dataclass(frozen=True, order=True)
class MonthRange:
    """Half-open UTC calendar month interval `[start_utc, end_utc)`."""

    year: int
    month: int

    def __post_init__(self) -> None:
        if not (1970 <= self.year <= 9999):
            raise InvalidRequestError(f"Year out of supported range: {self.year}")
        if not (1 <= self.month <= 12):
            raise InvalidRequestError(f"Month must be 1..12, got: {self.month}")

    @property
    def start_utc(self) -> datetime:
        return datetime(self.year, self.month, 1, 0, 0, 0, tzinfo=UTC)

    @property
    def end_utc(self) -> datetime:
        if self.month == 12:
            return datetime(self.year + 1, 1, 1, 0, 0, 0, tzinfo=UTC)
        return datetime(self.year, self.month + 1, 1, 0, 0, 0, tzinfo=UTC)

    @property
    def suffix(self) -> str:
        return f"y{self.year:04d}m{self.month:02d}"

    def partition_name(self, table_name: str) -> str:
        validate_pg_identifier(table_name, "table_name")
        return f"{table_name}_{self.suffix}"


def shift_month(year: int, month: int, delta_months: int) -> MonthRange:
    total = (year * 12 + (month - 1)) + delta_months
    return MonthRange(year=total // 12, month=(total % 12) + 1)


def iter_month_ranges(
    reference_time: datetime | None = None,
    *,
    months_back: int = 0,
    months_ahead: int = 3,
) -> list[MonthRange]:
    """Generate ordered UTC monthly ranges `[ref - months_back .. ref + months_ahead]`."""
    if months_back < 0 or months_ahead < 0:
        raise InvalidRequestError("months_back and months_ahead must be >= 0.")
    if months_back + months_ahead > 120:
        raise InvalidRequestError("Total monthly partition window cannot exceed 120 months.")
    ref = _norm_dt(reference_time)
    return [
        shift_month(ref.year, ref.month, offset) for offset in range(-months_back, months_ahead + 1)
    ]


def parse_partition_bound(bound_expr: str) -> tuple[bool, datetime | None, datetime | None]:
    """Parse PostgreSQL `pg_get_expr(relpartbound, oid)` into `(is_default, start_utc, end_utc)`."""
    stripped = bound_expr.strip()
    if stripped.upper() == "DEFAULT":
        return True, None, None
    match = _RANGE_BOUND_RE.search(stripped)
    if not match:
        return False, None, None
    start_raw = _SHORT_TZ_RE.sub(r"\1:00", match.group(1).strip())
    end_raw = _SHORT_TZ_RE.sub(r"\1:00", match.group(2).strip())
    start_dt = _norm_dt(datetime.fromisoformat(start_raw))
    end_dt = _norm_dt(datetime.fromisoformat(end_raw))
    return False, start_dt, end_dt


def _build_ledger_balance_constraint_trigger_ddl(
    child_table_name: str,
    *,
    schema: str | None = None,
) -> list[str]:
    q_child = _qualify(child_table_name, schema)
    q_fn = _qualify("enforce_journal_entry_balanced", schema)
    return [
        f"DROP TRIGGER IF EXISTS trg_ledger_lines_balanced ON {q_child}",
        (
            f"CREATE CONSTRAINT TRIGGER trg_ledger_lines_balanced "
            f"AFTER INSERT ON {q_child} "
            f"DEFERRABLE INITIALLY DEFERRED "
            f"FOR EACH ROW EXECUTE FUNCTION {q_fn}()"
        ),
    ]


def build_monthly_partition_ddl(
    table_name: str,
    month_range: MonthRange,
    *,
    schema: str | None = None,
    install_ledger_triggers: bool = True,
) -> list[str]:
    """Generate PostgreSQL 16 DDL statements for one monthly child partition."""
    spec = get_table_spec(table_name)
    child_name = month_range.partition_name(spec.table_name)
    q_parent = _qualify(spec.table_name, schema)
    q_child = _qualify(child_name, schema)
    start_iso = month_range.start_utc.isoformat()
    end_iso = month_range.end_utc.isoformat()

    stmts = [
        (
            f"CREATE TABLE IF NOT EXISTS {q_child} "
            f"PARTITION OF {q_parent} "
            f"FOR VALUES FROM ('{start_iso}') TO ('{end_iso}')"
        )
    ]
    if spec.requires_ledger_triggers and install_ledger_triggers:
        stmts.extend(_build_ledger_balance_constraint_trigger_ddl(child_name, schema=schema))
    return stmts


def build_default_partition_ddl(
    table_name: str,
    *,
    schema: str | None = None,
    install_ledger_triggers: bool = True,
) -> list[str]:
    """Generate PostgreSQL 16 DDL statements for the fallback `DEFAULT` partition."""
    spec = get_table_spec(table_name)
    default_name = f"{spec.table_name}_default"
    q_parent = _qualify(spec.table_name, schema)
    q_default = _qualify(default_name, schema)
    stmts = [f"CREATE TABLE IF NOT EXISTS {q_default} PARTITION OF {q_parent} DEFAULT"]
    if spec.requires_ledger_triggers and install_ledger_triggers:
        stmts.extend(_build_ledger_balance_constraint_trigger_ddl(default_name, schema=schema))
    return stmts


def build_detach_partition_ddl(
    table_name: str,
    partition_name: str,
    *,
    schema: str | None = None,
    concurrently: bool = False,
) -> str:
    """Generate `ALTER TABLE <parent> DETACH PARTITION <child> [CONCURRENTLY]` DDL."""
    spec = get_table_spec(table_name)
    q_parent = _qualify(spec.table_name, schema)
    q_child = _qualify(partition_name, schema)
    suffix = " CONCURRENTLY" if concurrently else ""
    return f"ALTER TABLE {q_parent} DETACH PARTITION {q_child}{suffix}"


def build_partitioned_table_ddl(
    table_name: str,
    *,
    schema: str | None = None,
    ref_schema: str | None = None,
    include_foreign_keys: bool = True,
    include_default_partition: bool = True,
) -> list[str]:
    """Generate full PostgreSQL 16 declarative `PARTITION BY RANGE` DDL for a supported table."""
    spec = get_table_spec(table_name)
    fk_schema = ref_schema if ref_schema is not None else schema
    q_table = _qualify(spec.table_name, schema)

    if spec.table_name == "ledger_lines":
        je_ref = (
            f" REFERENCES {_qualify('journal_entries', fk_schema)}(id)"
            if include_foreign_keys
            else ""
        )
        acc_ref = (
            f" REFERENCES {_qualify('ledger_accounts', fk_schema)}(id)"
            if include_foreign_keys
            else ""
        )
        q_prevent_fn = _qualify("prevent_ledger_mutation", schema)
        q_bal_fn = _qualify("enforce_journal_entry_balanced", schema)
        stmts = [
            f"""
            CREATE TABLE IF NOT EXISTS {q_table} (
                id BIGINT GENERATED BY DEFAULT AS IDENTITY NOT NULL,
                journal_entry_id TEXT NOT NULL{je_ref},
                account_id TEXT NOT NULL{acc_ref},
                side TEXT NOT NULL CHECK (side IN ('DEBIT', 'CREDIT')),
                amount_nanos BIGINT NOT NULL CHECK (amount_nanos > 0),
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                PRIMARY KEY (id, created_at)
            ) PARTITION BY RANGE (created_at)
            """.strip(),
            f"CREATE INDEX IF NOT EXISTS idx_ledger_lines_account_created ON {q_table} (account_id, created_at)",
            f"CREATE INDEX IF NOT EXISTS idx_ledger_lines_account_line_id ON {q_table} (account_id, id)",
            f"CREATE INDEX IF NOT EXISTS idx_ledger_lines_journal ON {q_table} (journal_entry_id)",
            f"""
            CREATE OR REPLACE FUNCTION {q_prevent_fn}()
            RETURNS TRIGGER AS $$
            BEGIN
                RAISE EXCEPTION '% is append-only; % is prohibited', TG_TABLE_NAME, TG_OP;
            END;
            $$ LANGUAGE plpgsql
            """.strip(),
            f"DROP TRIGGER IF EXISTS trg_ledger_lines_append_only ON {q_table}",
            (
                f"CREATE TRIGGER trg_ledger_lines_append_only "
                f"BEFORE UPDATE OR DELETE ON {q_table} "
                f"FOR EACH ROW EXECUTE FUNCTION {q_prevent_fn}()"
            ),
            f"""
            CREATE OR REPLACE FUNCTION {q_bal_fn}()
            RETURNS TRIGGER AS $$
            DECLARE
                v_count INTEGER;
                v_net BIGINT;
            BEGIN
                SELECT
                    COUNT(*),
                    COALESCE(SUM(CASE WHEN side = 'DEBIT' THEN amount_nanos ELSE -amount_nanos END), 0)
                INTO v_count, v_net
                FROM {q_table}
                WHERE journal_entry_id = NEW.journal_entry_id;

                IF v_count < 2 OR v_net <> 0 THEN
                    RAISE EXCEPTION 'Journal entry % unbalanced at commit (lines=%, net_nanos=%)',
                        NEW.journal_entry_id, v_count, v_net;
                END IF;
                RETURN NULL;
            END;
            $$ LANGUAGE plpgsql
            """.strip(),
        ]
        if include_default_partition:
            stmts.extend(
                build_default_partition_ddl(
                    spec.table_name, schema=schema, install_ledger_triggers=True
                )
            )
        return stmts

    # usage_events partitioned by RANGE (event_timestamp)
    org_ref = (
        f" REFERENCES {_qualify('organizations', fk_schema)}(id)" if include_foreign_keys else ""
    )
    proj_ref = f" REFERENCES {_qualify('projects', fk_schema)}(id)" if include_foreign_keys else ""
    pv_ref = (
        f" REFERENCES {_qualify('pricing_versions', fk_schema)}(id)" if include_foreign_keys else ""
    )
    po_ref = (
        f" REFERENCES {_qualify('pricing_overrides', fk_schema)}(id)"
        if include_foreign_keys
        else ""
    )
    hold_ref = (
        f" REFERENCES {_qualify('credit_holds', fk_schema)}(id)" if include_foreign_keys else ""
    )
    je_ref = (
        f" REFERENCES {_qualify('journal_entries', fk_schema)}(id)" if include_foreign_keys else ""
    )
    stmts = [
        f"""
        CREATE TABLE IF NOT EXISTS {q_table} (
            id TEXT NOT NULL,
            idempotency_key TEXT NOT NULL,
            payload_hash TEXT NOT NULL,
            org_id TEXT NOT NULL{org_ref},
            project_id TEXT{proj_ref},
            end_user_id TEXT,
            agent_run_id TEXT,
            metadata_json TEXT,
            request_id TEXT NOT NULL,
            model TEXT NOT NULL,
            provider TEXT NOT NULL DEFAULT 'custom',
            deployment TEXT NOT NULL DEFAULT 'cloud-api',
            pricing_version_id TEXT NOT NULL{pv_ref},
            pricing_override_id TEXT{po_ref},
            applied_discount_bps INTEGER NOT NULL DEFAULT 0 CHECK (applied_discount_bps BETWEEN 0 AND 10000),
            volume_discount_nanos BIGINT NOT NULL DEFAULT 0 CHECK (volume_discount_nanos >= 0),
            input_tokens BIGINT NOT NULL DEFAULT 0 CHECK (input_tokens >= 0),
            output_tokens BIGINT NOT NULL DEFAULT 0 CHECK (output_tokens >= 0),
            reasoning_tokens BIGINT NOT NULL DEFAULT 0 CHECK (reasoning_tokens >= 0),
            cache_creation_input_tokens BIGINT NOT NULL DEFAULT 0 CHECK (cache_creation_input_tokens >= 0),
            cache_read_input_tokens BIGINT NOT NULL DEFAULT 0 CHECK (cache_read_input_tokens >= 0),
            compute_ms BIGINT NOT NULL DEFAULT 0 CHECK (compute_ms >= 0),
            tool_calls INTEGER NOT NULL DEFAULT 0 CHECK (tool_calls >= 0),
            image_count BIGINT NOT NULL DEFAULT 0 CHECK (image_count >= 0),
            image_kilopixels BIGINT NOT NULL DEFAULT 0 CHECK (image_kilopixels >= 0),
            audio_input_ms BIGINT NOT NULL DEFAULT 0 CHECK (audio_input_ms >= 0),
            audio_output_ms BIGINT NOT NULL DEFAULT 0 CHECK (audio_output_ms >= 0),
            video_ms BIGINT NOT NULL DEFAULT 0 CHECK (video_ms >= 0),
            embedding_tokens BIGINT NOT NULL DEFAULT 0 CHECK (embedding_tokens >= 0),
            is_batch BOOLEAN NOT NULL DEFAULT FALSE,
            is_byok BOOLEAN NOT NULL DEFAULT FALSE,
            computed_cost_nanos BIGINT NOT NULL CHECK (computed_cost_nanos >= 0),
            upstream_cogs_nanos BIGINT NOT NULL DEFAULT 0 CHECK (upstream_cogs_nanos >= 0),
            gross_margin_nanos BIGINT NOT NULL DEFAULT 0,
            hold_id TEXT{hold_ref},
            journal_entry_id TEXT{je_ref},
            event_timestamp TIMESTAMPTZ NOT NULL,
            ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            PRIMARY KEY (id, event_timestamp),
            CONSTRAINT uq_usage_events_idem_ts UNIQUE (idempotency_key, event_timestamp),
            CONSTRAINT ck_usage_gross_margin_identity CHECK (gross_margin_nanos = computed_cost_nanos - upstream_cogs_nanos)
        ) PARTITION BY RANGE (event_timestamp)
        """.strip(),
        f"CREATE INDEX IF NOT EXISTS idx_usage_events_org_time ON {q_table} (org_id, event_timestamp)",
        f"CREATE INDEX IF NOT EXISTS idx_usage_provider_model ON {q_table} (provider, model, deployment)",
        f"CREATE INDEX IF NOT EXISTS idx_usage_org_project ON {q_table} (org_id, project_id)",
        f"CREATE INDEX IF NOT EXISTS idx_usage_org_agent_run ON {q_table} (org_id, agent_run_id)",
        f"CREATE INDEX IF NOT EXISTS idx_usage_org_end_user ON {q_table} (org_id, end_user_id)",
    ]
    if include_default_partition:
        stmts.extend(
            build_default_partition_ddl(
                spec.table_name, schema=schema, install_ledger_triggers=False
            )
        )
    return stmts


@dataclass(frozen=True)
class PartitionInfo:
    table_name: str
    partition_name: str
    schema: str
    bound_expression: str
    is_default: bool
    range_start: datetime | None
    range_end: datetime | None
    size_bytes: int
    approx_rows: int


@dataclass(frozen=True)
class PartitionEnsureResult:
    table_name: str
    schema: str
    dialect: str
    dry_run: bool
    created: list[str]
    existing: list[str]
    planned_ddl: list[str]


@dataclass(frozen=True)
class PartitionDetachResult:
    table_name: str
    schema: str
    cutoff_before: datetime
    dry_run: bool
    detached: list[str]
    planned_ddl: list[str]


class PartitionManager:
    """Async PostgreSQL 16 declarative monthly partition manager (with SQLite dry-run support)."""

    def __init__(self, db: Database) -> None:
        self.db = db

    @property
    def dialect(self) -> str:
        return "sqlite" if self.db.is_sqlite else "postgresql"

    async def _resolve_schema(self, schema: str | None) -> str:
        if schema is not None:
            return validate_pg_identifier(schema, "schema")
        return "public"

    async def is_table_partitioned(
        self,
        table_name: str,
        *,
        schema: str | None = None,
    ) -> bool:
        spec = get_table_spec(table_name)
        if self.db.is_sqlite:
            return False
        target_schema = await self._resolve_schema(schema)
        async with self.db.session_factory() as session:
            relkind = (
                await session.execute(
                    text(
                        """
                        SELECT c.relkind::text
                        FROM pg_class c
                        JOIN pg_namespace n ON n.oid = c.relnamespace
                        WHERE n.nspname = :schema_name
                          AND c.relname = :table_name
                        """
                    ),
                    {"schema_name": target_schema, "table_name": spec.table_name},
                )
            ).scalar_one_or_none()
            return relkind == "p"

    async def list_partitions(
        self,
        table_name: str,
        *,
        schema: str | None = None,
    ) -> list[PartitionInfo]:
        spec = get_table_spec(table_name)
        if self.db.is_sqlite:
            return []
        target_schema = await self._resolve_schema(schema)
        async with self.db.session_factory() as session:
            rows = (
                await session.execute(
                    text(
                        """
                        SELECT
                            child.relname AS partition_name,
                            child_ns.nspname AS schema_name,
                            pg_get_expr(child.relpartbound, child.oid) AS bound_expr,
                            pg_total_relation_size(child.oid) AS size_bytes,
                            GREATEST(child.reltuples, 0)::BIGINT AS approx_rows
                        FROM pg_inherits inh
                        JOIN pg_class parent ON parent.oid = inh.inhparent
                        JOIN pg_namespace parent_ns ON parent_ns.oid = parent.relnamespace
                        JOIN pg_class child ON child.oid = inh.inhrelid
                        JOIN pg_namespace child_ns ON child_ns.oid = child.relnamespace
                        WHERE parent_ns.nspname = :schema_name
                          AND parent.relname = :table_name
                          AND parent.relkind = 'p'
                        ORDER BY child.relname ASC
                        """
                    ),
                    {"schema_name": target_schema, "table_name": spec.table_name},
                )
            ).all()

        infos: list[PartitionInfo] = []
        for row in rows:
            bound_expr = str(row[2] or "")
            is_default, r_start, r_end = parse_partition_bound(bound_expr)
            infos.append(
                PartitionInfo(
                    table_name=spec.table_name,
                    partition_name=str(row[0]),
                    schema=str(row[1]),
                    bound_expression=bound_expr,
                    is_default=is_default,
                    range_start=r_start,
                    range_end=r_end,
                    size_bytes=int(row[3] or 0),
                    approx_rows=int(row[4] or 0),
                )
            )
        return infos

    async def _log_maintenance_if_available(
        self,
        session,  # type: ignore[no-untyped-def]
        *,
        table_name: str,
        partition_name: str,
        action: str,
        range_start: datetime | None,
        range_end: datetime | None,
        details: dict[str, object],
    ) -> None:
        if self.db.is_sqlite:
            return
        exists = (
            await session.execute(text("SELECT to_regclass('public.partition_maintenance_log')"))
        ).scalar_one_or_none()
        if exists is None:
            return
        session.add(
            PartitionMaintenanceLog(
                id=f"pml_{uuid.uuid4().hex[:16]}",
                table_name=table_name,
                partition_name=partition_name,
                action=action,
                range_start=range_start,
                range_end=range_end,
                details_json=json.dumps(details),
            )
        )
        await session.flush()

    async def bootstrap_partitioned_tables(
        self,
        *,
        tables: Iterable[str] = ("ledger_lines", "usage_events"),
        schema: str | None = None,
        ref_schema: str | None = None,
        include_foreign_keys: bool = True,
        include_default_partition: bool = True,
        reference_time: datetime | None = None,
        months_back: int = 1,
        months_ahead: int = 3,
    ) -> dict[str, list[str]]:
        """Create declaratively partitioned PostgreSQL 16 tables + optional DEFAULT + rolling monthly children."""
        if self.db.is_sqlite:
            raise InvalidRequestError(
                "Declarative monthly range partitioning requires PostgreSQL 16; "
                "use dry_run=True to generate PostgreSQL DDL on SQLite."
            )
        target_schema = await self._resolve_schema(schema)
        resolved_tables = [get_table_spec(t).table_name for t in tables]
        ranges = iter_month_ranges(
            reference_time, months_back=months_back, months_ahead=months_ahead
        )

        created_by_table: dict[str, list[str]] = {}
        async with self.db.transaction(
            lock_keys=[f"partition:bootstrap:{target_schema}"]
        ) as session:
            conn = await session.connection()
            if target_schema != "public":
                await conn.exec_driver_sql(f"CREATE SCHEMA IF NOT EXISTS {target_schema}")

            for tbl in resolved_tables:
                for stmt in build_partitioned_table_ddl(
                    tbl,
                    schema=target_schema,
                    ref_schema=ref_schema,
                    include_foreign_keys=include_foreign_keys,
                    include_default_partition=include_default_partition,
                ):
                    await conn.exec_driver_sql(stmt)

                part_names = [f"{tbl}_default"] if include_default_partition else []
                for mr in ranges:
                    for stmt in build_monthly_partition_ddl(
                        tbl, mr, schema=target_schema, install_ledger_triggers=True
                    ):
                        await conn.exec_driver_sql(stmt)
                    part_names.append(mr.partition_name(tbl))
                created_by_table[tbl] = part_names

        return created_by_table

    async def ensure_monthly_partitions(
        self,
        table_name: str,
        *,
        reference_time: datetime | None = None,
        months_back: int = 0,
        months_ahead: int = 3,
        schema: str | None = None,
        dry_run: bool = False,
    ) -> PartitionEnsureResult:
        """Pre-create monthly child partitions for `[ref - months_back .. ref + months_ahead]`."""
        spec = get_table_spec(table_name)
        target_schema = await self._resolve_schema(schema)
        ranges = iter_month_ranges(
            reference_time, months_back=months_back, months_ahead=months_ahead
        )

        planned_ddl: list[str] = []
        for mr in ranges:
            planned_ddl.extend(
                build_monthly_partition_ddl(
                    spec.table_name,
                    mr,
                    schema=target_schema,
                    install_ledger_triggers=spec.requires_ledger_triggers,
                )
            )

        if dry_run:
            existing_names = {
                p.partition_name for p in await self.list_partitions(spec.table_name, schema=schema)
            }
            would_create = [
                mr.partition_name(spec.table_name)
                for mr in ranges
                if mr.partition_name(spec.table_name) not in existing_names
            ]
            already = [
                mr.partition_name(spec.table_name)
                for mr in ranges
                if mr.partition_name(spec.table_name) in existing_names
            ]
            return PartitionEnsureResult(
                table_name=spec.table_name,
                schema=target_schema,
                dialect=self.dialect,
                dry_run=True,
                created=would_create,
                existing=already,
                planned_ddl=planned_ddl,
            )

        if self.db.is_sqlite:
            raise InvalidRequestError(
                "Live partition creation requires PostgreSQL 16 (pass dry_run=True on SQLite)."
            )

        if not await self.is_table_partitioned(spec.table_name, schema=target_schema):
            raise InvalidRequestError(
                f"Table '{target_schema}.{spec.table_name}' is not declaratively partitioned "
                "(relkind != 'p'). Bootstrap a partitioned table or pass dry_run=True."
            )

        existing_before = {
            p.partition_name
            for p in await self.list_partitions(spec.table_name, schema=target_schema)
        }
        created: list[str] = []
        existing: list[str] = []

        async with self.db.transaction(
            lock_keys=[f"partition:ensure:{target_schema}:{spec.table_name}"]
        ) as session:
            conn = await session.connection()
            for mr in ranges:
                child_name = mr.partition_name(spec.table_name)
                if child_name in existing_before:
                    existing.append(child_name)
                    continue
                for stmt in build_monthly_partition_ddl(
                    spec.table_name,
                    mr,
                    schema=target_schema,
                    install_ledger_triggers=spec.requires_ledger_triggers,
                ):
                    await conn.exec_driver_sql(stmt)
                created.append(child_name)
                await self._log_maintenance_if_available(
                    session,
                    table_name=spec.table_name,
                    partition_name=child_name,
                    action="CREATE",
                    range_start=mr.start_utc,
                    range_end=mr.end_utc,
                    details={"schema": target_schema, "suffix": mr.suffix},
                )

        return PartitionEnsureResult(
            table_name=spec.table_name,
            schema=target_schema,
            dialect=self.dialect,
            dry_run=False,
            created=created,
            existing=existing,
            planned_ddl=planned_ddl,
        )

    async def detach_partitions_before(
        self,
        table_name: str,
        *,
        cutoff_before: datetime,
        schema: str | None = None,
        checkpoint_schema: str | None = None,
        require_checkpoint_coverage: bool = True,
        concurrently: bool = False,
        dry_run: bool = False,
    ) -> PartitionDetachResult:
        """Detach monthly partitions strictly ending at or before `cutoff_before` for cold archival.

        For `ledger_lines`, enforces Day 12 closed-window checkpoint coverage before detaching any
        partition containing rows unless `require_checkpoint_coverage=False`.
        """
        spec = get_table_spec(table_name)
        cutoff = _norm_dt(cutoff_before)
        target_schema = await self._resolve_schema(schema)
        ckpt_schema = (
            await self._resolve_schema(checkpoint_schema)
            if checkpoint_schema is not None
            else target_schema
        )

        if self.db.is_sqlite:
            if dry_run:
                return PartitionDetachResult(
                    table_name=spec.table_name,
                    schema=target_schema,
                    cutoff_before=cutoff,
                    dry_run=True,
                    detached=[],
                    planned_ddl=[],
                )
            raise InvalidRequestError(
                "Partition detachment requires PostgreSQL 16 (pass dry_run=True on SQLite)."
            )

        if not await self.is_table_partitioned(spec.table_name, schema=target_schema):
            raise InvalidRequestError(
                f"Table '{target_schema}.{spec.table_name}' is not declaratively partitioned."
            )

        partitions = await self.list_partitions(spec.table_name, schema=target_schema)
        if concurrently and not dry_run and any(p.is_default for p in partitions):
            raise InvalidRequestError(
                f"PostgreSQL forbids DETACH PARTITION CONCURRENTLY when a DEFAULT partition "
                f"exists on '{target_schema}.{spec.table_name}'. Detach synchronously "
                "(concurrently=False) or omit the DEFAULT partition."
            )
        candidates = [
            p
            for p in partitions
            if not p.is_default and p.range_end is not None and p.range_end <= cutoff
        ]
        planned_ddl = [
            build_detach_partition_ddl(
                spec.table_name,
                p.partition_name,
                schema=target_schema,
                concurrently=concurrently,
            )
            for p in candidates
        ]

        if dry_run or not candidates:
            return PartitionDetachResult(
                table_name=spec.table_name,
                schema=target_schema,
                cutoff_before=cutoff,
                dry_run=dry_run,
                detached=[p.partition_name for p in candidates] if dry_run else [],
                planned_ddl=planned_ddl,
            )

        # Financial safety guard: verify Day 12 pure-prefix checkpoint coverage for ledger_lines
        if spec.table_name == "ledger_lines" and require_checkpoint_coverage:
            async with self.db.read_snapshot() as session:
                q_ckpt = _qualify("account_balance_checkpoints", ckpt_schema)
                reg = (
                    await session.execute(text("SELECT to_regclass(:tbl)"), {"tbl": q_ckpt})
                ).scalar_one_or_none()
                if reg is None and checkpoint_schema is None and ckpt_schema != "public":
                    q_ckpt = "public.account_balance_checkpoints"
                    reg = (
                        await session.execute(text("SELECT to_regclass(:tbl)"), {"tbl": q_ckpt})
                    ).scalar_one_or_none()
                if reg is None:
                    raise PartitionSafetyError(
                        f"Refusing to detach ledger_lines partition(s): "
                        f"account_balance_checkpoints table not found in '{ckpt_schema}'."
                    )

                for p in candidates:
                    q_part = _qualify(p.partition_name, target_schema)
                    uncovered = int(
                        (
                            await session.execute(
                                text(
                                    f"""
                                    SELECT COUNT(DISTINCT ll.account_id)
                                    FROM {q_part} AS ll
                                    WHERE NOT EXISTS (
                                        SELECT 1
                                        FROM {q_ckpt} AS ck
                                        WHERE ck.account_id = ll.account_id
                                          AND ck.cutoff_at >= :range_end
                                          AND ck.watermark_line_id >= ll.id
                                          AND ck.is_pure_id_prefix = TRUE
                                    )
                                    """
                                ),
                                {"range_end": p.range_end},
                            )
                        ).scalar_one()
                        or 0
                    )
                    if uncovered > 0:
                        raise PartitionSafetyError(
                            f"Refusing to detach ledger_lines partition '{p.partition_name}': "
                            f"{uncovered} account(s) have rows not covered by an immutable "
                            f"pure-prefix checkpoint at or after {p.range_end.isoformat() if p.range_end else cutoff.isoformat()}."
                        )

        detached: list[str] = []
        if concurrently:
            # PostgreSQL prohibits `DETACH PARTITION CONCURRENTLY` inside a transaction block.
            async with self.db.engine.connect() as conn:
                autocommit_conn = await conn.execution_options(isolation_level="AUTOCOMMIT")
                for p, ddl in zip(candidates, planned_ddl, strict=True):
                    await autocommit_conn.exec_driver_sql(ddl)
                    detached.append(p.partition_name)
            async with self.db.transaction(
                lock_keys=[f"partition:detach:{target_schema}:{spec.table_name}"]
            ) as session:
                for p in candidates:
                    await self._log_maintenance_if_available(
                        session,
                        table_name=spec.table_name,
                        partition_name=p.partition_name,
                        action="DETACH",
                        range_start=p.range_start,
                        range_end=p.range_end,
                        details={"schema": target_schema, "concurrently": True},
                    )
        else:
            async with self.db.transaction(
                lock_keys=[f"partition:detach:{target_schema}:{spec.table_name}"]
            ) as session:
                conn = await session.connection()
                for p, ddl in zip(candidates, planned_ddl, strict=True):
                    await conn.exec_driver_sql(ddl)
                    detached.append(p.partition_name)
                    await self._log_maintenance_if_available(
                        session,
                        table_name=spec.table_name,
                        partition_name=p.partition_name,
                        action="DETACH",
                        range_start=p.range_start,
                        range_end=p.range_end,
                        details={"schema": target_schema, "concurrently": False},
                    )

        return PartitionDetachResult(
            table_name=spec.table_name,
            schema=target_schema,
            cutoff_before=cutoff,
            dry_run=False,
            detached=detached,
            planned_ddl=planned_ddl,
        )
