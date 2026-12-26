-- TokenLedger Versioned Schema Migration Tracking & Partition Maintenance Audit Registry
-- @dialect: any
-- Compatible with both PostgreSQL 16 and embedded SQLite WAL.

CREATE TABLE IF NOT EXISTS schema_migrations (
    version TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    checksum_sha256 TEXT NOT NULL,
    execution_ms INTEGER NOT NULL DEFAULT 0 CHECK (execution_ms >= 0),
    applied_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS partition_maintenance_log (
    id TEXT PRIMARY KEY,
    table_name TEXT NOT NULL,
    partition_name TEXT NOT NULL,
    action TEXT NOT NULL CHECK (action IN ('CREATE', 'DETACH')),
    range_start TIMESTAMP WITH TIME ZONE,
    range_end TIMESTAMP WITH TIME ZONE,
    details_json TEXT,
    created_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_part_maint_table_created
    ON partition_maintenance_log (table_name, created_at);
