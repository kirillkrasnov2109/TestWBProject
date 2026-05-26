-- Migration 001: stop-list schema
-- Managed by: MigratePostgres() in internal/storage/postgres.go
-- Run manually: psql $POSTGRES_DSN -f migrations/001_create_stop_list.sql

BEGIN;

CREATE TABLE IF NOT EXISTS stop_list_rules (
    id          UUID        PRIMARY KEY,
    value       TEXT        NOT NULL,
    type        TEXT        NOT NULL,
    reason      TEXT,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    deleted_at  TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS stop_list_rules_active_idx
    ON stop_list_rules (type)
    WHERE deleted_at IS NULL;

CREATE TABLE IF NOT EXISTS stop_list_audit_log (
    id          UUID        PRIMARY KEY,
    rule_id     UUID        NOT NULL,
    action      TEXT        NOT NULL,   -- 'create' | 'delete'
    old_value   TEXT,
    new_value   TEXT,
    actor       TEXT,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS stop_list_audit_log_rule_id_idx ON stop_list_audit_log (rule_id);
CREATE INDEX IF NOT EXISTS stop_list_audit_log_created_idx ON stop_list_audit_log (created_at DESC);

COMMIT;
