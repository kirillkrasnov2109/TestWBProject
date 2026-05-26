package storage

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// NewPostgresPool creates a connection pool and verifies it with a ping.
// The caller is responsible for calling pool.Close when done.
func NewPostgresPool(ctx context.Context, dsn string) (*pgxpool.Pool, error) {
	dialCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	pool, err := pgxpool.New(dialCtx, dsn)
	if err != nil {
		return nil, err
	}
	if err = pool.Ping(dialCtx); err != nil {
		pool.Close()
		return nil, err
	}
	return pool, nil
}

// MigratePostgres creates the required schema objects if they do not exist.
// In production this would be replaced by a proper migration tool (e.g. goose).
func MigratePostgres(ctx context.Context, pool *pgxpool.Pool) error {
	_, err := pool.Exec(ctx, `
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
			action      TEXT        NOT NULL,
			old_value   TEXT,
			new_value   TEXT,
			actor       TEXT,
			created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
		);

		CREATE INDEX IF NOT EXISTS stop_list_audit_log_rule_id_idx
			ON stop_list_audit_log (rule_id);
		CREATE INDEX IF NOT EXISTS stop_list_audit_log_created_idx
			ON stop_list_audit_log (created_at DESC);
	`)
	return err
}
