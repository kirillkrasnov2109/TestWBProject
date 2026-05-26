package storage

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/kirillkrasnov2109/TestWBProject/internal/model"
)

// StopListRepository is the PostgreSQL implementation of stoplist.Repository.
// Wired in app.go where both packages are visible; satisfies the interface
// via Go's structural typing (no explicit import of the stoplist package).
type StopListRepository struct {
	pool *pgxpool.Pool
}

func NewStopListRepository(pool *pgxpool.Pool) *StopListRepository {
	return &StopListRepository{pool: pool}
}

// ListActive returns all rules where deleted_at IS NULL, ordered by creation time.
// Used to seed the in-memory Matcher on startup and after mutations.
func (r *StopListRepository) ListActive(ctx context.Context) ([]model.StopListRule, error) {
	rows, err := r.pool.Query(ctx, `
		SELECT id, value, type, COALESCE(reason, ''), created_at, updated_at
		FROM stop_list_rules
		WHERE deleted_at IS NULL
		ORDER BY created_at
	`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []model.StopListRule
	for rows.Next() {
		var rule model.StopListRule
		if err = rows.Scan(
			&rule.ID, &rule.Value, &rule.Type, &rule.Reason,
			&rule.CreatedAt, &rule.UpdatedAt,
		); err != nil {
			return nil, err
		}
		out = append(out, rule)
	}
	return out, rows.Err()
}

// List returns all rules including soft-deleted ones, newest first.
func (r *StopListRepository) List(ctx context.Context) ([]model.StopListRule, error) {
	rows, err := r.pool.Query(ctx, `
		SELECT id, value, type, COALESCE(reason, ''), created_at, updated_at, deleted_at
		FROM stop_list_rules
		ORDER BY created_at DESC
	`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []model.StopListRule
	for rows.Next() {
		var rule model.StopListRule
		if err = rows.Scan(
			&rule.ID, &rule.Value, &rule.Type, &rule.Reason,
			&rule.CreatedAt, &rule.UpdatedAt, &rule.DeletedAt,
		); err != nil {
			return nil, err
		}
		out = append(out, rule)
	}
	return out, rows.Err()
}

// Create inserts a new rule. rule.ID must already be set.
func (r *StopListRepository) Create(ctx context.Context, rule model.StopListRule) error {
	_, err := r.pool.Exec(ctx, `
		INSERT INTO stop_list_rules (id, value, type, reason, created_at, updated_at)
		VALUES ($1, $2, $3, $4, $5, $6)
	`, rule.ID, rule.Value, string(rule.Type), nullableString(rule.Reason),
		rule.CreatedAt, rule.UpdatedAt,
	)
	return err
}

// SoftDelete sets deleted_at = NOW() for the given rule ID.
// Silently succeeds if the rule does not exist or is already deleted.
func (r *StopListRepository) SoftDelete(ctx context.Context, id string) error {
	_, err := r.pool.Exec(ctx, `
		UPDATE stop_list_rules
		SET deleted_at = $1, updated_at = $1
		WHERE id = $2 AND deleted_at IS NULL
	`, time.Now().UTC(), id)
	return err
}

// WriteAudit appends a record to stop_list_audit_log.
// Called after Create and SoftDelete; not in the same transaction as those
// operations — audit failure is logged by the caller but does not roll back.
func (r *StopListRepository) WriteAudit(ctx context.Context, entry model.StopListAuditLog) error {
	_, err := r.pool.Exec(ctx, `
		INSERT INTO stop_list_audit_log (id, rule_id, action, old_value, new_value, actor, created_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7)
	`, entry.ID, entry.RuleID, entry.Action,
		nullableString(entry.OldValue), nullableString(entry.NewValue),
		nullableString(entry.Actor), entry.CreatedAt,
	)
	return err
}

// nullableString converts an empty Go string to nil so it stores as SQL NULL.
func nullableString(s string) interface{} {
	if s == "" {
		return nil
	}
	return s
}
