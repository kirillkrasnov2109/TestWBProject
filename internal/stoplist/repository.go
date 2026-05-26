package stoplist

import (
	"context"

	"github.com/kirillkrasnov2109/TestWBProject/internal/model"
)

// Repository is the PostgreSQL persistence contract for the stop-list.
// The concrete implementation lives in internal/storage; structural typing
// keeps this package free of direct storage dependencies.
type Repository interface {
	// ListActive returns all rules where deleted_at IS NULL.
	// Called at startup and after mutations to reload the in-memory cache.
	ListActive(ctx context.Context) ([]model.StopListRule, error)

	// List returns all rules including soft-deleted ones, newest first.
	// Used by the management API.
	List(ctx context.Context) ([]model.StopListRule, error)

	// Create inserts a new rule. The rule.ID must be set by the caller.
	Create(ctx context.Context, rule model.StopListRule) error

	// SoftDelete sets deleted_at = NOW() for the given rule ID.
	// No-op if the rule does not exist or is already deleted.
	SoftDelete(ctx context.Context, id string) error

	// WriteAudit appends an audit record. Called after Create and SoftDelete.
	WriteAudit(ctx context.Context, entry model.StopListAuditLog) error
}
