package stoplist

import (
	"context"
	"crypto/rand"
	"fmt"
	"time"

	"github.com/kirillkrasnov2109/TestWBProject/internal/metrics"
	"github.com/kirillkrasnov2109/TestWBProject/internal/model"
)

// Service coordinates the in-memory Matcher (hot path) with the persistent
// Repository (control plane). Storage is written first so that a failure
// never leaves the cache in an inconsistent state.
type Service struct {
	matcher *Matcher
	repo    Repository
}

// NewService creates a Service. Call LoadCache before serving traffic.
func NewService(matcher *Matcher, repo Repository) *Service {
	return &Service{matcher: matcher, repo: repo}
}

// LoadCache fetches all active rules from PostgreSQL and reloads the Matcher.
// Must be called once at startup and may be called again after bulk imports.
func (s *Service) LoadCache(ctx context.Context) error {
	rules, err := s.repo.ListActive(ctx)
	if err != nil {
		return err
	}
	s.matcher.Reload(rules)
	metrics.StoplistRulesTotal.Set(float64(s.matcher.Len()))
	return nil
}

// Match returns true if the normalised query is suppressed by any cached rule.
// This is the only stop-list method on the hot event-processing path — it
// reads only from the in-memory Matcher (no I/O, no PostgreSQL).
func (s *Service) Match(normalizedQuery string) bool {
	return s.matcher.Match(normalizedQuery)
}

// Version returns the Matcher's monotonic mutation counter.
// Embedded in TrendSnapshot so auditors can correlate each snapshot with the
// exact stop-list state used to build it.
func (s *Service) Version() int64 {
	return s.matcher.Version()
}

// List returns all rules (including soft-deleted) from the repository,
// for the /v1/stoplist management API.
func (s *Service) List(ctx context.Context) ([]model.StopListRule, error) {
	return s.repo.List(ctx)
}

// Create persists a new rule, writes an audit record, and reloads the cache.
// Returns the created rule (with server-assigned ID and timestamps).
func (s *Service) Create(ctx context.Context, rule model.StopListRule) (model.StopListRule, error) {
	if rule.ID == "" {
		rule.ID = newUUID()
	}
	now := time.Now().UTC()
	rule.CreatedAt = now
	rule.UpdatedAt = now
	rule.DeletedAt = nil

	if err := s.repo.Create(ctx, rule); err != nil {
		return model.StopListRule{}, err
	}

	audit := model.StopListAuditLog{
		ID:        newUUID(),
		RuleID:    rule.ID,
		Action:    "create",
		NewValue:  rule.Value,
		CreatedAt: now,
	}
	if err := s.repo.WriteAudit(ctx, audit); err != nil {
		// Non-fatal: main operation succeeded; log via caller if needed.
		_ = err
	}

	if err := s.reloadCache(ctx); err != nil {
		// Non-fatal: rule is persisted; cache will self-heal on next reload.
		_ = err
	}

	return rule, nil
}

// Delete soft-deletes the rule by ID, writes an audit record, and reloads
// the cache. No-op if the rule does not exist.
func (s *Service) Delete(ctx context.Context, id string) error {
	if err := s.repo.SoftDelete(ctx, id); err != nil {
		return err
	}

	audit := model.StopListAuditLog{
		ID:        newUUID(),
		RuleID:    id,
		Action:    "delete",
		CreatedAt: time.Now().UTC(),
	}
	_ = s.repo.WriteAudit(ctx, audit)

	return s.reloadCache(ctx)
}

func (s *Service) reloadCache(ctx context.Context) error {
	rules, err := s.repo.ListActive(ctx)
	if err != nil {
		return err
	}
	s.matcher.Reload(rules)
	metrics.StoplistRulesTotal.Set(float64(s.matcher.Len()))
	return nil
}

// newUUID returns a random UUID v4 string.
func newUUID() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	b[6] = (b[6] & 0x0f) | 0x40 // version 4
	b[8] = (b[8] & 0x3f) | 0x80 // variant bits
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}
