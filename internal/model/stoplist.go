package model

import (
	"regexp"
	"time"
)

// ── StopListRuleType ──────────────────────────────────────────────────────────

// StopListRuleType defines how Value is matched against a normalised query.
type StopListRuleType string

const (
	// StopListRuleTypeExact suppresses the query whose exact_key == Value.
	// O(1) hash-map lookup in the in-memory Matcher.
	StopListRuleTypeExact StopListRuleType = "exact"

	// StopListRuleTypeToken suppresses any query that contains Value as a
	// whitespace-delimited token (e.g. "спам" suppresses "купить спам онлайн").
	StopListRuleTypeToken StopListRuleType = "token"

	// StopListRuleTypePhrase suppresses any query that contains Value as a
	// contiguous substring (e.g. "bad phrase" suppresses "buy bad phrase now").
	StopListRuleTypePhrase StopListRuleType = "phrase"

	// StopListRuleTypeRegex suppresses any query whose normalised text matches
	// the RE2 regular expression in Value. Compiled once on rule load.
	StopListRuleTypeRegex StopListRuleType = "regex"
)

// Valid reports whether t is a recognised rule type.
func (t StopListRuleType) Valid() bool {
	switch t {
	case StopListRuleTypeExact, StopListRuleTypeToken,
		StopListRuleTypePhrase, StopListRuleTypeRegex:
		return true
	}
	return false
}

// ── StopListRule ──────────────────────────────────────────────────────────────

// StopListRule is a single content-moderation rule persisted in PostgreSQL
// and cached in the in-memory Matcher.
type StopListRule struct {
	// ID is a UUID v4 primary key generated at creation time.
	ID string `json:"id"`

	// Value is the text, token, phrase, or RE2 expression to match against.
	Value string `json:"value"`

	// Type controls the matching strategy.
	Type StopListRuleType `json:"type"`

	// Reason is a human-readable explanation stored for auditors.
	Reason string `json:"reason,omitempty"`

	// CreatedAt / UpdatedAt track lifecycle timestamps.
	CreatedAt time.Time `json:"created_at"`
	UpdatedAt time.Time `json:"updated_at"`

	// DeletedAt is non-nil when the rule has been soft-deleted.
	// A nil DeletedAt means the rule is active.
	DeletedAt *time.Time `json:"deleted_at,omitempty"`
}

// IsActive reports whether the rule is currently in effect.
func (r *StopListRule) IsActive() bool {
	return r.DeletedAt == nil
}

// Validate returns a ValidationErrors value if the rule is invalid.
// For regex rules it also verifies the pattern compiles.
func (r *StopListRule) Validate() error {
	var errs ValidationErrors

	if r.Value == "" {
		errs = append(errs, ValidationError{Field: "value", Message: "required"})
	}
	if !r.Type.Valid() {
		errs = append(errs, ValidationError{
			Field:   "type",
			Message: "must be one of: exact, token, phrase, regex",
		})
	}
	// Validate regex syntax at creation time so Reload never encounters
	// an uncompilable pattern.
	if r.Type == StopListRuleTypeRegex && r.Value != "" {
		if _, err := regexp.Compile(r.Value); err != nil {
			errs = append(errs, ValidationError{
				Field:   "value",
				Message: "invalid regex: " + err.Error(),
			})
		}
	}

	if len(errs) > 0 {
		return errs
	}
	return nil
}

// ── StopListAuditLog ──────────────────────────────────────────────────────────

// StopListAuditLog records every mutation to the stop-list for compliance and
// rollback auditing. Persisted in the PostgreSQL stop_list_audit_log table.
type StopListAuditLog struct {
	// ID is a UUID v4 primary key.
	ID string `json:"id" db:"id"`

	// RuleID references StopListRule.ID.
	RuleID string `json:"rule_id" db:"rule_id"`

	// Action is one of: "create", "delete".
	Action string `json:"action" db:"action"`

	// OldValue holds the rule value before the change (empty on create).
	OldValue string `json:"old_value,omitempty" db:"old_value"`

	// NewValue holds the rule value after the change (empty on delete).
	NewValue string `json:"new_value,omitempty" db:"new_value"`

	// Actor is the operator login or service account that triggered the change.
	Actor string `json:"actor,omitempty" db:"actor"`

	// CreatedAt is the wall-clock time of the mutation.
	CreatedAt time.Time `json:"created_at" db:"created_at"`
}
