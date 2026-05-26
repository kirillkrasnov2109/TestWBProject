package model

import (
	"errors"
	"strings"
	"testing"
	"time"
)

// ── helpers ───────────────────────────────────────────────────────────────────

func validRaw() SearchEventRaw {
	return SearchEventRaw{
		EventID:    "550e8400-e29b-41d4-a716-446655440000",
		OccurredAt: time.Now(),
		Query:      "кроссовки найк",
		UserIDHash: "abc123",
	}
}

// ── SearchEventRaw.Validate ───────────────────────────────────────────────────

func TestSearchEventRaw_Validate_Valid(t *testing.T) {
	e := validRaw()
	if err := e.Validate(); err != nil {
		t.Fatalf("expected no error for valid event, got: %v", err)
	}
}

func TestSearchEventRaw_Validate_MissingEventID(t *testing.T) {
	e := validRaw()
	e.EventID = ""
	assertFieldError(t, e.Validate(), "event_id")
}

func TestSearchEventRaw_Validate_WhitespaceEventID(t *testing.T) {
	e := validRaw()
	e.EventID = "   "
	assertFieldError(t, e.Validate(), "event_id")
}

func TestSearchEventRaw_Validate_ZeroOccurredAt(t *testing.T) {
	e := validRaw()
	e.OccurredAt = time.Time{}
	assertFieldError(t, e.Validate(), "occurred_at")
}

func TestSearchEventRaw_Validate_EmptyQuery(t *testing.T) {
	e := validRaw()
	e.Query = ""
	assertFieldError(t, e.Validate(), "query")
}

func TestSearchEventRaw_Validate_WhitespaceQuery(t *testing.T) {
	e := validRaw()
	e.Query = "   \t  "
	assertFieldError(t, e.Validate(), "query")
}

func TestSearchEventRaw_Validate_NoActors(t *testing.T) {
	e := validRaw()
	e.UserIDHash = ""
	e.DeviceIDHash = ""
	e.SessionID = ""
	e.IPHash = ""
	assertFieldError(t, e.Validate(), "actor")
}

// Each actor field individually satisfies the requirement.

func TestSearchEventRaw_Validate_UserIDHashAlone(t *testing.T) {
	e := validRaw()
	e.UserIDHash = "u_hash"
	if err := e.Validate(); err != nil {
		t.Fatalf("user_id_hash alone should satisfy actor requirement: %v", err)
	}
}

func TestSearchEventRaw_Validate_DeviceIDHashAlone(t *testing.T) {
	e := validRaw()
	e.UserIDHash = ""
	e.DeviceIDHash = "d_hash"
	if err := e.Validate(); err != nil {
		t.Fatalf("device_id_hash alone should satisfy actor requirement: %v", err)
	}
}

func TestSearchEventRaw_Validate_SessionIDAlone(t *testing.T) {
	e := validRaw()
	e.UserIDHash = ""
	e.SessionID = "sess_xyz"
	if err := e.Validate(); err != nil {
		t.Fatalf("session_id alone should satisfy actor requirement: %v", err)
	}
}

func TestSearchEventRaw_Validate_IPHashAlone(t *testing.T) {
	e := validRaw()
	e.UserIDHash = ""
	e.IPHash = "ip_hash"
	if err := e.Validate(); err != nil {
		t.Fatalf("ip_hash alone should satisfy actor requirement: %v", err)
	}
}

func TestSearchEventRaw_Validate_AllActorsEmpty_ReturnsActorError(t *testing.T) {
	e := validRaw()
	e.UserIDHash = ""
	e.DeviceIDHash = ""
	e.SessionID = ""
	e.IPHash = ""

	err := e.Validate()
	var ve ValidationErrors
	if !errors.As(err, &ve) {
		t.Fatalf("expected ValidationErrors, got %T", err)
	}

	found := false
	for _, fieldErr := range ve {
		if fieldErr.Field == "actor" {
			found = true
		}
	}
	if !found {
		t.Error("expected a ValidationError for field 'actor'")
	}
}

func TestSearchEventRaw_Validate_MultipleErrors(t *testing.T) {
	e := SearchEventRaw{} // everything missing

	err := e.Validate()
	if err == nil {
		t.Fatal("expected validation errors for zero-value event")
	}

	var ve ValidationErrors
	if !errors.As(err, &ve) {
		t.Fatalf("expected ValidationErrors, got %T: %v", err, err)
	}

	// Expect errors for: event_id, occurred_at, query, actor.
	if len(ve) < 4 {
		t.Errorf("expected ≥4 validation errors, got %d: %v", len(ve), ve)
	}
}

func TestSearchEventRaw_Validate_ReturnType(t *testing.T) {
	e := validRaw()
	e.EventID = ""

	err := e.Validate()
	if !IsValidationError(err) {
		t.Fatalf("IsValidationError must return true, got type %T", err)
	}
}

func TestSearchEventRaw_Validate_NilOnSuccess(t *testing.T) {
	if err := validRaw().Validate(); err != nil {
		t.Fatalf("expected nil, got %v", err)
	}
}

// ── SearchEventRaw.ActorKey ───────────────────────────────────────────────────

func TestSearchEventRaw_ActorKey_Priority(t *testing.T) {
	e := SearchEventRaw{
		UserIDHash:   "u",
		DeviceIDHash: "d",
		SessionID:    "s",
		IPHash:       "i",
	}
	if got := e.ActorKey(); got != "u:u" {
		t.Errorf("user_id_hash must win priority, got %q", got)
	}

	e.UserIDHash = ""
	if got := e.ActorKey(); got != "d:d" {
		t.Errorf("device_id_hash is second priority, got %q", got)
	}

	e.DeviceIDHash = ""
	if got := e.ActorKey(); got != "s:s" {
		t.Errorf("session_id is third priority, got %q", got)
	}

	e.SessionID = ""
	if got := e.ActorKey(); got != "i:i" {
		t.Errorf("ip_hash is last resort, got %q", got)
	}

	e.IPHash = ""
	if got := e.ActorKey(); got != "" {
		t.Errorf("no actor → empty string, got %q", got)
	}
}

func TestSearchEventRaw_ActorKey_Prefix(t *testing.T) {
	cases := []struct {
		name      string
		event     SearchEventRaw
		wantPfx   string
	}{
		{"user", SearchEventRaw{UserIDHash: "abc"}, "u:"},
		{"device", SearchEventRaw{DeviceIDHash: "abc"}, "d:"},
		{"session", SearchEventRaw{SessionID: "abc"}, "s:"},
		{"ip", SearchEventRaw{IPHash: "abc"}, "i:"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got := c.event.ActorKey()
			if !strings.HasPrefix(got, c.wantPfx) {
				t.Errorf("want prefix %q, got %q", c.wantPfx, got)
			}
		})
	}
}

// ── ValidationErrors ──────────────────────────────────────────────────────────

func TestValidationErrors_Error(t *testing.T) {
	ve := ValidationErrors{
		{Field: "foo", Message: "required"},
		{Field: "bar", Message: "invalid"},
	}
	msg := ve.Error()
	if !strings.Contains(msg, "foo") || !strings.Contains(msg, "bar") {
		t.Errorf("Error() should include field names, got: %q", msg)
	}
}

func TestValidationErrors_Empty(t *testing.T) {
	var ve ValidationErrors
	if ve.Error() != "" {
		t.Error("empty ValidationErrors.Error() should be empty string")
	}
}

func TestIsValidationError_True(t *testing.T) {
	err := ValidationErrors{{Field: "f", Message: "m"}}
	if !IsValidationError(err) {
		t.Error("expected true for ValidationErrors")
	}
}

func TestIsValidationError_False(t *testing.T) {
	if IsValidationError(errors.New("other")) {
		t.Error("expected false for non-ValidationErrors error")
	}
}

// ── helpers (package-private) ─────────────────────────────────────────────────

func assertFieldError(t *testing.T, err error, field string) {
	t.Helper()
	if err == nil {
		t.Fatalf("expected validation error for field %q, got nil", field)
	}
	ve, ok := err.(ValidationErrors)
	if !ok {
		t.Fatalf("expected ValidationErrors, got %T: %v", err, err)
	}
	for _, e := range ve {
		if e.Field == field {
			return
		}
	}
	t.Errorf("expected ValidationError for field %q; errors were: %v", field, ve)
}
