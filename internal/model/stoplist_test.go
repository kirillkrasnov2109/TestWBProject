package model

import (
	"encoding/json"
	"testing"
	"time"
)

// ── StopListRuleType ──────────────────────────────────────────────────────────

func TestStopListRuleType_Valid(t *testing.T) {
	valid := []StopListRuleType{
		StopListRuleTypeExact,
		StopListRuleTypeToken,
		StopListRuleTypePhrase,
		StopListRuleTypeRegex,
	}
	for _, rt := range valid {
		if !rt.Valid() {
			t.Errorf("expected %q to be valid", rt)
		}
	}
}

func TestStopListRuleType_Invalid(t *testing.T) {
	cases := []StopListRuleType{"", "fuzzy", "EXACT", "Exact", "wildcard"}
	for _, rt := range cases {
		if rt.Valid() {
			t.Errorf("expected %q to be invalid", rt)
		}
	}
}

// ── StopListRule.Validate ─────────────────────────────────────────────────────

func TestStopListRule_Validate_Valid(t *testing.T) {
	r := StopListRule{Value: "плохое слово", Type: StopListRuleTypeExact}
	if err := r.Validate(); err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}
}

func TestStopListRule_Validate_EmptyValue(t *testing.T) {
	r := StopListRule{Type: StopListRuleTypeExact}
	assertFieldError(t, r.Validate(), "value")
}

func TestStopListRule_Validate_InvalidType(t *testing.T) {
	r := StopListRule{Value: "test", Type: "unknown"}
	assertFieldError(t, r.Validate(), "type")
}

func TestStopListRule_Validate_BothErrors(t *testing.T) {
	r := StopListRule{} // empty value, zero type
	err := r.Validate()
	if err == nil {
		t.Fatal("expected validation errors")
	}
	ve, ok := err.(ValidationErrors)
	if !ok {
		t.Fatalf("expected ValidationErrors, got %T", err)
	}
	if len(ve) < 2 {
		t.Errorf("expected ≥2 errors (value + type), got %d: %v", len(ve), ve)
	}
}

func TestStopListRule_Validate_AllTypesValid(t *testing.T) {
	types := []StopListRuleType{
		StopListRuleTypeExact,
		StopListRuleTypeToken,
		StopListRuleTypePhrase,
	}
	for _, rt := range types {
		r := StopListRule{Value: "p", Type: rt}
		if err := r.Validate(); err != nil {
			t.Errorf("type %q should be valid, got: %v", rt, err)
		}
	}
}

func TestStopListRule_Validate_Regex_Valid(t *testing.T) {
	r := StopListRule{Value: `^spam.*`, Type: StopListRuleTypeRegex}
	if err := r.Validate(); err != nil {
		t.Errorf("valid regex should pass: %v", err)
	}
}

func TestStopListRule_Validate_Regex_Invalid(t *testing.T) {
	r := StopListRule{Value: `[unclosed`, Type: StopListRuleTypeRegex}
	assertFieldError(t, r.Validate(), "value")
}

// ── StopListRule.IsActive ─────────────────────────────────────────────────────

func TestStopListRule_IsActive_NoDeletedAt(t *testing.T) {
	r := StopListRule{Value: "x", Type: StopListRuleTypeExact}
	if !r.IsActive() {
		t.Error("rule without DeletedAt should be active")
	}
}

func TestStopListRule_IsActive_WithDeletedAt(t *testing.T) {
	ts := time.Now()
	r := StopListRule{Value: "x", Type: StopListRuleTypeExact, DeletedAt: &ts}
	if r.IsActive() {
		t.Error("rule with DeletedAt should not be active")
	}
}

// ── StopListRule JSON round-trip ──────────────────────────────────────────────

func TestStopListRule_JSON_RoundTrip(t *testing.T) {
	original := StopListRule{
		ID:        "550e8400-e29b-41d4-a716-446655440000",
		Value:     "запрещённое слово",
		Type:      StopListRuleTypePhrase,
		Reason:    "spam",
		CreatedAt: time.Date(2024, 1, 15, 12, 0, 0, 0, time.UTC),
		UpdatedAt: time.Date(2024, 1, 15, 12, 0, 0, 0, time.UTC),
	}

	b, err := json.Marshal(original)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	var decoded StopListRule
	if err = json.Unmarshal(b, &decoded); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}

	if decoded.ID != original.ID {
		t.Errorf("ID: want %q, got %q", original.ID, decoded.ID)
	}
	if decoded.Value != original.Value {
		t.Errorf("Value: want %q, got %q", original.Value, decoded.Value)
	}
	if decoded.Type != original.Type {
		t.Errorf("Type: want %q, got %q", original.Type, decoded.Type)
	}
	if decoded.DeletedAt != nil {
		t.Error("DeletedAt should be nil after round-trip for active rule")
	}
}

func TestStopListRule_JSON_SoftDeleted(t *testing.T) {
	ts := time.Now().UTC().Truncate(time.Millisecond)
	r := StopListRule{
		ID:        "rule-1",
		Value:     "spam",
		Type:      StopListRuleTypeExact,
		DeletedAt: &ts,
	}
	b, err := json.Marshal(r)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	var decoded StopListRule
	if err = json.Unmarshal(b, &decoded); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if decoded.DeletedAt == nil {
		t.Error("DeletedAt should survive round-trip")
	}
}

func TestStopListRule_JSON_Tags(t *testing.T) {
	r := StopListRule{
		ID:    "x",
		Value: "y",
		Type:  StopListRuleTypeToken,
	}
	b, _ := json.Marshal(r)
	s := string(b)

	for _, key := range []string{`"id"`, `"value"`, `"type"`} {
		if !containsStr(s, key) {
			t.Errorf("JSON output should contain key %s, got: %s", key, s)
		}
	}
	// removed fields must not appear
	for _, key := range []string{`"pattern"`, `"active"`, `"version"`, `"created_by"`} {
		if containsStr(s, key) {
			t.Errorf("removed field %s must not appear in JSON: %s", key, s)
		}
	}
}

func TestStopListRule_JSON_OmitsEmptyOptionalFields(t *testing.T) {
	r := StopListRule{ID: "x", Value: "y", Type: StopListRuleTypeExact}
	b, _ := json.Marshal(r)
	s := string(b)

	for _, key := range []string{`"reason"`, `"deleted_at"`} {
		if containsStr(s, key) {
			t.Errorf("empty optional field %s should be omitted, JSON: %s", key, s)
		}
	}
}

// ── StopListAuditLog JSON ─────────────────────────────────────────────────────

func TestStopListAuditLog_JSON(t *testing.T) {
	log := StopListAuditLog{
		ID:        "audit-001",
		RuleID:    "rule-001",
		Action:    "create",
		NewValue:  "спам",
		Actor:     "admin",
		CreatedAt: time.Now(),
	}
	b, err := json.Marshal(log)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	var decoded StopListAuditLog
	if err = json.Unmarshal(b, &decoded); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if decoded.Action != "create" {
		t.Errorf("Action: want %q, got %q", "create", decoded.Action)
	}
	if decoded.NewValue != "спам" {
		t.Errorf("NewValue: want %q, got %q", "спам", decoded.NewValue)
	}
}

// ── helpers ───────────────────────────────────────────────────────────────────

func containsStr(s, sub string) bool {
	return len(s) >= len(sub) && func() bool {
		for i := 0; i <= len(s)-len(sub); i++ {
			if s[i:i+len(sub)] == sub {
				return true
			}
		}
		return false
	}()
}
