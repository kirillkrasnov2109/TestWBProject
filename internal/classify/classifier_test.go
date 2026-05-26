package classify

import (
	"strings"
	"testing"
	"time"

	"github.com/kirillkrasnov2109/TestWBProject/internal/model"
)

// ── helpers ───────────────────────────────────────────────────────────────────

func rawEvent(query string) model.SearchEventRaw {
	return model.SearchEventRaw{
		EventID:    "test-id",
		OccurredAt: time.Now(),
		Query:      query,
		UserIDHash: "u1",
	}
}

// ── Normalize integration ─────────────────────────────────────────────────────

func TestClassify_ExactKey_WhitespaceCollapsed(t *testing.T) {
	c := New()
	got := c.Classify(rawEvent("iphone  15   pro"))
	if got == nil {
		t.Fatal("expected non-nil result")
	}
	if got.ExactKey != "iphone 15 pro" {
		t.Errorf("ExactKey = %q, want %q", got.ExactKey, "iphone 15 pro")
	}
}

func TestClassify_ExactKey_Lowercased(t *testing.T) {
	c := New()
	got := c.Classify(rawEvent("IPhone 15 PRO"))
	if got.ExactKey != "iphone 15 pro" {
		t.Errorf("ExactKey = %q, want %q", got.ExactKey, "iphone 15 pro")
	}
}

func TestClassify_ExactKey_YoReplaced(t *testing.T) {
	c := New()
	got := c.Classify(rawEvent("ещё"))
	if got.ExactKey != "еще" {
		t.Errorf("ExactKey = %q, want %q", got.ExactKey, "еще")
	}
}

func TestClassify_ExactKeyEqualsNormalizedQuery(t *testing.T) {
	c := New()
	got := c.Classify(rawEvent("  Кроссовки Nike  "))
	if got.ExactKey != got.NormalizedQuery {
		t.Errorf("ExactKey %q != NormalizedQuery %q", got.ExactKey, got.NormalizedQuery)
	}
}

func TestClassify_RawQueryPreserved(t *testing.T) {
	raw := "  IPhone 15 PRO  "
	c := New()
	got := c.Classify(rawEvent(raw))
	if got.RawQuery != raw {
		t.Errorf("RawQuery = %q, want %q", got.RawQuery, raw)
	}
}

func TestClassify_EmptyQueryReturnsNil(t *testing.T) {
	c := New()
	if got := c.Classify(rawEvent("")); got != nil {
		t.Errorf("expected nil for empty query, got %+v", got)
	}
}

func TestClassify_WhitespaceOnlyQueryReturnsNil(t *testing.T) {
	c := New()
	if got := c.Classify(rawEvent("   \t  ")); got != nil {
		t.Errorf("expected nil for whitespace-only query, got %+v", got)
	}
}

// ── ExactKey distinctness (business rule) ────────────────────────────────────

func TestClassify_DifferentQueries_DifferentExactKeys(t *testing.T) {
	c := New()
	a := c.Classify(rawEvent("iphone 15 pro"))
	b := c.Classify(rawEvent("iphone 15"))
	if a.ExactKey == b.ExactKey {
		t.Errorf("distinct queries must not share an ExactKey: both %q", a.ExactKey)
	}
}

func TestClassify_BuyPrefix_DifferentExactKey(t *testing.T) {
	c := New()
	a := c.Classify(rawEvent("купить iphone 15 pro"))
	b := c.Classify(rawEvent("iphone 15 pro"))
	if a.ExactKey == b.ExactKey {
		t.Errorf("prefix variant must produce a different ExactKey")
	}
}

// ── Lemmas / LemmaKey ────────────────────────────────────────────────────────

func TestClassify_LemmaKey_DefaultStub(t *testing.T) {
	c := New()
	got := c.Classify(rawEvent("кроссовки nike"))
	// stub returns tokens unchanged; lemma_key == normalised query
	if got.LemmaKey != got.NormalizedQuery {
		t.Errorf("LemmaKey %q != NormalizedQuery %q", got.LemmaKey, got.NormalizedQuery)
	}
}

func TestClassify_Lemmas_NonEmpty(t *testing.T) {
	c := New()
	got := c.Classify(rawEvent("кроссовки nike adidas"))
	if len(got.Lemmas) != 3 {
		t.Errorf("expected 3 lemmas, got %d: %v", len(got.Lemmas), got.Lemmas)
	}
}

func TestClassify_Lemmas_SingleToken(t *testing.T) {
	c := New()
	got := c.Classify(rawEvent("iphone"))
	if len(got.Lemmas) != 1 || got.Lemmas[0] != "iphone" {
		t.Errorf("unexpected lemmas: %v", got.Lemmas)
	}
}

func TestClassify_LemmaKey_SpaceJoined(t *testing.T) {
	c := New()
	got := c.Classify(rawEvent("a b c"))
	if got.LemmaKey != "a b c" {
		t.Errorf("LemmaKey = %q", got.LemmaKey)
	}
}

// ── Custom Lemmatizer ─────────────────────────────────────────────────────────

type upperLemmatizer struct{}

func (upperLemmatizer) Lemmatize(tokens []string) []string {
	out := make([]string, len(tokens))
	for i, t := range tokens {
		out[i] = strings.ToUpper(t)
	}
	return out
}

func TestClassify_CustomLemmatizer(t *testing.T) {
	c := NewWithLemmatizer(upperLemmatizer{})
	got := c.Classify(rawEvent("foo bar"))
	if got.LemmaKey != "FOO BAR" {
		t.Errorf("LemmaKey = %q, want %q", got.LemmaKey, "FOO BAR")
	}
}

// ── Category ─────────────────────────────────────────────────────────────────

func TestClassify_Category_Smartphones(t *testing.T) {
	c := New()
	cases := []string{"iphone 15 pro", "айфон 14", "смартфон samsung"}
	for _, q := range cases {
		got := c.Classify(rawEvent(q))
		if got.Category != "electronics.smartphones" {
			t.Errorf("query %q: Category = %q, want electronics.smartphones", q, got.Category)
		}
	}
}

func TestClassify_Category_Shoes(t *testing.T) {
	c := New()
	cases := []string{"кроссовки nike", "adidas originals", "puma суперстар", "reebok classic"}
	for _, q := range cases {
		got := c.Classify(rawEvent(q))
		if got.Category != "fashion.shoes" {
			t.Errorf("query %q: Category = %q, want fashion.shoes", q, got.Category)
		}
	}
}

func TestClassify_Category_Unknown(t *testing.T) {
	c := New()
	got := c.Classify(rawEvent("диван угловой"))
	if got.Category != "unknown" {
		t.Errorf("Category = %q, want unknown", got.Category)
	}
}

// ── ActorKey priority ────────────────────────────────────────────────────────

func TestClassify_ActorKey_UserIDHashFirst(t *testing.T) {
	e := model.SearchEventRaw{
		EventID: "x", OccurredAt: time.Now(), Query: "q",
		UserIDHash: "u1", DeviceIDHash: "d1", SessionID: "s1", IPHash: "i1",
	}
	c := New()
	got := c.Classify(e)
	if got.ActorKey != "u:u1" {
		t.Errorf("ActorKey = %q, want u:u1", got.ActorKey)
	}
}

func TestClassify_ActorKey_DeviceIDHashSecond(t *testing.T) {
	e := model.SearchEventRaw{
		EventID: "x", OccurredAt: time.Now(), Query: "q",
		DeviceIDHash: "d1", SessionID: "s1", IPHash: "i1",
	}
	got := New().Classify(e)
	if got.ActorKey != "d:d1" {
		t.Errorf("ActorKey = %q, want d:d1", got.ActorKey)
	}
}

func TestClassify_ActorKey_SessionIDThird(t *testing.T) {
	e := model.SearchEventRaw{
		EventID: "x", OccurredAt: time.Now(), Query: "q",
		SessionID: "s1", IPHash: "i1",
	}
	got := New().Classify(e)
	if got.ActorKey != "s:s1" {
		t.Errorf("ActorKey = %q, want s:s1", got.ActorKey)
	}
}

func TestClassify_ActorKey_IPHashFallback(t *testing.T) {
	e := model.SearchEventRaw{
		EventID: "x", OccurredAt: time.Now(), Query: "q",
		IPHash: "i1",
	}
	got := New().Classify(e)
	if got.ActorKey != "i:i1" {
		t.Errorf("ActorKey = %q, want i:i1", got.ActorKey)
	}
}

// ── ClassifierVersion ─────────────────────────────────────────────────────────

func TestClassify_ClassifierVersion(t *testing.T) {
	c := New()
	got := c.Classify(rawEvent("test"))
	if got.ClassifierVersion != Version {
		t.Errorf("ClassifierVersion = %q, want %q", got.ClassifierVersion, Version)
	}
}
