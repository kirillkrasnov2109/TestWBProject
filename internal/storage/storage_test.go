package storage_test

import (
	"context"
	"errors"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/kirillkrasnov2109/TestWBProject/internal/model"
	"github.com/kirillkrasnov2109/TestWBProject/internal/storage"
)

// ── in-memory mock implementations ───────────────────────────────────────────
//
// These mocks document the behavioral contracts the real MongoDB repositories
// must satisfy. They are also used as test doubles wherever a real Mongo is
// not practical (processor tests, integration harness).

// memRawLogsStore is an in-memory RawLogsStore.
type memRawLogsStore struct {
	mu   sync.Mutex
	docs map[string]model.SearchEventRaw // keyed by EventID
}

func newMemRawLogsStore() *memRawLogsStore {
	return &memRawLogsStore{docs: make(map[string]model.SearchEventRaw)}
}

func (s *memRawLogsStore) InsertRaw(_ context.Context, e model.SearchEventRaw) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	// idempotent: already stored → no-op, no error
	if _, exists := s.docs[e.EventID]; !exists {
		s.docs[e.EventID] = e
	}
	return nil
}

func (s *memRawLogsStore) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.docs)
}

// memClassifiedLogsStore is an in-memory ClassifiedLogsStore.
type memClassifiedLogsStore struct {
	mu   sync.Mutex
	docs map[string]model.SearchEventClassified
}

func newMemClassifiedLogsStore() *memClassifiedLogsStore {
	return &memClassifiedLogsStore{docs: make(map[string]model.SearchEventClassified)}
}

func (s *memClassifiedLogsStore) InsertClassified(_ context.Context, e model.SearchEventClassified) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, exists := s.docs[e.EventID]; !exists {
		s.docs[e.EventID] = e
	}
	return nil
}

func (s *memClassifiedLogsStore) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.docs)
}

// memSnapshotsStore is an in-memory SnapshotsStore.
type memSnapshotsStore struct {
	mu    sync.Mutex
	snaps []model.TrendSnapshot
}

func newMemSnapshotsStore() *memSnapshotsStore { return &memSnapshotsStore{} }

func (s *memSnapshotsStore) SaveSnapshot(_ context.Context, snap model.TrendSnapshot) error {
	if len(snap.Items) == 0 {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.snaps = append(s.snaps, snap)
	return nil
}

func (s *memSnapshotsStore) GetLatestSnapshot(_ context.Context, matchMode string) (*model.TrendSnapshot, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	var matches []model.TrendSnapshot
	for _, snap := range s.snaps {
		if snap.MatchMode == matchMode {
			matches = append(matches, snap)
		}
	}
	if len(matches) == 0 {
		return nil, nil
	}
	sort.Slice(matches, func(i, j int) bool {
		return matches[i].GeneratedAt.After(matches[j].GeneratedAt)
	})
	snap := matches[0]
	return &snap, nil
}

// memSuppressedStore is an in-memory SuppressedQueriesStore.
type memSuppressedStore struct {
	mu   sync.Mutex
	docs []suppressedEntry
}

type suppressedEntry struct {
	event    model.SearchEventRaw
	exactKey string
	reason   string
}

func newMemSuppressedStore() *memSuppressedStore { return &memSuppressedStore{} }

func (s *memSuppressedStore) InsertSuppressed(_ context.Context, e model.SearchEventRaw, exactKey string, reason string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.docs = append(s.docs, suppressedEntry{event: e, exactKey: exactKey, reason: reason})
	return nil
}

// ── compile-time: mocks satisfy the storage interfaces ───────────────────────

var (
	_ storage.RawLogsStore           = (*memRawLogsStore)(nil)
	_ storage.ClassifiedLogsStore    = (*memClassifiedLogsStore)(nil)
	_ storage.SnapshotsStore         = (*memSnapshotsStore)(nil)
	_ storage.SuppressedQueriesStore = (*memSuppressedStore)(nil)
)

// ── RawLogsStore tests ────────────────────────────────────────────────────────

func TestRawLogsStore_InsertRaw_Idempotent(t *testing.T) {
	s := newMemRawLogsStore()
	ctx := context.Background()
	e := model.SearchEventRaw{EventID: "ev-1", Query: "iphone", UserIDHash: "u1", OccurredAt: time.Now()}

	if err := s.InsertRaw(ctx, e); err != nil {
		t.Fatalf("first insert: %v", err)
	}
	if err := s.InsertRaw(ctx, e); err != nil {
		t.Fatalf("second insert (duplicate): %v", err)
	}
	if got := s.count(); got != 1 {
		t.Errorf("expected 1 document after duplicate insert, got %d", got)
	}
}

func TestRawLogsStore_InsertRaw_DifferentIDs(t *testing.T) {
	s := newMemRawLogsStore()
	ctx := context.Background()
	now := time.Now()
	events := []model.SearchEventRaw{
		{EventID: "ev-1", Query: "q1", UserIDHash: "u1", OccurredAt: now},
		{EventID: "ev-2", Query: "q2", UserIDHash: "u1", OccurredAt: now},
		{EventID: "ev-3", Query: "q3", UserIDHash: "u1", OccurredAt: now},
	}
	for _, e := range events {
		if err := s.InsertRaw(ctx, e); err != nil {
			t.Fatalf("insert %s: %v", e.EventID, err)
		}
	}
	if got := s.count(); got != 3 {
		t.Errorf("expected 3 documents, got %d", got)
	}
}

// ── ClassifiedLogsStore tests ─────────────────────────────────────────────────

func TestClassifiedLogsStore_InsertClassified_Idempotent(t *testing.T) {
	s := newMemClassifiedLogsStore()
	ctx := context.Background()
	e := model.SearchEventClassified{
		EventID:  "ev-1",
		ExactKey: "iphone 15",
	}

	if err := s.InsertClassified(ctx, e); err != nil {
		t.Fatalf("first insert: %v", err)
	}
	if err := s.InsertClassified(ctx, e); err != nil {
		t.Fatalf("second insert (duplicate): %v", err)
	}
	if got := s.count(); got != 1 {
		t.Errorf("expected 1 document, got %d", got)
	}
}

// ── SnapshotsStore tests ──────────────────────────────────────────────────────

func TestSnapshotsStore_GetLatestSnapshot_EmptyReturnsNil(t *testing.T) {
	s := newMemSnapshotsStore()
	snap, err := s.GetLatestSnapshot(context.Background(), "exact")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if snap != nil {
		t.Errorf("expected nil for empty store, got %+v", snap)
	}
}

func TestSnapshotsStore_GetLatestSnapshot_ReturnsNewest(t *testing.T) {
	s := newMemSnapshotsStore()
	ctx := context.Background()
	base := time.Now()

	older := model.TrendSnapshot{
		SnapshotID:  "snap-old",
		MatchMode:   "exact",
		GeneratedAt: base.Add(-2 * time.Minute),
		Items:       []model.TrendItem{{Rank: 1, Query: "q1"}},
	}
	newer := model.TrendSnapshot{
		SnapshotID:  "snap-new",
		MatchMode:   "exact",
		GeneratedAt: base,
		Items:       []model.TrendItem{{Rank: 1, Query: "q2"}},
	}

	_ = s.SaveSnapshot(ctx, older)
	_ = s.SaveSnapshot(ctx, newer)

	got, err := s.GetLatestSnapshot(ctx, "exact")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got == nil {
		t.Fatal("expected a snapshot, got nil")
	}
	if got.SnapshotID != "snap-new" {
		t.Errorf("SnapshotID = %q, want snap-new", got.SnapshotID)
	}
}

func TestSnapshotsStore_GetLatestSnapshot_FiltersByMatchMode(t *testing.T) {
	s := newMemSnapshotsStore()
	ctx := context.Background()

	exact := model.TrendSnapshot{
		SnapshotID:  "snap-exact",
		MatchMode:   "exact",
		GeneratedAt: time.Now(),
		Items:       []model.TrendItem{{Rank: 1, Query: "q1"}},
	}
	lemma := model.TrendSnapshot{
		SnapshotID:  "snap-lemma",
		MatchMode:   "lemma",
		GeneratedAt: time.Now().Add(time.Minute), // newer, but different mode
		Items:       []model.TrendItem{{Rank: 1, Query: "q1"}},
	}

	_ = s.SaveSnapshot(ctx, exact)
	_ = s.SaveSnapshot(ctx, lemma)

	got, err := s.GetLatestSnapshot(ctx, "exact")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got == nil || got.SnapshotID != "snap-exact" {
		t.Errorf("expected snap-exact, got %v", got)
	}

	got, err = s.GetLatestSnapshot(ctx, "lemma")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got == nil || got.SnapshotID != "snap-lemma" {
		t.Errorf("expected snap-lemma, got %v", got)
	}
}

func TestSnapshotsStore_SaveSnapshot_EmptySkipped(t *testing.T) {
	s := newMemSnapshotsStore()
	ctx := context.Background()

	empty := model.TrendSnapshot{SnapshotID: "snap-empty", MatchMode: "exact", Items: []model.TrendItem{}}
	if err := s.SaveSnapshot(ctx, empty); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	got, _ := s.GetLatestSnapshot(ctx, "exact")
	if got != nil {
		t.Errorf("empty snapshot should not be stored, got %+v", got)
	}
}

func TestSnapshotsStore_GetLatestSnapshot_UnknownModeReturnsNil(t *testing.T) {
	s := newMemSnapshotsStore()
	ctx := context.Background()
	_ = s.SaveSnapshot(ctx, model.TrendSnapshot{
		SnapshotID:  "snap-1",
		MatchMode:   "exact",
		GeneratedAt: time.Now(),
		Items:       []model.TrendItem{{Rank: 1}},
	})

	got, err := s.GetLatestSnapshot(ctx, "lemma")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got != nil {
		t.Errorf("expected nil for non-existent mode, got %+v", got)
	}
}

// ── SuppressedQueriesStore tests ──────────────────────────────────────────────

func TestSuppressedStore_InsertSuppressed_CapturesFields(t *testing.T) {
	s := newMemSuppressedStore()
	ctx := context.Background()

	e := model.SearchEventRaw{
		EventID:    "ev-sup-1",
		Query:      "  Iphone 15 PRO  ",
		UserIDHash: "u1",
		Source:     "web",
		Region:     "RU",
		OccurredAt: time.Now(),
	}
	exactKey := "iphone 15 pro"

	if err := s.InsertSuppressed(ctx, e, exactKey, "abuse"); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.docs) != 1 {
		t.Fatalf("expected 1 doc, got %d", len(s.docs))
	}
	got := s.docs[0]
	if got.exactKey != exactKey {
		t.Errorf("exactKey = %q, want %q", got.exactKey, exactKey)
	}
	if got.reason != "abuse" {
		t.Errorf("reason = %q, want abuse", got.reason)
	}
	if got.event.EventID != e.EventID {
		t.Errorf("EventID = %q, want %q", got.event.EventID, e.EventID)
	}
}

func TestSuppressedStore_InsertSuppressed_MultipleEntries(t *testing.T) {
	s := newMemSuppressedStore()
	ctx := context.Background()
	now := time.Now()

	for i, id := range []string{"a", "b", "c"} {
		e := model.SearchEventRaw{EventID: id, Query: "q", UserIDHash: "u1", OccurredAt: now.Add(time.Duration(i) * time.Second)}
		if err := s.InsertSuppressed(ctx, e, "q", "abuse"); err != nil {
			t.Fatalf("insert %s: %v", id, err)
		}
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.docs) != 3 {
		t.Errorf("expected 3 entries, got %d", len(s.docs))
	}
}

// ── error propagation test ────────────────────────────────────────────────────

// errStore always returns an error so callers can verify error handling.
type errRawLogsStore struct{ err error }

func (e *errRawLogsStore) InsertRaw(_ context.Context, _ model.SearchEventRaw) error { return e.err }

func TestRawLogsStore_InsertRaw_PropagatesError(t *testing.T) {
	sentinel := errors.New("storage unavailable")
	s := &errRawLogsStore{err: sentinel}
	err := s.InsertRaw(context.Background(), model.SearchEventRaw{})
	if !errors.Is(err, sentinel) {
		t.Errorf("expected sentinel error, got %v", err)
	}
}
