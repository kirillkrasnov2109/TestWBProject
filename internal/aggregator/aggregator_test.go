package aggregator

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/kirillkrasnov2109/TestWBProject/internal/model"
)

// ── helpers ───────────────────────────────────────────────────────────────────

func evt(eventID, exactKey, actorKey string) model.SearchEventClassified {
	return model.SearchEventClassified{
		EventID:  eventID,
		ExactKey: exactKey,
		ActorKey: actorKey,
	}
}

func add(t *testing.T, a *Aggregator, e model.SearchEventClassified) {
	t.Helper()
	if err := a.AddEvent(context.Background(), e); err != nil {
		t.Fatalf("AddEvent(%q): %v", e.EventID, err)
	}
}

func buildCfg(limit int, exclude func(string) bool) BuildConfig {
	return BuildConfig{
		Limit:   limit,
		Exclude: exclude,
	}
}

// ── AddEvent basic ────────────────────────────────────────────────────────────

func TestAggregator_AddEvent_Basic(t *testing.T) {
	a := NewAggregator(3)
	add(t, a, evt("e1", "iphone", "actor-1"))

	snap := a.BuildSnapshot(time.Now(), buildCfg(10, nil))
	if len(snap.Items) != 1 {
		t.Fatalf("want 1 item, got %d", len(snap.Items))
	}
	item := snap.Items[0]
	if item.ExactKey != "iphone" {
		t.Errorf("ExactKey = %q, want %q", item.ExactKey, "iphone")
	}
	if item.RawCount != 1 {
		t.Errorf("RawCount = %d, want 1", item.RawCount)
	}
	if item.Score != 1 {
		t.Errorf("Score = %v, want 1", item.Score)
	}
}

// ── Deduplication ─────────────────────────────────────────────────────────────

func TestAggregator_AddEvent_DuplicateEventID(t *testing.T) {
	a := NewAggregator(3)
	add(t, a, evt("same-id", "iphone", "actor-1"))
	add(t, a, evt("same-id", "iphone", "actor-1")) // duplicate

	snap := a.BuildSnapshot(time.Now(), buildCfg(10, nil))
	if len(snap.Items) != 1 {
		t.Fatalf("want 1 item, got %d", len(snap.Items))
	}
	if snap.Items[0].RawCount != 1 {
		t.Errorf("duplicate event should be ignored; RawCount = %d, want 1", snap.Items[0].RawCount)
	}
}

func TestAggregator_AddEvent_DifferentIDs_Count(t *testing.T) {
	a := NewAggregator(10)
	for i := 0; i < 5; i++ {
		add(t, a, evt(fmt.Sprintf("e%d", i), "samsung", "actor-1"))
	}
	snap := a.BuildSnapshot(time.Now(), buildCfg(10, nil))
	if snap.Items[0].RawCount != 5 {
		t.Errorf("RawCount = %d, want 5", snap.Items[0].RawCount)
	}
}

// ── Exact-key counting ────────────────────────────────────────────────────────

func TestAggregator_ExactKey_MultipleKeys(t *testing.T) {
	a := NewAggregator(10)
	add(t, a, evt("e1", "iphone", "a1"))
	add(t, a, evt("e2", "iphone", "a2"))
	add(t, a, evt("e3", "samsung", "a3"))

	snap := a.BuildSnapshot(time.Now(), buildCfg(10, nil))
	counts := map[string]int64{}
	for _, item := range snap.Items {
		counts[item.ExactKey] = item.RawCount
	}
	if counts["iphone"] != 2 {
		t.Errorf("iphone RawCount = %d, want 2", counts["iphone"])
	}
	if counts["samsung"] != 1 {
		t.Errorf("samsung RawCount = %d, want 1", counts["samsung"])
	}
}

// ── Actor cap ─────────────────────────────────────────────────────────────────

func TestAggregator_ActorCap_ScoreCapped(t *testing.T) {
	const cap = 3
	a := NewAggregator(cap)

	for i := 0; i < cap+2; i++ { // 5 events from same actor
		add(t, a, evt(fmt.Sprintf("e%d", i), "iphone", "actor-1"))
	}

	snap := a.BuildSnapshot(time.Now(), buildCfg(10, nil))
	if len(snap.Items) == 0 {
		t.Fatal("expected at least one item")
	}
	item := snap.Items[0]
	if item.RawCount != int64(cap+2) {
		t.Errorf("RawCount = %d, want %d (uncapped)", item.RawCount, cap+2)
	}
	if item.Score != float64(cap) {
		t.Errorf("Score = %v, want %v (capped)", item.Score, float64(cap))
	}
}

func TestAggregator_ActorCap_MultipleActors(t *testing.T) {
	const cap = 3
	a := NewAggregator(cap)

	// 3 actors, each sends cap+1 events → score = 3*cap
	for actor := 0; actor < 3; actor++ {
		for i := 0; i < cap+1; i++ {
			id := fmt.Sprintf("e%d-%d", actor, i)
			add(t, a, evt(id, "iphone", fmt.Sprintf("actor-%d", actor)))
		}
	}

	snap := a.BuildSnapshot(time.Now(), buildCfg(10, nil))
	item := snap.Items[0]
	wantRaw := int64(3 * (cap + 1))
	wantScore := float64(3 * cap)
	if item.RawCount != wantRaw {
		t.Errorf("RawCount = %d, want %d", item.RawCount, wantRaw)
	}
	if item.Score != wantScore {
		t.Errorf("Score = %v, want %v", item.Score, wantScore)
	}
	if item.UniqueActors != 3 {
		t.Errorf("UniqueActors = %d, want 3", item.UniqueActors)
	}
}

func TestAggregator_ActorCap_ExactlyAtCap(t *testing.T) {
	const cap = 5
	a := NewAggregator(cap)
	for i := 0; i < cap; i++ {
		add(t, a, evt(fmt.Sprintf("e%d", i), "q", "actor-1"))
	}
	snap := a.BuildSnapshot(time.Now(), buildCfg(10, nil))
	if snap.Items[0].Score != float64(cap) {
		t.Errorf("Score at exactly cap = %v, want %v", snap.Items[0].Score, float64(cap))
	}
}

// ── Bucket expiry ─────────────────────────────────────────────────────────────

func TestAggregator_ExpireBucket_AfterWindow(t *testing.T) {
	a := NewAggregator(3)
	add(t, a, evt("e1", "iphone", "actor-1"))

	// Advance past the full 300-second window.
	a.ExpireOldBuckets(time.Now().Add(301 * time.Second))

	snap := a.BuildSnapshot(time.Now().Add(302*time.Second), buildCfg(10, nil))
	if len(snap.Items) != 0 {
		t.Errorf("after window expiry want 0 items, got %d", len(snap.Items))
	}
}

func TestAggregator_ExpireBucket_WithinWindow_Kept(t *testing.T) {
	a := NewAggregator(3)
	add(t, a, evt("e1", "iphone", "actor-1"))

	// Advance only 10 seconds — event should still be present.
	a.ExpireOldBuckets(time.Now().Add(10 * time.Second))

	snap := a.BuildSnapshot(time.Now().Add(11*time.Second), buildCfg(10, nil))
	if len(snap.Items) == 0 {
		t.Error("event within window should still appear in snapshot")
	}
}

func TestAggregator_ExpireBucket_DedupSetCleaned(t *testing.T) {
	a := NewAggregator(3)
	add(t, a, evt("dup-id", "iphone", "actor-1"))

	// Expire the window.
	a.ExpireOldBuckets(time.Now().Add(301 * time.Second))

	// The same event ID should now be accepted again.
	add(t, a, evt("dup-id", "iphone", "actor-1"))

	snap := a.BuildSnapshot(time.Now().Add(302*time.Second), buildCfg(10, nil))
	if len(snap.Items) == 0 || snap.Items[0].RawCount != 1 {
		t.Errorf("after expiry same event ID should be re-accepted; got %+v", snap.Items)
	}
}

// ── Configurable window length ──────────────────────────────────────────────

func TestAggregator_CustomWindow_EvictsAfterWindow(t *testing.T) {
	// Окно 5 секунд: событие должно жить ≤ 5 с и вытесняться позже.
	a := NewAggregatorWithWindow(3, 5)
	add(t, a, evt("e1", "iphone", "actor-1"))

	// Через 3 секунды событие ещё в окне.
	withinSnap := a.BuildSnapshot(time.Now().Add(3*time.Second), buildCfg(10, nil))
	if len(withinSnap.Items) != 1 {
		t.Fatalf("within 5s window: want 1 item, got %d", len(withinSnap.Items))
	}

	// Через 6 секунд событие вытеснено.
	a.ExpireOldBuckets(time.Now().Add(6 * time.Second))
	afterSnap := a.BuildSnapshot(time.Now().Add(6*time.Second), buildCfg(10, nil))
	if len(afterSnap.Items) != 0 {
		t.Errorf("after 5s window: want 0 items, got %d", len(afterSnap.Items))
	}
}

func TestAggregator_CustomWindow_NonPositiveDefaults(t *testing.T) {
	// windowSeconds <= 0 → дефолтное окно (300 бакетов), агрегатор рабочий.
	a := NewAggregatorWithWindow(3, 0)
	add(t, a, evt("e1", "iphone", "actor-1"))
	snap := a.BuildSnapshot(time.Now(), buildCfg(10, nil))
	if len(snap.Items) != 1 {
		t.Fatalf("default window: want 1 item, got %d", len(snap.Items))
	}
}

// ── Stop-list filtering ───────────────────────────────────────────────────────

func TestAggregator_StopList_ExcludesKey(t *testing.T) {
	a := NewAggregator(3)
	add(t, a, evt("e1", "iphone", "actor-1"))
	add(t, a, evt("e2", "spam", "actor-2"))

	excluded := map[string]bool{"spam": true}
	snap := a.BuildSnapshot(time.Now(), buildCfg(10, func(key string) bool {
		return excluded[key]
	}))

	for _, item := range snap.Items {
		if item.ExactKey == "spam" {
			t.Error("stop-listed key 'spam' must not appear in snapshot")
		}
	}
	found := false
	for _, item := range snap.Items {
		if item.ExactKey == "iphone" {
			found = true
		}
	}
	if !found {
		t.Error("non-excluded key 'iphone' must appear in snapshot")
	}
}

func TestAggregator_StopList_NilExclude_IncludesAll(t *testing.T) {
	a := NewAggregator(3)
	add(t, a, evt("e1", "iphone", "actor-1"))
	add(t, a, evt("e2", "spam", "actor-2"))

	snap := a.BuildSnapshot(time.Now(), buildCfg(10, nil))
	if len(snap.Items) != 2 {
		t.Errorf("nil exclude: want 2 items, got %d", len(snap.Items))
	}
}

// ── Anomaly filter ────────────────────────────────────────────────────────────

func TestAggregator_AnomalyFilter_Suppresses(t *testing.T) {
	a := NewAggregator(200) // high cap so score is not capped
	// One actor sends 100 events (ratio = 100/1 = 100 > threshold 50).
	for i := 0; i < 100; i++ {
		add(t, a, evt(fmt.Sprintf("e%d", i), "bot-query", "single-actor"))
	}
	// Legitimate query from 5 actors.
	for actor := 0; actor < 5; actor++ {
		add(t, a, evt(fmt.Sprintf("legit-%d", actor), "real-query", fmt.Sprintf("a%d", actor)))
	}

	snap := a.BuildSnapshot(time.Now(), BuildConfig{Limit: 10, AnomalyThreshold: 50.0})

	for _, item := range snap.Items {
		if item.ExactKey == "bot-query" {
			t.Error("anomalous query must be suppressed")
		}
	}
	found := false
	for _, item := range snap.Items {
		if item.ExactKey == "real-query" {
			found = true
		}
	}
	if !found {
		t.Error("legitimate query must survive anomaly filter")
	}
}

func TestAggregator_AnomalyFilter_ZeroThreshold_NoSuppression(t *testing.T) {
	a := NewAggregator(200)
	for i := 0; i < 100; i++ {
		add(t, a, evt(fmt.Sprintf("e%d", i), "query", "single-actor"))
	}
	// AnomalyThreshold=0 means disabled.
	snap := a.BuildSnapshot(time.Now(), BuildConfig{Limit: 10, AnomalyThreshold: 0})
	if len(snap.Items) == 0 {
		t.Error("with AnomalyThreshold=0 no suppression should occur")
	}
}

// ── Snapshot sorting ──────────────────────────────────────────────────────────

func TestAggregator_Snapshot_SortedByScoreDesc(t *testing.T) {
	a := NewAggregator(100)
	// "popular": 5 events; "rare": 2 events; "mid": 3 events
	for i := 0; i < 5; i++ {
		add(t, a, evt(fmt.Sprintf("pop-%d", i), "popular", fmt.Sprintf("a%d", i)))
	}
	for i := 0; i < 2; i++ {
		add(t, a, evt(fmt.Sprintf("rare-%d", i), "rare", fmt.Sprintf("b%d", i)))
	}
	for i := 0; i < 3; i++ {
		add(t, a, evt(fmt.Sprintf("mid-%d", i), "mid", fmt.Sprintf("c%d", i)))
	}

	snap := a.BuildSnapshot(time.Now(), buildCfg(10, nil))
	if len(snap.Items) != 3 {
		t.Fatalf("want 3 items, got %d", len(snap.Items))
	}
	if snap.Items[0].ExactKey != "popular" {
		t.Errorf("rank 1 = %q, want popular", snap.Items[0].ExactKey)
	}
	if snap.Items[1].ExactKey != "mid" {
		t.Errorf("rank 2 = %q, want mid", snap.Items[1].ExactKey)
	}
	if snap.Items[2].ExactKey != "rare" {
		t.Errorf("rank 3 = %q, want rare", snap.Items[2].ExactKey)
	}
}

func TestAggregator_Snapshot_RankAssigned(t *testing.T) {
	a := NewAggregator(10)
	for i := 0; i < 3; i++ {
		add(t, a, evt(fmt.Sprintf("e%d", i), fmt.Sprintf("key%d", i), "actor"))
	}
	snap := a.BuildSnapshot(time.Now(), buildCfg(10, nil))
	for i, item := range snap.Items {
		if item.Rank != i+1 {
			t.Errorf("item[%d].Rank = %d, want %d", i, item.Rank, i+1)
		}
	}
}

func TestAggregator_Snapshot_TieBreakLexicographic(t *testing.T) {
	a := NewAggregator(10)
	// Both keys get exactly 1 event → equal score; expect lexicographic order.
	add(t, a, evt("e1", "zzz", "a1"))
	add(t, a, evt("e2", "aaa", "a2"))

	snap := a.BuildSnapshot(time.Now(), buildCfg(10, nil))
	if len(snap.Items) < 2 {
		t.Fatal("need at least 2 items")
	}
	if snap.Items[0].ExactKey != "aaa" {
		t.Errorf("tie-break: first = %q, want aaa", snap.Items[0].ExactKey)
	}
}

// ── Limit handling ────────────────────────────────────────────────────────────

func TestAggregator_Snapshot_LimitTruncates(t *testing.T) {
	a := NewAggregator(10)
	for i := 0; i < 20; i++ {
		add(t, a, evt(fmt.Sprintf("e%d", i), fmt.Sprintf("key%d", i), fmt.Sprintf("actor%d", i)))
	}
	snap := a.BuildSnapshot(time.Now(), buildCfg(5, nil))
	if len(snap.Items) != 5 {
		t.Errorf("limit=5: got %d items, want 5", len(snap.Items))
	}
}

func TestAggregator_Snapshot_LimitZeroMeansUnlimited(t *testing.T) {
	a := NewAggregator(10)
	for i := 0; i < 15; i++ {
		add(t, a, evt(fmt.Sprintf("e%d", i), fmt.Sprintf("key%d", i), fmt.Sprintf("actor%d", i)))
	}
	snap := a.BuildSnapshot(time.Now(), buildCfg(0, nil))
	if len(snap.Items) != 15 {
		t.Errorf("limit=0 (unlimited): got %d items, want 15", len(snap.Items))
	}
}

// ── LoadSnapshot / GetSnapshot ────────────────────────────────────────────────

func TestAggregator_LoadGetSnapshot(t *testing.T) {
	a := NewAggregator(3)

	snap := model.TrendSnapshot{
		SnapshotID: "snap_test",
		Items:      []model.TrendItem{{Rank: 1, Query: "iphone", Score: 10}},
	}
	a.LoadSnapshot(snap)

	got := a.GetSnapshot()
	if got == nil {
		t.Fatal("GetSnapshot returned nil")
	}
	if got.SnapshotID != "snap_test" {
		t.Errorf("SnapshotID = %q, want snap_test", got.SnapshotID)
	}
	if len(got.Items) != 1 || got.Items[0].Query != "iphone" {
		t.Errorf("unexpected items: %+v", got.Items)
	}
}

func TestAggregator_GetSnapshot_NeverNil(t *testing.T) {
	a := NewAggregator(3)
	if a.GetSnapshot() == nil {
		t.Error("GetSnapshot must never return nil before any LoadSnapshot")
	}
}

// ── Snapshot metadata ─────────────────────────────────────────────────────────

func TestAggregator_BuildSnapshot_Metadata(t *testing.T) {
	a := NewAggregator(3)
	now := time.Now()
	cfg := BuildConfig{
		SnapshotID:        "snap_abc",
		WindowSec:         300,
		MatchMode:         "exact",
		ClassifierVersion: "rule-based-v1",
		StopListVersion:   7,
		AntiAbuseVersion:  "v1.burst10.actor3",
		Limit:             10,
	}
	snap := a.BuildSnapshot(now, cfg)

	if snap.SnapshotID != "snap_abc" {
		t.Errorf("SnapshotID = %q", snap.SnapshotID)
	}
	if snap.WindowSec != 300 {
		t.Errorf("WindowSec = %d", snap.WindowSec)
	}
	if snap.MatchMode != "exact" {
		t.Errorf("MatchMode = %q", snap.MatchMode)
	}
	if snap.StopListVersion != 7 {
		t.Errorf("StopListVersion = %d", snap.StopListVersion)
	}
	wantFrom := now.Add(-300 * time.Second)
	if !snap.WindowFrom.Equal(wantFrom) {
		t.Errorf("WindowFrom = %v, want %v", snap.WindowFrom, wantFrom)
	}
}

// ── Empty snapshot ────────────────────────────────────────────────────────────

func TestAggregator_EmptySnapshot_HasEmptyItems(t *testing.T) {
	a := NewAggregator(3)
	snap := a.BuildSnapshot(time.Now(), buildCfg(10, nil))
	if snap.Items == nil {
		t.Error("Items must be non-nil even when empty")
	}
	if len(snap.Items) != 0 {
		t.Errorf("empty aggregator: want 0 items, got %d", len(snap.Items))
	}
}
