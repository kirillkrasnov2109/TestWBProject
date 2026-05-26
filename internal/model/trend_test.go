package model

import (
	"encoding/json"
	"testing"
	"time"
)

func TestTrendSnapshot_JSON_RoundTrip(t *testing.T) {
	snap := TrendSnapshot{
		SnapshotID:        "snap_123",
		GeneratedAt:       time.Now().UTC().Truncate(time.Millisecond),
		WindowSec:         300,
		WindowFrom:        time.Now().Add(-5 * time.Minute).UTC().Truncate(time.Millisecond),
		WindowTo:          time.Now().UTC().Truncate(time.Millisecond),
		MatchMode:         "exact",
		ClassifierVersion: "v1.0.0",
		StopListVersion:   12,
		AntiAbuseVersion:  "v1.burst10.actor5",
		Items: []TrendItem{
			{Rank: 1, Query: "кроссовки", ExactKey: "кроссовки", Score: 100, RawCount: 100, UniqueActors: 0},
			{Rank: 2, Query: "ноутбук", ExactKey: "ноутбук", Score: 80, RawCount: 80, UniqueActors: 0},
		},
	}

	b, err := json.Marshal(snap)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}

	var decoded TrendSnapshot
	if err = json.Unmarshal(b, &decoded); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}

	if decoded.SnapshotID != snap.SnapshotID {
		t.Errorf("SnapshotID: want %q got %q", snap.SnapshotID, decoded.SnapshotID)
	}
	if decoded.WindowSec != snap.WindowSec {
		t.Errorf("WindowSec: want %d got %d", snap.WindowSec, decoded.WindowSec)
	}
	if decoded.StopListVersion != snap.StopListVersion {
		t.Errorf("StopListVersion: want %d got %d", snap.StopListVersion, decoded.StopListVersion)
	}
	if len(decoded.Items) != 2 {
		t.Fatalf("Items: want 2, got %d", len(decoded.Items))
	}
	if decoded.Items[0].Rank != 1 {
		t.Errorf("Items[0].Rank: want 1, got %d", decoded.Items[0].Rank)
	}
}

func TestTrendItem_JSON_Tags(t *testing.T) {
	item := TrendItem{
		Rank:         1,
		Query:        "телефон",
		ExactKey:     "телефон",
		Score:        42.5,
		RawCount:     42,
		UniqueActors: 10,
	}
	b, _ := json.Marshal(item)
	s := string(b)

	for _, key := range []string{
		`"rank"`, `"query"`, `"exact_key"`, `"score"`,
		`"raw_count"`, `"unique_actors"`,
	} {
		if !containsStr(s, key) {
			t.Errorf("JSON output must contain key %s; got: %s", key, s)
		}
	}
}

func TestTrendSnapshot_EmptyItems(t *testing.T) {
	snap := TrendSnapshot{
		SnapshotID: "snap_empty",
		Items:      []TrendItem{},
	}
	b, err := json.Marshal(snap)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	var decoded TrendSnapshot
	if err = json.Unmarshal(b, &decoded); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if decoded.Items == nil {
		t.Error("Items should not be nil after round-trip (should be empty slice)")
	}
	if len(decoded.Items) != 0 {
		t.Errorf("expected 0 items, got %d", len(decoded.Items))
	}
}
