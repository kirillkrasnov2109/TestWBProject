package model

import "time"

// ── TrendItem ─────────────────────────────────────────────────────────────────

// TrendItem is one entry in a TrendSnapshot's ranked list.
type TrendItem struct {
	// Rank is the 1-based position in the sorted list (1 = most popular).
	Rank int `json:"rank" bson:"rank"`

	// Query is the human-readable display string served to the widget.
	// For exact-match mode this equals ExactKey; for lemma mode it may be
	// the most-frequent surface form of the lemma group.
	Query string `json:"query" bson:"query"`

	// ExactKey is the canonical normalised key used for counting and
	// stop-list matching.
	ExactKey string `json:"exact_key" bson:"exact_key"`

	// Score is the computed ranking score.
	// In the current implementation: Score = float64(RawCount).
	// Reserved for future decay-weighted or recency-boosted scoring.
	Score float64 `json:"score" bson:"score"`

	// RawCount is the total number of search events within the window.
	RawCount int64 `json:"raw_count" bson:"raw_count"`

	// UniqueActors is the number of distinct actor_key values that
	// contributed to this query's count.
	// 0 means unique-actor tracking is not yet implemented.
	UniqueActors int64 `json:"unique_actors" bson:"unique_actors"`
}

// ── TrendSnapshot ─────────────────────────────────────────────────────────────

// TrendSnapshot is the pre-computed, immutable Top-K list stored in
// aggregator.SnapshotStore and served by GET /v1/trends.
//
// It is also persisted to the trend_snapshots MongoDB collection so that
// analysts can replay what the widget showed at any point in time.
type TrendSnapshot struct {
	// SnapshotID uniquely identifies this build.
	// Format: "snap_<unix_nano>" — simple, sortable, no extra dependencies.
	SnapshotID string `json:"snapshot_id" bson:"_id"`

	// GeneratedAt is the wall-clock time the snapshot was built.
	GeneratedAt time.Time `json:"generated_at" bson:"generated_at"`

	// WindowSec is the configured sliding-window duration in seconds (e.g. 300).
	WindowSec int `json:"window_sec" bson:"window_sec"`

	// WindowFrom / WindowTo define the approximate time range covered.
	WindowFrom time.Time `json:"window_from" bson:"window_from"`
	WindowTo   time.Time `json:"window_to"   bson:"window_to"`

	// MatchMode describes the grouping strategy used to build this snapshot.
	// "exact"  — queries are grouped by ExactKey (normalised text).
	// "lemma"  — queries are grouped by LemmaKey (semantically equivalent).
	MatchMode string `json:"match_mode" bson:"match_mode"`

	// ClassifierVersion is the version string of the Classifier that produced
	// the classified events counted in this snapshot.
	ClassifierVersion string `json:"classifier_version" bson:"classifier_version"`

	// StopListVersion is the monotonic version counter of the in-memory
	// stop-list Matcher at the time the snapshot was built. Allows auditors
	// to correlate which words were excluded.
	StopListVersion int64 `json:"stop_list_version" bson:"stop_list_version"`

	// AntiAbuseVersion identifies the abuse-limiter configuration in effect
	// during the window (e.g. "v1.burst10.actor5").
	AntiAbuseVersion string `json:"anti_abuse_version" bson:"anti_abuse_version"`

	// Items is the ranked list; len(Items) ≤ TopK configured at startup.
	Items []TrendItem `json:"items" bson:"items"`
}
