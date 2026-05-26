package aggregator

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/kirillkrasnov2109/TestWBProject/internal/model"
)

// BenchmarkGetSnapshot measures the hot read path: a single atomic.Load.
// This is what GET /v1/trends executes for trend data (before JSON encode).
func BenchmarkGetSnapshot(b *testing.B) {
	a := NewAggregator(5)
	items := make([]model.TrendItem, 100)
	for i := range items {
		items[i] = model.TrendItem{Rank: i + 1, Query: fmt.Sprintf("query-%d", i), Score: float64(100 - i)}
	}
	a.LoadSnapshot(model.TrendSnapshot{Items: items})

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			_ = a.GetSnapshot()
		}
	})
}

// BenchmarkAddEvent measures the write path under concurrency.
// Each goroutine uses unique event IDs to avoid hitting the dedup path.
func BenchmarkAddEvent(b *testing.B) {
	a := NewAggregator(5)
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			e := model.SearchEventClassified{
				EventID:  fmt.Sprintf("bench-%d-%d", b.N, i),
				ExactKey: fmt.Sprintf("query-%d", i%200), // 200 distinct keys
				ActorKey: fmt.Sprintf("actor-%d", i%50),
			}
			_ = a.AddEvent(context.Background(), e)
			i++
		}
	})
}

// BenchmarkAddEvent_Dedup measures the fast-path for duplicate event IDs.
// All goroutines attempt to insert the same event ID, hitting the dedup check.
func BenchmarkAddEvent_Dedup(b *testing.B) {
	a := NewAggregator(5)
	// pre-insert the event so subsequent calls all hit the dedup branch
	_ = a.AddEvent(context.Background(), model.SearchEventClassified{
		EventID: "fixed-id", ExactKey: "q", ActorKey: "a",
	})
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			_ = a.AddEvent(context.Background(), model.SearchEventClassified{
				EventID: "fixed-id", ExactKey: "q", ActorKey: "a",
			})
		}
	})
}

// BenchmarkBuildSnapshot measures snapshot construction with a realistic
// number of distinct queries already in the hot window.
func BenchmarkBuildSnapshot(b *testing.B) {
	const uniqueQueries = 1000
	a := NewAggregator(5)

	for i := 0; i < uniqueQueries; i++ {
		for actor := 0; actor < 3; actor++ {
			_ = a.AddEvent(context.Background(), model.SearchEventClassified{
				EventID:  fmt.Sprintf("e-%d-%d", i, actor),
				ExactKey: fmt.Sprintf("query-%d", i),
				ActorKey: fmt.Sprintf("actor-%d", actor),
			})
		}
	}

	cfg := BuildConfig{
		SnapshotID:       "bench",
		WindowSec:        300,
		MatchMode:        "exact",
		Limit:            100,
		AnomalyThreshold: 50,
	}
	now := time.Now()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = a.BuildSnapshot(now, cfg)
	}
}

// BenchmarkBuildSnapshot_WithStopList measures snapshot construction when
// 10% of queries are filtered by the stop-list predicate.
func BenchmarkBuildSnapshot_WithStopList(b *testing.B) {
	const uniqueQueries = 1000
	a := NewAggregator(5)

	for i := 0; i < uniqueQueries; i++ {
		_ = a.AddEvent(context.Background(), model.SearchEventClassified{
			EventID:  fmt.Sprintf("e-%d", i),
			ExactKey: fmt.Sprintf("query-%d", i),
			ActorKey: "actor-1",
		})
	}

	cfg := BuildConfig{
		WindowSec: 300,
		Limit:     100,
		Exclude: func(key string) bool {
			// Simulate ~10% stop-list hit rate.
			var n int
			fmt.Sscanf(key, "query-%d", &n)
			return n%10 == 0
		},
	}
	now := time.Now()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = a.BuildSnapshot(now, cfg)
	}
}
