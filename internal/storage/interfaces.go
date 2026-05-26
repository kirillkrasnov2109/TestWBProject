package storage

import (
	"context"

	"github.com/kirillkrasnov2109/TestWBProject/internal/model"
)

// RawLogsStore is the write-side contract for the raw_search_logs collection.
type RawLogsStore interface {
	InsertRaw(ctx context.Context, e model.SearchEventRaw) error
}

// ClassifiedLogsStore is the write-side contract for the classified_search_logs collection.
type ClassifiedLogsStore interface {
	InsertClassified(ctx context.Context, e model.SearchEventClassified) error
}

// SnapshotsStore is the read/write contract for the trend_snapshots collection.
type SnapshotsStore interface {
	SaveSnapshot(ctx context.Context, snap model.TrendSnapshot) error
	GetLatestSnapshot(ctx context.Context, matchMode string) (*model.TrendSnapshot, error)
}

// SuppressedQueriesStore is the write-side contract for the suppressed_queries collection.
type SuppressedQueriesStore interface {
	InsertSuppressed(ctx context.Context, e model.SearchEventRaw, exactKey string, reason string) error
}

// compile-time checks: concrete repositories must satisfy their interfaces.
var (
	_ RawLogsStore           = (*RawLogsRepository)(nil)
	_ ClassifiedLogsStore    = (*ClassifiedLogsRepository)(nil)
	_ SnapshotsStore         = (*SnapshotsRepository)(nil)
	_ SuppressedQueriesStore = (*SuppressedQueriesRepository)(nil)
)
