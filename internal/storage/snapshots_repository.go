package storage

import (
	"context"
	"errors"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"

	"github.com/kirillkrasnov2109/TestWBProject/internal/model"
)

// SnapshotsRepository persists and retrieves pre-computed Top-K snapshots
// from the trend_snapshots MongoDB collection.
//
// This repository is NOT on the GET /v1/trends hot path — the in-memory
// SnapshotStore (atomic.Pointer) handles live reads. This repository serves
// cold analytics, historical replay, and cold-start recovery.
type SnapshotsRepository struct {
	coll *mongo.Collection
}

func NewSnapshotsRepository(db *mongo.Database) *SnapshotsRepository {
	return &SnapshotsRepository{coll: db.Collection("trend_snapshots")}
}

// SaveSnapshot inserts a new snapshot. Empty snapshots (no items) are
// silently dropped — they carry no analytical value.
func (r *SnapshotsRepository) SaveSnapshot(ctx context.Context, snap model.TrendSnapshot) error {
	if len(snap.Items) == 0 {
		return nil
	}
	_, err := r.coll.InsertOne(ctx, snap)
	return err
}

// GetLatestSnapshot returns the most recently generated snapshot for the
// given matchMode, or (nil, nil) when no snapshot exists yet.
// Used for cold-start recovery: if the service restarts before the first
// snapshot build, it can serve the last persisted snapshot.
func (r *SnapshotsRepository) GetLatestSnapshot(ctx context.Context, matchMode string) (*model.TrendSnapshot, error) {
	filter := bson.D{{Key: "match_mode", Value: matchMode}}
	opts := options.FindOne().SetSort(bson.D{{Key: "generated_at", Value: -1}})

	var snap model.TrendSnapshot
	err := r.coll.FindOne(ctx, filter, opts).Decode(&snap)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &snap, nil
}
