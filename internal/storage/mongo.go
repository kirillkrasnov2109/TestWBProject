package storage

import (
	"context"
	"time"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
)

// NewMongoClient dials MongoDB and verifies the connection with a ping.
// The caller is responsible for calling client.Disconnect when done.
func NewMongoClient(ctx context.Context, uri string) (*mongo.Client, error) {
	dialCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	client, err := mongo.Connect(dialCtx, options.Client().ApplyURI(uri))
	if err != nil {
		return nil, err
	}
	if err = client.Ping(dialCtx, nil); err != nil {
		_ = client.Disconnect(context.Background())
		return nil, err
	}
	return client, nil
}

// EnsureMongoIndexes creates all required indexes across every collection.
// It is idempotent — calling it on an already-indexed database is safe.
// Called once during startup after the database handle is available.
func EnsureMongoIndexes(ctx context.Context, db *mongo.Database) error {
	if err := ensureRawLogsIndexes(ctx, db.Collection("raw_search_logs")); err != nil {
		return err
	}
	if err := ensureClassifiedLogsIndexes(ctx, db.Collection("classified_search_logs")); err != nil {
		return err
	}
	if err := ensureSnapshotsIndexes(ctx, db.Collection("trend_snapshots")); err != nil {
		return err
	}
	return ensureSuppressedIndexes(ctx, db.Collection("suppressed_queries"))
}

// raw_search_logs:
//   - _id = event_id (unique, implicit)
//   - occurred_at: TTL 7 days
func ensureRawLogsIndexes(ctx context.Context, coll *mongo.Collection) error {
	_, err := coll.Indexes().CreateMany(ctx, []mongo.IndexModel{
		{
			Keys:    bson.D{{Key: "occurred_at", Value: 1}},
			Options: options.Index().SetExpireAfterSeconds(7 * 24 * 3600),
		},
	})
	return err
}

// classified_search_logs:
//   - _id = event_id (unique, implicit)
//   - occurred_at: TTL 30 days
//   - exact_key: per-key analytics
//   - category: category-level analytics
func ensureClassifiedLogsIndexes(ctx context.Context, coll *mongo.Collection) error {
	_, err := coll.Indexes().CreateMany(ctx, []mongo.IndexModel{
		{
			Keys:    bson.D{{Key: "occurred_at", Value: 1}},
			Options: options.Index().SetExpireAfterSeconds(30 * 24 * 3600),
		},
		{Keys: bson.D{{Key: "exact_key", Value: 1}}},
		{Keys: bson.D{{Key: "category", Value: 1}}},
	})
	return err
}

// trend_snapshots:
//   - (match_mode, generated_at DESC): GetLatestSnapshot fast path
//   - generated_at DESC: time-range scans
func ensureSnapshotsIndexes(ctx context.Context, coll *mongo.Collection) error {
	_, err := coll.Indexes().CreateMany(ctx, []mongo.IndexModel{
		{
			Keys: bson.D{
				{Key: "match_mode", Value: 1},
				{Key: "generated_at", Value: -1},
			},
		},
		{Keys: bson.D{{Key: "generated_at", Value: -1}}},
	})
	return err
}

// suppressed_queries:
//   - exact_key: audit by suppressed key
//   - suppressed_at: TTL 90 days
func ensureSuppressedIndexes(ctx context.Context, coll *mongo.Collection) error {
	_, err := coll.Indexes().CreateMany(ctx, []mongo.IndexModel{
		{Keys: bson.D{{Key: "exact_key", Value: 1}}},
		{
			Keys:    bson.D{{Key: "suppressed_at", Value: 1}},
			Options: options.Index().SetExpireAfterSeconds(90 * 24 * 3600),
		},
	})
	return err
}
