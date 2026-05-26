package storage

import (
	"context"

	"go.mongodb.org/mongo-driver/mongo"

	"github.com/kirillkrasnov2109/TestWBProject/internal/model"
)

// RawLogsRepository writes SearchEventRaw documents to the raw_search_logs
// MongoDB collection. Indexes are created separately by EnsureMongoIndexes.
type RawLogsRepository struct {
	coll *mongo.Collection
}

func NewRawLogsRepository(db *mongo.Database) *RawLogsRepository {
	return &RawLogsRepository{coll: db.Collection("raw_search_logs")}
}

// InsertRaw saves a raw event. The event_id field maps to _id, making writes
// idempotent: a duplicate key error means the document is already stored and
// is treated as success so the pipeline is never blocked by a re-delivery.
func (r *RawLogsRepository) InsertRaw(ctx context.Context, e model.SearchEventRaw) error {
	_, err := r.coll.InsertOne(ctx, e)
	if mongo.IsDuplicateKeyError(err) {
		return nil
	}
	return err
}
