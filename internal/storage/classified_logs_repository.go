package storage

import (
	"context"

	"go.mongodb.org/mongo-driver/mongo"

	"github.com/kirillkrasnov2109/TestWBProject/internal/model"
)

// ClassifiedLogsRepository writes SearchEventClassified documents to the
// classified_search_logs MongoDB collection.
// Indexes are created separately by EnsureMongoIndexes.
type ClassifiedLogsRepository struct {
	coll *mongo.Collection
}

func NewClassifiedLogsRepository(db *mongo.Database) *ClassifiedLogsRepository {
	return &ClassifiedLogsRepository{coll: db.Collection("classified_search_logs")}
}

// InsertClassified saves a classified event. Duplicate event_ids are silently
// dropped (idempotent at-least-once delivery).
func (r *ClassifiedLogsRepository) InsertClassified(ctx context.Context, e model.SearchEventClassified) error {
	_, err := r.coll.InsertOne(ctx, e)
	if mongo.IsDuplicateKeyError(err) {
		return nil
	}
	return err
}
