package storage

import (
	"context"
	"time"

	"go.mongodb.org/mongo-driver/mongo"

	"github.com/kirillkrasnov2109/TestWBProject/internal/model"
)

// suppressedQueryDoc is the MongoDB document shape for the suppressed_queries
// collection. It is intentionally separate from model.SearchEventRaw so the
// collection schema can evolve independently of the event contract.
type suppressedQueryDoc struct {
	EventID      string    `bson:"_id"`
	RawQuery     string    `bson:"raw_query"`
	ExactKey     string    `bson:"exact_key"`
	ActorKey     string    `bson:"actor_key"`
	Source       string    `bson:"source,omitempty"`
	Region       string    `bson:"region,omitempty"`
	Reason       string    `bson:"reason"`
	SuppressedAt time.Time `bson:"suppressed_at"`
}

// SuppressedQueriesRepository logs events dropped by the abuse limiter or
// stop-list so analysts can audit and tune suppression rules.
type SuppressedQueriesRepository struct {
	coll *mongo.Collection
}

func NewSuppressedQueriesRepository(db *mongo.Database) *SuppressedQueriesRepository {
	return &SuppressedQueriesRepository{coll: db.Collection("suppressed_queries")}
}

// InsertSuppressed records a suppressed event. exactKey is the normalised
// query key (available at the call site from SearchEventClassified.ExactKey).
// Duplicate event_ids are silently dropped for idempotency.
func (r *SuppressedQueriesRepository) InsertSuppressed(
	ctx context.Context,
	e model.SearchEventRaw,
	exactKey string,
	reason string,
) error {
	doc := suppressedQueryDoc{
		EventID:      e.EventID,
		RawQuery:     e.Query,
		ExactKey:     exactKey,
		ActorKey:     e.ActorKey(),
		Source:       e.Source,
		Region:       e.Region,
		Reason:       reason,
		SuppressedAt: time.Now(),
	}
	_, err := r.coll.InsertOne(ctx, doc)
	if mongo.IsDuplicateKeyError(err) {
		return nil
	}
	return err
}
