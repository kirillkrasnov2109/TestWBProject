package aggregator

// bucket holds event data for a single one-second time slot.
// Not thread-safe on its own; synchronisation is handled by Aggregator.
type bucket struct {
	rawCounts map[string]int64            // exact_key → event count
	actorRaw  map[string]map[string]int64 // exact_key → actor_key → count
	eventIDs  []string                    // event IDs for dedupSet cleanup on expiry
}

func newBucket() *bucket {
	return &bucket{
		rawCounts: make(map[string]int64, 64),
		actorRaw:  make(map[string]map[string]int64, 16),
	}
}

func (b *bucket) reset() {
	clear(b.rawCounts)
	clear(b.actorRaw)
	b.eventIDs = b.eventIDs[:0]
}
