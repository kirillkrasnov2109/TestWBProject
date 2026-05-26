package abuse

import (
	"sync"
	"time"
)

// Limiter decides whether an incoming event should be processed or suppressed.
//
// Two independent heuristics are combined:
//  1. Per-actor rate limit — if one actor sends the same query more than
//     Config.MaxPerActorPerWindow times within the window, suppress it.
//  2. Global burst guard — if a query's volume in the current 10-second slot
//     exceeds Config.BurstFactor × the historical per-slot average, suppress.
type Limiter interface {
	// Allow returns true if the event may be counted toward the trending top.
	// actorID is typically the user_id; query is the normalised exact_key.
	Allow(actorID, query string) bool
}

// Config controls the behaviour of the sliding-window limiter.
type Config struct {
	// MaxPerActorPerWindow is the ceiling on identical (actor, query) events
	// inside the actor window duration.
	MaxPerActorPerWindow int

	// ActorWindowSeconds is the duration of the per-actor sliding window.
	ActorWindowSeconds int

	// BurstFactor: current-10s-slot count > factor × historical avg → suppress.
	BurstFactor float64
}

// --- sliding-window implementation ----------------------------------------

type actorEntry struct {
	count     int
	expiresAt time.Time
}

const (
	burstSlotDuration = 10 * time.Second
	burstNumSlots     = 30 // 30 × 10 s = 5 min history
)

type burstEntry struct {
	slots    [burstNumSlots]int64
	head     int
	headTime time.Time
	total    int64
}

type slidingWindowLimiter struct {
	mu          sync.Mutex
	cfg         Config
	actorWindow time.Duration

	actors map[string]*actorEntry  // "actorID\x00query" → window
	bursts map[string]*burstEntry  // query → burst state
}

// NewSlidingWindowLimiter returns a production Limiter.
func NewSlidingWindowLimiter(cfg Config) Limiter {
	l := &slidingWindowLimiter{
		cfg:         cfg,
		actorWindow: time.Duration(cfg.ActorWindowSeconds) * time.Second,
		actors:      make(map[string]*actorEntry, 10_000),
		bursts:      make(map[string]*burstEntry, 10_000),
	}
	go l.periodicCleanup()
	return l
}

func (l *slidingWindowLimiter) Allow(actorID, query string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()

	now := time.Now()

	// Heuristic 1: per-actor rate limit.
	aKey := actorID + "\x00" + query
	if e, ok := l.actors[aKey]; ok {
		if now.Before(e.expiresAt) {
			e.count++
			if e.count > l.cfg.MaxPerActorPerWindow {
				l.recordBurst(query, now) // still track for heuristic 2
				return false
			}
		} else {
			e.count = 1
			e.expiresAt = now.Add(l.actorWindow)
		}
	} else {
		l.actors[aKey] = &actorEntry{count: 1, expiresAt: now.Add(l.actorWindow)}
	}

	// Heuristic 2: global burst guard.
	if l.isBurst(query, now) {
		return false
	}
	return true
}

// isBurst records the event and returns true if the current slot is anomalous.
// Must be called with l.mu held.
func (l *slidingWindowLimiter) isBurst(query string, now time.Time) bool {
	slotTime := now.Truncate(burstSlotDuration)
	be := l.getOrCreateBurst(query, slotTime)

	l.advanceBurst(be, slotTime)
	be.slots[be.head]++
	be.total++

	// Need at least 3 filled historical slots before establishing a baseline.
	nonEmpty := 0
	for i, v := range be.slots {
		if i != be.head && v > 0 {
			nonEmpty++
		}
	}
	if nonEmpty < 3 {
		return false
	}

	prevTotal := be.total - be.slots[be.head]
	avg := float64(prevTotal) / float64(burstNumSlots-1)
	if avg < 1 {
		return false
	}
	return float64(be.slots[be.head]) > l.cfg.BurstFactor*avg
}

// recordBurst updates the burst counter without the Allow decision.
// Used when the actor limit already fired.
func (l *slidingWindowLimiter) recordBurst(query string, now time.Time) {
	slotTime := now.Truncate(burstSlotDuration)
	be := l.getOrCreateBurst(query, slotTime)
	l.advanceBurst(be, slotTime)
	be.slots[be.head]++
	be.total++
}

func (l *slidingWindowLimiter) getOrCreateBurst(query string, slotTime time.Time) *burstEntry {
	if be, ok := l.bursts[query]; ok {
		return be
	}
	be := &burstEntry{headTime: slotTime}
	l.bursts[query] = be
	return be
}

func (l *slidingWindowLimiter) advanceBurst(be *burstEntry, slotTime time.Time) {
	if !slotTime.After(be.headTime) {
		return
	}
	steps := int(slotTime.Sub(be.headTime) / burstSlotDuration)
	if steps >= burstNumSlots {
		be.slots = [burstNumSlots]int64{}
		be.total = 0
		be.head = 0
	} else {
		for i := 0; i < steps; i++ {
			be.head = (be.head + 1) % burstNumSlots
			be.total -= be.slots[be.head]
			be.slots[be.head] = 0
		}
	}
	be.headTime = slotTime
}

func (l *slidingWindowLimiter) periodicCleanup() {
	ticker := time.NewTicker(5 * time.Minute)
	defer ticker.Stop()
	for range ticker.C {
		l.mu.Lock()
		now := time.Now()
		for k, e := range l.actors {
			if now.After(e.expiresAt) {
				delete(l.actors, k)
			}
		}
		l.mu.Unlock()
	}
}
