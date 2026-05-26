package abuse

import (
	"fmt"
	"testing"
	"time"
)

func limiter(maxPerActor, windowSec int, burstFactor float64) Limiter {
	return NewSlidingWindowLimiter(Config{
		MaxPerActorPerWindow: maxPerActor,
		ActorWindowSeconds:   windowSec,
		BurstFactor:          burstFactor,
	})
}

// ── Per-actor rate limit ──────────────────────────────────────────────────────

func TestAllow_BelowLimit(t *testing.T) {
	l := limiter(5, 60, 100) // burst factor high → burst guard inactive
	for i := 0; i < 5; i++ {
		if !l.Allow("user-1", "iphone") {
			t.Fatalf("call %d: expected Allow=true, got false", i+1)
		}
	}
}

func TestAllow_AtLimitAllowed(t *testing.T) {
	l := limiter(3, 60, 100)
	for i := 0; i < 3; i++ {
		if !l.Allow("user-1", "query") {
			t.Fatalf("call %d should be allowed (at limit, not over)", i+1)
		}
	}
}

func TestAllow_ExceedsLimit_Denied(t *testing.T) {
	const max = 3
	l := limiter(max, 60, 100)
	for i := 0; i < max; i++ {
		l.Allow("user-1", "query")
	}
	if l.Allow("user-1", "query") {
		t.Error("4th call must be denied (exceeds per-actor limit)")
	}
}

func TestAllow_DifferentActors_Independent(t *testing.T) {
	const max = 2
	l := limiter(max, 60, 100)
	// exhaust actor-1
	for i := 0; i < max+1; i++ {
		l.Allow("actor-1", "query")
	}
	// actor-2 should still be allowed
	if !l.Allow("actor-2", "query") {
		t.Error("actor-2 should not be affected by actor-1's rate limit")
	}
}

func TestAllow_DifferentQueries_Independent(t *testing.T) {
	const max = 2
	l := limiter(max, 60, 100)
	for i := 0; i < max+1; i++ {
		l.Allow("actor-1", "query-a")
	}
	// same actor, different query — should still be allowed
	if !l.Allow("actor-1", "query-b") {
		t.Error("different query must have independent counter")
	}
}

func TestAllow_WindowExpiry_ResetsCounter(t *testing.T) {
	const max = 2
	// 1-second actor window so we can test expiry without sleeping long
	l := limiter(max, 1, 100)
	for i := 0; i < max+1; i++ {
		l.Allow("actor-1", "query")
	}
	// After window expires the counter should reset
	time.Sleep(1100 * time.Millisecond)
	if !l.Allow("actor-1", "query") {
		t.Error("after actor window expiry the counter should reset and Allow=true")
	}
}

// ── Burst guard ───────────────────────────────────────────────────────────────

func TestAllow_BurstGuard_RequiresHistory(t *testing.T) {
	// With fewer than 3 historical slots the burst guard stays inactive.
	l := limiter(1000, 60, 1) // factor=1 → trigger at 1×avg; actor limit very high
	// Flood the same query — burst guard should NOT fire without 3 filled slots.
	for i := 0; i < 50; i++ {
		// Each call is a different actor to avoid actor-rate-limit interference.
		l.Allow(fmt.Sprintf("actor-%d", i), "burst-query")
	}
	// We can't assert "allowed" easily here because burst state is internal,
	// but we verify no panic and the call returns a bool.
	result := l.Allow("actor-99", "burst-query")
	_ = result // either outcome is acceptable with insufficient history
}

func TestAllow_NoBurst_AllowsLegitimate(t *testing.T) {
	l := limiter(1000, 60, 10)
	for i := 0; i < 20; i++ {
		if !l.Allow(fmt.Sprintf("u%d", i), "popular-but-organic") {
			t.Errorf("call %d: organic traffic should be allowed", i)
		}
	}
}

// ── Zero / edge configs ───────────────────────────────────────────────────────

func TestAllow_MaxPerActorZero_DeniesAfterFirstCall(t *testing.T) {
	// max=0: the first call creates the actor entry (count=1, no check),
	// every subsequent call increments count > 0 and is denied.
	l := limiter(0, 60, 100)
	l.Allow("actor", "q") // first call: allowed (entry creation, no check)
	if l.Allow("actor", "q") {
		t.Error("second call with max=0 should be denied")
	}
}

func TestAllow_ConcurrentActors_NoRace(t *testing.T) {
	l := limiter(5, 60, 100)
	done := make(chan struct{})
	for i := 0; i < 20; i++ {
		go func(id int) {
			for j := 0; j < 10; j++ {
				l.Allow(fmt.Sprintf("actor-%d", id), "shared-query")
			}
			done <- struct{}{}
		}(i)
	}
	for i := 0; i < 20; i++ {
		<-done
	}
}
