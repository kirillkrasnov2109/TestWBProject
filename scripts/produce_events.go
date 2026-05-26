// produce_events.go is a standalone load-generator that publishes synthetic
// search events into Redpanda / Kafka for local integration testing.
//
// Usage:
//
//	go run ./scripts/produce_events.go [flags]
//
// Flags:
//
//	-brokers   comma-separated broker list       (default: localhost:9092)
//	-topic     target topic                       (default: search.events.raw)
//	-rate      events per second                  (default: 200)
//	-count     stop after N events; 0 = unlimited (default: 0)
//	-users     distinct simulated user IDs        (default: 100)
//	-duration  stop after duration; 0 = unlimited (default: 0)
//
// The event payload matches internal/model.SearchEventRaw JSON tags so that
// the consumer pipeline can decode and validate it without modification.
package main

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	mathrand "math/rand"
	"os"
	"os/signal"
	"sync/atomic"
	"time"

	kafka "github.com/segmentio/kafka-go"
)

// searchEventRaw mirrors the JSON contract of internal/model.SearchEventRaw.
// Kept here so the script has no import dependency on the service package.
type searchEventRaw struct {
	EventID      string    `json:"event_id"`
	OccurredAt   time.Time `json:"occurred_at"`
	Query        string    `json:"query"`
	UserIDHash   string    `json:"user_id_hash,omitempty"`
	SessionID    string    `json:"session_id,omitempty"`
	DeviceIDHash string    `json:"device_id_hash,omitempty"`
	IPHash       string    `json:"ip_hash,omitempty"`
	Source       string    `json:"source,omitempty"`
	Region       string    `json:"region,omitempty"`
}

// ── synthetic corpus ──────────────────────────────────────────────────────────

// queries contains a realistic mix of Russian marketplace search terms.
// A small set of "hot" queries appears repeatedly to drive visible trends.
var queries = []string{
	// hot — these will surface in trends
	"кроссовки найк", "кроссовки найк", "кроссовки найк",
	"iphone 15 pro", "iphone 15 pro", "iphone 15 pro",
	"наушники беспроводные", "наушники беспроводные",
	"платье летнее", "платье летнее",
	"ноутбук игровой", "ноутбук игровой",
	// long tail
	"телефон samsung", "джинсы мужские", "куртка зимняя",
	"планшет apple", "крем увлажняющий", "кофе молотый",
	"диван угловой", "велосипед горный", "игрушки для детей",
	"телевизор 55 дюймов", "шампунь для волос", "кроссовки адидас",
	"часы мужские", "сумка женская", "рюкзак школьный",
	"блендер стационарный", "холодильник двухкамерный", "пылесос беспроводной",
	"мультиварка redmond", "кроссовки puma", "духи женские",
	"гантели разборные", "смартфон xiaomi", "airpods pro",
}

var sources = []string{"web", "mobile", "api"}
var regions = []string{"RU", "KZ", "BY", "UA"}

// ── main ──────────────────────────────────────────────────────────────────────

func main() {
	brokers := flag.String("brokers", "localhost:9092", "comma-separated Kafka/Redpanda brokers")
	topic := flag.String("topic", "search.events.raw", "target topic")
	rate := flag.Int("rate", 200, "events per second")
	count := flag.Int64("count", 0, "stop after N events (0 = unlimited)")
	users := flag.Int("users", 100, "number of distinct simulated users")
	dur := flag.Duration("duration", 0, "stop after duration (0 = unlimited)")
	flag.Parse()

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt)
	defer cancel()

	if *dur > 0 {
		var stopFn context.CancelFunc
		ctx, stopFn = context.WithTimeout(ctx, *dur)
		defer stopFn()
	}

	w := &kafka.Writer{
		Addr:         kafka.TCP(*brokers),
		Topic:        *topic,
		Balancer:     &kafka.LeastBytes{},
		BatchSize:    128,
		BatchTimeout: 20 * time.Millisecond,
	}
	defer func() { _ = w.Close() }()

	interval := time.Second / time.Duration(*rate)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	var sent atomic.Int64

	// Periodic stats log.
	go func() {
		t := time.NewTicker(5 * time.Second)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				log.Printf("produced %d events", sent.Load())
			}
		}
	}()

	log.Printf("starting: brokers=%s topic=%s rate=%d/s users=%d count=%d",
		*brokers, *topic, *rate, *users, *count)

	for {
		select {
		case <-ctx.Done():
			log.Printf("done — total produced: %d", sent.Load())
			return
		case <-ticker.C:
			n := sent.Load()
			if *count > 0 && n >= *count {
				log.Printf("reached count=%d — stopping", *count)
				return
			}

			e := newEvent(*users)
			b, err := json.Marshal(e)
			if err != nil {
				log.Printf("marshal error: %v", err)
				continue
			}
			if err = w.WriteMessages(ctx, kafka.Message{
				Key:   []byte(e.UserIDHash), // route same user to same partition
				Value: b,
			}); err != nil {
				if ctx.Err() != nil {
					return
				}
				log.Printf("write error: %v", err)
				continue
			}
			sent.Add(1)
		}
	}
}

func newEvent(numUsers int) searchEventRaw {
	userIdx := mathrand.Intn(numUsers)
	return searchEventRaw{
		EventID:    newUUID(),
		OccurredAt: time.Now().UTC(),
		Query:      queries[mathrand.Intn(len(queries))],
		UserIDHash: fmt.Sprintf("%064x", userIdx), // deterministic hash per simulated user
		SessionID:  fmt.Sprintf("sess_%08x", mathrand.Int63n(10_000_000)),
		IPHash:     fmt.Sprintf("%064x", mathrand.Int63()),
		Source:     sources[mathrand.Intn(len(sources))],
		Region:     regions[mathrand.Intn(len(regions))],
	}
}

// newUUID generates a random UUID v4.
func newUUID() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	b[6] = (b[6] & 0x0f) | 0x40 // version 4
	b[8] = (b[8] & 0x3f) | 0x80 // variant bits
	return fmt.Sprintf("%08x-%04x-%04x-%04x-%012x",
		b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}
