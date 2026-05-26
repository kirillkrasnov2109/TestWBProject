//go:build ignore

// Этот пакет не используется в production. Обработка событий выполняется
// синхронно в consumer.Pipeline, которая коммитит offset только после
// успешной записи в MongoDB и добавления в агрегатор (at-least-once).
// Асинхронная архитектура Processor с каналами намеренно исключена:
// drop-on-full при полном канале нарушает at-least-once доставку.

package processor

import (
	"context"
	"sync"

	"go.uber.org/zap"

	"github.com/kirillkrasnov2109/TestWBProject/internal/abuse"
	"github.com/kirillkrasnov2109/TestWBProject/internal/aggregator"
	"github.com/kirillkrasnov2109/TestWBProject/internal/classify"
	"github.com/kirillkrasnov2109/TestWBProject/internal/metrics"
	"github.com/kirillkrasnov2109/TestWBProject/internal/model"
)

// Interfaces are defined here to keep the processor package free of the
// storage package, preventing a direct dependency on MongoDB / PostgreSQL.
// The concrete implementations in internal/storage satisfy these interfaces.

// RawLogsWriter is the write side of the raw_search_logs collection.
type RawLogsWriter interface {
	InsertRaw(ctx context.Context, e model.SearchEventRaw) error
}

// ClassifiedLogsWriter is the write side of the classified_search_logs collection.
type ClassifiedLogsWriter interface {
	InsertClassified(ctx context.Context, e model.SearchEventClassified) error
}

// SuppressedQueriesWriter is the write side of the suppressed_queries collection.
type SuppressedQueriesWriter interface {
	InsertSuppressed(ctx context.Context, e model.SearchEventRaw, exactKey string, reason string) error
}

// StopListChecker decides whether a normalised query should be excluded from trends.
// Satisfied by *stoplist.Service; defined here so the processor does not import
// the stoplist package directly.
type StopListChecker interface {
	Match(normalizedQuery string) bool
}

// Config bundles all Processor dependencies.
type Config struct {
	Classifier *classify.Classifier
	StopList   StopListChecker
	Limiter    abuse.Limiter
	Recorder   *aggregator.Aggregator

	RawLogs    RawLogsWriter
	ClassLogs  ClassifiedLogsWriter
	Suppressed SuppressedQueriesWriter

	Workers int
	Logger  *zap.Logger
}

type suppressedItem struct {
	event    model.SearchEventRaw
	exactKey string
	reason   string
}

// Processor is the event processing pipeline.
//
// Architecture (hot path in bold):
//
//	Kafka → Handle() → eventsCh → [worker pool]
//	                                    │ classify
//	                                    │ stop-list check
//	                                    │ ► Aggregator.AddEvent  ◄ hot path
//	                                    │ abuse check (cold-storage gate)
//	                                    ↓
//	                   mongoCh / classifiedCh / suppressedCh
//	                         (async, non-blocking, cold path)
type Processor struct {
	cfg          Config
	eventsCh     chan model.SearchEventRaw
	mongoCh      chan model.SearchEventRaw
	classifiedCh chan model.SearchEventClassified
	suppressedCh chan suppressedItem
}

func New(cfg Config) *Processor {
	if cfg.Workers <= 0 {
		cfg.Workers = 4
	}
	return &Processor{
		cfg:          cfg,
		eventsCh:     make(chan model.SearchEventRaw, 8_192),
		mongoCh:      make(chan model.SearchEventRaw, 4_096),
		classifiedCh: make(chan model.SearchEventClassified, 4_096),
		suppressedCh: make(chan suppressedItem, 1_024),
	}
}

// Handle is the consumer.Handler passed to the Kafka consumer.
// Non-blocking: drops the event if the internal queue is full rather than
// back-pressuring into Kafka's commit loop.
func (p *Processor) Handle(_ context.Context, e model.SearchEventRaw) {
	select {
	case p.eventsCh <- e:
	default:
		p.cfg.Logger.Warn("eventsCh full — dropping event", zap.String("event_id", e.EventID))
	}
}

// Run starts all internal goroutines and blocks until ctx is cancelled.
func (p *Processor) Run(ctx context.Context) {
	var wg sync.WaitGroup

	for i := 0; i < p.cfg.Workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			p.processLoop(ctx)
		}()
	}

	for i := 0; i < 3; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			p.mongoRawLoop(ctx)
		}()
	}
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			p.mongoClassifiedLoop(ctx)
		}()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		p.mongoSuppressedLoop(ctx)
	}()

	wg.Wait()
}

// ── hot path ─────────────────────────────────────────────────────────────────

func (p *Processor) processLoop(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case e, ok := <-p.eventsCh:
			if !ok {
				return
			}
			p.process(ctx, e)
		}
	}
}

func (p *Processor) process(ctx context.Context, e model.SearchEventRaw) {
	// Fire-and-forget cold write — never block the hot path.
	select {
	case p.mongoCh <- e:
	default:
	}

	classified := p.cfg.Classifier.Classify(e)
	if classified == nil {
		return
	}

	if p.cfg.StopList.Match(classified.NormalizedQuery) {
		metrics.StoplistFilteredQueries.Inc()
		return
	}

	// Record in the aggregator before the limiter so that raw_count includes
	// all non-stop-listed events and score is capped per actor internally.
	_ = p.cfg.Recorder.AddEvent(ctx, *classified)

	// The abuse limiter gates cold-storage writes only; it does not affect
	// what is counted in the aggregator.
	if !p.cfg.Limiter.Allow(classified.ActorKey, classified.ExactKey) {
		metrics.AntiAbuseSuppressed.Inc()
		select {
		case p.suppressedCh <- suppressedItem{
			event:    e,
			exactKey: classified.ExactKey,
			reason:   "abuse",
		}:
		default:
		}
		return
	}

	select {
	case p.classifiedCh <- *classified:
	default:
	}
}

// ── cold-storage loops ────────────────────────────────────────────────────────

func (p *Processor) mongoRawLoop(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case e := <-p.mongoCh:
			if err := p.cfg.RawLogs.InsertRaw(ctx, e); err != nil {
				p.cfg.Logger.Warn("raw log insert failed", zap.Error(err))
			}
		}
	}
}

func (p *Processor) mongoClassifiedLoop(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case e := <-p.classifiedCh:
			if err := p.cfg.ClassLogs.InsertClassified(ctx, e); err != nil {
				p.cfg.Logger.Warn("classified log insert failed", zap.Error(err))
			}
		}
	}
}

func (p *Processor) mongoSuppressedLoop(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case item := <-p.suppressedCh:
			if err := p.cfg.Suppressed.InsertSuppressed(ctx, item.event, item.exactKey, item.reason); err != nil {
				p.cfg.Logger.Warn("suppressed query insert failed", zap.Error(err))
			}
		}
	}
}
