package consumer

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	kafka "github.com/segmentio/kafka-go"
	"go.uber.org/zap"

	"github.com/kirillkrasnov2109/TestWBProject/internal/classify"
	"github.com/kirillkrasnov2109/TestWBProject/internal/metrics"
	"github.com/kirillkrasnov2109/TestWBProject/internal/model"
)

// ErrSkipMessage — постоянно невалидное сообщение: нужно скипнуть (commit) без повтора.
var ErrSkipMessage = errors.New("skip message")

// _-------------------
// Интерфейсы зависимостей
// _-------------------

type RawWriter interface {
	InsertRaw(ctx context.Context, e model.SearchEventRaw) error
}

type ClassifiedWriter interface {
	InsertClassified(ctx context.Context, e model.SearchEventClassified) error
}

// EventRecorder добавляет событие в горячий агрегатор.
// Определён здесь, чтобы не создавать циклический импорт с пакетом aggregator.
type EventRecorder interface {
	AddEvent(ctx context.Context, e model.SearchEventClassified) error
}

// _-------------------
// Pipeline
// _-------------------

type PipelineConfig struct {
	Classifier *classify.Classifier
	RawLogs    RawWriter
	ClassLogs  ClassifiedWriter
	Recorder   EventRecorder
	Logger     *zap.Logger
}

// Pipeline выполняет полный цикл обработки одного Kafka-сообщения:
// decode → validate → persist raw → classify → persist classified → add to aggregator.
//
// ErrSkipMessage — постоянный сбой (bad JSON, пустой запрос), смещение коммитируется.
// Любая другая ошибка — транзиентная (MongoDB недоступна), смещение не коммитируется.
type Pipeline struct {
	cfg PipelineConfig
}

func NewPipeline(cfg PipelineConfig) *Pipeline {
	return &Pipeline{cfg: cfg}
}

func (p *Pipeline) Process(ctx context.Context, msg kafka.Message) error {
	var e model.SearchEventRaw
	if err := json.Unmarshal(msg.Value, &e); err != nil {
		metrics.RawEventsInvalid.Inc()
		p.cfg.Logger.Warn("json decode failed",
			zap.Int("partition", msg.Partition),
			zap.Int64("offset", msg.Offset),
			zap.Error(err),
		)
		return ErrSkipMessage
	}

	if e.OccurredAt.IsZero() {
		e.OccurredAt = msg.Time
	}
	if e.OccurredAt.IsZero() {
		e.OccurredAt = time.Now()
	}

	if err := e.Validate(); err != nil {
		metrics.RawEventsInvalid.Inc()
		p.cfg.Logger.Warn("event validation failed",
			zap.String("event_id", e.EventID),
			zap.Error(err),
		)
		return ErrSkipMessage
	}

	if err := p.cfg.RawLogs.InsertRaw(ctx, e); err != nil {
		// InsertRaw подавляет ошибки дубликата ключа — идемпотентность при повторной доставке.
		metrics.MongoWriteErrors.Inc()
		p.cfg.Logger.Error("raw insert failed — will retry",
			zap.String("event_id", e.EventID),
			zap.Error(err),
		)
		return err
	}
	metrics.RawEventsWrittenToMongo.Inc()

	metrics.ClassifierProcessed.Inc()
	t0Cls := time.Now()
	classified := p.cfg.Classifier.Classify(e)
	metrics.ClassifierLatency.Observe(time.Since(t0Cls).Seconds())

	if classified == nil {
		metrics.ClassifierFailed.Inc()
		p.cfg.Logger.Warn("classifier returned nil — skipping event",
			zap.String("event_id", e.EventID),
		)
		return ErrSkipMessage
	}

	if err := p.cfg.ClassLogs.InsertClassified(ctx, *classified); err != nil {
		metrics.MongoWriteErrors.Inc()
		p.cfg.Logger.Error("classified insert failed — will retry",
			zap.String("event_id", e.EventID),
			zap.Error(err),
		)
		return err
	}
	metrics.ClassifiedEventsWrittenToMongo.Inc()

	// HotStorageEventsAdded инкрементируется внутри Aggregator.AddEvent (только для не-дублей).
	if err := p.cfg.Recorder.AddEvent(ctx, *classified); err != nil {
		p.cfg.Logger.Error("aggregator AddEvent failed — will retry",
			zap.String("event_id", e.EventID),
			zap.Error(err),
		)
		return err
	}

	return nil
}
