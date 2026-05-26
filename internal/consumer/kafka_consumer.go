package consumer

import (
	"context"
	"errors"
	"io"
	"sync/atomic"
	"time"

	kafka "github.com/segmentio/kafka-go"
	"go.uber.org/zap"

	"github.com/kirillkrasnov2109/TestWBProject/internal/metrics"
)

// _-------------------
// Config
// _-------------------

type Config struct {
	Brokers []string
	Topic   string
	GroupID string
}

// _-------------------
// Consumer
// _-------------------

// Consumer оборачивает kafka-go Reader с ручными коммитами смещений:
// смещение коммитируется только после успешной обработки (at-least-once).
type Consumer struct {
	reader   *kafka.Reader
	pipeline *Pipeline
	logger   *zap.Logger
	started  atomic.Bool
}

// Started сообщает, запущен ли цикл потребления (Run вызван).
func (c *Consumer) Started() bool { return c.started.Load() }

func New(cfg Config, pipeline *Pipeline, logger *zap.Logger) *Consumer {
	r := kafka.NewReader(kafka.ReaderConfig{
		Brokers:  cfg.Brokers,
		Topic:    cfg.Topic,
		GroupID:  cfg.GroupID,
		MinBytes: 1,
		MaxBytes: 10 << 20, // 10 MiB за один fetch
		MaxWait:  500 * time.Millisecond,
		// CommitInterval = 0 → только ручные коммиты.
		StartOffset:    kafka.FirstOffset,
		ReadBackoffMin: 100 * time.Millisecond,
		ReadBackoffMax: 5 * time.Second,
	})
	return &Consumer{reader: r, pipeline: pipeline, logger: logger}
}

// Run блокируется до отмены ctx, передавая каждое сообщение в Pipeline.
//
// Логика коммита:
//   - Pipeline вернул nil           → commit (успешная обработка)
//   - Pipeline вернул ErrSkipMessage → commit (постоянный сбой, пропустить)
//   - Pipeline вернул другую ошибку  → не коммитить (транзиент, повторить)
func (c *Consumer) Run(ctx context.Context) error {
	c.logger.Info("kafka consumer started",
		zap.Strings("brokers", c.reader.Config().Brokers),
		zap.String("topic", c.reader.Config().Topic),
		zap.String("group", c.reader.Config().GroupID),
	)

	c.started.Store(true)

	for {
		msg, err := c.reader.FetchMessage(ctx)
		if err != nil {
			if errors.Is(err, context.Canceled) || errors.Is(err, io.EOF) {
				return nil
			}
			metrics.KafkaConsumerErrors.Inc()
			c.logger.Error("kafka fetch error", zap.Error(err))
			continue
		}

		metrics.RawEventsConsumed.Inc()

		procErr := c.pipeline.Process(ctx, msg)
		switch {
		case procErr == nil:
			if cerr := c.reader.CommitMessages(ctx, msg); cerr != nil {
				// Ошибка коммита не фатальна: событие уже в MongoDB и агрегаторе (идемпотентно).
				metrics.KafkaConsumerErrors.Inc()
				c.logger.Error("offset commit failed",
					zap.Int("partition", msg.Partition),
					zap.Int64("offset", msg.Offset),
					zap.Error(cerr),
				)
			}

		case errors.Is(procErr, ErrSkipMessage):
			if cerr := c.reader.CommitMessages(ctx, msg); cerr != nil {
				metrics.KafkaConsumerErrors.Inc()
				c.logger.Error("offset commit failed after skip",
					zap.Int("partition", msg.Partition),
					zap.Int64("offset", msg.Offset),
					zap.Error(cerr),
				)
			}

		default:
			metrics.KafkaConsumerErrors.Inc()
			c.logger.Error("pipeline error — message will be retried",
				zap.Int("partition", msg.Partition),
				zap.Int64("offset", msg.Offset),
				zap.Error(procErr),
			)
		}
	}
}

func (c *Consumer) Close() error {
	return c.reader.Close()
}
