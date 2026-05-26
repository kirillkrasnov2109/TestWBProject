package app

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"go.uber.org/zap"

	"github.com/kirillkrasnov2109/TestWBProject/internal/aggregator"
	"github.com/kirillkrasnov2109/TestWBProject/internal/classify"
	"github.com/kirillkrasnov2109/TestWBProject/internal/config"
	"github.com/kirillkrasnov2109/TestWBProject/internal/consumer"
	"github.com/kirillkrasnov2109/TestWBProject/internal/httpapi"
	"github.com/kirillkrasnov2109/TestWBProject/internal/metrics"
	"github.com/kirillkrasnov2109/TestWBProject/internal/model"
	"github.com/kirillkrasnov2109/TestWBProject/internal/stoplist"
	"github.com/kirillkrasnov2109/TestWBProject/internal/storage"
)

// App — корень композиции.
type App struct {
	cfg    config.Config
	logger *zap.Logger
}

func New(cfg config.Config, logger *zap.Logger) *App {
	return &App{cfg: cfg, logger: logger}
}

// Run инициализирует все подсистемы и блокируется до отмены ctx.
func (a *App) Run(ctx context.Context) error {
	// _-------------------
	// Подключение к хранилищам
	// _-------------------

	mongoClient, err := storage.NewMongoClient(ctx, a.cfg.MongoURI)
	if err != nil {
		return fmt.Errorf("mongo connect: %w", err)
	}
	defer func() { _ = mongoClient.Disconnect(context.Background()) }()

	pgPool, err := storage.NewPostgresPool(ctx, a.cfg.PostgresDSN)
	if err != nil {
		return fmt.Errorf("postgres connect: %w", err)
	}
	defer pgPool.Close()

	if err = storage.MigratePostgres(ctx, pgPool); err != nil {
		return fmt.Errorf("postgres migrate: %w", err)
	}

	db := mongoClient.Database(a.cfg.MongoDatabase)
	if err = storage.EnsureMongoIndexes(ctx, db); err != nil {
		a.logger.Warn("mongo index creation failed — continuing", zap.Error(err))
	}

	// _-------------------
	// Репозитории
	// _-------------------

	rawLogsRepo := storage.NewRawLogsRepository(db)
	classLogsRepo := storage.NewClassifiedLogsRepository(db)
	snapshotsRepo := storage.NewSnapshotsRepository(db)
	stopListRepo := storage.NewStopListRepository(pgPool)

	// _-------------------
	// Стоп-лист
	// _-------------------

	matcher := stoplist.NewMatcher()
	stopListSvc := stoplist.NewService(matcher, stopListRepo)
	stopListLoaded := stopListSvc.LoadCache(ctx) == nil

	// _-------------------
	// Горячее хранилище
	// _-------------------

	agg := aggregator.NewAggregatorWithWindow(a.cfg.ActorQueryLimit, a.cfg.WindowSeconds)

	// Восстанавливаем последний снимок при перезапуске, чтобы GET /v1/trends
	// не возвращал пустой список до первого пересчёта (занимает SNAPSHOT_INTERVAL).
	if prev, loadErr := snapshotsRepo.GetLatestSnapshot(ctx, "exact"); loadErr != nil {
		a.logger.Warn("не удалось загрузить предыдущий снимок из MongoDB", zap.Error(loadErr))
	} else if prev != nil {
		agg.LoadSnapshot(*prev)
		a.logger.Info("восстановлен снимок из холодного хранилища",
			zap.String("id", prev.SnapshotID),
			zap.Int("items", len(prev.Items)),
		)
	}

	// trend_snapshot_age_seconds регистрируется здесь как GaugeFunc, а не в metrics.go,
	// поскольку требует живой ссылки на агрегатор.
	promauto.With(prometheus.DefaultRegisterer).NewGaugeFunc(prometheus.GaugeOpts{
		Name: "trend_snapshot_age_seconds",
		Help: "Seconds elapsed since the current snapshot was generated; -1 if none yet.",
	}, func() float64 {
		if snap := agg.GetSnapshot(); !snap.GeneratedAt.IsZero() {
			return time.Since(snap.GeneratedAt).Seconds()
		}
		return -1
	})

	// _-------------------
	// Сборщик снимков
	// _-------------------

	abuseVersion := fmt.Sprintf("v1.burst10.actor%d", a.cfg.ActorQueryLimit)
	go a.runSnapshotBuilder(ctx, agg, stopListSvc, snapshotsRepo, abuseVersion)

	// _-------------------
	// Консьюмер
	// _-------------------

	pipeline := consumer.NewPipeline(consumer.PipelineConfig{
		Classifier: classify.New(),
		RawLogs:    rawLogsRepo,
		ClassLogs:  classLogsRepo,
		Recorder:   agg,
		Logger:     a.logger,
	})
	kConsumer := consumer.New(consumer.Config{
		Brokers: a.cfg.KafkaBrokers,
		Topic:   a.cfg.KafkaRawTopic,
		GroupID: a.cfg.KafkaGroupID,
	}, pipeline, a.logger)
	defer func() { _ = kConsumer.Close() }()

	go func() {
		if err := kConsumer.Run(ctx); err != nil {
			a.logger.Error("consumer stopped", zap.Error(err))
		}
	}()

	// _-------------------
	// HTTP-сервер
	// _-------------------

	readyProbes := []httpapi.ReadinessProbe{
		{
			Name: "mongo",
			Fn:   func(ctx context.Context) error { return mongoClient.Ping(ctx, nil) },
		},
		{
			Name: "postgres",
			Fn:   pgPool.Ping,
		},
		{
			Name: "stop_list_cache",
			Fn: func(_ context.Context) error {
				if !stopListLoaded {
					return errors.New("initial load failed")
				}
				return nil
			},
		},
		{
			Name: "snapshot",
			Fn: func(_ context.Context) error {
				if agg.GetSnapshot().GeneratedAt.IsZero() {
					return errors.New("no snapshot built yet")
				}
				return nil
			},
		},
		{
			Name: "consumer",
			Fn: func(_ context.Context) error {
				if !kConsumer.Started() {
					return errors.New("consumer not started")
				}
				return nil
			},
		},
	}

	router := httpapi.NewRouter(
		httpapi.NewTrendsHandler(agg, a.cfg.TopK),
		httpapi.NewQueriesHandler(agg),
		httpapi.NewStopListHandler(stopListSvc, a.logger),
		httpapi.NewReadyHandler(readyProbes),
		a.logger,
	)

	srv := &http.Server{
		Addr:         a.cfg.HTTPAddr,
		Handler:      router,
		ReadTimeout:  5 * time.Second,
		WriteTimeout: 10 * time.Second,
		IdleTimeout:  60 * time.Second,
	}

	srvErr := make(chan error, 1)
	go func() {
		a.logger.Info("HTTP server listening", zap.String("addr", a.cfg.HTTPAddr))
		srvErr <- srv.ListenAndServe()
	}()

	// _-------------------
	// Graceful shutdown
	// _-------------------

	select {
	case <-ctx.Done():
	case err = <-srvErr:
		if !errors.Is(err, http.ErrServerClosed) {
			return fmt.Errorf("HTTP server: %w", err)
		}
	}

	a.logger.Info("shutting down gracefully…")
	shutCtx, shutCancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer shutCancel()
	return srv.Shutdown(shutCtx)
}

// _-------------------
// Сборщик снимков
// _-------------------

type snapshotSaver interface {
	SaveSnapshot(ctx context.Context, snap model.TrendSnapshot) error
	GetLatestSnapshot(ctx context.Context, matchMode string) (*model.TrendSnapshot, error)
}

func (a *App) runSnapshotBuilder(
	ctx context.Context,
	agg *aggregator.Aggregator,
	sl *stoplist.Service,
	repo snapshotSaver,
	abuseVersion string,
) {
	a.buildAndPublishSnapshot(ctx, agg, sl, repo, abuseVersion)

	ticker := time.NewTicker(a.cfg.SnapshotInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			a.buildAndPublishSnapshot(ctx, agg, sl, repo, abuseVersion)
		}
	}
}

func (a *App) buildAndPublishSnapshot(
	ctx context.Context,
	agg *aggregator.Aggregator,
	sl *stoplist.Service,
	repo snapshotSaver,
	abuseVersion string,
) {
	t0 := time.Now()

	cfg := aggregator.BuildConfig{
		SnapshotID:        newSnapshotID(),
		WindowSec:         a.cfg.WindowSeconds,
		MatchMode:         "exact",
		ClassifierVersion: classify.Version,
		StopListVersion:   sl.Version(),
		AntiAbuseVersion:  abuseVersion,
		Limit:             a.cfg.TopK,
		Exclude:           sl.Match,
		AnomalyThreshold:  50.0,
	}
	snap := agg.BuildSnapshot(t0, cfg)

	metrics.SnapshotGenerated.Inc()

	// Пустой снимок не публикуем: иначе первый (ещё пустой) пересчёт при старте
	// затрёт снимок, восстановленный из холодного хранилища, и GET /v1/trends
	// будет отдавать пустоту, пока окно не наполнится. Сохраняем предыдущий.
	if len(snap.Items) == 0 {
		a.logger.Debug("пустой снимок — пропускаем публикацию, сохраняем предыдущий")
		return
	}

	if err := repo.SaveSnapshot(ctx, snap); err != nil {
		a.logger.Warn("snapshot persist failed — keeping previous snapshot", zap.Error(err))
		metrics.SnapshotPersistErrors.Inc()
		return
	}

	agg.LoadSnapshot(snap)

	metrics.SnapshotPersisted.Inc()
	metrics.SnapshotRebuildDuration.Observe(time.Since(t0).Seconds())
	metrics.SnapshotItems.Set(float64(len(snap.Items)))

	a.logger.Debug("snapshot built",
		zap.Int("items", len(snap.Items)),
		zap.Duration("elapsed", time.Since(t0)),
	)
}

func newSnapshotID() string {
	var b [8]byte
	_, _ = rand.Read(b[:])
	return "snap_" + hex.EncodeToString(b[:])
}

var (
	_ snapshotSaver       = (*storage.SnapshotsRepository)(nil)
	_ stoplist.Repository = (*storage.StopListRepository)(nil)
)
