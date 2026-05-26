package metrics

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var (
	// _-------------------
	// Консьюмер
	// _-------------------

	RawEventsConsumed = promauto.NewCounter(prometheus.CounterOpts{
		Name: "raw_events_consumed_total",
		Help: "Сообщений получено из Kafka.",
	})
	RawEventsInvalid = promauto.NewCounter(prometheus.CounterOpts{
		Name: "raw_events_invalid_total",
		Help: "Отброшено из-за ошибки декодирования или валидации.",
	})
	RawEventsDeduplicated = promauto.NewCounter(prometheus.CounterOpts{
		Name: "raw_events_deduplicated_total",
		Help: "Событий проигнорировано как дубли (event_id уже в окне).",
	})
	KafkaConsumerErrors = promauto.NewCounter(prometheus.CounterOpts{
		Name: "kafka_consumer_errors_total",
		Help: "Ошибки fetch и commit.",
	})

	// _-------------------
	// Холодное хранилище (MongoDB)
	// _-------------------

	RawEventsWrittenToMongo = promauto.NewCounter(prometheus.CounterOpts{
		Name: "raw_events_written_to_mongo_total",
		Help: "Сырых событий записано в MongoDB.",
	})
	ClassifiedEventsWrittenToMongo = promauto.NewCounter(prometheus.CounterOpts{
		Name: "classified_events_written_to_mongo_total",
		Help: "Классифицированных событий записано в MongoDB.",
	})
	MongoWriteErrors = promauto.NewCounter(prometheus.CounterOpts{
		Name: "mongo_write_errors_total",
		Help: "Транзиентные ошибки записи (не дубли).",
	})

	// _-------------------
	// Классификатор
	// _-------------------

	ClassifierProcessed = promauto.NewCounter(prometheus.CounterOpts{
		Name: "classifier_processed_total",
		Help: "Событий подано на классификатор.",
	})
	ClassifierFailed = promauto.NewCounter(prometheus.CounterOpts{
		Name: "classifier_failed_total",
		Help: "Классификатор вернул nil (пустой запрос после нормализации).",
	})
	ClassifierLatency = promauto.NewHistogram(prometheus.HistogramOpts{
		Name:    "classifier_latency_seconds",
		Help:    "Время классификации одного события.",
		Buckets: []float64{0.0001, 0.0005, 0.001, 0.005, 0.01, 0.05},
	})

	// _-------------------
	// Горячее хранилище (Aggregator)
	// _-------------------

	HotStorageEventsAdded = promauto.NewCounter(prometheus.CounterOpts{
		Name: "hot_storage_events_added_total",
		Help: "Уникальных событий добавлено в агрегатор.",
	})
	HotStorageQueries = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "hot_storage_queries_total",
		Help: "Уникальных ключей запросов в текущем окне.",
	})
	HotStorageBuckets = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "hot_storage_buckets_total",
		Help: "Непустых секундных бакетов в кольце.",
	})
	HotStorageDedupSize = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "hot_storage_dedup_size",
		Help: "Размер множества event_id для дедупликации.",
	})

	// _-------------------
	// Антиабьюз
	// _-------------------

	AntiAbuseCapped = promauto.NewCounter(prometheus.CounterOpts{
		Name: "anti_abuse_capped_total",
		Help: "Вкладов акторов, срезанных по лимиту при сборке снимка.",
	})
	AntiAbuseSuppressed = promauto.NewCounter(prometheus.CounterOpts{
		Name: "anti_abuse_suppressed_total",
		Help: "Запросов подавлено порогом аномалии при сборке снимка.",
	})

	// _-------------------
	// Снимок (Snapshot)
	// _-------------------

	SnapshotGenerated = promauto.NewCounter(prometheus.CounterOpts{
		Name: "trend_snapshot_generated_total",
		Help: "Попыток сборки снимка.",
	})
	SnapshotPersisted = promauto.NewCounter(prometheus.CounterOpts{
		Name: "trend_snapshot_persisted_total",
		Help: "Снимков успешно сохранено в MongoDB.",
	})
	SnapshotPersistErrors = promauto.NewCounter(prometheus.CounterOpts{
		Name: "trend_snapshot_persist_errors_total",
		Help: "Ошибок сохранения снимка; при ошибке остаётся предыдущий снимок.",
	})
	SnapshotRebuildDuration = promauto.NewHistogram(prometheus.HistogramOpts{
		Name:    "trend_snapshot_rebuild_duration_seconds",
		Help:    "Полное время сборки и подмены снимка.",
		Buckets: prometheus.DefBuckets,
	})
	SnapshotItems = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "trend_snapshot_items",
		Help: "Число позиций в текущем живом снимке.",
	})
	// trend_snapshot_age_seconds регистрируется как GaugeFunc в app.go,
	// так как требует доступа к агрегатору в момент регистрации.

	// _-------------------
	// HTTP API
	// _-------------------

	TrendTopRequests = promauto.NewCounter(prometheus.CounterOpts{
		Name: "trend_top_requests_total",
		Help: "Запросов GET /v1/trends.",
	})
	TrendTopRequestDuration = promauto.NewHistogram(prometheus.HistogramOpts{
		Name:    "trend_top_request_duration_seconds",
		Help:    "Задержка GET /v1/trends.",
		Buckets: []float64{0.0001, 0.0002, 0.0005, 0.001, 0.005, 0.01},
	})
	HTTPRequestsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "http_requests_total",
		Help: "Все HTTP запросы с лейблами {method, path, status}.",
	}, []string{"method", "path", "status"})
	HTTPRequestDuration = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "http_request_duration_seconds",
		Help:    "Задержка HTTP запросов с лейблами {method, path}.",
		Buckets: prometheus.DefBuckets,
	}, []string{"method", "path"})

	// _-------------------
	// Стоп-лист
	// _-------------------

	StoplistRulesTotal = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "stoplist_rules_total",
		Help: "Активных правил в кэше стоп-листа.",
	})
	StoplistFilteredQueries = promauto.NewCounter(prometheus.CounterOpts{
		Name: "stoplist_filtered_queries_total",
		Help: "Запросов отфильтровано стоп-листом при сборке снимка.",
	})
)
