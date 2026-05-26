package aggregator

import (
	"context"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/kirillkrasnov2109/TestWBProject/internal/metrics"
	"github.com/kirillkrasnov2109/TestWBProject/internal/model"
)

// Окно по умолчанию — 5 минут (300 секундных бакетов).
// Реальный размер кольца задаётся при создании из WINDOW_SECONDS.
const defaultWindowSeconds = 300

// BuildConfig — параметры сборки снимка.
type BuildConfig struct {
	SnapshotID        string
	WindowSec         int
	MatchMode         string
	ClassifierVersion string
	StopListVersion   int64
	AntiAbuseVersion  string
	Limit             int
	Exclude           func(string) bool // предикат стоп-листа; nil = ничего не исключать
	AnomalyThreshold  float64           // raw/unique_actors > N → подавить; 0 = отключено
}

// Aggregator — горячее хранилище трендов в памяти.
//
// Кольцо из 300 бакетов по 1 секунде: головной бакет принимает новые события.
// rawTotals и actorContrib — бегущие суммы по всем живым бакетам.
// При вытеснении бакета его данные вычитаются из сумм (нет необходимости в полном пересчёте).
// topSnap — атомарный указатель, по которому GET /v1/trends читает без блокировок.
type Aggregator struct {
	mu sync.Mutex

	// buckets — кольцо из одного бакета на секунду; len(buckets) = длина окна в секундах.
	buckets []*bucket
	head    int
	headTS  time.Time

	rawTotals    map[string]int64
	actorContrib map[string]map[string]int64
	dedupSet     map[string]struct{}

	actorCap int

	topSnap atomic.Pointer[model.TrendSnapshot]
}

// NewAggregator создаёт агрегатор с окном по умолчанию (5 минут).
func NewAggregator(actorCap int) *Aggregator {
	return NewAggregatorWithWindow(actorCap, defaultWindowSeconds)
}

// NewAggregatorWithWindow создаёт агрегатор со скользящим окном длиной
// windowSeconds секунд (по одному бакету на секунду). Так размер кольца
// согласован с WINDOW_SECONDS и метаданными снимка.
func NewAggregatorWithWindow(actorCap, windowSeconds int) *Aggregator {
	if actorCap <= 0 {
		actorCap = 3
	}
	if windowSeconds <= 0 {
		windowSeconds = defaultWindowSeconds
	}
	a := &Aggregator{
		buckets:      make([]*bucket, windowSeconds),
		rawTotals:    make(map[string]int64, 1024),
		actorContrib: make(map[string]map[string]int64, 512),
		dedupSet:     make(map[string]struct{}, 4096),
		actorCap:     actorCap,
		headTS:       time.Now().Truncate(time.Second),
	}
	for i := range a.buckets {
		a.buckets[i] = newBucket()
	}
	a.topSnap.Store(&model.TrendSnapshot{Items: []model.TrendItem{}})
	return a
}

// AddEvent записывает классифицированное событие в текущий секундный бакет.
// Повторные event_id в пределах окна игнорируются (идемпотентность при at-least-once доставке).
func (a *Aggregator) AddEvent(_ context.Context, e model.SearchEventClassified) error {
	a.mu.Lock()
	defer a.mu.Unlock()

	a.advance(time.Now().Truncate(time.Second))

	if _, dup := a.dedupSet[e.EventID]; dup {
		metrics.RawEventsDeduplicated.Inc()
		return nil
	}

	key := e.ExactKey
	actor := e.ActorKey
	b := a.buckets[a.head]

	a.dedupSet[e.EventID] = struct{}{}
	b.eventIDs = append(b.eventIDs, e.EventID)

	b.rawCounts[key]++
	a.rawTotals[key]++

	if a.actorContrib[key] == nil {
		a.actorContrib[key] = make(map[string]int64, 4)
	}
	a.actorContrib[key][actor]++

	if b.actorRaw[key] == nil {
		b.actorRaw[key] = make(map[string]int64, 4)
	}
	b.actorRaw[key][actor]++

	metrics.HotStorageEventsAdded.Inc()
	metrics.HotStorageQueries.Set(float64(len(a.rawTotals)))
	metrics.HotStorageDedupSize.Set(float64(len(a.dedupSet)))

	return nil
}

// ExpireOldBuckets продвигает кольцо до now, вытесняя устаревшие данные.
func (a *Aggregator) ExpireOldBuckets(now time.Time) {
	a.mu.Lock()
	a.advance(now.Truncate(time.Second))
	a.mu.Unlock()
}

// BuildSnapshot вычисляет Top-K снимок из текущего состояния окна.
// Вытеснение устаревших бакетов, копирование сумм под блокировкой,
// затем сортировка и фильтрация без блокировки — для минимального времени удержания мьютекса.
func (a *Aggregator) BuildSnapshot(now time.Time, cfg BuildConfig) model.TrendSnapshot {
	a.mu.Lock()
	a.advance(now.Truncate(time.Second))

	// Считаем непустые бакеты для метрики.
	var activeBuckets int
	for _, b := range a.buckets {
		if len(b.rawCounts) > 0 {
			activeBuckets++
		}
	}
	metrics.HotStorageBuckets.Set(float64(activeBuckets))
	metrics.HotStorageQueries.Set(float64(len(a.rawTotals)))
	metrics.HotStorageDedupSize.Set(float64(len(a.dedupSet)))

	rawCopy := make(map[string]int64, len(a.rawTotals))
	for k, v := range a.rawTotals {
		rawCopy[k] = v
	}
	actorCopy := make(map[string]map[string]int64, len(a.actorContrib))
	for k, actors := range a.actorContrib {
		m := make(map[string]int64, len(actors))
		for ak, v := range actors {
			m[ak] = v
		}
		actorCopy[k] = m
	}
	a.mu.Unlock()

	cap64 := int64(a.actorCap)

	scores := make(map[string]float64, len(rawCopy))
	uniqueActors := make(map[string]int64, len(rawCopy))
	for key, actors := range actorCopy {
		uniqueActors[key] = int64(len(actors))
		var s float64
		for _, cnt := range actors {
			// Вклад каждого актора ограничен actorCap: бот с 10 000 запросами
			// получает тот же вес, что и обычный пользователь с actorCap запросами.
			if cnt > cap64 {
				metrics.AntiAbuseCapped.Inc()
				cnt = cap64
			}
			s += float64(cnt)
		}
		scores[key] = s
	}

	items := make([]model.TrendItem, 0, len(scores))
	for key, score := range scores {
		if cfg.Exclude != nil && cfg.Exclude(key) {
			metrics.StoplistFilteredQueries.Inc()
			continue
		}
		raw := rawCopy[key]
		ua := uniqueActors[key]
		if cfg.AnomalyThreshold > 0 && ua > 0 {
			// Аномалия: слишком много событий от слишком малого числа акторов.
			if float64(raw)/float64(ua) > cfg.AnomalyThreshold {
				metrics.AntiAbuseSuppressed.Inc()
				continue
			}
		}
		items = append(items, model.TrendItem{
			Query:        key,
			ExactKey:     key,
			Score:        score,
			RawCount:     raw,
			UniqueActors: ua,
		})
	}

	sort.Slice(items, func(i, j int) bool {
		if items[i].Score != items[j].Score {
			return items[i].Score > items[j].Score
		}
		return items[i].Query < items[j].Query
	})

	if cfg.Limit > 0 && len(items) > cfg.Limit {
		items = items[:cfg.Limit]
	}
	for i := range items {
		items[i].Rank = i + 1
	}
	if items == nil {
		items = []model.TrendItem{}
	}

	windowDur := time.Duration(cfg.WindowSec) * time.Second
	return model.TrendSnapshot{
		SnapshotID:        cfg.SnapshotID,
		GeneratedAt:       now,
		WindowSec:         cfg.WindowSec,
		WindowFrom:        now.Add(-windowDur),
		WindowTo:          now,
		MatchMode:         cfg.MatchMode,
		ClassifierVersion: cfg.ClassifierVersion,
		StopListVersion:   cfg.StopListVersion,
		AntiAbuseVersion:  cfg.AntiAbuseVersion,
		Items:             items,
	}
}

// QueryStat — живая статистика по одному exact_key из текущего окна.
type QueryStat struct {
	Score        float64
	RawCount     int64
	UniqueActors int64
}

func (a *Aggregator) QueryStats(exactKey string) (QueryStat, bool) {
	a.mu.Lock()
	a.advance(time.Now().Truncate(time.Second))
	raw := a.rawTotals[exactKey]
	if raw == 0 {
		a.mu.Unlock()
		return QueryStat{}, false
	}
	cap64 := int64(a.actorCap)
	ua := int64(len(a.actorContrib[exactKey]))
	var score float64
	for _, cnt := range a.actorContrib[exactKey] {
		if cnt > cap64 {
			cnt = cap64
		}
		score += float64(cnt)
	}
	a.mu.Unlock()
	return QueryStat{Score: score, RawCount: raw, UniqueActors: ua}, true
}

// LoadSnapshot атомарно подменяет горячий снимок.
// Вызывается только после успешного сохранения в MongoDB.
func (a *Aggregator) LoadSnapshot(snap model.TrendSnapshot) {
	a.topSnap.Store(&snap)
}

// GetSnapshot возвращает текущий атомарный снимок.
// Никогда не возвращает nil: до первого LoadSnapshot — пустой снимок.
func (a *Aggregator) GetSnapshot() *model.TrendSnapshot {
	return a.topSnap.Load()
}

// advance продвигает кольцо до ts, вытесняя бакеты за пределами окна.
// Должен вызываться под a.mu.
func (a *Aggregator) advance(ts time.Time) {
	if !ts.After(a.headTS) {
		return
	}
	steps := int(ts.Sub(a.headTS) / time.Second)
	if steps >= len(a.buckets) {
		for _, b := range a.buckets {
			b.reset()
		}
		clear(a.rawTotals)
		clear(a.actorContrib)
		clear(a.dedupSet)
		a.headTS = ts
		return
	}
	for i := 0; i < steps; i++ {
		a.head = (a.head + 1) % len(a.buckets)
		a.evict(a.buckets[a.head])
		a.buckets[a.head].reset()
	}
	a.headTS = ts
}

// evict вычитает данные вытесняемого бакета из бегущих сумм и dedupSet.
// Должен вызываться под a.mu.
func (a *Aggregator) evict(b *bucket) {
	for key, cnt := range b.rawCounts {
		a.rawTotals[key] -= cnt
		if a.rawTotals[key] <= 0 {
			delete(a.rawTotals, key)
		}
	}
	for key, actors := range b.actorRaw {
		aMap := a.actorContrib[key]
		if aMap == nil {
			continue
		}
		for ak, cnt := range actors {
			aMap[ak] -= cnt
			if aMap[ak] <= 0 {
				delete(aMap, ak)
			}
		}
		if len(aMap) == 0 {
			delete(a.actorContrib, key)
		}
	}
	for _, id := range b.eventIDs {
		delete(a.dedupSet, id)
	}
}
