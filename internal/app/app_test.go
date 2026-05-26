package app

import (
	"context"
	"testing"

	"go.uber.org/zap"

	"github.com/kirillkrasnov2109/TestWBProject/internal/aggregator"
	"github.com/kirillkrasnov2109/TestWBProject/internal/config"
	"github.com/kirillkrasnov2109/TestWBProject/internal/model"
	"github.com/kirillkrasnov2109/TestWBProject/internal/stoplist"
)

// fakeSnapSaver — заглушка snapshotSaver: считает вызовы сохранения.
type fakeSnapSaver struct {
	saveCalls int
	last      model.TrendSnapshot
}

func (f *fakeSnapSaver) SaveSnapshot(_ context.Context, snap model.TrendSnapshot) error {
	f.saveCalls++
	f.last = snap
	return nil
}

func (f *fakeSnapSaver) GetLatestSnapshot(context.Context, string) (*model.TrendSnapshot, error) {
	return nil, nil
}

// fakeStopRepo — пустой стоп-лист (никаких правил, никакого I/O).
type fakeStopRepo struct{}

func (fakeStopRepo) ListActive(context.Context) ([]model.StopListRule, error) { return nil, nil }
func (fakeStopRepo) List(context.Context) ([]model.StopListRule, error)       { return nil, nil }
func (fakeStopRepo) Create(context.Context, model.StopListRule) error         { return nil }
func (fakeStopRepo) SoftDelete(context.Context, string) error                 { return nil }
func (fakeStopRepo) WriteAudit(context.Context, model.StopListAuditLog) error { return nil }

func newTestApp() *App {
	return &App{
		cfg:    config.Config{WindowSeconds: 300, TopK: 100},
		logger: zap.NewNop(),
	}
}

// Пустой пересчёт при старте не должен затирать восстановленный снимок.
func TestBuildAndPublishSnapshot_EmptyDoesNotClobberRecovered(t *testing.T) {
	a := newTestApp()
	agg := aggregator.NewAggregator(5)

	recovered := model.TrendSnapshot{
		SnapshotID: "snap_recovered",
		Items: []model.TrendItem{
			{Rank: 1, Query: "iphone", ExactKey: "iphone", Score: 9, RawCount: 9},
		},
	}
	agg.LoadSnapshot(recovered)

	sl := stoplist.NewService(stoplist.NewMatcher(), fakeStopRepo{})
	repo := &fakeSnapSaver{}

	// Живое окно пусто → BuildSnapshot вернёт 0 элементов.
	a.buildAndPublishSnapshot(context.Background(), agg, sl, repo, "v1")

	got := agg.GetSnapshot()
	if got.SnapshotID != "snap_recovered" {
		t.Errorf("recovered snapshot clobbered: SnapshotID=%q, want snap_recovered", got.SnapshotID)
	}
	if len(got.Items) != 1 {
		t.Errorf("recovered items lost: got %d, want 1", len(got.Items))
	}
	if repo.saveCalls != 0 {
		t.Errorf("empty snapshot must not be persisted; SaveSnapshot called %d times", repo.saveCalls)
	}
}

// Непустой снимок публикуется в RAM и сохраняется в холодное хранилище.
func TestBuildAndPublishSnapshot_NonEmptyPublishesAndPersists(t *testing.T) {
	a := newTestApp()
	agg := aggregator.NewAggregator(5)
	if err := agg.AddEvent(context.Background(), model.SearchEventClassified{
		EventID: "e1", ExactKey: "iphone", ActorKey: "a1",
	}); err != nil {
		t.Fatalf("AddEvent: %v", err)
	}

	sl := stoplist.NewService(stoplist.NewMatcher(), fakeStopRepo{})
	repo := &fakeSnapSaver{}

	a.buildAndPublishSnapshot(context.Background(), agg, sl, repo, "v1")

	if repo.saveCalls != 1 {
		t.Fatalf("non-empty snapshot must persist once, got %d", repo.saveCalls)
	}
	got := agg.GetSnapshot()
	if len(got.Items) != 1 || got.Items[0].ExactKey != "iphone" {
		t.Errorf("published snapshot mismatch: %+v", got.Items)
	}
}
