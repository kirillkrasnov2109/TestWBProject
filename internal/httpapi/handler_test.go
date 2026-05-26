package httpapi

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"go.uber.org/zap"

	"github.com/kirillkrasnov2109/TestWBProject/internal/aggregator"
	"github.com/kirillkrasnov2109/TestWBProject/internal/model"
)

// ── mock implementations ──────────────────────────────────────────────────────

type mockSnapProvider struct{ snap *model.TrendSnapshot }

func (m *mockSnapProvider) GetSnapshot() *model.TrendSnapshot {
	if m.snap == nil {
		return &model.TrendSnapshot{Items: []model.TrendItem{}}
	}
	return m.snap
}

type mockQueryStats struct{ data map[string]aggregator.QueryStat }

func (m *mockQueryStats) QueryStats(key string) (aggregator.QueryStat, bool) {
	s, ok := m.data[key]
	return s, ok
}

type mockStopListSvc struct {
	rules     []model.StopListRule
	listErr   error
	created   model.StopListRule
	createErr error
	deleteErr error
}

func (m *mockStopListSvc) List(_ context.Context) ([]model.StopListRule, error) {
	return m.rules, m.listErr
}
func (m *mockStopListSvc) Create(_ context.Context, _ model.StopListRule) (model.StopListRule, error) {
	return m.created, m.createErr
}
func (m *mockStopListSvc) Delete(_ context.Context, _ string) error {
	return m.deleteErr
}

// ── helpers ───────────────────────────────────────────────────────────────────

func get(t *testing.T, handler http.HandlerFunc, path string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodGet, path, nil)
	rec := httptest.NewRecorder()
	handler(rec, req)
	return rec
}

func decodeJSON(t *testing.T, rec *httptest.ResponseRecorder) map[string]any {
	t.Helper()
	var out map[string]any
	if err := json.NewDecoder(rec.Body).Decode(&out); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	return out
}

func sampleSnapshot() *model.TrendSnapshot {
	return &model.TrendSnapshot{
		GeneratedAt: time.Now(),
		WindowSec:   300,
		Items: []model.TrendItem{
			{Rank: 1, Query: "iphone 15 pro", ExactKey: "iphone 15 pro", Score: 50, RawCount: 60, UniqueActors: 45},
			{Rank: 2, Query: "samsung galaxy", ExactKey: "samsung galaxy", Score: 30, RawCount: 40, UniqueActors: 25},
			{Rank: 3, Query: "кроссовки найк", ExactKey: "кроссовки найк", Score: 20, RawCount: 25, UniqueActors: 18},
		},
	}
}

// ── GET /v1/trends ────────────────────────────────────────────────────────────

func TestGetTrends_DefaultResponse(t *testing.T) {
	h := NewTrendsHandler(&mockSnapProvider{snap: sampleSnapshot()}, 100)
	rec := get(t, h.GetTrends, "/v1/trends")

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	if ct := rec.Header().Get("Content-Type"); !strings.HasPrefix(ct, "application/json") {
		t.Errorf("Content-Type = %q", ct)
	}

	body := decodeJSON(t, rec)
	if body["match"] != "exact" {
		t.Errorf("match = %v, want exact", body["match"])
	}
	if body["limit"] != float64(defaultLimit) {
		t.Errorf("limit = %v, want %d", body["limit"], defaultLimit)
	}
	if body["window_sec"] != float64(300) {
		t.Errorf("window_sec = %v", body["window_sec"])
	}
	items, _ := body["items"].([]any)
	if len(items) != defaultLimit && len(items) != 3 {
		// snapshot has 3 items, default limit 10 → all 3 returned
		t.Errorf("items count = %d", len(items))
	}
}

func TestGetTrends_LimitParam(t *testing.T) {
	h := NewTrendsHandler(&mockSnapProvider{snap: sampleSnapshot()}, 100)

	rec := get(t, h.GetTrends, "/v1/trends?limit=2")
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d", rec.Code)
	}
	body := decodeJSON(t, rec)
	items, _ := body["items"].([]any)
	if len(items) != 2 {
		t.Errorf("limit=2: got %d items", len(items))
	}
	if body["limit"] != float64(2) {
		t.Errorf("response limit = %v, want 2", body["limit"])
	}
}

func TestGetTrends_LimitCappedAt100(t *testing.T) {
	// Build snapshot with 110 items.
	snap := &model.TrendSnapshot{Items: make([]model.TrendItem, 110)}
	for i := range snap.Items {
		snap.Items[i] = model.TrendItem{Rank: i + 1, Score: float64(110 - i)}
	}
	h := NewTrendsHandler(&mockSnapProvider{snap: snap}, 200)

	rec := get(t, h.GetTrends, "/v1/trends?limit=150")
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d", rec.Code)
	}
	body := decodeJSON(t, rec)
	items, _ := body["items"].([]any)
	if len(items) != maxLimit {
		t.Errorf("limit capped: got %d items, want %d", len(items), maxLimit)
	}
}

func TestGetTrends_LimitCappedByTopK(t *testing.T) {
	snap := &model.TrendSnapshot{Items: make([]model.TrendItem, 20)}
	h := NewTrendsHandler(&mockSnapProvider{snap: snap}, 5) // topK=5

	rec := get(t, h.GetTrends, "/v1/trends?limit=10")
	body := decodeJSON(t, rec)
	if body["limit"] != float64(5) {
		t.Errorf("limit should be capped by topK=5, got %v", body["limit"])
	}
}

func TestGetTrends_MatchExplicit(t *testing.T) {
	h := NewTrendsHandler(&mockSnapProvider{snap: sampleSnapshot()}, 100)
	rec := get(t, h.GetTrends, "/v1/trends?match=exact")
	if rec.Code != http.StatusOK {
		t.Fatalf("match=exact: status = %d", rec.Code)
	}
}

func TestGetTrends_LimitZero_BadRequest(t *testing.T) {
	h := NewTrendsHandler(&mockSnapProvider{snap: sampleSnapshot()}, 100)
	rec := get(t, h.GetTrends, "/v1/trends?limit=0")
	if rec.Code != http.StatusBadRequest {
		t.Errorf("limit=0: status = %d, want 400", rec.Code)
	}
}

func TestGetTrends_LimitNegative_BadRequest(t *testing.T) {
	h := NewTrendsHandler(&mockSnapProvider{snap: sampleSnapshot()}, 100)
	rec := get(t, h.GetTrends, "/v1/trends?limit=-5")
	if rec.Code != http.StatusBadRequest {
		t.Errorf("limit=-5: status = %d, want 400", rec.Code)
	}
}

func TestGetTrends_LimitNonInteger_BadRequest(t *testing.T) {
	h := NewTrendsHandler(&mockSnapProvider{snap: sampleSnapshot()}, 100)
	rec := get(t, h.GetTrends, "/v1/trends?limit=abc")
	if rec.Code != http.StatusBadRequest {
		t.Errorf("limit=abc: status = %d, want 400", rec.Code)
	}
}

func TestGetTrends_MatchUnsupported(t *testing.T) {
	h := NewTrendsHandler(&mockSnapProvider{snap: sampleSnapshot()}, 100)
	rec := get(t, h.GetTrends, "/v1/trends?match=lemma")
	if rec.Code != http.StatusBadRequest {
		t.Errorf("match=lemma: status = %d, want 400", rec.Code)
	}
	body := decodeJSON(t, rec)
	if _, ok := body["error"]; !ok {
		t.Error("expected error field in response")
	}
}

func TestGetTrends_EmptySnapshot(t *testing.T) {
	h := NewTrendsHandler(&mockSnapProvider{}, 100)
	rec := get(t, h.GetTrends, "/v1/trends")

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d", rec.Code)
	}
	body := decodeJSON(t, rec)
	items, _ := body["items"].([]any)
	if len(items) != 0 {
		t.Errorf("empty snapshot: got %d items", len(items))
	}
}

func TestGetTrends_ItemFields(t *testing.T) {
	h := NewTrendsHandler(&mockSnapProvider{snap: sampleSnapshot()}, 100)
	rec := get(t, h.GetTrends, "/v1/trends?limit=1")

	body := decodeJSON(t, rec)
	items, _ := body["items"].([]any)
	if len(items) == 0 {
		t.Fatal("expected at least one item")
	}
	item, _ := items[0].(map[string]any)
	for _, field := range []string{"rank", "query", "exact_key", "score", "raw_count", "unique_actors"} {
		if _, ok := item[field]; !ok {
			t.Errorf("item missing field %q", field)
		}
	}
}

// ── GET /v1/queries/stats ─────────────────────────────────────────────────────

func TestGetQueryStats_Found(t *testing.T) {
	h := NewQueriesHandler(&mockQueryStats{data: map[string]aggregator.QueryStat{
		"iphone 15 pro": {Score: 42, RawCount: 55, UniqueActors: 30},
	}})

	rec := get(t, h.GetQueryStats, "/v1/queries/stats?query=iphone+15+pro")
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d", rec.Code)
	}

	body := decodeJSON(t, rec)
	if body["score"] != float64(42) {
		t.Errorf("score = %v", body["score"])
	}
	if body["raw_count"] != float64(55) {
		t.Errorf("raw_count = %v", body["raw_count"])
	}
	if body["unique_actors"] != float64(30) {
		t.Errorf("unique_actors = %v", body["unique_actors"])
	}
	if body["match"] != "exact" {
		t.Errorf("match = %v", body["match"])
	}
}

func TestGetQueryStats_NotFound(t *testing.T) {
	h := NewQueriesHandler(&mockQueryStats{data: map[string]aggregator.QueryStat{}})
	rec := get(t, h.GetQueryStats, "/v1/queries/stats?query=nonexistent")
	if rec.Code != http.StatusNotFound {
		t.Errorf("status = %d, want 404", rec.Code)
	}
}

func TestGetQueryStats_MissingQueryParam(t *testing.T) {
	h := NewQueriesHandler(&mockQueryStats{})
	rec := get(t, h.GetQueryStats, "/v1/queries/stats")
	if rec.Code != http.StatusBadRequest {
		t.Errorf("status = %d, want 400", rec.Code)
	}
}

func TestGetQueryStats_MatchUnsupported(t *testing.T) {
	h := NewQueriesHandler(&mockQueryStats{})
	rec := get(t, h.GetQueryStats, "/v1/queries/stats?query=test&match=lemma")
	if rec.Code != http.StatusBadRequest {
		t.Errorf("status = %d, want 400", rec.Code)
	}
}

func TestGetQueryStats_QueryNormalized(t *testing.T) {
	// "iPhone 15 Pro" normalises to "iphone 15 pro" (lowercase + trim)
	h := NewQueriesHandler(&mockQueryStats{data: map[string]aggregator.QueryStat{
		"iphone 15 pro": {Score: 10, RawCount: 12, UniqueActors: 8},
	}})

	rec := get(t, h.GetQueryStats, "/v1/queries/stats?query=iPhone+15+Pro")
	if rec.Code != http.StatusOK {
		t.Errorf("normalized lookup: status = %d, want 200", rec.Code)
	}
}

// ── GET /v1/stop-list ─────────────────────────────────────────────────────────

func TestListStopList_ReturnsActiveOnly(t *testing.T) {
	deletedAt := time.Now()
	svc := &mockStopListSvc{rules: []model.StopListRule{
		{ID: "1", Value: "spam", Type: model.StopListRuleTypeExact},
		{ID: "2", Value: "casino", Type: model.StopListRuleTypeToken, DeletedAt: &deletedAt},
	}}
	h := NewStopListHandler(svc, zap.NewNop())
	rec := get(t, h.List, "/v1/stop-list")

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d", rec.Code)
	}
	body := decodeJSON(t, rec)
	rules, _ := body["rules"].([]any)
	if len(rules) != 1 {
		t.Errorf("expected 1 active rule, got %d", len(rules))
	}
	if body["count"] != float64(1) {
		t.Errorf("count = %v", body["count"])
	}
}

func TestListStopList_StorageError(t *testing.T) {
	svc := &mockStopListSvc{listErr: errors.New("db down")}
	h := NewStopListHandler(svc, zap.NewNop())
	rec := get(t, h.List, "/v1/stop-list")
	if rec.Code != http.StatusInternalServerError {
		t.Errorf("status = %d, want 500", rec.Code)
	}
}

// ── POST /v1/stop-list ────────────────────────────────────────────────────────

func postJSON(t *testing.T, handler http.HandlerFunc, path string, body any) *httptest.ResponseRecorder {
	t.Helper()
	b, _ := json.Marshal(body)
	req := httptest.NewRequest(http.MethodPost, path, bytes.NewReader(b))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	handler(rec, req)
	return rec
}

func TestAddStopList_Created(t *testing.T) {
	created := model.StopListRule{ID: "abc", Value: "казино", Type: model.StopListRuleTypeToken}
	svc := &mockStopListSvc{created: created}
	h := NewStopListHandler(svc, zap.NewNop())

	rec := postJSON(t, h.Add, "/v1/stop-list", map[string]string{
		"value":  "казино",
		"type":   "token",
		"reason": "marketing policy",
	})
	if rec.Code != http.StatusCreated {
		t.Errorf("status = %d, want 201", rec.Code)
	}
	body := decodeJSON(t, rec)
	if body["id"] != "abc" {
		t.Errorf("id = %v", body["id"])
	}
}

func TestAddStopList_InvalidJSON(t *testing.T) {
	h := NewStopListHandler(&mockStopListSvc{}, zap.NewNop())
	req := httptest.NewRequest(http.MethodPost, "/v1/stop-list", strings.NewReader("not json"))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	h.Add(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Errorf("status = %d, want 400", rec.Code)
	}
}

func TestAddStopList_EmptyValue(t *testing.T) {
	h := NewStopListHandler(&mockStopListSvc{}, zap.NewNop())
	rec := postJSON(t, h.Add, "/v1/stop-list", map[string]string{"value": "   "})
	if rec.Code != http.StatusBadRequest {
		t.Errorf("status = %d, want 400", rec.Code)
	}
}

func TestAddStopList_InvalidRegex(t *testing.T) {
	h := NewStopListHandler(&mockStopListSvc{}, zap.NewNop())
	rec := postJSON(t, h.Add, "/v1/stop-list", map[string]string{
		"value": "[unclosed",
		"type":  "regex",
	})
	if rec.Code != http.StatusBadRequest {
		t.Errorf("invalid regex: status = %d, want 400", rec.Code)
	}
}

func TestAddStopList_StorageError(t *testing.T) {
	svc := &mockStopListSvc{createErr: errors.New("db down")}
	h := NewStopListHandler(svc, zap.NewNop())
	rec := postJSON(t, h.Add, "/v1/stop-list", map[string]string{"value": "spam"})
	if rec.Code != http.StatusInternalServerError {
		t.Errorf("status = %d, want 500", rec.Code)
	}
}

// ── DELETE /v1/stop-list/{id} ─────────────────────────────────────────────────

func deleteRule(t *testing.T, handler *StopListHandler, id string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodDelete, "/v1/stop-list/"+id, nil)
	// chi router isn't active in unit tests; inject the param manually.
	req = req.WithContext(
		withChiParam(req.Context(), "id", id),
	)
	rec := httptest.NewRecorder()
	handler.Remove(rec, req)
	return rec
}

func TestDeleteStopList_OK(t *testing.T) {
	h := NewStopListHandler(&mockStopListSvc{}, zap.NewNop())
	rec := deleteRule(t, h, "rule-abc")
	if rec.Code != http.StatusOK {
		t.Errorf("status = %d, want 200", rec.Code)
	}
	body := decodeJSON(t, rec)
	if body["status"] != "deleted" {
		t.Errorf("status = %v", body["status"])
	}
	if body["id"] != "rule-abc" {
		t.Errorf("id = %v", body["id"])
	}
}

func TestDeleteStopList_StorageError(t *testing.T) {
	svc := &mockStopListSvc{deleteErr: errors.New("db down")}
	h := NewStopListHandler(svc, zap.NewNop())
	rec := deleteRule(t, h, "rule-xyz")
	if rec.Code != http.StatusInternalServerError {
		t.Errorf("status = %d, want 500", rec.Code)
	}
}

// ── GET /live ────────────────────────────────────────────────────────────────

func TestLivez(t *testing.T) {
	rec := get(t, Live, "/live")
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d", rec.Code)
	}
	body := decodeJSON(t, rec)
	if body["status"] != "ok" {
		t.Errorf("status = %v", body["status"])
	}
}

// ── GET /ready ───────────────────────────────────────────────────────────────

func TestReadyz_AllOK(t *testing.T) {
	h := NewReadyHandler([]ReadinessProbe{
		{Name: "mongodb", Fn: func(_ context.Context) error { return nil }},
		{Name: "postgres", Fn: func(_ context.Context) error { return nil }},
	})
	rec := get(t, h.Ready, "/ready")
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	body := decodeJSON(t, rec)
	if body["status"] != "ok" {
		t.Errorf("status = %v", body["status"])
	}
	components, _ := body["components"].(map[string]any)
	for _, name := range []string{"mongodb", "postgres"} {
		if components[name] != "ok" {
			t.Errorf("component %s: status = %v", name, components[name])
		}
	}
}

func TestReadyz_ProbeFailure(t *testing.T) {
	h := NewReadyHandler([]ReadinessProbe{
		{Name: "mongodb", Fn: func(_ context.Context) error { return nil }},
		{Name: "postgres", Fn: func(_ context.Context) error { return errors.New("connection refused") }},
	})
	rec := get(t, h.Ready, "/ready")
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503", rec.Code)
	}
	body := decodeJSON(t, rec)
	if body["status"] != "unavailable" {
		t.Errorf("status = %v", body["status"])
	}
	components, _ := body["components"].(map[string]any)
	if components["postgres"] != "fail" {
		t.Errorf("postgres component: status = %v", components["postgres"])
	}
}

func TestReadyz_AllProbesFail(t *testing.T) {
	h := NewReadyHandler([]ReadinessProbe{
		{Name: "a", Fn: func(_ context.Context) error { return errors.New("err") }},
		{Name: "b", Fn: func(_ context.Context) error { return errors.New("err") }},
	})
	rec := get(t, h.Ready, "/ready")
	if rec.Code != http.StatusServiceUnavailable {
		t.Errorf("status = %d, want 503", rec.Code)
	}
}

func TestReadyz_NoProbes(t *testing.T) {
	h := NewReadyHandler(nil)
	rec := get(t, h.Ready, "/ready")
	if rec.Code != http.StatusOK {
		t.Errorf("empty probes: status = %d, want 200", rec.Code)
	}
}

// ── chi param injection for unit tests ────────────────────────────────────────

// withChiParam injects a chi URL parameter into the request context without
// needing a full chi router. Used to test handlers that call chi.URLParam.
func withChiParam(ctx context.Context, key, val string) context.Context {
	rctx := chi.NewRouteContext()
	rctx.URLParams.Add(key, val)
	return context.WithValue(ctx, chi.RouteCtxKey, rctx)
}
