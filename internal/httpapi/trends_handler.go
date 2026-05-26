package httpapi

import (
	"encoding/json"
	"net/http"
	"strconv"
	"time"

	"github.com/kirillkrasnov2109/TestWBProject/internal/metrics"
	"github.com/kirillkrasnov2109/TestWBProject/internal/model"
)

const (
	defaultLimit = 10
	maxLimit     = 100
)

// snapshotProvider — интерфейс чтения атомарного снимка трендов.
type snapshotProvider interface {
	GetSnapshot() *model.TrendSnapshot
}

// TrendsHandler обслуживает GET /v1/trends.
type TrendsHandler struct {
	provider snapshotProvider
	topK     int
}

func NewTrendsHandler(provider snapshotProvider, topK int) *TrendsHandler {
	return &TrendsHandler{provider: provider, topK: topK}
}

type trendsResponse struct {
	GeneratedAt time.Time         `json:"generated_at"`
	WindowSec   int               `json:"window_sec"`
	Match       string            `json:"match"`
	Limit       int               `json:"limit"`
	Items       []model.TrendItem `json:"items"`
}

// GetTrends возвращает предвычисленный Top-N снимок.
// Один atomic.Load + JSON-кодирование — без I/O и блокировок.
func (h *TrendsHandler) GetTrends(w http.ResponseWriter, r *http.Request) {
	t0 := time.Now()
	metrics.TrendTopRequests.Inc()
	defer func() { metrics.TrendTopRequestDuration.Observe(time.Since(t0).Seconds()) }()

	q := r.URL.Query()

	match := q.Get("match")
	if match == "" {
		match = "exact"
	}
	if match != "exact" {
		writeError(w, http.StatusBadRequest, "only match=exact is supported")
		return
	}

	limit := defaultLimit
	if raw := q.Get("limit"); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n > 0 {
			limit = n
		} else if err != nil || n <= 0 {
			writeError(w, http.StatusBadRequest, "limit must be a positive integer")
			return
		}
	}
	if limit > maxLimit {
		limit = maxLimit
	}
	if limit > h.topK {
		limit = h.topK
	}

	snap := h.provider.GetSnapshot()
	items := snap.Items
	if len(items) > limit {
		items = items[:limit]
	}
	if items == nil {
		items = []model.TrendItem{}
	}

	writeJSON(w, http.StatusOK, trendsResponse{
		GeneratedAt: snap.GeneratedAt,
		WindowSec:   snap.WindowSec,
		Match:       match,
		Limit:       limit,
		Items:       items,
	})
}

// _-------------------
// Вспомогательные функции JSON
// _-------------------

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}
