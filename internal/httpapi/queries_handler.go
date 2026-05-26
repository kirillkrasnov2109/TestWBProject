package httpapi

import (
	"net/http"

	"github.com/kirillkrasnov2109/TestWBProject/internal/aggregator"
	"github.com/kirillkrasnov2109/TestWBProject/internal/normalize"
)

// queryStatsProvider — интерфейс запроса живой статистики из агрегатора.
type queryStatsProvider interface {
	QueryStats(exactKey string) (aggregator.QueryStat, bool)
}

// QueriesHandler обслуживает GET /v1/queries/stats.
type QueriesHandler struct {
	stats queryStatsProvider
}

func NewQueriesHandler(stats queryStatsProvider) *QueriesHandler {
	return &QueriesHandler{stats: stats}
}

func (h *QueriesHandler) GetQueryStats(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()

	rawQuery := q.Get("query")
	if rawQuery == "" {
		writeError(w, http.StatusBadRequest, "query parameter is required")
		return
	}

	match := q.Get("match")
	if match == "" {
		match = "exact"
	}
	if match != "exact" {
		writeError(w, http.StatusBadRequest, "only match=exact is supported")
		return
	}

	exactKey := normalize.Query(rawQuery)
	stat, found := h.stats.QueryStats(exactKey)
	if !found {
		writeError(w, http.StatusNotFound, "query not found in current window")
		return
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"query":         rawQuery,
		"exact_key":     exactKey,
		"match":         match,
		"score":         stat.Score,
		"raw_count":     stat.RawCount,
		"unique_actors": stat.UniqueActors,
	})
}
