package httpapi

import (
	"net/http"
	"strconv"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"go.uber.org/zap"

	"github.com/kirillkrasnov2109/TestWBProject/internal/metrics"
)

func NewRouter(
	trends *TrendsHandler,
	queries *QueriesHandler,
	stopList *StopListHandler,
	ready *ReadyHandler,
	logger *zap.Logger,
) http.Handler {
	r := chi.NewRouter()

	r.Use(middleware.RealIP)
	r.Use(middleware.Recoverer)
	r.Use(middleware.Timeout(30 * time.Second))
	r.Use(httpMetrics())
	r.Use(requestLogger(logger))

	r.Get("/v1/trends", trends.GetTrends)
	r.Get("/v1/queries/stats", queries.GetQueryStats)

	r.Get("/v1/stop-list", stopList.List)
	r.Post("/v1/stop-list", stopList.Add)
	r.Delete("/v1/stop-list/{id}", stopList.Remove)

	r.Get("/metrics", promhttp.Handler().ServeHTTP)
	r.Get("/live", Live)
	r.Get("/ready", ready.Ready)

	return r
}

// httpMetrics фиксирует http_requests_total и http_request_duration_seconds
// для каждого запроса, используя паттерн маршрута chi вместо сырого пути.
func httpMetrics() func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			t0 := time.Now()
			ww := middleware.NewWrapResponseWriter(w, r.ProtoMajor)
			next.ServeHTTP(ww, r)

			pattern := chi.RouteContext(r.Context()).RoutePattern()
			if pattern == "" {
				pattern = r.URL.Path
			}
			status := strconv.Itoa(ww.Status())
			metrics.HTTPRequestsTotal.WithLabelValues(r.Method, pattern, status).Inc()
			metrics.HTTPRequestDuration.WithLabelValues(r.Method, pattern).Observe(time.Since(t0).Seconds())
		})
	}
}

// requestLogger логирует метод, путь, статус и задержку каждого запроса.
// Инфраструктурные эндпоинты (/live, /ready, /metrics) пропускаются.
func requestLogger(logger *zap.Logger) func(http.Handler) http.Handler {
	skip := map[string]bool{
		"/live":    true,
		"/ready":   true,
		"/metrics": true,
	}
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if skip[r.URL.Path] {
				next.ServeHTTP(w, r)
				return
			}
			t0 := time.Now()
			ww := middleware.NewWrapResponseWriter(w, r.ProtoMajor)
			next.ServeHTTP(ww, r)
			logger.Info("http",
				zap.String("method", r.Method),
				zap.String("path", r.URL.Path),
				zap.String("query", r.URL.RawQuery),
				zap.Int("status", ww.Status()),
				zap.Duration("latency", time.Since(t0)),
			)
		})
	}
}
