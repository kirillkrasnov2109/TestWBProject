package httpapi

import (
	"context"
	"net/http"
	"time"
)

// ReadinessProbe — именованная проверка готовности компонента.
type ReadinessProbe struct {
	Name string
	Fn   func(ctx context.Context) error
}

// ReadyHandler обслуживает GET /ready.
// Запускает все зарегистрированные пробы с таймаутом 3 секунды.
// 200 — все компоненты готовы, 503 — хотя бы один не готов.
type ReadyHandler struct {
	probes []ReadinessProbe
}

func NewReadyHandler(probes []ReadinessProbe) *ReadyHandler {
	return &ReadyHandler{probes: probes}
}

func (h *ReadyHandler) Ready(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()

	components := make(map[string]string, len(h.probes))
	allOK := true

	for _, p := range h.probes {
		if err := p.Fn(ctx); err != nil {
			components[p.Name] = "fail"
			allOK = false
		} else {
			components[p.Name] = "ok"
		}
	}

	statusStr := "ok"
	httpStatus := http.StatusOK
	if !allOK {
		statusStr = "unavailable"
		httpStatus = http.StatusServiceUnavailable
	}

	writeJSON(w, httpStatus, map[string]any{
		"status":     statusStr,
		"components": components,
	})
}

// Live — проверка живости процесса (GET /live).
// Возвращает 200 пока процесс работает.
func Live(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}
