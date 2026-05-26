package httpapi

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"

	"github.com/go-chi/chi/v5"
	"go.uber.org/zap"

	"github.com/kirillkrasnov2109/TestWBProject/internal/model"
)

// stopListService — подмножество stoplist.Service, используемое хэндлером.
// Определён здесь, чтобы хэндлер не зависел напрямую от пакета stoplist.
type stopListService interface {
	List(ctx context.Context) ([]model.StopListRule, error)
	Create(ctx context.Context, rule model.StopListRule) (model.StopListRule, error)
	Delete(ctx context.Context, id string) error
}

// StopListHandler обслуживает /v1/stop-list.
type StopListHandler struct {
	svc    stopListService
	logger *zap.Logger
}

func NewStopListHandler(svc stopListService, logger *zap.Logger) *StopListHandler {
	return &StopListHandler{svc: svc, logger: logger}
}

func (h *StopListHandler) List(w http.ResponseWriter, r *http.Request) {
	all, err := h.svc.List(r.Context())
	if err != nil {
		h.logger.Error("stoplist list", zap.Error(err))
		writeError(w, http.StatusInternalServerError, "storage error")
		return
	}
	active := make([]model.StopListRule, 0, len(all))
	for _, rule := range all {
		if rule.IsActive() {
			active = append(active, rule)
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"rules": active,
		"count": len(active),
	})
}

type createRuleRequest struct {
	Value  string                 `json:"value"`
	Type   model.StopListRuleType `json:"type"`
	Reason string                 `json:"reason"`
}

func (h *StopListHandler) Add(w http.ResponseWriter, r *http.Request) {
	var req createRuleRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON")
		return
	}
	req.Value = strings.TrimSpace(req.Value)
	if req.Value == "" {
		writeError(w, http.StatusBadRequest, "value is required")
		return
	}
	if req.Type == "" {
		req.Type = model.StopListRuleTypeExact
	}

	rule := model.StopListRule{
		Value:  req.Value,
		Type:   req.Type,
		Reason: req.Reason,
	}
	if err := rule.Validate(); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}

	created, err := h.svc.Create(r.Context(), rule)
	if err != nil {
		h.logger.Error("stoplist create", zap.String("value", req.Value), zap.Error(err))
		writeError(w, http.StatusInternalServerError, "storage error")
		return
	}
	writeJSON(w, http.StatusCreated, created)
}

func (h *StopListHandler) Remove(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimSpace(chi.URLParam(r, "id"))
	if id == "" {
		writeError(w, http.StatusBadRequest, "id is required")
		return
	}
	if err := h.svc.Delete(r.Context(), id); err != nil {
		h.logger.Error("stoplist delete", zap.String("id", id), zap.Error(err))
		writeError(w, http.StatusInternalServerError, "storage error")
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"id": id, "status": "deleted"})
}
