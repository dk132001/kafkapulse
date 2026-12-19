package api

import (
	"encoding/json"
	"fmt"
	"net/http"

	"github.com/kafkapulse/backend/internal/alerts"
)

func (s *Server) handleMetrics(w http.ResponseWriter, _ *http.Request) {
	if s.metrics == nil {
		writeJSON(w, http.StatusOK, map[string]any{"history": []any{}})
		return
	}
	writeJSON(w, http.StatusOK, s.metrics.Response())
}

func (s *Server) handleMetricsPrometheus(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	if s.metrics == nil {
		w.WriteHeader(http.StatusOK)
		return
	}
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(s.metrics.PrometheusText()))
}

func (s *Server) handleGetAlertsConfig(w http.ResponseWriter, _ *http.Request) {
	if s.alerts == nil {
		writeJSON(w, http.StatusOK, alerts.AlertConfigResponse{Rules: []alerts.AlertRule{}})
		return
	}
	writeJSON(w, http.StatusOK, s.alerts.Config())
}

func (s *Server) handleUpdateAlertsChannels(w http.ResponseWriter, r *http.Request) {
	if s.alerts == nil {
		writeErr(w, http.StatusServiceUnavailable, fmt.Errorf("alerts manager unavailable"))
		return
	}
	var body alerts.ChannelsConfig
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	if err := s.alerts.UpdateChannels(body); err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	writeJSON(w, http.StatusOK, s.alerts.Config())
}

func (s *Server) handleUpsertAlertRule(w http.ResponseWriter, r *http.Request) {
	if s.alerts == nil {
		writeErr(w, http.StatusServiceUnavailable, fmt.Errorf("alerts manager unavailable"))
		return
	}
	var rule alerts.AlertRule
	if err := json.NewDecoder(r.Body).Decode(&rule); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	saved, err := s.alerts.UpsertRule(rule)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	writeJSON(w, http.StatusOK, saved)
}

func (s *Server) handleDeleteAlertRule(w http.ResponseWriter, r *http.Request) {
	if s.alerts == nil {
		writeErr(w, http.StatusServiceUnavailable, fmt.Errorf("alerts manager unavailable"))
		return
	}
	id := r.PathValue("id")
	if err := s.alerts.DeleteRule(id); err != nil {
		writeErr(w, http.StatusNotFound, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"deleted": id})
}

func (s *Server) handleGetAlertsHistory(w http.ResponseWriter, _ *http.Request) {
	if s.alerts == nil {
		writeJSON(w, http.StatusOK, alerts.AlertHistoryResponse{Active: []alerts.AlertEvent{}, History: []alerts.AlertEvent{}})
		return
	}
	writeJSON(w, http.StatusOK, s.alerts.History())
}

func (s *Server) handleTestAlert(w http.ResponseWriter, r *http.Request) {
	if s.alerts == nil {
		writeErr(w, http.StatusServiceUnavailable, fmt.Errorf("alerts manager unavailable"))
		return
	}
	var body struct {
		Channel string `json:"channel"`
	}
	_ = json.NewDecoder(r.Body).Decode(&body)
	ev := s.alerts.SendTest(r.Context(), s.kafka.ActiveClusterName(), body.Channel)
	writeJSON(w, http.StatusOK, ev)
}
