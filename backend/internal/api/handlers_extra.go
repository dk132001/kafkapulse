package api

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"github.com/kafkapulse/backend/internal/auth"
	"github.com/kafkapulse/backend/internal/kafka"
)

var proxyClient = &http.Client{Timeout: 8 * time.Second}

func (s *Server) handleAuthConfig(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{
		"authEnabled": s.cfg.AuthEnabled,
		"issuerUrl":   s.cfg.KeycloakIssuerURL,
		"clientId":    s.cfg.KeycloakClientID,
	})
}

func (s *Server) handleAuthMe(w http.ResponseWriter, r *http.Request) {
	p, ok := auth.PrincipalFromContext(r.Context())
	if !ok {
		writeErr(w, http.StatusUnauthorized, fmt.Errorf("unauthenticated"))
		return
	}
	writeJSON(w, http.StatusOK, p)
}

func (s *Server) handleAuditLog(w http.ResponseWriter, r *http.Request) {
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	if s.audit == nil {
		writeJSON(w, http.StatusOK, []auth.AuditEntry{})
		return
	}
	writeJSON(w, http.StatusOK, s.audit.Recent(limit))
}

func (s *Server) handleListClusters(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, s.kafka.ListClusters())
}

func (s *Server) handleSwitchCluster(w http.ResponseWriter, r *http.Request) {
	var profile kafka.ClusterProfile
	if err := json.NewDecoder(r.Body).Decode(&profile); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	if err := s.kafka.AddOrSwitchCluster(profile); err != nil {
		writeErr(w, http.StatusBadGateway, err)
		return
	}
	writeJSON(w, http.StatusOK, s.kafka.ListClusters())
}

func (s *Server) handleDeleteCluster(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if err := s.kafka.DeleteCluster(id); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	writeJSON(w, http.StatusOK, s.kafka.ListClusters())
}

func (s *Server) handleDiagnostics(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Brokers []string `json:"brokers"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil || len(body.Brokers) == 0 {
		writeErr(w, http.StatusBadRequest, fmt.Errorf("brokers array is required"))
		return
	}
	writeJSON(w, http.StatusOK, s.kafka.TestConnectivity(body.Brokers))
}

func (s *Server) handleDeleteTopic(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	if err := s.kafka.DeleteTopic(r.Context(), name); err != nil {
		writeErr(w, http.StatusBadGateway, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"deleted": name})
}

func (s *Server) handleResetGroupOffsets(w http.ResponseWriter, r *http.Request) {
	group := r.PathValue("group")
	var body struct {
		Topic  string `json:"topic"`
		Mode   string `json:"mode"`
		Offset int64  `json:"offset"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.Topic == "" {
		writeErr(w, http.StatusBadRequest, fmt.Errorf("topic and mode are required"))
		return
	}
	if err := s.kafka.ResetConsumerGroupOffsets(r.Context(), group, body.Topic, body.Mode, body.Offset); err != nil {
		writeErr(w, http.StatusBadGateway, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"reset": group, "topic": body.Topic, "mode": body.Mode})
}

func (s *Server) handleDeleteGroup(w http.ResponseWriter, r *http.Request) {
	group := r.PathValue("group")
	if err := s.kafka.DeleteConsumerGroup(r.Context(), group); err != nil {
		writeErr(w, http.StatusBadGateway, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"deleted": group})
}

func (s *Server) handleListACLs(w http.ResponseWriter, r *http.Request) {
	acls, err := s.kafka.ListACLs(r.Context())
	if err != nil {
		writeErr(w, http.StatusBadGateway, err)
		return
	}
	writeJSON(w, http.StatusOK, acls)
}

func (s *Server) handleListSchemas(w http.ResponseWriter, r *http.Request) {
	srURL, _ := s.kafka.EcosystemURLs()
	if srURL == "" {
		writeJSON(w, http.StatusOK, map[string]any{"configured": false, "subjects": []string{}})
		return
	}
	data, code, err := proxyGet(r, srURL+"/subjects")
	if err != nil {
		writeErr(w, http.StatusBadGateway, err)
		return
	}
	if code >= 300 {
		writeErr(w, code, fmt.Errorf("schema registry returned HTTP %d", code))
		return
	}
	subjects := []string{}
	_ = json.Unmarshal(data, &subjects)
	if subjects == nil {
		subjects = []string{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"configured": true, "subjects": subjects})
}

func (s *Server) handleGetSchema(w http.ResponseWriter, r *http.Request) {
	srURL, _ := s.kafka.EcosystemURLs()
	if srURL == "" {
		writeErr(w, http.StatusBadRequest, fmt.Errorf("SCHEMA_REGISTRY_URL is not configured"))
		return
	}
	subject := url.PathEscape(r.PathValue("subject"))
	data, code, err := proxyGet(r, srURL+"/subjects/"+subject+"/versions/latest")
	if err != nil {
		writeErr(w, http.StatusBadGateway, err)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_, _ = w.Write(data)
}

func (s *Server) handleListConnectors(w http.ResponseWriter, r *http.Request) {
	_, connectURL := s.kafka.EcosystemURLs()
	if connectURL == "" {
		writeJSON(w, http.StatusOK, map[string]any{"configured": false, "connectors": []any{}})
		return
	}
	data, code, err := proxyGet(r, connectURL+"/connectors?expand=status&expand=info")
	if err != nil {
		writeErr(w, http.StatusBadGateway, err)
		return
	}
	if code >= 300 {
		writeErr(w, code, fmt.Errorf("kafka connect returned HTTP %d", code))
		return
	}
	var raw any
	_ = json.Unmarshal(data, &raw)
	writeJSON(w, http.StatusOK, map[string]any{"configured": true, "connectors": raw})
}

func (s *Server) handleRestartConnector(w http.ResponseWriter, r *http.Request) {
	_, connectURL := s.kafka.EcosystemURLs()
	if connectURL == "" {
		writeErr(w, http.StatusBadRequest, fmt.Errorf("KAFKA_CONNECT_URL is not configured"))
		return
	}
	name := url.PathEscape(r.PathValue("name"))
	req, err := http.NewRequestWithContext(r.Context(), http.MethodPost, connectURL+"/connectors/"+name+"/restart", nil)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	resp, err := proxyClient.Do(req)
	if err != nil {
		writeErr(w, http.StatusBadGateway, err)
		return
	}
	defer resp.Body.Close()
	writeJSON(w, resp.StatusCode, map[string]string{"restarted": r.PathValue("name")})
}

func proxyGet(r *http.Request, targetURL string) ([]byte, int, error) {
	req, err := http.NewRequestWithContext(r.Context(), http.MethodGet, targetURL, nil)
	if err != nil {
		return nil, 0, err
	}
	resp, err := proxyClient.Do(req)
	if err != nil {
		return nil, 0, err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, 2<<20))
	return data, resp.StatusCode, err
}
