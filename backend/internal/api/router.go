package api

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"

	"github.com/kafkapulse/backend/internal/ai"
	"github.com/kafkapulse/backend/internal/config"
	"github.com/kafkapulse/backend/internal/kafka"
	"github.com/kafkapulse/backend/internal/mcp"
)

type Server struct {
	cfg   config.Config
	kafka *kafka.Service
	ai    *ai.Service
	mcp   *mcp.Server
}

func NewRouter(cfg config.Config, k *kafka.Service, a *ai.Service, m *mcp.Server) http.Handler {
	s := &Server{cfg: cfg, kafka: k, ai: a, mcp: m}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/health", s.handleHealth)
	mux.HandleFunc("GET /api/overview", s.handleOverview)
	mux.HandleFunc("GET /api/clusters", s.handleListClusters)
	mux.HandleFunc("POST /api/clusters", s.handleSwitchCluster)
	mux.HandleFunc("POST /api/diagnostics", s.handleDiagnostics)
	mux.HandleFunc("GET /api/topics", s.handleListTopics)
	mux.HandleFunc("POST /api/topics", s.handleCreateTopic)
	mux.HandleFunc("GET /api/topics/{name}", s.handleDescribeTopic)
	mux.HandleFunc("DELETE /api/topics/{name}", s.handleDeleteTopic)
	mux.HandleFunc("GET /api/topics/{name}/messages", s.handleBrowseMessages)
	mux.HandleFunc("GET /api/topics/{name}/tail", s.handleTailMessages)
	mux.HandleFunc("POST /api/topics/{name}/produce", s.handleProduceMessage)
	mux.HandleFunc("GET /api/consumer-groups", s.handleConsumerGroups)
	mux.HandleFunc("POST /api/consumer-groups/{group}/reset", s.handleResetGroupOffsets)
	mux.HandleFunc("DELETE /api/consumer-groups/{group}", s.handleDeleteGroup)
	mux.HandleFunc("GET /api/acls", s.handleListACLs)
	mux.HandleFunc("GET /api/schemas", s.handleListSchemas)
	mux.HandleFunc("GET /api/schemas/{subject}", s.handleGetSchema)
	mux.HandleFunc("GET /api/connect/connectors", s.handleListConnectors)
	mux.HandleFunc("POST /api/connect/connectors/{name}/restart", s.handleRestartConnector)
	mux.HandleFunc("POST /api/ai/insights", s.handleAIInsights)
	mux.HandleFunc("POST /mcp", s.handleMCP)
	mux.HandleFunc("GET /mcp/tools", s.handleMCPTools)

	return withCORS(mux)
}

func withCORS(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Methods", "GET, POST, DELETE, OPTIONS")
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type, Authorization")
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func (s *Server) handleHealth(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{
		"status":      "ok",
		"cluster":     s.cfg.ClusterName,
		"mcpReadOnly": s.cfg.MCPReadOnly,
		"aiModel":     s.cfg.AIModel,
	})
}

func (s *Server) handleOverview(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, s.kafka.ClusterOverview(r.Context()))
}

func (s *Server) handleListTopics(w http.ResponseWriter, r *http.Request) {
	inc := r.URL.Query().Get("internal") == "true"
	topics, err := s.kafka.ListTopics(r.Context(), inc)
	if err != nil {
		writeErr(w, http.StatusBadGateway, err)
		return
	}
	writeJSON(w, http.StatusOK, topics)
}

func (s *Server) handleCreateTopic(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Name              string `json:"name"`
		Partitions        int32  `json:"partitions"`
		ReplicationFactor int16  `json:"replicationFactor"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.Name == "" {
		writeErr(w, http.StatusBadRequest, fmt.Errorf("topic name is required"))
		return
	}
	if err := s.kafka.CreateTopic(r.Context(), body.Name, body.Partitions, body.ReplicationFactor); err != nil {
		writeErr(w, http.StatusBadGateway, err)
		return
	}
	writeJSON(w, http.StatusCreated, map[string]string{"created": body.Name})
}

func (s *Server) handleDescribeTopic(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	detail, err := s.kafka.DescribeTopic(r.Context(), name)
	if err != nil {
		writeErr(w, http.StatusNotFound, err)
		return
	}
	writeJSON(w, http.StatusOK, detail)
}

func (s *Server) handleBrowseMessages(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	fromEnd := r.URL.Query().Get("from") != "start"

	msgs, err := s.kafka.BrowseMessages(r.Context(), name, limit, fromEnd)
	if err != nil {
		writeErr(w, http.StatusBadGateway, err)
		return
	}
	writeJSON(w, http.StatusOK, msgs)
}

func (s *Server) handleTailMessages(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	flusher, ok := w.(http.Flusher)
	if !ok {
		writeErr(w, http.StatusInternalServerError, fmt.Errorf("streaming unsupported"))
		return
	}

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")

	ch := make(chan kafka.MessageRecord, 32)
	errCh := make(chan error, 1)
	go func() {
		errCh <- s.kafka.TailMessages(r.Context(), name, ch)
	}()

	for {
		select {
		case <-r.Context().Done():
			return
		case err := <-errCh:
			if err != nil {
				fmt.Fprintf(w, "event: error\ndata: %s\n\n", err.Error())
				flusher.Flush()
			}
			return
		case msg := <-ch:
			data, _ := json.Marshal(msg)
			fmt.Fprintf(w, "data: %s\n\n", data)
			flusher.Flush()
		}
	}
}

func (s *Server) handleProduceMessage(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	var body struct {
		Key     string            `json:"key"`
		Value   string            `json:"value"`
		Headers map[string]string `json:"headers"`
		Count   int               `json:"count"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	if body.Count > 1 {
		recs, err := s.kafka.ProduceBatch(r.Context(), name, body.Key, body.Value, body.Headers, body.Count)
		if err != nil {
			writeErr(w, http.StatusBadGateway, err)
			return
		}
		writeJSON(w, http.StatusCreated, recs)
		return
	}
	rec, err := s.kafka.ProduceMessage(r.Context(), name, body.Key, body.Value, body.Headers)
	if err != nil {
		writeErr(w, http.StatusBadGateway, err)
		return
	}
	writeJSON(w, http.StatusCreated, rec)
}

func (s *Server) handleConsumerGroups(w http.ResponseWriter, r *http.Request) {
	groups, err := s.kafka.ListConsumerGroups(r.Context())
	if err != nil {
		writeErr(w, http.StatusBadGateway, err)
		return
	}
	writeJSON(w, http.StatusOK, groups)
}

func (s *Server) handleAIInsights(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Question string `json:"question"`
		Topic    string `json:"topic"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.Question == "" {
		writeErr(w, http.StatusBadRequest, fmt.Errorf("question is required"))
		return
	}

	overview := s.kafka.ClusterOverview(r.Context())
	topics, _ := s.kafka.ListTopics(r.Context(), false)
	groups, _ := s.kafka.ListConsumerGroups(r.Context())
	var samples []kafka.MessageRecord
	if body.Topic != "" {
		samples, _ = s.kafka.BrowseMessages(r.Context(), body.Topic, 10, true)
	}

	resp := s.ai.Analyze(r.Context(), ai.InsightRequest{
		Question: body.Question,
		Topic:    body.Topic,
		Overview: overview,
		Topics:   topics,
		Groups:   groups,
		Samples:  samples,
	})
	writeJSON(w, http.StatusOK, resp)
}

func (s *Server) handleMCP(w http.ResponseWriter, r *http.Request) {
	var req mcp.RPCRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, mcp.RPCResponse{
			JSONRPC: "2.0",
			Error:   &mcp.RPCError{Code: -32700, Message: "parse error"},
		})
		return
	}
	writeJSON(w, http.StatusOK, s.mcp.Handle(r.Context(), req))
}

func (s *Server) handleMCPTools(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{
		"readOnly": s.cfg.MCPReadOnly,
		"tools":    s.mcp.Tools(),
	})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeErr(w http.ResponseWriter, status int, err error) {
	writeJSON(w, status, map[string]string{"error": err.Error()})
}
