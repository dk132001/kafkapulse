package mcp

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/kafkapulse/backend/internal/auth"
	"github.com/kafkapulse/backend/internal/config"
	"github.com/kafkapulse/backend/internal/kafka"
)

type Server struct {
	cfg   config.Config
	kafka *kafka.Service
	audit *auth.AuditLogger
}

type RPCRequest struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      any             `json:"id"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params,omitempty"`
}

type RPCResponse struct {
	JSONRPC string    `json:"jsonrpc"`
	ID      any       `json:"id"`
	Result  any       `json:"result,omitempty"`
	Error   *RPCError `json:"error,omitempty"`
}

type RPCError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

type ToolDefinition struct {
	Name        string         `json:"name"`
	Description string         `json:"description"`
	InputSchema map[string]any `json:"inputSchema"`
}

func NewServer(cfg config.Config, k *kafka.Service, audit *auth.AuditLogger) *Server {
	return &Server{cfg: cfg, kafka: k, audit: audit}
}

func (s *Server) Handle(ctx context.Context, req RPCRequest) RPCResponse {
	switch req.Method {
	case "initialize":
		return RPCResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Result: map[string]any{
				"protocolVersion": "2024-11-05",
				"serverInfo": map[string]string{
					"name":    "kafkapulse-mcp",
					"version": "0.1.0",
				},
				"capabilities": map[string]any{
					"tools": map[string]any{},
				},
			},
		}

	case "tools/list":
		return RPCResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Result: map[string]any{
				"tools": s.Tools(),
			},
		}

	case "tools/call":
		var params struct {
			Name      string         `json:"name"`
			Arguments map[string]any `json:"arguments"`
		}
		if err := json.Unmarshal(req.Params, &params); err != nil {
			return errResp(req.ID, -32602, "invalid params: "+err.Error())
		}
		out, err := s.callTool(ctx, params.Name, params.Arguments)
		if s.audit != nil {
			actor := "local-operator"
			role := auth.RoleAdmin
			if p, ok := auth.PrincipalFromContext(ctx); ok {
				actor = p.Username
				role = p.EffectiveRole
			}
			status := 200
			if err != nil {
				status = 403
			}
			s.audit.Record(auth.AuditEntry{
				Actor:  actor,
				Role:   role,
				Method: "RPC",
				Path:   "/mcp",
				Action: "mcp:" + params.Name,
				Status: status,
				Source: "mcp",
			})
		}
		if err != nil {
			return errResp(req.ID, -32000, err.Error())
		}
		raw, _ := json.MarshalIndent(out, "", "  ")
		return RPCResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Result: map[string]any{
				"content": []map[string]string{
					{"type": "text", "text": string(raw)},
				},
			},
		}

	default:
		return errResp(req.ID, -32601, "method not found: "+req.Method)
	}
}

func (s *Server) Tools() []ToolDefinition {
	tools := []ToolDefinition{
		{
			Name:        "cluster_overview",
			Description: "Get Kafka cluster health, brokers, controller ID, topic count, partition count, and total consumer lag.",
			InputSchema: map[string]any{"type": "object", "properties": map[string]any{}},
		},
		{
			Name:        "list_topics",
			Description: "List Kafka topics with partition count, replication factor, and estimated message count.",
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"includeInternal": map[string]any{"type": "boolean"},
				},
			},
		},
		{
			Name:        "describe_topic",
			Description: "Inspect partition leaders, replicas, ISR, offsets, and non-default topic configs.",
			InputSchema: map[string]any{
				"type":     "object",
				"required": []string{"topic"},
				"properties": map[string]any{
					"topic": map[string]any{"type": "string"},
				},
			},
		},
		{
			Name:        "browse_messages",
			Description: "Fetch recent messages from a Kafka topic.",
			InputSchema: map[string]any{
				"type":     "object",
				"required": []string{"topic"},
				"properties": map[string]any{
					"topic": map[string]any{"type": "string"},
					"limit": map[string]any{"type": "integer", "default": 20},
				},
			},
		},
		{
			Name:        "get_consumer_lag",
			Description: "List all consumer groups, states, member counts, and per-partition lag.",
			InputSchema: map[string]any{"type": "object", "properties": map[string]any{}},
		},
	}

	if !s.cfg.MCPReadOnly {
		tools = append(tools, ToolDefinition{
			Name:        "produce_message",
			Description: "Produce a message to a Kafka topic (only enabled when MCP_READ_ONLY=false).",
			InputSchema: map[string]any{
				"type":     "object",
				"required": []string{"topic", "value"},
				"properties": map[string]any{
					"topic": map[string]any{"type": "string"},
					"key":   map[string]any{"type": "string"},
					"value": map[string]any{"type": "string"},
				},
			},
		})
	}
	return tools
}

func (s *Server) callTool(ctx context.Context, name string, args map[string]any) (any, error) {
	switch name {
	case "cluster_overview":
		return s.kafka.ClusterOverview(ctx), nil
	case "list_topics":
		inc, _ := args["includeInternal"].(bool)
		return s.kafka.ListTopics(ctx, inc)
	case "describe_topic":
		topic, _ := args["topic"].(string)
		if topic == "" {
			return nil, fmt.Errorf("topic is required")
		}
		return s.kafka.DescribeTopic(ctx, topic)
	case "browse_messages":
		topic, _ := args["topic"].(string)
		if topic == "" {
			return nil, fmt.Errorf("topic is required")
		}
		limit := 20
		if l, ok := args["limit"].(float64); ok && l > 0 {
			limit = int(l)
		}
		return s.kafka.BrowseMessages(ctx, topic, limit, true)
	case "get_consumer_lag":
		return s.kafka.ListConsumerGroups(ctx)
	case "produce_message":
		if p, ok := auth.PrincipalFromContext(ctx); ok && p.AuthEnabled && !auth.HasRole(p.EffectiveRole, auth.RoleOperator) {
			return nil, fmt.Errorf("insufficient role %q: operator role required to produce messages", p.EffectiveRole)
		}
		if s.cfg.MCPReadOnly {
			return nil, fmt.Errorf("MCP server is in read-only mode (MCP_READ_ONLY=true)")
		}
		topic, _ := args["topic"].(string)
		key, _ := args["key"].(string)
		val, _ := args["value"].(string)
		return s.kafka.ProduceMessage(ctx, topic, key, val, nil)
	default:
		return nil, fmt.Errorf("unknown tool: %s", name)
	}
}

func errResp(id any, code int, msg string) RPCResponse {
	return RPCResponse{
		JSONRPC: "2.0",
		ID:      id,
		Error:   &RPCError{Code: code, Message: msg},
	}
}
