package ai

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"strings"
	"time"

	"github.com/kafkapulse/backend/internal/config"
	"github.com/kafkapulse/backend/internal/kafka"
)

type Service struct {
	cfg        config.Config
	httpClient *http.Client
}

type InsightRequest struct {
	Question string                `json:"question"`
	Topic    string                `json:"topic,omitempty"`
	Overview kafka.ClusterOverview `json:"overview"`
	Topics   []kafka.TopicSummary  `json:"topics,omitempty"`
	Groups   []kafka.ConsumerGroupSummary `json:"groups,omitempty"`
	Samples  []kafka.MessageRecord `json:"samples,omitempty"`
}

type InsightResponse struct {
	Answer       string `json:"answer"`
	Provider     string `json:"provider"`
	Model        string `json:"model"`
	PIIRedacted  bool   `json:"piiRedacted"`
	FallbackUsed bool   `json:"fallbackUsed"`
}

var (
	emailRe = regexp.MustCompile(`[a-zA-Z0-9._%+\-]+@[a-zA-Z0-9.\-]+\.[a-zA-Z]{2,}`)
	jwtRe   = regexp.MustCompile(`eyJ[a-zA-Z0-9_\-]+\.eyJ[a-zA-Z0-9_\-]+\.[a-zA-Z0-9_\-]+`)
	cardRe  = regexp.MustCompile(`\b(?:\d[ -]*?){13,16}\b`)
	ipv4Re  = regexp.MustCompile(`\b(?:\d{1,3}\.){3}\d{1,3}\b`)
)

func NewService(cfg config.Config) *Service {
	return &Service{
		cfg: cfg,
		httpClient: &http.Client{
			Timeout: 25 * time.Second,
		},
	}
}

func RedactPII(input string) string {
	out := jwtRe.ReplaceAllString(input, "[REDACTED_JWT]")
	out = emailRe.ReplaceAllString(out, "[REDACTED_EMAIL]")
	out = cardRe.ReplaceAllString(out, "[REDACTED_CARD]")
	out = ipv4Re.ReplaceAllString(out, "[REDACTED_IP]")
	return out
}

func (s *Service) Analyze(ctx context.Context, req InsightRequest) InsightResponse {
	contextPayload := s.buildContextSummary(req)
	if s.cfg.AIPIIRedaction {
		contextPayload = RedactPII(contextPayload)
	}

	answer, err := s.callOpenAICompatible(ctx, req.Question, contextPayload)
	if err == nil && strings.TrimSpace(answer) != "" {
		return InsightResponse{
			Answer:      answer,
			Provider:    s.cfg.AIBaseURL,
			Model:       s.cfg.AIModel,
			PIIRedacted: s.cfg.AIPIIRedaction,
		}
	}

	// Deterministic local fallback if no LLM endpoint is configured/running
	return InsightResponse{
		Answer:       buildHeuristicInsight(req, err),
		Provider:     "local-heuristic",
		Model:        "built-in-analyzer",
		PIIRedacted:  s.cfg.AIPIIRedaction,
		FallbackUsed: true,
	}
}

func (s *Service) buildContextSummary(req InsightRequest) string {
	var b strings.Builder
	fmt.Fprintf(&b, "Cluster: %s (connected=%v, brokers=%d, topics=%d, partitions=%d, underReplicated=%d, totalLag=%d)\n",
		req.Overview.ClusterName, req.Overview.Connected, len(req.Overview.Brokers),
		req.Overview.TopicCount, req.Overview.PartitionCount,
		req.Overview.UnderReplicatedCount, req.Overview.TotalConsumerLag)

	if len(req.Topics) > 0 {
		b.WriteString("Top Topics:\n")
		max := len(req.Topics)
		if max > 15 {
			max = 15
		}
		for _, t := range req.Topics[:max] {
			fmt.Fprintf(&b, "- %s (partitions=%d, rf=%d, msgs=%d, underRep=%d)\n",
				t.Name, t.Partitions, t.ReplicationFactor, t.MessageCount, t.UnderReplicated)
		}
	}

	if len(req.Groups) > 0 {
		b.WriteString("Consumer Groups:\n")
		max := len(req.Groups)
		if max > 15 {
			max = 15
		}
		for _, g := range req.Groups[:max] {
			fmt.Fprintf(&b, "- %s (state=%s, members=%d, lag=%d)\n",
				g.GroupID, g.State, g.Members, g.TotalLag)
		}
	}

	if len(req.Samples) > 0 {
		fmt.Fprintf(&b, "Sample Messages for topic %q:\n", req.Topic)
		max := len(req.Samples)
		if max > 8 {
			max = 8
		}
		for _, m := range req.Samples[:max] {
			val := m.Value
			if len(val) > 300 {
				val = val[:300] + "..."
			}
			fmt.Fprintf(&b, "- [p=%d o=%d key=%q] %s\n", m.Partition, m.Offset, m.Key, val)
		}
	}

	return b.String()
}

type chatCompletionReq struct {
	Model       string        `json:"model"`
	Messages    []chatMessage `json:"messages"`
	Temperature float64       `json:"temperature"`
}

type chatMessage struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

type chatCompletionResp struct {
	Choices []struct {
		Message chatMessage `json:"message"`
	} `json:"choices"`
}

func (s *Service) callOpenAICompatible(ctx context.Context, question, contextPayload string) (string, error) {
	if s.cfg.AIBaseURL == "" {
		return "", fmt.Errorf("AI_BASE_URL not set")
	}

	payload := chatCompletionReq{
		Model:       s.cfg.AIModel,
		Temperature: 0.2,
		Messages: []chatMessage{
			{
				Role: "system",
				Content: "You are KafkaPulse AI, an Apache Kafka SRE & streaming architect copilot. " +
					"Analyze the provided cluster telemetry, consumer lag, and redacted message samples. " +
					"Be concise, actionable, and highlight anomalies, lag bottlenecks, or schema patterns.",
			},
			{
				Role:    "user",
				Content: fmt.Sprintf("Telemetry Context:\n%s\n\nUser Question: %s", contextPayload, question),
			},
		},
	}

	body, err := json.Marshal(payload)
	if err != nil {
		return "", err
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.cfg.AIBaseURL+"/chat/completions", bytes.NewReader(body))
	if err != nil {
		return "", err
	}
	req.Header.Set("Content-Type", "application/json")
	if s.cfg.AIAPIKey != "" {
		req.Header.Set("Authorization", "Bearer "+s.cfg.AIAPIKey)
	}

	resp, err := s.httpClient.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 300 {
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return "", fmt.Errorf("LLM HTTP %d: %s", resp.StatusCode, string(raw))
	}

	var decoded chatCompletionResp
	if err := json.NewDecoder(resp.Body).Decode(&decoded); err != nil {
		return "", err
	}
	if len(decoded.Choices) == 0 {
		return "", fmt.Errorf("empty LLM choices")
	}
	return decoded.Choices[0].Message.Content, nil
}

func buildHeuristicInsight(req InsightRequest, llmErr error) string {
	var b strings.Builder
	b.WriteString("### Local Cluster Health & Insights (Offline Analyzer)\n\n")
	if !req.Overview.Connected {
		fmt.Fprintf(&b, "- **Connection Issue:** Cluster `%s` is unreachable (%s).\n", req.Overview.ClusterName, req.Overview.Error)
	} else {
		fmt.Fprintf(&b, "- **Cluster:** `%s` is healthy with **%d** broker(s), **%d** user topic(s), and **%d** total partition(s).\n",
			req.Overview.ClusterName, len(req.Overview.Brokers), req.Overview.TopicCount, req.Overview.PartitionCount)
	}

	if len(req.Topics) > 0 {
		var totalMsgs int64
		for _, t := range req.Topics {
			totalMsgs += t.MessageCount
		}
		fmt.Fprintf(&b, "- **Topic Volume:** %d user topic(s) holding ~%d total message(s).\n", len(req.Topics), totalMsgs)
	}

	if req.Overview.UnderReplicatedCount > 0 {
		fmt.Fprintf(&b, "- **Warning:** %d partition(s) are under-replicated. Check broker disk/network health.\n", req.Overview.UnderReplicatedCount)
	} else if req.Overview.Connected {
		b.WriteString("- **Replication Health:** All partitions have synchronized ISRs (0 under-replicated).\n")
	}

	var lagged []string
	for _, g := range req.Groups {
		if g.TotalLag > 0 {
			lagged = append(lagged, fmt.Sprintf("`%s` (lag=%d, state=%s)", g.GroupID, g.TotalLag, g.State))
		}
	}
	if len(lagged) > 0 {
		fmt.Fprintf(&b, "- **Consumer Lag Detected:** %s\n", strings.Join(lagged, ", "))
	} else if len(req.Groups) > 0 {
		b.WriteString("- **Consumer Groups:** All active consumer groups are caught up (0 lag).\n")
	}

	if len(req.Samples) > 0 {
		fmt.Fprintf(&b, "- **Topic `%s`:** Inspected %d recent message(s).\n", req.Topic, len(req.Samples))
	}

	if llmErr != nil {
		fmt.Fprintf(&b, "\n> *Note: External/local LLM endpoint was not reachable (%v). Configure `AI_BASE_URL` (e.g. Ollama at `http://localhost:11434/v1` or any OpenAI-compatible API) for natural-language reasoning.*", llmErr)
	}
	return b.String()
}
