package alerts

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/smtp"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/kafkapulse/backend/internal/metrics"
)

const maxHistoryEvents = 100

type SlackConfig struct {
	Enabled    bool   `json:"enabled"`
	WebhookURL string `json:"webhookUrl,omitempty"`
	HasSecret  bool   `json:"hasSecret,omitempty"`
}

type TeamsConfig struct {
	Enabled    bool   `json:"enabled"`
	WebhookURL string `json:"webhookUrl,omitempty"`
	HasSecret  bool   `json:"hasSecret,omitempty"`
}

type EmailConfig struct {
	Enabled   bool     `json:"enabled"`
	Host      string   `json:"host,omitempty"`
	Port      int      `json:"port,omitempty"`
	Username  string   `json:"username,omitempty"`
	Password  string   `json:"password,omitempty"`
	From      string   `json:"from,omitempty"`
	To        []string `json:"to,omitempty"`
	UseTLS    bool     `json:"useTls,omitempty"`
	HasSecret bool     `json:"hasSecret,omitempty"`
}

type ChannelsConfig struct {
	Slack SlackConfig `json:"slack"`
	Teams TeamsConfig `json:"teams"`
	Email EmailConfig `json:"email"`
}

type AlertRule struct {
	ID          string   `json:"id"`
	Name        string   `json:"name"`
	Metric      string   `json:"metric"`   // total_lag, backpressure_score, under_replicated, broker_latency_ms, lag_delta_per_sec, broker_disconnected
	Operator    string   `json:"operator"` // >, >=, ==
	Threshold   float64  `json:"threshold"`
	Severity    string   `json:"severity"` // info, warning, critical
	Enabled     bool     `json:"enabled"`
	CooldownSec int      `json:"cooldownSec"`
	Channels    []string `json:"channels"` // slack, teams, email
}

type DeliveryResult struct {
	Channel string `json:"channel"`
	Status  string `json:"status"` // sent, failed, skipped
	Error   string `json:"error,omitempty"`
}

type AlertEvent struct {
	ID          string           `json:"id"`
	Timestamp   time.Time        `json:"timestamp"`
	RuleID      string           `json:"ruleId"`
	RuleName    string           `json:"ruleName"`
	Severity    string           `json:"severity"`
	ClusterName string           `json:"clusterName"`
	Metric      string           `json:"metric"`
	Value       float64          `json:"value"`
	Threshold   float64          `json:"threshold"`
	Message     string           `json:"message"`
	Type        string           `json:"type"` // fired, resolved, test
	Deliveries  []DeliveryResult `json:"deliveries"`
}

type AlertConfigResponse struct {
	Channels ChannelsConfig `json:"channels"`
	Rules    []AlertRule    `json:"rules"`
}

type AlertHistoryResponse struct {
	Active  []AlertEvent `json:"active"`
	History []AlertEvent `json:"history"`
}

type persistedState struct {
	Channels ChannelsConfig `json:"channels"`
	Rules    []AlertRule    `json:"rules"`
}

type Manager struct {
	path       string
	httpClient *http.Client

	mu       sync.RWMutex
	channels ChannelsConfig
	rules    []AlertRule
	active   map[string]AlertEvent
	lastSent map[string]time.Time
	history  []AlertEvent
}

func NewManager(path string) *Manager {
	m := &Manager{
		path:       path,
		httpClient: &http.Client{Timeout: 8 * time.Second},
		rules:      defaultRules(),
		active:     make(map[string]AlertEvent),
		lastSent:   make(map[string]time.Time),
		history:    []AlertEvent{},
		channels: ChannelsConfig{
			Email: EmailConfig{Port: 587, UseTLS: true, To: []string{}},
		},
	}
	m.load()
	return m
}

func defaultRules() []AlertRule {
	return []AlertRule{
		{
			ID:          "high-backpressure",
			Name:        "High backpressure index",
			Metric:      "backpressure_score",
			Operator:    ">=",
			Threshold:   65,
			Severity:    "critical",
			Enabled:     true,
			CooldownSec: 300,
			Channels:    []string{"slack", "teams", "email"},
		},
		{
			ID:          "consumer-lag-spike",
			Name:        "Consumer lag threshold exceeded",
			Metric:      "total_lag",
			Operator:    ">",
			Threshold:   1000,
			Severity:    "warning",
			Enabled:     true,
			CooldownSec: 300,
			Channels:    []string{"slack", "teams"},
		},
		{
			ID:          "under-replicated-partitions",
			Name:        "Under-replicated partitions detected",
			Metric:      "under_replicated",
			Operator:    ">",
			Threshold:   0,
			Severity:    "critical",
			Enabled:     true,
			CooldownSec: 180,
			Channels:    []string{"slack", "teams", "email"},
		},
		{
			ID:          "broker-latency-high",
			Name:        "Elevated broker TCP latency",
			Metric:      "broker_latency_ms",
			Operator:    ">",
			Threshold:   100,
			Severity:    "warning",
			Enabled:     true,
			CooldownSec: 300,
			Channels:    []string{"slack"},
		},
		{
			ID:          "broker-disconnected",
			Name:        "Cluster broker unreachable",
			Metric:      "broker_disconnected",
			Operator:    "==",
			Threshold:   1,
			Severity:    "critical",
			Enabled:     true,
			CooldownSec: 180,
			Channels:    []string{"slack", "teams", "email"},
		},
	}
}

func (m *Manager) load() {
	if m.path == "" {
		return
	}
	raw, err := os.ReadFile(m.path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			_ = m.saveLocked()
		}
		return
	}
	var st persistedState
	if err := json.Unmarshal(raw, &st); err != nil {
		return
	}
	m.channels = st.Channels
	if m.channels.Email.Port == 0 {
		m.channels.Email.Port = 587
	}
	if m.channels.Email.To == nil {
		m.channels.Email.To = []string{}
	}
	if len(st.Rules) > 0 {
		m.rules = st.Rules
	}
}

func (m *Manager) saveLocked() error {
	if m.path == "" {
		return nil
	}
	dir := filepath.Dir(m.path)
	if dir != "" && dir != "." {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return err
		}
	}
	encoded, err := json.MarshalIndent(persistedState{
		Channels: m.channels,
		Rules:    m.rules,
	}, "", "  ")
	if err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, ".alerts-*.json.tmp")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpName)
		}
	}()
	if _, err := tmp.Write(append(encoded, '\n')); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Chmod(0o600); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpName, m.path); err != nil {
		return err
	}
	cleanup = false
	return nil
}

func (m *Manager) Config() AlertConfigResponse {
	m.mu.RLock()
	defer m.mu.RUnlock()

	ch := ChannelsConfig{
		Slack: SlackConfig{
			Enabled:   m.channels.Slack.Enabled,
			HasSecret: m.channels.Slack.WebhookURL != "",
		},
		Teams: TeamsConfig{
			Enabled:   m.channels.Teams.Enabled,
			HasSecret: m.channels.Teams.WebhookURL != "",
		},
		Email: EmailConfig{
			Enabled:   m.channels.Email.Enabled,
			Host:      m.channels.Email.Host,
			Port:      m.channels.Email.Port,
			Username:  m.channels.Email.Username,
			From:      m.channels.Email.From,
			To:        append([]string{}, m.channels.Email.To...),
			UseTLS:    m.channels.Email.UseTLS,
			HasSecret: m.channels.Email.Password != "",
		},
	}
	rules := make([]AlertRule, len(m.rules))
	copy(rules, m.rules)
	return AlertConfigResponse{Channels: ch, Rules: rules}
}

func (m *Manager) UpdateChannels(incoming ChannelsConfig) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if incoming.Slack.WebhookURL == "" {
		incoming.Slack.WebhookURL = m.channels.Slack.WebhookURL
	}
	incoming.Slack.HasSecret = false

	if incoming.Teams.WebhookURL == "" {
		incoming.Teams.WebhookURL = m.channels.Teams.WebhookURL
	}
	incoming.Teams.HasSecret = false

	if incoming.Email.Password == "" {
		incoming.Email.Password = m.channels.Email.Password
	}
	if incoming.Email.Port == 0 {
		incoming.Email.Port = 587
	}
	if incoming.Email.To == nil {
		incoming.Email.To = []string{}
	}
	incoming.Email.HasSecret = false

	m.channels = incoming
	return m.saveLocked()
}

func (m *Manager) UpsertRule(rule AlertRule) (AlertRule, error) {
	if strings.TrimSpace(rule.Name) == "" {
		return AlertRule{}, fmt.Errorf("rule name is required")
	}
	if rule.ID == "" {
		rule.ID = fmt.Sprintf("rule-%d", time.Now().UnixMilli())
	}
	if rule.Operator == "" {
		rule.Operator = ">"
	}
	if rule.Severity == "" {
		rule.Severity = "warning"
	}
	if rule.CooldownSec <= 0 {
		rule.CooldownSec = 300
	}
	if rule.Channels == nil {
		rule.Channels = []string{}
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	found := false
	for i := range m.rules {
		if m.rules[i].ID == rule.ID {
			m.rules[i] = rule
			found = true
			break
		}
	}
	if !found {
		m.rules = append(m.rules, rule)
	}
	if err := m.saveLocked(); err != nil {
		return AlertRule{}, err
	}
	return rule, nil
}

func (m *Manager) DeleteRule(id string) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	idx := -1
	for i, r := range m.rules {
		if r.ID == id {
			idx = i
			break
		}
	}
	if idx == -1 {
		return fmt.Errorf("alert rule %q not found", id)
	}
	m.rules = append(m.rules[:idx], m.rules[idx+1:]...)
	delete(m.active, id)
	return m.saveLocked()
}

func (m *Manager) History() AlertHistoryResponse {
	m.mu.RLock()
	defer m.mu.RUnlock()

	active := make([]AlertEvent, 0, len(m.active))
	for _, ev := range m.active {
		active = append(active, ev)
	}
	hist := make([]AlertEvent, 0, len(m.history))
	for i := len(m.history) - 1; i >= 0; i-- {
		hist = append(hist, m.history[i])
	}
	return AlertHistoryResponse{
		Active:  active,
		History: hist,
	}
}

func (m *Manager) Evaluate(snap metrics.Snapshot) {
	m.mu.RLock()
	rules := make([]AlertRule, len(m.rules))
	copy(rules, m.rules)
	channels := m.channels
	m.mu.RUnlock()

	now := time.Now().UTC()

	for _, rule := range rules {
		if !rule.Enabled {
			continue
		}
		val, ok := metricValue(snap, rule.Metric)
		if !ok {
			continue
		}
		triggered := compare(val, rule.Operator, rule.Threshold)

		m.mu.Lock()
		_, wasActive := m.active[rule.ID]
		lastSent := m.lastSent[rule.ID]
		cooldown := time.Duration(rule.CooldownSec) * time.Second
		m.mu.Unlock()

		if triggered {
			if wasActive && now.Sub(lastSent) < cooldown {
				continue
			}
			ev := AlertEvent{
				ID:          fmt.Sprintf("ev-%d", now.UnixNano()),
				Timestamp:   now,
				RuleID:      rule.ID,
				RuleName:    rule.Name,
				Severity:    rule.Severity,
				ClusterName: snap.ClusterName,
				Metric:      rule.Metric,
				Value:       val,
				Threshold:   rule.Threshold,
				Message:     fmt.Sprintf("[%s] %s on cluster %s: %s=%.2f (rule %s %.2f)", strings.ToUpper(rule.Severity), rule.Name, snap.ClusterName, rule.Metric, val, rule.Operator, rule.Threshold),
				Type:        "fired",
			}
			ev.Deliveries = m.dispatch(context.Background(), channels, rule.Channels, ev)

			m.mu.Lock()
			m.active[rule.ID] = ev
			m.lastSent[rule.ID] = now
			m.appendHistoryLocked(ev)
			m.mu.Unlock()
		} else if wasActive {
			ev := AlertEvent{
				ID:          fmt.Sprintf("ev-%d", now.UnixNano()),
				Timestamp:   now,
				RuleID:      rule.ID,
				RuleName:    rule.Name,
				Severity:    "info",
				ClusterName: snap.ClusterName,
				Metric:      rule.Metric,
				Value:       val,
				Threshold:   rule.Threshold,
				Message:     fmt.Sprintf("[RESOLVED] %s on cluster %s: %s=%.2f", rule.Name, snap.ClusterName, rule.Metric, val),
				Type:        "resolved",
			}
			ev.Deliveries = m.dispatch(context.Background(), channels, rule.Channels, ev)

			m.mu.Lock()
			delete(m.active, rule.ID)
			m.appendHistoryLocked(ev)
			m.mu.Unlock()
		}
	}
}

func (m *Manager) SendTest(ctx context.Context, clusterName, targetChannel string) AlertEvent {
	m.mu.RLock()
	channels := m.channels
	m.mu.RUnlock()

	var targets []string
	switch strings.ToLower(strings.TrimSpace(targetChannel)) {
	case "slack":
		targets = []string{"slack"}
	case "teams":
		targets = []string{"teams"}
	case "email":
		targets = []string{"email"}
	default:
		targets = []string{"slack", "teams", "email"}
	}

	ev := AlertEvent{
		ID:          fmt.Sprintf("test-%d", time.Now().UnixNano()),
		Timestamp:   time.Now().UTC(),
		RuleID:      "test-notification",
		RuleName:    "Test alert notification",
		Severity:    "info",
		ClusterName: clusterName,
		Metric:      "backpressure_score",
		Value:       0,
		Threshold:   0,
		Message:     fmt.Sprintf("[TEST] KafkaPulse alerting check for cluster %s", clusterName),
		Type:        "test",
	}
	ev.Deliveries = m.dispatch(ctx, channels, targets, ev)

	m.mu.Lock()
	m.appendHistoryLocked(ev)
	m.mu.Unlock()
	return ev
}

func (m *Manager) appendHistoryLocked(ev AlertEvent) {
	m.history = append(m.history, ev)
	if len(m.history) > maxHistoryEvents {
		m.history = m.history[len(m.history)-maxHistoryEvents:]
	}
}

func (m *Manager) dispatch(ctx context.Context, cfg ChannelsConfig, targets []string, ev AlertEvent) []DeliveryResult {
	results := make([]DeliveryResult, 0, len(targets))
	seen := make(map[string]struct{}, len(targets))
	for _, t := range targets {
		ch := strings.ToLower(strings.TrimSpace(t))
		if _, ok := seen[ch]; ok {
			continue
		}
		seen[ch] = struct{}{}

		switch ch {
		case "slack":
			if !cfg.Slack.Enabled || cfg.Slack.WebhookURL == "" {
				results = append(results, DeliveryResult{Channel: "slack", Status: "skipped", Error: "not enabled or webhook missing"})
				continue
			}
			if err := m.sendSlack(ctx, cfg.Slack.WebhookURL, ev); err != nil {
				results = append(results, DeliveryResult{Channel: "slack", Status: "failed", Error: err.Error()})
			} else {
				results = append(results, DeliveryResult{Channel: "slack", Status: "sent"})
			}
		case "teams":
			if !cfg.Teams.Enabled || cfg.Teams.WebhookURL == "" {
				results = append(results, DeliveryResult{Channel: "teams", Status: "skipped", Error: "not enabled or webhook missing"})
				continue
			}
			if err := m.sendTeams(ctx, cfg.Teams.WebhookURL, ev); err != nil {
				results = append(results, DeliveryResult{Channel: "teams", Status: "failed", Error: err.Error()})
			} else {
				results = append(results, DeliveryResult{Channel: "teams", Status: "sent"})
			}
		case "email":
			if !cfg.Email.Enabled || cfg.Email.Host == "" || len(cfg.Email.To) == 0 {
				results = append(results, DeliveryResult{Channel: "email", Status: "skipped", Error: "not enabled or SMTP/recipients missing"})
				continue
			}
			if err := sendEmail(cfg.Email, ev); err != nil {
				results = append(results, DeliveryResult{Channel: "email", Status: "failed", Error: err.Error()})
			} else {
				results = append(results, DeliveryResult{Channel: "email", Status: "sent"})
			}
		}
	}
	return results
}

func (m *Manager) sendSlack(ctx context.Context, webhookURL string, ev AlertEvent) error {
	color := "#4C9AFF"
	switch ev.Severity {
	case "critical":
		color = "#F06A5B"
	case "warning":
		color = "#F5B841"
	}
	payload := map[string]any{
		"text": ev.Message,
		"attachments": []map[string]any{
			{
				"color": color,
				"title": fmt.Sprintf("KafkaPulse · %s", ev.RuleName),
				"text":  ev.Message,
				"fields": []map[string]any{
					{"title": "Cluster", "value": ev.ClusterName, "short": true},
					{"title": "Severity", "value": strings.ToUpper(ev.Severity), "short": true},
					{"title": "Metric", "value": fmt.Sprintf("%s = %.2f", ev.Metric, ev.Value), "short": true},
					{"title": "Threshold", "value": fmt.Sprintf("%.2f", ev.Threshold), "short": true},
				},
				"ts": ev.Timestamp.Unix(),
			},
		},
	}
	return m.postJSON(ctx, webhookURL, payload)
}

func (m *Manager) sendTeams(ctx context.Context, webhookURL string, ev AlertEvent) error {
	color := "4C9AFF"
	switch ev.Severity {
	case "critical":
		color = "F06A5B"
	case "warning":
		color = "F5B841"
	}
	payload := map[string]any{
		"@type":      "MessageCard",
		"@context":   "http://schema.org/extensions",
		"themeColor": color,
		"summary":    ev.RuleName,
		"title":      fmt.Sprintf("KafkaPulse Alert: %s", ev.RuleName),
		"sections": []map[string]any{
			{
				"activityTitle":    fmt.Sprintf("Cluster: %s (%s)", ev.ClusterName, strings.ToUpper(ev.Severity)),
				"activitySubtitle": ev.Timestamp.Format(time.RFC3339),
				"text":             ev.Message,
				"facts": []map[string]string{
					{"name": "Metric", "value": ev.Metric},
					{"name": "Value", "value": fmt.Sprintf("%.2f", ev.Value)},
					{"name": "Threshold", "value": fmt.Sprintf("%.2f", ev.Threshold)},
					{"name": "Type", "value": strings.ToUpper(ev.Type)},
				},
			},
		},
	}
	return m.postJSON(ctx, webhookURL, payload)
}

func (m *Manager) postJSON(ctx context.Context, targetURL string, payload any) error {
	raw, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, targetURL, bytes.NewReader(raw))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := m.httpClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		return fmt.Errorf("webhook returned HTTP %d", resp.StatusCode)
	}
	return nil
}

func sendEmail(cfg EmailConfig, ev AlertEvent) error {
	addr := fmt.Sprintf("%s:%d", cfg.Host, cfg.Port)
	from := cfg.From
	if from == "" {
		from = cfg.Username
	}
	if from == "" {
		from = "kafkapulse@localhost"
	}

	subject := fmt.Sprintf("[KafkaPulse][%s] %s (%s)", strings.ToUpper(ev.Severity), ev.RuleName, ev.ClusterName)
	body := fmt.Sprintf(
		"From: %s\r\nTo: %s\r\nSubject: %s\r\nMIME-Version: 1.0\r\nContent-Type: text/plain; charset=UTF-8\r\n\r\n%s\r\n\r\nCluster: %s\r\nMetric: %s\r\nValue: %.2f\r\nThreshold: %.2f\r\nTimestamp: %s\r\n",
		from,
		strings.Join(cfg.To, ", "),
		subject,
		ev.Message,
		ev.ClusterName,
		ev.Metric,
		ev.Value,
		ev.Threshold,
		ev.Timestamp.Format(time.RFC3339),
	)

	var auth smtp.Auth
	if cfg.Username != "" && cfg.Password != "" {
		auth = smtp.PlainAuth("", cfg.Username, cfg.Password, cfg.Host)
	}

	if cfg.UseTLS && cfg.Port == 465 {
		conn, err := tls.Dial("tcp", addr, &tls.Config{ServerName: cfg.Host})
		if err != nil {
			return err
		}
		client, err := smtp.NewClient(conn, cfg.Host)
		if err != nil {
			return err
		}
		defer client.Close()
		if auth != nil {
			if err := client.Auth(auth); err != nil {
				return err
			}
		}
		if err := client.Mail(from); err != nil {
			return err
		}
		for _, rcpt := range cfg.To {
			if err := client.Rcpt(rcpt); err != nil {
				return err
			}
		}
		w, err := client.Data()
		if err != nil {
			return err
		}
		if _, err := w.Write([]byte(body)); err != nil {
			return err
		}
		return w.Close()
	}

	return smtp.SendMail(addr, auth, from, cfg.To, []byte(body))
}

func metricValue(snap metrics.Snapshot, name string) (float64, bool) {
	switch name {
	case "total_lag":
		return float64(snap.TotalConsumerLag), true
	case "backpressure_score":
		return float64(snap.BackpressureScore), true
	case "under_replicated":
		return float64(snap.UnderReplicatedCount), true
	case "offline_partitions":
		return float64(snap.OfflinePartitionCount), true
	case "broker_latency_ms":
		return snap.BrokerLatencyMs, true
	case "lag_delta_per_sec":
		return snap.LagDeltaPerSec, true
	case "broker_disconnected":
		if snap.Connected {
			return 0, true
		}
		return 1, true
	default:
		return 0, false
	}
}

func compare(val float64, op string, threshold float64) bool {
	switch op {
	case ">":
		return val > threshold
	case ">=":
		return val >= threshold
	case "==":
		return val == threshold
	default:
		return val > threshold
	}
}
