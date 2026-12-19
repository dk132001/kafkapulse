package alerts

import (
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/kafkapulse/backend/internal/metrics"
)

func TestAlertRulesDispatchAndRedaction(t *testing.T) {
	var slackHits, teamsHits atomic.Int32
	slackSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		slackHits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer slackSrv.Close()

	teamsSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		teamsHits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer teamsSrv.Close()

	mgr := NewManager(filepath.Join(t.TempDir(), "alerts.json"))
	if err := mgr.UpdateChannels(ChannelsConfig{
		Slack: SlackConfig{Enabled: true, WebhookURL: slackSrv.URL},
		Teams: TeamsConfig{Enabled: true, WebhookURL: teamsSrv.URL},
		Email: EmailConfig{Enabled: false, Port: 587, To: []string{}},
	}); err != nil {
		t.Fatalf("UpdateChannels: %v", err)
	}

	cfg := mgr.Config()
	if cfg.Channels.Slack.WebhookURL != "" || !cfg.Channels.Slack.HasSecret {
		t.Fatalf("expected slack webhook redacted with hasSecret=true")
	}

	// Trigger high backpressure + under-replicated + lag spike
	mgr.Evaluate(metrics.Snapshot{
		ClusterName:          "prod-cluster",
		Connected:            true,
		TotalConsumerLag:     1500,
		UnderReplicatedCount: 2,
		BackpressureScore:    80,
	})

	if slackHits.Load() == 0 || teamsHits.Load() == 0 {
		t.Fatalf("expected slack and teams webhooks to fire, got slack=%d teams=%d", slackHits.Load(), teamsHits.Load())
	}

	hist := mgr.History()
	if len(hist.Active) < 3 {
		t.Fatalf("expected at least 3 active alerts, got %d", len(hist.Active))
	}

	// Resolve all alerts
	mgr.Evaluate(metrics.Snapshot{
		ClusterName:          "prod-cluster",
		Connected:            true,
		TotalConsumerLag:     0,
		UnderReplicatedCount: 0,
		BackpressureScore:    0,
	})

	hist = mgr.History()
	if len(hist.Active) != 0 {
		t.Fatalf("expected 0 active alerts after recovery, got %d", len(hist.Active))
	}

	// Test notification
	ev := mgr.SendTest(t.Context(), "prod-cluster", "slack")
	if len(ev.Deliveries) != 1 || ev.Deliveries[0].Status != "sent" {
		t.Fatalf("unexpected test delivery result: %+v", ev.Deliveries)
	}
}
