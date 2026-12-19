package metrics

import (
	"testing"

	"github.com/kafkapulse/backend/internal/kafka"
)

func TestComputeBackpressure(t *testing.T) {
	score, status := computeBackpressure(false, 0, 0, 0, 0, nil)
	if score != 100 || status != "critical" {
		t.Fatalf("expected disconnected=100/critical, got %d/%s", score, status)
	}

	score, status = computeBackpressure(true, 0, 0, 0, 5, nil)
	if score != 0 || status != "nominal" {
		t.Fatalf("expected healthy=0/nominal, got %d/%s", score, status)
	}

	score, status = computeBackpressure(true, 500, 4, 1, 25, []kafka.ConsumerGroupSummary{{GroupID: "g1", TotalLag: 500, Members: 0}})
	if score < 30 || status == "nominal" {
		t.Fatalf("expected elevated/critical pressure, got %d/%s", score, status)
	}
}
