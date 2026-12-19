package kafka

import (
	"path/filepath"
	"testing"
)

func TestClusterStoreRoundTripAndRedaction(t *testing.T) {
	storePath := filepath.Join(t.TempDir(), "clusters.json")
	store := NewClusterStore(storePath)

	svc, err := NewServiceWithStore(
		[]string{"localhost:9092"},
		"local-kraft",
		SecurityConfig{Protocol: "PLAINTEXT"},
		"http://localhost:8081",
		"",
		store,
	)
	if err != nil {
		t.Fatalf("NewServiceWithStore: %v", err)
	}
	defer svc.Close()

	err = svc.AddOrSwitchCluster(ClusterProfile{
		ID:      "prod-scram",
		Name:    "prod-cluster",
		Brokers: []string{"broker1:9093"},
		Security: SecurityConfig{
			Protocol:      "SASL_SSL",
			SASLMechanism: "SCRAM-SHA-256",
			Username:      "alice",
			Password:      "super-secret",
		},
	})
	if err != nil {
		t.Fatalf("AddOrSwitchCluster: %v", err)
	}

	listed := svc.ListClusters()
	if len(listed) != 2 {
		t.Fatalf("expected 2 clusters, got %d", len(listed))
	}
	for _, c := range listed {
		if c.ID == "prod-scram" {
			if !c.Active {
				t.Fatalf("expected prod-scram to be active")
			}
			if c.Security.Password != "" {
				t.Fatalf("expected password to be redacted in ListClusters")
			}
			if !c.Security.HasCredentials {
				t.Fatalf("expected hasCredentials=true for prod-scram")
			}
		}
	}

	// Reload from disk into a fresh service
	svc2, err := NewServiceWithStore(
		[]string{"localhost:9092"},
		"local-kraft",
		SecurityConfig{Protocol: "PLAINTEXT"},
		"",
		"",
		NewClusterStore(storePath),
	)
	if err != nil {
		t.Fatalf("reload NewServiceWithStore: %v", err)
	}
	defer svc2.Close()

	if svc2.activeID != "prod-scram" {
		t.Fatalf("expected reloaded activeID=prod-scram, got %q", svc2.activeID)
	}
	if svc2.security.Password != "super-secret" {
		t.Fatalf("expected persisted password to reload intact")
	}

	// Switching back to default, then deleting prod-scram
	if err := svc2.DeleteCluster("prod-scram"); err == nil {
		t.Fatalf("expected deleting active cluster to fail")
	}
	if err := svc2.AddOrSwitchCluster(ClusterProfile{
		ID:      "default",
		Name:    "local-kraft",
		Brokers: []string{"localhost:9092"},
	}); err != nil {
		t.Fatalf("switch back to default: %v", err)
	}
	if err := svc2.DeleteCluster("prod-scram"); err != nil {
		t.Fatalf("DeleteCluster: %v", err)
	}
	if len(svc2.ListClusters()) != 1 {
		t.Fatalf("expected 1 cluster after delete, got %d", len(svc2.ListClusters()))
	}
}
