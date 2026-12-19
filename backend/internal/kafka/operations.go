package kafka

import (
	"context"
	"fmt"
	"net"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

type ACLSummary struct {
	ResourceType string `json:"resourceType"`
	ResourceName string `json:"resourceName"`
	PatternType  string `json:"patternType"`
	Principal    string `json:"principal"`
	Host         string `json:"host"`
	Operation    string `json:"operation"`
	Permission   string `json:"permission"`
}

type DiagnosticResult struct {
	Broker    string `json:"broker"`
	Reachable bool   `json:"reachable"`
	LatencyMs int64  `json:"latencyMs"`
	Error     string `json:"error,omitempty"`
}

func (s *Service) SetEcosystemURLs(schemaRegistry, kafkaConnect string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.schemaRegistryURL = schemaRegistry
	s.kafkaConnectURL = kafkaConnect
	if len(s.profiles) > 0 {
		s.profiles[0].SchemaRegistryURL = schemaRegistry
		s.profiles[0].KafkaConnectURL = kafkaConnect
	}
}

func (s *Service) ActiveClusterName() string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.clusterName
}

func (s *Service) EcosystemURLs() (string, string) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.schemaRegistryURL, s.kafkaConnectURL
}

func (s *Service) ListClusters() []ClusterProfile {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]ClusterProfile, len(s.profiles))
	for i, p := range s.profiles {
		p.Active = p.ID == s.activeID
		p.Security = p.Security.Redacted()
		out[i] = p
	}
	return out
}

func (s *Service) AddOrSwitchCluster(profile ClusterProfile) error {
	if len(profile.Brokers) == 0 {
		return fmt.Errorf("at least one broker address is required")
	}
	if profile.ID == "" {
		profile.ID = fmt.Sprintf("cluster-%d", time.Now().UnixMilli())
	}
	if profile.Name == "" {
		profile.Name = profile.ID
	}

	s.mu.RLock()
	for _, existing := range s.profiles {
		if existing.ID == profile.ID {
			profile.Security = mergeSecrets(profile.Security, existing.Security)
			break
		}
	}
	store := s.store
	s.mu.RUnlock()

	opts, err := buildKgoOpts(profile.Brokers, profile.Security)
	if err != nil {
		return fmt.Errorf("configure cluster %q: %w", profile.Name, err)
	}
	newClient, err := kgo.NewClient(opts...)
	if err != nil {
		return fmt.Errorf("connect cluster %q: %w", profile.Name, err)
	}

	s.mu.Lock()
	if s.client != nil {
		s.client.Close()
	}
	s.client = newClient
	s.admin = kadm.NewClient(newClient)
	s.brokers = profile.Brokers
	s.security = profile.Security
	s.clusterName = profile.Name
	s.schemaRegistryURL = profile.SchemaRegistryURL
	s.kafkaConnectURL = profile.KafkaConnectURL
	s.activeID = profile.ID

	found := false
	for i := range s.profiles {
		if s.profiles[i].ID == profile.ID {
			s.profiles[i] = profile
			s.profiles[i].Active = true
			found = true
		} else {
			s.profiles[i].Active = false
		}
	}
	if !found {
		profile.Active = true
		s.profiles = append(s.profiles, profile)
	}
	snapshot := make([]ClusterProfile, len(s.profiles))
	copy(snapshot, s.profiles)
	activeID := s.activeID
	s.mu.Unlock()

	if store != nil {
		if err := store.Save(activeID, snapshot); err != nil {
			return fmt.Errorf("persist cluster profiles: %w", err)
		}
	}
	return nil
}

func (s *Service) DeleteCluster(id string) error {
	if id == "" {
		return fmt.Errorf("cluster id is required")
	}

	s.mu.Lock()
	if id == s.activeID {
		s.mu.Unlock()
		return fmt.Errorf("cannot delete the active cluster; switch to another cluster first")
	}
	idx := -1
	for i, p := range s.profiles {
		if p.ID == id {
			idx = i
			break
		}
	}
	if idx == -1 {
		s.mu.Unlock()
		return fmt.Errorf("cluster %q not found", id)
	}
	s.profiles = append(s.profiles[:idx], s.profiles[idx+1:]...)
	snapshot := make([]ClusterProfile, len(s.profiles))
	copy(snapshot, s.profiles)
	activeID := s.activeID
	store := s.store
	s.mu.Unlock()

	if store != nil {
		if err := store.Save(activeID, snapshot); err != nil {
			return fmt.Errorf("persist cluster profiles: %w", err)
		}
	}
	return nil
}

func (s *Service) TestConnectivity(brokers []string) []DiagnosticResult {
	results := make([]DiagnosticResult, 0, len(brokers))
	for _, b := range brokers {
		start := time.Now()
		conn, err := net.DialTimeout("tcp", b, 3*time.Second)
		elapsed := time.Since(start).Milliseconds()
		if err != nil {
			results = append(results, DiagnosticResult{
				Broker:    b,
				Reachable: false,
				LatencyMs: elapsed,
				Error:     err.Error(),
			})
			continue
		}
		_ = conn.Close()
		results = append(results, DiagnosticResult{
			Broker:    b,
			Reachable: true,
			LatencyMs: elapsed,
		})
	}
	return results
}

func (s *Service) DeleteTopic(ctx context.Context, topic string) error {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	resp, err := s.admin.DeleteTopics(ctx, topic)
	if err != nil {
		return err
	}
	for _, r := range resp {
		if r.Err != nil {
			return r.Err
		}
	}
	return nil
}

func (s *Service) ProduceBatch(ctx context.Context, topic, key, value string, headers map[string]string, count int) ([]MessageRecord, error) {
	if count <= 1 {
		rec, err := s.ProduceMessage(ctx, topic, key, value, headers)
		if err != nil {
			return nil, err
		}
		return []MessageRecord{rec}, nil
	}
	if count > 50 {
		count = 50
	}

	out := make([]MessageRecord, 0, count)
	for i := 0; i < count; i++ {
		rec, err := s.ProduceMessage(ctx, topic, key, value, headers)
		if err != nil {
			return out, err
		}
		out = append(out, rec)
	}
	return out, nil
}

func (s *Service) ResetConsumerGroupOffsets(ctx context.Context, groupID, topic, mode string, explicitOffset int64) error {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	var targetOffsets kadm.ListedOffsets
	var err error
	switch mode {
	case "earliest":
		targetOffsets, err = s.admin.ListStartOffsets(ctx, topic)
	case "latest":
		targetOffsets, err = s.admin.ListEndOffsets(ctx, topic)
	default:
		startOffsets, e := s.admin.ListStartOffsets(ctx, topic)
		if e != nil {
			return e
		}
		offsets := make(kadm.Offsets)
		for pid := range startOffsets[topic] {
			offsets.Add(kadm.Offset{
				Topic:     topic,
				Partition: pid,
				At:        explicitOffset,
			})
		}
		resp, e := s.admin.CommitOffsets(ctx, groupID, offsets)
		if e != nil {
			return e
		}
		return resp.Error()
	}
	if err != nil {
		return err
	}

	offsets := targetOffsets.Offsets()
	resp, err := s.admin.CommitOffsets(ctx, groupID, offsets)
	if err != nil {
		return err
	}
	return resp.Error()
}

func (s *Service) DeleteConsumerGroup(ctx context.Context, groupID string) error {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	resp, err := s.admin.DeleteGroups(ctx, groupID)
	if err != nil {
		return err
	}
	return resp.Error()
}

func (s *Service) ListACLs(ctx context.Context) ([]ACLSummary, error) {
	ctx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()

	b := kadm.NewACLs().AnyResource()
	res, err := s.admin.DescribeACLs(ctx, b)
	if err != nil {
		return nil, err
	}

	out := []ACLSummary{}
	for _, r := range res {
		if r.Err != nil {
			continue
		}
		for _, d := range r.Described {
			out = append(out, ACLSummary{
				ResourceType: d.Type.String(),
				ResourceName: d.Name,
				PatternType:  d.Pattern.String(),
				Principal:    d.Principal,
				Host:         d.Host,
				Operation:    d.Operation.String(),
				Permission:   d.Permission.String(),
			})
		}
	}
	return out, nil
}
