package metrics

import (
	"context"
	"fmt"
	"math"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/kafkapulse/backend/internal/kafka"
)

const maxHistoryPoints = 60

type TopicMetric struct {
	Name            string  `json:"name"`
	Partitions      int     `json:"partitions"`
	MessageCount    int64   `json:"messageCount"`
	MessagesPerSec  float64 `json:"messagesPerSec"`
	UnderReplicated int     `json:"underReplicated"`
}

type GroupMetric struct {
	GroupID        string  `json:"groupId"`
	State          string  `json:"state"`
	Members        int     `json:"members"`
	TotalLag       int64   `json:"totalLag"`
	LagDeltaPerSec float64 `json:"lagDeltaPerSec"`
	Trend          string  `json:"trend"` // "growing", "draining", "steady"
}

type Snapshot struct {
	Timestamp             time.Time     `json:"timestamp"`
	ClusterName           string        `json:"clusterName"`
	Connected             bool          `json:"connected"`
	BrokersOnline         int           `json:"brokersOnline"`
	ActiveControllerCount int           `json:"activeControllerCount"`
	TopicCount            int           `json:"topicCount"`
	PartitionCount        int           `json:"partitionCount"`
	UnderReplicatedCount  int           `json:"underReplicatedCount"`
	OfflinePartitionCount int           `json:"offlinePartitionCount"`
	ISRHealthPercent      float64       `json:"isrHealthPercent"`
	ISRShrinks            int           `json:"isrShrinks"`
	LeaderChanges         int           `json:"leaderChanges"`
	ConsumerGroupCount    int           `json:"consumerGroupCount"`
	TotalMessages         int64         `json:"totalMessages"`
	MessagesInPerSec      float64       `json:"messagesInPerSec"`
	TotalConsumerLag      int64         `json:"totalConsumerLag"`
	LagDeltaPerSec        float64       `json:"lagDeltaPerSec"`
	EstimatedLagSeconds   float64       `json:"estimatedLagSeconds"`
	BrokerLatencyMs       float64       `json:"brokerLatencyMs"`
	MaxBrokerLatencyMs    float64       `json:"maxBrokerLatencyMs"`
	PartitionSkewRatio    float64       `json:"partitionSkewRatio"`
	BackpressureScore     int           `json:"backpressureScore"`  // 0-100
	BackpressureStatus    string        `json:"backpressureStatus"` // "nominal", "elevated", "critical"
	TopTopics             []TopicMetric `json:"topTopics"`
	TopGroups             []GroupMetric `json:"topGroups"`
}

type HistoryPoint struct {
	Timestamp          time.Time `json:"timestamp"`
	MessagesInPerSec   float64   `json:"messagesInPerSec"`
	TotalConsumerLag   int64     `json:"totalConsumerLag"`
	LagDeltaPerSec     float64   `json:"lagDeltaPerSec"`
	BrokerLatencyMs    float64   `json:"brokerLatencyMs"`
	BackpressureScore  int       `json:"backpressureScore"`
	UnderReplicated    int       `json:"underReplicated"`
}

type MetricsResponse struct {
	Latest  Snapshot       `json:"latest"`
	History []HistoryPoint `json:"history"`
}

type EvaluatorFunc func(s Snapshot)

type Collector struct {
	kafka     *kafka.Service
	interval  time.Duration
	evaluator EvaluatorFunc

	mu           sync.RWMutex
	latest       Snapshot
	hasLatest    bool
	history      []HistoryPoint
	prevTopicMs  map[string]int64
	prevGroupLg  map[string]int64
	prevUnderRep int
	prevTime     time.Time
	stopCh       chan struct{}
}

func NewCollector(k *kafka.Service, interval time.Duration) *Collector {
	if interval <= 0 {
		interval = 5 * time.Second
	}
	return &Collector{
		kafka:       k,
		interval:    interval,
		history:     []HistoryPoint{},
		prevTopicMs: make(map[string]int64),
		prevGroupLg: make(map[string]int64),
		stopCh:      make(chan struct{}),
	}
}

func (c *Collector) SetEvaluator(fn EvaluatorFunc) {
	c.mu.Lock()
	c.evaluator = fn
	c.mu.Unlock()
}

func (c *Collector) Start() {
	go func() {
		c.CollectOnce(context.Background())
		ticker := time.NewTicker(c.interval)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				c.CollectOnce(context.Background())
			case <-c.stopCh:
				return
			}
		}
	}()
}

func (c *Collector) Stop() {
	select {
	case <-c.stopCh:
	default:
		close(c.stopCh)
	}
}

func (c *Collector) Response() MetricsResponse {
	c.mu.RLock()
	defer c.mu.RUnlock()
	hist := make([]HistoryPoint, len(c.history))
	copy(hist, c.history)
	return MetricsResponse{
		Latest:  c.latest,
		History: hist,
	}
}

func (c *Collector) CollectOnce(ctx context.Context) Snapshot {
	overview := c.kafka.ClusterOverview(ctx)
	topics, _ := c.kafka.ListTopics(ctx, false)
	groups, _ := c.kafka.ListConsumerGroups(ctx)

	var brokerAddrs []string
	for _, b := range overview.Brokers {
		host := b.Host
		if host == "::" || host == "0.0.0.0" || host == "" {
			host = "127.0.0.1"
		}
		brokerAddrs = append(brokerAddrs, fmt.Sprintf("%s:%d", host, b.Port))
	}
	var avgLat, maxLat float64
	if len(brokerAddrs) > 0 {
		diags := c.kafka.TestConnectivity(brokerAddrs)
		var sum float64
		var okCount int
		for _, d := range diags {
			if d.Reachable {
				lat := float64(d.LatencyMs)
				sum += lat
				okCount++
				if lat > maxLat {
					maxLat = lat
				}
			}
		}
		if okCount > 0 {
			avgLat = round2(sum / float64(okCount))
		}
	}

	now := time.Now().UTC()

	c.mu.Lock()
	var elapsed float64
	if !c.prevTime.IsZero() {
		elapsed = now.Sub(c.prevTime).Seconds()
	}

	var totalMsgs int64
	var totalMsgRate float64
	var maxTopicMsgs int64
	topicMetrics := make([]TopicMetric, 0, len(topics))
	nextTopicMs := make(map[string]int64, len(topics))
	for _, t := range topics {
		totalMsgs += t.MessageCount
		nextTopicMs[t.Name] = t.MessageCount
		if t.MessageCount > maxTopicMsgs {
			maxTopicMsgs = t.MessageCount
		}
		var rate float64
		if elapsed > 0.2 {
			if prev, ok := c.prevTopicMs[t.Name]; ok && t.MessageCount >= prev {
				rate = round2(float64(t.MessageCount-prev) / elapsed)
			}
		}
		totalMsgRate += rate
		topicMetrics = append(topicMetrics, TopicMetric{
			Name:            t.Name,
			Partitions:      t.Partitions,
			MessageCount:    t.MessageCount,
			MessagesPerSec:  rate,
			UnderReplicated: t.UnderReplicated,
		})
	}
	sort.Slice(topicMetrics, func(i, j int) bool {
		return topicMetrics[i].MessageCount > topicMetrics[j].MessageCount
	})
	if len(topicMetrics) > 8 {
		topicMetrics = topicMetrics[:8]
	}

	var skewRatio float64
	if len(topics) > 0 && totalMsgs > 0 {
		avg := float64(totalMsgs) / float64(len(topics))
		if avg > 0 {
			skewRatio = round2(float64(maxTopicMsgs) / avg)
		}
	}

	groupMetrics := make([]GroupMetric, 0, len(groups))
	nextGroupLg := make(map[string]int64, len(groups))
	var totalLagDelta float64
	for _, g := range groups {
		nextGroupLg[g.GroupID] = g.TotalLag
		var delta float64
		trend := "steady"
		if elapsed > 0.2 {
			if prev, ok := c.prevGroupLg[g.GroupID]; ok {
				delta = round2(float64(g.TotalLag-prev) / elapsed)
				if delta > 0.05 {
					trend = "growing"
				} else if delta < -0.05 {
					trend = "draining"
				}
			}
		}
		totalLagDelta += delta
		groupMetrics = append(groupMetrics, GroupMetric{
			GroupID:        g.GroupID,
			State:          g.State,
			Members:        g.Members,
			TotalLag:       g.TotalLag,
			LagDeltaPerSec: delta,
			Trend:          trend,
		})
	}
	sort.Slice(groupMetrics, func(i, j int) bool {
		return groupMetrics[i].TotalLag > groupMetrics[j].TotalLag
	})
	if len(groupMetrics) > 8 {
		groupMetrics = groupMetrics[:8]
	}

	score, status := computeBackpressure(
		overview.Connected,
		overview.TotalConsumerLag,
		totalLagDelta,
		overview.UnderReplicatedCount,
		avgLat,
		groups,
	)

	isrHealth := 100.0
	if overview.PartitionCount > 0 {
		healthy := overview.PartitionCount - overview.UnderReplicatedCount
		if healthy < 0 {
			healthy = 0
		}
		isrHealth = round2((float64(healthy) / float64(overview.PartitionCount)) * 100.0)
	}
	isrShrinks := 0
	if c.hasLatest && overview.UnderReplicatedCount > c.prevUnderRep {
		isrShrinks = overview.UnderReplicatedCount - c.prevUnderRep
	}
	estLagSec := 0.0
	if overview.TotalConsumerLag > 0 {
		rate := totalMsgRate
		if rate < 1 {
			rate = 1
		}
		estLagSec = round2(float64(overview.TotalConsumerLag) / rate)
	}

	snap := Snapshot{
		Timestamp:             now,
		ClusterName:           overview.ClusterName,
		Connected:             overview.Connected,
		BrokersOnline:         len(overview.Brokers),
		ActiveControllerCount: overview.ActiveControllerCount,
		TopicCount:            overview.TopicCount,
		PartitionCount:        overview.PartitionCount,
		UnderReplicatedCount:  overview.UnderReplicatedCount,
		OfflinePartitionCount: overview.OfflinePartitionCount,
		ISRHealthPercent:      isrHealth,
		ISRShrinks:            isrShrinks,
		ConsumerGroupCount:    overview.ConsumerGroupCount,
		TotalMessages:         totalMsgs,
		MessagesInPerSec:      round2(totalMsgRate),
		TotalConsumerLag:      overview.TotalConsumerLag,
		LagDeltaPerSec:        round2(totalLagDelta),
		EstimatedLagSeconds:   estLagSec,
		BrokerLatencyMs:       avgLat,
		MaxBrokerLatencyMs:    round2(maxLat),
		PartitionSkewRatio:    skewRatio,
		BackpressureScore:     score,
		BackpressureStatus:    status,
		TopTopics:             topicMetrics,
		TopGroups:             groupMetrics,
	}

	c.latest = snap
	c.hasLatest = true
	c.prevTopicMs = nextTopicMs
	c.prevGroupLg = nextGroupLg
	c.prevUnderRep = overview.UnderReplicatedCount
	c.prevTime = now

	c.history = append(c.history, HistoryPoint{
		Timestamp:         now,
		MessagesInPerSec:  snap.MessagesInPerSec,
		TotalConsumerLag:  snap.TotalConsumerLag,
		LagDeltaPerSec:    snap.LagDeltaPerSec,
		BrokerLatencyMs:   snap.BrokerLatencyMs,
		BackpressureScore: snap.BackpressureScore,
		UnderReplicated:   snap.UnderReplicatedCount,
	})
	if len(c.history) > maxHistoryPoints {
		c.history = c.history[len(c.history)-maxHistoryPoints:]
	}
	eval := c.evaluator
	c.mu.Unlock()

	if eval != nil {
		eval(snap)
	}
	return snap
}

func computeBackpressure(connected bool, totalLag int64, lagDeltaPerSec float64, underRep int, avgLatMs float64, groups []kafka.ConsumerGroupSummary) (int, string) {
	if !connected {
		return 100, "critical"
	}
	score := 0.0

	// 1. Consumer lag contribution (up to 40 pts)
	if totalLag > 0 {
		score += math.Min(40, float64(totalLag)/25.0)
	}
	// 2. Lag velocity contribution (up to 25 pts when lag is growing)
	if lagDeltaPerSec > 0 {
		score += math.Min(25, lagDeltaPerSec*2.5)
	}
	// 3. Under-replicated partitions (up to 20 pts)
	if underRep > 0 {
		score += math.Min(20, float64(underRep)*10.0)
	}
	// 4. Broker RTT latency spikes (up to 10 pts)
	if avgLatMs > 20 {
		score += math.Min(10, (avgLatMs-20)/10.0)
	}
	// 5. Lagging empty/inactive consumer groups (up to 5 pts)
	for _, g := range groups {
		if g.TotalLag > 0 && g.Members == 0 {
			score += 5
			break
		}
	}

	intScore := int(math.Round(math.Min(100, math.Max(0, score))))
	switch {
	case intScore >= 65:
		return intScore, "critical"
	case intScore >= 30:
		return intScore, "elevated"
	default:
		return intScore, "nominal"
	}
}

func (c *Collector) PrometheusText() string {
	resp := c.Response()
	s := resp.Latest
	var b strings.Builder

	connected := 0
	if s.Connected {
		connected = 1
	}
	fmt.Fprintf(&b, "# HELP kafkapulse_connected Whether KafkaPulse can reach the active Kafka cluster.\n")
	fmt.Fprintf(&b, "# TYPE kafkapulse_connected gauge\nkafkapulse_connected{cluster=%q} %d\n", s.ClusterName, connected)

	fmt.Fprintf(&b, "# HELP kafkapulse_brokers_online Number of online Kafka brokers.\n")
	fmt.Fprintf(&b, "# TYPE kafkapulse_brokers_online gauge\nkafkapulse_brokers_online{cluster=%q} %d\n", s.ClusterName, s.BrokersOnline)

	fmt.Fprintf(&b, "# HELP kafkapulse_topics_total Number of user topics.\n")
	fmt.Fprintf(&b, "# TYPE kafkapulse_topics_total gauge\nkafkapulse_topics_total{cluster=%q} %d\n", s.ClusterName, s.TopicCount)

	fmt.Fprintf(&b, "# HELP kafkapulse_partitions_total Total partitions across user and internal topics.\n")
	fmt.Fprintf(&b, "# TYPE kafkapulse_partitions_total gauge\nkafkapulse_partitions_total{cluster=%q} %d\n", s.ClusterName, s.PartitionCount)

	fmt.Fprintf(&b, "# HELP kafkapulse_under_replicated_partitions Under-replicated partition count.\n")
	fmt.Fprintf(&b, "# TYPE kafkapulse_under_replicated_partitions gauge\nkafkapulse_under_replicated_partitions{cluster=%q} %d\n", s.ClusterName, s.UnderReplicatedCount)

	fmt.Fprintf(&b, "# HELP kafkapulse_offline_partitions Offline partition count (no active leader).\n")
	fmt.Fprintf(&b, "# TYPE kafkapulse_offline_partitions gauge\nkafkapulse_offline_partitions{cluster=%q} %d\n", s.ClusterName, s.OfflinePartitionCount)

	fmt.Fprintf(&b, "# HELP kafkapulse_active_controllers Active controller count (should be 1).\n")
	fmt.Fprintf(&b, "# TYPE kafkapulse_active_controllers gauge\nkafkapulse_active_controllers{cluster=%q} %d\n", s.ClusterName, s.ActiveControllerCount)

	fmt.Fprintf(&b, "# HELP kafkapulse_isr_health_percent Percentage of partitions with full ISR.\n")
	fmt.Fprintf(&b, "# TYPE kafkapulse_isr_health_percent gauge\nkafkapulse_isr_health_percent{cluster=%q} %.2f\n", s.ClusterName, s.ISRHealthPercent)

	fmt.Fprintf(&b, "# HELP kafkapulse_estimated_lag_seconds Estimated consumer lag in seconds.\n")
	fmt.Fprintf(&b, "# TYPE kafkapulse_estimated_lag_seconds gauge\nkafkapulse_estimated_lag_seconds{cluster=%q} %.2f\n", s.ClusterName, s.EstimatedLagSeconds)

	fmt.Fprintf(&b, "# HELP kafkapulse_messages_in_per_sec Estimated total message ingest rate per second.\n")
	fmt.Fprintf(&b, "# TYPE kafkapulse_messages_in_per_sec gauge\nkafkapulse_messages_in_per_sec{cluster=%q} %.2f\n", s.ClusterName, s.MessagesInPerSec)

	fmt.Fprintf(&b, "# HELP kafkapulse_consumer_lag_total Total consumer group lag across all partitions.\n")
	fmt.Fprintf(&b, "# TYPE kafkapulse_consumer_lag_total gauge\nkafkapulse_consumer_lag_total{cluster=%q} %d\n", s.ClusterName, s.TotalConsumerLag)

	fmt.Fprintf(&b, "# HELP kafkapulse_lag_delta_per_sec Rate of consumer lag change per second.\n")
	fmt.Fprintf(&b, "# TYPE kafkapulse_lag_delta_per_sec gauge\nkafkapulse_lag_delta_per_sec{cluster=%q} %.2f\n", s.ClusterName, s.LagDeltaPerSec)

	fmt.Fprintf(&b, "# HELP kafkapulse_broker_latency_ms Average TCP RTT latency to brokers in ms.\n")
	fmt.Fprintf(&b, "# TYPE kafkapulse_broker_latency_ms gauge\nkafkapulse_broker_latency_ms{cluster=%q} %.2f\n", s.ClusterName, s.BrokerLatencyMs)

	fmt.Fprintf(&b, "# HELP kafkapulse_backpressure_score Composite backpressure pressure score (0-100).\n")
	fmt.Fprintf(&b, "# TYPE kafkapulse_backpressure_score gauge\nkafkapulse_backpressure_score{cluster=%q} %d\n", s.ClusterName, s.BackpressureScore)

	fmt.Fprintf(&b, "# HELP kafkapulse_consumer_group_lag Per-consumer-group total lag.\n")
	fmt.Fprintf(&b, "# TYPE kafkapulse_consumer_group_lag gauge\n")
	for _, g := range s.TopGroups {
		fmt.Fprintf(&b, "kafkapulse_consumer_group_lag{cluster=%q,group=%q} %d\n", s.ClusterName, g.GroupID, g.TotalLag)
	}
	return b.String()
}

func round2(v float64) float64 {
	return math.Round(v*100) / 100
}
