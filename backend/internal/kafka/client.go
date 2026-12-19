package kafka

import (
	"context"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

type ClusterProfile struct {
	ID                string         `json:"id"`
	Name              string         `json:"name"`
	Brokers           []string       `json:"brokers"`
	Security          SecurityConfig `json:"security,omitempty"`
	SchemaRegistryURL string         `json:"schemaRegistryUrl,omitempty"`
	KafkaConnectURL   string         `json:"kafkaConnectUrl,omitempty"`
	Active            bool           `json:"active"`
}

type Service struct {
	mu                sync.RWMutex
	brokers           []string
	security          SecurityConfig
	clusterName       string
	schemaRegistryURL string
	kafkaConnectURL   string
	profiles          []ClusterProfile
	activeID          string
	store             *ClusterStore
	client            *kgo.Client
	admin             *kadm.Client
}

type BrokerInfo struct {
	NodeID int32  `json:"nodeId"`
	Host   string `json:"host"`
	Port   int32  `json:"port"`
	Rack   string `json:"rack,omitempty"`
}

type ClusterOverview struct {
	ClusterName             string       `json:"clusterName"`
	Brokers                 []BrokerInfo `json:"brokers"`
	ControllerID            int32        `json:"controllerId"`
	TopicCount              int          `json:"topicCount"`
	InternalTopicCount      int          `json:"internalTopicCount"`
	PartitionCount          int          `json:"partitionCount"`
	UnderReplicatedCount    int          `json:"underReplicatedCount"`
	OfflinePartitionCount   int          `json:"offlinePartitionCount"`
	ActiveControllerCount   int          `json:"activeControllerCount"`
	ConsumerGroupCount      int          `json:"consumerGroupCount"`
	TotalConsumerLag        int64        `json:"totalConsumerLag"`
	Connected               bool         `json:"connected"`
	Error                   string       `json:"error,omitempty"`
}

type TopicSummary struct {
	Name              string `json:"name"`
	Internal          bool   `json:"internal"`
	Partitions        int    `json:"partitions"`
	ReplicationFactor int    `json:"replicationFactor"`
	MessageCount      int64  `json:"messageCount"`
	UnderReplicated   int    `json:"underReplicated"`
}

type PartitionDetail struct {
	Partition  int32   `json:"partition"`
	Leader     int32   `json:"leader"`
	Replicas   []int32 `json:"replicas"`
	ISR        []int32 `json:"isr"`
	LowOffset  int64   `json:"lowOffset"`
	HighOffset int64   `json:"highOffset"`
}

type TopicDetail struct {
	Name       string            `json:"name"`
	Internal   bool              `json:"internal"`
	Partitions []PartitionDetail `json:"partitions"`
	Configs    map[string]string `json:"configs"`
}

type MessageRecord struct {
	Topic     string            `json:"topic"`
	Partition int32             `json:"partition"`
	Offset    int64             `json:"offset"`
	Timestamp time.Time         `json:"timestamp"`
	Key       string            `json:"key"`
	Value     string            `json:"value"`
	Headers   map[string]string `json:"headers,omitempty"`
}

type ConsumerPartitionLag struct {
	Topic         string `json:"topic"`
	Partition     int32  `json:"partition"`
	CurrentOffset int64  `json:"currentOffset"`
	LogEndOffset  int64  `json:"logEndOffset"`
	Lag           int64  `json:"lag"`
}

type ConsumerGroupSummary struct {
	GroupID      string                 `json:"groupId"`
	State        string                 `json:"state"`
	ProtocolType string                 `json:"protocolType"`
	Members      int                    `json:"members"`
	TotalLag     int64                  `json:"totalLag"`
	Offsets      []ConsumerPartitionLag `json:"offsets"`
}

func NewService(brokers []string, clusterName string, sec SecurityConfig) (*Service, error) {
	return NewServiceWithStore(brokers, clusterName, sec, "", "", nil)
}

func NewServiceWithStore(brokers []string, clusterName string, sec SecurityConfig, schemaRegistryURL, kafkaConnectURL string, store *ClusterStore) (*Service, error) {
	defaultProfile := ClusterProfile{
		ID:                "default",
		Name:              clusterName,
		Brokers:           brokers,
		Security:          sec,
		SchemaRegistryURL: schemaRegistryURL,
		KafkaConnectURL:   kafkaConnectURL,
		Active:            true,
	}

	profiles := []ClusterProfile{defaultProfile}
	activeID := "default"
	activeProfile := defaultProfile

	if store != nil {
		savedActive, savedProfiles, err := store.Load()
		if err == nil && len(savedProfiles) > 0 {
			profiles = savedProfiles
			hasDefault := false
			for _, p := range profiles {
				if p.ID == "default" {
					hasDefault = true
				}
				if p.ID == savedActive {
					activeProfile = p
					activeID = p.ID
				}
			}
			if !hasDefault {
				profiles = append([]ClusterProfile{defaultProfile}, profiles...)
			}
			if activeID == "" {
				activeID = profiles[0].ID
				activeProfile = profiles[0]
			}
		}
	}

	opts, err := buildKgoOpts(activeProfile.Brokers, activeProfile.Security)
	if err != nil {
		return nil, err
	}
	client, err := kgo.NewClient(opts...)
	if err != nil {
		return nil, fmt.Errorf("create kafka client: %w", err)
	}

	for i := range profiles {
		profiles[i].Active = profiles[i].ID == activeID
	}

	svc := &Service{
		brokers:           activeProfile.Brokers,
		security:          activeProfile.Security,
		clusterName:       activeProfile.Name,
		schemaRegistryURL: activeProfile.SchemaRegistryURL,
		kafkaConnectURL:   activeProfile.KafkaConnectURL,
		profiles:          profiles,
		activeID:          activeID,
		store:             store,
		client:            client,
		admin:             kadm.NewClient(client),
	}
	if store != nil {
		_ = store.Save(svc.activeID, svc.profiles)
	}
	return svc, nil
}

func (s *Service) Close() {
	if s.client != nil {
		s.client.Close()
	}
}

func (s *Service) ClusterOverview(ctx context.Context) ClusterOverview {
	ctx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()

	overview := ClusterOverview{
		ClusterName: s.clusterName,
		Brokers:     []BrokerInfo{},
	}

	meta, err := s.admin.Metadata(ctx)
	if err != nil {
		overview.Error = err.Error()
		return overview
	}
	overview.Connected = true
	overview.ControllerID = meta.Controller
	if meta.Controller >= 0 {
		overview.ActiveControllerCount = 1
	}

	for _, b := range meta.Brokers {
		rack := ""
		if b.Rack != nil {
			rack = *b.Rack
		}
		overview.Brokers = append(overview.Brokers, BrokerInfo{
			NodeID: b.NodeID,
			Host:   b.Host,
			Port:   b.Port,
			Rack:   rack,
		})
	}

	for _, t := range meta.Topics {
		if t.IsInternal {
			overview.InternalTopicCount++
		} else {
			overview.TopicCount++
		}
		for _, p := range t.Partitions {
			overview.PartitionCount++
			if p.Leader < 0 {
				overview.OfflinePartitionCount++
			}
			if len(p.ISR) < len(p.Replicas) {
				overview.UnderReplicatedCount++
			}
		}
	}

	groups, err := s.ListConsumerGroups(ctx)
	if err == nil {
		overview.ConsumerGroupCount = len(groups)
		for _, g := range groups {
			overview.TotalConsumerLag += g.TotalLag
		}
	}

	return overview
}

func (s *Service) ListTopics(ctx context.Context, includeInternal bool) ([]TopicSummary, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	topics, err := s.admin.ListTopics(ctx)
	if err != nil {
		return nil, err
	}

	var names []string
	for name, t := range topics {
		if !includeInternal && t.IsInternal {
			continue
		}
		names = append(names, name)
	}
	sort.Strings(names)

	startOffsets, _ := s.admin.ListStartOffsets(ctx, names...)
	endOffsets, _ := s.admin.ListEndOffsets(ctx, names...)

	summaries := make([]TopicSummary, 0, len(names))
	for _, name := range names {
		t := topics[name]
		rf := 0
		underRep := 0
		for _, p := range t.Partitions {
			if len(p.Replicas) > rf {
				rf = len(p.Replicas)
			}
			if len(p.ISR) < len(p.Replicas) {
				underRep++
			}
		}

		var msgCount int64
		if startOffsets != nil && endOffsets != nil {
			for pid := range t.Partitions {
				lo, okLo := startOffsets.Lookup(name, pid)
				hi, okHi := endOffsets.Lookup(name, pid)
				if okLo && okHi && hi.Offset > lo.Offset {
					msgCount += hi.Offset - lo.Offset
				}
			}
		}

		summaries = append(summaries, TopicSummary{
			Name:              name,
			Internal:          t.IsInternal,
			Partitions:        len(t.Partitions),
			ReplicationFactor: rf,
			MessageCount:      msgCount,
			UnderReplicated:   underRep,
		})
	}

	return summaries, nil
}

func (s *Service) DescribeTopic(ctx context.Context, topic string) (*TopicDetail, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	topics, err := s.admin.ListTopics(ctx, topic)
	if err != nil {
		return nil, err
	}
	td, ok := topics[topic]
	if !ok {
		return nil, fmt.Errorf("topic %q not found", topic)
	}

	startOffsets, _ := s.admin.ListStartOffsets(ctx, topic)
	endOffsets, _ := s.admin.ListEndOffsets(ctx, topic)

	detail := &TopicDetail{
		Name:     topic,
		Internal: td.IsInternal,
		Configs:  map[string]string{},
	}

	for _, p := range td.Partitions.Sorted() {
		var lo, hi int64
		if startOffsets != nil {
			if o, ok := startOffsets.Lookup(topic, p.Partition); ok {
				lo = o.Offset
			}
		}
		if endOffsets != nil {
			if o, ok := endOffsets.Lookup(topic, p.Partition); ok {
				hi = o.Offset
			}
		}
		detail.Partitions = append(detail.Partitions, PartitionDetail{
			Partition:  p.Partition,
			Leader:     p.Leader,
			Replicas:   p.Replicas,
			ISR:        p.ISR,
			LowOffset:  lo,
			HighOffset: hi,
		})
	}

	cfgs, err := s.admin.DescribeTopicConfigs(ctx, topic)
	if err == nil {
		for _, rc := range cfgs {
			for _, c := range rc.Configs {
				if c.Value != nil && c.Source.String() != "DEFAULT_CONFIG" {
					detail.Configs[c.Key] = *c.Value
				}
			}
		}
	}

	return detail, nil
}

func (s *Service) CreateTopic(ctx context.Context, name string, partitions int32, rf int16) error {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	if partitions <= 0 {
		partitions = 3
	}
	if rf <= 0 {
		rf = 1
	}

	resp, err := s.admin.CreateTopics(ctx, partitions, rf, nil, name)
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

func (s *Service) BrowseMessages(ctx context.Context, topic string, limit int, fromEnd bool) ([]MessageRecord, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	if limit <= 0 || limit > 200 {
		limit = 50
	}

	endOffsets, err := s.admin.ListEndOffsets(ctx, topic)
	if err != nil {
		return nil, err
	}
	startOffsets, err := s.admin.ListStartOffsets(ctx, topic)
	if err != nil {
		return nil, err
	}

	offsetsToRead := make(map[int32]kgo.Offset)
	topicEnds := endOffsets[topic]
	if len(topicEnds) == 0 {
		return []MessageRecord{}, nil
	}

	perPart := limit/len(topicEnds) + 1
	hasData := false
	for pid, hi := range topicEnds {
		loOffset := int64(0)
		if lo, ok := startOffsets.Lookup(topic, pid); ok {
			loOffset = lo.Offset
		}
		if hi.Offset <= loOffset {
			continue
		}
		hasData = true
		startAt := loOffset
		if fromEnd {
			candidate := hi.Offset - int64(perPart)
			if candidate > loOffset {
				startAt = candidate
			}
		}
		offsetsToRead[pid] = kgo.NewOffset().At(startAt)
	}

	if !hasData {
		return []MessageRecord{}, nil
	}

	s.mu.RLock()
	baseOpts, err := buildKgoOpts(s.brokers, s.security)
	s.mu.RUnlock()
	if err != nil {
		return nil, err
	}
	baseOpts = append(baseOpts, kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{topic: offsetsToRead}))
	consumer, err := kgo.NewClient(baseOpts...)
	if err != nil {
		return nil, err
	}
	defer consumer.Close()

	records := []MessageRecord{}
	pollCtx, pollCancel := context.WithTimeout(ctx, 3*time.Second)
	defer pollCancel()

	for len(records) < limit {
		fetches := consumer.PollFetches(pollCtx)
		if fetches.IsClientClosed() || pollCtx.Err() != nil {
			break
		}
		if fetches.Empty() {
			break
		}
		iter := fetches.RecordIter()
		for !iter.Done() {
			r := iter.Next()
			records = append(records, toMessageRecord(r))
			if len(records) >= limit {
				break
			}
		}
		if len(records) > 0 {
			// Give a brief window for other partitions, then return
			break
		}
	}

	sort.Slice(records, func(i, j int) bool {
		return records[i].Timestamp.After(records[j].Timestamp)
	})
	if len(records) > limit {
		records = records[:limit]
	}
	return records, nil
}

func (s *Service) TailMessages(ctx context.Context, topic string, out chan<- MessageRecord) error {
	s.mu.RLock()
	baseOpts, err := buildKgoOpts(s.brokers, s.security)
	s.mu.RUnlock()
	if err != nil {
		return err
	}
	baseOpts = append(baseOpts,
		kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtEnd()),
	)
	consumer, err := kgo.NewClient(baseOpts...)
	if err != nil {
		return err
	}
	defer consumer.Close()

	for {
		fetches := consumer.PollFetches(ctx)
		if ctx.Err() != nil {
			return nil
		}
		iter := fetches.RecordIter()
		for !iter.Done() {
			r := iter.Next()
			select {
			case out <- toMessageRecord(r):
			case <-ctx.Done():
				return nil
			}
		}
	}
}

func (s *Service) ProduceMessage(ctx context.Context, topic, key, value string, headers map[string]string) (MessageRecord, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	var kHeaders []kgo.RecordHeader
	for k, v := range headers {
		kHeaders = append(kHeaders, kgo.RecordHeader{Key: k, Value: []byte(v)})
	}

	rec := &kgo.Record{
		Topic:   topic,
		Key:     []byte(key),
		Value:   []byte(value),
		Headers: kHeaders,
	}
	if key == "" {
		rec.Key = nil
	}

	res := s.client.ProduceSync(ctx, rec)
	if err := res.FirstErr(); err != nil {
		return MessageRecord{}, err
	}
	produced := res[0].Record
	return toMessageRecord(produced), nil
}

func (s *Service) ListConsumerGroups(ctx context.Context) ([]ConsumerGroupSummary, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	listed, err := s.admin.ListGroups(ctx)
	if err != nil {
		return nil, err
	}
	if len(listed) == 0 {
		return []ConsumerGroupSummary{}, nil
	}

	groupIDs := listed.Groups()
	described, err := s.admin.DescribeGroups(ctx, groupIDs...)
	if err != nil {
		return nil, err
	}

	offsetsResp := s.admin.FetchManyOffsets(ctx, groupIDs...)

	// Gather all topics referenced by group offsets so we can compute lag
	topicSet := make(map[string]struct{})
	for _, grpOffsets := range offsetsResp {
		for topic := range grpOffsets.Fetched {
			topicSet[topic] = struct{}{}
		}
	}
	var topics []string
	for t := range topicSet {
		topics = append(topics, t)
	}

	var endOffsets kadm.ListedOffsets
	if len(topics) > 0 {
		endOffsets, _ = s.admin.ListEndOffsets(ctx, topics...)
	}

	sort.Strings(groupIDs)
	summaries := make([]ConsumerGroupSummary, 0, len(groupIDs))
	for _, gid := range groupIDs {
		d := described[gid]
		summary := ConsumerGroupSummary{
			GroupID:      gid,
			State:        d.State,
			ProtocolType: d.ProtocolType,
			Members:      len(d.Members),
			Offsets:      []ConsumerPartitionLag{},
		}

		if grpOff, ok := offsetsResp[gid]; ok {
			for topic, parts := range grpOff.Fetched {
				for pid, off := range parts {
					var logEnd int64
					if endOffsets != nil {
						if eo, ok := endOffsets.Lookup(topic, pid); ok {
							logEnd = eo.Offset
						}
					}
					lag := logEnd - off.At
					if lag < 0 {
						lag = 0
					}
					summary.TotalLag += lag
					summary.Offsets = append(summary.Offsets, ConsumerPartitionLag{
						Topic:         topic,
						Partition:     pid,
						CurrentOffset: off.At,
						LogEndOffset:  logEnd,
						Lag:           lag,
					})
				}
			}
		}

		summaries = append(summaries, summary)
	}

	return summaries, nil
}

func toMessageRecord(r *kgo.Record) MessageRecord {
	headers := make(map[string]string, len(r.Headers))
	for _, h := range r.Headers {
		headers[h.Key] = string(h.Value)
	}
	return MessageRecord{
		Topic:     r.Topic,
		Partition: r.Partition,
		Offset:    r.Offset,
		Timestamp: r.Timestamp,
		Key:       string(r.Key),
		Value:     string(r.Value),
		Headers:   headers,
	}
}
