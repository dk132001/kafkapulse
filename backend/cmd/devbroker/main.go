package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
)

func main() {
	dataDir := strings.TrimSpace(os.Getenv("DEVBROKER_DATA_DIR"))

	opts := []kfake.Opt{
		kfake.NumBrokers(3),
		kfake.Ports(9092, 9093, 9094),
		kfake.ListenFn(func(network, address string) (net.Listener, error) {
			// Bind dual-stack (:port) so both 127.0.0.1 and ::1 (localhost on Windows) connect.
			if strings.HasPrefix(address, "127.0.0.1:") {
				address = strings.TrimPrefix(address, "127.0.0.1")
			}
			return net.Listen(network, address)
		}),
		kfake.SeedTopics(3, "orders.events", "payments.settled", "inventory.updates"),
		kfake.AllowAutoTopicCreation(),
	}
	if dataDir != "" {
		opts = append(opts, kfake.DataDir(dataDir))
	}

	cluster, err := kfake.NewCluster(opts...)
	if err != nil {
		log.Fatalf("start local dev broker: %v", err)
	}
	defer cluster.Close()

	log.Printf("KafkaPulse pure-Go dev broker listening on %v (persisted=%v)", cluster.ListenAddrs(), dataDir != "")

	if err := seedSampleData("127.0.0.1:9092"); err != nil {
		log.Printf("sample data seed warning: %v", err)
	}

	startEcosystemMocks()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)
	<-sigCh
	log.Println("shutting down dev broker...")
}

func seedSampleData(broker string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	cl, err := kgo.NewClient(kgo.SeedBrokers(broker))
	if err != nil {
		return err
	}
	defer cl.Close()

	adm := kadm.NewClient(cl)
	ends, err := adm.ListEndOffsets(ctx, "orders.events")
	if err != nil {
		return err
	}
	var existing int64
	for _, po := range ends["orders.events"] {
		if po.Offset > 0 {
			existing += po.Offset
		}
	}
	if existing > 0 {
		return nil
	}

	records := []*kgo.Record{
		{
			Topic:   "orders.events",
			Key:     []byte("ord-1001"),
			Value:   []byte(`{"orderId":"ord-1001","status":"created","amount":149.50,"currency":"USD","region":"us-east-1"}`),
			Headers: []kgo.RecordHeader{{Key: "source", Value: []byte("checkout-api")}},
		},
		{
			Topic:   "orders.events",
			Key:     []byte("ord-1002"),
			Value:   []byte(`{"orderId":"ord-1002","status":"validated","amount":89.00,"currency":"USD","region":"eu-west-1"}`),
			Headers: []kgo.RecordHeader{{Key: "source", Value: []byte("checkout-api")}},
		},
		{
			Topic:   "orders.events",
			Key:     []byte("ord-1003"),
			Value:   []byte(`{"orderId":"ord-1003","status":"shipped","amount":320.00,"currency":"USD","region":"ap-south-1"}`),
			Headers: []kgo.RecordHeader{{Key: "source", Value: []byte("fulfillment")}},
		},
		{
			Topic:   "orders.events",
			Key:     []byte("ord-1004"),
			Value:   []byte(`{"orderId":"ord-1004","status":"pending_payment","amount":42.25,"currency":"USD","region":"us-west-2"}`),
			Headers: []kgo.RecordHeader{{Key: "source", Value: []byte("checkout-api")}},
		},
		{
			Topic:   "payments.settled",
			Key:     []byte("pay-9001"),
			Value:   []byte(`{"paymentId":"pay-9001","orderId":"ord-1001","provider":"stripe","settled":true}`),
			Headers: []kgo.RecordHeader{{Key: "env", Value: []byte("local")}},
		},
		{
			Topic:   "payments.settled",
			Key:     []byte("pay-9002"),
			Value:   []byte(`{"paymentId":"pay-9002","orderId":"ord-1002","provider":"adyen","settled":true}`),
			Headers: []kgo.RecordHeader{{Key: "env", Value: []byte("local")}},
		},
		{
			Topic:   "inventory.updates",
			Key:     []byte("sku-442"),
			Value:   []byte(`{"sku":"sku-442","warehouse":"hyd-1","delta":-2,"available":38}`),
		},
	}

	if err := cl.ProduceSync(ctx, records...).FirstErr(); err != nil {
		return fmt.Errorf("produce seed records: %w", err)
	}

	// Commit partial offsets for sample consumer groups so lag inspection works immediately.
	endsAfter, err := adm.ListEndOffsets(ctx, "orders.events", "payments.settled")
	if err == nil {
		lagged := make(kadm.Offsets)
		for pid, po := range endsAfter["orders.events"] {
			at := po.Offset - 1
			if at < 0 {
				at = 0
			}
			lagged.Add(kadm.Offset{Topic: "orders.events", Partition: pid, At: at})
		}
		_, _ = adm.CommitOffsets(ctx, "orders-processor", lagged)
		_, _ = adm.CommitOffsets(ctx, "payments-ledger", endsAfter.Offsets())
	}

	log.Printf("Seeded %d sample events across 3 topics and 2 consumer groups", len(records))
	return nil
}

func startEcosystemMocks() {
	schemas := map[string]map[string]any{
		"orders.events-value": {
			"subject":    "orders.events-value",
			"version":    1,
			"id":         101,
			"schemaType": "JSON",
			"schema": map[string]any{
				"$schema": "https://json-schema.org/draft/2020-12/schema",
				"type":    "object",
				"required": []string{"orderId", "status", "amount", "currency"},
				"properties": map[string]any{
					"orderId":  map[string]string{"type": "string"},
					"status":   map[string]string{"type": "string"},
					"amount":   map[string]string{"type": "number"},
					"currency": map[string]string{"type": "string"},
					"region":   map[string]string{"type": "string"},
				},
			},
		},
		"payments.settled-value": {
			"subject":    "payments.settled-value",
			"version":    1,
			"id":         102,
			"schemaType": "JSON",
			"schema": map[string]any{
				"$schema": "https://json-schema.org/draft/2020-12/schema",
				"type":    "object",
				"required": []string{"paymentId", "orderId", "provider", "settled"},
				"properties": map[string]any{
					"paymentId": map[string]string{"type": "string"},
					"orderId":   map[string]string{"type": "string"},
					"provider":  map[string]string{"type": "string"},
					"settled":   map[string]string{"type": "boolean"},
				},
			},
		},
	}

	srMux := http.NewServeMux()
	srMux.HandleFunc("GET /subjects", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode([]string{"orders.events-value", "payments.settled-value"})
	})
	srMux.HandleFunc("GET /subjects/{subject}/versions/latest", func(w http.ResponseWriter, r *http.Request) {
		subj := r.PathValue("subject")
		doc, ok := schemas[subj]
		if !ok {
			http.Error(w, `{"error_code":40401,"message":"Subject not found"}`, http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(doc)
	})
	go func() {
		if err := http.ListenAndServe("127.0.0.1:8081", srMux); err != nil {
			log.Printf("dev schema-registry (:8081) skipped: %v", err)
		}
	}()

	connectMux := http.NewServeMux()
	connectMux.HandleFunc("GET /connectors", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"orders-s3-sink": map[string]any{
				"status": map[string]any{"name": "orders-s3-sink", "connector": map[string]string{"state": "RUNNING"}},
			},
			"postgres-cdc-source": map[string]any{
				"status": map[string]any{"name": "postgres-cdc-source", "connector": map[string]string{"state": "RUNNING"}},
			},
		})
	})
	connectMux.HandleFunc("POST /connectors/{name}/restart", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]string{"restarted": r.PathValue("name")})
	})
	go func() {
		if err := http.ListenAndServe("127.0.0.1:8083", connectMux); err != nil {
			log.Printf("dev kafka-connect (:8083) skipped: %v", err)
		}
	}()
}
