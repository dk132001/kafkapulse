package main

import (
	"log"
	"net/http"
	"time"

	"github.com/kafkapulse/backend/internal/ai"
	"github.com/kafkapulse/backend/internal/api"
	"github.com/kafkapulse/backend/internal/config"
	"github.com/kafkapulse/backend/internal/kafka"
	"github.com/kafkapulse/backend/internal/mcp"
)

func main() {
	cfg := config.Load()

	kafkaSvc, err := kafka.NewService(cfg.KafkaBrokers, cfg.ClusterName, kafka.SecurityConfig{
		Protocol:      cfg.SecurityProtocol,
		SASLMechanism: cfg.SASLMechanism,
		Username:      cfg.SASLUsername,
		Password:      cfg.SASLPassword,
		TLSSkipVerify: cfg.TLSSkipVerify,
	})
	if err != nil {
		log.Fatalf("failed to initialize kafka client: %v", err)
	}
	defer kafkaSvc.Close()
	kafkaSvc.SetEcosystemURLs(cfg.SchemaRegistryURL, cfg.KafkaConnectURL)

	aiSvc := ai.NewService(cfg)
	mcpSrv := mcp.NewServer(cfg, kafkaSvc)
	handler := api.NewRouter(cfg, kafkaSvc, aiSvc, mcpSrv)

	srv := &http.Server{
		Addr:              ":" + cfg.Port,
		Handler:           handler,
		ReadHeaderTimeout: 10 * time.Second,
	}

	log.Printf("KafkaPulse Go backend listening on :%s (cluster=%s, brokers=%v, mcpReadOnly=%v)",
		cfg.Port, cfg.ClusterName, cfg.KafkaBrokers, cfg.MCPReadOnly)

	if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		log.Fatalf("server error: %v", err)
	}
}
