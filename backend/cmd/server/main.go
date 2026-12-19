package main

import (
	"log"
	"net/http"
	"time"

	"github.com/kafkapulse/backend/internal/ai"
	"github.com/kafkapulse/backend/internal/alerts"
	"github.com/kafkapulse/backend/internal/api"
	"github.com/kafkapulse/backend/internal/auth"
	"github.com/kafkapulse/backend/internal/config"
	"github.com/kafkapulse/backend/internal/kafka"
	"github.com/kafkapulse/backend/internal/mcp"
	"github.com/kafkapulse/backend/internal/metrics"
)

func main() {
	cfg := config.Load()

	store := kafka.NewClusterStore(cfg.ClustersFile)
	kafkaSvc, err := kafka.NewServiceWithStore(cfg.KafkaBrokers, cfg.ClusterName, kafka.SecurityConfig{
		Protocol:          cfg.SecurityProtocol,
		SASLMechanism:     cfg.SASLMechanism,
		Username:          cfg.SASLUsername,
		Password:          cfg.SASLPassword,
		TLSSkipVerify:     cfg.TLSSkipVerify,
		AWSRegion:         cfg.AWSRegion,
		AWSProfile:        cfg.AWSProfile,
		AWSRoleARN:        cfg.AWSRoleARN,
		OAuthTokenURL:     cfg.OAuthTokenURL,
		OAuthClientID:     cfg.OAuthClientID,
		OAuthClientSecret: cfg.OAuthClientSecret,
		OAuthScope:        cfg.OAuthScope,
	}, cfg.SchemaRegistryURL, cfg.KafkaConnectURL, store)
	if err != nil {
		log.Fatalf("failed to initialize kafka client: %v", err)
	}
	defer kafkaSvc.Close()

	aiSvc := ai.NewService(cfg)
	auditLog := auth.NewAuditLogger(cfg.AuditLogFile)
	verifier := auth.NewVerifier(cfg)
	mcpSrv := mcp.NewServer(cfg, kafkaSvc, auditLog)
	alertMgr := alerts.NewManager(cfg.AlertsFile)
	metricsCol := metrics.NewCollector(kafkaSvc, 5*time.Second)
	metricsCol.SetEvaluator(alertMgr.Evaluate)
	metricsCol.Start()
	defer metricsCol.Stop()
	handler := api.NewRouter(cfg, kafkaSvc, aiSvc, mcpSrv, verifier, auditLog, metricsCol, alertMgr)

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
