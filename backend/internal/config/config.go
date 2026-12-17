package config

import (
	"os"
	"strings"
)

type Config struct {
	Port              string
	ClusterName       string
	KafkaBrokers      []string
	SecurityProtocol  string
	SASLMechanism     string
	SASLUsername      string
	SASLPassword      string
	TLSSkipVerify     bool
	SchemaRegistryURL string
	KafkaConnectURL   string
	AIBaseURL         string
	AIAPIKey          string
	AIModel           string
	AIPIIRedaction    bool
	MCPReadOnly       bool
}

func Load() Config {
	brokersRaw := getEnv("KAFKA_BROKERS", "localhost:9092")
	var brokers []string
	for _, b := range strings.Split(brokersRaw, ",") {
		trimmed := strings.TrimSpace(b)
		if trimmed != "" {
			brokers = append(brokers, trimmed)
		}
	}

	return Config{
		Port:              getEnv("PORT", "8080"),
		ClusterName:       getEnv("CLUSTER_NAME", "local-kraft"),
		KafkaBrokers:      brokers,
		SecurityProtocol:  strings.ToUpper(getEnv("KAFKA_SECURITY_PROTOCOL", "PLAINTEXT")),
		SASLMechanism:     strings.ToUpper(os.Getenv("KAFKA_SASL_MECHANISM")),
		SASLUsername:      os.Getenv("KAFKA_SASL_USERNAME"),
		SASLPassword:      os.Getenv("KAFKA_SASL_PASSWORD"),
		TLSSkipVerify:     getEnvBool("KAFKA_TLS_SKIP_VERIFY", false),
		SchemaRegistryURL: strings.TrimRight(os.Getenv("SCHEMA_REGISTRY_URL"), "/"),
		KafkaConnectURL:   strings.TrimRight(os.Getenv("KAFKA_CONNECT_URL"), "/"),
		AIBaseURL:         strings.TrimRight(getEnv("AI_BASE_URL", "http://localhost:11434/v1"), "/"),
		AIAPIKey:          os.Getenv("AI_API_KEY"),
		AIModel:           getEnv("AI_MODEL", "llama3.2"),
		AIPIIRedaction:    getEnvBool("AI_PII_REDACTION", true),
		MCPReadOnly:       getEnvBool("MCP_READ_ONLY", true),
	}
}

func getEnv(key, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return fallback
}

func getEnvBool(key string, fallback bool) bool {
	v := strings.TrimSpace(strings.ToLower(os.Getenv(key)))
	if v == "" {
		return fallback
	}
	return v == "true" || v == "1" || v == "yes"
}
