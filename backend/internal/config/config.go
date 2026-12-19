package config

import (
	"os"
	"strings"
)

type Config struct {
	Port              string
	ClusterName       string
	ClustersFile      string
	KafkaBrokers      []string
	SecurityProtocol  string
	SASLMechanism     string
	SASLUsername      string
	SASLPassword      string
	TLSSkipVerify     bool
	AWSRegion         string
	AWSProfile        string
	AWSRoleARN        string
	OAuthTokenURL     string
	OAuthClientID     string
	OAuthClientSecret string
	OAuthScope        string
	SchemaRegistryURL string
	KafkaConnectURL   string
	AIBaseURL         string
	AIAPIKey          string
	AIModel           string
	AIPIIRedaction    bool
	MCPReadOnly       bool
	AuthEnabled       bool
	KeycloakIssuerURL string
	KeycloakClientID  string
	KeycloakJWKSURL   string
	KeycloakAudience  string
	AuditLogFile      string
	AlertsFile        string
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
		ClustersFile:      getEnv("CLUSTERS_FILE", "clusters.json"),
		KafkaBrokers:      brokers,
		SecurityProtocol:  strings.ToUpper(getEnv("KAFKA_SECURITY_PROTOCOL", "PLAINTEXT")),
		SASLMechanism:     strings.ToUpper(os.Getenv("KAFKA_SASL_MECHANISM")),
		SASLUsername:      os.Getenv("KAFKA_SASL_USERNAME"),
		SASLPassword:      os.Getenv("KAFKA_SASL_PASSWORD"),
		TLSSkipVerify:     getEnvBool("KAFKA_TLS_SKIP_VERIFY", false),
		AWSRegion:         strings.TrimSpace(os.Getenv("KAFKA_AWS_REGION")),
		AWSProfile:        strings.TrimSpace(os.Getenv("KAFKA_AWS_PROFILE")),
		AWSRoleARN:        strings.TrimSpace(os.Getenv("KAFKA_AWS_ROLE_ARN")),
		OAuthTokenURL:     strings.TrimSpace(os.Getenv("KAFKA_OAUTH_TOKEN_URL")),
		OAuthClientID:     strings.TrimSpace(os.Getenv("KAFKA_OAUTH_CLIENT_ID")),
		OAuthClientSecret: os.Getenv("KAFKA_OAUTH_CLIENT_SECRET"),
		OAuthScope:        strings.TrimSpace(os.Getenv("KAFKA_OAUTH_SCOPE")),
		SchemaRegistryURL: strings.TrimRight(os.Getenv("SCHEMA_REGISTRY_URL"), "/"),
		KafkaConnectURL:   strings.TrimRight(os.Getenv("KAFKA_CONNECT_URL"), "/"),
		AIBaseURL:         strings.TrimRight(getEnv("AI_BASE_URL", "http://localhost:11434/v1"), "/"),
		AIAPIKey:          os.Getenv("AI_API_KEY"),
		AIModel:           getEnv("AI_MODEL", "llama3.2"),
		AIPIIRedaction:    getEnvBool("AI_PII_REDACTION", true),
		MCPReadOnly:       getEnvBool("MCP_READ_ONLY", true),
		AuthEnabled:       getEnvBool("AUTH_ENABLED", false),
		KeycloakIssuerURL: strings.TrimRight(strings.TrimSpace(os.Getenv("KEYCLOAK_ISSUER_URL")), "/"),
		KeycloakClientID:  getEnv("KEYCLOAK_CLIENT_ID", "kafkapulse-ui"),
		KeycloakJWKSURL:   strings.TrimSpace(os.Getenv("KEYCLOAK_JWKS_URL")),
		KeycloakAudience:  strings.TrimSpace(os.Getenv("KEYCLOAK_AUDIENCE")),
		AuditLogFile:      getEnv("AUDIT_LOG_FILE", "audit.jsonl"),
		AlertsFile:        getEnv("ALERTS_FILE", "alerts.json"),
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
