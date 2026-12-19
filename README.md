# KafkaPulse — Modern AI-Native Kafka UI, Monitoring & MCP Server

A fast, vendor-neutral rebuild of `provectus/kafka-ui` built for the AI era:

- **Go (`franz-go`) Backend**: Single static binary (`CGO_ENABLED=0`), native Kafka protocol (KRaft ready), zero JVM overhead.
- **Kafka Monitoring & Backpressure**: Real-time 5-second telemetry collector, composite backpressure index (`0–100`), active controllers, offline partitions, ISR health %, lag velocity & estimated lag duration (s), broker RTT latency, partition skew, and Prometheus exposition endpoint (`/api/metrics/prometheus`).
- **Multi-Channel Alerting**: Configurable alert rules with cooldown deduplication, active/history tracking, and real test delivery to **Slack**, **Microsoft Teams**, and **Email (SMTP)**.
- **Enterprise Auth & Persistence**: Persistent `clusters.json` profiles, **Keycloak OIDC/PKCE SSO + RBAC** (`viewer`, `operator`, `admin`), JSONL audit log, `AWS_MSK_IAM`, and `OAUTHBEARER`.
- **Built-in MCP Server (`/mcp`)**: JSON-RPC 2.0 endpoint for IDE/incident agents with `MCP_READ_ONLY=true` guardrail and RBAC/audit integration.
- **Vendor-Neutral AI Layer**: Works with any OpenAI-compatible API (Ollama, vLLM, LiteLLM, OpenAI) with built-in **PII redaction** and an offline heuristic analyzer fallback.
- **Bento UI + Vector-Inspired Motion**: Asymmetrical dark-graphite bento dashboard, animated backpressure gauge, 5m sparklines, floating pill nav, pointer-follow spotlight tiles, spring toggles, segmented controls, and an enhanced `Cmd+K` command bar.

## Quick Start

### Option 1: Zero-Docker Local Dev (Pure-Go Kafka Broker)
No Docker or JVM required — uses `franz-go/pkg/kfake` plus local Schema Registry (`:8081`) and Connect (`:8083`) mocks:
```powershell
# 1. Dev Kafka cluster (3 brokers on :9092-:9094)
cd backend
go run ./cmd/devbroker

# 2. Go backend (:8080)
cd backend
$env:SCHEMA_REGISTRY_URL="http://127.0.0.1:8081"
$env:KAFKA_CONNECT_URL="http://127.0.0.1:8083"
go run ./cmd/server

# 3. Frontend (http://127.0.0.1:5173/)
cd frontend
pnpm install
pnpm dev --host 127.0.0.1 --port 5173
```

### Option 2: Docker Compose
```bash
docker compose up --build -d
# Optional with Keycloak SSO + RBAC:
AUTH_ENABLED=true docker compose --profile auth up --build -d
```

## Configuration

Copy `.env.example` to `.env`:
- **Kafka:** `KAFKA_BROKERS`, `CLUSTER_NAME`, `KAFKA_SECURITY_PROTOCOL`, `KAFKA_SASL_MECHANISM` (`PLAIN`, `SCRAM-SHA-256`, `SCRAM-SHA-512`, `AWS_MSK_IAM`, `OAUTHBEARER`), `KAFKA_AWS_*`, `KAFKA_OAUTH_*`
- **Persistence:** `CLUSTERS_FILE` (`data/clusters.json`), `AUDIT_LOG_FILE` (`data/audit.jsonl`), `ALERTS_FILE` (`data/alerts.json`)
- **Keycloak RBAC:** `AUTH_ENABLED` (`false` by default), `KEYCLOAK_ISSUER_URL`, `KEYCLOAK_CLIENT_ID`, `KEYCLOAK_JWKS_URL`, `KEYCLOAK_AUDIENCE`
- **Ecosystem:** `SCHEMA_REGISTRY_URL`, `KAFKA_CONNECT_URL`
- **AI & MCP:** `AI_BASE_URL`, `AI_API_KEY`, `AI_MODEL`, `AI_PII_REDACTION`, `MCP_READ_ONLY`

For full architecture, API routes, and AI coding-agent context, see [HANDOFF.md](HANDOFF.md) and [AGENTS.md](AGENTS.md).
