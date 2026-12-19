# KafkaPulse — Architecture & Handoff Guide

This document captures the full implementation, design decisions, and operational context so you can resume work on any machine or AI coding session with zero lost context.

---

## 1. Project Overview & Stack

KafkaPulse is a fast, vendor-neutral rebuild of `provectus/kafka-ui` with real-time monitoring, backpressure analytics, multi-channel alerting, AI Copilot, and an MCP (Model Context Protocol) server:

- **Backend:** Go `1.26` + `github.com/twmb/franz-go` (`kgo`, `kadm`, `kfake`, `sasl/plain`, `sasl/scram`, `sasl/aws`, `sasl/oauth`) + `aws-sdk-go-v2` + standard library `net/http` and `net/smtp` (single static binary, `CGO_ENABLED=0`).
- **Frontend:** React `19` + TypeScript + Vite `6` + Tailwind CSS `4` + `motion` (`motion/react`) + `lucide-react`.
- **Auth & RBAC:** Optional Keycloak OIDC Authorization Code + PKCE in frontend, Go JWKS RS256/ES256 JWT verifier mapping `viewer` < `operator` < `admin` across REST, SSE (`?access_token=`), and MCP tools, plus persistent JSONL audit log.
- **Monitoring & Alerting:** Background 5-second collector with 60-point (5-minute) history ring buffer, composite backpressure score (`0–100`), Datadog-inspired cluster health & lag metrics (`activeControllerCount`, `offlinePartitionCount`, `isrHealthPercent`, `isrShrinks`, `estimatedLagSeconds`), Prometheus text exporter (`/api/metrics/prometheus`), and alert manager with **Slack**, **Microsoft Teams**, and **Email (SMTP)** channels.
- **AI Layer:** Provider-agnostic OpenAI-compatible HTTP client (`AI_BASE_URL` for Ollama, vLLM, LiteLLM, OpenAI, etc.) with built-in PII redaction (JWTs, emails, cards, IPv4s) and an offline heuristic analyzer fallback.
- **MCP Server:** JSON-RPC 2.0 over HTTP (`POST /mcp`, `GET /mcp/tools`) with `MCP_READ_ONLY=true` guardrail by default, RBAC checks, and audit logging.
- **Local Dev Clusters:**
  - **Docker Compose:** Apache Kafka `3.9.0` in KRaft mode (`:9092` / `:29092`) + Go backend (`:8080`, mounts `./data:/app/data`) + optional Keycloak `26.1` (`--profile auth`, `:8180`).
  - **Zero-Docker Pure-Go Dev Broker:** `backend/cmd/devbroker` powered by `franz-go/pkg/kfake` on `:9092`–`:9094` (pre-seeded topics, sample events, lagged consumer groups) plus lightweight local Schema Registry (`:8081`) and Kafka Connect (`:8083`) mocks.

---

## 2. File Map

### Root
- `docker-compose.yml` — `kafka` (KRaft), `backend` (`./data:/app/data`), and optional `keycloak` (`profiles: ["auth"]`)
- `keycloak/kafkapulse-realm.json` — dev realm (`kafkapulse`), PKCE client `kafkapulse-ui`, and `viewer` / `operator` / `admin` roles & sample users
- `.env.example` — environment template (`KAFKA_*`, `CLUSTERS_FILE`, `AUDIT_LOG_FILE`, `ALERTS_FILE`, `AUTH_ENABLED`, `KEYCLOAK_*`, `AI_*`, `MCP_READ_ONLY`)
- `AGENTS.md` — concise conventions, commands, and gotchas for AI coding agents
- `README.md` — quick-start guide

### Backend (`backend/`)
- `backend/Dockerfile` — multi-stage build (`golang:1.26-alpine` running `go mod tidy` + static build → `alpine:3.21`)
- `backend/cmd/server/main.go` — entrypoint wiring config, cluster store, Kafka service, AI service, audit logger, Keycloak verifier, MCP server, alert manager, metrics collector, and HTTP router
- `backend/cmd/devbroker/main.go` — zero-Docker 3-broker pure-Go Kafka cluster (`kfake`) on `:9092`–`:9094` + sample Schema Registry (`:8081`) and Connect (`:8083`) stubs
- `backend/internal/config/config.go` — env loader (Kafka, IAM/OAuth, Schema Registry, Connect, Keycloak, audit/alerts/clusters files, AI, MCP)
- `backend/internal/auth/keycloak.go` & `backend/internal/auth/audit.go` — JWKS RS256/ES256 verifier, RBAC helpers (`viewer` < `operator` < `admin`), and ring-buffer + JSONL audit logger
- `backend/internal/kafka/security.go` — `PLAINTEXT`, `SSL`, `SASL_PLAINTEXT`, `SASL_SSL` (`PLAIN`, `SCRAM-SHA-256`, `SCRAM-SHA-512`, `AWS_MSK_IAM` with STS `AssumeRole`, `OAUTHBEARER` with cached `client_credentials` & static tokens)
- `backend/internal/kafka/store.go` — atomic `clusters.json` persistence with secret redaction & preservation on switch
- `backend/internal/kafka/client.go` & `backend/internal/kafka/operations.go` — cluster overview, topics, describe/create/delete, message browse, SSE live tail, batch produce, consumer groups & lag, offset reset, ACLs, diagnostics, cluster switch/delete
- `backend/internal/metrics/collector.go` — 5s background collector, throughput/lag velocity, TCP RTT latency, partition skew, active controllers, offline partitions, ISR health % & shrinks, estimated lag seconds, composite backpressure score (`0–100`), and Prometheus exposition formatter
- `backend/internal/alerts/manager.go` — atomic `alerts.json` store, 5 default rules (plus `offline_partitions` support), cooldown deduplication, active/history tracking, Slack Webhook / MS Teams MessageCard / SMTP Email dispatchers
- `backend/internal/ai/client.go` — OpenAI-compatible client, regex PII redactor, enriched offline heuristic fallback
- `backend/internal/mcp/server.go` — JSON-RPC 2.0 MCP server with RBAC enforcement and audit logging
- `backend/internal/api/router.go`, `backend/internal/api/handlers_extra.go`, `backend/internal/api/handlers_monitoring.go` — REST, SSE, Auth/Audit, Metrics/Prometheus, Alerts, Schema Registry/Connect proxies, and MCP endpoints

### Frontend (`frontend/`)
- `frontend/index.html` — loads `Host Grotesk` and `Atkinson Hyperlegible Mono`
- `frontend/src/index.css` — Hallmark **Console (graphite)** OKLCH tokens, bento tile variants (`bento-tile`, `bento-tile-cool`, `bento-tile-accent`, `bento-tile-bad`), and `.spotlight-tile` pointer-follow CSS sheen
- `frontend/src/auth.ts` — Keycloak OIDC Authorization Code + PKCE client with token refresh and logout
- `frontend/src/types.ts` & `frontend/src/api.ts` — typed API client with Bearer injection and SSE `access_token` query auth
- `frontend/src/components/VectorPrimitives.tsx` — Vector UI–inspired motion primitives (`SpotlightBentoTile`, `LiquidToggle`, `SegmentedControl`, `LivePulseBadge`)
- `frontend/src/components/BentoMetrics.tsx` — SVG `BackpressureGauge` and `SparklineChart`
- `frontend/src/components/MetricsAlertsTab.tsx` — monitoring dashboard, throughput/lag velocity, Prometheus link, Slack/Teams/Email channel cards, alert rule CRUD, test buttons, and delivery history
- `frontend/src/components/LiveTopology.tsx` — animated orthogonal SVG stream schematic
- `frontend/src/components/MotionPrimitives.tsx` — `AnimatedNumber` and `PartitionMatrix`
- `frontend/src/App.tsx` — floating pill nav bar, `LivePulseBadge`, enhanced `Cmd+K` command bar (topics + quick actions), Bento Overview, Metrics & Alerts, Topics (`SegmentedControl` JSON/Raw/Hex viewer, SSE Live Tail, Batch Produce, Delete Topic), Consumer Groups (per-partition lag, Reset Offsets, Delete Group), Schemas/Connect/ACLs/Audit Log, AI & MCP, and Clusters & Diagnostics modal (`AWS_MSK_IAM`, `OAUTHBEARER`, cluster deletion)

---

## 3. API & MCP Endpoints

- **Bootstrap / Auth / Audit**
  - `GET /api/health` — backend status & active cluster summary (public)
  - `GET /api/auth/config` — OIDC discovery config (public)
  - `GET /api/auth/me` — current principal & RBAC role (`viewer`+)
  - `GET /api/audit` — recent mutating REST & MCP audit entries (`admin`)
- **Monitoring & Alerting**
  - `GET /api/metrics` — latest snapshot, rates, backpressure score, and 5m history (`viewer`+)
  - `GET /api/metrics/prometheus` — Prometheus exposition format (`viewer`+)
  - `GET /api/alerts/config` — redacted channel configs & rules (`viewer`+)
  - `PUT /api/alerts/config` — update Slack/Teams/Email channels preserving omitted secrets (`admin`)
  - `POST /api/alerts/rules`, `DELETE /api/alerts/rules/{id}` — manage alert rules (`admin`)
  - `GET /api/alerts/history` — active alerts & delivery history (`viewer`+)
  - `POST /api/alerts/test` — send test notification to `slack`, `teams`, `email`, or `all` (`operator`+)
- **Clusters / Kafka / Ecosystem / AI / MCP**
  - `GET /api/overview` (`viewer`+)
  - `GET /api/clusters` (`viewer`+), `POST /api/clusters` (`admin`), `DELETE /api/clusters/{id}` (`admin`)
  - `POST /api/diagnostics` (`operator`+)
  - `GET /api/topics` (`viewer`+), `POST /api/topics` (`admin`), `GET /api/topics/{name}` (`viewer`+), `DELETE /api/topics/{name}` (`admin`)
  - `GET /api/topics/{name}/messages`, `GET /api/topics/{name}/tail` (SSE) (`viewer`+), `POST /api/topics/{name}/produce` (`operator`+)
  - `GET /api/consumer-groups` (`viewer`+), `POST /api/consumer-groups/{group}/reset` (`operator`+), `DELETE /api/consumer-groups/{group}` (`admin`)
  - `GET /api/acls`, `GET /api/schemas`, `GET /api/schemas/{subject}`, `GET /api/connect/connectors` (`viewer`+)
  - `POST /api/connect/connectors/{name}/restart` (`operator`+)
  - `POST /api/ai/insights` (`viewer`+)
  - `POST /mcp`, `GET /mcp/tools` (`viewer`+; `produce_message` requires `operator` and `MCP_READ_ONLY=false`)

---

## 4. Running Locally

### Option A: Zero-Docker Local Dev (Windows / no virtualization required)
```powershell
# Terminal 1 — pure-Go Kafka cluster (:9092-:9094) + Schema Registry (:8081) + Connect (:8083)
cd backend
go run ./cmd/devbroker

# Terminal 2 — Go backend (:8080)
cd backend
$env:CLUSTERS_FILE="..\data\clusters.json"
$env:AUDIT_LOG_FILE="..\data\audit.jsonl"
$env:ALERTS_FILE="..\data\alerts.json"
$env:SCHEMA_REGISTRY_URL="http://127.0.0.1:8081"
$env:KAFKA_CONNECT_URL="http://127.0.0.1:8083"
go run ./cmd/server

# Terminal 3 — Vite frontend (http://127.0.0.1:5173/)
cd frontend
pnpm install
pnpm dev --host 127.0.0.1 --port 5173
```

### Option B: Docker Compose (requires hardware virtualization / WSL 2)
```powershell
docker compose up --build -d
# Optional with Keycloak SSO + RBAC enabled:
$env:AUTH_ENABLED="true"; docker compose --profile auth up --build -d
```

---

## 5. Current Verification Status & Known Gotchas

- **Go Tests (`go test -count=1 -v ./...`):** all 9 tests pass across `internal/alerts`, `internal/api`, `internal/auth`, `internal/kafka`, and `internal/metrics`.
- **Frontend Build (`pnpm run build`):** `tsc -b && vite build` succeeds cleanly.
- **Known Gotchas:**
  - Always initialize Go slices to non-nil (`[]T{}`) before JSON encoding; returning `null` for `/api/acls` previously crashed the **Schemas & ACLs** tab.
  - `kfake.DataDir` hits Windows file-lock errors on `os.Rename`, so `cmd/devbroker` runs in-memory by default (opt-in via `DEVBROKER_DATA_DIR`).
  - On hosts where BIOS virtualization / WSL 2 is disabled, Docker Desktop's `docker-vmm` engine can build images but hangs starting containers (`Status: Created`); use `cmd/devbroker` until virtualization is enabled.
  - On Windows, `pnpm` 12 requires `allowBuilds: { esbuild: true }` in `frontend/pnpm-workspace.yaml`.
