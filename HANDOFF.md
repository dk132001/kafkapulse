# KafkaPulse — Architecture & Handoff Guide

This document captures the current implementation, design decisions, and next-phase roadmap so you can resume work on any machine or AI session with full context.

---

## 1. Project Overview & Stack

KafkaPulse is a fast, vendor-neutral rebuild of `provectus/kafka-ui` with a built-in AI Copilot and MCP (Model Context Protocol) server:

- **Backend:** Go `1.23` + `github.com/twmb/franz-go` (`kgo`, `kadm`, `sasl/plain`, `sasl/scram`) + standard library `net/http` (no heavy framework, single static binary).
- **Frontend:** React `19` + TypeScript + Vite `6` + Tailwind CSS `4` + `motion` (`motion/react`) + `lucide-react`.
- **AI Layer:** Provider-agnostic OpenAI-compatible HTTP client (`AI_BASE_URL` for Ollama, vLLM, LiteLLM, OpenAI, etc.) with built-in PII redaction (JWTs, emails, cards, IPv4s) and an offline heuristic analyzer fallback.
- **MCP Server:** JSON-RPC 2.0 over HTTP (`POST /mcp`, `GET /mcp/tools`) with `MCP_READ_ONLY=true` guardrail by default.
- **Local Dev Cluster:** Apache Kafka `3.9.0` in KRaft mode via `docker-compose.yml` (dual listeners: `INTERNAL://kafka:29092` for Docker containers and `EXTERNAL://localhost:9092` for host tools).

---

## 2. File Map

### Root
- `docker-compose.yml` — `kafka` (KRaft, `:9092` / `:29092`) + `backend` (`:8080`)
- `.env.example` — environment template (`KAFKA_BROKERS`, `AI_BASE_URL`, `AI_MODEL`, `AI_PII_REDACTION`, `MCP_READ_ONLY`)
- `README.md` — quick-start instructions

### Backend (`backend/`)
- `backend/Dockerfile` — multi-stage build (`golang:1.23-alpine` running `go mod tidy` + static build → `alpine:3.21`)
- `backend/cmd/server/main.go` — entrypoint wiring config, Kafka service, AI service, MCP server, and HTTP router
- `backend/internal/config/config.go` — env loader (Kafka brokers, security protocol/SASL, Schema Registry URL, Kafka Connect URL, AI & MCP settings)
- `backend/internal/kafka/security.go` — `SecurityConfig` (`PLAINTEXT`, `SSL`, `SASL_PLAINTEXT`, `SASL_SSL` with `PLAIN`, `SCRAM-SHA-256`, `SCRAM-SHA-512`, `TLSSkipVerify`)
- `backend/internal/kafka/client.go` — `ClusterOverview`, `ListTopics`, `DescribeTopic`, `CreateTopic`, `BrowseMessages`, `TailMessages` (SSE), `ProduceMessage`, `ListConsumerGroups` (with per-partition lag)
- `backend/internal/kafka/operations.go` — runtime `ClusterProfile` switching, `TestConnectivity` (TCP diagnostics), `DeleteTopic`, `ProduceBatch`, `ResetConsumerGroupOffsets` (`earliest`/`latest`/explicit), `DeleteConsumerGroup`, `ListACLs`
- `backend/internal/ai/client.go` — OpenAI-compatible chat completions client, regex PII redactor, offline heuristic fallback
- `backend/internal/mcp/server.go` — JSON-RPC 2.0 MCP server (`initialize`, `tools/list`, `tools/call`)
- `backend/internal/api/router.go` & `backend/internal/api/handlers_extra.go` — REST, SSE, MCP, and Schema Registry / Kafka Connect proxy handlers

### Frontend (`frontend/`)
- `frontend/index.html` — loads `Host Grotesk` and `Atkinson Hyperlegible Mono`
- `frontend/src/index.css` — Hallmark **Console (graphite)** OKLCH tokens (`--color-paper`, `--color-paper-2`, `--color-paper-3`, `--color-rule`, amber `--color-accent` for operator actions/deviations, cool blue `--color-cool` for instrument readings), `:focus-visible`, and `prefers-reduced-motion: reduce`
- `frontend/src/types.ts` & `frontend/src/api.ts` — typed API client
- `frontend/src/components/LiveTopology.tsx` — animated orthogonal SVG stream schematic
- `frontend/src/components/MotionPrimitives.tsx` — `AnimatedNumber` and `PartitionMatrix`
- `frontend/src/App.tsx` — top instrument bar, `Cmd+K`/`Ctrl+K` command palette, Overview, Topics (JSON/Raw/Hex payload viewer, SSE Live Tail, Batch Produce with headers, Delete Topic), Consumer Groups (expandable per-partition lag, Reset Offsets, Delete Group), Schemas & ACLs, AI & MCP, and Clusters & Diagnostics modal

---

## 3. API & MCP Endpoints

- `GET /api/health` — backend status & active config summary
- `GET /api/overview` — cluster health, brokers, controller, partition & lag counts
- `GET /api/clusters`, `POST /api/clusters` — list or hot-swap active Kafka cluster profile
- `POST /api/diagnostics` — TCP reachability & latency check for broker endpoints
- `GET /api/topics`, `POST /api/topics`, `GET /api/topics/{name}`, `DELETE /api/topics/{name}`
- `GET /api/topics/{name}/messages`, `GET /api/topics/{name}/tail` (SSE), `POST /api/topics/{name}/produce` (supports `count` 1–50 and `headers`)
- `GET /api/consumer-groups`, `POST /api/consumer-groups/{group}/reset`, `DELETE /api/consumer-groups/{group}`
- `GET /api/acls`
- `GET /api/schemas`, `GET /api/schemas/{subject}` (proxies `SCHEMA_REGISTRY_URL`)
- `GET /api/connect/connectors`, `POST /api/connect/connectors/{name}/restart` (proxies `KAFKA_CONNECT_URL`)
- `POST /api/ai/insights` — cluster/topic analysis with PII redaction
- `POST /mcp`, `GET /mcp/tools` — MCP JSON-RPC 2.0 endpoint (`cluster_overview`, `list_topics`, `describe_topic`, `browse_messages`, `get_consumer_lag`, and gated `produce_message`)

---

## 4. Running on a New Machine

1. **Start Kafka + Go Backend:**
   ```powershell
   docker compose up --build -d
   ```
2. **Start Frontend Dev Server:**
   ```powershell
   cd frontend
   pnpm install
   .\node_modules\.bin\vite.cmd --host 127.0.0.1 --port 5173
   ```
3. Open `http://127.0.0.1:5173/` (Vite proxies `/api` and `/mcp` to `http://localhost:8080`).

---

## 5. Planned Next Phase (Not Yet Implemented)

1. **Persistent Cluster Profiles:** Save UI-added clusters to `clusters.json` (or SQLite) instead of in-memory only.
2. **Keycloak SSO + RBAC:**
   - Frontend OIDC/PKCE login with Keycloak.
   - Go JWT verification middleware (Keycloak JWKS) mapping realm/client roles (`viewer`, `operator`, `admin`) to REST routes, SSE streams, and MCP tools, plus an audit log.
3. **Kafka Broker IAM & OAUTHBEARER:**
   - `AWS_MSK_IAM` via `github.com/twmb/franz-go/pkg/sasl/aws`.
   - `OAUTHBEARER` via `github.com/twmb/franz-go/pkg/sasl/oauth` for Keycloak-authenticated Kafka brokers.
