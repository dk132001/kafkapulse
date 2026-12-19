# AGENTS.md — KafkaPulse Developer & AI Agent Guide

Read this file before modifying the codebase. Full architecture and endpoint list live in `HANDOFF.md`.

## Tech Stack
- **Backend (`backend/`):** Go `1.26`, `github.com/twmb/franz-go` (`kgo`, `kadm`, `kfake`, `sasl/*`), `aws-sdk-go-v2`, stdlib `net/http` & `net/smtp`. No web framework.
- **Frontend (`frontend/`):** React `19`, TypeScript, Vite `6`, Tailwind CSS `4`, `motion/react`, `lucide-react`, `pnpm`.
- **Styling:** Hallmark Console (graphite) OKLCH tokens in `frontend/src/index.css` (`Host Grotesk` display/body, `Atkinson Hyperlegible Mono` measured readings, amber `--color-accent` for actions/deviations, cool blue `--color-cool` for instrument readings). Always respect `prefers-reduced-motion`.

## Key Modules
- `backend/cmd/server/main.go` — production backend server (`:8080`)
- `backend/cmd/devbroker/main.go` — zero-Docker 3-broker `kfake` Kafka cluster (`:9092`–`:9094`) + mock Schema Registry (`:8081`) & Connect (`:8083`)
- `backend/internal/auth/` — Keycloak JWKS RS256/ES256 verifier, `viewer` < `operator` < `admin` RBAC, persistent JSONL audit log
- `backend/internal/kafka/` — Kafka client, `store.go` atomic `clusters.json`, `security.go` (`PLAIN`, `SCRAM`, `AWS_MSK_IAM`, `OAUTHBEARER`)
- `backend/internal/metrics/collector.go` — 5s telemetry collector, backpressure score (`0–100`), active controllers, offline partitions, ISR health %, estimated lag seconds, Prometheus exporter (`/api/metrics/prometheus`)
- `backend/internal/alerts/manager.go` — atomic `alerts.json`, rules/cooldowns (including `offline_partitions`), Slack/Teams/Email SMTP dispatchers
- `backend/internal/mcp/server.go` — JSON-RPC 2.0 MCP server (`/mcp`) with RBAC + audit
- `frontend/src/components/VectorPrimitives.tsx` — `SpotlightBentoTile`, `LiquidToggle`, `SegmentedControl`, `LivePulseBadge`
- `frontend/src/components/BentoMetrics.tsx` — SVG `BackpressureGauge`, `SparklineChart`
- `frontend/src/components/MetricsAlertsTab.tsx` — monitoring dashboard, Prometheus link, Slack/Teams/Email config, alert rules & history

## Verification Commands
```powershell
# Backend tests & build
cd backend
go test -count=1 -v ./...
go build ./...

# Frontend typecheck & production build
cd frontend
pnpm run build
```

## Important Conventions & Gotchas
1. **Never return `nil` Go slices in JSON API responses.** Always initialize empty slices (`[]T{}`) so endpoints serialize `[]` instead of `null`. On the frontend, guard arrays with `Array.isArray(...)`.
2. **Secret Redaction & Preservation:** Cluster credentials (`clusters.json`) and alert webhooks/SMTP passwords (`alerts.json`) must be redacted on `GET` (`hasCredentials` / `hasSecret: true`) and preserved on `POST`/`PUT` when the incoming field is empty.
3. **RBAC Routing:** Use `s.require(minRole, auditAction, handler)` in `backend/internal/api/router.go`. Keep `GET /api/health` and `GET /api/auth/config` public. SSE `/api/topics/{name}/tail` accepts `?access_token=` because browser `EventSource` cannot send `Authorization` headers.
4. **Windows Dev Notes:**
   - `kfake.DataDir` can fail with file-lock rename errors on Windows; `cmd/devbroker` runs in-memory by default (set `DEVBROKER_DATA_DIR` to opt in).
   - `frontend/pnpm-workspace.yaml` must keep `allowBuilds: { esbuild: true }` for `pnpm` 12.
   - `backend/Dockerfile` uses `golang:1.26-alpine` to match `go.mod`.
