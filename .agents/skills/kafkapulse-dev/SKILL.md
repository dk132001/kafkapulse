---
name: kafkapulse-dev
description: >-
  Runbook and architecture conventions for KafkaPulse (Go franz-go backend,
  React/Vite/Tailwind 4 bento UI, Keycloak RBAC, Prometheus metrics,
  backpressure scoring, Slack/Teams/Email alerting, and pure-Go devbroker).
---

# KafkaPulse Development & Operations Skill

Use this skill whenever building, debugging, extending, or running KafkaPulse.

## 1. Local Toolchain & Running the Stack

On Windows hosts without BIOS virtualization / WSL 2, use the pure-Go `kfake` dev broker instead of Docker:

1. **Dev Kafka Broker + Ecosystem Mocks** (`backend/cmd/devbroker`):
   - Listens on `:9092`–`:9094` (3 brokers, seeded topics `orders.events`, `payments.settled`, `inventory.updates`, lagged consumer groups) + Schema Registry (`:8081`) + Kafka Connect (`:8083`).
   - Runs in-memory by default to avoid Windows `os.Rename` file-lock errors in `kfake.DataDir`.
2. **Go Backend** (`backend/cmd/server`, `:8080`):
   - Set `CLUSTERS_FILE=..\data\clusters.json`, `AUDIT_LOG_FILE=..\data\audit.jsonl`, `ALERTS_FILE=..\data\alerts.json`, `SCHEMA_REGISTRY_URL=http://127.0.0.1:8081`, `KAFKA_CONNECT_URL=http://127.0.0.1:8083`.
3. **Vite Frontend** (`frontend/`, `http://127.0.0.1:5173/`):
   - Proxies `/api` and `/mcp` to `http://localhost:8080`.
   - `frontend/pnpm-workspace.yaml` must keep `allowBuilds: { esbuild: true }` for `pnpm` 12.

## 2. Verification Checklist

Always run after backend or frontend edits:
- Backend: `cd backend && go test -count=1 -v ./... && go build ./...`
- Frontend: `cd frontend && pnpm run build` (`tsc -b && vite build`)

## 3. Critical Codebase Conventions

- **JSON Arrays:** Never return `nil` Go slices in API responses (`[]T{}` instead of `var s []T`); guard arrays in React with `Array.isArray(...)`.
- **Secret Handling:** Redact passwords/webhooks/tokens on `GET /api/clusters` and `GET /api/alerts/config` (`hasCredentials` / `hasSecret: true`) and preserve existing stored secrets when incoming update fields are empty.
- **RBAC & Audit:** Wrap routes with `s.require(minRole, auditAction, handler)` in `backend/internal/api/router.go`. Keep `/api/health` and `/api/auth/config` public. SSE `/api/topics/{name}/tail` accepts `?access_token=`.
- **UI Design Tokens:** Use Hallmark Console (graphite) OKLCH variables in `frontend/src/index.css` and `VectorPrimitives.tsx` (`SpotlightBentoTile`, `LiquidToggle`, `SegmentedControl`, `LivePulseBadge`), respecting `prefers-reduced-motion`.
