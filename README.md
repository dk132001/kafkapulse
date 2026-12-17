# KafkaPulse — Modern AI-Native Kafka UI & MCP Server

A fast, vendor-neutral rebuild of `provectus/kafka-ui` built for the AI era:

- **Go (`franz-go`) Backend**: Single static binary, millisecond startup, minimal RAM, native Kafka protocol (KRaft & ZooKeeper-free ready), zero JVM overhead.
- **Built-in MCP Server** (`/mcp`): Model Context Protocol endpoint (JSON-RPC over HTTP + stdio) so IDE/incident agents can inspect clusters, topics, consumer lag, and schemas safely.
- **Vendor-Neutral AI Layer**: Works with **any OpenAI-compatible API** (OpenAI, Ollama, vLLM, LM Studio, LiteLLM, Azure, Anthropic/Gemini via proxy) with built-in **PII redaction** before payloads leave your network.
- **Modern React + Vite + TypeScript UI**: Virtualized message browser, SSE live tailing, `Cmd+K` command palette, cluster/lag insights, and an AI Copilot drawer.
- **No Vendor Lock-in**: Apache-2.0 style clean architecture, standard Kafka + Schema Registry + OpenAI-compatible protocols, single `docker-compose.yml` for local dev.

## Quick Start

### 1. Start a local Kafka (KRaft) cluster
```bash
docker compose up -d kafka
```

### 2. Run Backend (Go 1.23+ or Docker)
```bash
cd backend
go run ./cmd/server
```
Or build & run everything via Docker:
```bash
docker compose up --build
```

### 3. Run Frontend (Dev)
```bash
cd frontend
pnpm install
pnpm dev
```

## Configuration

Copy `.env.example` to `.env` or edit `config.yaml`:
- `KAFKA_BROKERS`: Comma-separated bootstrap servers (default `localhost:9092`)
- `AI_BASE_URL`: OpenAI-compatible base URL (e.g. `http://localhost:11434/v1` for Ollama, `https://api.openai.com/v1`, etc.)
- `AI_API_KEY`: API key (optional for local Ollama/vLLM)
- `AI_MODEL`: Model name (e.g. `llama3.2`, `gpt-4o-mini`, `qwen2.5-coder`)
- `MCP_READ_ONLY`: `true` by default to prevent destructive agent actions
