# PulseGuard — Distributed Telemetry Anomaly Detection & Self-Healing Ops Platform

**PulseGuard** is a polyglot, event-driven Site Reliability Engineering (SRE) platform built with **Go**, **Apache Kafka (Redpanda)**, **Python**, and **PostgreSQL (`pgvector`)**. It ingests high-frequency microservice telemetry, filters normal traffic via sliding-window statistical anomaly detection, retrieves matching operational runbooks using vector similarity search, synthesizes root-cause hypotheses with a local LLM (**Ollama**), and enforces human-in-the-loop approval before executing allowlisted remediations.

---

## System Architecture

```mermaid
flowchart LR
    subgraph Producers["Telemetry Sources"]
        K6["k6 Load & Fault Simulator<br/>(HTTP / JSON)"]
    end

    subgraph GoGateway["Go Ingestion & Control Gateway (:8080)"]
        RL["Token-Bucket<br/>Rate Limiter"]
        API["Gin REST API<br/>(/telemetry, /incidents)"]
        PROM_GO["/metrics"]
    end

    subgraph Broker["Redpanda (Kafka-Compatible Broker)"]
        T_RAW[("telemetry.raw<br/>(3 Partitions)")]
        T_ANOM[("telemetry.anomalies")]
        T_DLQ[("telemetry.dlq")]
    end

    subgraph PythonWorker["Python AI & Remediation Worker (:8000)"]
        DET["Rolling Z-Score<br/>Anomaly Detector"]
        EMB["BGE-Small Embedder<br/>+ Runbook Retriever"]
        LLM["Ollama Ops Agent<br/>(qwen2.5:7b JSON)"]
        EXEC["Allowlisted Remediation<br/>Executor (SKIP LOCKED)"]
    end

    subgraph Storage["State, Vector & Observability"]
        PG[("PostgreSQL 16 + pgvector<br/>Incidents, Audit Logs, Runbooks")]
        PROM["Prometheus (:9090)"]
        GRAF["Grafana (:3000)"]
    end

    K6 -->|POST /api/v1/telemetry| RL --> API
    API -->|franz-go Snappy| T_RAW
    T_RAW --> DET
    DET -->|Malformed JSON| T_DLQ
    DET -->|Z-Score >= 3.0| EMB
    EMB <-->|Cosine Similarity| PG
    EMB --> LLM
    LLM -->|PENDING_APPROVAL| PG
    LLM --> T_ANOM
    API <-->|Approve / Reject + Audit Tx| PG
    EXEC <-->|Poll APPROVED| PG
    PROM -->|Scrape| PROM_GO
    PROM -->|Scrape| PythonWorker
    PROM --> GRAF
```

---

## Core Capabilities

- **High-Throughput Go Ingestion Gateway (`:8080`)**:
  - Built with `gin` and `franz-go`, applying per-service token-bucket rate limiting (`X-Service-Name` header or client IP fallback) before synchronously publishing Snappy-compressed events (`AllISRAcks`) to `telemetry.raw`.
  - Exposes transactional human-in-the-loop approval/rejection endpoints backed by PostgreSQL `SELECT ... FOR UPDATE` row locking and immutable audit logging.
- **Statistical Noise Filtering (`services/agent-python`)**:
  - Maintains a per-service sliding window (`WINDOW_SIZE=30`, 10-sample warmup, 20s cooldown) across `latency_ms`, `error_rate`, `memory_mb`, and `active_db_conn`.
  - Computes rolling Z-scores (`Z_THRESHOLD=3.0`) and excludes anomalous points from the baseline window so sustained spikes do not mask themselves.
  - Routes malformed payloads to `telemetry.dlq` and triaged incident notifications to `telemetry.anomalies`.
- **Semantic Runbook Retrieval (`pgvector` + `BAAI/bge-small-en-v1.5`)**:
  - Embeds operational runbooks into 384-dimensional normalized vectors in PostgreSQL (`runbooks.embedding`) and retrieves the closest runbook using cosine similarity (`<=>`).
- **Local LLM Triage with Safe Tool Allowlisting (`Ollama`)**:
  - Prompts `qwen2.5:7b` (JSON mode, `temperature=0.1`) with the anomaly summary, raw telemetry snapshot, and matched runbook to produce a root-cause hypothesis, confidence score, and proposed remediation action.
  - Strictly constrains `proposed_action` to a predefined allowlist (`recycle_db_pool`, `rolling_restart_service`, `enable_circuit_breaker`, `enable_cache_coalescing`, `escalate_to_oncall`), with deterministic fallback if the LLM is unavailable.
- **Safe Remediation Execution**:
  - Background worker polls every 2s using `SELECT ... FOR UPDATE SKIP LOCKED` for `APPROVED` incidents, executes the allowlisted control hook, and records `EXECUTED` or `FAILED` transitions in `incident_audit_logs`.
- **Pre-Provisioned Observability**:
  - Prometheus scrapes the Go gateway, Python worker, and Redpanda metrics every 5s, powering a pre-provisioned Grafana dashboard (`PulseGuard — Telemetry & Self-Healing Ops`).

---

## Repository Structure

```text
pulseguard/
├── docker-compose.yml                  # Redpanda, Redpanda Console, PostgreSQL+pgvector, Prometheus, Grafana
├── go.mod / go.sum                     # Go module (github.com/ashwinlukose/pulseguard/gateway-go)
├── internal/                           # Go gateway packages (config, kafka, metrics, middleware, models, store)
├── services/
│   ├── gateway-go/
│   │   └── cmd/api/main.go             # Go HTTP ingestion & incident control entrypoint
│   └── agent-python/
│       ├── requirements.txt            # Python dependencies
│       └── app/
│           ├── config.py               # Environment-driven worker settings
│           ├── consumer.py             # Kafka consumer loop, DLQ routing & Prometheus metrics
│           ├── detector.py             # Per-service rolling Z-score anomaly detector
│           ├── db.py                   # pgvector runbook search, incident & audit log repository
│           ├── agent.py                # Ollama JSON diagnosis agent & tool allowlist
│           └── executor.py             # Background SKIP LOCKED remediation executor
├── deploy/
│   ├── postgres/init.sql               # Schema, enums, audit log table & 4 seeded runbooks
│   ├── prometheus/prometheus.yml       # Scrape configs for Go, Python, and Redpanda
│   └── grafana/
│       ├── provisioning/               # Auto-provisioned Prometheus datasource & dashboard provider
│       └── dashboards/pulseguard-overview.json
└── loadtest/
    └── simulate_traffic.js             # k6 baseline + DB pool exhaustion fault-injection scenario
```

---

## Prerequisites

- **Docker & Docker Compose** (for Redpanda, PostgreSQL 16 + `pgvector`, Prometheus, and Grafana)
- **Go 1.22+** (module targets `go 1.27.5` in `go.mod`)
- **Python 3.11+**
- **Ollama** running locally with `qwen2.5:7b` pulled (optional; the agent falls back to deterministic runbook matching if Ollama is unreachable)
- **k6** (optional, for running the traffic & fault simulation in `loadtest/simulate_traffic.js`)

---

## Quick Start

### 1. Start Infrastructure Services

Launch Redpanda, Redpanda Console, PostgreSQL (`pgvector`), Prometheus, and Grafana:

```bash
docker compose up -d
```

Wait for `pulseguard-redpanda` and `pulseguard-postgres` to pass their health checks (`docker compose ps`). On first startup, `deploy/postgres/init.sql` automatically creates the schema and seeds 4 operational runbooks.

*(Optional)* Create the Kafka topics explicitly (e.g., 3 partitions for `telemetry.raw`) via Redpanda's `rpk` CLI:

```bash
docker exec -it pulseguard-redpanda rpk topic create telemetry.raw -p 3
docker exec -it pulseguard-redpanda rpk topic create telemetry.anomalies telemetry.dlq
```

### 2. Pull the Local LLM Model (Ollama)

```bash
ollama pull qwen2.5:7b
ollama serve
```

### 3. Run the Go Ingestion & Control Gateway

Run from the repository root where `go.mod` resides:

```bash
go run ./services/gateway-go/cmd/api
```

The gateway listens on `:8080` and exposes `/healthz`, `/metrics`, and `/api/v1/*`.

### 4. Run the Python AI & Remediation Worker

```bash
cd services/agent-python
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
PYTHONPATH=. python -m app.consumer
```

On first run, `sentence-transformers` downloads `BAAI/bge-small-en-v1.5` and populates the `embedding` column for all seeded runbooks in PostgreSQL. Metrics are exposed on `:8000/metrics`.

### 5. Simulate Traffic & Inject a Fault

Run the `k6` scenario (25s healthy baseline for `order-service`, followed by a 20s DB connection pool exhaustion spike):

```bash
k6 run loadtest/simulate_traffic.js
```

---

## Human-in-the-Loop Incident Workflow

### Incident State Machine

```text
DETECTED ──▶ PENDING_APPROVAL ──(POST /approve)──▶ APPROVED ──▶ EXECUTED | FAILED
                   │
                   └──(POST /reject)──▶ REJECTED
```

> Runbooks with `requires_human_approval = FALSE` (such as `rb-upstream-rate-limit` for `checkout-service`) transition directly to `APPROVED` for automatic execution.

### Seeded Runbooks & Allowlisted Tools

| Slug | Title | Service Pattern | Allowlisted Tool | Human Approval Required |
| :--- | :--- | :--- | :--- | :--- |
| `rb-db-pool-exhaustion` | PostgreSQL Connection Pool Exhaustion | `*` | `recycle_db_pool` | Yes |
| `rb-memory-leak-oom` | Container Memory Leak & OOMPreemption Risk | `*` | `rolling_restart_service` | Yes |
| `rb-upstream-rate-limit` | External Payment/Partner API 429 Surge | `checkout-service` | `enable_circuit_breaker` | No |
| `rb-redis-cache-stampede` | Redis Cache Miss Stampede & CPU Saturation | `*` | `enable_cache_coalescing` | Yes |

*(Unmatched or ambiguous anomalies fall back to `escalate_to_oncall`.)*

---

## API Reference

### Health & Metrics

- `GET /healthz` — Returns `{"status": "ok", "service": "pulseguard-gateway-go"}`
- `GET /metrics` — Prometheus metrics endpoint

### Ingest Telemetry

`POST /api/v1/telemetry`

Optional header: `X-Service-Name` (used as the token-bucket rate-limiter key; falls back to client IP).

```bash
curl -X POST http://localhost:8080/api/v1/telemetry \
  -H "Content-Type: application/json" \
  -H "X-Service-Name: order-service" \
  -d '{
    "service_name": "order-service",
    "environment": "prod",
    "latency_ms": 2850.5,
    "error_rate": 0.35,
    "cpu_percent": 86.2,
    "memory_mb": 720.0,
    "active_db_conn": 98,
    "log_level": "ERROR",
    "message": "pgxpool acquire timeout: remaining connection slots are reserved; HTTP 503"
  }'
```

Returns `202 Accepted` with `{"status": "accepted", "event_id": "<uuid>"}`, or `429 Too Many Requests` when rate-limited.

### List Incidents

`GET /api/v1/incidents?status=PENDING_APPROVAL`

```bash
curl "http://localhost:8080/api/v1/incidents?status=PENDING_APPROVAL"
```

### Approve or Reject an Incident

- `POST /api/v1/incidents/:id/approve`
- `POST /api/v1/incidents/:id/reject`

```bash
curl -X POST http://localhost:8080/api/v1/incidents/<INCIDENT_UUID>/approve \
  -H "Content-Type: application/json" \
  -d '{
    "operator": "ashwin",
    "notes": "Verified pgxpool saturation in Grafana; approved pool recycle."
  }'
```

---

## Configuration

### Go Gateway Environment Variables

| Variable | Default | Description |
| :--- | :--- | :--- |
| `PORT` | `8080` | HTTP listen port |
| `KAFKA_BROKERS` | `localhost:19092` | Comma-separated Kafka/Redpanda bootstrap brokers |
| `KAFKA_RAW_TOPIC` | `telemetry.raw` | Target topic for ingested telemetry |
| `DATABASE_URL` | `postgres://pulseguard:pulseguard_dev_password@localhost:5433/pulseguard?sslmode=disable` | PostgreSQL connection string |
| `RATE_LIMIT_RPS` | `500` | Token-bucket refill rate (requests/sec per source) |
| `RATE_LIMIT_BURST` | `1000` | Token-bucket burst capacity per source |

### Python Worker Environment Variables

| Variable | Default | Description |
| :--- | :--- | :--- |
| `KAFKA_BROKERS` | `localhost:19092` | Kafka/Redpanda bootstrap servers |
| `KAFKA_RAW_TOPIC` | `telemetry.raw` | Raw telemetry input topic |
| `KAFKA_ANOMALIES_TOPIC` | `telemetry.anomalies` | Triaged anomaly output topic |
| `KAFKA_DLQ_TOPIC` | `telemetry.dlq` | Dead-letter topic for malformed JSON payloads |
| `KAFKA_CONSUMER_GROUP` | `pulseguard-agent-workers` | Kafka consumer group ID |
| `DATABASE_URL` | `postgresql://pulseguard:pulseguard_dev_password@localhost:5433/pulseguard` | PostgreSQL connection string |
| `OLLAMA_URL` | `http://localhost:11434` | Local Ollama API base URL |
| `OLLAMA_MODEL` | `qwen2.5:7b` | Ollama model name for root-cause synthesis |
| `EMBEDDING_MODEL` | `BAAI/bge-small-en-v1.5` | SentenceTransformers model for runbook embeddings |
| `METRICS_PORT` | `8000` | Prometheus `/metrics` server port |
| `WINDOW_SIZE` | `30` | Sliding window length per service |
| `Z_THRESHOLD` | `3.0` | Minimum Z-score required to trigger an anomaly |

---

## Service Endpoints & Observability

| Service | URL | Credentials / Notes |
| :--- | :--- | :--- |
| Go Gateway API | `http://localhost:8080` | `/healthz`, `/metrics`, `/api/v1/*` |
| Python Worker Metrics | `http://localhost:8000/metrics` | Prometheus format |
| Redpanda Console | `http://localhost:8085` | Inspect topics, partitions, and messages |
| PostgreSQL (`pgvector`) | `localhost:5433` | DB: `pulseguard`, User: `pulseguard`, Pass: `pulseguard_dev_password` |
| Prometheus | `http://localhost:9090` | Scrapes Go, Python, and Redpanda (`9644`) every 5s |
| Grafana | `http://localhost:3000` | `admin` / `admin` — Dashboard: **PulseGuard — Telemetry & Self-Healing Ops** |

### Key Prometheus Metrics

- **Go Gateway**: `pulseguard_telemetry_ingested_total`, `pulseguard_kafka_publish_duration_seconds`, `pulseguard_ratelimit_dropped_total`, `pulseguard_incident_decisions_total`
- **Python Worker**: `pulseguard_worker_events_processed_total`, `pulseguard_anomalies_detected_total`, `pulseguard_agent_triage_duration_seconds`, `pulseguard_remediations_executed_total`
