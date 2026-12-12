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
