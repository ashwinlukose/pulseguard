-- Enable pgvector extension
CREATE EXTENSION IF NOT EXISTS vector;
CREATE EXTENSION IF NOT EXISTS "uuid-ossp";

-- Enum types for deterministic incident state machine
CREATE TYPE incident_status AS ENUM (
    'DETECTED',
    'ANALYZING',
    'PENDING_APPROVAL',
    'APPROVED',
    'REJECTED',
    'EXECUTED',
    'FAILED'
);

CREATE TYPE severity_level AS ENUM (
    'LOW',
    'MEDIUM',
    'HIGH',
    'CRITICAL'
);

-- 1. Incidents table (core state machine)
CREATE TABLE incidents (
    id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    service_name VARCHAR(100) NOT NULL,
    anomaly_type VARCHAR(100) NOT NULL,
    severity severity_level NOT NULL DEFAULT 'MEDIUM',
    status incident_status NOT NULL DEFAULT 'DETECTED',
    metric_snapshot JSONB NOT NULL,
    z_score DOUBLE PRECISION,
    root_cause_hypothesis TEXT,
    proposed_action VARCHAR(100),
    action_parameters JSONB,
    matched_runbook_id UUID,
    confidence_score DOUBLE PRECISION,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_incidents_status ON incidents(status);
CREATE INDEX idx_incidents_service ON incidents(service_name);
CREATE INDEX idx_incidents_created_at ON incidents(created_at DESC);

-- 2. Immutable Audit Log (tracks every state transition & human approval)
CREATE TABLE incident_audit_logs (
    id BIGSERIAL PRIMARY KEY,
    incident_id UUID NOT NULL REFERENCES incidents(id) ON DELETE CASCADE,
    previous_status incident_status,
    new_status incident_status NOT NULL,
    actor VARCHAR(100) NOT NULL, -- e.g., 'anomaly-detector', 'ollama-agent', 'operator:ashwin'
    notes TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_audit_incident_id ON incident_audit_logs(incident_id);

-- 3. Operational Runbooks with pgvector embeddings (384-dim for MiniLM/BGE-small)
CREATE TABLE runbooks (
    id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    slug VARCHAR(100) UNIQUE NOT NULL,
    title VARCHAR(200) NOT NULL,
    service_pattern VARCHAR(100) NOT NULL,
    symptoms TEXT NOT NULL,
    remediation_steps TEXT NOT NULL,
    allowed_tool VARCHAR(100) NOT NULL,
    requires_human_approval BOOLEAN NOT NULL DEFAULT TRUE,
    embedding vector(384),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Seed production-style operational runbooks
INSERT INTO runbooks (slug, title, service_pattern, symptoms, remediation_steps, allowed_tool, requires_human_approval)
VALUES
(
    'rb-db-pool-exhaustion',
    'PostgreSQL Connection Pool Exhaustion',
    '*',
    'High p95 HTTP latency (>1500ms), spike in 503/504 errors, active DB connections near max_connections, Hikari/pgx pool acquire timeout errors.',
    '1. Identify idle-in-transaction connections older than 60s. 2. Terminate leaked idle transactions. 3. Temporarily scale read-replica connection pool cap by 20%.',
    'recycle_db_pool',
    TRUE
),
(
    'rb-memory-leak-oom',
    'Container Memory Leak & OOMPreemption Risk',
    '*',
    'Monotonic heap/RSS memory growth exceeding 85% container limit over 10 minutes without corresponding RPS increase, elevated GC pause times.',
    '1. Capture heap profile snapshot to object storage. 2. Perform graceful rolling restart of affected pod/container instances one at a time.',
    'rolling_restart_service',
    TRUE
),
(
    'rb-upstream-rate-limit',
    'External Payment/Partner API 429 Surge',
    'checkout-service',
    'Sudden burst of HTTP 429 Too Many Requests from external gateway, queue depth rising, circuit breaker state oscillating.',
    '1. Engage exponential backoff jitter mode. 2. Enable non-critical request shedding for retryable webhooks for 5 minutes.',
    'enable_circuit_breaker',
    FALSE
),
(
    'rb-redis-cache-stampede',
    'Redis Cache Miss Stampede & CPU Saturation',
    '*',
    'Cache hit ratio drops below 40%, Redis CPU > 85%, sudden spike in identical database SELECT queries.',
    '1. Enable probabilistic early expiration (PER) lock on hot keys. 2. Warm top 100 keys from read replica.',
    'enable_cache_coalescing',
    TRUE
);