CREATE TABLE IF NOT EXISTS connectors (
    connector_key TEXT PRIMARY KEY,
    kind TEXT NOT NULL CHECK (kind IN ('REST_POLL', 'EVENT_STREAM')),
    enabled BOOLEAN NOT NULL DEFAULT TRUE,
    config JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS sync_runs (
    id UUID PRIMARY KEY,
    connector_key TEXT NOT NULL REFERENCES connectors(connector_key),
    scope TEXT NOT NULL,
    status TEXT NOT NULL CHECK (status IN (
        'REQUESTED', 'CLAIMED', 'RUNNING', 'COMMITTING', 'SUCCEEDED',
        'FAILED_RETRYABLE', 'FAILED_PERMANENT', 'RECOVERABLE', 'CANCELLED'
    )),
    cursor_before JSONB,
    cursor_after JSONB,
    pages_processed INTEGER NOT NULL DEFAULT 0 CHECK (pages_processed >= 0),
    lease_owner TEXT,
    lease_until TIMESTAMPTZ,
    failure_code TEXT,
    failure_message TEXT,
    requested_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    started_at TIMESTAMPTZ,
    completed_at TIMESTAMPTZ
);
CREATE INDEX IF NOT EXISTS ix_sync_runs_claim ON sync_runs(status, requested_at);
CREATE INDEX IF NOT EXISTS ix_sync_runs_lease ON sync_runs(lease_until) WHERE lease_until IS NOT NULL;

CREATE TABLE IF NOT EXISTS sync_cursors (
    connector_key TEXT NOT NULL REFERENCES connectors(connector_key),
    scope TEXT NOT NULL,
    cursor JSONB,
    version BIGINT NOT NULL DEFAULT 0 CHECK (version >= 0),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (connector_key, scope)
);

CREATE TABLE IF NOT EXISTS webhook_receipts (
    id UUID PRIMARY KEY,
    provider TEXT NOT NULL,
    delivery_id TEXT NOT NULL,
    payload_sha256 TEXT NOT NULL,
    raw_payload JSONB NOT NULL,
    safe_headers JSONB NOT NULL DEFAULT '{}'::jsonb,
    signature_valid BOOLEAN NOT NULL,
    status TEXT NOT NULL CHECK (status IN (
        'ACCEPTED', 'DUPLICATE', 'PROCESSED', 'REJECTED_SIGNATURE', 'REJECTED_VALIDATION'
    )),
    received_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (provider, delivery_id)
);

CREATE TABLE IF NOT EXISTS ingestion_jobs (
    id UUID PRIMARY KEY,
    idempotency_key TEXT NOT NULL UNIQUE,
    provider TEXT NOT NULL,
    source_kind TEXT NOT NULL CHECK (source_kind IN ('WEBHOOK', 'REST_POLL', 'EVENT_STREAM')),
    receipt_id UUID REFERENCES webhook_receipts(id),
    raw_payload JSONB NOT NULL,
    status TEXT NOT NULL CHECK (status IN (
        'RECEIVED', 'CLAIMED', 'PROCESSING', 'RETRY_WAIT', 'SUCCEEDED', 'DLQED', 'CANCELLED'
    )),
    attempts INTEGER NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    max_attempts INTEGER NOT NULL CHECK (max_attempts > 0),
    available_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    lease_owner TEXT,
    lease_until TIMESTAMPTZ,
    failure_code TEXT,
    last_error TEXT,
    replay_of UUID REFERENCES ingestion_jobs(id),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    completed_at TIMESTAMPTZ,
    CHECK ((status IN ('CLAIMED', 'PROCESSING')) = (lease_owner IS NOT NULL AND lease_until IS NOT NULL))
);
CREATE INDEX IF NOT EXISTS ix_ingestion_jobs_claim ON ingestion_jobs(status, available_at, created_at);
CREATE INDEX IF NOT EXISTS ix_ingestion_jobs_lease ON ingestion_jobs(lease_until) WHERE lease_until IS NOT NULL;
CREATE INDEX IF NOT EXISTS ix_ingestion_jobs_provider ON ingestion_jobs(provider, created_at DESC);

CREATE TABLE IF NOT EXISTS ingested_events (
    id UUID PRIMARY KEY,
    job_id UUID REFERENCES ingestion_jobs(id),
    provider TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    source_event_id TEXT,
    event_type TEXT NOT NULL,
    entity_type TEXT NOT NULL,
    entity_id TEXT NOT NULL,
    source_updated_at TIMESTAMPTZ,
    payload JSONB NOT NULL,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (provider, idempotency_key)
);
CREATE INDEX IF NOT EXISTS ix_ingested_events_entity ON ingested_events(provider, entity_type, entity_id, ingested_at DESC);

CREATE TABLE IF NOT EXISTS unified_entities (
    provider TEXT NOT NULL,
    entity_type TEXT NOT NULL,
    entity_id TEXT NOT NULL,
    payload JSONB NOT NULL,
    source_updated_at TIMESTAMPTZ,
    last_event_id UUID NOT NULL REFERENCES ingested_events(id),
    version BIGINT NOT NULL DEFAULT 1 CHECK (version > 0),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (provider, entity_type, entity_id)
);

CREATE TABLE IF NOT EXISTS dead_letter_items (
    id UUID PRIMARY KEY,
    job_id UUID NOT NULL UNIQUE REFERENCES ingestion_jobs(id),
    failure_code TEXT NOT NULL,
    failure_reason TEXT NOT NULL,
    attempt_count INTEGER NOT NULL CHECK (attempt_count >= 0),
    raw_payload JSONB NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('OPEN', 'REPLAY_REQUESTED', 'REPLAYING', 'RESOLVED')),
    replay_job_id UUID REFERENCES ingestion_jobs(id),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    resolved_at TIMESTAMPTZ
);
CREATE INDEX IF NOT EXISTS ix_dlq_open ON dead_letter_items(status, created_at) WHERE status <> 'RESOLVED';

CREATE TABLE IF NOT EXISTS outbox_events (
    id UUID PRIMARY KEY,
    topic TEXT NOT NULL,
    dedupe_key TEXT NOT NULL UNIQUE,
    payload JSONB NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('PENDING', 'CLAIMED', 'DELIVERED', 'FAILED')),
    attempts INTEGER NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    available_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    lease_owner TEXT,
    lease_until TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    delivered_at TIMESTAMPTZ
);
CREATE INDEX IF NOT EXISTS ix_outbox_claim ON outbox_events(status, available_at, created_at);

CREATE TABLE IF NOT EXISTS connector_health (
    connector_key TEXT PRIMARY KEY REFERENCES connectors(connector_key),
    breaker_state TEXT NOT NULL DEFAULT 'CLOSED' CHECK (breaker_state IN ('CLOSED', 'OPEN', 'HALF_OPEN')),
    consecutive_failures INTEGER NOT NULL DEFAULT 0 CHECK (consecutive_failures >= 0),
    opened_until TIMESTAMPTZ,
    last_success_at TIMESTAMPTZ,
    last_failure_at TIMESTAMPTZ,
    last_failure_code TEXT,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS postgres_rate_buckets (
    bucket_key TEXT PRIMARY KEY,
    tokens DOUBLE PRECISION NOT NULL CHECK (tokens >= 0),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    blocked_until TIMESTAMPTZ
);
