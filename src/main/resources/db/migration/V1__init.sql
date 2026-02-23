CREATE TABLE IF NOT EXISTS processed_events (
    tenant_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (tenant_id, idempotency_key)
);

CREATE TABLE IF NOT EXISTS processing_attempts (
    id UUID PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    event_key TEXT NOT NULL,
    type TEXT NOT NULL,
    subject TEXT NOT NULL,
    attempt_no INT NOT NULL,
    status TEXT NOT NULL,
    reason_code TEXT,
    error_message TEXT,
    duration_ms INT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_processing_attempts_event_key_created_at
    ON processing_attempts (event_key, created_at);

CREATE TABLE IF NOT EXISTS dlq_events (
    id UUID PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    event_key TEXT NOT NULL,
    type TEXT NOT NULL,
    subject TEXT NOT NULL,
    payload JSONB NOT NULL,
    reason_code TEXT NOT NULL,
    error_message TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_dlq_events_created_at
    ON dlq_events (created_at DESC);
