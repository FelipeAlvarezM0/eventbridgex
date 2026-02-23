ALTER TABLE processed_events
    ADD COLUMN IF NOT EXISTS status TEXT;

ALTER TABLE processed_events
    ADD COLUMN IF NOT EXISTS created_at TIMESTAMPTZ NOT NULL DEFAULT NOW();

ALTER TABLE processed_events
    ADD COLUMN IF NOT EXISTS updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW();

ALTER TABLE processed_events
    ADD COLUMN IF NOT EXISTS last_error TEXT;

UPDATE processed_events
SET status = 'SUCCEEDED'
WHERE status IS NULL;

ALTER TABLE processed_events
    ALTER COLUMN status SET NOT NULL;

ALTER TABLE processed_events
    ALTER COLUMN processed_at DROP NOT NULL;

ALTER TABLE processed_events
    ALTER COLUMN processed_at DROP DEFAULT;

CREATE INDEX IF NOT EXISTS idx_processed_events_status_updated_at
    ON processed_events (status, updated_at);

ALTER TABLE dlq_events
    ADD COLUMN IF NOT EXISTS headers_json JSONB NOT NULL DEFAULT '{}'::jsonb;

ALTER TABLE dlq_events
    ADD COLUMN IF NOT EXISTS source_topic TEXT NOT NULL DEFAULT 'unknown';

ALTER TABLE dlq_events
    ADD COLUMN IF NOT EXISTS attempt_no INT NOT NULL DEFAULT 1;

ALTER TABLE dlq_events
    ADD COLUMN IF NOT EXISTS stack_trace TEXT;
