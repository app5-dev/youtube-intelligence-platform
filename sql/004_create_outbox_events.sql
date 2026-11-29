
BEGIN;

CREATE TABLE IF NOT EXISTS ingestion.outbox_events (
    event_id UUID PRIMARY KEY,

    event_type VARCHAR(100) NOT NULL,

    aggregate_id TEXT NOT NULL,

    topic VARCHAR(255) NOT NULL,

    event_key TEXT NOT NULL,

    payload JSONB NOT NULL,

    status VARCHAR(20) NOT NULL DEFAULT 'PENDING'
        CHECK (
            status IN (
                'PENDING',
                'PROCESSING',
                'PUBLISHED'
            )
        ),

    attempts INTEGER NOT NULL DEFAULT 0
        CHECK (attempts >= 0),

    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    published_at TIMESTAMPTZ,

    last_error TEXT,

    CONSTRAINT unique_outbox_aggregate_event
        UNIQUE (aggregate_id, event_type)
);

CREATE INDEX IF NOT EXISTS idx_outbox_pending
ON ingestion.outbox_events (
    created_at,
    event_id
)
WHERE status = 'PENDING';

COMMIT;
