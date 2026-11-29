
BEGIN;

ALTER TABLE ingestion.outbox_events
    ADD COLUMN IF NOT EXISTS claim_token UUID,
    ADD COLUMN IF NOT EXISTS claimed_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS next_attempt_at TIMESTAMPTZ
        NOT NULL DEFAULT NOW();

CREATE INDEX IF NOT EXISTS idx_outbox_claimable
ON ingestion.outbox_events (
    next_attempt_at,
    created_at
)
WHERE status = 'PENDING';

CREATE INDEX IF NOT EXISTS idx_outbox_processing_lease
ON ingestion.outbox_events (claimed_at)
WHERE status = 'PROCESSING';

COMMIT;
