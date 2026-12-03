
-- ============================================================
-- Migration 007: Silver Batch Processing Registry
--
-- Purpose:
--   Track durable Kafka-to-Iceberg batch processing state.
--
-- Responsibilities:
--   - Identify each batch independently from Kafka offsets.
--   - Store Kafka event and partition/offset provenance.
--   - Track processing attempts and errors.
--   - Prepare for worker leases and crash recovery.
--
-- Safety:
--   - Creates a new table and indexes only.
--   - Does not modify existing ingestion tables.
--   - Does not change Kafka offsets.
--   - Does not modify Bronze or Iceberg data.
-- ============================================================

BEGIN;

-- STEP 1: Create a dedicated processing registry.
-- batch_id is the logical idempotency key.
CREATE TABLE IF NOT EXISTS ingestion.silver_batch_processing (
    batch_id TEXT PRIMARY KEY,

    -- Source event and its Kafka provenance.
    event_id UUID NOT NULL UNIQUE,
    channel_id TEXT NOT NULL,
    storage_key TEXT NOT NULL,
    checksum_sha256 TEXT NOT NULL,
    topic TEXT NOT NULL,
    kafka_partition INTEGER NOT NULL
        CHECK (kafka_partition >= 0),
    kafka_offset BIGINT NOT NULL
        CHECK (kafka_offset >= 0),

    -- Business processing lifecycle.
    status TEXT NOT NULL DEFAULT 'PENDING'
        CHECK (
            status IN (
                'PENDING',
                'PROCESSING',
                'COMPLETED',
                'FAILED'
            )
        ),

    -- Retry and lease metadata.
    attempt_count INTEGER NOT NULL DEFAULT 0
        CHECK (attempt_count >= 0),
    claim_token UUID,
    claimed_at TIMESTAMPTZ,
    lease_expires_at TIMESTAMPTZ,

    -- Audit and diagnostic metadata.
    last_error TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    completed_at TIMESTAMPTZ,

    -- An event's original Kafka coordinates should
    -- reference only one registered processing batch.
    CONSTRAINT silver_batch_kafka_position_unique
        UNIQUE (topic, kafka_partition, kafka_offset),

    -- Completed records require a completion timestamp.
    CONSTRAINT silver_batch_completion_consistency
        CHECK (
            status <> 'COMPLETED'
            OR completed_at IS NOT NULL
        ),

    -- A batch that is actively processing must have
    -- a claim token and a lease expiration timestamp.
    CONSTRAINT silver_batch_processing_lease_consistency
        CHECK (
            status <> 'PROCESSING'
            OR (
                claim_token IS NOT NULL
                AND claimed_at IS NOT NULL
                AND lease_expires_at IS NOT NULL
            )
        )
);

-- STEP 2: Speed up searches for pending and failed work.
CREATE INDEX IF NOT EXISTS idx_silver_batch_status
ON ingestion.silver_batch_processing (
    status,
    updated_at
);

-- STEP 3: Support recovery of expired worker leases.
CREATE INDEX IF NOT EXISTS idx_silver_batch_lease
ON ingestion.silver_batch_processing (
    lease_expires_at
)
WHERE status = 'PROCESSING';

-- STEP 4: Support batch auditing by YouTube channel.
CREATE INDEX IF NOT EXISTS idx_silver_batch_channel
ON ingestion.silver_batch_processing (
    channel_id,
    created_at DESC
);

COMMIT;
