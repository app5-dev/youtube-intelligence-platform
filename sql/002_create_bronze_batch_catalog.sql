
BEGIN;

-- =====================================================
-- 1. Bronze batch catalog
-- =====================================================

CREATE TABLE IF NOT EXISTS ingestion.bronze_batches (
    batch_id TEXT PRIMARY KEY,

    channel_id TEXT NOT NULL
        REFERENCES ingestion.channels(channel_id),

    operation TEXT NOT NULL,

    storage_backend TEXT NOT NULL DEFAULT 'hdfs',

    storage_key TEXT NOT NULL,

    record_count INTEGER NOT NULL
        CHECK (record_count > 0),

    checksum_sha256 CHAR(64) NOT NULL,

    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    CONSTRAINT bronze_batches_storage_backend_check
        CHECK (storage_backend IN ('hdfs', 'local')),

    CONSTRAINT bronze_batches_storage_key_unique
        UNIQUE (storage_backend, storage_key)
);

-- =====================================================
-- 2. Allow new video records to reference a batch
-- =====================================================

ALTER TABLE ingestion.ingested_videos
ADD COLUMN IF NOT EXISTS batch_id TEXT;

-- Legacy records use bronze_path.
-- New records will use batch_id.

ALTER TABLE ingestion.ingested_videos
ALTER COLUMN bronze_path DROP NOT NULL;

-- =====================================================
-- 3. Foreign key to Bronze batch catalog
-- =====================================================

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM pg_constraint
        WHERE conname = 'ingested_videos_batch_id_fkey'
          AND conrelid = 'ingestion.ingested_videos'::regclass
    ) THEN
        ALTER TABLE ingestion.ingested_videos
        ADD CONSTRAINT ingested_videos_batch_id_fkey
        FOREIGN KEY (batch_id)
        REFERENCES ingestion.bronze_batches(batch_id);
    END IF;
END
$$;

-- =====================================================
-- 4. Index for looking up videos by batch
-- =====================================================

CREATE INDEX IF NOT EXISTS
    idx_ingested_videos_batch_id
ON ingestion.ingested_videos(batch_id);

COMMIT;
