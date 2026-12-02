
-- ============================================================
-- Test: Silver Processing Registry
--
-- Purpose:
--   Verify that PostgreSQL correctly initializes a batch
--   in PENDING status and prevents duplicate batch IDs.
--
-- Safety:
--   This test runs inside a transaction.
--   All changes are discarded with ROLLBACK.
-- ============================================================

BEGIN;

-- STEP 1: Register a synthetic processing batch.
INSERT INTO ingestion.silver_batch_processing (
    batch_id,
    event_id,
    channel_id,
    storage_key,
    checksum_sha256,
    topic,
    kafka_partition,
    kafka_offset
)
VALUES (
    'test_registry_batch_001',
    '00000000-0000-4000-8000-000000000101',
    'TEST_CHANNEL',
    'videos/initial/channel_id=TEST_CHANNEL/test.json',
    repeat('a', 64),
    'youtube.bronze.video-batches.v1',
    0,
    999999999
);

-- STEP 2: Verify the default processing state.
DO $$
DECLARE
    current_status TEXT;
    attempts INTEGER;
BEGIN
    SELECT status, attempt_count
    INTO current_status, attempts
    FROM ingestion.silver_batch_processing
    WHERE batch_id = 'test_registry_batch_001';

    IF current_status IS DISTINCT FROM 'PENDING'
       OR attempts IS DISTINCT FROM 0 THEN
        RAISE EXCEPTION 'Invalid initial processing state';
    END IF;

    RAISE NOTICE 'Initial state: PASSED';
END
$$;

-- STEP 3: Verify that duplicate batch IDs are rejected.
DO $$
BEGIN
    INSERT INTO ingestion.silver_batch_processing (
        batch_id,
        event_id,
        channel_id,
        storage_key,
        checksum_sha256,
        topic,
        kafka_partition,
        kafka_offset
    )
    VALUES (
        'test_registry_batch_001',
        '00000000-0000-4000-8000-000000000102',
        'TEST_CHANNEL',
        'videos/initial/channel_id=TEST_CHANNEL/other.json',
        repeat('b', 64),
        'youtube.bronze.video-batches.v1',
        0,
        999999998
    );

    RAISE EXCEPTION 'Duplicate batch was accepted';

EXCEPTION
    WHEN unique_violation THEN
        RAISE NOTICE 'Duplicate protection: PASSED';
END
$$;

-- STEP 4: Inspect the synthetic test record.
SELECT batch_id, status, attempt_count
FROM ingestion.silver_batch_processing
WHERE batch_id = 'test_registry_batch_001';

-- STEP 5: Undo every change made by this test.
ROLLBACK;
