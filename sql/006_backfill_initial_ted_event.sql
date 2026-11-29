
INSERT INTO ingestion.outbox_events (
    event_id,
    event_type,
    aggregate_id,
    topic,
    event_key,
    payload,
    status
)
SELECT
    e.event_id,
    'bronze.video_batch.published.v1',
    b.batch_id,
    'youtube.bronze.video-batches.v1',
    b.channel_id,
    jsonb_build_object(
        'event_id', e.event_id::text,
        'event_type', 'bronze.video_batch.published.v1',
        'schema_version', 1,
        'batch_id', b.batch_id,
        'channel_id', b.channel_id,
        'operation', b.operation,
        'storage_backend', b.storage_backend,
        'storage_key', b.storage_key,
        'record_count', b.record_count,
        'checksum_sha256', b.checksum_sha256,
        'occurred_at', b.created_at
    ),
    'PENDING'
FROM ingestion.bronze_batches AS b
CROSS JOIN LATERAL (
    SELECT gen_random_uuid() AS event_id
    WHERE b.batch_id IS NOT NULL
) AS e
WHERE b.batch_id =
    '3d60a50ed8721d821b51db9039f2ca23995b65c3efb97d9e559871233cb3a2c8'
ON CONFLICT (aggregate_id, event_type)
DO NOTHING;
