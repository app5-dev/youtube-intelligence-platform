
from datetime import datetime, timezone
from uuid import uuid4

from psycopg.types.json import Jsonb

from src.youtube_intelligence_platform.database.connection import (
    get_db_connection,
)
from src.youtube_intelligence_platform.storage.idempotency import (
    generate_batch_id,
)


class PostgresIngestionCompletion:
    def complete(self, channel_id, video_ids, bronze_path):
        """
        Atomically:
        1. Register successfully ingested videos.
        2. Mark their pending tasks as COMPLETED.
        """

        if not isinstance(channel_id, str) or not channel_id:
            raise ValueError("Invalid channel ID")

        if not isinstance(bronze_path, str) or not bronze_path:
            raise ValueError("Bronze path is required")

        if any(
            not isinstance(video_id, str) or not video_id
            for video_id in video_ids
        ):
            raise ValueError("Invalid video ID")

        unique_ids = list(dict.fromkeys(video_ids))

        if not unique_ids:
            return 0

        with get_db_connection() as conn:
            with conn.cursor() as cursor:

                # 1. Lock tasks and verify they are pending.
                cursor.execute(
                    """
                    SELECT video_id, status
                    FROM ingestion.ingestion_tasks
                    WHERE channel_id = %s
                      AND video_id = ANY(%s)
                      AND operation = 'video_initial'
                      AND scope_key = 'initial'
                    FOR UPDATE
                    """,
                    (channel_id, unique_ids),
                )

                tasks = dict(cursor.fetchall())

                if (
                    len(tasks) != len(unique_ids)
                    or any(
                        status != "PENDING"
                        for status in tasks.values()
                    )
                ):
                    raise ValueError(
                        "All videos must have PENDING tasks"
                    )

                # 2. Insert ingestion records.
                for video_id in unique_ids:
                    cursor.execute(
                        """
                        INSERT INTO ingestion.ingested_videos (
                            channel_id,
                            video_id,
                            bronze_path
                        )
                        VALUES (%s, %s, %s)
                        ON CONFLICT (channel_id, video_id)
                        DO NOTHING
                        """,
                        (channel_id, video_id, bronze_path),
                    )

                    # Detect conflicting Bronze locations.
                    cursor.execute(
                        """
                        SELECT bronze_path
                        FROM ingestion.ingested_videos
                        WHERE channel_id = %s
                          AND video_id = %s
                        """,
                        (channel_id, video_id),
                    )

                    stored_path = cursor.fetchone()[0]

                    if stored_path != bronze_path:
                        raise ValueError(
                            f"Bronze path mismatch for {video_id}"
                        )

                # 3. Complete tasks in the SAME transaction.
                cursor.execute(
                    """
                    UPDATE ingestion.ingestion_tasks
                    SET status = 'COMPLETED',
                        completed_at = NOW(),
                        updated_at = NOW()
                    WHERE channel_id = %s
                      AND video_id = ANY(%s)
                      AND operation = 'video_initial'
                      AND scope_key = 'initial'
                      AND status = 'PENDING'
                    """,
                    (channel_id, unique_ids),
                )

                completed = cursor.rowcount

                if completed != len(unique_ids):
                    raise RuntimeError(
                        "Not all tasks were completed"
                    )
                
                


        # Exiting the connection context commits
        # only if no exception occurred.
        return completed


    def complete_hdfs_batch(self, channel_id, video_ids, batch):
        """
        Atomically:
        1. Validate and lock PENDING tasks.
        2. Insert or validate the HDFS Bronze batch.
        3. Register videos with batch_id.
        4. Mark tasks as COMPLETED.
        """
        import re

        if not isinstance(channel_id, str) or not channel_id:
            raise ValueError("Invalid channel ID")

        if (
            not isinstance(video_ids, list)
            or not video_ids
            or any(
                not isinstance(video_id, str) or not video_id
                for video_id in video_ids
            )
        ):
            raise ValueError("Invalid video IDs")

        if len(video_ids) != len(set(video_ids)):
            raise ValueError("Duplicate video IDs")

        # Validate the deterministic batch identity.
        expected_batch_id = generate_batch_id(
            channel_id=channel_id,
            video_ids=video_ids,
            operation="video_initial",
        )

        if batch.batch_id != expected_batch_id:
            raise ValueError("Batch ID mismatch")

        expected_storage_key = (
            f"videos/initial/"
            f"channel_id={channel_id}/"
            f"batch_{expected_batch_id}.json"
        )

        if batch.storage_key != expected_storage_key:
            raise ValueError("HDFS storage key mismatch")

        if batch.storage_backend != "hdfs":
            raise ValueError("Expected HDFS storage")

        if batch.record_count != len(video_ids):
            raise ValueError("Record count mismatch")

        if not isinstance(batch.checksum_sha256, str) or not re.fullmatch(
            r"[0-9a-f]{64}", batch.checksum_sha256
        ):
            raise ValueError("Invalid SHA-256 checksum")

        with get_db_connection() as conn:
            with conn.cursor() as cursor:

                # 1. Lock and validate the pending tasks.
                cursor.execute(
                    """
                    SELECT video_id, status
                    FROM ingestion.ingestion_tasks
                    WHERE channel_id = %s
                      AND video_id = ANY(%s)
                      AND operation = 'video_initial'
                      AND scope_key = 'initial'
                    FOR UPDATE
                    """,
                    (channel_id, video_ids),
                )

                tasks = dict(cursor.fetchall())

                if (
                    len(tasks) != len(video_ids)
                    or any(
                        status != "PENDING"
                        for status in tasks.values()
                    )
                ):
                    raise ValueError(
                        "All videos must have PENDING tasks"
                    )

                # 2. Register the HDFS Bronze batch.
                cursor.execute(
                    """
                    INSERT INTO ingestion.bronze_batches (
                        batch_id,
                        channel_id,
                        operation,
                        storage_backend,
                        storage_key,
                        record_count,
                        checksum_sha256
                    )
                    VALUES (
                        %s, %s, 'video_initial',
                        %s, %s, %s, %s
                    )
                    ON CONFLICT (batch_id) DO NOTHING
                    """,
                    (
                        batch.batch_id,
                        channel_id,
                        batch.storage_backend,
                        batch.storage_key,
                        batch.record_count,
                        batch.checksum_sha256,
                    ),
                )

                # Validate existing catalog metadata on retry.
                cursor.execute(
                    """
                    SELECT
                        channel_id,
                        operation,
                        storage_backend,
                        storage_key,
                        record_count,
                        checksum_sha256
                    FROM ingestion.bronze_batches
                    WHERE batch_id = %s
                    FOR UPDATE
                    """,
                    (batch.batch_id,),
                )

                stored = cursor.fetchone()

                expected = (
                    channel_id,
                    "video_initial",
                    batch.storage_backend,
                    batch.storage_key,
                    batch.record_count,
                    batch.checksum_sha256,
                )

                if stored is None or tuple(stored) != expected:
                    raise ValueError(
                        "Existing batch metadata mismatch"
                    )

                # 3. Register the videos with batch references.
                for video_id in video_ids:
                    cursor.execute(
                        """
                        INSERT INTO ingestion.ingested_videos (
                            channel_id,
                            video_id,
                            batch_id,
                            bronze_path
                        )
                        VALUES (%s, %s, %s, NULL)
                        ON CONFLICT (channel_id, video_id)
                        DO NOTHING
                        """,
                        (
                            channel_id,
                            video_id,
                            batch.batch_id,
                        ),
                    )

                    cursor.execute(
                        """
                        SELECT batch_id, bronze_path
                        FROM ingestion.ingested_videos
                        WHERE channel_id = %s
                          AND video_id = %s
                        """,
                        (channel_id, video_id),
                    )

                    stored_batch_id, stored_path = cursor.fetchone()

                    if (
                        stored_batch_id != batch.batch_id
                        or stored_path is not None
                    ):
                        raise ValueError(
                            f"Conflicting Bronze reference: {video_id}"
                        )

                # 4. Complete the pending tasks.
                cursor.execute(
                    """
                    UPDATE ingestion.ingestion_tasks
                    SET status = 'COMPLETED',
                        completed_at = NOW(),
                        updated_at = NOW()
                    WHERE channel_id = %s
                      AND video_id = ANY(%s)
                      AND operation = 'video_initial'
                      AND scope_key = 'initial'
                      AND status = 'PENDING'
                    """,
                    (channel_id, video_ids),
                )

                completed = cursor.rowcount

                if completed != len(video_ids):
                    raise RuntimeError(
                        "Not all tasks were completed"
                    )

                # 5. Register an event in the transactional outbox.
                event_id = uuid4()
                event_type = "bronze.video_batch.published.v1"
                topic = "youtube.bronze.video-batches.v1"

                payload = {
                    "event_id": str(event_id),
                    "event_type": event_type,
                    "schema_version": 1,
                    "batch_id": batch.batch_id,
                    "channel_id": channel_id,
                    "operation": "video_initial",
                    "storage_backend": batch.storage_backend,
                    "storage_key": batch.storage_key,
                    "record_count": batch.record_count,
                    "checksum_sha256": batch.checksum_sha256,
                    "occurred_at": datetime.now(
                        timezone.utc
                    ).isoformat(),
                }

                cursor.execute(
                    """
                    INSERT INTO ingestion.outbox_events (
                        event_id,
                        event_type,
                        aggregate_id,
                        topic,
                        event_key,
                        payload,
                        status
                    )
                    VALUES (
                        %s, %s, %s, %s, %s, %s, 'PENDING'
                    )
                    ON CONFLICT (aggregate_id, event_type)
                    DO NOTHING
                    """,
                    (
                        event_id,
                        event_type,
                        batch.batch_id,
                        topic,
                        channel_id,
                        Jsonb(payload),
                    ),
                )

                # Validate any existing event for this batch.
                cursor.execute(
                    """
                    SELECT topic, event_key, payload
                    FROM ingestion.outbox_events
                    WHERE aggregate_id = %s
                      AND event_type = %s
                    """,
                    (batch.batch_id, event_type),
                )

                stored_event = cursor.fetchone()

                if stored_event is None:
                    raise RuntimeError(
                        "Outbox event registration failed"
                    )

                stored_topic, stored_key, stored_payload = (
                    stored_event
                )

                fields = (
                    "event_type",
                    "schema_version",
                    "batch_id",
                    "channel_id",
                    "operation",
                    "storage_backend",
                    "storage_key",
                    "record_count",
                    "checksum_sha256",
                )

                if (
                    stored_topic != topic
                    or stored_key != channel_id
                    or any(
                        stored_payload.get(field)
                        != payload[field]
                        for field in fields
                    )
                ):
                    raise ValueError(
                        "Existing outbox event metadata mismatch"
                    )

        return completed
    
