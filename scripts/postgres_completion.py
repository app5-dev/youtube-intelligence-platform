
    def complete_hdfs_batch(
        self,
        channel_id,
        video_ids,
        batch,
    ):
        """
        Atomically:
        1. Validate and lock PENDING video tasks.
        2. Register or validate the HDFS Bronze batch.
        3. Register videos using batch_id.
        4. Mark the tasks COMPLETED.

        HDFS persistence must succeed before calling this method.
        """
        import re

        if not isinstance(channel_id, str) or not channel_id:
            raise ValueError("Invalid channel ID")

        if (
            not isinstance(video_ids, list)
            or not video_ids
            or any(
                not isinstance(v, str) or not v
                for v in video_ids
            )
        ):
            raise ValueError("Invalid video IDs")

        if len(video_ids) != len(set(video_ids)):
            raise ValueError("Duplicate video IDs")

        if batch.storage_backend != "hdfs":
            raise ValueError("Expected an HDFS batch")

        if (
            not isinstance(batch.batch_id, str)
            or not re.fullmatch(
                r"[0-9a-f]{64}", batch.batch_id
            )
        ):
            raise ValueError("Invalid batch ID")

        if batch.record_count != len(video_ids):
            raise ValueError("Batch record count mismatch")

        if (
            not isinstance(batch.storage_key, str)
            or not batch.storage_key.startswith(
                "videos/initial/"
            )
            or ".." in batch.storage_key.split("/")
        ):
            raise ValueError("Invalid HDFS storage key")

        if not re.fullmatch(
            r"[0-9a-f]{64}",
            batch.checksum_sha256,
        ):
            raise ValueError("Invalid SHA-256 checksum")

        with get_db_connection() as conn:
            with conn.cursor() as cursor:

                # 1. Lock tasks before changing registry state.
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

                # 2. Insert or reuse the Bronze batch.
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

                # Reused batch IDs must match all metadata.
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
                        "Existing Bronze batch metadata mismatch"
                    )

                # 3. Register videos with batch references.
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

                    stored_batch_id, stored_path = (
                        cursor.fetchone()
                    )

                    if (
                        stored_batch_id != batch.batch_id
                        or stored_path is not None
                    ):
                        raise ValueError(
                            "Conflicting Bronze reference "
                            f"for video {video_id}"
                        )

                # 4. Complete tasks in the same transaction.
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

        return completed
