
from uuid import uuid4

import requests

from src.youtube_intelligence_platform.database.connection import (
    get_db_connection,
)
from src.youtube_intelligence_platform.ingestion.postgres_completion import (
    PostgresIngestionCompletion,
)
from src.youtube_intelligence_platform.storage.hdfs_bronze import (
    HDFSBronzeStorage,
)


def execute(sql, params=(), fetch=False):
    with get_db_connection() as conn:
        with conn.cursor() as cursor:
            cursor.execute(sql, params)
            if fetch:
                return cursor.fetchall()


def main():
    token = uuid4().hex[:12]
    channel_id = f"UC_TEST_{token}"
    hdfs_root = f"/youtube/bronze/_tests/pg_{token}"

    storage = HDFSBronzeStorage(hdfs_root=hdfs_root)
    completion = PostgresIngestionCompletion()

    video_a = f"VA_{token}"
    video_b = f"VB_{token}"
    video_conflict = f"VC_{token}"

    print("=== POSTGRES + HDFS TRANSACTION TEST ===")

    try:
        # 1. Create an isolated test channel.
        execute(
            """
            INSERT INTO ingestion.channels (
                channel_id, handle, category
            )
            VALUES (%s, %s, 'integration_test')
            """,
            (channel_id, f"@test_{token}"),
        )

        # Create three PENDING tasks.
        for video_id in (video_a, video_b, video_conflict):
            execute(
                """
                INSERT INTO ingestion.ingestion_tasks (
                    channel_id, video_id,
                    operation, scope_key, status
                )
                VALUES (
                    %s, %s,
                    'video_initial', 'initial', 'PENDING'
                )
                """,
                (channel_id, video_id),
            )

        # 2. Publish a real HDFS Bronze batch.
        videos = [
            {"id": video_a, "snippet": {"title": "A"}},
            {"id": video_b, "snippet": {"title": "B"}},
        ]

        batch = storage.save_videos(
            videos, channel_id, operation="video_initial"
        )

        # 3. Commit catalog, registry and tasks.
        completed = completion.complete_hdfs_batch(
            channel_id, [video_a, video_b], batch
        )

        assert completed == 2


        # Verify the outbox event committed with the batch.
        events = execute(
            """
            SELECT
                event_id,
                event_type,
                aggregate_id,
                topic,
                event_key,
                payload,
                status
            FROM ingestion.outbox_events
            WHERE aggregate_id = %s
            """,
            (batch.batch_id,),
            fetch=True,
        )

        assert len(events) == 1

        (
            event_id,
            event_type,
            aggregate_id,
            topic,
            event_key,
            payload,
            status,
        ) = events[0]

        assert event_type == "bronze.video_batch.published.v1"
        assert aggregate_id == batch.batch_id
        assert topic == "youtube.bronze.video-batches.v1"
        assert event_key == channel_id
        assert status == "PENDING"

        assert payload["event_id"] == str(event_id)
        assert payload["batch_id"] == batch.batch_id
        assert payload["channel_id"] == channel_id
        assert payload["record_count"] == 2
        assert payload["storage_key"] == batch.storage_key
        assert payload["checksum_sha256"] == batch.checksum_sha256

        print("Outbox atomic registration: PASSED")


        records = execute(
            """
            SELECT video_id, bronze_path, batch_id
            FROM ingestion.ingested_videos
            WHERE channel_id = %s
            ORDER BY video_id
            """,
            (channel_id,),
            fetch=True,
        )

        assert len(records) == 2
        assert all(
            path is None and stored_batch == batch.batch_id
            for _, path, stored_batch in records
        )

        catalog = execute(
            """
            SELECT storage_backend, storage_key,
                   record_count, checksum_sha256
            FROM ingestion.bronze_batches
            WHERE batch_id = %s
            """,
            (batch.batch_id,),
            fetch=True,
        )

        assert catalog == [
            (
                "hdfs",
                batch.storage_key,
                2,
                batch.checksum_sha256,
            )
        ]

        statuses = execute(
            """
            SELECT video_id, status
            FROM ingestion.ingestion_tasks
            WHERE channel_id = %s
              AND video_id = ANY(%s)
            """,
            (channel_id, [video_a, video_b]),
            fetch=True,
        )

        assert len(statuses) == 2
        assert all(status == "COMPLETED" for _, status in statuses)

        print("1. Atomic completion: PASSED")

        # 4. Verify HDFS retry reuses the same batch.
        retried_batch = storage.save_videos(
            list(reversed(videos)),
            channel_id,
            operation="video_initial",
        )

        assert retried_batch == batch
        print("2. HDFS retry/idempotency: PASSED")

        # 5. Simulate a conflicting existing video registration.
        # This must not overwrite the existing Bronze reference.
        execute(
            """
            INSERT INTO ingestion.ingested_videos (
                channel_id, video_id, bronze_path
            )
            VALUES (%s, %s, %s)
            """,
            (
                channel_id,
                video_conflict,
                "legacy/test_conflict.json",
            ),
        )

        conflict_batch = storage.save_videos(
            [{"id": video_conflict}],
            channel_id,
            operation="video_initial",
        )

        try:
            completion.complete_hdfs_batch(
                channel_id,
                [video_conflict],
                conflict_batch,
            )
        except ValueError as exc:
            assert "Conflicting Bronze reference" in str(exc)
        else:
            raise AssertionError(
                "Expected conflicting Bronze reference error"
            )

        # The catalog insertion must have rolled back.
        rollback_catalog = execute(
            """
            SELECT COUNT(*)
            FROM ingestion.bronze_batches
            WHERE batch_id = %s
            """,
            (conflict_batch.batch_id,),
            fetch=True,
        )

        assert rollback_catalog == [(0,)]


        # A failed batch transaction must not leave
        # an outbox event behind.
        rollback_outbox = execute(
            """
            SELECT COUNT(*)
            FROM ingestion.outbox_events
            WHERE aggregate_id = %s
            """,
            (conflict_batch.batch_id,),
            fetch=True,
        )

        assert rollback_outbox == [(0,)]

        print("Outbox transaction rollback: PASSED")


        conflict_rows = execute(
            """
            SELECT bronze_path, batch_id
            FROM ingestion.ingested_videos
            WHERE channel_id = %s
              AND video_id = %s
            """,
            (channel_id, video_conflict),
            fetch=True,
        )

        assert conflict_rows == [
            ("legacy/test_conflict.json", None)
        ]

        pending = execute(
            """
            SELECT status
            FROM ingestion.ingestion_tasks
            WHERE channel_id = %s
              AND video_id = %s
              AND operation = 'video_initial'
              AND scope_key = 'initial'
            """,
            (channel_id, video_conflict),
            fetch=True,
        )

        assert pending == [("PENDING",)]

        print("3. Transaction rollback: PASSED")
        print("4. Existing reference protection: PASSED")
        print("POSTGRES + HDFS INTEGRATION: PASSED")


    
    finally:
        try:
            # Clean PostgreSQL test data in one transaction.
            with get_db_connection() as conn:
                with conn.cursor() as cursor:

                    cursor.execute(
                        """
                        DELETE FROM ingestion.outbox_events
                        WHERE aggregate_id IN (
                            SELECT batch_id
                            FROM ingestion.bronze_batches
                            WHERE channel_id = %s
                        )
                        """,
                        (channel_id,),
                    )

                    cursor.execute(
                        """
                        DELETE FROM ingestion.ingested_videos
                        WHERE channel_id = %s
                        """,
                        (channel_id,),
                    )

                    cursor.execute(
                        """
                        DELETE FROM ingestion.ingestion_tasks
                        WHERE channel_id = %s
                        """,
                        (channel_id,),
                    )

                    cursor.execute(
                        """
                        DELETE FROM ingestion.bronze_batches
                        WHERE channel_id = %s
                        """,
                        (channel_id,),
                    )

                    cursor.execute(
                        """
                        DELETE FROM ingestion.channels
                        WHERE channel_id = %s
                        """,
                        (channel_id,),
                    )

            print("PostgreSQL cleanup: PASSED")

        finally:
            # Attempt HDFS cleanup even if PostgreSQL cleanup fails.
            if storage._exists(hdfs_root):
                response = requests.delete(
                    storage._url(hdfs_root),
                    params=storage._params(
                        "DELETE",
                        recursive="true",
                    ),
                    timeout=20,
                )

                response.raise_for_status()

                if response.json().get("boolean") is not True:
                    raise RuntimeError("HDFS test cleanup failed")

            print("HDFS cleanup: PASSED")


if __name__ == "__main__":
    main()


    



if __name__ == "__main__":
    main()
    