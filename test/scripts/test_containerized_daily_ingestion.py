
from uuid import uuid4

import requests

from src.youtube_intelligence_platform.database.connection import (
    get_db_connection,
)
from src.youtube_intelligence_platform.ingestion.daily_discovery import (
    DailyDiscovery,
)
from src.youtube_intelligence_platform.ingestion.postgres_completion import (
    PostgresIngestionCompletion,
)
from src.youtube_intelligence_platform.ingestion.postgres_daily_worker import (
    PostgresDailyVideoWorker,
)
from src.youtube_intelligence_platform.ingestion.postgres_discovery_state import (
    PostgresDiscoveryState,
)
from src.youtube_intelligence_platform.ingestion.postgres_ingested_registry import (
    PostgresIngestedRegistry,
)
from src.youtube_intelligence_platform.ingestion.postgres_pending_queue import (
    PostgresPendingQueue,
)
from src.youtube_intelligence_platform.storage.hdfs_bronze import (
    HDFSBronzeStorage,
)
from src.youtube_intelligence_platform.storage.idempotency import (
    generate_batch_id,
)


def query(sql, params=()):
    with get_db_connection() as conn:
        with conn.cursor() as cursor:
            cursor.execute(sql, params)
            if cursor.description:
                return cursor.fetchall()
    return None


class FakeYouTubeClient:
    def __init__(self, channel_id, video_ids):
        self.channel_id = channel_id
        self.video_ids = video_ids

    def get_channel(self, handle):
        return {
            "id": self.channel_id,
            "contentDetails": {
                "relatedPlaylists": {
                    "uploads": "TEST_UPLOADS"
                }
            },
        }

    def get_playlist_page(self, playlist_id, page_token=None):
        assert playlist_id == "TEST_UPLOADS"
        return {
            "items": [
                {
                    "contentDetails": {
                        "videoId": video_id
                    }
                }
                for video_id in self.video_ids
            ],
        }

    def get_video_details(self, video_ids):
        return [
            {
                "id": video_id,
                "snippet": {
                    "title": f"Integration test {video_id}"
                },
            }
            for video_id in video_ids
        ]


class SimulatedFailureCompletion:
    def complete_hdfs_batch(self, channel_id, video_ids, batch):
        raise RuntimeError(
            "SIMULATED_FAILURE_AFTER_HDFS_WRITE"
        )


def main():
    token = uuid4().hex[:12]

    channel_id = f"UC_TEST_{token}"
    handle = f"@integration_{token}"
    video_ids = [f"VA_{token}", f"VB_{token}"]

    hdfs_root = f"/youtube/bronze/_tests/e2e_{token}"

    queue = PostgresPendingQueue()
    registry = PostgresIngestedRegistry()
    discovery_state = PostgresDiscoveryState()
    storage = HDFSBronzeStorage(hdfs_root=hdfs_root)

    client = FakeYouTubeClient(channel_id, video_ids)

    discovery = DailyDiscovery(
        client=client,
        queue=queue,
        discovery_state=discovery_state,
        registry=registry,
    )

    batch_id = generate_batch_id(
        channel_id=channel_id,
        video_ids=video_ids,
        operation="video_initial",
    )

    destination = (
        f"{hdfs_root}/videos/initial/"
        f"channel_id={channel_id}/"
        f"batch_{batch_id}.json"
    )

    print("=== CONTAINERIZED INGESTION E2E TEST ===")

    legacy_before = query(
        """
        SELECT COUNT(*)
        FROM ingestion.ingested_videos
        WHERE bronze_path IS NOT NULL
          AND batch_id IS NULL
        """
    )[0][0]

    try:
        # Register an isolated test channel.
        query(
            """
            INSERT INTO ingestion.channels (
                channel_id, handle, category
            )
            VALUES (%s, %s, 'integration_test')
            """,
            (channel_id, handle),
        )

        # TEST 1: Discover and queue videos.
        result = discovery.run(handle, max_pages=2)

        assert set(result["new_video_ids"]) == set(video_ids)
        assert result["pending_count"] == 2

        pending = queue.peek(channel_id, limit=50)
        assert set(pending) == set(video_ids)

        print("1. Discovery + PostgreSQL queue: PASSED")

        # TEST 2: Check persisted discovery state.
        state = discovery_state.get(channel_id)

        assert state is not None
        assert state["status"] == "SUCCESS"
        assert state["videos_discovered"] == 2

        print("2. PostgreSQL discovery state: PASSED")

        # TEST 3: Fail after HDFS write, before DB completion.
        failing_worker = PostgresDailyVideoWorker(
            client=client,
            storage=storage,
            queue=queue,
            registry=registry,
            completion=SimulatedFailureCompletion(),
        )

        try:
            failing_worker.run(channel_id, batch_size=50)
        except RuntimeError as exc:
            assert (
                "SIMULATED_FAILURE_AFTER_HDFS_WRITE"
                in str(exc)
            )
        else:
            raise AssertionError(
                "Expected simulated interruption"
            )

        assert storage._exists(destination)
        first_content = storage._read(destination)

        # No PostgreSQL completion should have occurred.
        assert query(
            """
            SELECT COUNT(*)
            FROM ingestion.bronze_batches
            WHERE batch_id = %s
            """,
            (batch_id,),
        ) == [(0,)]

        assert query(
            """
            SELECT COUNT(*)
            FROM ingestion.ingested_videos
            WHERE channel_id = %s
            """,
            (channel_id,),
        ) == [(0,)]

        assert queue.load(channel_id)["pending_video_ids"]
        print("3. Simulated failure after HDFS: PASSED")

        # TEST 4: Retry the worker.
        worker = PostgresDailyVideoWorker(
            client=client,
            storage=storage,
            queue=queue,
            registry=registry,
            completion=PostgresIngestionCompletion(),
        )

        recovered = worker.run(channel_id, batch_size=50)

        assert recovered["saved"] == 2
        assert recovered["remaining"] == 0

        # The original HDFS file should be reused unchanged.
        assert storage._read(destination) == first_content

        print("4. Recovery and HDFS batch reuse: PASSED")

        # TEST 5: Validate the PostgreSQL catalog.
        catalog = query(
            """
            SELECT storage_backend, storage_key, record_count
            FROM ingestion.bronze_batches
            WHERE batch_id = %s
            """,
            (batch_id,),
        )

        assert catalog == [
            (
                "hdfs",
                f"videos/initial/channel_id={channel_id}/"
                f"batch_{batch_id}.json",
                2,
            )
        ]

        videos = query(
            """
            SELECT video_id, batch_id, bronze_path
            FROM ingestion.ingested_videos
            WHERE channel_id = %s
            """,
            (channel_id,),
        )

        assert len(videos) == 2
        assert all(
            stored_batch == batch_id and path is None
            for _, stored_batch, path in videos
        )

        statuses = query(
            """
            SELECT status
            FROM ingestion.ingestion_tasks
            WHERE channel_id = %s
            """,
            (channel_id,),
        )

        assert statuses == [("COMPLETED",)] * 2

        print("5. Catalog + registry + task completion: PASSED")

        # TEST 6: Repeated discovery must not add duplicates.
        repeated = discovery.run(handle, max_pages=2)

        assert repeated["new_video_ids"] == []
        assert repeated["newly_queued"] == 0
        assert repeated["pending_count"] == 0

        print("6. Repeated discovery idempotency: PASSED")

        print("CONTAINERIZED INGESTION E2E: PASSED")

    finally:
        # Clean only this test's PostgreSQL records.
        with get_db_connection() as conn:
            with conn.cursor() as cursor:
                cursor.execute(
                    """
                    DELETE FROM ingestion.discovery_state
                    WHERE channel_id = %s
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

        response = requests.delete(
            storage._url(hdfs_root),
            params=storage._params(
                "DELETE",
                recursive="true",
            ),
            timeout=20,
        )

        if response.status_code != 404:
            response.raise_for_status()
            assert response.json()["boolean"] is True

        print("HDFS cleanup: PASSED")

        legacy_after = query(
            """
            SELECT COUNT(*)
            FROM ingestion.ingested_videos
            WHERE bronze_path IS NOT NULL
              AND batch_id IS NULL
            """
        )[0][0]

        assert legacy_after == legacy_before

        print("Historical ingestion preservation: PASSED")


if __name__ == "__main__":
    main()
