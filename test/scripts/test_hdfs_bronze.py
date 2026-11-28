
import json
from uuid import uuid4

import requests

from src.youtube_intelligence_platform.storage.hdfs_bronze import (
    HDFSBronzeStorage,
)


def main():
    test_id = uuid4().hex[:12]

    # Isolated location: no historical batches touched.
    root = f"/youtube/bronze/_tests/{test_id}"
    channel_id = f"UC_TEST_{test_id}"

    storage = HDFSBronzeStorage(hdfs_root=root)

    videos = [
        {
            "id": "V501",
            "snippet": {"title": "First test video"},
        },
        {
            "id": "V502",
            "snippet": {"title": "Second test video"},
        },
    ]

    try:
        print("=== HDFS BRONZE INTEGRATION TEST ===")

        # TEST 1: Write a new batch.
        first = storage.save_videos(
            videos,
            channel_id,
            operation="video_initial",
        )

        assert first.storage_backend == "hdfs"
        assert first.record_count == 2
        assert len(first.checksum_sha256) == 64

        destination = f"{root}/{first.storage_key}"
        assert storage._exists(destination)

        document = json.loads(storage._read(destination))
        assert document["metadata"]["batch_id"] == first.batch_id
        assert len(document["raw"]) == 2

        print("1. HDFS persistence: PASSED")

        # TEST 2: Retry with reversed video ordering.
        second = storage.save_videos(
            list(reversed(videos)),
            channel_id,
            operation="video_initial",
        )

        assert second == first

        print("2. Idempotent retry: PASSED")

        # TEST 3: Check the stored checksum.
        content = storage._read(destination)
        assert storage._checksum(content) == first.checksum_sha256

        print("3. SHA-256 consistency: PASSED")

        # TEST 4: Different operation => different batch ID.
        backfill = storage.save_videos(
            videos,
            channel_id,
            operation="historical_backfill",
        )

        assert backfill.batch_id != first.batch_id
        assert backfill.storage_key != first.storage_key

        print("4. Operation isolation: PASSED")
        print("HDFS BRONZE INTEGRATION: PASSED")

    finally:
        # Delete only this test run's directory.
        response = requests.delete(
            storage._url(root),
            params=storage._params(
                "DELETE",
                recursive="true",
            ),
            timeout=20,
        )

        if response.status_code == 404:
            print("Test directory already absent")
        else:
            response.raise_for_status()
            assert response.json()["boolean"] is True
            print("Test cleanup: PASSED")


if __name__ == "__main__":
    main()
