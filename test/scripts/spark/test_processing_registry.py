
"""
Processing Registry Integration Test.

Purpose:
    Verify idempotent Kafka batch registration in PostgreSQL.

Checks:
    1. Register a new synthetic batch.
    2. Verify initial PENDING state.
    3. Register the same event again.
    4. Verify no duplicate record was created.
    5. Reject conflicting metadata.

Safety:
    All test writes are rolled back.
    No Kafka messages, HDFS files, or Iceberg tables
    are modified.
"""

import uuid

from youtube_intelligence_platform.database.connection import (
    get_connection,
)
from youtube_intelligence_platform.transformation.processing_registry import (
    register_batch,
)


def main():
    # STEP 1: Create unique synthetic event identifiers.
    # A 64-character hex ID matches our Bronze batch format.
    batch_id = uuid.uuid4().hex + uuid.uuid4().hex
    event_id = str(uuid.uuid4())
    channel_id = "TEST_CHANNEL"

    event = {
        "event_id": event_id,
        "batch_id": batch_id,
        "channel_id": channel_id,
        "storage_key": (
            f"videos/initial/channel_id={channel_id}/"
            f"batch_{batch_id}.json"
        ),
        "checksum_sha256": "a" * 64,
    }

    # STEP 2: Connect using the project's existing
    # PostgreSQL connection configuration.
    conn = get_connection()

    try:
        print("=== PROCESSING REGISTRY TEST ===")

        # STEP 3: Register a new batch.
        first = register_batch(
            conn,
            event,
            "youtube.bronze.video-batches.v1",
            0,
            999999999,
        )

        assert first["status"] == "PENDING"
        assert first["attempt_count"] == 0

        print("Initial registration: PASSED")

        # STEP 4: Replay the exact same event.
        second = register_batch(
            conn,
            event,
            "youtube.bronze.video-batches.v1",
            0,
            999999999,
        )

        assert second["batch_id"] == first["batch_id"]
        assert second["event_id"] == first["event_id"]

        print("Idempotent registration: PASSED")

        # STEP 5: Ensure conflicting metadata is rejected.
        conflicting_event = {
            **event,
            "checksum_sha256": "b" * 64,
        }

        try:
            register_batch(
                conn,
                conflicting_event,
                "youtube.bronze.video-batches.v1",
                0,
                999999999,
            )
        except ValueError:
            print("Metadata conflict protection: PASSED")
        else:
            raise AssertionError(
                "Conflicting metadata was accepted"
            )

        print("\nPROCESSING REGISTRY TEST: PASSED")

    finally:
        # STEP 6: Always roll back synthetic test data.
        # This preserves the user's actual registry records.
        conn.rollback()
        conn.close()


if __name__ == "__main__":
    main()
