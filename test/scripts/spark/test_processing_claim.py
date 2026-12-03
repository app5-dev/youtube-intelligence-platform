
"""
PostgreSQL Processing Claim Integration Test.

Purpose:
    Validate atomic processing claims and lease recovery
    using the real PostgreSQL registry.

Tests:
    1. Create an isolated synthetic batch.
    2. Worker A successfully claims it.
    3. Worker B cannot claim an active lease.
    4. Expire the lease in the test database.
    5. Worker B recovers the abandoned batch.
    6. Verify a new token and incremented attempt count.

Safety:
    - Uses a unique synthetic batch ID.
    - Does not start Spark or consume Kafka.
    - Deletes only its own synthetic registry record.
"""

from uuid import uuid4

from youtube_intelligence_platform.database.connection import (
    get_connection,
)
from youtube_intelligence_platform.transformation.processing_registry import (
    register_batch,
    claim_batch,
)


def main():
    # STEP 1: Generate unique identifiers for isolation.
    batch_id = uuid4().hex + uuid4().hex
    event_id = str(uuid4())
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

    # Separate database connections simulate independent workers.
    setup_conn = get_connection()
    worker_a = get_connection()
    worker_b = get_connection()

    try:
        print("=== PROCESSING CLAIM TEST ===")

        # STEP 2: Register and commit a synthetic batch.
        # Committing makes it visible to both workers.
        registered = register_batch(
            setup_conn,
            event,
            "youtube.bronze.video-batches.v1",
            0,
            999999997,
        )

        assert registered["status"] == "PENDING"

        setup_conn.commit()

        # STEP 3: Worker A acquires the first lease.
        claim_a = claim_batch(
            worker_a,
            batch_id,
            lease_seconds=1200,
        )

        assert claim_a is not None
        assert claim_a["status"] == "PROCESSING"
        assert claim_a["attempt_count"] == 1

        worker_a.commit()

        print("Initial claim: PASSED")

        # STEP 4: Worker B cannot claim an active batch.
        claim_b = claim_batch(
            worker_b,
            batch_id,
            lease_seconds=1200,
        )

        assert claim_b is None

        worker_b.rollback()

        print("Active lease protection: PASSED")

        # STEP 5: Simulate an expired lease.
        # We only update our own synthetic test row.
        setup_conn.execute(
            """
            UPDATE ingestion.silver_batch_processing
            SET lease_expires_at = NOW() - INTERVAL '1 minute'
            WHERE batch_id = %s
            """,
            (batch_id,),
        )

        setup_conn.commit()

        # STEP 6: Worker B recovers the expired claim.
        recovered = claim_batch(
            worker_b,
            batch_id,
            lease_seconds=1200,
        )

        assert recovered is not None
        assert recovered["status"] == "PROCESSING"
        assert recovered["attempt_count"] == 2

        # A recovered batch receives a new ownership token.
        assert recovered["claim_token"] != claim_a["claim_token"]

        worker_b.commit()

        print("Expired lease recovery: PASSED")
        print("Claim token rotation: PASSED")
        print("Attempt count:", recovered["attempt_count"])

        print("\nPROCESSING CLAIM TEST: PASSED")

    finally:
        # STEP 7: Release worker connections.
        # Roll back any unfinished operations first.
        worker_a.rollback()
        worker_b.rollback()

        worker_a.close()
        worker_b.close()

        # STEP 8: Remove only the synthetic registry row.
        # The test committed its fixture to allow
        # multiple connections to inspect the same record.
        try:
            setup_conn.rollback()
            setup_conn.execute(
                """
                DELETE FROM ingestion.silver_batch_processing
                WHERE batch_id = %s
                """,
                (batch_id,),
            )
            setup_conn.commit()
        finally:
            setup_conn.close()


if __name__ == "__main__":
    main()
