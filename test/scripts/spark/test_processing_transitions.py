
"""
Processing Registry State Transition Integration Test.

Purpose:
    Verify that only the current lease owner can mark
    a registered Bronze batch COMPLETED or FAILED.

Tests:
    1. Reject stale workers after lease expiration.
    2. Allow a new worker to recover an expired claim.
    3. Allow the current worker to complete the batch.
    4. Prevent modifications to completed batches.
    5. Record failures and permit controlled retries.

Safety:
    - All test batch identifiers are unique.
    - No real ingestion batches are modified.
    - Test records are deleted during cleanup.
    - Does not interact with Kafka or Iceberg.
"""

from uuid import uuid4

from youtube_intelligence_platform.database.connection import (
    get_connection,
)
from youtube_intelligence_platform.transformation.processing_registry import (
    register_batch,
    claim_batch,
    mark_completed,
    mark_failed,
)


TOPIC = "youtube.bronze.video-batches.v1"


def create_test_event():
    """Build a unique synthetic Bronze-batch notification."""

    batch_id = uuid4().hex + uuid4().hex
    channel_id = "TEST_CHANNEL"

    return {
        "event_id": str(uuid4()),
        "batch_id": batch_id,
        "channel_id": channel_id,
        "storage_key": (
            f"videos/initial/channel_id={channel_id}/"
            f"batch_{batch_id}.json"
        ),
        "checksum_sha256": "a" * 64,
    }


def get_status(conn, batch_id):
    """Read the current persisted state of one test batch."""

    return conn.execute(
        """
        SELECT status, attempt_count, last_error, completed_at
        FROM ingestion.silver_batch_processing
        WHERE batch_id = %s
        """,
        (batch_id,),
    ).fetchone()


def main():
    conn = get_connection()
    test_batch_ids = []

    try:
        print("=== PROCESSING TRANSITIONS TEST ===")

        # TEST 1: Register and claim the first synthetic batch.
        event_a = create_test_event()
        batch_a = event_a["batch_id"]
        test_batch_ids.append(batch_a)

        register_batch(
            conn, event_a, TOPIC, 0, 999999991
        )
        conn.commit()

        claim_a = claim_batch(conn, batch_a)
        assert claim_a is not None
        conn.commit()

        # TEST 2: Expire Worker A's lease.
        # This simulates a worker that stopped responding.
        conn.execute(
            """
            UPDATE ingestion.silver_batch_processing
            SET lease_expires_at =
                statement_timestamp() - INTERVAL '1 minute'
            WHERE batch_id = %s
            """,
            (batch_a,),
        )
        conn.commit()

        # A worker with an expired lease must not
        # mark the batch completed or failed.
        assert mark_completed(
            conn, batch_a, claim_a["claim_token"]
        ) is False

        assert mark_failed(
            conn, batch_a, claim_a["claim_token"],
            "Stale worker failure"
        ) is False

        conn.commit()
        print("Expired worker rejection: PASSED")

        # TEST 3: A new worker recovers the expired claim.
        claim_b = claim_batch(conn, batch_a)
        assert claim_b is not None
        assert claim_b["attempt_count"] == 2
        assert claim_b["claim_token"] != claim_a["claim_token"]
        conn.commit()

        # The previous owner's token remains invalid.
        assert mark_completed(
            conn, batch_a, claim_a["claim_token"]
        ) is False

        conn.commit()
        print("Stale token protection: PASSED")

        # TEST 4: Current owner successfully completes.
        assert mark_completed(
            conn, batch_a, claim_b["claim_token"]
        ) is True

        conn.commit()

        state = get_status(conn, batch_a)
        assert state[0] == "COMPLETED"
        assert state[3] is not None
        conn.commit()

        print("Current owner completion: PASSED")

        # Completed batches cannot be reclaimed or failed.
        assert claim_batch(conn, batch_a) is None

        assert mark_failed(
            conn, batch_a, claim_b["claim_token"],
            "Should not overwrite completion"
        ) is False

        conn.commit()
        print("Completed batch protection: PASSED")

        # TEST 5: Use another batch to test failure and retry.
        event_b = create_test_event()
        batch_b = event_b["batch_id"]
        test_batch_ids.append(batch_b)

        register_batch(
            conn, event_b, TOPIC, 0, 999999992
        )
        conn.commit()

        failed_claim = claim_batch(conn, batch_b)
        assert failed_claim is not None
        conn.commit()

        assert mark_failed(
            conn,
            batch_b,
            failed_claim["claim_token"],
            "Simulated Spark processing failure",
        ) is True

        conn.commit()

        state = get_status(conn, batch_b)
        assert state[0] == "FAILED"
        assert state[2] == "Simulated Spark processing failure"
        conn.commit()

        print("Failure recording: PASSED")

        # TEST 6: A failed batch can be claimed again.
        retry_claim = claim_batch(conn, batch_b)

        assert retry_claim is not None
        assert retry_claim["attempt_count"] == 2
        assert (
            retry_claim["claim_token"]
            != failed_claim["claim_token"]
        )

        conn.commit()

        print("Failed batch retry: PASSED")
        print("\nPROCESSING TRANSITIONS TEST: PASSED")

    finally:
        # CLEANUP: Remove only synthetic test rows.
        # Roll back any incomplete transaction first.
        try:
            conn.rollback()

            for batch_id in test_batch_ids:
                conn.execute(
                    """
                    DELETE FROM ingestion.silver_batch_processing
                    WHERE batch_id = %s
                    """,
                    (batch_id,),
                )

            conn.commit()

        finally:
            conn.close()


if __name__ == "__main__":
    main()
