
"""
PostgreSQL Lease Renewal Integration Test.

Purpose:
    Verify that only the current processing worker can
    renew an active PostgreSQL batch lease.

Tests:
    1. Current worker successfully renews its lease.
    2. Renewal extends the original expiration time.
    3. Renewal does not increment the attempt counter.
    4. Incorrect claim tokens are rejected.
    5. Expired leases cannot be renewed.
    6. Recovered claims reject the previous owner.

Safety:
    Uses a unique synthetic batch.
    Does not start Spark or consume Kafka.
    Deletes the test batch during cleanup.
"""

from uuid import uuid4

from youtube_intelligence_platform.database.connection import (
    get_connection,
)
from youtube_intelligence_platform.transformation.processing_registry import (
    register_batch,
    claim_batch,
    renew_claim,
)


TOPIC = "youtube.bronze.video-batches.v1"


def main():
    # STEP 1: Create a synthetic event with unique IDs.
    batch_id = uuid4().hex + uuid4().hex
    channel_id = "TEST_CHANNEL"

    event = {
        "event_id": str(uuid4()),
        "batch_id": batch_id,
        "channel_id": channel_id,
        "storage_key": (
            f"videos/initial/channel_id={channel_id}/"
            f"batch_{batch_id}.json"
        ),
        "checksum_sha256": "a" * 64,
    }

    conn = get_connection()
    registered = False

    try:
        print("=== PROCESSING LEASE RENEWAL TEST ===")

        # STEP 2: Register and commit the test batch.
        register_batch(
            conn,
            event,
            TOPIC,
            0,
            999999989,
        )
        conn.commit()
        registered = True

        # STEP 3: Acquire the initial processing claim.
        original_claim = claim_batch(
            conn,
            batch_id,
            lease_seconds=1200,
        )

        assert original_claim is not None
        assert original_claim["attempt_count"] == 1

        conn.commit()

        # STEP 4: Renew the active lease.
        renewed = renew_claim(
            conn,
            batch_id,
            original_claim["claim_token"],
            lease_seconds=1200,
        )

        assert renewed is not None

        # The new expiration must be later than the old one.
        assert (
            renewed["lease_expires_at"]
            > original_claim["lease_expires_at"]
        )

        # Renewal must not count as another attempt.
        assert renewed["attempt_count"] == 1

        conn.commit()

        print("Active lease renewal: PASSED")
        print("Attempt count preservation: PASSED")

        # STEP 5: Reject a worker with an incorrect token.
        wrong_token = uuid4()

        rejected = renew_claim(
            conn,
            batch_id,
            wrong_token,
        )

        assert rejected is None
        conn.rollback()

        print("Invalid token protection: PASSED")

        # STEP 6: Simulate an expired lease.
        conn.execute(
            """
            UPDATE ingestion.silver_batch_processing
            SET lease_expires_at =
                statement_timestamp() - INTERVAL '1 minute'
            WHERE batch_id = %s
            """,
            (batch_id,),
        )

        conn.commit()

        expired_renewal = renew_claim(
            conn,
            batch_id,
            original_claim["claim_token"],
        )

        assert expired_renewal is None
        conn.rollback()

        print("Expired lease protection: PASSED")

        # STEP 7: Recover the expired claim with a new token.
        recovered_claim = claim_batch(
            conn,
            batch_id,
            lease_seconds=1200,
        )

        assert recovered_claim is not None
        assert recovered_claim["attempt_count"] == 2
        assert (
            recovered_claim["claim_token"]
            != original_claim["claim_token"]
        )

        conn.commit()

        # STEP 8: Verify that the previous owner's
        # token cannot renew the recovered lease.
        stale_renewal = renew_claim(
            conn,
            batch_id,
            original_claim["claim_token"],
        )

        assert stale_renewal is None
        conn.rollback()

        print("Stale owner renewal rejection: PASSED")
        print("Expired claim recovery: PASSED")

        print("\nPROCESSING LEASE RENEWAL TEST: PASSED")

    finally:
        # STEP 9: Clean up only the synthetic test record.
        # Roll back incomplete operations first.
        try:
            conn.rollback()

            if registered:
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
