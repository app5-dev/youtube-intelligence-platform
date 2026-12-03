
"""
Concurrent Processing Claim Integration Test.

Purpose:
    Verify that multiple PostgreSQL workers cannot
    successfully claim the same Bronze batch simultaneously.

Test strategy:
    1. Register a unique synthetic batch.
    2. Start three independent PostgreSQL workers.
    3. Synchronize their claim attempts with a barrier.
    4. Verify exactly one worker acquires the claim.
    5. Verify the persisted registry state.
    6. Delete only the synthetic test record.

Important:
    This test performs real concurrent database operations.
    It does not launch Spark or modify Kafka/HDFS/Iceberg.
"""

from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
from uuid import uuid4

from youtube_intelligence_platform.database.connection import (
    get_connection,
)
from youtube_intelligence_platform.transformation.processing_registry import (
    register_batch,
    claim_batch,
)


TOPIC = "youtube.bronze.video-batches.v1"
WORKER_COUNT = 3


def attempt_claim(worker_id, batch_id, barrier):
    """
    Simulate one independent processing worker.

    Each worker uses its own PostgreSQL connection.
    The barrier synchronizes the start of claim attempts.
    """

    conn = get_connection()

    try:
        # Wait until all workers are ready to compete.
        barrier.wait(timeout=15)

        # Attempt to claim the exact same batch.
        claim = claim_batch(
            conn,
            batch_id,
            lease_seconds=1200,
        )

        # Persist the resulting transaction.
        # Only one worker should acquire a claim.
        conn.commit()

        return {
            "worker_id": worker_id,
            "claimed": claim is not None,
            "token": (
                str(claim["claim_token"])
                if claim is not None
                else None
            ),
        }

    except Exception:
        conn.rollback()
        raise

    finally:
        conn.close()


def main():
    """
    Run the concurrency experiment and validate
    the single-owner invariant.
    """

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
        print("=== CONCURRENT CLAIM TEST ===")

        # STEP 1: Register the synthetic batch.
        register_batch(
            conn,
            event,
            TOPIC,
            0,
            999999990,
        )

        conn.commit()
        registered = True

        # STEP 2: Synchronize concurrent workers.
        barrier = Barrier(WORKER_COUNT)

        # STEP 3: Execute claim attempts in parallel.
        with ThreadPoolExecutor(
            max_workers=WORKER_COUNT
        ) as executor:

            futures = [
                executor.submit(
                    attempt_claim,
                    worker_id,
                    batch_id,
                    barrier,
                )
                for worker_id in range(1, WORKER_COUNT + 1)
            ]

            results = [
                future.result()
                for future in futures
            ]

        # STEP 4: Print all worker outcomes.
        for result in sorted(
            results,
            key=lambda item: item["worker_id"]
        ):
            print(
                f"Worker {result['worker_id']}: "
                f"claimed={result['claimed']}"
            )

        # STEP 5: Verify exactly one successful claim.
        winners = [
            result
            for result in results
            if result["claimed"]
        ]

        assert len(winners) == 1, (
            f"Expected one winner, got {len(winners)}"
        )

        print("Single-owner invariant: PASSED")

        # STEP 6: Verify the persisted database state.
        status, attempts, token = conn.execute(
            """
            SELECT
                status,
                attempt_count,
                claim_token
            FROM ingestion.silver_batch_processing
            WHERE batch_id = %s
            """,
            (batch_id,),
        ).fetchone()

        assert status == "PROCESSING"
        assert attempts == 1
        assert str(token) == winners[0]["token"]

        print("Persisted claim state: PASSED")
        print("Attempt count:", attempts)

        print("\nPROCESSING CONCURRENCY TEST: PASSED")

    finally:
        # STEP 7: Clean up only the synthetic test batch.
        # Do not modify real processing records.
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
