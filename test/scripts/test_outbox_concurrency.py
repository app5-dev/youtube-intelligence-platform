
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
from uuid import uuid4

from psycopg.types.json import Jsonb

from scripts.run_outbox_publisher import claim_event
from src.youtube_intelligence_platform.database.connection import (
    get_db_connection,
)


def main():
    print("=== OUTBOX CONCURRENCY TEST ===")

    event_ids = [uuid4(), uuid4()]
    barrier = Barrier(3)

    def worker():
        # All workers start their claims together.
        barrier.wait(timeout=15)
        return claim_event()

    try:
        # Safety check: the test should not claim
        # unrelated production events.
        with get_db_connection() as conn:
            with conn.cursor() as cursor:
                cursor.execute(
                    """
                    SELECT COUNT(*)
                    FROM ingestion.outbox_events
                    WHERE (
                        status = 'PENDING'
                        AND next_attempt_at <= NOW()
                    ) OR (
                        status = 'PROCESSING'
                        AND claimed_at <
                            NOW() - INTERVAL '2 minutes'
                    )
                    """
                )
                assert cursor.fetchone()[0] == 0, (
                    "Other claimable events exist. "
                    "Stop this test."
                )

                for event_id in event_ids:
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
                        VALUES (%s, %s, %s, %s, %s, %s, 'PENDING')
                        """,
                        (
                            event_id,
                            "test.outbox_concurrency.v1",
                            f"reliability-concurrency-{event_id}",
                            "youtube.bronze.video-batches.v1",
                            "reliability-test",
                            Jsonb({
                                "event_id": str(event_id),
                                "test": True,
                            }),
                        ),
                    )

        print("Two isolated test events created")

        # Three workers compete for two events.
        with ThreadPoolExecutor(max_workers=3) as executor:
            futures = [
                executor.submit(worker)
                for _ in range(3)
            ]
            results = [
                future.result(timeout=20)
                for future in futures
            ]

        claimed = [r for r in results if r is not None]
        claimed_ids = [r[0] for r in claimed]

        for i, result in enumerate(results, start=1):
            print(
                f"Worker {i}: "
                f"{result[0] if result else 'NONE'}"
            )

        assert len(claimed) == 2
        assert len(set(claimed_ids)) == 2
        assert set(claimed_ids) == set(event_ids)

        print("Concurrent unique claims: PASSED")

        with get_db_connection() as conn:
            with conn.cursor() as cursor:
                cursor.execute(
                    """
                    SELECT event_id, status, attempts,
                           claim_token
                    FROM ingestion.outbox_events
                    WHERE event_id = ANY(%s)
                    """,
                    (event_ids,),
                )

                rows = cursor.fetchall()

        assert len(rows) == 2
        assert all(
            status == "PROCESSING"
            and attempts == 1
            and token is not None
            for _, status, attempts, token in rows
        )

        print("Claim ownership and status: PASSED")
        print("OUTBOX CONCURRENCY TEST: PASSED")

    finally:
        # Remove only our two test events.
        with get_db_connection() as conn:
            with conn.cursor() as cursor:
                cursor.execute(
                    """
                    DELETE FROM ingestion.outbox_events
                    WHERE event_id = ANY(%s)
                      AND event_type =
                          'test.outbox_concurrency.v1'
                    """,
                    (event_ids,),
                )

                print(
                    f"Cleanup: {cursor.rowcount} events deleted"
                )


if __name__ == "__main__":
    main()
