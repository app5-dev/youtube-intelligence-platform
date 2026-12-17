
import argparse
import json
import logging
import os
import time
from uuid import uuid4

from confluent_kafka import Producer

from src.youtube_intelligence_platform.database.connection import (
    get_db_connection,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
)
logger = logging.getLogger("outbox-publisher")

BOOTSTRAP_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS",
    "kafka:19092",
)

TOPIC = "youtube.bronze.video-batches.v1"


def claim_event():
    """Atomically reserve one available outbox event."""

    claim_token = uuid4()

    with get_db_connection() as conn:
        with conn.cursor() as cursor:
            cursor.execute(
                """
                WITH candidate AS (
                    SELECT event_id
                    FROM ingestion.outbox_events
                    WHERE
                        (
                            status = 'PENDING'
                            AND next_attempt_at <= NOW()
                        )
                        OR
                        (
                            status = 'PROCESSING'
                            AND claimed_at <
                                NOW() - INTERVAL '2 minutes'
                        )
                    ORDER BY created_at, event_id
                    LIMIT 1
                    FOR UPDATE SKIP LOCKED
                )
                UPDATE ingestion.outbox_events AS e
                SET status = 'PROCESSING',
                    claim_token = %s,
                    claimed_at = NOW(),
                    attempts = attempts + 1,
                    last_error = NULL
                FROM candidate
                WHERE e.event_id = candidate.event_id
                RETURNING
                    e.event_id,
                    e.claim_token,
                    e.topic,
                    e.event_key,
                    e.payload,
                    e.attempts
                """,
                (claim_token,),
            )

            return cursor.fetchone()


def publish_to_kafka(producer, topic, key, payload):
    """Wait for broker delivery confirmation."""

    delivery = {"done": False, "error": None}

    def on_delivery(error, message):
        delivery["done"] = True
        delivery["error"] = error

    producer.produce(
        topic=topic,
        key=key.encode("utf-8"),
        value=json.dumps(
            payload,
            ensure_ascii=False,
        ).encode("utf-8"),
        callback=on_delivery,
    )

    remaining = producer.flush(timeout=40)

    if remaining != 0 or not delivery["done"]:
        raise TimeoutError(
            "Kafka delivery was not confirmed"
        )

    if delivery["error"] is not None:
        raise RuntimeError(str(delivery["error"]))


def mark_published(event_id, claim_token):
    """Acknowledge only the currently owned claim."""

    with get_db_connection() as conn:
        with conn.cursor() as cursor:
            cursor.execute(
                """
                UPDATE ingestion.outbox_events
                SET status = 'PUBLISHED',
                    published_at = NOW(),
                    claim_token = NULL,
                    claimed_at = NULL,
                    last_error = NULL
                WHERE event_id = %s
                  AND claim_token = %s
                  AND status = 'PROCESSING'
                """,
                (event_id, claim_token),
            )

            if cursor.rowcount != 1:
                raise RuntimeError(
                    "Publication claim was lost"
                )


def mark_failed(event_id, claim_token, attempts, error):
    """Release the event with exponential retry delay."""

    delay_seconds = min(
        300,
        2 ** min(attempts, 8),
    )

    with get_db_connection() as conn:
        with conn.cursor() as cursor:
            cursor.execute(
                """
                UPDATE ingestion.outbox_events
                SET status = 'PENDING',
                    claim_token = NULL,
                    claimed_at = NULL,
                    last_error = %s,
                    next_attempt_at =
                        NOW() + (%s * INTERVAL '1 second')
                WHERE event_id = %s
                  AND claim_token = %s
                  AND status = 'PROCESSING'
                """,
                (
                    str(error)[:2000],
                    delay_seconds,
                    event_id,
                    claim_token,
                ),
            )

            if cursor.rowcount != 1:
                logger.warning(
                    "Claim no longer owned for event %s",
                    event_id,
                )


def process_one(producer):
    """Process one event, or return False if none is ready."""

    event = claim_event()

    if event is None:
        return False

    (
        event_id,
        claim_token,
        topic,
        event_key,
        payload,
        attempts,
    ) = event

    logger.info(
        "Claimed event=%s attempt=%s",
        event_id,
        attempts,
    )

    try:
        ALLOWED_TOPICS = {
            "youtube.bronze.video-batches.v1",
            "youtube.bronze.comment-batches.v1",
        }

        if topic not in ALLOWED_TOPICS:
            raise ValueError(
                f"Unexpected outbox topic: {topic}"
            )

        publish_to_kafka(
            producer,
            topic,
            event_key,
            payload,
        )

        mark_published(event_id, claim_token)

        logger.info(
            "Published event=%s",
            event_id,
        )

    except Exception as exc:
        logger.exception(
            "Publication failed for event=%s",
            event_id,
        )

        try:
            mark_failed(
                event_id,
                claim_token,
                attempts,
                exc,
            )
        except Exception:
            logger.exception(
                "Failed to release event=%s; "
                "lease recovery will retry it",
                event_id,
            )

    return True


def main():
    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--once",
        action="store_true",
        help="Process at most one event and exit",
    )
    parser.add_argument(
        "--poll-seconds",
        type=float,
        default=5.0,
    )

    args = parser.parse_args()

    producer = Producer(
        {
            "bootstrap.servers": BOOTSTRAP_SERVERS,
            "client.id": "youtube-outbox-publisher",
            "enable.idempotence": True,
            "acks": "all",
            "delivery.timeout.ms": 30000,
        }
    )

    logger.info(
        "Publisher started: broker=%s",
        BOOTSTRAP_SERVERS,
    )

    if args.once:
        found = process_one(producer)

        if not found:
            logger.info("No claimable outbox events")

        return

    while True:
        found = process_one(producer)

        if not found:
            time.sleep(args.poll_seconds)


if __name__ == "__main__":
    main()
