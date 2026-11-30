
import json
import os
import time
from uuid import uuid4

from confluent_kafka import Consumer, Producer


BROKER = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS",
    "kafka:19092",
)

TOPIC = "youtube.reliability.duplicate-test"


def main():
    print("=== KAFKA DUPLICATE DELIVERY TEST ===")

    # One logical event representing a Bronze batch.
    event_id = str(uuid4())
    batch_id = f"test-batch-{uuid4().hex}"

    event = {
        "event_id": event_id,
        "event_type": "bronze.video_batch.published.v1",
        "schema_version": 1,
        "batch_id": batch_id,
        "test": True,
    }

    producer = Producer({
        "bootstrap.servers": BROKER,
        "enable.idempotence": True,
        "acks": "all",
    })

    delivery_errors = []

    def delivery_callback(error, message):
        if error is not None:
            delivery_errors.append(str(error))

    # Simulate a second publisher retrying after
    # Kafka acknowledged the first publication,
    # but before PostgreSQL recorded PUBLISHED.
    for attempt in range(1, 3):
        producer.produce(
            topic=TOPIC,
            key=batch_id.encode("utf-8"),
            value=json.dumps(event).encode("utf-8"),
            callback=delivery_callback,
        )

        remaining = producer.flush(30)

        assert remaining == 0, (
            "Kafka publication not acknowledged"
        )
        assert not delivery_errors, delivery_errors

        print(f"Publication {attempt}: ACKNOWLEDGED")

    # Read events using a fresh consumer group.
    consumer = Consumer({
        "bootstrap.servers": BROKER,
        "group.id": f"reliability-test-{uuid4().hex}",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })

    received = 0
    processed = 0
    duplicates = 0
    processed_event_ids = set()

    try:
        consumer.subscribe([TOPIC])

        deadline = time.monotonic() + 30

        while received < 2 and time.monotonic() < deadline:
            msg = consumer.poll(1.0)

            if msg is None:
                continue

            if msg.error():
                raise RuntimeError(str(msg.error()))

            payload = json.loads(msg.value())

            # Ignore data from previous test runs.
            if payload.get("event_id") != event_id:
                continue

            received += 1

            if event_id in processed_event_ids:
                duplicates += 1
                print("Duplicate detected: SKIPPED")
                continue

            # Simulate processing this logical event.
            processed_event_ids.add(event_id)
            processed += 1
            print("First delivery: PROCESSED")

    finally:
        consumer.close()

    assert received == 2, (
        f"Expected 2 deliveries, got {received}"
    )
    assert processed == 1, (
        f"Expected 1 processing, got {processed}"
    )
    assert duplicates == 1, (
        f"Expected 1 duplicate, got {duplicates}"
    )

    print()
    print(f"Kafka messages received: {received}")
    print(f"Logical events processed: {processed}")
    print(f"Duplicates skipped: {duplicates}")
    print("KAFKA DUPLICATE DELIVERY TEST: PASSED")


if __name__ == "__main__":
    main()
