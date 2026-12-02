
"""
Kafka-driven YouTube Bronze-to-Silver Consumer.

Purpose:
    Read a Bronze batch notification from Kafka,
    validate the message, launch the existing PySpark
    incremental job, and commit the Kafka offset only
    after that Spark job succeeds.

Processing contract:
    Kafka event -> Spark job -> Iceberg commit
                -> synchronous Kafka offset commit

Safety:
    - Automatic offset commits are disabled.
    - Invalid messages are not acknowledged.
    - Spark failures do not advance the Kafka offset.
    - Only one message is processed per execution.
    - Bronze files are never modified.
    - No Kafka topic is created or deleted.

Limitations:
    - Development implementation, single active consumer.
    - Blocking subprocess execution is bounded by a timeout.
    - Does not yet verify HDFS SHA-256 against the event.
    - No dead-letter queue or permanent retry loop.
"""

import argparse
import json
import re
import subprocess
import uuid

from confluent_kafka import Consumer, KafkaException


TOPIC = "youtube.bronze.video-batches.v1"
GROUP_ID = "youtube-silver-incremental-v1"

BOOTSTRAP_SERVERS = "kafka:19092"

SPARK_SUBMIT = "/opt/spark/bin/spark-submit"
SPARK_JOB = "/opt/spark/work/run_incremental_video_batch.py"

ICEBERG_PACKAGE = (
    "org.apache.iceberg:"
    "iceberg-spark-runtime-3.5_2.12:1.12.0"
)

EVENT_TYPE = "bronze.video_batch.published.v1"

# A bounded job must finish before the Kafka consumer
# exceeds its maximum poll interval.
SPARK_TIMEOUT_SECONDS = 900
MAX_POLL_INTERVAL_MS = 1_200_000

# Only known initial-video paths are accepted.
STORAGE_PATTERN = re.compile(
    r"^videos/initial/channel_id=([A-Za-z0-9_-]+)/"
    r"batch_([a-f0-9]{64})\.json$"
)

SHA256_PATTERN = re.compile(r"^[a-f0-9]{64}$")


def parse_args():
    """Read optional consumer settings from the CLI."""

    parser = argparse.ArgumentParser(
        description="Consume one Kafka Bronze batch event"
    )

    parser.add_argument(
        "--group-id",
        default=GROUP_ID,
        help="Stable Kafka consumer group identifier",
    )

    parser.add_argument(
        "--poll-timeout",
        type=float,
        default=45.0,
        help="Seconds to wait for a Kafka message",
    )
    parser.add_argument(
        "--fail-after-spark-before-commit",
        action="store_true",
        help=(
            "Simulate a failure after successful Spark processing "
            "but before committing the Kafka offset"
        ),
    )

    return parser.parse_args()


def validate_event(payload):
    """
    Validate the Kafka event before launching Spark.

    The event must reference one known HDFS initial-video
    batch and contain internally consistent identifiers.

    Returns:
        A validated event dictionary.

    Raises:
        ValueError for malformed or unsupported events.
    """

    if not isinstance(payload, dict):
        raise ValueError("Kafka payload must be a JSON object")

    # STEP 1: Validate the event envelope.
    if payload.get("event_type") != EVENT_TYPE:
        raise ValueError("Unsupported event type")

    if type(payload.get("schema_version")) is not int:
        raise ValueError("Invalid event schema version")

    if payload["schema_version"] != 1:
        raise ValueError("Unsupported event schema version")

    if payload.get("operation") != "video_initial":
        raise ValueError("Unsupported ingestion operation")

    if payload.get("storage_backend") != "hdfs":
        raise ValueError("Unsupported storage backend")

    # STEP 2: Validate the event identifier.
    try:
        uuid.UUID(payload["event_id"])
    except (KeyError, ValueError, TypeError, AttributeError):
        raise ValueError("Invalid event_id") from None

    # STEP 3: Validate the HDFS storage reference.
    storage_key = payload.get("storage_key")
    batch_id = payload.get("batch_id")
    channel_id = payload.get("channel_id")

    if not isinstance(storage_key, str):
        raise ValueError("Missing or invalid storage_key")

    match = STORAGE_PATTERN.fullmatch(storage_key)

    if match is None:
        raise ValueError("Unsupported HDFS storage key")

    path_channel_id, path_batch_id = match.groups()

    if batch_id != path_batch_id:
        raise ValueError("Event batch_id mismatch")

    if channel_id != path_channel_id:
        raise ValueError("Event channel_id mismatch")

    # STEP 4: Validate expected batch size.
    record_count = payload.get("record_count")

    if type(record_count) is not int or record_count < 1:
        raise ValueError("Invalid record_count")

    # STEP 5: Validate checksum field format.
    # The checksum will be compared with the actual
    # HDFS bytes in a later integrity-hardening step.
    checksum = payload.get("checksum_sha256")

    if not isinstance(checksum, str):
        raise ValueError("Missing checksum_sha256")

    if SHA256_PATTERN.fullmatch(checksum) is None:
        raise ValueError("Invalid checksum_sha256")

    return payload


def run_spark_job(event):

    """
    Launch the existing incremental Spark job.

    Spark reads the referenced HDFS batch, validates it,
    and performs the insert-only Iceberg merge.

    Raises an exception when processing fails.
    """

    # STEP 1: Construct the Spark command as a list.
    # shell=False avoids interpreting Kafka values as
    # shell commands.
    command = [
        SPARK_SUBMIT,
        "--master", "local[2]",
        "--conf", "spark.jars.ivy=/tmp/iceberg-ivy",
        "--packages", ICEBERG_PACKAGE,
        SPARK_JOB,
        "--storage-key", event["storage_key"],
        "--batch-id", event["batch_id"],
    ]

    print("\n=== EXECUTING SPARK JOB ===", flush=True)
    print("Batch ID:", event["batch_id"], flush=True)
    print("Storage key:", event["storage_key"], flush=True)

    # STEP 2: Execute Spark synchronously.
    # check=True raises if the job exits unsuccessfully.
    # The timeout bounds processing duration so that it
    # remains below the Kafka maximum poll interval.
    subprocess.run(
        command,
        check=True,
        timeout=SPARK_TIMEOUT_SECONDS,
        shell=False,
    )

    print("SPARK JOB: PASSED", flush=True)


def create_consumer(group_id):
    """Create a Kafka consumer with manual offset commits."""

    return Consumer({
        "bootstrap.servers": BOOTSTRAP_SERVERS,
        "group.id": group_id,
        "client.id": "youtube-silver-consumer",
        "auto.offset.reset": "earliest",

        # Never automatically acknowledge consumed events.
        "enable.auto.commit": False,

        # Also disable automatic local offset storage.
        # We commit the exact processed message explicitly.
        "enable.auto.offset.store": False,

        # The Spark subprocess is bounded to 900 seconds.
        # Allow more time before Kafka considers the
        # consumer's polling behavior invalid.
        "max.poll.interval.ms": MAX_POLL_INTERVAL_MS,
    })


def main():
    args = parse_args()

    consumer = create_consumer(args.group_id)

    try:
        print("=== KAFKA -> SPARK -> ICEBERG ===", flush=True)
        print("Kafka topic:", TOPIC, flush=True)
        print("Consumer group:", args.group_id, flush=True)

        # STEP 1: Subscribe to the existing topic.
        consumer.subscribe([TOPIC])

        # STEP 2: Poll until a message arrives or the
        # configured deadline is reached.
        import time

        deadline = time.monotonic() + args.poll_timeout
        message = None

        while time.monotonic() < deadline:
            remaining = deadline - time.monotonic()

            message = consumer.poll(
                max(0.0, min(1.0, remaining))
            )

            if message is not None:
                break

        if message is None:
            print("No Kafka message received.")
            return

        if message.error():
            raise KafkaException(message.error())

        print("\n=== KAFKA MESSAGE ===", flush=True)
        print("Partition:", message.partition(), flush=True)
        print("Offset:", message.offset(), flush=True)

        # STEP 3: Decode JSON and validate the envelope.
        if message.value() is None:
            raise ValueError("Kafka message has no payload")

        event = json.loads(
            message.value().decode("utf-8")
        )

        event = validate_event(event)

        print("Event ID:", event["event_id"], flush=True)
        print("Event validation: PASSED", flush=True)

        # STEP 4: Run Spark and wait for the job to finish.
        # Any Spark failure propagates as an exception.
        # The Kafka offset remains uncommitted.
        run_spark_job(event)

        if args.fail_after_spark_before_commit:
            print(
                "\nSIMULATED FAILURE: "
                "Spark succeeded, Kafka offset not committed.",
                flush=True,
            )

            raise RuntimeError(
                "Injected failure before Kafka offset commit"
            )

        # STEP 5: Commit the processed message offset+1.
        # This operation executes only after Spark succeeds.
        print(
            "\nCommitting Kafka offset...",
            flush=True,
        )

        committed = consumer.commit(
            message=message,
            asynchronous=False,
        )

        # STEP 6: Verify the broker accepted the commit.
        if not committed:
            raise RuntimeError(
                "Kafka returned no committed offsets"
            )

        expected_offset = message.offset() + 1

        matching = [
            partition
            for partition in committed
            if (
                partition.topic == message.topic()
                and partition.partition == message.partition()
            )
        ]

        if (
            len(matching) != 1
            or matching[0].error is not None
            or matching[0].offset != expected_offset
        ):
            raise RuntimeError(
                f"Kafka offset commit not confirmed: {committed}"
            )

        print(
            "Kafka offset committed:",
            expected_offset,
            flush=True,
        )

        print(
            "\nKAFKA -> SPARK -> ICEBERG: PASSED",
            flush=True,
        )

    finally:
        # STEP 7: Close without implicitly acknowledging
        # unprocessed records; auto commits are disabled.
        consumer.close()


if __name__ == "__main__":
    main()
