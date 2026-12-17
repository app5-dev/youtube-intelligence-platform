"""
Registry-aware Kafka Comments -> Spark -> Iceberg consumer.

Purpose:
    Process one Kafka Bronze-batch notification through the
    existing Spark job while tracking durable processing
    state in PostgreSQL.

Order of operations:
    1. Consume and validate the Kafka notification.
    2. Register the batch in PostgreSQL.
    3. Acquire a PostgreSQL processing lease.
    4. Execute Spark while renewing the lease.
    5. Mark the batch COMPLETED in PostgreSQL.
    6. Commit the Kafka offset synchronously.

Failure behavior:
    - Spark failures leave the Kafka offset uncommitted.
    - Active claims are marked FAILED when possible.
    - Completed batches can be acknowledged on redelivery.
    - Lost leases prevent successful acknowledgement.

Limitations:
    - Development version; one message per execution.
    - Run only one controlled Spark writer for now.
    - HDFS SHA-256 verification is not yet implemented.
    - No dead-letter queue or bounded retry policy yet.
"""

import argparse
import json
import re
import subprocess
import time
import uuid

from confluent_kafka import Consumer, KafkaException

from youtube_intelligence_platform.database.connection import (
    get_connection,
)
from youtube_intelligence_platform.transformation.comment_processing_registry import (
    register_batch,
    claim_batch,
    renew_claim,
    mark_completed,
    mark_failed,
)

TOPIC = "youtube.bronze.comment-batches.v1"
GROUP_ID = "youtube-silver-comments-registry-v1"
BROKER = "kafka:19092"

SPARK_SUBMIT = "/opt/spark/bin/spark-submit"
SPARK_JOB = "/opt/spark/work/run_incremental_comment_batch.py"
ICEBERG_WAREHOUSE = "hdfs://namenode:8020/youtube/iceberg/warehouse"

ICEBERG_PACKAGE = (
    "org.apache.iceberg:"
    "iceberg-spark-runtime-3.5_2.12:1.12.0"
)

EVENT_TYPE = "bronze.comment_batch.published.v1"

# Spark's maximum execution time and PostgreSQL lease policy.
SPARK_TIMEOUT_SECONDS = 900
LEASE_SECONDS = 300
HEARTBEAT_SECONDS = 30

STORAGE_PATTERN = re.compile(
    r"^comments/initial/channel_id=([A-Za-z0-9_-]+)/"
    r"video_id=([A-Za-z0-9_-]+)/"
    r"batch_([a-f0-9]{64})\.json$"
)

SHA256_PATTERN = re.compile(r"^[a-f0-9]{64}$")


def parse_args():
    """Read consumer group and message polling settings."""
    parser = argparse.ArgumentParser(
        description="Process one Kafka event into Iceberg Silver"
    )

    parser.add_argument(
        "--group-id",
        default=GROUP_ID,
        help="Kafka consumer group to use",
    )

    parser.add_argument(
        "--poll-timeout",
        type=float,
        default=45,
        help="Maximum time to wait for a message",
    )

    return parser.parse_args()


def validate_event(event):
    """Validate the Kafka event's required data contract."""

    if not isinstance(event, dict):
        raise ValueError("Expected a JSON object")

    if event.get("event_type") != EVENT_TYPE:
        raise ValueError("Unexpected event type")

    if type(event.get("schema_version")) is not int:
        raise ValueError("Invalid schema version")

    if event["schema_version"] != 1:
        raise ValueError("Unsupported event schema version")

    if event.get("operation") != "comments_initial":
        raise ValueError("Unsupported operation")

    if event.get("storage_backend") != "hdfs":
        raise ValueError("Unsupported storage backend")

    try:
        uuid.UUID(event["event_id"])
    except (KeyError, ValueError, TypeError, AttributeError):
        raise ValueError("Invalid event ID") from None

    storage_key = event.get("storage_key")

    if not isinstance(storage_key, str):
        raise ValueError("Missing storage key")

    match = STORAGE_PATTERN.fullmatch(storage_key)

    if match is None:
        raise ValueError("Unsupported storage key")

    path_channel, path_video, path_batch = match.groups()

    if event.get("video_id") != path_video:
        raise ValueError("Video ID mismatch")

    if event.get("channel_id") != path_channel:
        raise ValueError("Channel ID mismatch")

    if event.get("batch_id") != path_batch:
        raise ValueError("Batch ID mismatch")

    count = event.get("record_count")

    if type(count) is not int or count < 1:
        raise ValueError("Invalid record count")

    checksum = event.get("checksum_sha256")

    if (
        not isinstance(checksum, str)
        or SHA256_PATTERN.fullmatch(checksum) is None
    ):
        raise ValueError("Invalid checksum")

    return event


def create_consumer(group_id):
    """
    Create a consumer with explicit offset management.

    The maximum polling interval exceeds the Spark job timeout.
    Polling continues while Spark is running to service group
    events; paused partitions should not deliver new records.
    """
    return Consumer({
        "bootstrap.servers": BROKER,
        "group.id": group_id,
        "client.id": "youtube-silver-comments-consumer",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
        "enable.auto.offset.store": False,
        "max.poll.interval.ms": 1200000,
    })


def register_and_claim(message, event):
    """
    Register the notification and acquire a processing lease.

    Returns:
        (claim, completed)

    The registration and claim use separate transactions,
    each committed before Spark processing starts.
    """

    # STEP 1: Persist or verify the Kafka batch reference.
    with get_connection() as conn:
        registered = register_batch(
            conn,
            event,
            message.topic(),
            message.partition(),
            message.offset(),
        )

    # STEP 2: Detect an already completed batch.
    # For this initial integration, COMPLETED is treated
    # as a durable successful-processing record.
    if registered["status"] == "COMPLETED":
        return None, True

    # STEP 3: Acquire the processing lease.
    with get_connection() as conn:
        claim = claim_batch(
            conn,
            event["batch_id"],
            lease_seconds=LEASE_SECONDS,
        )

    if claim is None:
        # Another worker may hold an active lease.
        # We must not acknowledge work we have not
        # established as completed.
        raise RuntimeError(
            "Batch is currently unavailable for claiming"
        )

    return claim, False


def heartbeat(batch_id, claim_token):
    """
    Renew the current PostgreSQL processing lease.

    Every renewal uses a short independent transaction.
    A rejected renewal indicates lost ownership.
    """

    with get_connection() as conn:
        renewed = renew_claim(
            conn,
            batch_id,
            claim_token,
            lease_seconds=LEASE_SECONDS,
        )

    if renewed is None:
        raise RuntimeError(
            "Processing lease lost or expired"
        )

    print(
        "Lease renewed:",
        renewed["lease_expires_at"],
        flush=True,
    )


def run_spark_with_heartbeat(consumer, event, claim_token):
    """
    Run Spark and maintain the PostgreSQL lease.

    While Spark executes:
        - Poll Kafka to service consumer-group events.
        - Renew the PostgreSQL lease periodically.
        - Enforce a maximum execution duration.

    Raises an exception on Spark failure or lease loss.
    """

    command = [
        SPARK_SUBMIT,
        "--master", "local[2]",
        "--conf", "spark.jars.ivy=/tmp/iceberg-ivy",
        "--packages", ICEBERG_PACKAGE,
        SPARK_JOB,
        "--storage-key", event["storage_key"],
        "--batch-id", event["batch_id"],
        "--expected-count", str(event["record_count"]),
        "--warehouse", ICEBERG_WAREHOUSE,
    ]

    print("\n=== EXECUTING SPARK ===", flush=True)
    print("Batch ID:", event["batch_id"], flush=True)

    # STEP 1: Start Spark without blocking the consumer.
    # No shell is used to interpret event fields.
    process = subprocess.Popen(command, shell=False)

    started = time.monotonic()
    next_heartbeat = started + HEARTBEAT_SECONDS

    try:
        while process.poll() is None:

            # STEP 2: Enforce the Spark execution timeout.
            now = time.monotonic()

            if now - started > SPARK_TIMEOUT_SECONDS:
                raise TimeoutError("Spark job timed out")

            # STEP 3: Service Kafka consumer-group events.
            # Assigned partitions are paused before this
            # function is called, so we do not intentionally
            # fetch more work while the current batch runs.
            polled = consumer.poll(0.1)

            if polled is not None:
                if polled.error():
                    raise KafkaException(polled.error())

                raise RuntimeError(
                    "Unexpected Kafka message during processing"
                )

            # STEP 4: Extend the lease when necessary.
            if now >= next_heartbeat:
                heartbeat(
                    event["batch_id"],
                    claim_token,
                )
                next_heartbeat = (
                    time.monotonic() + HEARTBEAT_SECONDS
                )

            time.sleep(0.5)

        # STEP 5: Require a successful Spark exit code.
        if process.returncode != 0:
            raise subprocess.CalledProcessError(
                process.returncode,
                command,
            )

        # Confirm the lease is still active before completing.
        heartbeat(event["batch_id"], claim_token)
        print("SPARK JOB: PASSED", flush=True)

    except BaseException:
        # STEP 6: Stop the subprocess on timeout,
        # lease loss, consumer failure or interruption.
        #
        # This requests process termination; Spark/Java
        # child-process cleanup needs further hardening
        # before enabling parallel workers.
        if process.poll() is None:
            process.terminate()

            try:
                process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()

        raise


def finish_processing(event, claim_token):
    """
    Persist successful batch completion to PostgreSQL.

    The state change is allowed only if this worker
    still owns an active processing lease.
    """

    with get_connection() as conn:
        completed = mark_completed(
            conn,
            event["batch_id"],
            claim_token,
        )

        if not completed:
            raise RuntimeError(
                "Cannot complete batch: ownership lost"
            )

    print("Processing registry: COMPLETED", flush=True)


def record_failure(event, claim_token, error):
    """
    Try to record a failed Spark execution.

    A stale owner cannot overwrite another worker's state.
    Failure to record the error is logged but does not
    authorize a Kafka offset commit.
    """

    try:
        with get_connection() as conn:
            changed = mark_failed(
                conn,
                event["batch_id"],
                claim_token,
                f"{type(error).__name__}: {error!r}",
            )

        if changed:
            print("Processing registry: FAILED", flush=True)
        else:
            print(
                "Failure not recorded: claim no longer owned",
                flush=True,
            )

    except Exception as registry_error:
        print(
            "Could not persist failure:",
            registry_error,
            flush=True,
        )


def commit_offset(consumer, message):
    """
    Commit exactly the processed Kafka message's offset+1.

    Synchronous commits allow us to verify the broker's
    acknowledgement and per-partition status.
    """

    # STEP 1: Check the partition is still assigned.
    assigned = {
        (p.topic, p.partition)
        for p in consumer.assignment()
    }

    identity = (message.topic(), message.partition())

    if identity not in assigned:
        raise RuntimeError(
            "Consumer lost partition assignment"
        )

    # STEP 2: Commit only the processed message.
    committed = consumer.commit(
        message=message,
        asynchronous=False,
    )

    # STEP 3: Verify the returned commit coordinates.
    expected_offset = message.offset() + 1

    matching = [
        p for p in committed
        if p.topic == message.topic()
        and p.partition == message.partition()
    ]

    if (
        len(matching) != 1
        or matching[0].error is not None
        or matching[0].offset != expected_offset
    ):
        raise RuntimeError(
            f"Kafka commit not confirmed: {committed}"
        )

    print(
        "Kafka offset committed:",
        expected_offset,
        flush=True,
    )



def main():
    args = parse_args()
    consumer = create_consumer(args.group_id)

    try:
        print("=== REGISTRY-AWARE KAFKA COMMENTS CONSUMER ===")
        print("Group:", args.group_id)

        # STEP 1: Subscribe to the existing Bronze topic.
        consumer.subscribe([TOPIC])

        deadline = time.monotonic() + args.poll_timeout
        message = None

        # STEP 2: Wait for one Kafka message.
        while time.monotonic() < deadline:
            message = consumer.poll(1.0)

            if message is not None:
                break

        if message is None:
            print("No Kafka message available.")
            return

        if message.error():
            raise KafkaException(message.error())
        if message.value() is None:
            raise ValueError("Kafka message payload is empty")

        # STEP 3: Decode and validate the event.
        event = validate_event(
            json.loads(message.value().decode("utf-8"))
        )

        print("Partition:", message.partition())
        print("Offset:", message.offset())
        print("Event ID:", event["event_id"])
        print("Event validation: PASSED")

        # STEP 4: Register the event and acquire a claim.
        claim, already_completed = register_and_claim(
            message,
            event,
        )

        if already_completed:
            print("Batch previously COMPLETED")

            # This acknowledges a known completed event.
            # Iceberg reconciliation is still planned.
            commit_offset(consumer, message)
            print("REGISTRY CONSUMER: PASSED")
            return

        print("Claim acquired:", claim["claim_token"])

        # STEP 5: Pause fetching while Spark processes.
        # Ensure the message partition is still assigned.
        assigned = consumer.assignment()
        if not any(
            part.topic == message.topic()
            and part.partition == message.partition()
            for part in assigned
        ):
            raise RuntimeError("Kafka assignment lost before Spark")
        consumer.pause(assigned)

        # STEP 6: Run Spark and record completion.
        try:
            run_spark_with_heartbeat(
                consumer,
                event,
                claim["claim_token"],
            )

            finish_processing(
                event,
                claim["claim_token"],
            )

        except BaseException as error:
            record_failure(
                event,
                claim["claim_token"],
                error,
            )
            raise

        # STEP 7: Acknowledge Kafka only after PostgreSQL
        # has durably recorded successful processing.
        commit_offset(consumer, message)

        print("\nREGISTRY CONSUMER: PASSED")

    finally:
        # STEP 8: Close the one-shot consumer.
        # Automatic offset commits are disabled.
        consumer.close()


if __name__ == "__main__":
    main()