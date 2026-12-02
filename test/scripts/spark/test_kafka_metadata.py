
"""
Kafka Protocol Connectivity Test.

Purpose:
    Verify that the Spark container can communicate
    with Kafka using the official Kafka client protocol.

Checks:
    1. Connect to the existing Kafka broker.
    2. Retrieve Kafka cluster metadata.
    3. Verify the Bronze video batch topic exists.
    4. Inspect the number of topic partitions.

Safety:
    - Does not consume messages.
    - Does not produce messages.
    - Does not commit consumer offsets.
    - Does not modify Kafka or Iceberg state.
"""

from confluent_kafka.admin import AdminClient


KAFKA_BOOTSTRAP_SERVERS = "kafka:19092"

TOPIC = "youtube.bronze.video-batches.v1"


def main():
    """Validate broker and topic metadata."""

    print("=== KAFKA PROTOCOL CONNECTIVITY ===")

    # STEP 1: Initialize the Kafka AdminClient.
    # This client requests metadata without consuming messages.
    admin = AdminClient({
        "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
        "client.id": "youtube-spark-metadata-test",
    })

    # STEP 2: Request Kafka cluster metadata.
    metadata = admin.list_topics(timeout=15)

    print("Cluster ID:", metadata.cluster_id)
    print("Broker count:", len(metadata.brokers))

    # STEP 3: Check that the required topic exists.
    if TOPIC not in metadata.topics:
        raise RuntimeError(
            f"Required Kafka topic does not exist: {TOPIC}"
        )

    topic_metadata = metadata.topics[TOPIC]

    # STEP 4: Raise an error if Kafka reports a topic error.
    if topic_metadata.error is not None:
        raise RuntimeError(
            f"Kafka topic metadata error: "
            f"{topic_metadata.error}"
        )

    # STEP 5: Inspect partitions.
    partition_count = len(topic_metadata.partitions)

    print("Topic:", TOPIC)
    print("Partition count:", partition_count)

    if partition_count < 1:
        raise RuntimeError(
            "Kafka topic has no partitions"
        )

    print("\nKAFKA PROTOCOL CONNECTIVITY: PASSED")


if __name__ == "__main__":
    main()
