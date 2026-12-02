
"""
Kafka Network Connectivity Test.

Purpose:
    Verify that the Spark container can resolve and reach
    the existing Kafka broker over Docker networking.

This test:
    - Resolves the Kafka broker hostname.
    - Opens a TCP connection to its internal listener.
    - Does not consume messages.
    - Does not commit offsets.
    - Does not modify Kafka or Iceberg data.

Note:
    A successful TCP connection verifies network
    connectivity, not Kafka protocol-level readiness.
"""

import socket


KAFKA_HOST = "kafka"
KAFKA_PORT = 19092


def main():
    """Test DNS resolution and TCP access to Kafka."""

    print("=== SPARK -> KAFKA CONNECTIVITY ===")

    # STEP 1: Resolve Kafka's Docker hostname.
    broker_ip = socket.gethostbyname(KAFKA_HOST)

    print("Kafka hostname:", KAFKA_HOST)
    print("Resolved IP:", broker_ip)

    # STEP 2: Attempt a TCP connection.
    # This confirms the listener is reachable from Spark.
    with socket.create_connection(
        (KAFKA_HOST, KAFKA_PORT),
        timeout=10,
    ):
        print("Kafka TCP connection: PASSED")

    # STEP 3: Report successful network connectivity.
    print("SPARK -> KAFKA CONNECTIVITY: PASSED")


if __name__ == "__main__":
    main()
