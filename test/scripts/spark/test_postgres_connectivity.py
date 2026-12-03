
"""
Spark Container -> PostgreSQL Connectivity Test.

Purpose:
    Verify that the Kafka/Spark orchestration container can
    connect to the existing PostgreSQL database.

Checks:
    1. Read database configuration from environment variables.
    2. Establish a PostgreSQL connection.
    3. Execute a simple SELECT 1 query.
    4. Verify that the processing registry table exists.

Safety:
    - No database records are modified.
    - Passwords are never printed.
    - No Kafka messages or Iceberg files are accessed.
"""

import os

import psycopg


def main():
    """Validate PostgreSQL connectivity and registry availability."""

    print("=== SPARK -> POSTGRESQL CONNECTIVITY ===")

    # STEP 1: Read database configuration from the environment.
    # The Docker Compose env_file supplies the credentials.
    connection_config = {
        "host": os.getenv("POSTGRES_HOST", "postgres"),
        "port": int(os.getenv("POSTGRES_PORT", "5432")),
        "dbname": os.getenv(
            "POSTGRES_DB",
            "youtube_intelligence",
        ),
        "user": os.environ["POSTGRES_USER"],
        "password": os.environ["POSTGRES_PASSWORD"],
        "connect_timeout": 10,
    }

    # STEP 2: Open a connection and execute read-only queries.
    with psycopg.connect(**connection_config) as conn:
        with conn.cursor() as cursor:

            # Verify the database accepts SQL queries.
            cursor.execute("SELECT 1")
            assert cursor.fetchone()[0] == 1

            print("PostgreSQL connection: PASSED")

            # STEP 3: Verify migration 007 is available.
            cursor.execute(
                """
                SELECT to_regclass(
                    'ingestion.silver_batch_processing'
                )
                """
            )

            registry = cursor.fetchone()[0]

            assert registry is not None, (
                "Silver processing registry is missing"
            )

            print("Processing registry:", registry)
            print("Processing registry access: PASSED")

    # STEP 4: Confirm the prerequisites are satisfied.
    print("\nSPARK -> POSTGRESQL CONNECTIVITY: PASSED")


if __name__ == "__main__":
    main()
