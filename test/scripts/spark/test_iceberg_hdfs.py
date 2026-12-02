
"""
Apache Iceberg + HDFS Integration Test.

Purpose:
    Verify that Apache Spark can use an Iceberg Hadoop
    Catalog backed by our existing HDFS Data Lake.

This test:
    1. Starts a SparkSession with Iceberg configured.
    2. Creates an isolated test namespace.
    3. Creates an Iceberg table.
    4. Inserts one test record, if absent.
    5. Reads and validates the stored record.
    6. Inspects Iceberg snapshot metadata.

The test is idempotent for the existing test record.

Important:
    Only the test Iceberg namespace is modified.
    Existing Bronze data is never changed.
"""

from pyspark.sql import SparkSession


CATALOG = "lakehouse"
WAREHOUSE = (
    "hdfs://namenode:8020"
    "/youtube/iceberg/warehouse"
)

NAMESPACE = f"{CATALOG}.integration_tests"
TABLE = f"{NAMESPACE}.iceberg_connectivity"


def create_spark_session():
    """
    Initialize Spark with Iceberg catalog support.

    The Iceberg runtime JAR must be supplied to
    spark-submit using the --packages argument.
    """

    return (
        SparkSession.builder
        .appName("YouTube-Iceberg-HDFS-Test")
        .master("local[2]")

        # Enable Iceberg Spark SQL functionality.
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        )

        # Register an Iceberg catalog named lakehouse.
        .config(
            f"spark.sql.catalog.{CATALOG}",
            "org.apache.iceberg.spark.SparkCatalog",
        )

        # Use HDFS as the catalog storage backend.
        .config(
            f"spark.sql.catalog.{CATALOG}.type",
            "hadoop",
        )

        # Store Iceberg tables in this HDFS warehouse.
        .config(
            f"spark.sql.catalog.{CATALOG}.warehouse",
            WAREHOUSE,
        )

        .getOrCreate()
    )


def main():
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("ERROR")

    try:
        print("=== ICEBERG + HDFS TEST ===")

        # STEP 1: Create an isolated test namespace.
        spark.sql(
            f"CREATE NAMESPACE IF NOT EXISTS {NAMESPACE}"
        )

        print("Iceberg namespace: CREATED / EXISTS")

        # STEP 2: Create the test Iceberg table.
        # This table is stored inside the HDFS warehouse.
        spark.sql(
            f"""
            CREATE TABLE IF NOT EXISTS {TABLE} (
                id BIGINT,
                message STRING
            )
            USING iceberg
            """
        )

        print("Iceberg table: CREATED / EXISTS")

        # STEP 3: Check whether the test record exists.
        # This keeps repeated test executions idempotent.
        existing = spark.sql(
            f"SELECT COUNT(*) AS total "
            f"FROM {TABLE} WHERE id = 1"
        ).first()["total"]

        if existing == 0:
            spark.sql(
                f"""
                INSERT INTO {TABLE}
                VALUES (
                    1,
                    'Spark Iceberg HDFS integration passed'
                )
                """
            )

            print("Test record: INSERTED")
        else:
            print("Test record: ALREADY EXISTS")

        # STEP 4: Read and validate the persisted data.
        result = spark.sql(
            f"SELECT * FROM {TABLE} WHERE id = 1"
        )

        result.show(truncate=False)

        rows = result.collect()

        assert len(rows) == 1, (
            "Expected exactly one test record"
        )

        assert rows[0]["message"] == (
            "Spark Iceberg HDFS integration passed"
        )

        # STEP 5: Inspect Iceberg snapshot metadata.
        # Snapshots describe committed table states.
        print("\n=== ICEBERG SNAPSHOTS ===")

        spark.sql(
            f"""
            SELECT
                snapshot_id,
                operation,
                committed_at
            FROM {TABLE}.snapshots
            """
        ).show(truncate=False)

        print("\nICEBERG + HDFS TEST: PASSED")

    finally:
        # STEP 6: Release the Spark session.
        spark.stop()


if __name__ == "__main__":
    main()
