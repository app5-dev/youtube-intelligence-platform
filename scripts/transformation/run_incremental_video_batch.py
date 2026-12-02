
"""
Incremental YouTube Bronze-to-Silver Spark Job.

Purpose:
    Process ONE HDFS Bronze JSON batch identified by its
    logical storage key and insert new videos into Iceberg.

Usage:
    spark-submit ... run_incremental_video_batch.py
        --storage-key videos/initial/channel_id=.../batch_....json
        --batch-id ...

Processing:
    1. Validate the requested HDFS storage key.
    2. Read exactly one Bronze JSON batch.
    3. Verify batch metadata and record counts.
    4. Transform video records with the existing transformer.
    5. Apply the existing Silver data quality checks.
    6. Merge new video IDs into the Iceberg Silver table.

Safety:
    - Never modifies Bronze.
    - Does not drop or overwrite Silver.
    - Does not consume Kafka or commit Kafka offsets.
    - Raises an exception if validation or writing fails.
"""

import argparse
import re

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from youtube_intelligence_platform.transformation.video_transformer import (
    transform_bronze_videos,
)
from youtube_intelligence_platform.transformation.data_quality import (
    validate_silver_videos,
)
from youtube_intelligence_platform.transformation.silver_writer import (
    SILVER_TABLE,
    ensure_silver_table,
    merge_silver_videos,
)


HDFS_ROOT = "hdfs://namenode:8020/youtube/bronze"

ICEBERG_WAREHOUSE = (
    "hdfs://namenode:8020/youtube/iceberg/warehouse"
)

# Accepted format for initial-video Bronze batches.
# Restricting paths prevents accidental reads outside
# the designated Bronze location.
STORAGE_KEY_PATTERN = re.compile(
    r"^videos/initial/channel_id=([A-Za-z0-9_-]+)/"
    r"batch_([a-f0-9]{64})\.json$"
)

# These rules must pass before writing Silver.
CRITICAL_CHECKS = (
    "invalid_video_ids",
    "missing_titles",
    "channel_mismatches",
    "missing_published_at",
    "missing_ingested_at",
    "negative_statistics",
    "duplicate_video_ids",
)


def parse_arguments():
    """Read the batch identifier and storage key from CLI."""

    parser = argparse.ArgumentParser(
        description="Process one YouTube Bronze HDFS batch"
    )

    parser.add_argument(
        "--storage-key",
        required=True,
        help="Relative HDFS storage key from the Kafka event",
    )

    parser.add_argument(
        "--batch-id",
        required=True,
        help="Expected ingestion batch identifier",
    )

    return parser.parse_args()


def validate_storage_key(storage_key, batch_id):
    """
    Validate the logical HDFS path and batch identifier.

    Only the known videos/initial layout is accepted.
    The ID in the filename must match --batch-id.
    """

    match = STORAGE_KEY_PATTERN.fullmatch(storage_key)

    if match is None:
        raise ValueError(
            f"Unsupported Bronze storage key: {storage_key}"
        )

    channel_id, filename_batch_id = match.groups()

    if filename_batch_id != batch_id:
        raise ValueError(
            "Batch ID does not match the storage key"
        )

    return channel_id


def create_spark_session():
    """Create Spark with our existing Iceberg Hadoop Catalog."""

    return (
        SparkSession.builder
        .appName("YouTube-Incremental-Bronze-to-Silver")
        .master("local[2]")
        .config("spark.sql.session.timeZone", "UTC")
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions."
            "IcebergSparkSessionExtensions",
        )
        .config(
            "spark.sql.catalog.lakehouse",
            "org.apache.iceberg.spark.SparkCatalog",
        )
        .config(
            "spark.sql.catalog.lakehouse.type",
            "hadoop",
        )
        .config(
            "spark.sql.catalog.lakehouse.warehouse",
            ICEBERG_WAREHOUSE,
        )
        .getOrCreate()
    )


def main():
    args = parse_arguments()

    # STEP 1: Validate input before accessing HDFS.
    expected_channel_id = validate_storage_key(
        args.storage_key,
        args.batch_id,
    )

    batch_path = f"{HDFS_ROOT}/{args.storage_key}"

    spark = create_spark_session()
    spark.sparkContext.setLogLevel("ERROR")

    try:
        print("=== INCREMENTAL VIDEO BATCH ===")
        print("Batch ID:", args.batch_id)
        print("HDFS path:", batch_path)

        # STEP 2: Read only the requested JSON file.
        # multiLine=True handles our metadata + raw[] format.
        bronze = (
            spark.read
            .option("multiLine", "true")
            .json(batch_path)
        )

        # There must be exactly one batch document.
        if bronze.count() != 1:
            raise ValueError(
                "Expected exactly one Bronze batch document"
            )

        # STEP 3: Verify Bronze metadata against the request.
        metadata = bronze.select(
            "metadata.batch_id",
            "metadata.channel_id",
            "metadata.record_count",
        ).first()

        if metadata.batch_id != args.batch_id:
            raise ValueError("Bronze batch ID mismatch")

        if metadata.channel_id != expected_channel_id:
            raise ValueError("Bronze channel ID mismatch")

        expected_count = metadata.record_count

        if expected_count is None or expected_count < 1:
            raise ValueError("Invalid Bronze record count")

        actual_count = bronze.select(
            F.size("raw").alias("actual_count")
        ).first()["actual_count"]

        if actual_count != expected_count:
            raise ValueError(
                "Bronze record count mismatch: "
                f"expected={expected_count}, actual={actual_count}"
            )

        print("Bronze metadata validation: PASSED")

        # STEP 4: Reuse the validated Silver transformer.
        silver = transform_bronze_videos(bronze)

        # STEP 5: Execute all existing quality checks.
        metrics = validate_silver_videos(silver)

        print("\n=== DATA QUALITY ===")

        for name, value in metrics.items():
            print(f"{name}: {value}")

        failures = {
            name: metrics[name]
            for name in CRITICAL_CHECKS
            if metrics[name] > 0
        }

        if failures:
            raise ValueError(
                f"Critical data quality failures: {failures}"
            )

        if metrics["total_records"] != expected_count:
            raise ValueError(
                "Transformed record count mismatch"
            )

        print("Data quality validation: PASSED")

        # STEP 6: Ensure the destination Iceberg table exists.
        ensure_silver_table(spark)

        before = spark.table(SILVER_TABLE).count()

        # STEP 7: Insert only video IDs not already in Silver.
        # A sequential replay must not duplicate records.
        merge_silver_videos(spark, silver)

        after = spark.table(SILVER_TABLE).count()

        print("\n=== ICEBERG RESULT ===")
        print("Batch records:", expected_count)
        print("Silver before:", before)
        print("Silver after:", after)
        print("New rows:", after - before)

        # STEP 8: Verify that all incoming IDs now exist.
        # This validates the expected effect of the merge.
        missing = (
            silver.select("video_id").distinct()
            .join(
                spark.table(SILVER_TABLE).select("video_id"),
                on="video_id",
                how="left_anti",
            )
            .count()
        )

        if missing:
            raise RuntimeError(
                f"{missing} videos are missing from Silver"
            )

        print("\nINCREMENTAL VIDEO BATCH: PASSED")

    finally:
        # Always stop Spark, including on failed validation.
        spark.stop()


if __name__ == "__main__":
    main()
