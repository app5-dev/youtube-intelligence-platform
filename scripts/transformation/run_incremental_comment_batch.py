
"""Persist one validated Bronze comment batch into Iceberg Silver.

Pipeline:
    HDFS Bronze JSON
        -> PySpark transformation
        -> Data quality validation
        -> Iceberg MERGE (insert-only)

The job is safe to rerun for the same batch:
existing comment IDs are not inserted again.

The warehouse must be the same one used by Silver Videos.
"""

import argparse
import re

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from youtube_intelligence_platform.transformation.comment_transformer import (
    COMMENT_SCHEMA,
    transform_bronze_comments,
    validate_silver_comments,
)


BATCH_RE = re.compile(r"^[a-f0-9]{64}$")

STORAGE_RE = re.compile(
    r"^comments/initial/"
    r"channel_id=([A-Za-z0-9_-]+)/"
    r"video_id=([A-Za-z0-9_-]+)/"
    r"batch_([a-f0-9]{64})\.json$"
)

TABLE = "lakehouse.silver.comments"
VIDEO_TABLE = "lakehouse.silver.videos"


def parse_args():
    """Parse validated command-line arguments."""
    parser = argparse.ArgumentParser(
        description="Bronze Comments to Iceberg Silver"
    )

    parser.add_argument("--batch-id", required=True)
    parser.add_argument("--storage-key", required=True)
    parser.add_argument(
        "--expected-count", type=int, required=True
    )
    parser.add_argument(
        "--warehouse", required=True,
        help="Existing HDFS Iceberg warehouse URI",
    )

    args = parser.parse_args()

    match = STORAGE_RE.fullmatch(args.storage_key)

    if not BATCH_RE.fullmatch(args.batch_id):
        raise ValueError("Invalid batch ID")

    if not match or match.group(3) != args.batch_id:
        raise ValueError("Invalid Bronze storage key")

    if args.expected_count <= 0:
        raise ValueError("Expected count must be positive")

    if not args.warehouse.startswith("hdfs://"):
        raise ValueError("Warehouse must be an HDFS URI")

    return args, match.group(1), match.group(2)


def create_spark(warehouse):
    """Configure Spark with the existing HDFS Iceberg catalog."""
    return (
        SparkSession.builder
        .appName("YouTube-Silver-Comments")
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
            warehouse,
        )
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )


def ensure_table(spark):
    """Create the Silver comments table if it does not exist."""

    spark.sql(
        """
        CREATE NAMESPACE IF NOT EXISTS lakehouse.silver
        """
    )

    spark.sql(
        """
        CREATE TABLE IF NOT EXISTS lakehouse.silver.comments (
            comment_id STRING,
            video_id STRING,
            channel_id STRING,
            parent_comment_id STRING,
            text_original STRING,
            author_channel_id STRING,
            published_at TIMESTAMP,
            updated_at TIMESTAMP,
            like_count BIGINT,
            reply_count BIGINT,
            comment_type STRING,
            batch_id STRING,
            ingested_at TIMESTAMP
        )
        USING iceberg
        TBLPROPERTIES (
            'format-version' = '2',
            'write.format.default' = 'parquet'
        )
        """
    )


def main():
    """Read, validate and merge one batch into Iceberg."""
    args, channel_id, video_id = parse_args()

    spark = create_spark(args.warehouse)

    try:
        spark.sparkContext.setLogLevel("WARN")

        # Safety check: this warehouse must already contain
        # our working Silver Videos table.
        if not spark.catalog.tableExists(VIDEO_TABLE):
            raise RuntimeError(
                "Existing Silver Videos table not found. "
                "Verify the warehouse configuration."
            )

        hdfs_path = (
            "hdfs://namenode:8020/youtube/bronze/"
            + args.storage_key
        )

        print("BATCH:", args.batch_id, flush=True)
        print("SOURCE:", hdfs_path, flush=True)

        # STEP 1: Read the immutable Bronze JSON envelope.
        bronze = (
            spark.read
            .schema(COMMENT_SCHEMA)
            .option("multiLine", "true")
            .json(hdfs_path)
        )

        metadata = bronze.select(
            "metadata.*"
        ).collect()

        if len(metadata) != 1:
            raise ValueError(
                "Expected exactly one Bronze document"
            )

        meta = metadata[0]

        if (
            meta["batch_id"] != args.batch_id
            or meta["channel_id"] != channel_id
            or meta["video_id"] != video_id
            or meta["operation"] != "comments_initial"
            or meta["record_count"] != args.expected_count
        ):
            raise ValueError("Bronze metadata mismatch")

        # STEP 2: Transform raw nested threads into rows.
        silver = transform_bronze_comments(bronze)

        # STEP 3: Validate count, IDs, text and timestamps.
        silver = validate_silver_comments(
            silver,
            expected_count=args.expected_count,
        )

        # Ensure the transformed rows match this exact batch.
        unexpected_rows = silver.filter(
            (F.col("batch_id") != args.batch_id)
            | (F.col("channel_id") != channel_id)
            | (F.col("video_id") != video_id)
        )

        if unexpected_rows.limit(1).count() > 0:
            raise ValueError(
                "Silver batch identity mismatch"
            )

        # STEP 4: Create the Iceberg table.
        ensure_table(spark)

        before = spark.table(TABLE).count()

        # STEP 5: Register the validated DataFrame as a
        # temporary SQL view for the Iceberg MERGE.
        silver.createOrReplaceTempView(
            "silver_comments_batch"
        )

        # Insert-only semantics:
        # existing comments are preserved during a replay.
        spark.sql(
            """
            MERGE INTO lakehouse.silver.comments AS target
            USING silver_comments_batch AS source
            ON target.comment_id = source.comment_id
            WHEN NOT MATCHED THEN INSERT *
            """
        )

        # STEP 6: Verify the persisted records.
        after = spark.table(TABLE).count()

        batch_count = (
            spark.table(TABLE)
            .filter(F.col("batch_id") == args.batch_id)
            .count()
        )

        if batch_count != args.expected_count:
            raise RuntimeError(
                "Silver batch persistence verification failed: "
                f"expected={args.expected_count}, "
                f"actual={batch_count}"
            )

        print()
        print("SILVER COMMENTS ICEBERG: PASSED")
        print("Rows before:", before)
        print("Rows after:", after)
        print("Rows for batch:", batch_count)
        print("Iceberg table:", TABLE)

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
