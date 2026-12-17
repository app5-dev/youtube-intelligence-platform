
"""Read and validate a real HDFS Bronze comment batch using Spark.

Read-only integration test. No Iceberg writes are performed.
"""

import argparse
import re

from pyspark.sql import SparkSession

from youtube_intelligence_platform.transformation.comment_transformer import (
    COMMENT_SCHEMA,
    transform_bronze_comments,
    validate_silver_comments,
)


BATCH_PATTERN = re.compile(r"^[0-9a-f]{64}$")

STORAGE_PATTERN = re.compile(
    r"^comments/initial/"
    r"channel_id=[A-Za-z0-9_-]+/"
    r"video_id=[A-Za-z0-9_-]+/"
    r"batch_([0-9a-f]{64})\.json$"
)


def main():
    """Validate one real comment batch in Spark."""

    parser = argparse.ArgumentParser()
    parser.add_argument("--batch-id", required=True)
    parser.add_argument("--storage-key", required=True)
    parser.add_argument("--expected-count", type=int, required=True)

    args = parser.parse_args()

    if not BATCH_PATTERN.fullmatch(args.batch_id):
        raise ValueError("Invalid batch ID")

    match = STORAGE_PATTERN.fullmatch(args.storage_key)

    if match is None or match.group(1) != args.batch_id:
        raise ValueError("Storage path does not match batch ID")

    if args.expected_count <= 0:
        raise ValueError("Expected count must be positive")

    spark = (
        SparkSession.builder
        .appName("YouTube-Comment-Bronze-Silver-Validation")
        .getOrCreate()
    )

    try:
        hdfs_path = (
            "hdfs://namenode:8020/youtube/bronze/"
            + args.storage_key
        )

        print("BATCH:", args.batch_id)
        print("HDFS:", hdfs_path)

        bronze = (
            spark.read
            .schema(COMMENT_SCHEMA)
            .option("multiLine", "true")
            .json(hdfs_path)
        )

        # Verify metadata, not just the number of output rows.
        metadata = bronze.select("metadata.*").collect()

        if len(metadata) != 1:
            raise ValueError("Expected exactly one Bronze envelope")

        meta = metadata[0]

        if (
            meta["batch_id"] != args.batch_id
            or meta["operation"] != "comments_initial"
            or meta["record_count"] != args.expected_count
        ):
            raise ValueError("Bronze metadata mismatch")

        silver = transform_bronze_comments(bronze)

        silver = validate_silver_comments(
            silver,
            expected_count=args.expected_count,
        )

        print("\n=== SILVER SCHEMA ===")
        silver.printSchema()

        print("\n=== SAMPLE RECORDS ===")
        silver.select(
            "comment_id",
            "video_id",
            "comment_type",
            "like_count",
            "reply_count",
        ).show(5, truncate=False)

        print("\nSPARK COMMENT TRANSFORMATION: PASSED")
        print("Record count:", silver.count())

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
