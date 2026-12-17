
"""Validate Silver Iceberg tables before Gold and NLP integration.

Checks:
    - Required columns and null identifiers.
    - Unique video_id and comment_id.
    - All comments are TOP_LEVEL in the current MVP.
    - Valid timestamps and nonnegative engagement counters.
    - Referential consistency between comments and videos.
    - Batch lineage statistics.

This job is read-only. It does not alter Iceberg tables,
PostgreSQL processing state, or Kafka offsets.
"""

import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


WAREHOUSE = "hdfs://namenode:8020/youtube/iceberg/warehouse"
VIDEOS = "lakehouse.silver.videos"
COMMENTS = "lakehouse.silver.comments"


def create_spark():
    """Use the same Hadoop Iceberg catalog as the ingestion jobs."""
    return (
        SparkSession.builder
        .appName("YouTube-Silver-Final-Validation")
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions."
            "IcebergSparkSessionExtensions",
        )
        .config(
            "spark.sql.catalog.lakehouse",
            "org.apache.iceberg.spark.SparkCatalog",
        )
        .config("spark.sql.catalog.lakehouse.type", "hadoop")
        .config(
            "spark.sql.catalog.lakehouse.warehouse",
            WAREHOUSE,
        )
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )


def validate(spark):
    """Run Silver integrity checks and return failure count."""
    failures = 0

    def check(name, condition, detail=""):
        """Display a check and track failures."""
        nonlocal failures
        passed = bool(condition)
        state = "PASS" if passed else "FAIL"
        print(f"[{state}] {name} {detail}", flush=True)
        if not passed:
            failures += 1

    print("\n=== SILVER VALIDATION ===", flush=True)

    # Confirm that both analytical tables exist.
    videos_exists = spark.catalog.tableExists(VIDEOS)
    comments_exists = spark.catalog.tableExists(COMMENTS)

    check("Videos table exists", videos_exists)
    check("Comments table exists", comments_exists)

    if not videos_exists or not comments_exists:
        return failures

    videos = spark.table(VIDEOS)
    comments = spark.table(COMMENTS)

    video_columns = set(videos.columns)
    comment_columns = set(comments.columns)

    required_video = {"video_id"}
    required_comment = {
        "comment_id",
        "video_id",
        "channel_id",
        "parent_comment_id",
        "text_original",
        "published_at",
        "updated_at",
        "like_count",
        "reply_count",
        "comment_type",
        "batch_id",
        "ingested_at",
    }

    check(
        "Videos required columns",
        required_video.issubset(video_columns),
    )
    check(
        "Comments required columns",
        required_comment.issubset(comment_columns),
    )

    if (
        not required_video.issubset(video_columns)
        or not required_comment.issubset(comment_columns)
    ):
        return failures

    video_count = videos.count()
    comment_count = comments.count()

    print("\n=== VOLUMES ===")
    print("Videos:", video_count)
    print("Comments:", comment_count)

    check("Videos not empty", video_count > 0)
    check("Comments not empty", comment_count > 0)

    # Primary logical identifiers must be present and unique.
    video_nulls = videos.filter(
        F.col("video_id").isNull()
        | (F.length(F.trim("video_id")) == 0)
    ).count()

    comment_nulls = comments.filter(
        F.col("comment_id").isNull()
        | (F.length(F.trim("comment_id")) == 0)
    ).count()

    unique_videos = videos.select("video_id").distinct().count()
    unique_comments = comments.select("comment_id").distinct().count()

    check("No missing video IDs", video_nulls == 0)
    check("No missing comment IDs", comment_nulls == 0)
    check("Unique video IDs", unique_videos == video_count)
    check(
        "Unique comment IDs",
        unique_comments == comment_count,
    )

    # MVP scope: only top-level comments, no replies yet.
    invalid_types = comments.filter(
        F.col("comment_type").isNull()
        | (F.col("comment_type") != "TOP_LEVEL")
        | F.col("parent_comment_id").isNotNull()
    ).count()

    check("Only TOP_LEVEL comments", invalid_types == 0)

    # Original text must be preserved for downstream NLP.
    missing_text = comments.filter(
        F.col("text_original").isNull()
        | (F.length(F.trim("text_original")) == 0)
    ).count()

    check("Valid comment text", missing_text == 0)

    # Validate numeric engagement fields.
    invalid_engagement = comments.filter(
        F.col("like_count").isNull()
        | (F.col("like_count") < 0)
        | F.col("reply_count").isNull()
        | (F.col("reply_count") < 0)
    ).count()

    check(
        "Nonnegative engagement metrics",
        invalid_engagement == 0,
    )

    # All timestamps must have been parsed successfully.
    missing_timestamps = comments.filter(
        F.col("published_at").isNull()
        | F.col("updated_at").isNull()
        | F.col("ingested_at").isNull()
    ).count()

    check("Valid comment timestamps", missing_timestamps == 0)

    # Every Silver comment needs traceable origin metadata.
    missing_lineage = comments.filter(
        F.col("batch_id").isNull()
        | (F.length(F.trim("batch_id")) == 0)
        | F.col("video_id").isNull()
        | (F.length(F.trim("video_id")) == 0)
        | F.col("channel_id").isNull()
        | (F.length(F.trim("channel_id")) == 0)
    ).count()

    check("Valid Bronze lineage", missing_lineage == 0)

    # Logical referential consistency:
    # a comment's video_id should exist in Silver Videos.
    known_video_ids = (
        videos
        .select("video_id")
        .distinct()
    )

    orphan_comments = (
        comments
        .join(known_video_ids, on="video_id", how="left_anti")
    )

    orphan_count = orphan_comments.count()

    print("\n=== RELATIONSHIP CHECK ===")
    print("Comments without matching Silver video:", orphan_count)

    # Report separately: videos might be ingested into Bronze
    # but not yet processed in Silver.
    if orphan_count:
        orphan_comments.select(
            "video_id",
            "comment_id",
            "channel_id",
        ).show(10, truncate=False)

    check(
        "Every comment references a Silver video",
        orphan_count == 0,
    )

    print("\n=== BATCH LINEAGE ===")

    comments.groupBy("batch_id").agg(
        F.count("*").alias("comments")
    ).orderBy("batch_id").show(100, truncate=False)

    print("\n=== COMMENT TYPE DISTRIBUTION ===")

    comments.groupBy("comment_type").count().show(
        truncate=False
    )

    print("\n=== RESULT ===")

    if failures == 0:
        print("SILVER FINAL VALIDATION: PASSED")
    else:
        print(
            f"SILVER FINAL VALIDATION: FAILED "
            f"({failures} checks)",
        )

    return failures


def main():
    """Start Spark, execute validations, and return exit status."""
    spark = create_spark()

    try:
        spark.sparkContext.setLogLevel("ERROR")
        failures = validate(spark)
        return 0 if failures == 0 else 1
    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())
