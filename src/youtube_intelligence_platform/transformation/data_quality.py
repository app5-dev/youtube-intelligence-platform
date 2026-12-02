
"""
Data Quality Validation for YouTube Silver Videos.

Purpose:
    Validate the completeness, consistency, and uniqueness
    of transformed video records before writing to Iceberg.

Input:
    A PySpark DataFrame produced by video_transformer.py.

Output:
    A dictionary containing validation metrics.

Behavior:
    - Does not modify the input DataFrame.
    - Does not write data to HDFS or Iceberg.
    - Reports missing optional metrics separately.
"""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def validate_silver_videos(df: DataFrame) -> dict:
    """Calculate data quality metrics for video records."""

    # STEP 1: Check required identifiers and attributes.
    invalid_video_id = (
        F.col("video_id").isNull()
        | (F.trim(F.col("video_id")) == "")
    )

    invalid_title = (
        F.col("title").isNull()
        | (F.trim(F.col("title")) == "")
    )

    # STEP 2: Check channel consistency.
    # Both values must exist and match.
    channel_mismatch = (
        F.col("channel_id").isNull()
        | F.col("batch_channel_id").isNull()
        | (F.col("channel_id") != F.col("batch_channel_id"))
    )

    # STEP 3: Check for invalid negative statistics.
    # NULL values are tracked separately because some
    # YouTube statistics may legitimately be unavailable.
    negative_statistics = (
        (F.col("view_count") < 0)
        | (F.col("like_count") < 0)
        | (F.col("comment_count") < 0)
    )

    # STEP 4: Aggregate quality metrics.
    # The coalesce prevents NULL aggregation results.
    conditions = {
        "invalid_video_ids": invalid_video_id,
        "missing_titles": invalid_title,
        "channel_mismatches": channel_mismatch,
        "missing_published_at": F.col("published_at").isNull(),
        "missing_ingested_at": F.col("ingested_at").isNull(),
        "negative_statistics": negative_statistics,
        "missing_view_counts": F.col("view_count").isNull(),
        "missing_like_counts": F.col("like_count").isNull(),
        "missing_comment_counts": F.col("comment_count").isNull(),
    }

    expressions = [F.count("*").alias("total_records")]

    for name, condition in conditions.items():
        expressions.append(
            F.count(
                F.when(condition, F.lit(1))
            ).alias(name)
        )

    metrics = df.agg(*expressions).first().asDict()

    # STEP 5: Check uniqueness of video IDs.
    # An ID appearing more than once is counted as
    # one duplicated key, regardless of its frequency.
    metrics["duplicate_video_ids"] = (
        df.groupBy("video_id")
        .count()
        .filter(F.col("count") > 1)
        .count()
    )

    # STEP 6: Return metrics without changing the data.
    return metrics
