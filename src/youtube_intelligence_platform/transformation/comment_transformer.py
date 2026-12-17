
"""Transform YouTube Bronze comment threads into Silver DataFrames.

This module processes top-level comments from commentThreads.list.
It deliberately preserves the original text for downstream NLP.

It does not read HDFS, publish Kafka messages or write Iceberg.
"""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    LongType,
    StringType,
    StructField,
    StructType,
    ArrayType,
)


# Explicit schema prevents Spark from dropping fields when
# some records do not contain optional YouTube properties.
COMMENT_SCHEMA = StructType([
    StructField(
        "metadata",
        StructType([
            StructField("batch_id", StringType()),
            StructField("channel_id", StringType()),
            StructField("video_id", StringType()),
            StructField("record_count", LongType()),
            StructField("ingested_at", StringType()),
            StructField("operation", StringType()),
        ]),
    ),
    StructField(
        "raw",
        ArrayType(
            StructType([
                StructField("id", StringType()),
                StructField(
                    "snippet",
                    StructType([
                        StructField("videoId", StringType()),
                        StructField("totalReplyCount", LongType()),
                        StructField(
                            "topLevelComment",
                            StructType([
                                StructField("id", StringType()),
                                StructField(
                                    "snippet",
                                    StructType([
                                        StructField(
                                            "videoId", StringType()
                                        ),
                                        StructField(
                                            "textOriginal", StringType()
                                        ),
                                        StructField(
                                            "publishedAt", StringType()
                                        ),
                                        StructField(
                                            "updatedAt", StringType()
                                        ),
                                        StructField(
                                            "likeCount", LongType()
                                        ),
                                        StructField(
                                            "authorChannelId",
                                            StructType([
                                                StructField(
                                                    "value", StringType()
                                                ),
                                            ]),
                                        ),
                                    ]),
                                ),
                            ]),
                        ),
                    ]),
                ),
            ]),
            containsNull=False,
        ),
    ),
])


def transform_bronze_comments(bronze: DataFrame) -> DataFrame:
    """Normalize a Bronze envelope into top-level Silver comments.

    Args:
        bronze: Spark DataFrame containing columns metadata and raw
            as described by COMMENT_SCHEMA.

    Returns:
        DataFrame with one row per top-level comment.

    Notes:
        The caller must validate batch metadata and perform quality
        checks before writing this output to Iceberg.
    """

    threads = bronze.select(
        F.col("metadata.batch_id").alias("batch_id"),
        F.col("metadata.channel_id").alias("channel_id"),
        F.col("metadata.video_id").alias("video_id"),
        F.to_timestamp(
            F.col("metadata.ingested_at")
        ).alias("ingested_at"),
        F.explode(F.col("raw")).alias("thread"),
    )

    silver = threads.select(
        F.col(
            "thread.snippet.topLevelComment.id"
        ).alias("comment_id"),

        F.col("video_id"),
        F.col("channel_id"),

        F.lit(None).cast("string").alias(
            "parent_comment_id"
        ),

        F.col(
            "thread.snippet.topLevelComment.snippet.textOriginal"
        ).alias("text_original"),

        F.col(
            "thread.snippet.topLevelComment.snippet"
            ".authorChannelId.value"
        ).alias("author_channel_id"),

        F.to_timestamp(
            F.col(
                "thread.snippet.topLevelComment.snippet.publishedAt"
            )
        ).alias("published_at"),

        F.to_timestamp(
            F.col(
                "thread.snippet.topLevelComment.snippet.updatedAt"
            )
        ).alias("updated_at"),

        F.col(
            "thread.snippet.topLevelComment.snippet.likeCount"
        ).cast("long").alias("like_count"),

        F.col(
            "thread.snippet.totalReplyCount"
        ).cast("long").alias("reply_count"),

        F.lit("TOP_LEVEL").alias("comment_type"),
        F.col("batch_id"),
        F.col("ingested_at"),

        # Temporary validation field, removed after quality checks.
        F.col(
            "thread.snippet.topLevelComment.snippet.videoId"
        ).alias("_source_video_id"),
    )

    return silver


def validate_silver_comments(
    silver: DataFrame,
    expected_count: int,
) -> DataFrame:
    """Reject invalid or inconsistent batches before Iceberg writes.

    The checks are Spark actions and intentionally fail the entire
    batch rather than silently discard malformed comments.

    Args:
        silver: Result of transform_bronze_comments().
        expected_count: Record count from the validated Bronze event.

    Returns:
        Validated DataFrame without internal validation columns.
    """

    if type(expected_count) is not int or expected_count <= 0:
        raise ValueError("Invalid expected_count")

    actual_count = silver.count()

    if actual_count != expected_count:
        raise ValueError(
            f"Record count mismatch: "
            f"expected={expected_count}, actual={actual_count}"
        )

    invalid = silver.filter(
        F.col("comment_id").isNull()
        | (F.length(F.trim(F.col("comment_id"))) == 0)
        | F.col("text_original").isNull()
        | (F.length(F.trim(F.col("text_original"))) == 0)
        | F.col("published_at").isNull()
        | F.col("updated_at").isNull()
        | F.col("ingested_at").isNull()
        | F.col("video_id").isNull()
        | (F.col("video_id") != F.col("_source_video_id"))
        | F.col("like_count").isNull()
        | (F.col("like_count") < 0)
        | F.col("reply_count").isNull()
        | (F.col("reply_count") < 0)
    )

    if invalid.limit(1).count() > 0:
        raise ValueError(
            "Silver data quality validation failed"
        )

    unique_count = silver.select(
        "comment_id"
    ).distinct().count()

    if unique_count != actual_count:
        raise ValueError(
            "Duplicate comment_id found in Bronze batch"
        )

    return silver.drop("_source_video_id")
