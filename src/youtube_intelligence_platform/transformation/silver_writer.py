
"""
Apache Iceberg Silver Writer.

Purpose:
    Persist validated YouTube video records into an
    Apache Iceberg table stored in HDFS.

Table:
    lakehouse.silver.videos

Write strategy:
    INSERT ONLY when video_id does not already exist.

Guarantees within a single-writer execution:
    - Replaying the same input does not duplicate rows.
    - Existing video records are not overwritten.
    - Data is committed through Iceberg transactions.

Important:
    This initial implementation does not update existing
    YouTube statistics. That requires a separate policy.
"""

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F


SILVER_TABLE = "lakehouse.silver.videos"
SILVER_NAMESPACE = "lakehouse.silver"


def ensure_silver_table(spark: SparkSession) -> None:
    """
    Create the Iceberg namespace and video table
    if they do not already exist.

    Existing tables and records are preserved.
    """

    # STEP 1: Create the logical Silver namespace.
    spark.sql(
        f"CREATE NAMESPACE IF NOT EXISTS {SILVER_NAMESPACE}"
    )

    # STEP 2: Create an Iceberg table with an explicit schema.
    # The column names and types match video_transformer.py.
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {SILVER_TABLE} (
            video_id STRING,
            channel_id STRING,
            channel_title STRING,
            title STRING,
            description STRING,
            published_at TIMESTAMP,
            category_id STRING,
            tags ARRAY<STRING>,
            duration_iso8601 STRING,
            definition STRING,
            view_count BIGINT,
            like_count BIGINT,
            comment_count BIGINT,
            batch_id STRING,
            batch_channel_id STRING,
            ingested_at TIMESTAMP
        )
        USING iceberg
        TBLPROPERTIES (
            'format-version' = '2'
        )
        """
    )


def merge_silver_videos(
    spark: SparkSession,
    videos: DataFrame,
) -> None:
    """
    Insert new video IDs into the Silver table.

    Preconditions:
        - videos contains the expected Silver columns.
        - video_id is non-null and unique in the input.
        - Data-quality checks have passed.
        - A single pipeline writer is active.

    Existing video IDs are left unchanged.
    """

    # STEP 1: Verify uniqueness before executing MERGE.
    # A duplicate source key would make the intended
    # one-row-per-video semantics ambiguous.
    duplicate_exists = (
        videos.groupBy("video_id")
        .count()
        .filter(F.col("count") > 1)
        .limit(1)
        .count()
    )

    if duplicate_exists:
        raise ValueError(
            "Duplicate video_id values detected in "
            "the incoming Silver DataFrame"
        )

    # STEP 2: Reject missing video identifiers.
    invalid_exists = videos.filter(
        F.col("video_id").isNull()
        | (F.trim(F.col("video_id")) == "")
    ).limit(1).count()

    if invalid_exists:
        raise ValueError(
            "Cannot write videos with invalid video_id"
        )

    # STEP 3: Register the incoming DataFrame as a
    # temporary Spark SQL view.
    videos.createOrReplaceTempView(
        "incoming_silver_videos"
    )

    # STEP 4: Insert only video IDs not present in Silver.
    #
    # WHEN NOT MATCHED ensures a replay doesn't append
    # another copy of a video already stored in Iceberg.
    #
    # Existing rows are not updated during initial ingestion.
    spark.sql(
        f"""
        MERGE INTO {SILVER_TABLE} AS target
        USING incoming_silver_videos AS source
        ON target.video_id = source.video_id
        WHEN NOT MATCHED THEN INSERT *
        """
    )
