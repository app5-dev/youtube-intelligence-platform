
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from pyspark.sql.types import StructType


def optional_nested_col(df, column_path, data_type):
   
    # Start with the full DataFrame schema.
    current_type = df.schema

    # Check every component of the nested field path.
    for field_name in column_path.split("."):
        if not isinstance(current_type, StructType):
            return F.lit(None).cast(data_type)

        field = next(
            (item for item in current_type.fields
             if item.name == field_name),
            None,
        )

        if field is None:
            # The field is absent from the inferred schema.
            # Return NULL instead of referencing a nonexistent field.
            return F.lit(None).cast(data_type)

        current_type = field.dataType

    # The complete path exists, so return the real column.
    return F.col(column_path).cast(data_type)



def transform_bronze_videos(batches: DataFrame) -> DataFrame:
    """
    Convert Bronze YouTube batches into flat,
    typed Silver video records.

    Does not write or modify source data.
    """

    videos = batches.select(
        F.col("metadata.batch_id").alias("batch_id"),
        F.col("metadata.channel_id").alias("batch_channel_id"),
        F.col("metadata.ingested_at").alias("raw_ingested_at"),
        F.explode("raw").alias("video"),
    )

    silver = videos.select(
        F.col("video.id").alias("video_id"),
        F.col("video.snippet.channelId").alias("channel_id"),
        F.col("video.snippet.channelTitle").alias("channel_title"),
        F.col("video.snippet.title").alias("title"),
        F.col("video.snippet.description").alias("description"),
        F.to_timestamp(
            F.col("video.snippet.publishedAt")
        ).alias("published_at"),
        F.col("video.snippet.categoryId").alias("category_id"),
        optional_nested_col(
            videos,
            "video.snippet.tags",
            "array<string>",
        ).alias("tags"),
        F.col("video.contentDetails.duration").alias(
            "duration_iso8601"
        ),
        F.col("video.contentDetails.definition").alias(
            "definition"
        ),
        F.col("video.statistics.viewCount").cast("long").alias(
            "view_count"
        ),
        F.col("video.statistics.likeCount").cast("long").alias(
            "like_count"
        ),
        F.col("video.statistics.commentCount").cast("long").alias(
            "comment_count"
        ),
        F.col("batch_id"),
        F.col("batch_channel_id"),
        F.to_timestamp("raw_ingested_at").alias("ingested_at"),
    )

    return silver
