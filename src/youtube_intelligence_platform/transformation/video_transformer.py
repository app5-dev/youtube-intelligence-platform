
from pyspark.sql import DataFrame
from pyspark.sql import functions as F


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
        F.col("video.snippet.tags").alias("tags"),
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
