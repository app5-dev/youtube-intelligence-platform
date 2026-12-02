

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


from youtube_intelligence_platform.transformation.video_transformer import (
    transform_bronze_videos,
)


BRONZE_PATH = (
    "hdfs://namenode:8020"
    "/youtube/bronze/videos/initial"
)


def main():
    spark = (
        SparkSession.builder
        .appName("Silver-Video-Transformer-Test")
        .master("local[2]")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    try:
        print("=== SILVER VIDEO TRANSFORMER TEST ===")

        bronze = (
            spark.read
            .option("multiLine", "true")
            .option("recursiveFileLookup", "true")
            .option("pathGlobFilter", "*.json")
            .json(BRONZE_PATH)
        )

        silver = transform_bronze_videos(bronze)

        silver.printSchema()

        silver.select(
            "video_id",
            "channel_title",
            "title",
            "view_count",
            "published_at",
            "batch_id",
        ).show(10, truncate=35)

        total = silver.count()

        invalid_ids = silver.filter(
            F.col("video_id").isNull()
            | (F.trim("video_id") == "")
        ).count()

        duplicate_ids = (
            silver.groupBy("video_id")
            .count()
            .filter(F.col("count") > 1)
            .count()
        )

        channel_mismatches = silver.filter(
            F.col("channel_id") != F.col("batch_channel_id")
        ).count()

        print("Total records:", total)
        print("Invalid video IDs:", invalid_ids)
        print("Duplicate video IDs:", duplicate_ids)
        print("Channel mismatches:", channel_mismatches)

        assert total == bronze.select(
            F.explode("raw")
        ).count()

        assert invalid_ids == 0

        print("SILVER TRANSFORMER TEST: PASSED")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
