
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    explode,
    input_file_name,
    size,
    sum as spark_sum,
)

BRONZE_PATH = (
    "hdfs://namenode:8020"
    "/youtube/bronze/videos/initial"
)


def main():
    spark = (
        SparkSession.builder
        .appName("Bronze-DataFrame-Validation")
        .master("local[2]")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    try:
        print("=== BRONZE DATAFRAME VALIDATION ===")

        # Read each multi-line JSON file as one batch.
        batches = (
            spark.read
            .option("multiLine", "true")
            .option("recursiveFileLookup", "true")
            .option("pathGlobFilter", "*.json")
            .json(BRONZE_PATH)
            .withColumn("file_path", input_file_name())
        )

        print("\n=== COMPLETE SPARK SCHEMA ===")
        batches.printSchema()

        print("\n=== BATCH INFORMATION ===")

        batch_info = batches.select(
            col("metadata.batch_id").alias("batch_id"),
            col("metadata.channel_id").alias("channel_id"),
            col("metadata.record_count").cast("long")
                .alias("expected_count"),
            size("raw").alias("actual_count"),
            col("file_path"),
        )

        batch_info.show(truncate=False)

        print("Number of batches:", batch_info.count())

        # Verify record counts match batch metadata.
        mismatches = batch_info.filter(
            col("expected_count").isNull()
            | col("actual_count").isNull()
            | (col("expected_count") != col("actual_count"))
        ).count()

        assert mismatches == 0, (
            f"{mismatches} batches have inconsistent counts"
        )

        # Convert array elements into individual video rows.
        videos = batches.select(
            col("metadata.batch_id").alias("batch_id"),
            col("metadata.channel_id").alias("batch_channel_id"),
            explode("raw").alias("video"),
        )

        print("\n=== TOTAL VIDEO RECORDS ===")
        print("Video records:", videos.count())

        print("\n=== NESTED VIDEO SCHEMA ===")
        videos.printSchema()

        print("\n=== VIDEO IDENTIFIERS ===")
        videos.select(
            "batch_id",
            "batch_channel_id",
            col("video.id").alias("video_id"),
        ).show(20, truncate=False)

        print("\n=== VIDEOS PER CHANNEL ===")
        videos.groupBy("batch_channel_id").count().show(
            truncate=False
        )

        expected_total = batch_info.agg(
            spark_sum("expected_count")
        ).first()[0]

        assert videos.count() == expected_total

        print("\nBRONZE DATAFRAME VALIDATION: PASSED")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
