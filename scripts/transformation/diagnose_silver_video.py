
"""Diagnose missing video references between Silver tables.

Read-only diagnostic:
- Check whether a target video exists in Silver Videos.
- Check its associated Silver Comments.
- Display known Silver video IDs.
"""

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


WAREHOUSE = "hdfs://namenode:8020/youtube/iceberg/warehouse"
VIDEO_ID = "8WWrNbHvd44"


def main():
    """Inspect one missing video reference."""
    spark = (
        SparkSession.builder
        .appName("YouTube-Silver-Video-Diagnostic")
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
        .getOrCreate()
    )

    try:
        spark.sparkContext.setLogLevel("ERROR")

        videos = spark.table("lakehouse.silver.videos")
        comments = spark.table("lakehouse.silver.comments")

        print("\n=== VIDEO SCHEMA ===")
        videos.printSchema()

        print("\n=== TARGET VIDEO IN SILVER ===")
        videos.filter(
            F.col("video_id") == VIDEO_ID
        ).show(truncate=False)

        print("\n=== COMMENTS FOR TARGET VIDEO ===")
        comments.filter(
            F.col("video_id") == VIDEO_ID
        ).groupBy("video_id", "channel_id").count().show(
            truncate=False
        )

        print("\n=== AVAILABLE SILVER VIDEO IDS ===")
        videos.select("video_id").show(100, truncate=False)

        print("\nDIAGNOSTIC COMPLETED")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
