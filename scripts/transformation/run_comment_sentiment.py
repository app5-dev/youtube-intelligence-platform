"""Run the comment pipeline using the video jobs' Iceberg Hadoop catalog."""

import argparse
import os

from pyspark.sql import SparkSession

from youtube_intelligence_platform.transformation.comment_tables import (
    GOLD, process_comments,
)


def create_session(warehouse):
    return (
        SparkSession.builder.appName("YouTube-Comment-Sentiment")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.extensions",
                "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config("spark.sql.catalog.lakehouse", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.lakehouse.type", "hadoop")
        .config("spark.sql.catalog.lakehouse.warehouse", warehouse)
        .getOrCreate()
    )


def main():
    hdfs = os.getenv("HDFS_URI", "hdfs://namenode:8020").rstrip("/")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", default=f"{hdfs}/youtube/bronze/comments")
    parser.add_argument("--warehouse", default=f"{hdfs}/youtube/iceberg/warehouse")
    parser.add_argument("--batch-size", type=int, default=8)
    args = parser.parse_args()
    if args.batch_size < 1:
        parser.error("--batch-size must be positive")

    spark = create_session(args.warehouse)
    try:
        spark.sparkContext.setLogLevel("WARN")
        process_comments(spark, args.input, args.batch_size)
        print(f"Published {GOLD}: {spark.table(GOLD).count()} videos")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
