
"""
Integration Test: YouTube Silver Data Quality.

Purpose:
    Read real Bronze video batches from HDFS,
    transform them into Silver-ready records,
    and assess their data quality.

This test does not write any data.
"""

from pyspark.sql import SparkSession

from youtube_intelligence_platform.transformation.video_transformer import (
    transform_bronze_videos,
)
from youtube_intelligence_platform.transformation.data_quality import (
    validate_silver_videos,
)


BRONZE_PATH = (
    "hdfs://namenode:8020"
    "/youtube/bronze/videos/initial"
)


def main():
    # STEP 1: Create the Spark session.
    spark = (
        SparkSession.builder
        .appName("YouTube-Silver-Data-Quality-Test")
        .master("local[2]")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    try:
        # STEP 2: Read the real Bronze batches.
        bronze = (
            spark.read
            .option("multiLine", "true")
            .option("recursiveFileLookup", "true")
            .option("pathGlobFilter", "*.json")
            .json(BRONZE_PATH)
        )

        # STEP 3: Convert nested YouTube JSON to flat rows.
        silver = transform_bronze_videos(bronze)

        # STEP 4: Calculate all data quality metrics.
        metrics = validate_silver_videos(silver)

        print("\n=== SILVER DATA QUALITY REPORT ===")

        for name, value in metrics.items():
            print(f"{name}: {value}")

        # STEP 5: Define blocking validation rules.
        # Missing optional metrics do not block the pipeline.
        critical_checks = [
            "invalid_video_ids",
            "missing_titles",
            "channel_mismatches",
            "missing_published_at",
            "missing_ingested_at",
            "negative_statistics",
            "duplicate_video_ids",
        ]

        failures = {
            name: metrics[name]
            for name in critical_checks
            if metrics[name] > 0
        }

        # STEP 6: Fail explicitly if critical errors exist.
        assert not failures, (
            f"Critical data quality failures: {failures}"
        )

        print("\nSILVER DATA QUALITY: PASSED")

    finally:
        # Always release the Spark session.
        spark.stop()


if __name__ == "__main__":
    main()
