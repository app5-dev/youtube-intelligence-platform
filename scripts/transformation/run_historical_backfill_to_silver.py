
"""
YouTube Bronze-to-Silver Pipeline.

Purpose:
    Read initial YouTube Bronze batches from HDFS,
    transform and validate the records, then merge
    new videos into an Apache Iceberg Silver table.

Architecture:
    HDFS Bronze
        -> PySpark Transformation
        -> Data Quality Validation
        -> Iceberg Silver

Execution:
    Run through spark-submit with the Iceberg runtime.

Safety:
    - Never modifies Bronze files.
    - Never drops or overwrites the Silver table.
    - Stops on critical data-quality failures.
    - Uses insert-only MERGE for replay-safe ingestion.
"""

from pyspark.sql import SparkSession

from youtube_intelligence_platform.transformation.video_transformer import (
    transform_bronze_videos,
)
from youtube_intelligence_platform.transformation.data_quality import (
    validate_silver_videos,
)
from youtube_intelligence_platform.transformation.silver_writer import (
    ensure_silver_table,
    merge_silver_videos,
    SILVER_TABLE,
)


BRONZE_PATH = (
    "hdfs://namenode:8020"
    "/youtube/bronze/videos/backfill/"
    "channel_id=UCAuUUnT6oDeKwE6v1NGQxug/"
    "batch_3b875839e9a4de77162aa0ad4afd5e3bdc6946e703f04dfe37b907296c7c6d4f.json"
)

WAREHOUSE = (
    "hdfs://namenode:8020"
    "/youtube/iceberg/warehouse"
)


def create_spark_session() -> SparkSession:
    """
    Create a SparkSession configured for Iceberg.

    The Iceberg runtime JAR is provided separately
    through spark-submit --packages.
    """

    return (
        SparkSession.builder
        .appName("YouTube-Bronze-to-Silver")
        .master("local[2]")
        .config("spark.sql.session.timeZone", "UTC")
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        )
        .config(
            "spark.sql.catalog.lakehouse",
            "org.apache.iceberg.spark.SparkCatalog",
        )
        .config(
            "spark.sql.catalog.lakehouse.type",
            "hadoop",
        )
        .config(
            "spark.sql.catalog.lakehouse.warehouse",
            WAREHOUSE,
        )
        .getOrCreate()
    )


def main():
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("ERROR")

    try:
        print("=== BRONZE TO SILVER PIPELINE ===")

        # STEP 1: Read the multi-line YouTube JSON files.
        # The raw array contains the individual video objects.
        bronze = (
            spark.read
            .option("multiLine", "true")
            .option("recursiveFileLookup", "true")
            .option("pathGlobFilter", "*.json")
            .json(BRONZE_PATH)
        )

        # STEP 2: Flatten the JSON and normalize the fields.
        silver = transform_bronze_videos(bronze)

        # STEP 3: Validate the transformed records.
        # This executes the previously tested quality rules.
        metrics = validate_silver_videos(silver)

        print("\n=== DATA QUALITY ===")

        for name, value in metrics.items():
            print(f"{name}: {value}")

        # Optional YouTube statistics may be NULL.
        # Only critical failures stop the pipeline.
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

        if failures:
            raise ValueError(
                f"Data quality validation failed: {failures}"
            )

        if metrics["total_records"] == 0:
            raise ValueError(
                "Bronze input contains no video records"
            )

        print("\nDATA QUALITY: PASSED")

        # STEP 4: Create the Iceberg namespace and table,
        # while preserving any existing table.
        ensure_silver_table(spark)

        # STEP 5: Count the rows before the merge.
        before = spark.table(SILVER_TABLE).count()

        # STEP 6: Persist new videos.
        merge_silver_videos(spark, silver)

        # STEP 7: Read the table after the commit.
        after = spark.table(SILVER_TABLE).count()

        print("\n=== ICEBERG SILVER RESULTS ===")
        print("Incoming Bronze records:", metrics["total_records"])
        print("Silver rows before:", before)
        print("Silver rows after:", after)
        print("New rows:", after - before)

        # STEP 8: Read a sample from persistent Silver.
        spark.sql(
            f"""
            SELECT
                video_id,
                channel_title,
                title,
                view_count,
                comment_count
            FROM {SILVER_TABLE}
            ORDER BY video_id
            LIMIT 10
            """
        ).show(truncate=45)

        print("\nBRONZE TO SILVER PIPELINE: PASSED")

    finally:
        # Release the Spark session even if validation
        # or an Iceberg transaction fails.
        spark.stop()


if __name__ == "__main__":
    main()
