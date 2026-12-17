
"""Inspect the existing Silver schemas before Gold modelling."""

from pyspark.sql import SparkSession

WAREHOUSE = "hdfs://namenode:8020/youtube/iceberg/warehouse"

spark = (
    SparkSession.builder
    .appName("Inspect-Silver-Schemas")
    .config(
        "spark.sql.extensions",
        "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
    )
    .config(
        "spark.sql.catalog.lakehouse",
        "org.apache.iceberg.spark.SparkCatalog",
    )
    .config("spark.sql.catalog.lakehouse.type", "hadoop")
    .config("spark.sql.catalog.lakehouse.warehouse", WAREHOUSE)
    .getOrCreate()
)

try:
    spark.sparkContext.setLogLevel("ERROR")

    for table in (
        "lakehouse.silver.videos",
        "lakehouse.silver.comments",
    ):
        print(f"\n=== {table} ===", flush=True)
        df = spark.table(table)
        df.printSchema()
        print("Records:", df.count(), flush=True)

finally:
    spark.stop()
