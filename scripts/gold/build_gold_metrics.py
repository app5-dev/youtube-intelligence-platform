"""Build three analytics Gold Iceberg tables from the validated Silver layer.

Grains:
    gold.video_metrics: one row per video_id.
    gold.channel_metrics: one row per channel_id.
    gold.channel_monthly_metrics: one row per channel_id, publication_month.

Metrics are calculated from available public YouTube metadata, not Analytics
viewer-retention data. Re-running is idempotent on the corresponding keys.
"""

import argparse

from pyspark.sql import SparkSession, functions as F

WAREHOUSE = "hdfs://namenode:8020/youtube/iceberg/warehouse"
VIDEO_TABLE = "lakehouse.gold.video_metrics"
CHANNEL_TABLE = "lakehouse.gold.channel_metrics"
MONTH_TABLE = "lakehouse.gold.channel_monthly_metrics"


def create_spark():
    """Use precisely the same HDFS-backed Iceberg catalog as Silver."""
    return (
        SparkSession.builder.appName("YouTube-Gold-Analytics")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config("spark.sql.catalog.lakehouse", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.lakehouse.type", "hadoop")
        .config("spark.sql.catalog.lakehouse.warehouse", WAREHOUSE)
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )


def ratio_percent(numerator, denominator):
    """Return a percentage, or NULL when the denominator is absent/zero."""
    return F.when(
        denominator.isNotNull() & (denominator > 0) & numerator.isNotNull(),
        F.round(numerator.cast("double") * F.lit(100.0) / denominator, 4),
    ).otherwise(F.lit(None).cast("double"))


def checked_source(spark):
    """Check Silver integrity before Gold construction; do not silently dedup."""
    videos = spark.table("lakehouse.silver.videos")
    comments = spark.table("lakehouse.silver.comments")
    for name, df, key in (("videos", videos, "video_id"), ("comments", comments, "comment_id")):
        if df.filter(F.col(key).isNull() | (F.trim(F.col(key)) == "")).limit(1).count():
            raise ValueError(f"Invalid {name} identifiers")
        if df.groupBy(key).count().filter("count > 1").limit(1).count():
            raise ValueError(f"Duplicate {name} identifiers")
    if comments.filter((F.col("comment_type") != "TOP_LEVEL") | F.col("comment_type").isNull()).limit(1).count():
        raise ValueError("Only TOP_LEVEL comments are supported in the MVP")
    if comments.join(videos.select("video_id"), "video_id", "left_anti").limit(1).count():
        raise ValueError("Orphan comments detected; validate Silver first")
    return videos, comments


def build_video_metrics(videos, comments):
    """Construct a single row per video with additive counts and safe rates."""
    counts = comments.groupBy("video_id").agg(
        F.count("comment_id").cast("long").alias("ingested_top_level_comments"),
        F.sum("like_count").cast("long").alias("ingested_comment_likes"),
    )
    v = (
        videos.alias("v")
        .join(counts.alias("c"), "video_id", "left")
        .select(
            F.col("video_id"), F.col("v.channel_id"), F.col("v.channel_title"),
            F.col("v.title"), F.col("v.published_at"),
            F.col("v.category_id"), F.col("v.duration_iso8601"),
            F.col("v.view_count"), F.col("v.like_count"),
            F.col("v.comment_count").alias("youtube_comment_count"),
            F.coalesce(F.col("c.ingested_top_level_comments"), F.lit(0)).cast("long").alias("ingested_top_level_comments"),
            F.col("v.batch_id").alias("source_video_batch_id"),
            F.col("v.ingested_at").alias("source_video_ingested_at"),
        )
    )
    return (
        v.withColumn("like_rate_pct", ratio_percent(F.col("like_count"), F.col("view_count")))
        .withColumn("comment_rate_pct", ratio_percent(F.col("youtube_comment_count"), F.col("view_count")))
        .withColumn(
            "engagement_rate_pct",
            ratio_percent(F.col("like_count") + F.col("youtube_comment_count"), F.col("view_count")),
        )
        .withColumn(
            "comment_coverage_proxy_pct",
            ratio_percent(F.col("ingested_top_level_comments"), F.col("youtube_comment_count")),
        )
        .withColumn(
            "average_views_per_day_since_publication",
            F.when(
                F.col("view_count").isNotNull() & F.col("published_at").isNotNull()
                & (F.to_date("published_at") <= F.current_date()),
                F.round(F.col("view_count") / F.greatest(F.datediff(F.current_date(), F.to_date("published_at")), F.lit(1)), 2),
            ).otherwise(F.lit(None).cast("double")),
        )
        .withColumn("computed_at", F.current_timestamp())
    )


def summarize(df, grouping):
    """Aggregate metrics from video rows without treating missing counts as zero."""
    g = df.groupBy(*grouping).agg(
        F.count("video_id").cast("long").alias("videos_analyzed"),
        F.sum("view_count").cast("long").alias("total_views"),
        F.sum("like_count").cast("long").alias("total_likes"),
        F.sum("youtube_comment_count").cast("long").alias("total_youtube_comments"),
        F.sum("ingested_top_level_comments").cast("long").alias("total_ingested_top_level_comments"),
        F.avg("view_count").alias("average_views_per_video"),
        F.expr("percentile_approx(view_count, 0.5)").cast("long").alias("median_views_per_video"),
        F.count("view_count").cast("long").alias("videos_with_view_count"),
        F.count("like_count").cast("long").alias("videos_with_like_count"),
        F.count("youtube_comment_count").cast("long").alias("videos_with_youtube_comment_count"),
        F.max("channel_title").alias("channel_title"),
    )
    # Aggregate percentage is a weighted rate; do not mix unknown source counts.
    # If any video has missing stats, suppress the relevant rate instead of
    # presenting a potentially misleading complete-channel estimate.
    all_views_known = F.col("videos_with_view_count") == F.col("videos_analyzed")
    all_likes_known = F.col("videos_with_like_count") == F.col("videos_analyzed")
    all_comments_known = F.col("videos_with_youtube_comment_count") == F.col("videos_analyzed")
    return (
        g.withColumn(
            "weighted_like_rate_pct",
            F.when(all_views_known & all_likes_known,
                   ratio_percent(F.col("total_likes"), F.col("total_views"))),
        )
        .withColumn(
            "weighted_engagement_rate_pct",
            F.when(all_views_known & all_likes_known & all_comments_known,
                   ratio_percent(F.col("total_likes") + F.col("total_youtube_comments"), F.col("total_views"))),
        )
        .withColumn("computed_at", F.current_timestamp())
    )


def write_gold(spark, df, table, key_columns, view_name):
    """Create an Iceberg table once, then upsert by the declared analytical grain."""
    null_key = None
    for col in key_columns:
        term = F.col(col).isNull()
        null_key = term if null_key is None else null_key | term
    if df.filter(null_key).limit(1).count():
        raise ValueError(f"Gold {table} has null keys")
    if df.groupBy(*key_columns).count().filter("count > 1").limit(1).count():
        raise ValueError(f"Gold {table} has duplicate keys")

    if not spark.catalog.tableExists(table):
        # Persist an empty table with the precise DataFrame schema.
        df.limit(0).writeTo(table).using("iceberg").tableProperty("format-version", "2").create()

    columns = df.columns
    existing_columns = set(spark.table(table).columns)
    if existing_columns != set(columns):
        raise ValueError(f"Existing Gold schema differs: {table}")

    df.select(*spark.table(table).columns).createOrReplaceTempView(view_name)
    join = " AND ".join(f"target.`{k}` = source.`{k}`" for k in key_columns)
    updates = ", ".join(f"target.`{c}` = source.`{c}`" for c in columns if c not in key_columns)
    insert_cols = ", ".join(f"`{c}`" for c in columns)
    insert_vals = ", ".join(f"source.`{c}`" for c in columns)
    spark.sql(f"""
        MERGE INTO {table} AS target
        USING {view_name} AS source ON {join}
        WHEN MATCHED THEN UPDATE SET {updates}
        WHEN NOT MATCHED THEN INSERT ({insert_cols}) VALUES ({insert_vals})
    """)
    print(f"GOLD TABLE OK: {table} ({spark.table(table).count()} rows)", flush=True)


def main():
    """Materialize Gold metrics in dependency order and validate row counts."""
    parser = argparse.ArgumentParser()
    parser.add_argument("--dry-run", action="store_true", help="Compute without writing Iceberg")
    args = parser.parse_args()
    spark = create_spark()
    try:
        spark.sparkContext.setLogLevel("ERROR")
        videos, comments = checked_source(spark)
        video_gold = build_video_metrics(videos, comments).cache()
        channel_gold = summarize(video_gold, ["channel_id"])
        # A publication cohort: current counters grouped by *publication month*,
        # NOT historical view counts measured in that month.
        monthly_source = video_gold.withColumn(
            "publication_month", F.date_format("published_at", "yyyy-MM")
        ).filter(F.col("publication_month").isNotNull())
        monthly_gold = summarize(monthly_source, ["channel_id", "publication_month"])

        print("SILVER VIDEOS:", videos.count(), flush=True)
        print("SILVER COMMENTS:", comments.count(), flush=True)
        print("GOLD VIDEO ROWS:", video_gold.count(), flush=True)
        print("GOLD CHANNEL ROWS:", channel_gold.count(), flush=True)
        print("GOLD MONTHLY ROWS:", monthly_gold.count(), flush=True)
        if args.dry_run:
            print("GOLD DRY RUN: PASSED — no writes", flush=True)
            return

        spark.sql("CREATE NAMESPACE IF NOT EXISTS lakehouse.gold")
        write_gold(spark, video_gold, VIDEO_TABLE, ["video_id"], "incoming_gold_videos")
        write_gold(spark, channel_gold, CHANNEL_TABLE, ["channel_id"], "incoming_gold_channels")
        write_gold(spark, monthly_gold, MONTH_TABLE,
                   ["channel_id", "publication_month"], "incoming_gold_months")
        if spark.table(VIDEO_TABLE).count() != videos.count():
            raise RuntimeError("Gold video count does not match Silver")
        print("GOLD ANALYTICS: PASSED", flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
