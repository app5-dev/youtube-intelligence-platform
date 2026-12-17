"""Score the existing Silver comments with the team's XLM-RoBERTa model.

Reads lakehouse.silver.comments (without modifying it), persists model predictions
in lakehouse.silver.comment_sentiment, and refreshes the video-level Gold table.

Intended for the existing Docker Spark 3.5 / Iceberg Hadoop catalog.
"""
import argparse
import os
import sys

# The project modules are mounted read-only in the Spark container.
SOURCE_ROOT = os.getenv("YOUTUBE_SOURCE_ROOT", "/opt/spark/src")
if SOURCE_ROOT not in sys.path:
    sys.path.insert(0, SOURCE_ROOT)

from pyspark.ml import Pipeline
from pyspark.sql import SparkSession, functions as F

from youtube_intelligence_platform.transformation.sentiment import XLMRobertaSentiment
from youtube_intelligence_platform.transformation.xlm_roberta import MODEL_VERSION

COMMENTS = "lakehouse.silver.comments"
SCORES = "lakehouse.silver.comment_sentiment"
GOLD = "lakehouse.gold.video_sentiment"
WAREHOUSE = "hdfs://namenode:8020/youtube/iceberg/warehouse"


def spark_session(warehouse: str) -> SparkSession:
    """Use the same Hadoop Iceberg catalog as the video Silver/Gold jobs."""
    return (
        SparkSession.builder.appName("YouTube-Sentiment-From-Existing-Silver")
        .config("spark.sql.session.timeZone", "UTC")
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        )
        .config("spark.sql.catalog.lakehouse", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.lakehouse.type", "hadoop")
        .config("spark.sql.catalog.lakehouse.warehouse", warehouse)
        .getOrCreate()
    )


def source_comments(spark: SparkSession):
    """Normalize the canonical Silver schema; preserve all existing Silver rows."""
    src = spark.table(COMMENTS)
    required = {"comment_id", "video_id", "text_original", "parent_comment_id"}
    missing = required - set(src.columns)
    if missing:
        raise ValueError(f"Silver comments missing columns: {sorted(missing)}")

    cleaned = (
        src.select(
            "comment_id",
            "video_id",
            F.col("parent_comment_id").alias("parent_id"),
            F.col("text_original").alias("text"),
        )
        .filter(
            F.col("comment_id").isNotNull()
            & F.col("video_id").isNotNull()
            & F.col("text").isNotNull()
            & (F.length(F.trim(F.col("text"))) > 0)
        )
        .withColumn("text_hash", F.sha2(F.col("text"), 256))
    )

    if cleaned.groupBy("comment_id").count().filter("count > 1").limit(1).count():
        raise ValueError("Duplicate comment_id in canonical Silver; stop before scoring.")
    return cleaned


def ensure_scores_table(spark: SparkSession) -> None:
    """Keep probability scores and model identity in an independent Iceberg table."""
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lakehouse.silver")
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {SCORES} (
            comment_id STRING,
            text_hash STRING,
            model_version STRING,
            sentiment STRING,
            confidence FLOAT,
            negative FLOAT,
            neutral FLOAT,
            positive FLOAT,
            scored_at TIMESTAMP
        ) USING iceberg
    """)
    required = {
        "comment_id", "text_hash", "model_version", "sentiment", "confidence",
        "negative", "neutral", "positive", "scored_at",
    }
    missing = required - set(spark.table(SCORES).columns)
    if missing:
        raise ValueError(f"Existing scores table has incompatible columns: {sorted(missing)}")


def score_missing(spark: SparkSession, comments, batch_size: int) -> None:
    """Score only missing or text-changed comments for this model version.

    A retry resumes from persisted predictions. MERGE is keyed by comment + model
    version, so a newer model version can coexist with earlier versions.
    """
    current = (
        spark.table(SCORES)
        .filter(F.col("model_version") == F.lit(MODEL_VERSION))
        .select("comment_id", "text_hash").distinct()
    )
    pending = (
        comments.join(current, ["comment_id", "text_hash"], "left_anti")
        .select("comment_id", "text_hash", "text")
    )
    pending_count = pending.count()
    print(f"PENDING COMMENTS FOR {MODEL_VERSION}: {pending_count}", flush=True)
    if pending_count == 0:
        return

    predictions = (
        Pipeline(stages=[XLMRobertaSentiment(batch_size=batch_size)])
        .fit(pending)
        .transform(pending)
        .select(
            "comment_id", "text_hash", "model_version", "sentiment",
            "confidence", "negative", "neutral", "positive",
            F.current_timestamp().alias("scored_at"),
        )
        .persist()
    )
    try:
        # Evaluate inference once: MERGE may otherwise trigger repeat model calls.
        count = predictions.count()
        if count != pending_count:
            raise ValueError(f"Inference result count mismatch: {count} != {pending_count}")
        predictions.createOrReplaceTempView("incoming_sentiment_silver")
        spark.sql(f"""
            MERGE INTO {SCORES} t
            USING incoming_sentiment_silver s
            ON t.comment_id = s.comment_id
               AND t.model_version = s.model_version
            WHEN MATCHED THEN UPDATE SET
                t.text_hash = s.text_hash,
                t.sentiment = s.sentiment,
                t.confidence = s.confidence,
                t.negative = s.negative,
                t.neutral = s.neutral,
                t.positive = s.positive,
                t.scored_at = s.scored_at
            WHEN NOT MATCHED THEN INSERT (
                comment_id, text_hash, model_version, sentiment, confidence,
                negative, neutral, positive, scored_at
            ) VALUES (
                s.comment_id, s.text_hash, s.model_version, s.sentiment, s.confidence,
                s.negative, s.neutral, s.positive, s.scored_at
            )
        """)
        print(f"PREDICTIONS MERGED: {count}", flush=True)
    finally:
        predictions.unpersist()
        spark.catalog.dropTempView("incoming_sentiment_silver")


def publish_gold(spark: SparkSession, comments) -> None:
    """Aggregate matched, current-text predictions by video and model version."""
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lakehouse.gold")
    comments.select("comment_id", "video_id", "parent_id", "text_hash").createOrReplaceTempView(
        "canonical_sentiment_comments"
    )
    try:
        # Spark SQL quotes the model version as a data value, avoiding interpolation.
        spark.sql(f"""
            CREATE OR REPLACE TABLE {GOLD} USING iceberg AS
            WITH counts AS (
                SELECT
                    c.video_id,
                    s.model_version,
                    COUNT(*) AS analyzed_comments,
                    COUNT(c.parent_id) AS replies,
                    COUNT_IF(s.sentiment = 'positive') AS positive_count,
                    COUNT_IF(s.sentiment = 'neutral') AS neutral_count,
                    COUNT_IF(s.sentiment = 'negative') AS negative_count
                FROM canonical_sentiment_comments c
                JOIN {SCORES} s
                    ON c.comment_id = s.comment_id
                   AND c.text_hash = s.text_hash
                WHERE s.model_version = '{MODEL_VERSION}'
                GROUP BY c.video_id, s.model_version
            )
            SELECT
                *,
                100.0 * positive_count / analyzed_comments AS positive_pct,
                100.0 * neutral_count / analyzed_comments AS neutral_pct,
                100.0 * negative_count / analyzed_comments AS negative_pct,
                100.0 * (positive_count - negative_count) / analyzed_comments
                    AS net_sentiment
            FROM counts
        """)
    finally:
        spark.catalog.dropTempView("canonical_sentiment_comments")


def main() -> None:
    """Run the repeatable, single-writer Silver→Sentiment→Gold pipeline."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--warehouse", default=WAREHOUSE)
    parser.add_argument("--batch-size", type=int, default=8)
    parser.add_argument("--check-only", action="store_true",
                        help="Check the source and prerequisites without writing tables.")
    args = parser.parse_args()
    if args.batch_size < 1:
        parser.error("--batch-size must be positive")

    spark = spark_session(args.warehouse)
    try:
        spark.sparkContext.setLogLevel("WARN")
        comments = source_comments(spark).cache()
        try:
            source_count = comments.count()
            print(f"CANONICAL SILVER COMMENTS: {source_count}", flush=True)
            print(f"MODEL: {MODEL_VERSION}", flush=True)
            if args.check_only:
                print("CHECK ONLY: no Iceberg tables modified", flush=True)
                return
            ensure_scores_table(spark)
            score_missing(spark, comments, args.batch_size)
            publish_gold(spark, comments)
            print(
                f"SENTIMENT SCORES: {spark.table(SCORES).count()} | "
                f"GOLD VIDEOS: {spark.table(GOLD).count()}",
                flush=True,
            )
            print("SENTIMENT PIPELINE: PASSED", flush=True)
        finally:
            comments.unpersist()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
