"""Replayable Bronze -> Silver -> Gold comment processing (single writer)."""

from pyspark.ml import Pipeline
from pyspark.sql import Window, functions as F

from youtube_intelligence_platform.transformation.sentiment import XLMRobertaSentiment
from youtube_intelligence_platform.transformation.xlm_roberta import MODEL_VERSION

COMMENTS = "lakehouse.silver.comments"
SCORES = "lakehouse.silver.comment_sentiment"
GOLD = "lakehouse.gold.video_sentiment"

PAGE_SCHEMA = """
    video_id STRING,
    comments ARRAY<STRUCT<comment_id:STRING, parent_id:STRING, text:STRING,
                          published_at:TIMESTAMP, updated_at:TIMESTAMP>>
"""


def read_comments(spark, root):
    pages = (
        spark.read.schema(PAGE_SCHEMA)
        .option("mode", "FAILFAST")
        .option("recursiveFileLookup", "true")
        .option("pathGlobFilter", "batch_*.json")
        .json(root)
    )
    rows = (
        pages.select("video_id", F.explode("comments").alias("item"))
        .select("video_id", "item.*")
        .withColumn("text_hash", F.sha2("text", 256))
    )
    if rows.filter("""
        video_id IS NULL OR trim(video_id) = '' OR comment_id IS NULL
        OR trim(comment_id) = '' OR published_at IS NULL OR updated_at IS NULL
        OR text IS NULL
    """).limit(1).count():
        raise ValueError("Invalid comment record in Bronze")
    latest = Window.partitionBy("comment_id").orderBy(
        F.desc("updated_at"), F.desc("text_hash"),
    )
    return (
        rows.withColumn("_rank", F.row_number().over(latest))
        .filter("_rank = 1").drop("_rank")
    )


def merge_comments(spark, comments):
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lakehouse.silver")
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {COMMENTS} (
            video_id STRING, comment_id STRING, parent_id STRING, text STRING,
            published_at TIMESTAMP, updated_at TIMESTAMP, text_hash STRING
        ) USING iceberg
    """)
    comments.createOrReplaceTempView("incoming_comments")
    spark.sql(f"""
        MERGE INTO {COMMENTS} t USING incoming_comments s
        ON t.comment_id = s.comment_id
        WHEN MATCHED AND (s.updated_at > t.updated_at OR
            (s.updated_at = t.updated_at AND s.text_hash > t.text_hash))
            THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)


def score_comments(spark, batch_size):
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {SCORES} (
            comment_id STRING, text_hash STRING, model_version STRING,
            sentiment STRING, confidence FLOAT, negative FLOAT,
            neutral FLOAT, positive FLOAT, scored_at TIMESTAMP
        ) USING iceberg
    """)
    # Compare against persisted comments so a retry after a failed inference
    # also picks up any records already merged into Silver.
    versions = spark.table(SCORES).filter(F.col("model_version") == MODEL_VERSION)
    pending = (
        spark.table(COMMENTS).filter(F.col("text").rlike(r"\S"))
        .join(versions, ["comment_id", "text_hash"], "left_anti")
        .select("comment_id", "text_hash", "text")
    )
    if pending.isEmpty():
        return

    pipeline = Pipeline(stages=[XLMRobertaSentiment(batch_size)])
    predictions = (
        pipeline.fit(pending).transform(pending)
        .select("comment_id", "text_hash", "model_version", "sentiment",
                "confidence", "negative", "neutral", "positive",
                F.current_timestamp().alias("scored_at"))
        .persist()
    )
    try:
        # Materialize once before Iceberg's multiple MERGE scans.
        predictions.count()
        predictions.createOrReplaceTempView("incoming_sentiment")
        spark.sql(f"""
            MERGE INTO {SCORES} t USING incoming_sentiment s
            ON t.comment_id = s.comment_id
            WHEN MATCHED THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *
        """)
    finally:
        predictions.unpersist()
        spark.catalog.dropTempView("incoming_sentiment")


def publish_gold(spark):
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lakehouse.gold")
    spark.sql(f"""
        CREATE OR REPLACE TABLE {GOLD} USING iceberg AS
        WITH counts AS (
            SELECT c.video_id, s.model_version,
                count(*) AS analyzed_comments,
                count(c.parent_id) AS replies,
                count_if(s.sentiment = 'positive') AS positive_count,
                count_if(s.sentiment = 'neutral') AS neutral_count,
                count_if(s.sentiment = 'negative') AS negative_count
            FROM {COMMENTS} c JOIN {SCORES} s
              ON c.comment_id = s.comment_id AND c.text_hash = s.text_hash
            WHERE s.model_version = '{MODEL_VERSION}'
            GROUP BY c.video_id, s.model_version
        )
        SELECT *,
            100.0 * positive_count / analyzed_comments AS positive_pct,
            100.0 * neutral_count / analyzed_comments AS neutral_pct,
            100.0 * negative_count / analyzed_comments AS negative_pct,
            100.0 * (positive_count - negative_count) / analyzed_comments AS net_sentiment
        FROM counts
    """)


def process_comments(spark, root, batch_size=8):
    merge_comments(spark, read_comments(spark, root))
    score_comments(spark, batch_size)
    publish_gold(spark)
