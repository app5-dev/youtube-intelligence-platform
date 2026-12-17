"""Batched XLM-RoBERTa inference as a Spark ML pipeline stage."""

from pyspark.ml import Transformer
from pyspark.ml.functions import predict_batch_udf
from pyspark.sql import functions as F
from pyspark.sql.types import ArrayType, FloatType

from youtube_intelligence_platform.transformation.xlm_roberta import (
    LABELS, MODEL_VERSION, make_predictor,
)


class XLMRobertaSentiment(Transformer):
    """Append three class probabilities, the winning label and its score."""

    def __init__(self, batch_size=8):
        super().__init__()
        if batch_size < 1:
            raise ValueError("batch_size must be positive")
        self.batch_size = batch_size

    def _transform(self, dataset):
        predict = predict_batch_udf(
            make_predictor, return_type=ArrayType(FloatType()),
            batch_size=self.batch_size,
        )
        scores = predict(F.col("text"))
        scored = dataset.withColumn("_scores", scores)
        labels = F.array(*[F.lit(label) for label in LABELS])
        return (
            scored.withColumn("confidence", F.array_max("_scores"))
            .withColumn("sentiment", F.element_at(
                labels, F.expr("CAST(array_position(_scores, confidence) AS INT)"),
            ))
            .withColumn("negative", F.col("_scores")[0])
            .withColumn("neutral", F.col("_scores")[1])
            .withColumn("positive", F.col("_scores")[2])
            .withColumn("model_version", F.lit(MODEL_VERSION))
            .drop("_scores")
        )
