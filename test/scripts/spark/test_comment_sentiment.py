"""Local Spark/Iceberg integration test. No credentials or network required."""

import json
import sys
import tempfile
from pathlib import Path
from unittest.mock import patch

from pyspark.ml import Pipeline
from run_comment_sentiment import create_session
from youtube_intelligence_platform.transformation.sentiment import XLMRobertaSentiment
from youtube_intelligence_platform.transformation.comment_tables import (
    COMMENTS, GOLD, SCORES, process_comments,
)
from youtube_intelligence_platform.transformation.xlm_roberta import preprocess


def fixture_predictor():
    import numpy as np

    def predict(texts):
        scores = {
            "great": [0.05, 0.05, 0.9],
            "bad": [0.8, 0.1, 0.1],
            "when?": [0.1, 0.75, 0.15],
        }
        return np.asarray([scores[text] for text in texts], dtype=np.float32)

    return predict


def comment(key, text, day=1, parent=None):
    return {
        "comment_id": key, "parent_id": parent, "text": text,
        "published_at": "2026-01-01T00:00:00Z",
        "updated_at": f"2026-01-{day:02}T12:00:00Z",
    }


def write_page(path, comments):
    path.write_text(json.dumps({"video_id": "vid", "comments": comments}))


def test_pipeline(real_model=False):
    assert preprocess("@name nice 🎉 https://example.org") == "@user nice 🎉 http"
    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp) / "comments" / "video_id=vid"
        path.mkdir(parents=True)
        root = path.parent.as_uri()
        write_page(path / "batch_a.json", [
            comment("a", "great"), comment("b", "bad", parent="a"),
            comment("c", "when?"), comment("d", "   "),
        ])
        write_page(path / "batch_b.json", [comment("a", "great")])
        (path / "batch_c.json.staging-123").write_text("{")
        spark = create_session((Path(tmp) / "warehouse").as_uri())
        spark.sparkContext.setLogLevel("ERROR")
        spark.conf.set("spark.sql.shuffle.partitions", "2")
        try:
            if real_model:
                sample = spark.createDataFrame(
                    [("I love this!",), ("Terrible video.",), ("Très bien 🎉",)], ["text"],
                )
                pipeline = Pipeline(stages=[XLMRobertaSentiment(batch_size=2)])
                predictions = pipeline.fit(sample).transform(sample).collect()
                assert len(predictions) == 3
                for prediction in predictions:
                    scores = (prediction.negative, prediction.neutral, prediction.positive)
                    assert abs(sum(scores) - 1) < 1e-5
                    assert prediction.confidence == max(scores)
                    print(prediction.text, prediction.sentiment, prediction.confidence)

            with patch("youtube_intelligence_platform.transformation.sentiment."
                       "make_predictor", fixture_predictor):
                process_comments(spark, root, batch_size=2)
                assert spark.table(COMMENTS).count() == 4
                assert spark.table(SCORES).count() == 3
                row = spark.table(GOLD).first()
                assert row.analyzed_comments == 3 and row.replies == 1
                assert row.positive_count == row.negative_count == row.neutral_count == 1
                assert row.net_sentiment == 0
                before = {r.comment_id: r.scored_at for r in spark.table(SCORES).collect()}
                process_comments(spark, root)
                assert before == {r.comment_id: r.scored_at for r in spark.table(SCORES).collect()}

                write_page(path / "batch_d.json", [comment("b", "great", day=2, parent="a")])
                process_comments(spark, root)
                after = {r.comment_id: r for r in spark.table(SCORES).collect()}
                assert len(after) == 3 and after["b"].sentiment == "positive"
                assert abs(after["b"].confidence - 0.9) < 1e-6
                assert after["a"].scored_at == before["a"]
                row = spark.table(GOLD).first()
                assert row.positive_count == 2 and row.negative_count == 0
                assert abs(float(row.net_sentiment) - 200 / 3) < 0.01
        finally:
            spark.stop()


if __name__ == "__main__":
    test_pipeline(real_model="--real-model" in sys.argv)
    print("Comment Spark ML integration passed")
