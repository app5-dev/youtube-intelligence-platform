import csv
import json
import tempfile
import unittest
import zipfile
from contextlib import redirect_stdout
from io import StringIO
from pathlib import Path

from scripts.evaluate_comment_sentiment import read_archive, report


class EvaluationTest(unittest.TestCase):
    def test_bad_video_ids_only_excluded_from_video_totals(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            path = root / "archive.zip"
            with zipfile.ZipFile(path, "w") as archive:
                archive.writestr("input.csv", (
                    "comment_id,video_id,comment_text,label_sentiment\n"
                    "a,12345678901,good,positive\n"
                    "a,12345678901,good,positive\n"
                    "b,#NAME?,good,neutral\n"
                    "c,12345678901, ,neutral\n"
                ))
            rows, summary = read_archive(path)
            with redirect_stdout(StringIO()):
                report(rows, {"good": (0.1, 0.1, 0.8)}, root, summary)
            result = json.loads((root / "metrics.json").read_text())
            self.assertEqual(result["evaluated"], 2)
            self.assertEqual(result["accuracy"], 0.5)
            self.assertEqual(result["invalid_video_id_comments"], 1)
            self.assertEqual(result["video_report_comments"], 1)
            with (root / "video_sentiment.csv").open(newline="") as file:
                videos = list(csv.DictReader(file))
            self.assertEqual([v["video_id"] for v in videos], ["12345678901"])
            self.assertEqual(videos[0]["positive_count"], "1")
