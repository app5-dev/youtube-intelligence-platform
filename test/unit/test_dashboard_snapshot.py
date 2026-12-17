import base64
import json
import re
import shutil
import tempfile
import unittest
import zlib
from pathlib import Path

from scripts.dashboard_snapshot import OUTPUT, Sample, publish_snapshot, summarize


def read_model(output):
    model = output.parent / "Audience.SemanticModel/model.bim"
    table, = json.loads(model.read_text(encoding="utf-8-sig"))["model"]["tables"]
    query = "\n".join(table["partitions"][0]["source"]["expression"])
    payload = re.search(r'Payload = Binary.FromText\("([^"]+)"', query)[1]
    return json.loads(zlib.decompress(base64.b64decode(payload), -15))


class DashboardTests(unittest.TestCase):
    def setUp(self):
        self.report = json.loads(OUTPUT.read_text(encoding="utf-8"))

    def test_sample_deduplicates_ids_but_counts_identical_text(self):
        sample = Sample()
        sample.save_comments("v", [
            {"comment_id": cid, "text": text}
            for cid, text in [("a", "same"), ("a", "same"), ("b", "same"), ("c", " ")]
        ])
        self.assertEqual(list(sample.comments.values()), ["same", "same"])

    def test_summary_excludes_private_fields_and_separates_duplicate_titles(self):
        row = dict(self.report["rows"][0], author="private", comments=["a", "b", "b"])
        other = dict(row, VideoID="second", comments=[], Status="Disabled")
        a, b = summarize({"rows": [row, other]}, {"a": ("Neutral", .60),
                                                  "b": ("Negative", .51)})
        self.assertEqual((a["Scored"], a["Negative"], a["LowScore"]), (3, 2, 2))
        self.assertEqual((b["Scored"], b["LowScore"], b["ScoreSum"]), (0, 0, 0))
        self.assertNotEqual(a["Title"], b["Title"])
        self.assertNotIn("comments", a)
        self.assertNotIn("author", a)
        with self.assertRaisesRegex(ValueError, "Repeated video"):
            summarize({"rows": [other, other]}, {})

    def test_project_matches_public_rows(self):
        rows = self.report["rows"]
        self.assertEqual(read_model(OUTPUT), rows)
        self.assertEqual(len({r["VideoID"] for r in rows}), len(rows))
        for row in rows:
            self.assertEqual(row["Positive"] + row["Negative"] + row["Neutral"],
                             row["Scored"])
            self.assertEqual(row["Status"] == "Sampled", row["Scored"] > 0)
            self.assertLessEqual(row["LowScore"], row["Scored"])

    def test_rebuild_updates_all_dates_and_embedded_data(self):
        with tempfile.TemporaryDirectory() as temp:
            output = Path(temp) / "powerbi" / OUTPUT.name
            shutil.copytree(OUTPUT.parent, output.parent,
                            ignore=shutil.ignore_patterns(".pbi", "*.pbix"))
            self.report.update(captured="2025-01-01T01:00:00+00:00")
            self.report["rows"] = self.report["rows"][:1]
            publish_snapshot(self.report, output)
            self.assertEqual(read_model(output), self.report["rows"])
            self.assertEqual(3, sum("2025-01-01" in p.read_text(encoding="utf-8")
                                    for p in output.parent.rglob("visual.json")))
            self.report["rows"][0]["comments"] = ["private"]
            with self.assertRaisesRegex(ValueError, "schema"):
                publish_snapshot(self.report, output)
