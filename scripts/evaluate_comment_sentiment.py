"""Evaluate the same predictor Spark workers use on a labeled Kaggle ZIP.

Run from the project root with the sentiment image's Python dependencies:
python -m scripts.evaluate_comment_sentiment archive.zip
"""

import argparse
import csv
import hashlib
import io
import json
import math
import re
import time
import zipfile
from collections import Counter, defaultdict
from pathlib import Path

from src.youtube_intelligence_platform.transformation import xlm_roberta

LABELS = xlm_roberta.LABELS
MODEL_VERSION = xlm_roberta.MODEL_VERSION
preprocess = xlm_roberta.preprocess


def read_archive(path):
    rows = {}
    n = duplicates = blanks = 0
    with zipfile.ZipFile(path) as archive:
        files = [f for f in archive.namelist() if f.lower().endswith(".csv")]
        if len(files) != 1:
            raise ValueError("Expected one labeled comment CSV in the archive")
        with archive.open(files[0]) as file:
            for row in csv.DictReader(io.TextIOWrapper(file, encoding="utf-8-sig", newline="")):
                n += 1
                key = row["comment_id"].strip()
                text = row["comment_text"]
                if not text.strip():
                    blanks += 1
                    continue
                label = row["label_sentiment"].strip().lower()
                if not key or not row["video_id"] or label not in LABELS:
                    raise ValueError(f"Invalid ID or label at record {n}")
                record = (row["video_id"], text, label, row.get("language") or "unknown")
                if key in rows:
                    if rows[key][:3] != record[:3]:
                        raise ValueError(f"Conflicting data for comment ID at record {n}")
                    duplicates += 1
                else:
                    rows[key] = record
    if not rows:
        raise ValueError("No usable comments")
    return rows, dict(input_rows=n, duplicate_ids_removed=duplicates, blank_rows_removed=blanks)


def metrics(matrix):
    """Rows are reference labels, columns are model predictions."""
    support = [sum(row) for row in matrix]
    predicted = [sum(col) for col in zip(*matrix)]
    count = sum(support)
    results = {}
    for i, label in enumerate(LABELS):
        tp = matrix[i][i]
        results[label] = {
            "support": support[i], "predicted": predicted[i],
            "precision": tp / max(predicted[i], 1),
            "recall": tp / max(support[i], 1),
            "f1": 2 * tp / max(support[i] + predicted[i], 1),
        }
    return {
        "evaluated": count,
        "accuracy": sum(matrix[i][i] for i in range(len(LABELS))) / count,
        "majority_baseline": max(support) / count,
        "macro_f1": sum(r["f1"] for r in results.values()) / len(LABELS),
        "weighted_f1": sum(r["f1"] * r["support"] for r in results.values()) / count,
        "per_class": results, "matrix_order": LABELS, "confusion_matrix": matrix,
    }


def score(rows, output, fingerprint, batch_size, threads):
    # Only send text to the model. Reuse inference for identical normalized
    # inputs, but count each distinct comment ID when computing metrics.
    texts = {preprocess(r[1]) for r in rows.values()}
    keys = {hashlib.sha256(t.encode()).hexdigest(): t for t in texts}
    cache = output / f"cache-{fingerprint}.csv"
    scores = {}
    if cache.exists():
        with cache.open(newline="") as file:
            for line in csv.reader(file):
                if len(line) == 4 and line[0] in keys:
                    try:
                        values = tuple(map(float, line[1:]))
                    except ValueError:
                        continue
                    if valid(values):
                        scores[keys[line[0]]] = values
    pending = sorted(texts - scores.keys())
    if pending:
        # Group similar sequence lengths to limit padding in multilingual batches.
        from transformers import AutoTokenizer
        tokenizer = AutoTokenizer.from_pretrained(
            xlm_roberta.MODEL, revision=xlm_roberta.REVISION, use_fast=False,
        )
        pending.sort(key=lambda text: len(tokenizer.tokenize(text)))
        del tokenizer
        print(f"Loading {MODEL_VERSION} for {len(pending)} distinct inputs", flush=True)
        predict = xlm_roberta.make_predictor()
        import torch
        torch.set_num_threads(threads)
        start = time.monotonic()
        last_log = start
        with cache.open("a", newline="") as file:
            # Separate a possibly interrupted final record from the new ones.
            file.write("\n")
            writer = csv.writer(file)
            for offset in range(0, len(pending), batch_size):
                batch = pending[offset:offset + batch_size]
                for text, probabilities in zip(batch, predict(batch), strict=True):
                    values = tuple(map(float, probabilities))
                    if not valid(values):
                        raise ValueError("Invalid class probabilities")
                    scores[text] = values
                    writer.writerow([hashlib.sha256(text.encode()).hexdigest(), *values])
                file.flush()
                now = time.monotonic()
                if offset == 0 or now - last_log >= 30 or len(scores) == len(texts):
                    print(f"Scored {len(scores)}/{len(texts)} distinct inputs in {now-start:.1f}s",
                          flush=True)
                    last_log = now
    return scores


def valid(values):
    return (len(values) == len(LABELS) and all(0 <= v <= 1 for v in values)
            and math.isclose(sum(values), 1, abs_tol=1e-5))


def report(rows, scores, output, summary):
    matrices = defaultdict(lambda: [[0] * len(LABELS) for _ in LABELS])
    videos = defaultdict(Counter)
    with (output / "predictions.csv").open("w", encoding="utf-8", newline="") as file:
        writer = csv.writer(file)
        writer.writerow(["comment_id", "video_id", "reference", "prediction",
                         "confidence", *LABELS])
        for key, (video, text, label, language) in rows.items():
            values = scores[preprocess(text)]
            winner = max(range(len(values)), key=values.__getitem__)
            prediction = LABELS[winner]
            # The Kaggle CSV groups unrelated comments under the error "#NAME?".
            # Keep their labels for evaluation, but never create a fake video.
            if re.fullmatch(r"[A-Za-z0-9_-]{11}", video):
                videos[video][prediction] += 1
            for group in (None, language):
                matrices[group][LABELS.index(label)][winner] += 1
            writer.writerow([key, video, label, prediction, values[winner], *values])
    with (output / "video_sentiment.csv").open("w", encoding="utf-8", newline="") as file:
        writer = csv.writer(file)
        writer.writerow(["video_id", "analyzed_comments", "positive_count", "neutral_count",
                         "negative_count", "positive_pct", "neutral_pct", "negative_pct",
                         "net_sentiment"])
        for video, counts in videos.items():
            n = sum(counts.values())
            pos, neu, neg = (counts[label] for label in ("positive", "neutral", "negative"))
            writer.writerow([video, n, pos, neu, neg, 100*pos/n, 100*neu/n, 100*neg/n,
                             100*(pos-neg)/n])
    summary.update(metrics(matrices.pop(None)), videos=len(videos), distinct_inputs=len(scores))
    summary["video_report_comments"] = sum(sum(counts.values()) for counts in videos.values())
    summary["invalid_video_id_comments"] = len(rows) - summary["video_report_comments"]
    with (output / "metrics_by_language.csv").open("w", encoding="utf-8", newline="") as file:
        writer = csv.writer(file)
        fields = ["evaluated", "accuracy", "macro_f1", "weighted_f1"]
        writer.writerow(["language", *fields])
        for lang, matrix in sorted(matrices.items()):
            stats = metrics(matrix)
            writer.writerow([lang, *(stats[k] for k in fields)])
    result = json.dumps(summary, indent=2)
    (output / "metrics.json").write_text(result + "\n", encoding="utf-8")
    print(result)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("archive", type=Path)
    parser.add_argument("--output", type=Path, default=Path("data/evaluation"))
    parser.add_argument("--batch-size", type=int, default=16)
    parser.add_argument("--threads", type=int, default=2)
    args = parser.parse_args()
    if min(args.batch_size, args.threads) < 1:
        parser.error("Batch size and CPU thread count must be positive")
    rows, info = read_archive(args.archive)
    archive_hash = hashlib.sha256(args.archive.read_bytes()).hexdigest()
    info.update(model=MODEL_VERSION, archive_sha256=archive_hash)
    print(info, flush=True)
    args.output.mkdir(parents=True, exist_ok=True)
    fingerprint = hashlib.sha256((archive_hash + MODEL_VERSION).encode()).hexdigest()[:20]
    scores = score(rows, args.output, fingerprint, args.batch_size, args.threads)
    report(rows, scores, args.output, info)


if __name__ == "__main__":
    main()
