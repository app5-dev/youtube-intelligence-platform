"""Build the Power BI snapshot from the same API and predictor as the batch jobs."""

import argparse
import base64
import json
import os
import re
import zlib
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

LOCAL = Path("data/youtube-report")
SOURCE = LOCAL / "videos.json"
OUTPUT = Path("powerbi/snapshot.json")
PUBLIC_FIELDS = ("VideoID", "Channel", "Title", "Published", "Views",
                 "Likes", "Reported", "Status")


class Sample:
    def __init__(self):
        self.comments = {}

    def save_comments(self, video_id, comments):
        for comment in comments:
            if comment["text"].strip():
                self.comments[comment["comment_id"]] = comment["text"]


def collect(limit, pages):
    from src.youtube_intelligence_platform.api.youtube_client import (
        CommentsDisabled, YouTubeClient,
    )
    from src.youtube_intelligence_platform.ingestion.comments import ingest_comments
    from src.youtube_intelligence_platform.ingestion.channel_registry import load_channels

    LOCAL.mkdir(parents=True, exist_ok=True)
    client = YouTubeClient()
    rows = []
    try:
        for entry in load_channels():
            channel = client.get_channel(entry["handle"])
            uploads = channel["contentDetails"]["relatedPlaylists"]["uploads"]
            playlist = client.get_playlist_page(uploads)
            ids = [item["contentDetails"]["videoId"] for item in playlist["items"]]
            videos = sorted(client.get_video_details(ids),
                            key=lambda v: v["snippet"]["publishedAt"], reverse=True)
            for video in videos:
                snip = video["snippet"]
                if snip.get("liveBroadcastContent") in ("upcoming", "live"):
                    continue
                if snip["channelId"] != channel["id"]:
                    raise ValueError("Channel mismatch")
                key = video["id"]
                stats = video["statistics"]
                sample = Sample()
                state = "Sampled"
                try:
                    ingest_comments(client, sample, key, max_pages=pages)
                    if not sample.comments:
                        state = "No comments"
                except CommentsDisabled:
                    sample.comments.clear()
                    state = "Disabled"
                rows.append({
                    "VideoID": key, "Channel": snip["channelTitle"],
                    "Title": " ".join(snip["title"].split()),
                    "Published": snip["publishedAt"][:10],
                    "Views": int(stats["viewCount"]) if "viewCount" in stats else None,
                    "Likes": int(stats["likeCount"]) if "likeCount" in stats else None,
                    "Reported": int(stats["commentCount"]) if "commentCount" in stats else None,
                    "Status": state, "comments": list(sample.comments.values()),
                })
                print(entry["handle"], key, state, len(sample.comments), flush=True)
                if sum(r["Channel"] == snip["channelTitle"] for r in rows) >= limit:
                    break
    finally:
        client.close()
    if not rows:
        raise ValueError("No published videos")
    payload = dict(captured=datetime.now(timezone.utc).isoformat(timespec="seconds"),
                   videos_per_channel=limit, pages=pages, rows=rows)
    temp = SOURCE.with_suffix(".tmp")
    temp.write_text(json.dumps(payload, ensure_ascii=False), encoding="utf-8")
    temp.replace(SOURCE)
    print(len(rows), "videos,", sum(len(r["comments"]) for r in rows), "comments")


def classify(texts):
    from src.youtube_intelligence_platform.transformation.xlm_roberta import (
        LABELS, MODEL_VERSION, make_predictor,
    )
    import torch

    predict = make_predictor()
    torch.set_num_threads(min(3, os.cpu_count() or 1))
    scores = {}
    texts = sorted(set(texts), key=lambda s: (len(s), s))
    for start in range(0, len(texts), 16):
        batch = texts[start:start+16]
        for text, values in zip(batch, predict(batch), strict=True):
            label = int(values.argmax())
            confidence = float(values[label])
            if not 0 <= confidence <= 1:
                raise ValueError("Invalid confidence")
            scores[text] = (LABELS[label].title(), confidence)
        if start % 320 == 0:
            print(f"{len(scores)}/{len(texts)} unique inputs", flush=True)
    return MODEL_VERSION, scores


def summarize(payload, scores):
    output = []
    titles = Counter(r["Title"].casefold() for r in payload["rows"])
    for item in payload["rows"]:
        row = {k: item[k] for k in PUBLIC_FIELDS}
        # The matrix groups by its visible title, including across channels.
        if titles[row["Title"].casefold()] > 1:
            row["Title"] += f' [{row["VideoID"]}]'
        results = [scores[text] for text in item["comments"]]
        for name in ("Positive", "Neutral", "Negative"):
            row[name] = sum(label == name for label, _ in results)
        row["Scored"] = len(results)
        row["ScoreSum"] = round(sum(s for _, s in results), 6)
        row["LowScore"] = sum(s < 0.6 for _, s in results)
        if row["Positive"] + row["Neutral"] + row["Negative"] != row["Scored"]:
            raise ValueError("Unexpected class")
        output.append(row)
    if len({r["VideoID"] for r in output}) != len(output):
        raise ValueError("Repeated video ID")
    return output


def publish_snapshot(report, output=OUTPUT):
    """Keep Power Query self-contained so teammates need no path or credentials."""
    rows = report["rows"]
    fields = set(PUBLIC_FIELDS) | {"Positive", "Neutral", "Negative", "Scored",
                                   "ScoreSum", "LowScore"}
    if (set(report) != {"captured", "videos_per_channel", "pages", "model", "rows"}
            or not rows or any(set(row) != fields for row in rows)):
        raise ValueError("Unexpected snapshot schema")
    data = json.dumps(report, ensure_ascii=False, indent=2, allow_nan=False) + "\n"
    if re.search(r"AIza[\w-]{35}", data):
        raise ValueError("Unexpected credential in report")
    date = datetime.fromisoformat(report["captured"]).astimezone(timezone.utc).date()
    raw = json.dumps(rows, ensure_ascii=False, separators=(",", ":")).encode()
    compressor = zlib.compressobj(level=9, wbits=-15)
    encoded = base64.b64encode(compressor.compress(raw) + compressor.flush()).decode()
    model = output.parent / "Audience.SemanticModel/model.bim"
    bim, count = re.subn(
        r'(Payload = Binary\.FromText\(\\"?)[A-Za-z0-9+/=]+',
        lambda m: m[1] + encoded, model.read_text(encoding="utf-8"),
    )
    if count != 1:
        raise ValueError("Expected one embedded Power Query snapshot")
    changes = {output: data, model: bim}
    for path in (output.parent / "Audience.Report/definition").rglob("visual.json"):
        content, matches = re.subn(
            r"(Snapshot +)\d{4}-\d{2}-\d{2}( +UTC)",
            lambda m: f"{m[1]}{date}{m[2]}", path.read_text(encoding="utf-8"),
        )
        if matches:
            changes[path] = content
    if len(changes) != 5:
        raise ValueError("Expected one date caption on each of three pages")
    for path, content in changes.items():
        temp = path.with_suffix(".tmp")
        temp.write_text(content, encoding="utf-8", newline="\n")
        temp.replace(path)


def score():
    payload = json.loads(SOURCE.read_text(encoding="utf-8"))
    version, scores = classify(t for r in payload["rows"] for t in r["comments"])
    rows = summarize(payload, scores)
    report = {k: payload[k] for k in ("captured", "videos_per_channel", "pages")}
    publish_snapshot(dict(report, model=version, rows=rows))
    print(OUTPUT, len(rows), "videos,", sum(r["Scored"] for r in rows), "comments")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=["collect", "score"])
    parser.add_argument("--videos", type=int, default=20, choices=range(1, 51))
    parser.add_argument("--pages", type=int, default=2)
    args = parser.parse_args()
    if args.pages <= 0:
        parser.error("--pages must be positive")
    if args.action == "collect":
        collect(args.videos, args.pages)
    else:
        score()
