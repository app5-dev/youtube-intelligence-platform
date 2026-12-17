"""Fetch comments for explicit IDs or videos already in the ingestion registry."""

import argparse
import re

from src.youtube_intelligence_platform.api.youtube_client import (
    CommentsDisabled, YouTubeClient,
)
from src.youtube_intelligence_platform.ingestion.comments import ingest_comments
from src.youtube_intelligence_platform.storage.hdfs_bronze import HDFSBronzeStorage


def registered_videos(limit):
    from src.youtube_intelligence_platform.database.connection import get_db_connection

    with get_db_connection() as connection:
        rows = connection.execute(
            """
            SELECT v.video_id
            FROM ingestion.ingested_videos v
            JOIN ingestion.channels c USING (channel_id)
            WHERE c.enabled
            ORDER BY v.ingested_at DESC, v.video_id
            LIMIT %s
            """,
            (limit,),
        )
        return [row[0] for row in rows]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument("--video-id", action="append", help="Repeat for multiple videos")
    source.add_argument("--registered", action="store_true", help="Read IDs from PostgreSQL")
    parser.add_argument("--limit-videos", type=int, help="Most recently ingested registered videos")
    parser.add_argument("--max-pages", type=int, help="Top-level pages per video (default all)")
    parser.add_argument("--replies", action="store_true", help="Fetch every reply to selected threads")
    args = parser.parse_args()
    if args.limit_videos is not None and not args.registered:
        parser.error("--limit-videos requires --registered")
    if any(n is not None and n < 1 for n in (args.max_pages, args.limit_videos)):
        parser.error("Limits must be positive")

    videos = args.video_id or registered_videos(args.limit_videos)
    if any(not re.fullmatch(r"[A-Za-z0-9_-]+", vid) for vid in videos):
        parser.error("Expected video IDs, not URLs")
    client = YouTubeClient()
    storage = HDFSBronzeStorage()
    try:
        for video_id in dict.fromkeys(videos):
            try:
                count = ingest_comments(
                    client, storage, video_id,
                    max_pages=args.max_pages, replies=args.replies,
                )
                print(f"{video_id}: fetched {count} comments")
            except CommentsDisabled:
                print(f"{video_id}: comments disabled")
    finally:
        client.close()
        storage.session.close()


if __name__ == "__main__":
    main()
