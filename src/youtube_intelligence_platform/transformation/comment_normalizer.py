
"""Normalize raw YouTube comment threads into Silver records.

This module is pure Python so that normalization and validation
can be tested independently of Kafka, Spark and HDFS.

Scope:
    Top-level comments returned by commentThreads.list.

Replies obtained through comments.list will be handled separately.
"""

from datetime import datetime, timezone


class CommentNormalizationError(ValueError):
    """Raised when a Bronze comment batch is invalid."""


def _parse_timestamp(value):
    """Parse a YouTube RFC3339 timestamp into UTC datetime."""
    if not isinstance(value, str) or not value.strip():
        raise CommentNormalizationError(
            "Missing or invalid timestamp"
        )

    try:
        parsed = datetime.fromisoformat(
            value.replace("Z", "+00:00")
        )
    except ValueError as exc:
        raise CommentNormalizationError(
            f"Invalid timestamp: {value}"
        ) from exc

    if parsed.tzinfo is None:
        raise CommentNormalizationError(
            "Timestamp must include a timezone"
        )

    return parsed.astimezone(timezone.utc)


def normalize_comment_batch(document: dict) -> list[dict]:
    """Transform a Bronze batch into validated Silver records.

    Args:
        document: JSON envelope produced by
            HDFSCommentPageStorage.save_page().

    Returns:
        List of normalized top-level comment dictionaries.

    Raises:
        CommentNormalizationError:
            Missing metadata, invalid comment structure,
            or duplicate comment IDs within the page.
    """
    if not isinstance(document, dict):
        raise CommentNormalizationError(
            "Bronze document must be an object"
        )

    metadata = document.get("metadata")
    raw = document.get("raw")

    if not isinstance(metadata, dict):
        raise CommentNormalizationError("Missing metadata")

    if not isinstance(raw, list):
        raise CommentNormalizationError(
            "Bronze raw must be a list"
        )

    channel_id = metadata.get("channel_id")
    video_id = metadata.get("video_id")
    batch_id = metadata.get("batch_id")

    for name, value in (
        ("channel_id", channel_id),
        ("video_id", video_id),
        ("batch_id", batch_id),
    ):
        if not isinstance(value, str) or not value.strip():
            raise CommentNormalizationError(
                f"Invalid metadata field: {name}"
            )

    expected_count = metadata.get("record_count")

    if type(expected_count) is not int:
        raise CommentNormalizationError(
            "Invalid metadata record_count"
        )

    if expected_count != len(raw):
        raise CommentNormalizationError(
            "Bronze record_count mismatch"
        )

    ingested_at = _parse_timestamp(
        metadata.get("ingested_at")
    )

    records = []
    seen_ids = set()

    for thread in raw:
        if not isinstance(thread, dict):
            raise CommentNormalizationError(
                "Invalid comment thread"
            )

        thread_snippet = thread.get("snippet") or {}
        top_comment = thread_snippet.get(
            "topLevelComment"
        ) or {}

        comment_snippet = top_comment.get(
            "snippet"
        ) or {}

        comment_id = top_comment.get("id")

        if not isinstance(comment_id, str) or not comment_id:
            raise CommentNormalizationError(
                "Missing top-level comment ID"
            )

        if comment_id in seen_ids:
            raise CommentNormalizationError(
                f"Duplicate comment ID: {comment_id}"
            )

        seen_ids.add(comment_id)

        # Verify that the comment belongs to the video
        # associated with the Bronze batch.
        actual_video_id = comment_snippet.get("videoId")

        if actual_video_id != video_id:
            raise CommentNormalizationError(
                f"Video mismatch for comment {comment_id}"
            )

        # Use textOriginal to avoid feeding HTML-formatted
        # textDisplay to the sentiment-analysis model.
        text = comment_snippet.get("textOriginal")

        if not isinstance(text, str):
            raise CommentNormalizationError(
                f"Invalid text for comment {comment_id}"
            )

        # Preserve whitespace, punctuation, case, and emoji.
        # No destructive NLP preprocessing is performed here.
        if not text.strip():
            raise CommentNormalizationError(
                f"Empty text for comment {comment_id}"
            )

        author = (
            comment_snippet.get("authorChannelId")
            or {}
        )

        if not isinstance(author, dict):
            author = {}

        author_channel_id = author.get("value")

        def nonnegative_int(value, field):
            if type(value) is not int or value < 0:
                raise CommentNormalizationError(
                    f"Invalid {field} for {comment_id}"
                )
            return value

        records.append(
            {
                "comment_id": comment_id,
                "video_id": video_id,
                "channel_id": channel_id,
                "parent_comment_id": None,
                "text_original": text,
                "author_channel_id": author_channel_id,
                "published_at": _parse_timestamp(
                    comment_snippet.get("publishedAt")
                ),
                "updated_at": _parse_timestamp(
                    comment_snippet.get("updatedAt")
                ),
                "like_count": nonnegative_int(
                    comment_snippet.get("likeCount", 0),
                    "like_count",
                ),
                "reply_count": nonnegative_int(
                    thread_snippet.get("totalReplyCount", 0),
                    "reply_count",
                ),
                "comment_type": "TOP_LEVEL",
                "batch_id": batch_id,
                "ingested_at": ingested_at,
            }
        )

    return records
