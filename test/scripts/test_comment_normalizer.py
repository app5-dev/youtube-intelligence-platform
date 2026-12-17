
"""Unit tests for Bronze-to-Silver comment normalization."""

from copy import deepcopy

import pytest

from src.youtube_intelligence_platform.transformation.comment_normalizer import (
    CommentNormalizationError,
    normalize_comment_batch,
)


@pytest.fixture
def bronze_document():
    """Build a representative YouTube Bronze comment page."""
    return {
        "metadata": {
            "channel_id": "UC_TEST",
            "video_id": "VIDEO_TEST",
            "batch_id": "batch_test",
            "record_count": 1,
            "ingested_at": "2026-12-16T20:00:00+00:00",
        },
        "raw": [
            {
                "id": "thread_1",
                "snippet": {
                    "videoId": "VIDEO_TEST",
                    "totalReplyCount": 3,
                    "topLevelComment": {
                        "id": "comment_1",
                        "snippet": {
                            "videoId": "VIDEO_TEST",
                            "textOriginal": "Not bad! 😄",
                            "authorChannelId": {
                                "value": "AUTHOR_1"
                            },
                            "likeCount": 12,
                            "publishedAt": "2026-12-15T10:00:00Z",
                            "updatedAt": "2026-12-15T11:00:00Z",
                        },
                    },
                },
            }
        ],
    }


def test_normalization_success(bronze_document):
    records = normalize_comment_batch(bronze_document)

    assert len(records) == 1
    assert records[0]["comment_id"] == "comment_1"
    assert records[0]["text_original"] == "Not bad! 😄"
    assert records[0]["like_count"] == 12
    assert records[0]["reply_count"] == 3
    assert records[0]["comment_type"] == "TOP_LEVEL"
    assert records[0]["parent_comment_id"] is None


def test_record_count_mismatch(bronze_document):
    document = deepcopy(bronze_document)
    document["metadata"]["record_count"] = 2

    with pytest.raises(
        CommentNormalizationError,
        match="record_count mismatch",
    ):
        normalize_comment_batch(document)


def test_duplicate_comment_rejected(bronze_document):
    document = deepcopy(bronze_document)
    document["raw"].append(
        deepcopy(document["raw"][0])
    )
    document["metadata"]["record_count"] = 2

    with pytest.raises(
        CommentNormalizationError,
        match="Duplicate comment ID",
    ):
        normalize_comment_batch(document)


def test_video_mismatch_rejected(bronze_document):
    document = deepcopy(bronze_document)
    document["raw"][0]["snippet"]["topLevelComment"][
        "snippet"
    ]["videoId"] = "OTHER_VIDEO"

    with pytest.raises(
        CommentNormalizationError,
        match="Video mismatch",
    ):
        normalize_comment_batch(document)


def test_text_preserved_for_nlp(bronze_document):
    document = deepcopy(bronze_document)
    original = "  I do NOT like this!!! 😡  "

    document["raw"][0]["snippet"]["topLevelComment"][
        "snippet"
    ]["textOriginal"] = original

    records = normalize_comment_batch(document)

    assert records[0]["text_original"] == original


def test_missing_comment_id_rejected(bronze_document):
    document = deepcopy(bronze_document)
    del document["raw"][0]["snippet"][
        "topLevelComment"
    ]["id"]

    with pytest.raises(
        CommentNormalizationError,
        match="Missing top-level comment ID",
    ):
        normalize_comment_batch(document)
