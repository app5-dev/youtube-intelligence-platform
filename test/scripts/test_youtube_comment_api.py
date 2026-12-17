"""Offline API contract tests for paginated YouTube comment retrieval.

Run from the repository root:
    python -m pytest test/scripts/ingestion/test_youtube_comment_api.py -q

No API key, network request, database, HDFS, or Kafka is needed. Mocking
``get_json`` verifies that existing retry/error handling stays centralized.
"""

from unittest.mock import patch

import pytest

from src.youtube_intelligence_platform.api.youtube_client import YouTubeClient


@pytest.fixture
def client():
    """Create a requests client with a dummy key; close it after testing."""
    instance = YouTubeClient(api_key="offline-test-key")
    yield instance
    instance.close()


def test_comment_thread_first_page(client):
    """First page must use plain-text snippets and 100 threads at most."""
    expected = {"items": [{"id": "thread-1"}], "nextPageToken": "next-123"}
    with patch.object(client, "get_json", return_value=expected) as fetch:
        result = client.get_comment_threads_page("video-1")

    assert result is expected
    fetch.assert_called_once_with(
        "commentThreads",
        {
            "part": "snippet",
            "videoId": "video-1",
            "maxResults": 100,
            "order": "time",
            "textFormat": "plainText",
        },
    )


def test_comment_thread_next_page(client):
    """Forward nextPageToken unchanged so a worker can resume pagination."""
    with patch.object(client, "get_json", return_value={"items": []}) as fetch:
        client.get_comment_threads_page(
            "video-1", page_token="next-123", max_results=25, order="relevance"
        )

    assert fetch.call_args.args[0] == "commentThreads"
    assert fetch.call_args.args[1]["pageToken"] == "next-123"
    assert fetch.call_args.args[1]["maxResults"] == 25
    assert fetch.call_args.args[1]["order"] == "relevance"


def test_reply_first_and_next_page(client):
    """Replies must use comments.list(parentId), not commentThreads.list."""
    with patch.object(client, "get_json", return_value={"items": []}) as fetch:
        client.get_comment_replies_page("parent-1")
        client.get_comment_replies_page(
            "parent-1", page_token="next-reply", max_results=40
        )

    assert fetch.call_count == 2
    assert fetch.call_args_list[0].args == (
        "comments",
        {
            "part": "snippet",
            "parentId": "parent-1",
            "maxResults": 100,
            "textFormat": "plainText",
        },
    )
    assert fetch.call_args_list[1].args[1]["pageToken"] == "next-reply"
    assert fetch.call_args_list[1].args[1]["maxResults"] == 40


@pytest.mark.parametrize("size", [0, 101, True, -1, "100", 1.2])
def test_invalid_page_sizes_rejected_before_network(client, size):
    """Do not spend API quota on requests with invalid page sizes."""
    with patch.object(client, "get_json") as fetch:
        with pytest.raises(ValueError, match="max_results"):
            client.get_comment_threads_page("video-1", max_results=size)
        with pytest.raises(ValueError, match="max_results"):
            client.get_comment_replies_page("parent-1", max_results=size)
    fetch.assert_not_called()


@pytest.mark.parametrize("id_value", [None, "", "  ", 123])
def test_invalid_identifiers_rejected_before_network(client, id_value):
    """A missing video/parent ID must never generate an API request."""
    with patch.object(client, "get_json") as fetch:
        with pytest.raises(ValueError):
            client.get_comment_threads_page(id_value)
        with pytest.raises(ValueError):
            client.get_comment_replies_page(id_value)
    fetch.assert_not_called()


@pytest.mark.parametrize("token", ["", "  ", 23])
def test_invalid_page_tokens_rejected(client, token):
    """Require a nonempty string when resuming a page."""
    with patch.object(client, "get_json") as fetch:
        with pytest.raises(ValueError):
            client.get_comment_threads_page("video-1", page_token=token)
        with pytest.raises(ValueError):
            client.get_comment_replies_page("parent-1", page_token=token)
    fetch.assert_not_called()


def test_invalid_sort_order_rejected(client):
    """Only the YouTube API's supported thread sort orders are accepted."""
    with patch.object(client, "get_json") as fetch:
        with pytest.raises(ValueError, match="order"):
            client.get_comment_threads_page("video-1", order="random")
    fetch.assert_not_called()


def test_api_errors_are_not_swallowed(client):
    """Keep quota failures and comments-disabled errors visible to workers."""
    with patch.object(client, "get_json", side_effect=RuntimeError("commentsDisabled")):
        with pytest.raises(RuntimeError, match="commentsDisabled"):
            client.get_comment_threads_page("video-1")


def test_existing_video_api_is_unchanged(client):
    """Our video metadata retrieval must still use videos.list in batches."""
    with patch.object(client, "get_json", return_value={"items": [{"id": "v1"}]}) as fetch:
        assert client.get_video_details(["v1"]) == [{"id": "v1"}]
    fetch.assert_called_once_with(
        "videos",
        {
            "part": "snippet,statistics,contentDetails",
            "id": "v1",
        },
    )
