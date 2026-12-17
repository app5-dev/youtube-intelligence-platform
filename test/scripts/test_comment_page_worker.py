"""Offline unit tests: API, HDFS, and PostgreSQL are all simulated."""
from dataclasses import dataclass
from unittest.mock import Mock
import pytest

from src.youtube_intelligence_platform.ingestion.comment_page_worker import CommentPageWorker


@dataclass
class Task:
    task_id: int = 64
    channel_id: str = "NASA"
    video_id: str = "test-video"
    page_token: str | None = None
    pages_completed: int = 0
    claim_token: str = "token-1"


class Batch:
    batch_id = "batch-1"


def build_worker(*, page=None, task=None, client_error=None):
    task = task or Task()
    client = Mock()
    client.get_comment_threads_page.return_value = page if page is not None else {
        "items": [{"id": "thread-1"}], "nextPageToken": "PAGE_2"
    }
    if client_error:
        client.get_comment_threads_page.side_effect = client_error
    queue = Mock()
    queue.claim_one.return_value = task
    queue.mark_failed.return_value = True
    storage = Mock()
    storage.save_page.return_value = Batch()
    completion = Mock()
    completion.complete_page.return_value = False
    return CommentPageWorker(client=client, queue=queue, storage=storage, completion=completion), client, queue, storage, completion


def test_nonfinal_page_writes_before_checkpoint():
    worker, client, queue, storage, completion = build_worker()
    events = []
    storage.save_page.side_effect = lambda **kw: events.append("hdfs") or Batch()
    completion.complete_page.side_effect = lambda **kw: events.append("postgres") or False
    result = worker.run_one("NASA", page_size=5)
    assert result["threads_collected"] == 1
    assert result["page_number"] == 1
    assert result["is_complete"] is False
    assert events == ["hdfs", "postgres"]
    client.get_comment_threads_page.assert_called_once_with(video_id="test-video", page_token=None, max_results=5, order="time")
    completion.complete_page.assert_called_once()
    assert completion.complete_page.call_args.kwargs["next_page_token"] == "PAGE_2"
    queue.mark_failed.assert_not_called()


def test_final_empty_page_does_not_save_hdfs():
    worker, _, _, storage, completion = build_worker(page={"items": []})
    completion.complete_page.return_value = True
    result = worker.run_one("NASA")
    assert result["is_complete"] is True
    assert result["batch_id"] is None
    storage.save_page.assert_not_called()
    assert completion.complete_page.call_args.kwargs["batch"] is None


def test_no_available_task_is_noop():
    worker, client, queue, storage, completion = build_worker()
    queue.claim_one.return_value = None
    assert worker.run_one("NASA") is None
    client.get_comment_threads_page.assert_not_called()
    storage.save_page.assert_not_called()
    completion.complete_page.assert_not_called()


def test_api_failure_marks_failed_and_keeps_checkpoint():
    worker, _, queue, storage, completion = build_worker(client_error=RuntimeError("quotaExceeded"))
    with pytest.raises(RuntimeError, match="quotaExceeded"):
        worker.run_one("NASA")
    queue.mark_failed.assert_called_once_with(64, "token-1", "quotaExceeded")
    storage.save_page.assert_not_called()
    completion.complete_page.assert_not_called()


def test_invalid_page_continuation_is_rejected():
    worker, _, queue, storage, completion = build_worker(page={"items": [], "nextPageToken": "MORE"})
    with pytest.raises(ValueError, match="Empty page"):
        worker.run_one("NASA")
    queue.mark_failed.assert_called_once()
    storage.save_page.assert_not_called()
    completion.complete_page.assert_not_called()


def test_completion_failure_does_not_mask_original():
    worker, _, queue, storage, completion = build_worker()
    completion.complete_page.side_effect = RuntimeError("lease expired")
    with pytest.raises(RuntimeError, match="lease expired"):
        worker.run_one("NASA")
    storage.save_page.assert_called_once()
    queue.mark_failed.assert_called_once()


def test_invalid_page_size_is_rejected_before_claim():
    worker, _, queue, _, _ = build_worker()
    with pytest.raises(ValueError, match="page_size"):
        worker.run_one("NASA", page_size=101)
    queue.claim_one.assert_not_called()


def test_comments_disabled_finalizes_without_bronze():
    """Disabled comments must not be retried indefinitely."""

    error = RuntimeError(
        "YouTube API request failed: HTTP 403, "
        "reasons=['commentsDisabled'], "
        "message=Comments are disabled"
    )

    worker, client, queue, storage, completion = build_worker(
        client_error=error
    )

    queue.mark_comments_disabled.return_value = True

    result = worker.run_one("NASA", page_size=5)

    assert result["terminal_reason"] == "COMMENTS_DISABLED"
    assert result["is_complete"] is True
    assert result["threads_collected"] == 0
    assert result["batch_id"] is None

    queue.mark_comments_disabled.assert_called_once_with(
        64, "token-1"
    )

    queue.mark_failed.assert_not_called()
    storage.save_page.assert_not_called()
    completion.complete_page.assert_not_called()
