
"""Offline tests for immutable HDFS comment storage."""

import pytest

from src.youtube_intelligence_platform.storage.hdfs_comment_pages import (
    HDFSCommentPageStorage,
)


class FakeCommentStorage(HDFSCommentPageStorage):
    """Simulate HDFS operations using an in-memory dictionary."""

    def __init__(self):
        self.hdfs_root = "/youtube/bronze"
        self.files = {}

    def _exists(self, path):
        return path in self.files

    def _mkdirs(self, path):
        pass

    def _create(self, path, content):
        self.files[path] = content

    def _read(self, path):
        return self.files[path]

    def _rename(self, source, destination):
        self.files[destination] = self.files.pop(source)

    def _delete(self, path):
        self.files.pop(path, None)


def test_idempotent_comment_page():
    """A repeated page must reuse the existing Bronze object."""
    storage = FakeCommentStorage()
    threads = [{"id": "thread-1", "snippet": {"test": True}}]

    first = storage.save_page("UC_test", "video_1", 1, threads)
    second = storage.save_page("UC_test", "video_1", 1, threads)

    assert first == second
    assert first.record_count == 1
    assert len(storage.files) == 1


def test_conflicting_page_rejected():
    """Different thread IDs must not overwrite an existing page."""
    storage = FakeCommentStorage()

    storage.save_page(
        "UC_test", "video_1", 1, [{"id": "thread-1"}]
    )

    with pytest.raises(ValueError, match="does not match"):
        storage.save_page(
            "UC_test", "video_1", 1, [{"id": "thread-2"}]
        )

    assert len(storage.files) == 1


def test_duplicate_thread_ids_rejected():
    """Duplicate thread IDs must fail before storage."""
    storage = FakeCommentStorage()

    with pytest.raises(ValueError, match="Duplicate"):
        storage.save_page(
            "UC_test",
            "video_1",
            1,
            [{"id": "x"}, {"id": "x"}],
        )
