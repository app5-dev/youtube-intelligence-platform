"""Offline transaction-contract checks for comment-page completion.

Use in the real repository with:
    uv run python -m pytest test/scripts/test_postgres_comment_completion.py -v

No PostgreSQL server, API key, or HDFS service is required.
"""

import hashlib
from contextlib import contextmanager
from unittest.mock import patch
from uuid import uuid4

import pytest

from src.youtube_intelligence_platform.ingestion.postgres_comment_completion import (
    PostgresCommentPageCompletion,
)
from src.youtube_intelligence_platform.storage.models import BronzeWriteResult


CHANNEL = "UCLA_DiR1FfKNvjuUpBHmylQ"
VIDEO = "0cVnt1bUzLI"
TOKEN = uuid4()


def make_batch():
    """Build a valid fake HDFS result with our deterministic page identity."""
    batch_id = hashlib.sha256(
        f"comments_initial|{CHANNEL}|{VIDEO}|page=1".encode()
    ).hexdigest()
    return BronzeWriteResult(
        batch_id=batch_id,
        storage_backend="hdfs",
        storage_key=f"comments/initial/channel_id={CHANNEL}/video_id={VIDEO}/batch_{batch_id}.json",
        record_count=3,
        checksum_sha256="a" * 64,
    )


class FakeCursor:
    """Simulate SQL results while recording mutations for assertions."""

    def __init__(self, *, lease_valid=True, pages_completed=0, state="PROCESSING", token=TOKEN):
        self.lease_valid = lease_valid
        self.pages_completed = pages_completed
        self.state = state
        self.token = token
        self.last_sql = ""
        self.calls = []
        self.rowcount = 1
        self.catalog = None
        self.outbox = None
        self.claimed = False

    def __enter__(self):
        return self

    def __exit__(self, *_):
        return False

    def execute(self, sql, params=()):
        self.last_sql = " ".join(sql.split())
        self.calls.append((self.last_sql, params))
        if "INSERT INTO ingestion.bronze_batches" in self.last_sql:
            bid, channel, backend, key, count, checksum = params
            self.catalog = channel, "comments_initial", backend, key, count, checksum
        if "INSERT INTO ingestion.outbox_events" in self.last_sql:
            eid, etype, aggregate, topic, key, payload = params
            self.outbox = topic, key, payload.obj if hasattr(payload, "obj") else payload

    def fetchone(self):
        if "FROM ingestion.ingestion_tasks AS t" in self.last_sql:
            return (
                CHANNEL, VIDEO, self.state, self.lease_valid,
                self.token, self.pages_completed, None, False,
            )
        if "FROM ingestion.bronze_batches" in self.last_sql:
            return self.catalog
        if "FROM ingestion.outbox_events" in self.last_sql:
            return self.outbox
        raise AssertionError(f"Unexpected fetchone SQL: {self.last_sql}")


class FakeConnection:
    """Track transaction commit/rollback decisions."""

    def __init__(self, cursor):
        self._cursor = cursor
        self.committed = False
        self.rolled_back = False

    def cursor(self):
        return self._cursor


@contextmanager
def fake_db(connection):
    try:
        yield connection
    except Exception:
        connection.rolled_back = True
        raise
    else:
        connection.committed = True


def test_nonfinal_page_requeues_and_creates_outbox():
    """A verified nonfinal page persists metadata and returns to PENDING."""
    cursor = FakeCursor()
    connection = FakeConnection(cursor)
    with patch(
        "src.youtube_intelligence_platform.ingestion.postgres_comment_completion.get_db_connection",
        return_value=fake_db(connection),
    ):
        is_complete = PostgresCommentPageCompletion().complete_page(
            task_id=64, claim_token=TOKEN, page_number=1,
            requested_page_token=None, next_page_token="PAGE_2", batch=make_batch(),
        )
    assert is_complete is False
    assert connection.committed
    assert cursor.catalog is not None and cursor.outbox is not None
    page_updates = [p for sql, p in cursor.calls if "UPDATE ingestion.comment_pagination_state" in sql]
    assert page_updates[0][0] == "PAGE_2"
    assert any(
        sql.startswith("UPDATE ingestion.ingestion_tasks") and p[0] == "PENDING"
        for sql, p in cursor.calls
    )


def test_expired_owner_is_rejected_before_writes():
    """An expired lease cannot register Bronze or advance a checkpoint."""
    cursor = FakeCursor(lease_valid=False)
    connection = FakeConnection(cursor)
    with patch(
        "src.youtube_intelligence_platform.ingestion.postgres_comment_completion.get_db_connection",
        return_value=fake_db(connection),
    ):
        with pytest.raises(RuntimeError, match="Stale claim"):
            PostgresCommentPageCompletion().complete_page(
                task_id=64, claim_token=TOKEN, page_number=1,
                requested_page_token=None, next_page_token=None, batch=make_batch(),
            )
    assert connection.rolled_back
    assert not any("INSERT INTO" in sql or "UPDATE ingestion." in sql for sql, _ in cursor.calls)


def test_missing_page_is_rejected():
    """A worker cannot skip directly from page one to page three."""
    cursor = FakeCursor(pages_completed=0)
    connection = FakeConnection(cursor)
    with patch(
        "src.youtube_intelligence_platform.ingestion.postgres_comment_completion.get_db_connection",
        return_value=fake_db(connection),
    ):
        with pytest.raises(RuntimeError, match="Out-of-order"):
            PostgresCommentPageCompletion().complete_page(
                task_id=64, claim_token=TOKEN, page_number=3,
                requested_page_token=None, next_page_token=None, batch=make_batch(),
            )
    assert connection.rolled_back


def test_empty_last_page_finishes_without_bronze_or_outbox():
    """A video with no comments may finish without an empty Bronze batch."""
    cursor = FakeCursor()
    connection = FakeConnection(cursor)
    with patch(
        "src.youtube_intelligence_platform.ingestion.postgres_comment_completion.get_db_connection",
        return_value=fake_db(connection),
    ):
        is_complete = PostgresCommentPageCompletion().complete_page(
            task_id=64, claim_token=TOKEN, page_number=1,
            requested_page_token=None, next_page_token=None, batch=None,
        )
    assert is_complete is True
    assert connection.committed
    assert cursor.catalog is None and cursor.outbox is None
    assert any(
        sql.startswith("UPDATE ingestion.ingestion_tasks") and p[0] == "COMPLETED"
        for sql, p in cursor.calls
    )
