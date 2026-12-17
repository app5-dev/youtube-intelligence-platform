
"""Write immutable YouTube comment-thread pages to HDFS Bronze.

This module only stores raw API data. PostgreSQL checkpoint
advancement and outbox registration belong to the ingestion worker.
"""

import hashlib
import json
import re
from datetime import datetime, timezone
from uuid import uuid4

from src.youtube_intelligence_platform.storage.hdfs_bronze import (
    HDFSBronzeStorage,
)
from src.youtube_intelligence_platform.storage.models import (
    BronzeWriteResult,
)


class HDFSCommentPageStorage(HDFSBronzeStorage):
    """Persist one page of raw comment threads with safe retries."""

    def save_page(
        self,
        channel_id: str,
        video_id: str,
        page_number: int,
        threads: list,
    ) -> BronzeWriteResult:
        """Save a nonempty comment page to immutable HDFS Bronze.

        A retry reuses the existing batch if thread IDs match.
        The writer never overwrites an already published batch.

        Args:
            channel_id: YouTube channel identifier.
            video_id: YouTube video identifier.
            page_number: One-based page sequence.
            threads: Raw commentThreads.list items.

        Returns:
            BronzeWriteResult containing the storage location,
            deterministic batch ID, record count and SHA-256.
        """

        # Validate HDFS partition identifiers.
        for name, value in (
            ("channel_id", channel_id),
            ("video_id", video_id),
        ):
            if (
                not isinstance(value, str)
                or not re.fullmatch(r"[A-Za-z0-9_-]+", value)
            ):
                raise ValueError(f"Invalid {name}")

        if (
            isinstance(page_number, bool)
            or not isinstance(page_number, int)
            or page_number < 1
        ):
            raise ValueError("page_number must be positive")

        if not isinstance(threads, list) or not threads:
            raise ValueError("Cannot write an empty comment page")

        # Preserve the original comment-thread objects.
        thread_ids = [
            item.get("id") if isinstance(item, dict) else None
            for item in threads
        ]

        if any(
            not isinstance(value, str) or not value
            for value in thread_ids
        ):
            raise ValueError("Every thread must have an ID")

        if len(thread_ids) != len(set(thread_ids)):
            raise ValueError("Duplicate thread IDs")

        # Stable identity for this video and page number.
        identity = (
            f"comments_initial|{channel_id}|"
            f"{video_id}|page={page_number}"
        )

        batch_id = hashlib.sha256(
            identity.encode("utf-8")
        ).hexdigest()

        storage_key = (
            f"comments/initial/"
            f"channel_id={channel_id}/"
            f"video_id={video_id}/"
            f"batch_{batch_id}.json"
        )

        destination = f"{self.hdfs_root}/{storage_key}"

        # Idempotent retry: validate and reuse existing Bronze.
        if self._exists(destination):
            previous = self._read(destination)
            document = json.loads(previous)
            metadata = document.get("metadata", {})

            stored_ids = [
                item.get("id")
                for item in document.get("raw", [])
            ]

            if (
                metadata.get("batch_id") != batch_id
                or metadata.get("channel_id") != channel_id
                or metadata.get("video_id") != video_id
                or metadata.get("page_number") != page_number
                or metadata.get("record_count") != len(threads)
                or stored_ids != thread_ids
            ):
                raise ValueError(
                    "Existing comment batch does not match this page"
                )

            return self._result(
                batch_id,
                storage_key,
                previous,
                len(threads),
            )

        # Construct the Bronze envelope.
        document = {
            "metadata": {
                "source": "youtube_data_api_v3",
                "entity": "comment_thread",
                "operation": "comments_initial",
                "channel_id": channel_id,
                "video_id": video_id,
                "page_number": page_number,
                "batch_id": batch_id,
                "record_count": len(threads),
                "ingested_at": datetime.now(
                    timezone.utc
                ).isoformat(),
            },
            "raw": threads,
        }

        content = json.dumps(
            document,
            ensure_ascii=False,
            indent=2,
        ).encode("utf-8")

        checksum = self._checksum(content)

        self._mkdirs(destination.rsplit("/", 1)[0])

        # Write to a temporary HDFS path first.
        staging = f"{destination}.staging-{uuid4().hex}"

        try:
            self._create(staging, content)

            # Verify uploaded bytes before publication.
            if self._checksum(self._read(staging)) != checksum:
                raise RuntimeError(
                    "Comment staging checksum mismatch"
                )

            if self._exists(destination):
                raise RuntimeError(
                    "Destination appeared concurrently"
                )

            # Publish using the inherited HDFS rename operation.
            self._rename(staging, destination)

            # Verify the final object.
            if self._checksum(self._read(destination)) != checksum:
                raise RuntimeError(
                    "Published comment checksum mismatch"
                )

        finally:
            # Only remove leftover temporary files.
            if self._exists(staging):
                self._delete(staging)

        return self._result(
            batch_id,
            storage_key,
            content,
            len(threads),
        )
