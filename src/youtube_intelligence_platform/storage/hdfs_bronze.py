
import hashlib
import json
import os
import re
from datetime import datetime, timezone
from urllib.parse import quote
from uuid import uuid4

import requests

from src.youtube_intelligence_platform.storage.idempotency import (
    generate_batch_id,
)
from src.youtube_intelligence_platform.storage.models import (
    BronzeWriteResult,
)


class HDFSBronzeStorage:
    OPERATION_DIRECTORIES = {
        "historical_backfill": "backfill",
        "video_initial": "initial",
    }

    def __init__(
        self,
        hdfs_root=None,
        webhdfs_url=None,
        hdfs_user=None,
    ):
        self.hdfs_root = (
            hdfs_root
            or os.environ.get("HDFS_ROOT", "/youtube/bronze")
        ).rstrip("/")

        self.webhdfs_url = (
            webhdfs_url
            or os.environ.get(
                "HDFS_WEBHDFS_URL",
                "http://namenode:9870",
            )
        ).rstrip("/")

        self.hdfs_user = (
            hdfs_user
            or os.environ.get("HDFS_USER", "hadoop")
        )

        self.session = requests.Session()

    def _url(self, path):
        if not path.startswith("/"):
            raise ValueError("HDFS path must be absolute")

        encoded = quote(path, safe="/=._-")
        return f"{self.webhdfs_url}/webhdfs/v1{encoded}"

    def _params(self, operation, **extra):
        return {
            "op": operation,
            "user.name": self.hdfs_user,
            **extra,
        }

    def _exists(self, path):
        response = self.session.get(
            self._url(path),
            params=self._params("GETFILESTATUS"),
            timeout=20,
        )

        if response.status_code == 404:
            return False

        response.raise_for_status()
        return True

    def _mkdirs(self, path):
        response = self.session.put(
            self._url(path),
            params=self._params("MKDIRS"),
            timeout=20,
        )
        response.raise_for_status()

        if response.json().get("boolean") is not True:
            raise RuntimeError(
                f"Failed to create HDFS directory: {path}"
            )

    def _create(self, path, content):
        # First request: obtain the DataNode URL.
        response = self.session.put(
            self._url(path),
            params=self._params(
                "CREATE",
                overwrite="false",
            ),
            allow_redirects=False,
            timeout=20,
        )
        response.raise_for_status()

        if response.status_code != 307:
            raise RuntimeError(
                f"Expected CREATE redirect, got "
                f"{response.status_code}"
            )

        # Second request: upload bytes to the DataNode.
        response = self.session.put(
            response.headers["Location"],
            data=content,
            timeout=60,
        )
        response.raise_for_status()

        if response.status_code != 201:
            raise RuntimeError(
                f"Expected CREATE 201, got "
                f"{response.status_code}"
            )

    def _read(self, path):
        response = self.session.get(
            self._url(path),
            params=self._params("OPEN"),
            allow_redirects=False,
            timeout=20,
        )
        response.raise_for_status()

        if response.status_code != 307:
            raise RuntimeError(
                f"Expected OPEN redirect, got "
                f"{response.status_code}"
            )

        response = self.session.get(
            response.headers["Location"],
            timeout=60,
        )
        response.raise_for_status()

        return response.content

    def _rename(self, source, destination):
        response = self.session.put(
            self._url(source),
            params=self._params(
                "RENAME",
                destination=destination,
            ),
            timeout=20,
        )
        response.raise_for_status()

        if response.json().get("boolean") is not True:
            raise RuntimeError(
                f"HDFS rename failed: {source}"
            )

    def _delete(self, path):
        response = self.session.delete(
            self._url(path),
            params=self._params("DELETE"),
            timeout=20,
        )

        if response.status_code == 404:
            return

        response.raise_for_status()

        if response.json().get("boolean") is not True:
            raise RuntimeError(
                f"HDFS deletion failed: {path}"
            )

    @staticmethod
    def _checksum(content):
        return hashlib.sha256(content).hexdigest()

    def _result(self, batch_id, storage_key, content, count):
        return BronzeWriteResult(
            batch_id=batch_id,
            storage_backend="hdfs",
            storage_key=storage_key,
            record_count=count,
            checksum_sha256=self._checksum(content),
        )

    def _validate_existing(
        self,
        destination,
        storage_key,
        channel_id,
        video_ids,
        batch_id,
        operation,
    ):
        content = self._read(destination)
        document = json.loads(content)

        metadata = document["metadata"]
        stored_ids = [video["id"] for video in document["raw"]]

        if metadata["channel_id"] != channel_id:
            raise ValueError("Channel ID mismatch")

        if metadata["batch_id"] != batch_id:
            raise ValueError("Batch ID mismatch")

        if metadata["operation"] != operation:
            raise ValueError("Operation mismatch")

        if len(stored_ids) != len(set(stored_ids)):
            raise ValueError("Duplicate stored video IDs")

        if set(stored_ids) != set(video_ids):
            raise ValueError("Video IDs mismatch")

        if metadata["record_count"] != len(stored_ids):
            raise ValueError("Record count mismatch")

        return self._result(
            batch_id,
            storage_key,
            content,
            len(stored_ids),
        )

    def save_videos(
        self,
        videos,
        channel_id,
        operation="historical_backfill",
    ):
        if not videos:
            raise ValueError("Cannot save an empty batch")

        if operation not in self.OPERATION_DIRECTORIES:
            raise ValueError(
                f"Unsupported operation: {operation}"
            )

        if not re.fullmatch(r"[A-Za-z0-9_-]+", channel_id):
            raise ValueError("Invalid channel_id")

        video_ids = [video["id"] for video in videos]

        if len(video_ids) != len(set(video_ids)):
            raise ValueError("Duplicate video IDs in batch")

        batch_id = generate_batch_id(
            channel_id=channel_id,
            video_ids=video_ids,
            operation=operation,
        )

        folder = self.OPERATION_DIRECTORIES[operation]

        storage_key = (
            f"videos/{folder}/"
            f"channel_id={channel_id}/"
            f"batch_{batch_id}.json"
        )

        destination = f"{self.hdfs_root}/{storage_key}"

        # Idempotent retry: reuse a published batch.
        if self._exists(destination):
            print(f"Reusing HDFS batch: {destination}")

            return self._validate_existing(
                destination,
                storage_key,
                channel_id,
                video_ids,
                batch_id,
                operation,
            )

        document = {
            "metadata": {
                "source": "youtube_data_api_v3",
                "entity": "video",
                "operation": operation,
                "channel_id": channel_id,
                "batch_id": batch_id,
                "ingested_at": datetime.now(
                    timezone.utc
                ).isoformat(),
                "record_count": len(videos),
            },
            "raw": videos,
        }

        content = json.dumps(
            document,
            ensure_ascii=False,
            indent=2,
        ).encode("utf-8")

        self._publish(destination, content)
        return self._result(batch_id, storage_key, content, len(videos))

    def save_comments(self, video_id, comments):
        """Publish one immutable page. Edits produce a new content hash."""
        if not comments or not re.fullmatch(r"[A-Za-z0-9_-]+", video_id):
            raise ValueError("Expected a nonempty page and a valid video ID")
        content = json.dumps(
            {"video_id": video_id, "comments": comments},
            sort_keys=True, ensure_ascii=False, separators=(",", ":"),
        ).encode("utf-8")
        batch_id = self._checksum(content)
        key = f"comments/video_id={video_id}/batch_{batch_id}.json"
        destination = f"{self.hdfs_root}/{key}"
        if not self._exists(destination):
            self._publish(destination, content)
        elif self._checksum(self._read(destination)) != batch_id:
            raise ValueError("Corrupt comment batch")
        return self._result(batch_id, key, content, len(comments))

    def _publish(self, destination, content):
        checksum = self._checksum(content)

        directory = destination.rsplit("/", 1)[0]
        self._mkdirs(directory)

        # Unique staging filename for this attempt.
        staging = f"{destination}.staging-{uuid4().hex}"

        try:
            self._create(staging, content)

            uploaded = self._read(staging)

            if self._checksum(uploaded) != checksum:
                raise RuntimeError(
                    "HDFS staging checksum mismatch"
                )

            # Single-writer assumption:
            # reject unexpected concurrent publication.
            if self._exists(destination):
                raise RuntimeError(
                    "Batch destination appeared during upload"
                )

            self._rename(staging, destination)

            published = self._read(destination)

            if self._checksum(published) != checksum:
                raise RuntimeError(
                    "Published HDFS checksum mismatch"
                )

        finally:
            # A successful HDFS rename removes the staging path.
            # Delete it only if it still exists.
            if self._exists(staging):
                self._delete(staging)

        print(f"HDFS batch saved: {destination}")
