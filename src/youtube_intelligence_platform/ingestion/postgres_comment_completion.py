

import hashlib
import re
from datetime import datetime, timezone
from uuid import UUID, uuid4

from psycopg.types.json import Jsonb

from src.youtube_intelligence_platform.database.connection import (
    get_db_connection,
)
from src.youtube_intelligence_platform.storage.models import (
    BronzeWriteResult,
)


class PostgresCommentPageCompletion:
    """Safely complete one claimed comment-ingestion page."""

    OPERATION = "comments_initial"
    EVENT_TYPE = "bronze.comment_batch.published.v1"
    TOPIC = "youtube.bronze.comment-batches.v1"

    def complete_page(
        self,
        *,
        task_id: int,
        claim_token: UUID | str,
        page_number: int,
        requested_page_token: str | None,
        next_page_token: str | None,
        batch: BronzeWriteResult | None,
    ) -> bool:

        # Validate task and page numbers.
        if (
            isinstance(task_id, bool)
            or not isinstance(task_id, int)
            or task_id <= 0
        ):
            raise ValueError("Invalid task_id")

        if (
            isinstance(page_number, bool)
            or not isinstance(page_number, int)
            or page_number <= 0
        ):
            raise ValueError("Invalid page_number")

        # Normalize the worker's claim token.
        try:
            owner = UUID(str(claim_token))
        except (TypeError, ValueError, AttributeError) as exc:
            raise ValueError("Invalid claim_token") from exc

        # Validate YouTube pagination tokens.
        for name, value in (
            ("requested_page_token", requested_page_token),
            ("next_page_token", next_page_token),
        ):
            if value is not None and (
                not isinstance(value, str)
                or not value.strip()
            ):
                raise ValueError(f"Invalid {name}")

        # An empty page can finish a video, but cannot silently
        # skip ahead when the API reports more pages.
        if batch is None and next_page_token is not None:
            raise ValueError(
                "Cannot skip an empty page with a next token"
            )

        if batch is not None:
            if not isinstance(batch, BronzeWriteResult):
                raise ValueError("Expected BronzeWriteResult")

            if (
                batch.storage_backend != "hdfs"
                or batch.record_count < 1
            ):
                raise ValueError("Invalid HDFS Bronze batch")

            if not re.fullmatch(
                r"[0-9a-f]{64}",
                batch.checksum_sha256,
            ):
                raise ValueError("Invalid SHA-256 checksum")

        # All following SQL operations belong to one transaction.
        with get_db_connection() as conn:
            with conn.cursor() as cursor:

                # Lock the task and checkpoint together.
                # Use PostgreSQL's clock to verify the lease.
                cursor.execute(
                    """
                    SELECT
                        t.channel_id,
                        t.video_id,
                        t.status,
                        (
                            t.lease_expires_at >
                            statement_timestamp()
                        ) AS lease_valid,
                        p.claim_token,
                        p.pages_completed,
                        p.next_page_token,
                        p.is_complete
                    FROM ingestion.ingestion_tasks AS t
                    JOIN ingestion.comment_pagination_state AS p
                      ON p.task_id = t.task_id
                    WHERE t.task_id = %s
                      AND t.operation = 'comments_initial'
                      AND t.scope_key = 'initial'
                    FOR UPDATE OF t, p
                    """,
                    (task_id,),
                )

                state = cursor.fetchone()

                if state is None:
                    raise RuntimeError(
                        "Comment task or checkpoint not found"
                    )

                (
                    channel_id,
                    video_id,
                    status,
                    lease_valid,
                    stored_token,
                    pages_completed,
                    stored_page_token,
                    is_complete,
                ) = state

                # Reject workers that lost ownership.
                if (
                    status != "PROCESSING"
                    or not lease_valid
                    or stored_token != owner
                ):
                    raise RuntimeError(
                        "Stale claim, expired lease, or inactive task"
                    )

                if is_complete:
                    raise RuntimeError("Task already completed")

                # We cannot advance from page 1 directly to page 3.
                if pages_completed + 1 != page_number:
                    raise RuntimeError("Out-of-order comment page")

                # The API page must match the persisted checkpoint.
                if stored_page_token != requested_page_token:
                    raise RuntimeError(
                        "Page token does not match checkpoint"
                    )

                # Only nonempty pages generate Bronze catalog and
                # outbox records.
                if batch is not None:

                    # Reconstruct the deterministic batch identity
                    # used by HDFSCommentPageStorage.save_page().
                    identity = (
                        f"comments_initial|{channel_id}|"
                        f"{video_id}|page={page_number}"
                    )

                    expected_batch_id = hashlib.sha256(
                        identity.encode("utf-8")
                    ).hexdigest()

                    expected_storage_key = (
                        f"comments/initial/"
                        f"channel_id={channel_id}/"
                        f"video_id={video_id}/"
                        f"batch_{expected_batch_id}.json"
                    )

                    if (
                        batch.batch_id != expected_batch_id
                        or batch.storage_key != expected_storage_key
                    ):
                        raise ValueError(
                            "Comment Bronze batch ID/path mismatch"
                        )

                    # Register the Bronze batch.
                    # On retry, an existing row is reused.
                    cursor.execute(
                        """
                        INSERT INTO ingestion.bronze_batches (
                            batch_id,
                            channel_id,
                            operation,
                            storage_backend,
                            storage_key,
                            record_count,
                            checksum_sha256
                        )
                        VALUES (
                            %s, %s, 'comments_initial',
                            %s, %s, %s, %s
                        )
                        ON CONFLICT (batch_id) DO NOTHING
                        """,
                        (
                            batch.batch_id,
                            channel_id,
                            batch.storage_backend,
                            batch.storage_key,
                            batch.record_count,
                            batch.checksum_sha256,
                        ),
                    )

                    # Verify that a previously registered batch
                    # has exactly the expected immutable metadata.
                    cursor.execute(
                        """
                        SELECT
                            channel_id,
                            operation,
                            storage_backend,
                            storage_key,
                            record_count,
                            checksum_sha256
                        FROM ingestion.bronze_batches
                        WHERE batch_id = %s
                        FOR UPDATE
                        """,
                        (batch.batch_id,),
                    )

                    expected = (
                        channel_id,
                        self.OPERATION,
                        batch.storage_backend,
                        batch.storage_key,
                        batch.record_count,
                        batch.checksum_sha256,
                    )

                    if cursor.fetchone() != expected:
                        raise ValueError(
                            "Existing Bronze catalog mismatch"
                        )

                    # Build a comment-specific notification.
                    event_id = uuid4()

                    payload = {
                        "event_id": str(event_id),
                        "event_type": self.EVENT_TYPE,
                        "schema_version": 1,
                        "batch_id": batch.batch_id,
                        "channel_id": channel_id,
                        "video_id": video_id,
                        "page_number": page_number,
                        "operation": self.OPERATION,
                        "storage_backend": batch.storage_backend,
                        "storage_key": batch.storage_key,
                        "record_count": batch.record_count,
                        "checksum_sha256": batch.checksum_sha256,
                        "occurred_at": datetime.now(
                            timezone.utc
                        ).isoformat(),
                    }

                    # Register the event in the existing outbox.
                    # PostgreSQL does not publish directly to Kafka.
                    cursor.execute(
                        """
                        INSERT INTO ingestion.outbox_events (
                            event_id,
                            event_type,
                            aggregate_id,
                            topic,
                            event_key,
                            payload,
                            status
                        )
                        VALUES (
                            %s, %s, %s, %s, %s, %s, 'PENDING'
                        )
                        ON CONFLICT (aggregate_id, event_type)
                        DO NOTHING
                        """,
                        (
                            event_id,
                            self.EVENT_TYPE,
                            batch.batch_id,
                            self.TOPIC,
                            channel_id,
                            Jsonb(payload),
                        ),
                    )

                    # A retry must not silently accept an event
                    # that refers to different Bronze metadata.
                    cursor.execute(
                        """
                        SELECT topic, event_key, payload
                        FROM ingestion.outbox_events
                        WHERE aggregate_id = %s
                          AND event_type = %s
                        """,
                        (batch.batch_id, self.EVENT_TYPE),
                    )

                    existing_event = cursor.fetchone()

                    if existing_event is None:
                        raise RuntimeError(
                            "Outbox event registration failed"
                        )

                    stored_topic, stored_key, stored_payload = (
                        existing_event
                    )

                    required_fields = (
                        "event_type",
                        "schema_version",
                        "batch_id",
                        "channel_id",
                        "video_id",
                        "page_number",
                        "operation",
                        "storage_backend",
                        "storage_key",
                        "record_count",
                        "checksum_sha256",
                    )

                    if (
                        stored_topic != self.TOPIC
                        or stored_key != channel_id
                        or any(
                            stored_payload.get(field) != payload[field]
                            for field in required_fields
                        )
                    ):
                        raise ValueError(
                            "Existing outbox event mismatch"
                        )

                # No next token means that initial pagination ended.
                finished = next_page_token is None

                # Advance the checkpoint only after the batch and
                # outbox event have been registered successfully.
                cursor.execute(
                    """
                    UPDATE ingestion.comment_pagination_state
                    SET
                        next_page_token = %s,
                        pages_completed = pages_completed + 1,
                        threads_collected =
                            threads_collected + %s,
                        last_bronze_batch_id = COALESCE(
                            %s,
                            last_bronze_batch_id
                        ),
                        is_complete = %s,
                        completed_at =
                            CASE
                                WHEN %s THEN NOW()
                                ELSE NULL
                            END,
                        claim_token = NULL,
                        updated_at = NOW()
                    WHERE task_id = %s
                      AND claim_token = %s
                    """,
                    (
                        next_page_token,
                        batch.record_count if batch else 0,
                        batch.batch_id if batch else None,
                        finished,
                        finished,
                        task_id,
                        owner,
                    ),
                )

                if cursor.rowcount != 1:
                    raise RuntimeError(
                        "Pagination checkpoint update rejected"
                    )

                # We process one page per claim.
                #
                # If another page exists, release the task back
                # to PENDING with its new checkpoint.
                #
                # If no more pages exist, complete the task.
                new_status = (
                    "COMPLETED" if finished else "PENDING"
                )

                cursor.execute(
                    """
                    UPDATE ingestion.ingestion_tasks
                    SET
                        status = %s,
                        claimed_at = NULL,
                        lease_expires_at = NULL,
                        completed_at =
                            CASE
                                WHEN %s THEN NOW()
                                ELSE NULL
                            END,
                        error_message = NULL,
                        updated_at = NOW()
                    WHERE task_id = %s
                      AND status = 'PROCESSING'
                    """,
                    (new_status, finished, task_id),
                )

                if cursor.rowcount != 1:
                    raise RuntimeError(
                        "Comment task update rejected"
                    )

        # The connection context commits the transaction.
        return finished
