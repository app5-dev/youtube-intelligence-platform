
"""Claim comment-ingestion tasks safely using PostgreSQL.

This module only assigns work to a worker. It does not call
the YouTube API, write to HDFS, or publish Kafka events.
"""

from dataclasses import dataclass
from uuid import UUID, uuid4

from src.youtube_intelligence_platform.database.connection import (
    get_db_connection,
)


@dataclass(frozen=True)
class ClaimedCommentTask:
    """Describe the comment task assigned to one worker."""

    task_id: int
    channel_id: str
    video_id: str
    page_token: str | None
    pages_completed: int
    claim_token: UUID


class PostgresCommentTaskQueue:
    """Claim one available comment task at a time."""

    def claim_one(
        self,
        channel_id: str,
        lease_seconds: int = 300,
    ) -> ClaimedCommentTask | None:
        """Claim one pending, failed, or expired comment task.

        PostgreSQL row locking prevents competing workers from
        claiming the same task simultaneously.

        The claim token will later be checked before allowing
        checkpoint updates or task completion.

        Returns:
            ClaimedCommentTask if work is available, otherwise None.
        """

        if not isinstance(channel_id, str) or not channel_id.strip():
            raise ValueError("Invalid channel_id")

        if (
            isinstance(lease_seconds, bool)
            or not isinstance(lease_seconds, int)
            or lease_seconds < 1
        ):
            raise ValueError("Invalid lease_seconds")

        with get_db_connection() as conn:
            with conn.cursor() as cursor:

                # Select one eligible task.
                # SKIP LOCKED prevents waiting on a task already
                # locked by another transaction.
                cursor.execute(
                    """
                    SELECT
                        t.task_id,
                        t.channel_id,
                        t.video_id,
                        p.next_page_token,
                        p.pages_completed
                    FROM ingestion.ingestion_tasks AS t
                    JOIN ingestion.comment_pagination_state AS p
                      ON p.task_id = t.task_id
                    WHERE t.channel_id = %s
                      AND t.operation = 'comments_initial'
                      AND t.scope_key = 'initial'
                      AND p.is_complete = FALSE
                      AND (
                          t.status IN ('PENDING', 'FAILED')
                          OR (
                              t.status = 'PROCESSING'
                              AND t.lease_expires_at <= NOW()
                          )
                      )
                    ORDER BY t.created_at, t.task_id
                    LIMIT 1
                    FOR UPDATE OF t SKIP LOCKED
                    """,
                    (channel_id,),
                )

                row = cursor.fetchone()

                if row is None:
                    return None

                (
                    task_id,
                    db_channel_id,
                    video_id,
                    page_token,
                    pages_completed,
                ) = row

                # Generate a new ownership token.
                claim_token = uuid4()

                # Mark the task as PROCESSING.
                # Increment retry_count only when recovering
                # previously attempted work.
                cursor.execute(
                    """
                    UPDATE ingestion.ingestion_tasks
                    SET
                        retry_count = retry_count +
                            CASE
                                WHEN status = 'PENDING' THEN 0
                                ELSE 1
                            END,
                        status = 'PROCESSING',
                        claimed_at = NOW(),
                        lease_expires_at =
                            NOW() + make_interval(secs => %s),
                        error_message = NULL,
                        updated_at = NOW()
                    WHERE task_id = %s
                    """,
                    (lease_seconds, task_id),
                )

                if cursor.rowcount != 1:
                    raise RuntimeError("Task claim failed")

                # Store the token in our comment-specific
                # pagination state.
                cursor.execute(
                    """
                    UPDATE ingestion.comment_pagination_state
                    SET claim_token = %s,
                        updated_at = NOW()
                    WHERE task_id = %s
                    """,
                    (claim_token, task_id),
                )

                if cursor.rowcount != 1:
                    raise RuntimeError(
                        "Comment claim-token assignment failed"
                    )

                # The connection context commits both updates
                # together when the method exits successfully.
                return ClaimedCommentTask(
                    task_id=task_id,
                    channel_id=db_channel_id,
                    video_id=video_id,
                    page_token=page_token,
                    pages_completed=pages_completed,
                    claim_token=claim_token,
                )

    def mark_failed(self, task_id: int, claim_token, error: str) -> bool:
        """Record a failed comment task if this worker still owns it.

        The pagination checkpoint is never advanced on failure.

        Returns:
            True if the task was marked FAILED.
            False if the lease expired or ownership changed.
        """
        from uuid import UUID

        owner = UUID(str(claim_token))
        message = str(error)[:2000]

        with get_db_connection() as conn:
            with conn.cursor() as cursor:

                # Lock the task and checkpoint together.
                # A stale worker cannot modify another worker's state.
                cursor.execute(
                    """
                    SELECT t.task_id
                    FROM ingestion.ingestion_tasks AS t
                    JOIN ingestion.comment_pagination_state AS p
                      ON p.task_id = t.task_id
                    WHERE t.task_id = %s
                      AND t.operation = 'comments_initial'
                      AND t.status = 'PROCESSING'
                      AND t.lease_expires_at > statement_timestamp()
                      AND p.claim_token = %s
                    FOR UPDATE OF t, p
                    """,
                    (task_id, owner),
                )

                if cursor.fetchone() is None:
                    return False

                # Record the failure without changing pagination.
                cursor.execute(
                    """
                    UPDATE ingestion.ingestion_tasks
                    SET status = 'FAILED',
                        error_message = %s,
                        claimed_at = NULL,
                        lease_expires_at = NULL,
                        updated_at = NOW()
                    WHERE task_id = %s
                    """,
                    (message, task_id),
                )

                if cursor.rowcount != 1:
                    raise RuntimeError("Failed to record task error")

                # Release the previous worker's ownership token.
                cursor.execute(
                    """
                    UPDATE ingestion.comment_pagination_state
                    SET claim_token = NULL,
                        updated_at = NOW()
                    WHERE task_id = %s
                      AND claim_token = %s
                    """,
                    (task_id, owner),
                )

                if cursor.rowcount != 1:
                    raise RuntimeError("Failed to release claim")

        return True


    def mark_comments_disabled(
        self,
        task_id: int,
        claim_token,
    ) -> bool:
        """Finalize a task whose YouTube comments are disabled.

        This operation is atomic and ownership-protected.

        It does not create a Bronze batch or outbox event.
        Previously completed pages, if any, remain registered.

        Returns:
            True if this worker successfully finalized the task.
            False if the claim is stale or the lease has expired.
        """
        from uuid import UUID

        owner = UUID(str(claim_token))

        with get_db_connection() as conn:
            with conn.cursor() as cursor:

                # Lock both rows and verify that this worker still
                # owns an active claim.
                cursor.execute(
                    """
                    SELECT t.task_id
                    FROM ingestion.ingestion_tasks AS t
                    JOIN ingestion.comment_pagination_state AS p
                      ON p.task_id = t.task_id
                    WHERE t.task_id = %s
                      AND t.operation = 'comments_initial'
                      AND t.scope_key = 'initial'
                      AND t.status = 'PROCESSING'
                      AND t.lease_expires_at > statement_timestamp()
                      AND p.claim_token = %s
                      AND p.is_complete = FALSE
                    FOR UPDATE OF t, p
                    """,
                    (task_id, owner),
                )

                if cursor.fetchone() is None:
                    return False

                # Finalize pagination without incrementing the
                # page count: no API page was successfully fetched.
                cursor.execute(
                    """
                    UPDATE ingestion.comment_pagination_state
                    SET
                        next_page_token = NULL,
                        is_complete = TRUE,
                        completed_at = NOW(),
                        terminal_reason = 'COMMENTS_DISABLED',
                        claim_token = NULL,
                        updated_at = NOW()
                    WHERE task_id = %s
                      AND claim_token = %s
                    """,
                    (task_id, owner),
                )

                if cursor.rowcount != 1:
                    raise RuntimeError(
                        "Could not finalize comment checkpoint"
                    )

                # COMPLETED means no further initial ingestion
                # work remains. The error_message preserves the
                # reason that no comments could be fetched.
                cursor.execute(
                    """
                    UPDATE ingestion.ingestion_tasks
                    SET
                        status = 'COMPLETED',
                        completed_at = NOW(),
                        claimed_at = NULL,
                        lease_expires_at = NULL,
                        error_message = 'COMMENTS_DISABLED',
                        updated_at = NOW()
                    WHERE task_id = %s
                      AND status = 'PROCESSING'
                    """,
                    (task_id,),
                )

                if cursor.rowcount != 1:
                    raise RuntimeError(
                        "Could not finalize comment task"
                    )

        return True
