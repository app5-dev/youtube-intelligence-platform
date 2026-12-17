
import argparse


class CommentPageWorker:
    """Coordinate the existing API, HDFS and PostgreSQL components."""

    def __init__(self, *, client, queue, storage, completion):
        """Inject dependencies without duplicating their logic.

        Args:
            client: YouTubeClient instance.
            queue: PostgresCommentTaskQueue instance.
            storage: HDFSCommentPageStorage instance.
            completion: PostgresCommentPageCompletion instance.
        """
        self.client = client
        self.queue = queue
        self.storage = storage
        self.completion = completion

    @staticmethod
    def _is_comments_disabled_error(error: Exception) -> bool:
        """Identify YouTube's specific commentsDisabled API error.

        Only an HTTP 403 error explicitly reporting the
        'commentsDisabled' reason is considered terminal.

        Other errors must be handled by the normal failure
        recovery mechanism.

        Args:
            error: Exception returned by YouTubeClient.

        Returns:
            True if the API reports disabled comments.
            False otherwise.
        """
        error_text = str(error)

        return (
            "YouTube API request failed:" in error_text
            and "HTTP 403" in error_text
            and "commentsDisabled" in error_text
        )

    def run_one(
        self,
        channel_id: str,
        page_size: int = 25,
        lease_seconds: int = 300,
    ):
        """Process exactly one page from one claimed comment task.

        Steps:
            1. Validate the worker parameters.
            2. Claim one task and its pagination checkpoint.
            3. Retrieve the corresponding YouTube comment page.
            4. Handle disabled comments if necessary.
            5. Save nonempty comment pages to HDFS Bronze.
            6. Complete the page in one PostgreSQL transaction.
            7. Record failures without advancing the checkpoint.

        Args:
            channel_id: YouTube channel identifier.
            page_size: Maximum comments per API page (1-100).
            lease_seconds: Worker ownership lease duration.

        Returns:
            A dictionary describing the processed page,
            or None when no eligible task exists.

        Raises:
            ValueError: Invalid parameters or API response.
            RuntimeError: API or PostgreSQL processing failure.
            Exception: Other HDFS or database errors.
        """

        # ======================================================
        # STEP 0: Validate input parameters
        # ======================================================

        if not isinstance(channel_id, str) or not channel_id.strip():
            raise ValueError("channel_id must be nonempty")

        if (
            isinstance(page_size, bool)
            or not isinstance(page_size, int)
            or not 1 <= page_size <= 100
        ):
            raise ValueError("page_size must be between 1 and 100")

        if (
            isinstance(lease_seconds, bool)
            or not isinstance(lease_seconds, int)
            or lease_seconds < 1
        ):
            raise ValueError("lease_seconds must be positive")

        # ======================================================
        # STEP 1: Claim one PostgreSQL ingestion task
        # ======================================================

        task = self.queue.claim_one(
            channel_id=channel_id,
            lease_seconds=lease_seconds,
        )

        if task is None:
            return None

        # The checkpoint stores the number of completed pages.
        # The next requested page is therefore pages_completed + 1.
        page_number = task.pages_completed + 1

        try:

            # ==================================================
            # STEP 2: Retrieve one page from the YouTube API
            # ==================================================

            try:
                response = self.client.get_comment_threads_page(
                    video_id=task.video_id,
                    page_token=task.page_token,
                    max_results=page_size,
                    order="time",
                )

            except RuntimeError as api_error:

                # ==============================================
                # STEP 2.1: Handle disabled comments
                # ==============================================

                if not self._is_comments_disabled_error(api_error):
                    # HTTP 500, timeouts, quota errors and other
                    # API failures follow the normal retry path.
                    raise

                # YouTube explicitly reports that comments
                # are disabled for this video.
                #
                # This is not equivalent to a video containing
                # zero comments.
                #
                # We must not:
                #   - write an empty Bronze batch;
                #   - advance the page counter;
                #   - retry this task indefinitely.
                #
                # The queue method must atomically:
                #   - verify the worker's claim token and lease;
                #   - set terminal_reason = COMMENTS_DISABLED;
                #   - finalize pagination;
                #   - mark the task COMPLETED;
                #   - release the claim token.

                handled = self.queue.mark_comments_disabled(
                    task.task_id,
                    task.claim_token,
                )

                if not handled:
                    raise RuntimeError(
                        "Cannot finalize COMMENTS_DISABLED: "
                        "worker claim is no longer valid"
                    ) from api_error

                # Successful terminal handling.
                # No HDFS or outbox write is required.
                return {
                    "task_id": task.task_id,
                    "video_id": task.video_id,
                    "page_number": page_number,
                    "threads_collected": 0,
                    "batch_id": None,
                    "is_complete": True,
                    "terminal_reason": "COMMENTS_DISABLED",
                }

            # ==================================================
            # STEP 2.2: Validate the successful API response
            # ==================================================

            if (
                not isinstance(response, dict)
                or not isinstance(response.get("items"), list)
            ):
                raise ValueError(
                    "Invalid commentThreads API response"
                )

            threads = response["items"]
            next_token = response.get("nextPageToken")

            if next_token is not None and (
                not isinstance(next_token, str)
                or not next_token.strip()
            ):
                raise ValueError("Invalid nextPageToken")

            # Prevent an infinite pagination loop.
            if next_token is not None and next_token == task.page_token:
                raise ValueError("Repeated pagination token")

            # An empty page with a continuation token is not
            # considered a valid completed page.
            #
            # We deliberately reject this situation to avoid
            # silently skipping comments.
            if not threads and next_token is not None:
                raise ValueError(
                    "Empty page with continuation token"
                )

            # ==================================================
            # STEP 3: Write raw comment threads into HDFS Bronze
            # ==================================================

            # Empty final pages do not produce Bronze batches.
            batch = None

            if threads:
                batch = self.storage.save_page(
                    channel_id=task.channel_id,
                    video_id=task.video_id,
                    page_number=page_number,
                    threads=threads,
                )

            # ==================================================
            # STEP 4: PostgreSQL atomic page completion
            # ==================================================

            # This component performs the following operations
            # in a single PostgreSQL transaction:
            #
            # 1. Verify claim token and active lease.
            # 2. Register the immutable Bronze batch.
            # 3. Register the Kafka outbox event.
            # 4. Advance the pagination checkpoint.
            # 5. Return the task to PENDING or mark COMPLETED.
            #
            # If one operation fails, PostgreSQL rolls back.

            finished = self.completion.complete_page(
                task_id=task.task_id,
                claim_token=task.claim_token,
                page_number=page_number,
                requested_page_token=task.page_token,
                next_page_token=next_token,
                batch=batch,
            )

            # ==================================================
            # STEP 5: Return the successful processing result
            # ==================================================

            return {
                "task_id": task.task_id,
                "video_id": task.video_id,
                "page_number": page_number,
                "threads_collected": len(threads),
                "batch_id": batch.batch_id if batch else None,
                "is_complete": finished,
                "terminal_reason": None,
            }

        except Exception as exc:

            # ==================================================
            # STEP 6: Record retryable processing failures
            # ==================================================

            # If API retrieval, HDFS storage or PostgreSQL
            # completion fails, we record the failure.
            #
            # mark_failed() verifies that the current worker
            # still owns the task.
            #
            # It must NOT:
            #   - advance the pagination checkpoint;
            #   - remove previously saved Bronze batches;
            #   - modify another worker's claim.

            try:
                self.queue.mark_failed(
                    task.task_id,
                    task.claim_token,
                    str(exc),
                )

            except Exception as failure_error:

                # Never replace the original error with a
                # secondary error from failure recording.
                print(
                    "WARNING: Could not record task failure:",
                    failure_error,
                )

            # Preserve the original exception and traceback.
            raise


def main():
    """Execute one comment-ingestion page from the command line."""

    # ==========================================================
    # STEP 1: Parse command-line arguments
    # ==========================================================

    parser = argparse.ArgumentParser(
        description="Ingest one YouTube comment page"
    )

    parser.add_argument(
        "--channel-id",
        required=True,
        help="YouTube channel ID",
    )

    parser.add_argument(
        "--page-size",
        type=int,
        default=100,
        help="Maximum comment threads per API page",
    )

    parser.add_argument(
        "--lease-seconds",
        type=int,
        default=300,
        help="Duration of the PostgreSQL task lease",
    )

    # Allows direct access to WebHDFS from Windows.
    # For example: http://127.0.0.1:9870
    #
    # When omitted, HDFSBronzeStorage uses its normal
    # environment-based configuration.
    parser.add_argument(
        "--webhdfs-url",
        type=str,
        default=None,
        help="Optional WebHDFS endpoint",
    )

    args = parser.parse_args()

    # ==========================================================
    # STEP 2: Import the existing project components
    # ==========================================================

    from src.youtube_intelligence_platform.api.youtube_client import (
        YouTubeClient,
    )

    from src.youtube_intelligence_platform.ingestion.postgres_comment_queue import (
        PostgresCommentTaskQueue,
    )

    from src.youtube_intelligence_platform.ingestion.postgres_comment_completion import (
        PostgresCommentPageCompletion,
    )

    from src.youtube_intelligence_platform.storage.hdfs_comment_pages import (
        HDFSCommentPageStorage,
    )

    # ==========================================================
    # STEP 3: Initialize the dependencies
    # ==========================================================

    client = YouTubeClient()

    storage = HDFSCommentPageStorage(
        webhdfs_url=args.webhdfs_url,
    )

    try:

        # ======================================================
        # STEP 4: Create the orchestration worker
        # ======================================================

        worker = CommentPageWorker(
            client=client,
            queue=PostgresCommentTaskQueue(),
            storage=storage,
            completion=PostgresCommentPageCompletion(),
        )

        # ======================================================
        # STEP 5: Process exactly one comment page
        # ======================================================

        result = worker.run_one(
            channel_id=args.channel_id,
            page_size=args.page_size,
            lease_seconds=args.lease_seconds,
        )

        print(
            "COMMENT PAGE WORKER:",
            result if result is not None else "NO WORK",
        )

    finally:

        # ======================================================
        # STEP 6: Release HTTP resources
        # ======================================================

        client.close()
        storage.session.close()


if __name__ == "__main__":
    main()
