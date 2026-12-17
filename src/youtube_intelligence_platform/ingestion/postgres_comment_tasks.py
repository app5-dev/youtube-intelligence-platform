

import argparse

from src.youtube_intelligence_platform.database.connection import (
    get_db_connection,
)


class PostgresCommentTaskScheduler:
    """Create initial comment-ingestion tasks without duplicates."""

    def schedule_initial(self, channel_id: str, limit: int = 50) -> int:
        """Create tasks and checkpoints for eligible videos.

        Args:
            channel_id: Channel ID registered in ingestion.channels.
            limit: Maximum number of new tasks to schedule.

        Returns:
            Number of tasks successfully created.

        The transaction guarantees that a newly created task
        and its initial pagination checkpoint exist together.
        """

        if not isinstance(channel_id, str) or not channel_id.strip():
            raise ValueError("channel_id must be a non-empty string")

        if (
            isinstance(limit, bool)
            or not isinstance(limit, int)
            or limit < 1
        ):
            raise ValueError("limit must be a positive integer")

        with get_db_connection() as conn:
            with conn.cursor() as cursor:
                cursor.execute(
                    """
                    WITH eligible AS (
                        -- Use only videos already ingested.
                        -- Skip videos already scheduled for comments.
                        SELECT v.channel_id, v.video_id
                        FROM ingestion.ingested_videos AS v
                        WHERE v.channel_id = %s
                          AND NOT EXISTS (
                              SELECT 1
                              FROM ingestion.ingestion_tasks AS t
                              WHERE t.channel_id = v.channel_id
                                AND t.video_id = v.video_id
                                AND t.operation = 'comments_initial'
                                AND t.scope_key = 'initial'
                          )
                        ORDER BY v.video_id
                        LIMIT %s
                    ),

                    inserted_tasks AS (
                        -- Create pending comment work.
                        -- Existing video_initial tasks are untouched.
                        INSERT INTO ingestion.ingestion_tasks (
                            channel_id,
                            video_id,
                            operation,
                            scope_key,
                            status
                        )
                        SELECT
                            channel_id,
                            video_id,
                            'comments_initial',
                            'initial',
                            'PENDING'
                        FROM eligible
                        WHERE TRUE
                        ON CONFLICT (
                            channel_id,
                            video_id,
                            operation,
                            scope_key
                        )
                        DO NOTHING
                        RETURNING task_id
                    ),

                    inserted_checkpoints AS (
                        -- A newly scheduled video starts at page one.
                        -- NULL next_page_token means first page here.
                        INSERT INTO ingestion.comment_pagination_state (
                            task_id
                        )
                        SELECT task_id
                        FROM inserted_tasks
                        WHERE TRUE
                        ON CONFLICT (task_id)
                        DO NOTHING
                        RETURNING task_id
                    )

                    SELECT
                        (SELECT COUNT(*) FROM inserted_tasks),
                        (SELECT COUNT(*) FROM inserted_checkpoints)
                    """,
                    (channel_id, limit),
                )

                tasks_created, checkpoints_created = cursor.fetchone()

                # Reject inconsistent scheduling and roll back.
                if tasks_created != checkpoints_created:
                    raise RuntimeError(
                        "Task/checkpoint count mismatch"
                    )

        return tasks_created


def main():
    """Run one comment scheduling operation from the command line."""

    parser = argparse.ArgumentParser(
        description="Schedule initial YouTube comment tasks"
    )

    parser.add_argument("--channel-id", required=True)
    parser.add_argument("--limit", type=int, default=10)

    args = parser.parse_args()

    scheduler = PostgresCommentTaskScheduler()

    created = scheduler.schedule_initial(
        channel_id=args.channel_id,
        limit=args.limit,
    )

    print("COMMENT TASK SCHEDULING")
    print("New tasks:", created)
    print("Initial checkpoints:", created)
    print("Existing video ingestion: unchanged")


if __name__ == "__main__":
    main()
