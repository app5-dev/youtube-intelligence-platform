
BEGIN;

-- Persist pagination progress for a comment-ingestion task.
--
-- Each checkpoint belongs to one existing ingestion task.
-- No changes are made to the video_initial workflow.

CREATE TABLE IF NOT EXISTS ingestion.comment_pagination_state (
    task_id BIGINT PRIMARY KEY
        REFERENCES ingestion.ingestion_tasks(task_id)
        ON DELETE RESTRICT,

    -- YouTube token to request the next page.
    -- NULL means either the first page or no next page;
    -- is_complete distinguishes those situations.
    next_page_token TEXT,

    -- Number of pages safely processed.
    pages_completed INTEGER NOT NULL DEFAULT 0
        CHECK (pages_completed >= 0),

    -- Number of top-level comments collected.
    threads_collected BIGINT NOT NULL DEFAULT 0
        CHECK (threads_collected >= 0),

    -- Most recently committed Bronze batch.
    -- NULL before the first nonempty batch.
    last_bronze_batch_id TEXT
        REFERENCES ingestion.bronze_batches(batch_id),

    -- Whether the initial pagination has finished.
    is_complete BOOLEAN NOT NULL DEFAULT FALSE,

    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    completed_at TIMESTAMPTZ,

    CONSTRAINT comment_pagination_completion_check
        CHECK (
            (is_complete = FALSE AND completed_at IS NULL)
            OR
            (is_complete = TRUE AND completed_at IS NOT NULL)
        )
);

COMMIT;
