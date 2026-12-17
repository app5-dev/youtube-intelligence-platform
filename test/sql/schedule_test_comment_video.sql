
-- Schedule one specific video for initial comment ingestion.
--
-- Safe to execute multiple times:
-- - No duplicate ingestion tasks.
-- - No duplicate pagination checkpoints.
-- - Existing task progress is preserved.

BEGIN;

-- 1. Create the task only if the video is registered.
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
FROM ingestion.ingested_videos
WHERE channel_id = 'UCAuUUnT6oDeKwE6v1NGQxug'
  AND video_id = '8WWrNbHvd44'
ON CONFLICT (
    channel_id,
    video_id,
    operation,
    scope_key
)
DO NOTHING;

-- 2. Initialize the pagination checkpoint.
INSERT INTO ingestion.comment_pagination_state (
    task_id,
    next_page_token,
    pages_completed,
    threads_collected,
    is_complete
)
SELECT
    task_id,
    NULL,
    0,
    0,
    FALSE
FROM ingestion.ingestion_tasks
WHERE channel_id = 'UCAuUUnT6oDeKwE6v1NGQxug'
  AND video_id = '8WWrNbHvd44'
  AND operation = 'comments_initial'
  AND scope_key = 'initial'
ON CONFLICT (task_id)
DO NOTHING;

COMMIT;

-- 3. Verify task registration.
SELECT
    t.task_id,
    t.channel_id,
    t.video_id,
    t.status,
    p.pages_completed,
    p.threads_collected,
    p.is_complete
FROM ingestion.ingestion_tasks AS t
JOIN ingestion.comment_pagination_state AS p
  ON p.task_id = t.task_id
WHERE t.channel_id = 'UCAuUUnT6oDeKwE6v1NGQxug'
  AND t.video_id = '8WWrNbHvd44'
  AND t.operation = 'comments_initial';
