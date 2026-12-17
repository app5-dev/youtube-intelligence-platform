
BEGIN;

-- Identify the worker currently authorized to process
-- a comment-ingestion task.
--
-- Storing this in the comment-specific table avoids changing
-- the existing video_initial worker's database contract.

ALTER TABLE ingestion.comment_pagination_state
ADD COLUMN IF NOT EXISTS claim_token UUID;

COMMIT;
