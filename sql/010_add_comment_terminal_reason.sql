
BEGIN;

-- Records why comment pagination stopped without successfully
-- reaching the final API page.
--
-- NULL means no terminal access problem was recorded.
-- COMMENTS_DISABLED means YouTube refused comment access.
ALTER TABLE ingestion.comment_pagination_state
ADD COLUMN IF NOT EXISTS terminal_reason VARCHAR(50);

COMMENT ON COLUMN
    ingestion.comment_pagination_state.terminal_reason
IS 'Terminal reason when comment pagination cannot continue';

COMMIT;
