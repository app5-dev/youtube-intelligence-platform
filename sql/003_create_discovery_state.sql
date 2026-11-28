
BEGIN;

CREATE TABLE IF NOT EXISTS ingestion.discovery_state (
    channel_id VARCHAR(100) PRIMARY KEY
        REFERENCES ingestion.channels(channel_id),

    channel_handle VARCHAR(255) NOT NULL,

    last_scan_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    status VARCHAR(20) NOT NULL DEFAULT 'SUCCESS'
        CHECK (status IN ('SUCCESS', 'FAILED')),

    pages_scanned INTEGER NOT NULL DEFAULT 0
        CHECK (pages_scanned >= 0),

    videos_discovered INTEGER NOT NULL DEFAULT 0
        CHECK (videos_discovered >= 0),

    known_videos INTEGER NOT NULL DEFAULT 0
        CHECK (known_videos >= 0),

    missing_video_count INTEGER NOT NULL DEFAULT 0
        CHECK (missing_video_count >= 0),

    coverage VARCHAR(50) NOT NULL
        DEFAULT 'RECENT_WINDOW_ONLY'
);

COMMIT;
