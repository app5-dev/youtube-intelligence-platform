
from src.youtube_intelligence_platform.database.connection import (
    get_db_connection,
)


class PostgresDiscoveryState:
    """
    Store the latest successful discovery scan per channel.

    Pending video IDs are maintained separately by
    PostgresPendingQueue.
    """

    def save(self, result):
        channel_id = result["channel_id"]

        if not isinstance(channel_id, str) or not channel_id:
            raise ValueError("Invalid channel_id")

        with get_db_connection() as conn:
            with conn.cursor() as cursor:
                cursor.execute(
                    """
                    INSERT INTO ingestion.discovery_state (
                        channel_id,
                        channel_handle,
                        last_scan_at,
                        status,
                        pages_scanned,
                        videos_discovered,
                        known_videos,
                        missing_video_count,
                        coverage
                    )
                    VALUES (
                        %s, %s, NOW(), 'SUCCESS',
                        %s, %s, %s, %s,
                        'RECENT_WINDOW_ONLY'
                    )
                    ON CONFLICT (channel_id)
                    DO UPDATE SET
                        channel_handle = EXCLUDED.channel_handle,
                        last_scan_at = EXCLUDED.last_scan_at,
                        status = EXCLUDED.status,
                        pages_scanned = EXCLUDED.pages_scanned,
                        videos_discovered =
                            EXCLUDED.videos_discovered,
                        known_videos = EXCLUDED.known_videos,
                        missing_video_count =
                            EXCLUDED.missing_video_count,
                        coverage = EXCLUDED.coverage
                    """,
                    (
                        channel_id,
                        result["channel_handle"],
                        result["pages_scanned"],
                        result["videos_discovered"],
                        result["known_videos"],
                        len(result["new_video_ids"]),
                    ),
                )

        return f"postgres:ingestion.discovery_state:{channel_id}"

    def get(self, channel_id):
        """Read the latest scan for a channel."""

        with get_db_connection() as conn:
            with conn.cursor() as cursor:
                cursor.execute(
                    """
                    SELECT
                        channel_id,
                        channel_handle,
                        last_scan_at,
                        status,
                        pages_scanned,
                        videos_discovered,
                        known_videos,
                        missing_video_count,
                        coverage
                    FROM ingestion.discovery_state
                    WHERE channel_id = %s
                    """,
                    (channel_id,),
                )

                row = cursor.fetchone()

        if row is None:
            return None

        fields = (
            "channel_id",
            "channel_handle",
            "last_scan_at",
            "status",
            "pages_scanned",
            "videos_discovered",
            "known_videos",
            "missing_video_count",
            "coverage",
        )

        return dict(zip(fields, row))
