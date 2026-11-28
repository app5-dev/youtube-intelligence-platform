
from tempfile import TemporaryDirectory
from pathlib import Path

from src.youtube_intelligence_platform.ingestion.video_discovery import (
    VideoDiscovery,
)


class FakeClient:
    def get_channel(self, handle):
        return {
            "id": "UC_TEST_DISCOVERY",
            "contentDetails": {
                "relatedPlaylists": {
                    "uploads": "UPLOADS_TEST"
                }
            },
        }

    def get_playlist_page(self, playlist_id, page_token):
        assert playlist_id == "UPLOADS_TEST"

        return {
            "items": [
                {
                    "contentDetails": {
                        "videoId": "VIDEO_A"
                    }
                },
                {
                    "contentDetails": {
                        "videoId": "VIDEO_B"
                    }
                },
            ]
        }


class FakeRegistry:
    def get_ingested_ids(self, channel_id):
        assert channel_id == "UC_TEST_DISCOVERY"
        return {"VIDEO_A"}


def main():
    with TemporaryDirectory() as directory:
        missing_path = Path(directory) / "does_not_exist"

        discovery = VideoDiscovery(
            client=FakeClient(),
            checkpoint_dir=missing_path,
            registry=FakeRegistry(),
        )

        result = discovery.discover(
            channel_handle="@test",
            max_pages=2,
        )

        assert result["new_video_ids"] == ["VIDEO_B"]
        assert result["known_videos"] == 1
        assert result["videos_discovered"] == 2
        assert result["pages_scanned"] == 1
        assert not missing_path.exists()

        print("PostgreSQL registry discovery: PASSED")
        print("No JSON checkpoint required: PASSED")


if __name__ == "__main__":
    main()
