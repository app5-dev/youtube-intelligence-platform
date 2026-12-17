#Communicate with YouTube API, handle pagination and batching


import os

import requests
from dotenv import load_dotenv

import logging

from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

BASE_URL = "https://www.googleapis.com/youtube/v3"


class CommentsDisabled(RuntimeError):
    """YouTube explicitly disabled comments on this video."""


class YouTubeClient:
    def __init__(self, api_key=None):
        load_dotenv()

        self.api_key = api_key or os.getenv("YOUTUBE_API_KEY")

        if not self.api_key:
            raise ValueError("Missing YOUTUBE_API_KEY")

        self.session = requests.Session()

        retry_policy = Retry(
            total=4,
            connect=4,
            read=2,
            backoff_factor=2,
            status_forcelist=[429, 500, 502, 503, 504],
            allowed_methods=["GET"],
            respect_retry_after_header=True,
        )

        adapter = HTTPAdapter(max_retries=retry_policy)

        self.session.mount("https://", adapter)
        self.session.mount("http://", adapter)


    def get_json(self, endpoint, params):
        try:
            response = self.session.get(
                f"{BASE_URL}/{endpoint}",
                params={**params, "key": self.api_key},
                timeout=30,
            )
        except requests.RequestException as exc:
            # The request URL can contain the API key.
            raise RuntimeError(
                f"YouTube {endpoint} failed: {type(exc).__name__}"
            ) from None

        if not response.ok:
            try:
                error = response.json().get("error", {})
                message = error.get("message", "Unknown API error")
                reasons = [
                    item.get("reason")
                    for item in error.get("errors", [])
                ]
            except ValueError:
                message = "Non-JSON API error"
                reasons = []

            if response.status_code == 403 and "commentsDisabled" in reasons:
                raise CommentsDisabled("Comments are disabled")
            raise RuntimeError(
                f"YouTube API request failed: "
                f"HTTP {response.status_code}, "
                f"reasons={reasons}, "
                f"message={message}"
            )
        return response.json()

    def get_channel(self, handle):
        response = self.get_json(
            "channels",
            {
                "part": "contentDetails,snippet,statistics",
                "forHandle": handle,
            },
        )

        items = response.get("items", [])

        if not items:
            raise ValueError(f"Channel not found: {handle}")

        return items[0]

    def get_playlist_page(self, playlist_id, page_token=None):
        params = {
            "part": "contentDetails",
            "playlistId": playlist_id,
            "maxResults": 50,
        }

        if page_token:
            params["pageToken"] = page_token

        return self.get_json("playlistItems", params)

    def get_video_details(self, video_ids):
        if not video_ids:
            return []

        if len(video_ids) > 50:
            raise ValueError(
                "Maximum 50 video IDs per request"
            )

        response = self.get_json(
            "videos",
            {
                "part": "snippet,statistics,contentDetails",
                "id": ",".join(video_ids),
            },
        )

        return response.get("items", [])

    def _pages(self, endpoint, **params):
        seen = set()
        while True:
            page = self.get_json(endpoint, {
                "part": "snippet", "textFormat": "plainText",
                "maxResults": 100, **params,
            })
            yield page["items"]
            token = page.get("nextPageToken")
            if not token:
                return
            if token in seen:
                raise RuntimeError(f"Repeated page token for {endpoint}")
            seen.add(token)
            params["pageToken"] = token

    def comment_threads(self, video_id):
        return self._pages("commentThreads", videoId=video_id, order="time")

    def comment_replies(self, parent_id):
        return self._pages("comments", parentId=parent_id)

    def close(self):
        self.session.close()
