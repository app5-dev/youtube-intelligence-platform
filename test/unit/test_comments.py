import json
import unittest
from unittest.mock import Mock

import requests

from src.youtube_intelligence_platform.api.youtube_client import (
    CommentsDisabled, YouTubeClient,
)
from src.youtube_intelligence_platform.ingestion.comments import ingest_comments
from src.youtube_intelligence_platform.storage.hdfs_bronze import HDFSBronzeStorage


def item(key, parent=None):
    return {"id": key, "snippet": {
        "videoId": "vid", "parentId": parent, "textDisplay": "Très bien 🎉",
        "publishedAt": "2026-01-01T12:00:00Z", "updatedAt": "2026-01-01T12:00:00Z",
        "authorDisplayName": "omitted",
    }}


def thread(key, replies=0):
    return {"snippet": {"topLevelComment": item(key), "totalReplyCount": replies}}


class CommentsTest(unittest.TestCase):
    def setUp(self):
        self.client = YouTubeClient("test")
        self.addCleanup(self.client.close)
        self.store = Mock()

    def test_pagination_and_replies(self):
        self.client.get_json = Mock(side_effect=[
            {"items": [thread("a", 2)], "nextPageToken": "next"},
            {"items": [item("r1", "a")], "nextPageToken": "more"},
            {"items": [item("r2", "a")]},
            {"items": [thread("b")]},
        ])
        self.assertEqual(ingest_comments(self.client, self.store, "vid", replies=True), 4)
        requests = [call.args for call in self.client.get_json.call_args_list]
        self.assertEqual(requests[0], ("commentThreads", {
            "part": "snippet", "maxResults": 100, "videoId": "vid",
            "textFormat": "plainText", "order": "time",
        }))
        self.assertEqual(requests[1][0], "comments")
        self.assertEqual(requests[1][1]["parentId"], "a")
        self.assertEqual(requests[2][1]["pageToken"], "more")
        self.assertEqual(requests[3][1]["pageToken"], "next")
        comments = [call.args[1][0] for call in self.store.save_comments.call_args_list]
        self.assertEqual([c["parent_id"] for c in comments], [None, "a", "a", None])
        self.assertEqual(comments[0]["text"], "Très bien 🎉")
        self.assertNotIn("authorDisplayName", comments[0])

    def test_page_budget_and_empty_video(self):
        self.client.get_json = Mock(return_value={
            "items": [thread("a", 2)], "nextPageToken": "next",
        })
        self.assertEqual(ingest_comments(self.client, self.store, "vid", max_pages=1), 1)
        self.client.get_json.assert_called_once()
        self.client.get_json.return_value = {"items": []}
        self.assertEqual(ingest_comments(self.client, self.store, "vid"), 0)
        self.store.save_comments.assert_called_once()

    def test_disabled_distinct_from_quota(self):
        response = Mock(ok=False, status_code=403)
        self.client.session.get = Mock(return_value=response)
        for reason, expected in [("commentsDisabled", CommentsDisabled),
                                 ("quotaExceeded", RuntimeError)]:
            response.json.return_value = {"error": {"errors": [{"reason": reason}]}}
            with self.assertRaises(expected) as error:
                ingest_comments(self.client, self.store, "vid")
            self.assertIs(type(error.exception), expected)
        self.store.save_comments.assert_not_called()

    def test_repeat_token(self):
        self.client.get_json = Mock(return_value={"items": [], "nextPageToken": "x"})
        with self.assertRaisesRegex(RuntimeError, "Repeated"):
            list(self.client.comment_threads("vid"))

    def test_transport_failure_does_not_expose_key(self):
        self.client.session.get = Mock(
            side_effect=requests.Timeout("https://example.org/?key=secret")
        )
        with self.assertRaisesRegex(RuntimeError, "Timeout") as error:
            list(self.client.comment_threads("vid"))
        self.assertNotIn("secret", str(error.exception))

    def test_video_identity_is_checked(self):
        wrong = thread("a")
        wrong["snippet"]["topLevelComment"]["snippet"]["videoId"] = "other"
        self.client.get_json = Mock(return_value={"items": [wrong]})
        with self.assertRaisesRegex(ValueError, "different video"):
            ingest_comments(self.client, self.store, "vid")
        self.store.save_comments.assert_not_called()

    def test_bronze_replay_and_edit(self):
        storage = HDFSBronzeStorage()
        self.addCleanup(storage.session.close)
        objects = {}
        storage._exists = objects.__contains__
        storage._read = objects.__getitem__
        storage._mkdirs = Mock()
        storage._create = Mock(side_effect=objects.__setitem__)
        storage._rename = lambda src, dst: objects.__setitem__(dst, objects.pop(src))
        page = [{"comment_id": "a", "text": "مرحبا"}]
        first = storage.save_comments("vid", page)
        self.assertEqual(first, storage.save_comments("vid", page))
        storage._create.assert_called_once()
        self.assertEqual(json.loads(next(iter(objects.values())))["comments"], page)
        page[0]["text"] = "edit"
        self.assertNotEqual(first.batch_id, storage.save_comments("vid", page).batch_id)
        with self.assertRaises(ValueError):
            storage.save_comments("../vid", page)

        # The shared atomic publisher must still support existing video jobs.
        video = storage.save_videos([{"id": "vid"}], "channel", "video_initial")
        self.assertEqual(video.record_count, 1)
        self.assertEqual(
            video, storage.save_videos([{"id": "vid"}], "channel", "video_initial")
        )


if __name__ == "__main__":
    unittest.main()
