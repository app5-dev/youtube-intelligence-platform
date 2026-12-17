"""Collect public comments one API page at a time, without author profiles."""

from itertools import islice


def _comment(item, video_id, parent_id=None):
    snippet = item["snippet"]
    if snippet.get("videoId", video_id) != video_id:
        raise ValueError("Comment belongs to a different video")
    if snippet.get("parentId") != parent_id:
        raise ValueError("Unexpected comment parent")
    if not item["id"] or not isinstance(snippet["textDisplay"], str):
        raise ValueError("Invalid YouTube comment")
    return {
        "comment_id": item["id"],
        "parent_id": parent_id,
        "text": snippet["textDisplay"],
        "published_at": snippet["publishedAt"],
        "updated_at": snippet["updatedAt"],
    }


def ingest_comments(client, storage, video_id, *, max_pages=None, replies=False):
    """Return the number fetched, including any previously seen comments."""
    count = 0
    for page in islice(client.comment_threads(video_id), max_pages):
        threads = [item["snippet"] for item in page]
        comments = [_comment(t["topLevelComment"], video_id) for t in threads]
        if comments:
            storage.save_comments(video_id, comments)
            count += len(comments)

        if replies:
            for thread in threads:
                if not thread["totalReplyCount"]:
                    continue
                parent = thread["topLevelComment"]["id"]
                for items in client.comment_replies(parent):
                    batch = [_comment(item, video_id, parent) for item in items]
                    if batch:
                        storage.save_comments(video_id, batch)
                        count += len(batch)
    return count
