import unittest
from unittest.mock import MagicMock

from connector.streams import (
    CommitsStream,
    IssuesStream,
    PullRequestsStream,
    RepositoryStream,
    UsersStream,
)


class FakeResponse:
    def __init__(self, json_data=None, links=None):
        self.status_code = 200
        self._json = json_data or []
        self.links = links or {}

    def json(self):
        return self._json


class TestRepositoryStream(unittest.TestCase):
    def test_name(self):
        stream = RepositoryStream("test", "repo")
        self.assertEqual(stream.name, "repository")

    def test_path(self):
        stream = RepositoryStream("owner", "myrepo")
        self.assertEqual(stream.path(), "repos/owner/myrepo")

    def test_parse_response(self):
        stream = RepositoryStream("test", "repo")
        resp = FakeResponse(json_data={"id": 1, "name": "repo"})
        records = list(stream.parse_response(resp, stream_state={}))
        self.assertEqual(len(records), 1)
        self.assertEqual(records[0]["name"], "repo")
        self.assertEqual(records[0]["repository"], "test/repo")


class TestIssuesStream(unittest.TestCase):
    def test_filters_pull_requests(self):
        stream = IssuesStream("test", "repo")
        api_data = [
            {"id": 1, "title": "Bug report", "updated_at": "2026-08-01"},
            {"id": 2, "title": "PR title", "pull_request": {"url": "..."}, "updated_at": "2026-08-01"},
            {"id": 3, "title": "Feature request", "updated_at": "2026-08-02"},
        ]
        resp = FakeResponse(json_data=api_data)
        records = list(stream.parse_response(resp, stream_state={}))

        self.assertEqual(len(records), 2)
        titles = [r["title"] for r in records]
        self.assertIn("Bug report", titles)
        self.assertIn("Feature request", titles)
        self.assertNotIn("PR title", titles)

    def test_incremental_since(self):
        stream = IssuesStream("test", "repo", since="2026-08-01T00:00:00Z")
        params = stream.request_params(stream_state={})
        self.assertEqual(params["since"], "2026-08-01T00:00:00Z")

    def test_name(self):
        stream = IssuesStream("test", "repo")
        self.assertEqual(stream.name, "issues")


class TestPullRequestsStream(unittest.TestCase):
    def test_path_uses_pulls(self):
        stream = PullRequestsStream("owner", "repo")
        self.assertEqual(stream.path(), "repos/owner/repo/pulls")

    def test_name(self):
        stream = PullRequestsStream("owner", "repo")
        self.assertEqual(stream.name, "pull_requests")


class TestCommitsStream(unittest.TestCase):
    def test_name(self):
        stream = CommitsStream("test", "repo")
        self.assertEqual(stream.name, "commits")

    def test_incremental_since_in_params(self):
        stream = CommitsStream("test", "repo", since="2026-08-01T00:00:00Z")
        params = stream.request_params(stream_state={})
        self.assertEqual(params["since"], "2026-08-01T00:00:00Z")


class TestUsersStream(unittest.TestCase):
    def test_path_uses_contributors(self):
        stream = UsersStream("owner", "repo")
        self.assertEqual(stream.path(), "repos/owner/repo/contributors")

    def test_anon_param(self):
        stream = UsersStream("test", "repo")
        params = stream.request_params(stream_state={})
        self.assertEqual(params["anon"], "true")


class TestGithubStreamTransform(unittest.TestCase):
    def test_transform_adds_repository(self):
        stream = IssuesStream("torvalds", "linux")
        record = {"id": 1, "title": "test"}
        transformed = stream.transform(record)
        self.assertEqual(transformed["repository"], "torvalds/linux")


if __name__ == "__main__":
    unittest.main()
