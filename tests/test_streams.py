"""
Tests for stream classes.

Uses unittest.mock to avoid making real HTTP requests.  Covers:
  - RepositoryStream: single record, no pagination
  - IssuesStream: PR filtering, incremental since
  - PullRequestsStream: path override
  - CommitsStream: incremental since
  - UsersStream: path override to /contributors
  - GithubStream: transform() adds repository field
  - HttpStream: pagination loop with next_page_token
"""

import unittest
from unittest.mock import MagicMock, patch

from connector.github_client import GitHubClient
from connector.streams import (
    CommitsStream,
    IssuesStream,
    PullRequestsStream,
    RepositoryStream,
    UsersStream,
)


class FakeResponse:
    """Minimal mock for requests.Response."""

    def __init__(self, json_data=None, links=None):
        self.status_code = 200
        self._json = json_data or []
        self.links = links or {}
        self.headers = {
            "X-RateLimit-Remaining": "4999",
            "X-RateLimit-Limit": "5000",
        }

    def json(self):
        return self._json


def make_client_mock() -> MagicMock:
    """Create a mocked GitHubClient."""
    client = MagicMock(spec=GitHubClient)
    return client


class TestRepositoryStream(unittest.TestCase):

    def test_returns_single_record(self):
        client = make_client_mock()
        repo_data = {
            "id": 1,
            "full_name": "test/repo",
            "description": "A test repo",
        }
        client.get.return_value = FakeResponse(json_data=repo_data)

        stream = RepositoryStream(client, "test", "repo")
        records = list(stream.read_records())

        self.assertEqual(len(records), 1)
        self.assertEqual(records[0]["full_name"], "test/repo")

    def test_name(self):
        client = make_client_mock()
        stream = RepositoryStream(client, "test", "repo")
        self.assertEqual(stream.name, "repository")

    def test_path(self):
        client = make_client_mock()
        stream = RepositoryStream(client, "owner", "myrepo")
        self.assertEqual(stream.path(), "repos/owner/myrepo")


class TestIssuesStream(unittest.TestCase):

    def test_filters_pull_requests(self):
        """Issues stream should exclude records with 'pull_request' key."""
        client = make_client_mock()
        api_data = [
            {"id": 1, "title": "Bug report", "updated_at": "2026-08-01"},
            {"id": 2, "title": "PR title", "pull_request": {"url": "..."},
             "updated_at": "2026-08-01"},
            {"id": 3, "title": "Feature request", "updated_at": "2026-08-02"},
        ]
        # Single page (no "next" link)
        client.get.return_value = FakeResponse(json_data=api_data)

        stream = IssuesStream(client, "test", "repo")
        records = list(stream.read_records())

        self.assertEqual(len(records), 2)
        titles = [r["title"] for r in records]
        self.assertIn("Bug report", titles)
        self.assertIn("Feature request", titles)
        self.assertNotIn("PR title", titles)

    def test_incremental_since(self):
        """When since is set, request_params should include it."""
        client = make_client_mock()
        client.get.return_value = FakeResponse(json_data=[])

        stream = IssuesStream(client, "test", "repo")
        stream.set_since("2026-08-01T00:00:00Z")

        # Trigger a read to exercise request_params
        list(stream.read_records())

        # Check the params passed to client.get
        call_args = client.get.call_args
        params = call_args[1].get("params") or call_args[0][1] if len(call_args[0]) > 1 else None
        # We check via the stream's request_params method directly
        params = stream.request_params()
        self.assertEqual(params["since"], "2026-08-01T00:00:00Z")

    def test_name(self):
        client = make_client_mock()
        stream = IssuesStream(client, "test", "repo")
        self.assertEqual(stream.name, "issues")

    def test_stream_base_params(self):
        client = make_client_mock()
        stream = IssuesStream(client, "test", "repo")
        params = stream.request_params()
        self.assertEqual(params["state"], "all")
        self.assertEqual(params["sort"], "updated")


class TestPullRequestsStream(unittest.TestCase):

    def test_path_uses_pulls(self):
        """Path should be /pulls, not /pull_requests."""
        client = make_client_mock()
        stream = PullRequestsStream(client, "owner", "repo")
        self.assertEqual(stream.path(), "repos/owner/repo/pulls")

    def test_name(self):
        client = make_client_mock()
        stream = PullRequestsStream(client, "owner", "repo")
        self.assertEqual(stream.name, "pull_requests")


class TestCommitsStream(unittest.TestCase):

    def test_name(self):
        client = make_client_mock()
        stream = CommitsStream(client, "test", "repo")
        self.assertEqual(stream.name, "commits")

    def test_incremental_since_in_params(self):
        client = make_client_mock()
        stream = CommitsStream(client, "test", "repo")
        stream.set_since("2026-08-01T00:00:00Z")
        params = stream.request_params()
        self.assertEqual(params["since"], "2026-08-01T00:00:00Z")


class TestUsersStream(unittest.TestCase):

    def test_path_uses_contributors(self):
        """Path should be /contributors, not /users."""
        client = make_client_mock()
        stream = UsersStream(client, "owner", "repo")
        self.assertEqual(stream.path(), "repos/owner/repo/contributors")

    def test_anon_param(self):
        """Should include anon=true to list anonymous contributors."""
        client = make_client_mock()
        stream = UsersStream(client, "test", "repo")
        params = stream.request_params()
        self.assertEqual(params["anon"], "true")


class TestGithubStreamTransform(unittest.TestCase):
    """Test the transform() method that adds repository field."""

    def test_transform_adds_repository(self):
        client = make_client_mock()
        # Use IssuesStream as a concrete GithubStream
        stream = IssuesStream(client, "torvalds", "linux")
        record = {"id": 1, "title": "test"}
        transformed = stream.transform(record)
        self.assertEqual(transformed["repository"], "torvalds/linux")

    def test_transform_preserves_existing_fields(self):
        client = make_client_mock()
        stream = IssuesStream(client, "test", "repo")
        record = {"id": 42, "title": "Hello", "state": "open"}
        transformed = stream.transform(record)
        self.assertEqual(transformed["id"], 42)
        self.assertEqual(transformed["title"], "Hello")
        self.assertEqual(transformed["state"], "open")


class TestPagination(unittest.TestCase):
    """Test that read_records handles multiple pages."""

    def test_multi_page_reads_all_records(self):
        client = make_client_mock()

        page1 = FakeResponse(
            json_data=[{"id": 1, "updated_at": "2026-01-01"}],
            links={"next": {"url": "https://api.github.com/repos/t/r/issues?page=2"}},
        )
        page2 = FakeResponse(
            json_data=[{"id": 2, "updated_at": "2026-01-02"}],
            links={},  # no "next" → last page
        )
        client.get.side_effect = [page1, page2]

        stream = IssuesStream(client, "t", "r")
        records = list(stream.read_records())

        self.assertEqual(len(records), 2)
        self.assertEqual(records[0]["id"], 1)
        self.assertEqual(records[1]["id"], 2)
        self.assertEqual(client.get.call_count, 2)


if __name__ == "__main__":
    unittest.main()
