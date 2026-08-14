"""
Tests for GitHubClient.

Uses unittest.mock to avoid making real HTTP requests.  Covers:
  - Successful GET requests
  - 404 → RepoNotFoundError
  - 401 → AuthenticationError
  - 429 → retry then RateLimitError
  - 5xx → retry then GitHubApiError
  - Rate limit header parsing
"""

import time
import unittest
from unittest.mock import MagicMock, patch

from connector.github_client import (
    AuthenticationError,
    GitHubApiError,
    GitHubClient,
    RateLimitError,
    RepoNotFoundError,
)


class FakeResponse:
    """Minimal mock for requests.Response."""

    def __init__(self, status_code=200, json_data=None, headers=None):
        self.status_code = status_code
        self._json = json_data or {}
        self.headers = headers or {}
        self.text = str(json_data)
        self.url = "https://api.github.com/test"

    def json(self):
        return self._json

    def raise_for_status(self):
        if self.status_code >= 400:
            raise Exception(f"HTTP {self.status_code}")


class TestGitHubClientSuccess(unittest.TestCase):
    """Test successful requests."""

    @patch("connector.github_client.requests.Session")
    def test_get_returns_response(self, mock_session_cls):
        mock_session = MagicMock()
        mock_session_cls.return_value = mock_session

        fake_resp = FakeResponse(200, {"full_name": "test/repo"}, {
            "X-RateLimit-Remaining": "4999",
            "X-RateLimit-Limit": "5000",
        })
        mock_session.get.return_value = fake_resp

        client = GitHubClient(token="ghp_test")
        response = client.get("/repos/test/repo")

        self.assertEqual(response.json()["full_name"], "test/repo")

    @patch("connector.github_client.requests.Session")
    def test_get_json_convenience(self, mock_session_cls):
        mock_session = MagicMock()
        mock_session_cls.return_value = mock_session

        fake_resp = FakeResponse(200, {"id": 123})
        mock_session.get.return_value = fake_resp

        client = GitHubClient()
        data = client.get_json("/repos/test/repo")
        self.assertEqual(data["id"], 123)


class TestGitHubClientErrors(unittest.TestCase):
    """Test error handling."""

    @patch("connector.github_client.requests.Session")
    def test_404_raises_repo_not_found(self, mock_session_cls):
        mock_session = MagicMock()
        mock_session_cls.return_value = mock_session

        fake_resp = FakeResponse(404)
        mock_session.get.return_value = fake_resp

        client = GitHubClient()
        with self.assertRaises(RepoNotFoundError):
            client.get("/repos/nonexistent/repo")

    @patch("connector.github_client.requests.Session")
    def test_401_raises_auth_error(self, mock_session_cls):
        mock_session = MagicMock()
        mock_session_cls.return_value = mock_session

        fake_resp = FakeResponse(401)
        mock_session.get.return_value = fake_resp

        client = GitHubClient(token="bad_token")
        with self.assertRaises(AuthenticationError):
            client.get("/repos/test/repo")


class TestGitHubClientRetry(unittest.TestCase):
    """Test retry and backoff logic."""

    @patch("connector.github_client.time.sleep")  # Don't actually sleep
    @patch("connector.github_client.requests.Session")
    def test_429_retries_then_succeeds(self, mock_session_cls, mock_sleep):
        mock_session = MagicMock()
        mock_session_cls.return_value = mock_session

        reset_time = str(int(time.time()) + 1)  # 1 second from now
        rate_limit_resp = FakeResponse(429, {}, {
            "X-RateLimit-Remaining": "0",
            "X-RateLimit-Reset": reset_time,
        })
        success_resp = FakeResponse(200, {"ok": True})

        # First call: 429, second call: 200
        mock_session.get.side_effect = [rate_limit_resp, success_resp]

        client = GitHubClient(max_retries=3, backoff_factor=0.01)
        response = client.get("/repos/test/repo")

        self.assertEqual(response.json()["ok"], True)
        self.assertEqual(mock_session.get.call_count, 2)

    @patch("connector.github_client.time.sleep")
    @patch("connector.github_client.requests.Session")
    def test_429_exhausts_retries(self, mock_session_cls, mock_sleep):
        mock_session = MagicMock()
        mock_session_cls.return_value = mock_session

        reset_time = str(int(time.time()) + 1)
        rate_limit_resp = FakeResponse(429, {}, {
            "X-RateLimit-Remaining": "0",
            "X-RateLimit-Reset": reset_time,
        })
        mock_session.get.return_value = rate_limit_resp

        client = GitHubClient(max_retries=2, backoff_factor=0.01)
        with self.assertRaises(RateLimitError):
            client.get("/repos/test/repo")

        # Should have tried 3 times (initial + 2 retries)
        self.assertEqual(mock_session.get.call_count, 3)

    @patch("connector.github_client.time.sleep")
    @patch("connector.github_client.requests.Session")
    def test_500_retries_then_succeeds(self, mock_session_cls, mock_sleep):
        mock_session = MagicMock()
        mock_session_cls.return_value = mock_session

        error_resp = FakeResponse(500, {"error": "internal"})
        success_resp = FakeResponse(200, {"ok": True})

        mock_session.get.side_effect = [error_resp, success_resp]

        client = GitHubClient(max_retries=3, backoff_factor=0.01)
        response = client.get("/repos/test/repo")

        self.assertEqual(response.json()["ok"], True)


class TestGitHubClientAuth(unittest.TestCase):
    """Test authentication header is set correctly."""

    @patch("connector.github_client.requests.Session")
    def test_token_sets_auth_header(self, mock_session_cls):
        mock_session = MagicMock()
        mock_session_cls.return_value = mock_session
        # Use a real dict so the constructor can set headers normally
        headers = {}
        mock_session.headers = headers

        client = GitHubClient(token="ghp_test123")
        # After construction, the Authorization header should be set
        self.assertIn("Authorization", headers)
        self.assertEqual(headers["Authorization"], "Bearer ghp_test123")

    @patch("connector.github_client.requests.Session")
    def test_no_token_no_auth_header(self, mock_session_cls):
        mock_session = MagicMock()
        mock_session_cls.return_value = mock_session
        headers = {}
        mock_session.headers = headers

        client = GitHubClient()
        # Without a token, Authorization should NOT be set
        self.assertNotIn("Authorization", headers)


if __name__ == "__main__":
    unittest.main()
