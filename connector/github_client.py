"""
GitHub HTTP Client
------------------
Thin wrapper around requests.Session that handles:
  - Authentication (Bearer token)
  - Automatic retry with exponential backoff (429 / 5xx)
  - Rate-limit awareness (X-RateLimit-* headers)
  - Clean error hierarchy

Design reference
~~~~~~~~~~~~~~~~
Airbyte CDK ``HttpClient`` (airbyte_cdk.sources.streams.http.http_client)
uses a similar request → backoff → retry loop.  We keep a simplified
version that is easy to follow while still demonstrating the pattern.
"""

from __future__ import annotations

import logging
import time
from typing import Any, Dict, Optional

import requests

logger = logging.getLogger("connector.http_client")


# ---------------------------------------------------------------------------
# Custom Exceptions
# ---------------------------------------------------------------------------

class GitHubApiError(Exception):
    """Base exception for all GitHub API errors."""

    def __init__(self, message: str, status_code: int | None = None):
        super().__init__(message)
        self.status_code = status_code


class RateLimitError(GitHubApiError):
    """Raised when GitHub API rate limit is hit and all retries exhausted."""


class RepoNotFoundError(GitHubApiError):
    """Raised when the repository does not exist or is inaccessible."""


class AuthenticationError(GitHubApiError):
    """Raised when the provided token is invalid or expired."""


class PaginationExhaustedError(GitHubApiError):
    """Raised when GitHub returns 422 during pagination (no more pages)."""


# ---------------------------------------------------------------------------
# HTTP Client
# ---------------------------------------------------------------------------

class GitHubClient:
    """Low-level HTTP client for the GitHub REST API.

    Parameters
    ----------
    token : str, optional
        GitHub Personal Access Token.  Without a token the public-repo
        rate limit is 60 req/h; with a token it is 5 000 req/h.
    max_retries : int
        Maximum number of retries for transient (429, 5xx) failures.
    backoff_factor : float
        Multiplier for exponential backoff (seconds).  The wait time for
        attempt *n* is ``backoff_factor * 2 ** n``.
    """

    BASE_URL = "https://api.github.com"

    def __init__(
        self,
        token: Optional[str] = None,
        max_retries: int = 3,
        backoff_factor: float = 1.0,
    ) -> None:
        self._session = requests.Session()
        self._session.headers.update({
            "Accept": "application/vnd.github+json",
            "X-GitHub-Api-Version": "2022-11-28",
            "User-Agent": "ONTEXA-GitHub-Connector/1.0",
        })
        if token:
            self._session.headers["Authorization"] = f"Bearer {token}"

        self.max_retries = max_retries
        self.backoff_factor = backoff_factor

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def get(
        self,
        path: str,
        params: Optional[Dict[str, Any]] = None,
    ) -> requests.Response:
        """Perform a GET request with automatic retry / back-off.

        Returns the **raw** ``requests.Response`` so callers (streams)
        can inspect both the body *and* headers (e.g. Link header for
        pagination).
        """
        url = self._build_url(path)
        return self._request_with_retry(url, params=params)

    def get_json(
        self,
        path: str,
        params: Optional[Dict[str, Any]] = None,
    ) -> Any:
        """Convenience: GET + parse JSON body."""
        return self.get(path, params=params).json()

    # ------------------------------------------------------------------
    # Rate-limit helpers
    # ------------------------------------------------------------------

    def get_rate_limit_info(self) -> Dict[str, Any]:
        """Fetch ``GET /rate_limit`` for diagnostics."""
        return self.get_json("/rate_limit")

    # ------------------------------------------------------------------
    # Internal: request + retry loop
    # ------------------------------------------------------------------

    def _build_url(self, path: str) -> str:
        if path.startswith("http"):
            return path  # already an absolute URL (e.g. pagination next link)
        return f"{self.BASE_URL}{path}"

    def _request_with_retry(
        self,
        url: str,
        params: Optional[Dict[str, Any]] = None,
    ) -> requests.Response:
        """
        Execute a GET request with retry + exponential backoff.

        Retry-able conditions (mirrors Airbyte CDK ``BackoffStrategy``):
          - HTTP 429 Too Many Requests
          - HTTP 403 with rate-limit depletion
          - HTTP 5xx server errors

        Non-retryable conditions:
          - HTTP 404 → ``RepoNotFoundError``
          - HTTP 401 → ``AuthenticationError``
          - Other 4xx → raise immediately
        """
        last_exception: Exception | None = None

        for attempt in range(self.max_retries + 1):
            try:
                response = self._session.get(url, params=params, timeout=30)
            except requests.ConnectionError as exc:
                last_exception = exc
                self._wait_backoff(attempt)
                logger.warning(
                    "Connection error (attempt %d/%d): %s",
                    attempt + 1, self.max_retries + 1, exc,
                )
                continue

            # ── Success ─────────────────────────────────────────────
            if response.status_code == 200:
                self._log_rate_limit(response)
                return response

            # ── Non-retryable errors ────────────────────────────────
            if response.status_code == 404:
                raise RepoNotFoundError(
                    f"Resource not found: {url}\n"
                    "Make sure the repository URL is correct and you have access.",
                    status_code=404,
                )
            if response.status_code == 401:
                raise AuthenticationError(
                    "GitHub authentication failed (HTTP 401). "
                    "Your token may be invalid or expired.",
                    status_code=401,
                )

            # ── Retryable: rate limit ───────────────────────────────
            if response.status_code in (403, 429):
                remaining = response.headers.get("X-RateLimit-Remaining", "?")
                if remaining == "0" or response.status_code == 429:
                    wait = self._rate_limit_wait(response)
                    if attempt < self.max_retries:
                        logger.warning(
                            "Rate limit hit (attempt %d/%d). "
                            "Waiting %.0fs before retry ...",
                            attempt + 1, self.max_retries + 1, wait,
                        )
                        time.sleep(wait)
                        continue
                    raise RateLimitError(
                        f"GitHub API rate limit exceeded after {self.max_retries + 1} attempts. "
                        f"Tip: provide a --token to raise the limit to 5000 req/h.",
                        status_code=response.status_code,
                    )
                # 403 but not rate limit → permission issue
                raise GitHubApiError(
                    f"Access denied (HTTP 403): {response.json().get('message', '')}",
                    status_code=403,
                )

            # ── Retryable: server errors ────────────────────────────
            if response.status_code >= 500:
                last_exception = GitHubApiError(
                    f"Server error {response.status_code}: {response.text[:200]}",
                    status_code=response.status_code,
                )
                if attempt < self.max_retries:
                    self._wait_backoff(attempt)
                    logger.warning(
                        "Server error %d (attempt %d/%d), retrying ...",
                        response.status_code, attempt + 1, self.max_retries + 1,
                    )
                    continue
                raise last_exception

            # ── 422 Unprocessable Entity ─────────────────────────────
            # GitHub returns 422 when paginating past available results
            # (e.g. requesting page 11 when only 10 pages exist).
            # We treat this as "no more data" rather than a crash.
            if response.status_code == 422:
                raise PaginationExhaustedError(
                    f"GitHub returned 422 (pagination exhausted): {url}",
                    status_code=422,
                )

            # ── Other errors → fail immediately ─────────────────────
            response.raise_for_status()

        # Should not reach here, but just in case
        raise last_exception or GitHubApiError("Request failed after all retries")

    # ------------------------------------------------------------------
    # Backoff helpers
    # ------------------------------------------------------------------

    def _wait_backoff(self, attempt: int) -> None:
        """Exponential backoff: ``factor * 2^attempt`` seconds."""
        wait = self.backoff_factor * (2 ** attempt)
        logger.debug("Backoff: sleeping %.1fs (attempt %d)", wait, attempt)
        time.sleep(wait)

    @staticmethod
    def _rate_limit_wait(response: requests.Response) -> float:
        """Calculate seconds to wait based on ``X-RateLimit-Reset``."""
        reset_ts = response.headers.get("X-RateLimit-Reset")
        if reset_ts:
            wait = max(int(reset_ts) - int(time.time()), 1)
            return float(wait)
        # Fallback when header is absent
        retry_after = response.headers.get("Retry-After")
        if retry_after:
            return float(retry_after)
        return 60.0  # conservative default

    @staticmethod
    def _log_rate_limit(response: requests.Response) -> None:
        """Log rate-limit status at DEBUG level on every successful request."""
        remaining = response.headers.get("X-RateLimit-Remaining")
        limit = response.headers.get("X-RateLimit-Limit")
        if remaining and limit:
            remaining_int = int(remaining)
            if remaining_int < 100:
                logger.warning(
                    "Rate limit low: %s/%s remaining", remaining, limit,
                )
            else:
                logger.debug("Rate limit: %s/%s remaining", remaining, limit)
