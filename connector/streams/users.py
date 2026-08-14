"""
Users / Contributors Stream
----------------------------
Fetches all contributors to a repository, ordered by contribution count.

API endpoint: ``GET /repos/{owner}/{repo}/contributors``
  - ``anon=true`` → include anonymous contributors (no GitHub account)

In the real Airbyte connector, this corresponds to the
``ContributorActivity`` stream (``/stats/contributors``), but the
simpler ``/contributors`` endpoint is sufficient for our POC.
"""

from __future__ import annotations

from typing import Any, Dict, Mapping, Optional

from connector.github_stream import GithubStream


class UsersStream(GithubStream):
    """Stream for repository contributors (users)."""

    stream_base_params = {
        "anon": "true",
    }

    @property
    def name(self) -> str:
        return "users"

    def path(
        self,
        *,
        stream_state: Mapping[str, Any] = None,
        stream_slice: Mapping[str, Any] = None,
        next_page_token: Mapping[str, Any] = None,
    ) -> str:
        # API endpoint is /contributors, not /users
        return f"{self._base_path}/contributors"
