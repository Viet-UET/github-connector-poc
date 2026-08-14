"""
Issues Stream
-------------
Fetches all GitHub Issues for a repository (excluding Pull Requests).

API endpoint: ``GET /repos/{owner}/{repo}/issues``
  - ``state=all``    → include open AND closed issues
  - ``sort=updated`` → for incremental sync
  - ``direction=asc``→ oldest updates first (so cursor advances safely)

Important
~~~~~~~~~
GitHub's ``/issues`` endpoint returns both Issues AND Pull Requests.
We filter out PR records (those with a ``pull_request`` key) so this
stream only contains pure issues.

In the real Airbyte connector, ``Issues`` extends ``SemiIncrementalMixin``
which supports cursor-based incremental reading using the ``updated_at``
field.  We implement the same pattern here.
"""

from __future__ import annotations

from typing import Any, Dict, Iterable, Mapping, Optional

import requests

from connector.github_stream import GithubStream


class IssuesStream(GithubStream):
    """Stream for GitHub Issues (filtered to exclude Pull Requests).

    Supports incremental sync via the ``updated_at`` cursor field.
    """

    # Cursor field for incremental sync (matches Airbyte CDK's pattern)
    cursor_field = "updated_at"

    # Default query params (mirrors GithubStream.stream_base_params)
    stream_base_params = {
        "state": "all",
        "sort": "updated",
        "direction": "asc",
    }

    @property
    def name(self) -> str:
        return "issues"

    def request_params(
        self,
        next_page_token: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        params = super().request_params(next_page_token=next_page_token)
        # Incremental: if a since_date was set, pass it to the API
        if hasattr(self, "_since") and self._since:
            params["since"] = self._since
        return params

    def parse_response(
        self,
        response: requests.Response,
        *,
        next_page_token: Optional[Dict[str, Any]] = None,
    ) -> Iterable[Mapping[str, Any]]:
        """Parse response, filtering out Pull Request records.

        GitHub's ``/issues`` endpoint returns both Issues and PRs.
        A PR record has a ``pull_request`` key, which we use to filter.
        """
        for record in response.json():
            if "pull_request" not in record:
                yield record

    def set_since(self, since: Optional[str]) -> None:
        """Set the incremental ``since`` date filter.

        Parameters
        ----------
        since : str or None
            ISO 8601 timestamp (e.g. ``"2026-08-01T00:00:00Z"``).
            If None, all records are fetched (full refresh).
        """
        self._since = since
