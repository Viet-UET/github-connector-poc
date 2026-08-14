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

from typing import Any, Dict, Iterable, Mapping, MutableMapping, Optional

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
        stream_state: Mapping[str, Any],
        stream_slice: Mapping[str, Any] = None,
        next_page_token: Mapping[str, Any] = None,
    ) -> MutableMapping[str, Any]:
        params = super().request_params(
            stream_state=stream_state,
            stream_slice=stream_slice,
            next_page_token=next_page_token,
        )
        if self.since:
            params["since"] = self.since
        return params

    def parse_response(
        self,
        response: requests.Response,
        *,
        stream_state: Mapping[str, Any],
        stream_slice: Mapping[str, Any] = None,
        next_page_token: Mapping[str, Any] = None,
    ) -> Iterable[Mapping[str, Any]]:
        """Parse response, filtering out Pull Request records.

        GitHub's ``/issues`` endpoint returns both Issues and PRs.
        A PR record has a ``pull_request`` key, which we use to filter.
        """
        for record in response.json():
            if "pull_request" not in record:
                yield self.transform(record)
