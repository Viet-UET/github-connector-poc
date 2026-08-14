"""
Pull Requests Stream
--------------------
Fetches all Pull Requests for a repository.

API endpoint: ``GET /repos/{owner}/{repo}/pulls``
  - ``state=all``    → include open, closed AND merged PRs
  - ``sort=updated`` → for incremental sync
  - ``direction=asc``→ oldest updates first

Unlike the ``/issues`` endpoint, ``/pulls`` only returns pull requests
(not plain issues), so no filtering is needed here.

In the real Airbyte connector, ``PullRequests`` also extends
``SemiIncrementalMixin`` with ``updated_at`` as the cursor field.
"""

from __future__ import annotations

from typing import Any, Dict, Optional

from connector.github_stream import GithubStream


class PullRequestsStream(GithubStream):
    """Stream for GitHub Pull Requests.

    Supports incremental sync via the ``updated_at`` cursor field.
    """

    cursor_field = "updated_at"

    stream_base_params = {
        "state": "all",
        "sort": "updated",
        "direction": "asc",
    }

    @property
    def name(self) -> str:
        return "pull_requests"

    def path(self, *, next_page_token: Optional[Dict[str, Any]] = None) -> str:
        # API endpoint is /pulls, not /pull_requests
        return f"{self._base_path}/pulls"

    def set_since(self, since: Optional[str]) -> None:
        """Set the incremental ``since`` date filter.

        Note: GitHub's /pulls endpoint does not support ``since`` directly.
        We use ``sort=updated&direction=asc`` and filter client-side.
        """
        self._since = since
