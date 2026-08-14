"""
Commits Stream
--------------
Fetches all commits for a repository (default branch).

API endpoint: ``GET /repos/{owner}/{repo}/commits``
  - ``per_page=100`` → maximum page size

The ``/commits`` endpoint supports a ``since`` query parameter for
incremental sync, which we leverage when the user passes ``--since``.

In the real Airbyte connector, ``Commits`` extends
``SemiIncrementalMixin`` with ``created_at`` as the cursor field.
"""

from __future__ import annotations

from typing import Any, Dict, Optional

from connector.github_stream import GithubStream


class CommitsStream(GithubStream):
    """Stream for Git commits on the default branch.

    Supports incremental sync via the ``since`` API parameter.
    """

    cursor_field = "created_at"

    @property
    def name(self) -> str:
        return "commits"

    def request_params(
        self,
        next_page_token: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        params = super().request_params(next_page_token=next_page_token)
        if hasattr(self, "_since") and self._since:
            params["since"] = self._since
        return params

    def set_since(self, since: Optional[str]) -> None:
        """Set the incremental ``since`` date filter."""
        self._since = since
