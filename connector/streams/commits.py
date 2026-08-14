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

from typing import Any, Dict, Mapping, MutableMapping, Optional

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
