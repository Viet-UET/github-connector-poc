"""
Repository Stream
-----------------
Fetches basic metadata for a single GitHub repository.

API endpoint: ``GET /repos/{owner}/{repo}``

This stream returns a single object (not paginated).  In the real
Airbyte GitHub connector, ``Repositories`` is a top-level stream that
iterates over the configured repository list via ``stream_slices``.
"""

from __future__ import annotations

from typing import Any, Dict, Iterable, Mapping, Optional

import requests

from connector.github_stream import GithubStream


class RepositoryStream(GithubStream):
    """Stream that returns a single record: the repository metadata.

    Unlike other streams, this endpoint returns a JSON object, not an
    array, and it is not paginated.
    """

    primary_key = "id"

    @property
    def name(self) -> str:
        return "repository"

    def path(
        self,
        *,
        stream_state: Mapping[str, Any] = None,
        stream_slice: Mapping[str, Any] = None,
        next_page_token: Mapping[str, Any] = None,
    ) -> str:
        # Override default because the endpoint is /repos/{owner}/{repo}
        # (no extra segment).
        return self._base_path

    def next_page_token(
        self, response: requests.Response,
    ) -> Optional[Mapping[str, Any]]:
        # Single-object endpoint → no pagination.
        return None

    def parse_response(
        self,
        response: requests.Response,
        *,
        stream_state: Mapping[str, Any],
        stream_slice: Mapping[str, Any] = None,
        next_page_token: Mapping[str, Any] = None,
    ) -> Iterable[Mapping[str, Any]]:
        """The repo endpoint returns a single JSON object.

        We yield it as a single item so the rest of the connector
        treats every stream uniformly as 'a sequence of records'.
        """
        yield self.transform(response.json())
