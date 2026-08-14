"""
GithubStream – GitHub-specific Base Stream
-------------------------------------------
Mirrors the Airbyte GitHub connector's ``GithubStream`` class, which
extends ``GithubStreamABC`` (itself a subclass of ``HttpStream``):

    HttpStream  →  GithubStreamABC  →  GithubStream  →  Issues, Commits, ...

Our simplified version:

    HttpStream  →  GithubStream  →  Issues, Commits, ...

``GithubStream`` adds GitHub-specific behaviour:
  - Default ``path()`` using ``repos/{owner}/{repo}/{stream_name}``
  - Default ``parse_response()`` for array-style JSON bodies
  - ``transform()`` that enriches records with ``repository`` field

Reference
~~~~~~~~~
``source_github.streams.GithubStream``
(https://github.com/airbytehq/airbyte → source-github)
"""

from __future__ import annotations

from typing import Any, Dict, Iterable, Mapping, Optional

import requests

from connector.http_stream import HttpStream


class GithubStream(HttpStream):
    """Base class for GitHub REST API streams that follow the common
    pattern: ``GET /repos/{owner}/{repo}/{name}`` → JSON array.

    Most GitHub streams share these defaults:
      - ``path()``           → ``repos/{owner}/{repo}/{stream_name}``
      - ``parse_response()`` → iterate over the JSON array body
      - ``transform()``      → add ``"repository"`` to each record

    Subclasses typically only need to define ``name`` and optionally
    override ``request_params()`` or ``transform()``.
    """

    # In the real Airbyte connector, stream_base_params holds default
    # query params that apply to every request.  Override per-stream.
    stream_base_params: Dict[str, Any] = {}

    def path(self, *, next_page_token: Optional[Dict[str, Any]] = None) -> str:
        """Default: ``repos/{owner}/{repo}/{stream_name}``.

        Matches ``GithubStream.path()`` in the real connector:
        ``return f"repos/{stream_slice['repository']}/{self.name}"``
        """
        return f"{self._base_path}/{self.name}"

    def parse_response(
        self,
        response: requests.Response,
        *,
        next_page_token: Optional[Dict[str, Any]] = None,
    ) -> Iterable[Mapping[str, Any]]:
        """Parse a JSON array response body.

        Mirrors ``GithubStreamABC.parse_response()``::

            for record in response.json():
                yield self.transform(record=record, ...)
        """
        body = response.json()
        if isinstance(body, list):
            yield from body
        elif isinstance(body, dict):
            # Some endpoints return a single object (e.g. /repos/{owner}/{repo})
            yield body

    def transform(self, record: Dict[str, Any]) -> Dict[str, Any]:
        """Enrich every record with ``repository`` field.

        Mirrors ``GithubStream.transform()``::

            record["repository"] = stream_slice["repository"]
        """
        record["repository"] = f"{self.owner}/{self.repo}"
        return record

    def request_params(
        self,
        next_page_token: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        """Merge default params with ``stream_base_params`` and pagination.

        Mirrors ``GithubStreamABC.request_params()``::

            params = {"per_page": self.page_size}
            if next_page_token:
                params.update(next_page_token)
            params.update(self.stream_base_params)
        """
        params = super().request_params(next_page_token=next_page_token)
        params.update(self.stream_base_params)
        return params
