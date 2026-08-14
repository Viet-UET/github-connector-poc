"""
HttpStream – CDK-faithful Base Class
-------------------------------------
Mirrors the Airbyte Python CDK's ``HttpStream`` interface:

    class HttpStream(ABC):
        url_base: str
        primary_key: str | None
        path()             → endpoint path
        request_params()   → query parameters
        next_page_token()  → pagination token from response
        parse_response()   → yield records from response
        read_records()     → orchestrate pagination loop

This file is the **core learning material** for understanding how the
Airbyte CDK structures HTTP-based data extraction.

Reference
~~~~~~~~~
``airbyte_cdk.sources.streams.http.http.HttpStream``
(https://github.com/airbytehq/airbyte-python-cdk)
"""

from __future__ import annotations

import logging
from abc import ABC, abstractmethod
from typing import Any, Dict, Iterable, Iterator, Mapping, Optional

import requests

from connector.github_client import GitHubClient, PaginationExhaustedError

logger = logging.getLogger("connector.streams")


class HttpStream(ABC):
    """Abstract base for HTTP-based data streams.

    Subclasses must implement:
      - ``name``              : unique stream identifier
      - ``path()``            : URL path relative to ``url_base``
      - ``parse_response()``  : extract records from an HTTP response

    Optionally override:
      - ``primary_key``       : field used as the record's unique ID
      - ``request_params()``  : query parameters
      - ``next_page_token()`` : pagination logic
      - ``http_method``       : default is ``GET``

    Design notes
    ~~~~~~~~~~~~
    In the real Airbyte CDK, ``HttpStream`` inherits from both ``Stream``
    and ``CheckpointMixin``.  We keep a simplified single-class version
    that captures the essential interface without pulling in the full
    CDK dependency tree.
    """

    # ── Class-level defaults (can be overridden per stream) ──────────
    primary_key: Optional[str] = "id"
    url_base: str = "https://api.github.com"
    http_method: str = "GET"

    def __init__(self, client: GitHubClient, owner: str, repo: str) -> None:
        self.client = client
        self.owner = owner
        self.repo = repo
        self.logger = logging.getLogger(f"connector.streams.{self.name}")

    # ------------------------------------------------------------------
    # Abstract interface (MUST implement)
    # ------------------------------------------------------------------

    @property
    @abstractmethod
    def name(self) -> str:
        """Unique stream name – used as output filename and log prefix."""
        ...

    @abstractmethod
    def path(self, *, next_page_token: Optional[Dict[str, Any]] = None) -> str:
        """Return the URL path for this stream's API endpoint.

        Example: ``"repos/torvalds/linux/issues"``

        In the real CDK this also receives ``stream_state`` and
        ``stream_slice`` parameters.  We simplify to keep focus on the
        core pattern.
        """
        ...

    @abstractmethod
    def parse_response(
        self,
        response: requests.Response,
        *,
        next_page_token: Optional[Dict[str, Any]] = None,
    ) -> Iterable[Mapping[str, Any]]:
        """Parse the raw HTTP response into an iterable of record dicts.

        In the real CDK:
            ``HttpStream.parse_response(response, stream_state, stream_slice, next_page_token)``
        """
        ...

    # ------------------------------------------------------------------
    # Optional overrides (sensible defaults provided)
    # ------------------------------------------------------------------

    def request_params(
        self,
        next_page_token: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        """Return query parameters for the HTTP request.

        Override to add filters (e.g. ``state=all``), pagination params,
        or sort orders.  In the real CDK this also receives
        ``stream_state`` and ``stream_slice``.
        """
        params: Dict[str, Any] = {"per_page": 100}
        if next_page_token:
            params.update(next_page_token)
        return params

    def next_page_token(
        self,
        response: requests.Response,
    ) -> Optional[Dict[str, Any]]:
        """Extract a pagination token from the response.

        GitHub uses the ``Link`` header:
            ``Link: <https://api.github.com/...?page=2>; rel="next"``

        This mirrors ``GithubStreamABC.next_page_token()`` in the real
        Airbyte GitHub connector source code.

        Returns ``None`` when there are no more pages.
        """
        links = response.links  # requests parses Link header automatically
        if "next" in links:
            next_url = links["next"]["url"]
            # Extract page number from the URL (same as Airbyte connector)
            from urllib.parse import urlparse, parse_qs
            parsed = urlparse(next_url)
            page = parse_qs(parsed.query).get("page", [None])[0]
            if page:
                return {"page": int(page)}
        return None

    def transform(
        self,
        record: Dict[str, Any],
    ) -> Dict[str, Any]:
        """Post-process a single record before yielding.

        In the real Airbyte GitHub connector, ``GithubStream.transform()``
        adds ``repository`` field and normalises reaction keys.
        Override in subclasses if needed.
        """
        return record

    # ------------------------------------------------------------------
    # Core read loop (mirrors HttpStream.read_records)
    # ------------------------------------------------------------------

    def read_records(self) -> Iterator[Dict[str, Any]]:
        """Orchestrate the full pagination loop and yield records.

        Flow (mirrors ``HttpStream._read_pages``):
          1. Build request: path + params
          2. Send request via client
          3. Parse response → yield records
          4. Check for next page token → repeat or stop

        Yields
        ------
        dict
            Individual records, one at a time.
        """
        _next_page_token: Optional[Dict[str, Any]] = None
        page_count = 0
        record_count = 0

        while True:
            # ── Build request ───────────────────────────────────────
            path = self.path(next_page_token=_next_page_token)
            params = self.request_params(next_page_token=_next_page_token)

            # ── Send request ────────────────────────────────────────
            self.logger.debug(
                "Requesting page %d: /%s %s", page_count + 1, path, params,
            )
            try:
                response = self.client.get(f"/{path}", params=params)
            except PaginationExhaustedError:
                # GitHub returns 422 when paginating past available
                # results. This is normal – treat as end of stream.
                self.logger.debug(
                    "Pagination exhausted (422) after %d pages", page_count,
                )
                break

            # ── Parse records ───────────────────────────────────────
            page_records = 0
            for record in self.parse_response(
                response, next_page_token=_next_page_token,
            ):
                yield self.transform(record)
                page_records += 1
                record_count += 1

            page_count += 1
            self.logger.debug(
                "Page %d: %d records (total: %d)",
                page_count, page_records, record_count,
            )

            # ── Pagination ──────────────────────────────────────────
            _next_page_token = self.next_page_token(response)
            if _next_page_token is None:
                break

        self.logger.info(
            "Stream '%s' complete: %d records across %d page(s)",
            self.name, record_count, page_count,
        )

    # ------------------------------------------------------------------
    # Helpers
    # ------------------------------------------------------------------

    @property
    def _base_path(self) -> str:
        """Convenience: ``repos/{owner}/{repo}``."""
        return f"repos/{self.owner}/{self.repo}"

    def __repr__(self) -> str:
        return f"<{self.__class__.__name__} name={self.name!r}>"
