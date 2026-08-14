from __future__ import annotations

import logging
from typing import Any, Dict, Iterable, Mapping, MutableMapping, Optional
from urllib.parse import parse_qs, urlparse

import requests
from airbyte_cdk.sources.streams.http import HttpStream

logger = logging.getLogger("connector.streams")

class GithubStream(HttpStream):
    url_base = "https://api.github.com/"
    primary_key = "id"
    stream_base_params: Dict[str, Any] = {}

    def __init__(self, owner: str, repo: str, since: Optional[str] = None, **kwargs):
        super().__init__(**kwargs)
        self.owner = owner
        self.repo = repo
        self.since = since
        self._base_path = f"repos/{owner}/{repo}"

    @property
    def name(self) -> str:
        raise NotImplementedError

    def path(
        self,
        *,
        stream_state: Mapping[str, Any] = None,
        stream_slice: Mapping[str, Any] = None,
        next_page_token: Mapping[str, Any] = None,
    ) -> str:
        return f"{self._base_path}/{self.name}"

    def request_params(
        self,
        stream_state: Mapping[str, Any],
        stream_slice: Mapping[str, Any] = None,
        next_page_token: Mapping[str, Any] = None,
    ) -> MutableMapping[str, Any]:
        params = {}
        if next_page_token:
            params.update(next_page_token)
        params.update(self.stream_base_params)
        return params

    def next_page_token(
        self,
        response: requests.Response,
    ) -> Optional[Mapping[str, Any]]:
        links = response.links
        if "next" in links:
            next_url = links["next"]["url"]
            parsed = urlparse(next_url)
            page = parse_qs(parsed.query).get("page", [None])[0]
            if page:
                return {"page": int(page)}
        return None

    def parse_response(
        self,
        response: requests.Response,
        *,
        stream_state: Mapping[str, Any],
        stream_slice: Mapping[str, Any] = None,
        next_page_token: Mapping[str, Any] = None,
    ) -> Iterable[Mapping[str, Any]]:
        body = response.json()
        if isinstance(body, list):
            for record in body:
                yield self.transform(record)
        elif isinstance(body, dict):
            yield self.transform(body)

    def transform(self, record: Dict[str, Any]) -> Dict[str, Any]:
        record["repository"] = f"{self.owner}/{self.repo}"
        return record
