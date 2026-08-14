"""
ONTEXA GitHub Connector
~~~~~~~~~~~~~~~~~~~~~~~
A simplified GitHub data connector inspired by the Airbyte Python CDK.

Architecture:
    HttpStream (CDK pattern)  →  GithubStream  →  Concrete Streams
    GitHubClient (retry/backoff)  →  HTTP requests
    StateManager  →  Incremental sync
    Writer  →  JSON output
"""

from connector.github_client import GitHubClient
from connector.http_stream import HttpStream
from connector.github_stream import GithubStream
from connector.state import StateManager
from connector.writer import write_stream

__all__ = [
    "GitHubClient",
    "HttpStream",
    "GithubStream",
    "StateManager",
    "write_stream",
]
