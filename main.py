"""
main.py -- GitHub Connector Entry Point
=======================================

Usage
-----
::

    # Basic usage (public repo, anonymous)
    python main.py https://github.com/owner/repository

    # With Personal Access Token (recommended: 5000 req/h)
    python main.py https://github.com/owner/repository --token ghp_xxxxx

    # Incremental sync (only fetch records updated after a date)
    python main.py https://github.com/owner/repository --since 2026-08-01

    # Using a config file (Airbyte-style)
    python main.py --config config.json

    # Custom output directory
    python main.py https://github.com/owner/repository --output-dir data/

Architecture
------------
This connector follows the Airbyte CDK source pattern:

    Source (main.py)
      |-- check_connection()    → verify repo access
      |-- discover()            → list available streams  (simplified)
      |-- read()                → run each stream
              |-- HttpStream.read_records()
              |       |-- path()
              |       |-- request_params()
              |       |-- client.get()
              |       |-- parse_response()
              |       |-- next_page_token()
              |       |-- transform()
              |       |-- ↻ loop until no more pages
              |-- writer.write_stream()   → JSON file
              |-- state.save()            → state.json
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import sys
from datetime import datetime, timezone
from typing import Dict, List, Optional, Tuple
from urllib.parse import urlparse

from connector.github_client import (
    AuthenticationError,
    GitHubApiError,
    GitHubClient,
    RateLimitError,
    RepoNotFoundError,
)
from connector.state import StateManager
from connector.streams import (
    CommitsStream,
    IssuesStream,
    PullRequestsStream,
    RepositoryStream,
    UsersStream,
)
from connector.writer import write_stream

# ---------------------------------------------------------------------------
# Logging setup
# ---------------------------------------------------------------------------

LOG_FORMAT = "%(asctime)s [%(levelname)-5s] %(name)s: %(message)s"
LOG_DATE_FORMAT = "%Y-%m-%d %H:%M:%S"


def setup_logging(verbose: bool = False) -> None:
    """Configure the logging system.

    In the real Airbyte CDK, log messages are emitted as
    ``AirbyteLogMessage`` within ``AirbyteMessage(type=LOG)``.
    We use standard Python logging for simplicity.
    """
    level = logging.DEBUG if verbose else logging.INFO
    handler = logging.StreamHandler(sys.stdout)
    handler.setLevel(level)
    handler.setFormatter(logging.Formatter(LOG_FORMAT, LOG_DATE_FORMAT))

    root = logging.getLogger("connector")
    root.setLevel(level)
    root.addHandler(handler)


logger = logging.getLogger("connector.main")


# ---------------------------------------------------------------------------
# URL Parsing
# ---------------------------------------------------------------------------

def parse_github_url(url: str) -> Tuple[str, str]:
    """Extract ``(owner, repo)`` from a GitHub repository URL.

    Accepts::

        https://github.com/owner/repo
        https://github.com/owner/repo.git
        https://github.com/owner/repo/

    Raises
    ------
    ValueError
        If the URL does not look like a valid GitHub repository URL.
    """
    parsed = urlparse(url.rstrip("/"))

    if parsed.netloc not in ("github.com", "www.github.com"):
        raise ValueError(
            f"Expected a github.com URL, got: {url!r}\n"
            "Example: https://github.com/torvalds/linux"
        )

    parts = parsed.path.strip("/").split("/")
    if len(parts) < 2:
        raise ValueError(
            f"Cannot extract owner/repo from URL: {url!r}\n"
            "Expected format: https://github.com/<owner>/<repo>"
        )

    owner = parts[0]
    repo = parts[1].removesuffix(".git")
    return owner, repo


# ---------------------------------------------------------------------------
# Config loading (Airbyte-style config.json)
# ---------------------------------------------------------------------------

def load_config(config_path: str) -> Dict:
    """Load connector configuration from a JSON file.

    In the real Airbyte CDK, each connector receives its config as a
    JSON file via ``--config``.  We support the same pattern::

        {
          "repository": "https://github.com/owner/repo",
          "access_token": "ghp_xxxxx",
          "since": "2026-08-01"
        }
    """
    with open(config_path, "r", encoding="utf-8-sig") as fh:
        config = json.load(fh)
    logger.info("Loaded config from %s", config_path)
    return config


# ---------------------------------------------------------------------------
# check_connection (mirrors Airbyte Source.check_connection)
# ---------------------------------------------------------------------------

def check_connection(
    client: GitHubClient,
    owner: str,
    repo: str,
) -> Tuple[bool, Optional[str]]:
    """Verify that the connector can reach the GitHub API and access
    the target repository.

    In the real Airbyte CDK, ``Source.check_connection()`` returns
    ``(True, None)`` on success or ``(False, error_message)`` on failure.
    This is called before any data extraction begins.

    Returns
    -------
    tuple[bool, str | None]
        ``(True, None)`` if connection is successful.
        ``(False, error_message)`` if connection fails.
    """
    try:
        response = client.get(f"/repos/{owner}/{repo}")
        repo_data = response.json()
        logger.info(
            "Connection check passed: %s (%s)",
            repo_data.get("full_name", "?"),
            "private" if repo_data.get("private") else "public",
        )
        return True, None
    except RepoNotFoundError:
        return False, (
            f"Repository '{owner}/{repo}' not found. "
            "Check the URL and ensure your token has access."
        )
    except AuthenticationError:
        return False, (
            "Authentication failed. Your GitHub token may be "
            "invalid or expired."
        )
    except RateLimitError:
        return False, (
            "Rate limit exceeded during connection check. "
            "Please provide a valid --token."
        )
    except GitHubApiError as exc:
        return False, f"Connection check failed: {exc}"


# ---------------------------------------------------------------------------
# Stream factory
# ---------------------------------------------------------------------------

def build_streams(
    client: GitHubClient,
    owner: str,
    repo: str,
    since: Optional[str] = None,
) -> List:
    """Instantiate all streams in the desired run order.

    If ``since`` is provided, configure incremental streams to only
    fetch records updated after that date.
    """
    streams = [
        RepositoryStream(client, owner, repo),
        IssuesStream(client, owner, repo),
        PullRequestsStream(client, owner, repo),
        CommitsStream(client, owner, repo),
        UsersStream(client, owner, repo),
    ]

    # Configure incremental streams
    if since:
        # Normalise to ISO 8601 if just a date was given
        if len(since) == 10:  # "2026-08-01"
            since = f"{since}T00:00:00Z"
        for stream in streams:
            if hasattr(stream, "set_since"):
                stream.set_since(since)
                logger.info(
                    "Incremental: %s since %s", stream.name, since,
                )

    return streams


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def main() -> int:
    parser = argparse.ArgumentParser(
        prog="main.py",
        description=(
            "GitHub Connector POC - extract repository data into JSON files.\n"
            "Inspired by the Airbyte Python CDK connector pattern."
        ),
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument(
        "repo_url",
        metavar="GITHUB_URL",
        nargs="?",
        default=None,
        help="Full GitHub repository URL (e.g. https://github.com/owner/repo)",
    )
    parser.add_argument(
        "--token",
        metavar="TOKEN",
        default=None,
        help=(
            "GitHub Personal Access Token. "
            "Without a token the rate limit is 60 req/h (public repos only). "
            "With a token it rises to 5000 req/h. "
            "Also reads from GITHUB_TOKEN env var."
        ),
    )
    parser.add_argument(
        "--config",
        metavar="FILE",
        default=None,
        help="Path to config.json (Airbyte-style configuration file).",
    )
    parser.add_argument(
        "--since",
        metavar="DATE",
        default=None,
        help=(
            "Only fetch records updated after this date (ISO 8601). "
            "Example: 2026-08-01 or 2026-08-01T00:00:00Z"
        ),
    )
    parser.add_argument(
        "--output-dir",
        metavar="DIR",
        default="output",
        help="Directory where JSON files will be written (default: output/).",
    )
    parser.add_argument(
        "-v", "--verbose",
        action="store_true",
        default=False,
        help="Enable verbose (DEBUG) logging.",
    )

    args = parser.parse_args()

    # ── 0. Logging ──────────────────────────────────────────────────────
    setup_logging(verbose=args.verbose)

    # ── 1. Resolve configuration ────────────────────────────────────────
    repo_url = args.repo_url
    token = args.token
    since = args.since

    # .env support: fallback to GITHUB_TOKEN env var
    if not token:
        token = os.environ.get("GITHUB_TOKEN")
        if token:
            logger.info("Using token from GITHUB_TOKEN environment variable")

    # Config file support (overrides CLI for fields present)
    if args.config:
        config = load_config(args.config)
        repo_url = config.get("repository", repo_url)
        token = config.get("access_token", token)
        since = config.get("since", since)

    if not repo_url:
        parser.error(
            "Repository URL is required. Provide it as an argument or "
            "in --config file."
        )

    # ── 2. Parse URL ────────────────────────────────────────────────────
    try:
        owner, repo = parse_github_url(repo_url)
    except ValueError as exc:
        logger.error("Invalid URL: %s", exc)
        return 1

    logger.info("Repository : %s/%s", owner, repo)
    logger.info("Output dir : %s/", args.output_dir)
    logger.info("Auth token : %s", "yes" if token else "no (anonymous)")
    if since:
        logger.info("Since      : %s", since)

    # ── 3. Build client ─────────────────────────────────────────────────
    client = GitHubClient(token=token)

    # ── 4. Check connection (Airbyte CDK pattern) ───────────────────────
    logger.info("Running connection check ...")
    success, error_msg = check_connection(client, owner, repo)
    if not success:
        logger.error("Connection check FAILED: %s", error_msg)
        return 1
    logger.info("Connection check PASSED")

    # ── 5. State management (incremental sync) ──────────────────────────
    state_manager = StateManager(output_dir=args.output_dir)

    # If no --since provided, try loading from saved state
    if not since:
        # Check if we have saved state for any stream
        for stream_name in ("issues", "pull_requests", "commits"):
            saved = state_manager.get_cursor_value(stream_name, "updated_at")
            if saved:
                logger.info(
                    "Resuming incremental for '%s' from state: %s",
                    stream_name, saved,
                )

    # ── 6. Run streams ──────────────────────────────────────────────────
    streams = build_streams(client, owner, repo, since=since)
    results: Dict[str, int] = {}
    sync_start = datetime.now(timezone.utc).isoformat()

    print()  # blank line for visual separation
    for stream in streams:
        logger.info(">> Fetching '%s' ...", stream.name)
        try:
            records_list = list(stream.read_records())
            count = write_stream(
                stream_name=stream.name,
                records=iter(records_list),
                output_dir=args.output_dir,
            )
            results[stream.name] = count
            logger.info(
                "   '%s' complete: %d record(s) -> %s/%s.json",
                stream.name, count, args.output_dir, stream.name,
            )

            # Update state for incremental streams
            if records_list and hasattr(stream, "cursor_field"):
                cursor_field = stream.cursor_field
                # Find the max cursor value among records
                cursor_values = [
                    r.get(cursor_field) for r in records_list
                    if r.get(cursor_field)
                ]
                if cursor_values:
                    max_cursor = max(cursor_values)
                    state_manager.set_cursor_value(
                        stream.name, "updated_at", max_cursor,
                    )

        except RepoNotFoundError as exc:
            logger.error("Stream '%s' failed: %s", stream.name, exc)
            return 1
        except RateLimitError as exc:
            logger.error("Stream '%s' failed: %s", stream.name, exc)
            return 2
        except AuthenticationError as exc:
            logger.error("Stream '%s' failed: %s", stream.name, exc)
            return 1
        except GitHubApiError as exc:
            logger.error("Stream '%s' failed: %s", stream.name, exc)
            return 1

    # ── 7. Save state ───────────────────────────────────────────────────
    state_manager.save()

    # ── 8. Summary ──────────────────────────────────────────────────────
    print()
    print("=" * 55)
    print("  EXTRACTION COMPLETE")
    print("=" * 55)
    print(f"  {'Stream':<20}  {'Records':>8}  {'Output File'}")
    print(f"  {'-'*20}  {'-'*8}  {'-'*25}")
    for stream_name, count in results.items():
        print(
            f"  {stream_name:<20}  {count:>8}  "
            f"{args.output_dir}/{stream_name}.json"
        )
    print(f"  {'-'*20}  {'-'*8}  {'-'*25}")
    total = sum(results.values())
    print(f"  {'TOTAL':<20}  {total:>8}")
    print("=" * 55)
    print(f"  State : {args.output_dir}/state.json")
    print("=" * 55)
    print()

    return 0


if __name__ == "__main__":
    sys.exit(main())
