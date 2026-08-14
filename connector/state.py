"""
State Management for Incremental Sync
--------------------------------------
Manages a ``state.json`` file that tracks the last sync timestamp per
stream, enabling incremental data extraction on subsequent runs.

In the real Airbyte CDK this is handled by ``AirbyteStateMessage`` and
``CheckpointMixin``.  We use a simplified JSON file approach that
captures the same concept.

State file example (``output/state.json``):

    {
      "issues": {
        "updated_at": "2026-08-14T12:00:00Z"
      },
      "pull_requests": {
        "updated_at": "2026-08-14T12:00:00Z"
      },
      "commits": {
        "since": "2026-08-14T12:00:00Z"
      }
    }
"""

from __future__ import annotations

import json
import logging
import os
from typing import Any, Dict, Optional

logger = logging.getLogger("connector.state")


class StateManager:
    """Read, update, and persist stream sync state.

    Parameters
    ----------
    output_dir : str
        Directory where ``state.json`` is stored (same as output JSONs).
    """

    FILENAME = "state.json"

    def __init__(self, output_dir: str = "output") -> None:
        self.output_dir = output_dir
        self._path = os.path.join(output_dir, self.FILENAME)
        self._state: Dict[str, Dict[str, Any]] = self._load()

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def get_stream_state(self, stream_name: str) -> Dict[str, Any]:
        """Return the saved state for a stream, or ``{}`` if none."""
        return self._state.get(stream_name, {})

    def get_cursor_value(
        self,
        stream_name: str,
        cursor_field: str = "updated_at",
    ) -> Optional[str]:
        """Return the cursor timestamp for a stream, or ``None``."""
        return self.get_stream_state(stream_name).get(cursor_field)

    def set_cursor_value(
        self,
        stream_name: str,
        cursor_field: str,
        value: str,
    ) -> None:
        """Update the cursor value for a stream (in memory)."""
        if stream_name not in self._state:
            self._state[stream_name] = {}
        self._state[stream_name][cursor_field] = value
        logger.debug(
            "State updated: %s.%s = %s", stream_name, cursor_field, value,
        )

    def save(self) -> None:
        """Persist current state to disk."""
        os.makedirs(self.output_dir, exist_ok=True)
        with open(self._path, "w", encoding="utf-8") as fh:
            json.dump(self._state, fh, indent=2, ensure_ascii=False)
        logger.info("State saved to %s", self._path)

    # ------------------------------------------------------------------
    # Internal
    # ------------------------------------------------------------------

    def _load(self) -> Dict[str, Dict[str, Any]]:
        """Load existing state from disk, or return empty dict."""
        if os.path.exists(self._path):
            try:
                with open(self._path, "r", encoding="utf-8") as fh:
                    state = json.load(fh)
                logger.info("Loaded existing state from %s", self._path)
                return state
            except (json.JSONDecodeError, IOError) as exc:
                logger.warning(
                    "Failed to load state file %s: %s. Starting fresh.",
                    self._path, exc,
                )
        return {}
