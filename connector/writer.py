"""
JSON Writer
-----------
Responsible for writing stream records to disk as JSON files.

Output structure:
    output/
    ├── repository.json
    ├── issues.json
    ├── pull_requests.json
    ├── commits.json
    └── users.json

Design decisions:
  - indent=2 for human-readable output
  - ensure_ascii=False to preserve Unicode characters in titles/names
  - Records are collected into a list first, then written atomically
    (single json.dump call), so the output file is always a valid JSON array
"""

import json
import os
from typing import Iterator


def write_stream(
    stream_name: str,
    records: Iterator[dict],
    output_dir: str = "output",
) -> int:
    """
    Collect all records from the iterator and write them to
    output/<stream_name>.json as a JSON array.

    Parameters
    ----------
    stream_name : str
        Name used as the filename stem (e.g. "issues" → "issues.json").
    records : Iterator[dict]
        Generator/iterable of record dicts from a stream.
    output_dir : str
        Directory where JSON files will be written (created if needed).

    Returns
    -------
    int
        Number of records written.
    """
    os.makedirs(output_dir, exist_ok=True)

    data = list(records)  # materialise the generator

    output_path = os.path.join(output_dir, f"{stream_name}.json")
    with open(output_path, "w", encoding="utf-8") as fh:
        json.dump(data, fh, indent=2, ensure_ascii=False)

    return len(data)
