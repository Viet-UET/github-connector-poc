"""
Tests for the JSON writer module.

Covers:
  - Output directory creation
  - File content validation (valid JSON array)
  - Record count return value
  - Unicode handling (ensure_ascii=False)
  - Empty records list
"""

import json
import os
import shutil
import tempfile
import unittest

from connector.writer import write_stream


class TestWriteStream(unittest.TestCase):

    def setUp(self):
        """Create a temporary directory for test output."""
        self.test_dir = tempfile.mkdtemp(prefix="test_writer_")

    def tearDown(self):
        """Clean up the temporary directory."""
        shutil.rmtree(self.test_dir, ignore_errors=True)

    def test_creates_output_directory(self):
        """Output dir should be created if it doesn't exist."""
        output_dir = os.path.join(self.test_dir, "new_dir")
        self.assertFalse(os.path.exists(output_dir))

        write_stream("test", iter([{"id": 1}]), output_dir=output_dir)
        self.assertTrue(os.path.exists(output_dir))

    def test_writes_valid_json(self):
        """Output file should be valid JSON."""
        records = [{"id": 1, "name": "first"}, {"id": 2, "name": "second"}]
        write_stream("test", iter(records), output_dir=self.test_dir)

        output_path = os.path.join(self.test_dir, "test.json")
        with open(output_path, "r", encoding="utf-8") as fh:
            data = json.load(fh)

        self.assertEqual(len(data), 2)
        self.assertEqual(data[0]["id"], 1)
        self.assertEqual(data[1]["name"], "second")

    def test_returns_record_count(self):
        """write_stream should return the number of records written."""
        records = [{"id": i} for i in range(5)]
        count = write_stream("test", iter(records), output_dir=self.test_dir)
        self.assertEqual(count, 5)

    def test_empty_records(self):
        """Empty record list should produce an empty JSON array."""
        count = write_stream("empty", iter([]), output_dir=self.test_dir)
        self.assertEqual(count, 0)

        output_path = os.path.join(self.test_dir, "empty.json")
        with open(output_path, "r", encoding="utf-8") as fh:
            data = json.load(fh)
        self.assertEqual(data, [])

    def test_unicode_handling(self):
        """Records with Unicode characters should be preserved."""
        records = [{"title": "Tao issue tieng Viet", "author": "Nguyen Van A"}]
        write_stream("unicode", iter(records), output_dir=self.test_dir)

        output_path = os.path.join(self.test_dir, "unicode.json")
        with open(output_path, "r", encoding="utf-8") as fh:
            content = fh.read()
            data = json.loads(content)

        self.assertEqual(data[0]["title"], "Tao issue tieng Viet")
        # ensure_ascii=False means Vietnamese chars are NOT escaped
        self.assertNotIn("\\u", content)

    def test_filename_matches_stream_name(self):
        """Output filename should be <stream_name>.json."""
        write_stream("pull_requests", iter([{"id": 1}]), output_dir=self.test_dir)
        expected_path = os.path.join(self.test_dir, "pull_requests.json")
        self.assertTrue(os.path.exists(expected_path))


if __name__ == "__main__":
    unittest.main()
