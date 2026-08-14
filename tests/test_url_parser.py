"""
Tests for parse_github_url().

Covers:
  - Standard https URLs
  - URLs with trailing slash
  - URLs with .git suffix
  - www.github.com variant
  - Invalid URLs (not github.com, missing owner/repo)
"""

import unittest
from main import parse_github_url


class TestParseGitHubUrl(unittest.TestCase):

    # ── Valid URLs ──────────────────────────────────────────────────────

    def test_standard_url(self):
        owner, repo = parse_github_url("https://github.com/torvalds/linux")
        self.assertEqual(owner, "torvalds")
        self.assertEqual(repo, "linux")

    def test_url_with_trailing_slash(self):
        owner, repo = parse_github_url("https://github.com/torvalds/linux/")
        self.assertEqual(owner, "torvalds")
        self.assertEqual(repo, "linux")

    def test_url_with_git_suffix(self):
        owner, repo = parse_github_url("https://github.com/torvalds/linux.git")
        self.assertEqual(owner, "torvalds")
        self.assertEqual(repo, "linux")

    def test_url_with_www(self):
        owner, repo = parse_github_url("https://www.github.com/psf/requests")
        self.assertEqual(owner, "psf")
        self.assertEqual(repo, "requests")

    def test_url_with_extra_path_segments(self):
        # URLs like .../owner/repo/tree/main should still work
        owner, repo = parse_github_url(
            "https://github.com/airbytehq/airbyte-python-cdk/tree/main"
        )
        self.assertEqual(owner, "airbytehq")
        self.assertEqual(repo, "airbyte-python-cdk")

    # ── Invalid URLs ────────────────────────────────────────────────────

    def test_not_github_domain(self):
        with self.assertRaises(ValueError) as ctx:
            parse_github_url("https://gitlab.com/owner/repo")
        self.assertIn("github.com", str(ctx.exception))

    def test_missing_repo(self):
        with self.assertRaises(ValueError):
            parse_github_url("https://github.com/owner")

    def test_empty_path(self):
        with self.assertRaises(ValueError):
            parse_github_url("https://github.com/")


if __name__ == "__main__":
    unittest.main()
