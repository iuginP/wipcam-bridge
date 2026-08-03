from __future__ import annotations

import unittest

from wipcam_bridge.logging_utils import normalize_log_level


class LoggingUtilsTests(unittest.TestCase):
    def test_default_log_level_is_info(self) -> None:
        self.assertEqual(normalize_log_level(None), "INFO")

    def test_explicit_debug_level_is_preserved(self) -> None:
        self.assertEqual(normalize_log_level("DEBUG"), "DEBUG")

    def test_accepts_case_insensitive_level(self) -> None:
        self.assertEqual(normalize_log_level("warning"), "WARNING")

    def test_rejects_unknown_level(self) -> None:
        with self.assertRaises(ValueError):
            normalize_log_level("chatty")


if __name__ == "__main__":
    unittest.main()
