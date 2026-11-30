"""The adapter loads only on the supported LangGraph minor."""

from __future__ import annotations

import importlib.metadata
import logging
import unittest

from lumecode.lumesof.langgraph.v1.version_check import (
    SUPPORTED_CHECKPOINT_MINOR,
    SUPPORTED_LANGGRAPH_MINOR,
    UnsupportedLangGraphVersionError,
    checkLangGraphVersion,
)

_PINNED_VERSION = "1.2.17"


class VersionCheckTest(unittest.TestCase):
    def _fakeVersion(self, fakeDistribution: str, fakeVersion: str) -> None:
        """Reports `fakeVersion` for `fakeDistribution` only."""
        realVersion = importlib.metadata.version

        def version(distribution: str) -> str:
            if distribution == fakeDistribution:
                return fakeVersion
            return realVersion(distribution)

        importlib.metadata.version = version
        self.addCleanup(setattr, importlib.metadata, "version", realVersion)

    def test_acceptsPinnedVersion(self) -> None:
        self.assertEqual(SUPPORTED_LANGGRAPH_MINOR, (1, 2))
        self.assertEqual(SUPPORTED_CHECKPOINT_MINOR, (4, 3))
        self.assertEqual(checkLangGraphVersion(), _PINNED_VERSION)

    def test_rejectsNextMinor(self) -> None:
        self._fakeVersion("langgraph", "1.3.0")
        with self.assertRaises(UnsupportedLangGraphVersionError) as caught:
            checkLangGraphVersion()
        self.assertIsInstance(caught.exception, ImportError)
        self.assertIn("1.3.0", str(caught.exception))
        self.assertIn("1.2.x", str(caught.exception))

    def test_rejectsOlderMajor(self) -> None:
        self._fakeVersion("langgraph", "0.9.0")
        with self.assertRaises(UnsupportedLangGraphVersionError) as caught:
            checkLangGraphVersion()
        self.assertIn("0.9.0", str(caught.exception))
        self.assertIn("1.2.x", str(caught.exception))


    def test_rejectsNextCheckpointMinor(self) -> None:
        self._fakeVersion("langgraph-checkpoint", "4.4.0")
        with self.assertRaises(UnsupportedLangGraphVersionError) as caught:
            checkLangGraphVersion()
        self.assertIn("langgraph-checkpoint 4.4.0", str(caught.exception))
        self.assertIn("langgraph-checkpoint 4.3.x", str(caught.exception))
        self.assertIn("langgraph 1.2.17", str(caught.exception))


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    unittest.main()
