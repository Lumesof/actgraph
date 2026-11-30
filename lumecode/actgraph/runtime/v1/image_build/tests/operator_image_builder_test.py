"""Tests for the image name and the SDK version check
(lumesof/OPERATOR_IMAGE_BUILD_DESIGN.md sections 4.1 and 4.3)."""

from __future__ import annotations

import logging
import unittest

from lumecode.actgraph.runtime.v1.image_build.operator_image_builder import (
    SdkVersionError,
    buildOperatorImage,
    kebabCase,
)
from lumecode.actgraph.runtime.v1.image_build.registry_target import RegistryTarget

logging.basicConfig(level=logging.INFO)


class EvenOddSorter:
    pass


class HTTPServer:
    pass


class KebabCaseTest(unittest.TestCase):
    def test_kebabCase(self) -> None:
        self.assertEqual(kebabCase("EvenOddSorter"), "even-odd-sorter")
        self.assertEqual(kebabCase("HTTPServer"), "http-server")
        self.assertEqual(kebabCase("Stage2Scatterer"), "stage2-scatterer")
        self.assertEqual(kebabCase("sorter"), "sorter")


class SdkVersionTest(unittest.TestCase):
    def test_sdkVersionMissingRaises(self) -> None:
        # Bazel tests run from source; the lumesof-actgraph wheel is not installed.
        with self.assertRaises(SdkVersionError) as raised:
            # Nothing listens on port 1: a push, if one were reached, would fail to connect.
            buildOperatorImage(EvenOddSorter, target=RegistryTarget("http://127.0.0.1:1/operators"))
        self.assertEqual(
            str(raised.exception),
            "the lumesof-actgraph distribution is not installed; install the wheel to build images",
        )


if __name__ == "__main__":
    unittest.main()
