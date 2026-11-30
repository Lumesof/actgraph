"""Checks the paths the `lumesof-actgraph` wheel ships.

The test reads the file tree `lumesof_py_wheel` packages into the wheel. Each
file sits at `<package>.pkg/<path in the wheel>`.
"""

from __future__ import annotations

import logging
import os
import unittest

_PACKAGE_FILES_ENV = "ACTGRAPH_WHEEL_PACKAGE_FILES"
_PACKAGE_DIR_MARKER = "_lumesof_actgraph_wheel_internal_wheel_package.pkg/"


def _wheelPaths() -> list[str]:
    paths = []
    for runfile in os.environ[_PACKAGE_FILES_ENV].split():
        _, marker, wheelPath = runfile.partition(_PACKAGE_DIR_MARKER)
        if not marker:
            raise AssertionError(f"{runfile} is not under {_PACKAGE_DIR_MARKER}")
        paths.append(wheelPath)
    return paths


class WheelContentsTest(unittest.TestCase):
    def test_wheelShipsTheRegistryClientAtItsImportPath(self) -> None:
        paths = _wheelPaths()
        logging.info(f"wheel packages {len(paths)} files")

        # The builder imports `lumecode.base.python.oci.registry_client`, which
        # imports the chunker.
        self.assertIn("lumecode/base/python/oci/registry_client.py", paths)
        self.assertIn("lumecode/base/python/chunking/chunker.py", paths)
        # The LORe uploader is no longer linked into the SDK.
        self.assertNotIn("lumecode/lumesof/lore/v1/client/blob_uploader.py", paths)
        self.assertEqual([p for p in paths if p.startswith("lumesof/lore/")], [])


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    unittest.main()
