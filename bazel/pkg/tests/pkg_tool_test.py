"""Tests for pkg_tool's classification of manifest entries.

The case that matters here is a symlink pointing at a directory. Runfiles
entries are symlinks into the read-only CAS, and a toolchain that ships an
install tree rather than a single binary (a relocatable PostgreSQL prefix, for
example) arrives as exactly that. Classifying it as a file made the packaging
step raise IsADirectoryError.
"""

import json
import os
import subprocess
import sys
import tarfile
import tempfile
import unittest

from python.runfiles import Runfiles

PKG_TOOL_RELPATH = "_main/bazel/pkg/pkg_tool"


def _resolvePkgTool() -> str:
    runfiles = Runfiles.Create()
    if runfiles is not None:
        resolved = runfiles.Rlocation(PKG_TOOL_RELPATH)
        if resolved and os.path.exists(resolved):
            return resolved
    raise RuntimeError(f"could not resolve {PKG_TOOL_RELPATH} from runfiles")


class PkgToolTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="pkg_tool_test_")
        self.root = self._tmp.name

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _runPkgTool(self, files, symlinks=None) -> tarfile.TarFile:
        manifestPath = os.path.join(self.root, "manifest.json")
        outputPath = os.path.join(self.root, "out.tar")
        with open(manifestPath, "w", encoding="utf-8") as f:
            json.dump({"files": files, "symlinks": symlinks or []}, f)

        subprocess.run(
            [_resolvePkgTool(), "--manifest", manifestPath, "--output", outputPath],
            check=True,
            capture_output=True,
            text=True,
        )
        return tarfile.open(outputPath)

    def _makeTree(self, name: str) -> str:
        treeDir = os.path.join(self.root, name)
        os.makedirs(os.path.join(treeDir, "bin"), exist_ok=True)
        os.makedirs(os.path.join(treeDir, "share"), exist_ok=True)
        with open(os.path.join(treeDir, "bin", "prog"), "w", encoding="utf-8") as f:
            f.write("#!/bin/sh\n")
        with open(os.path.join(treeDir, "share", "template.conf"), "w", encoding="utf-8") as f:
            f.write("key = value\n")
        return treeDir

    def test_packagesAPlainFile(self) -> None:
        path = os.path.join(self.root, "plain.txt")
        with open(path, "w", encoding="utf-8") as f:
            f.write("hello")

        with self._runPkgTool([{"src": path, "dst": "app/plain.txt", "mode": None}]) as tf:
            self.assertEqual(tf.getnames(), ["app/plain.txt"])
            self.assertEqual(tf.extractfile("app/plain.txt").read(), b"hello")

    def test_packagesADirectoryTree(self) -> None:
        treeDir = self._makeTree("tree")

        with self._runPkgTool([{"src": treeDir, "dst": "app/tree", "mode": None}]) as tf:
            self.assertCountEqual(
                tf.getnames(), ["app/tree/bin/prog", "app/tree/share/template.conf"]
            )

    def test_packagesASymlinkToADirectory(self) -> None:
        # The regression: runfiles hand pkg_tool a symlink into the CAS, and an
        # install tree arrives as a symlink pointing at a directory.
        treeDir = self._makeTree("real_tree")
        linkPath = os.path.join(self.root, "linked_tree")
        os.symlink(treeDir, linkPath)

        with self._runPkgTool([{"src": linkPath, "dst": "app/tree", "mode": None}]) as tf:
            names = tf.getnames()

        self.assertCountEqual(
            names, ["app/tree/bin/prog", "app/tree/share/template.conf"]
        )

    def test_dereferencesASymlinkToAFile(self) -> None:
        target = os.path.join(self.root, "target.txt")
        with open(target, "w", encoding="utf-8") as f:
            f.write("contents")
        linkPath = os.path.join(self.root, "link.txt")
        os.symlink(target, linkPath)

        with self._runPkgTool([{"src": linkPath, "dst": "app/link.txt", "mode": None}]) as tf:
            member = tf.getmember("app/link.txt")
            self.assertTrue(member.isfile(), "symlinked files must be stored by content")
            self.assertEqual(tf.extractfile("app/link.txt").read(), b"contents")


    def test_keepsASymlinkThatResolvesOnlyInItsFinalLayout(self) -> None:
        # rules_python's script bootstrap gives a py_binary a venv whose
        # bin/python3 points, relatively, at the interpreter elsewhere in the
        # runfiles; it does not resolve where pkg_tool reads it.
        linkPath = os.path.join(self.root, "python3")
        os.symlink("../../../rules_python++python+python_3_11/bin/python3", linkPath)

        with self._runPkgTool([{"src": linkPath, "dst": "app/venv/bin/python3", "mode": None}]) as tf:
            member = tf.getmember("app/venv/bin/python3")
            self.assertTrue(member.issym())
            self.assertEqual(member.linkname, "../../../rules_python++python+python_3_11/bin/python3")


if __name__ == "__main__":
    sys.exit(unittest.main())
