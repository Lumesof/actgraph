"""Tests for operator source capture (lumesof/OPERATOR_IMAGE_BUILD_DESIGN.md section 3, tests 3 and 6)."""

from __future__ import annotations

import importlib
import io
import logging
import sys
import tempfile
import unittest
import uuid
import zipfile
from pathlib import Path

from lumecode.actgraph.runtime.v1.image_build.oci_image_writer import LayerFile
from lumecode.actgraph.runtime.v1.image_build.source_capture import (
    SourceCaptureError,
    captureOperatorSource,
    printFileList,
)
from lumecode.actgraph.runtime.v1.operator.operator import Operator, operator_ports

logging.basicConfig(level=logging.INFO)

_OPERATOR_SOURCE = """\
from lumecode.actgraph.runtime.v1.operator.operator import Operator, operator_ports


@operator_ports({"ingress": [], "egress": []})
class FixtureOperator(Operator):
    pass
"""


class SourceCaptureTest(unittest.TestCase):
    def setUp(self) -> None:
        self._tempDir = tempfile.TemporaryDirectory()
        self.root = Path(self._tempDir.name)
        self._savedPath = list(sys.path)
        self._savedModules = set(sys.modules)
        # A fresh package name per test, so no module from another test is reused.
        self.package = f"fixturepkg_{uuid.uuid4().hex[:8]}"

    def tearDown(self) -> None:
        sys.path[:] = self._savedPath
        for name in set(sys.modules) - self._savedModules:
            del sys.modules[name]
        importlib.invalidate_caches()
        self._tempDir.cleanup()

    def _write(self, relative: str, data: bytes = b"", mode: int = 0o644) -> Path:
        path = self.root / "src" / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data)
        path.chmod(mode)
        return path

    def _writeOperatorPackage(self) -> None:
        self._write(f"{self.package}/__init__.py")
        self._write(f"{self.package}/ops/__init__.py")
        self._write(f"{self.package}/ops/op.py", _OPERATOR_SOURCE.encode())

    def _importOperator(self, moduleName: str) -> type:
        sys.path.insert(0, str(self.root / "src"))
        importlib.invalidate_caches()
        operatorClass = importlib.import_module(moduleName).FixtureOperator
        self.assertTrue(issubclass(operatorClass, Operator))
        return operatorClass

    def _image(self, relative: str) -> str:
        return f"/app/src/{self.package}/{relative}"

    def test_packageDataIsIncluded(self) -> None:
        self._writeOperatorPackage()
        self._write(f"{self.package}/ops/data/x.json", b'{"x": 1}\n')
        self._write(f"{self.package}/tool.sh", b"#!/bin/sh\n", mode=0o755)

        captured = captureOperatorSource(self._importOperator(f"{self.package}.ops.op"))

        self.assertEqual(captured.moduleName, f"{self.package}.ops.op")
        self.assertEqual(captured.className, "FixtureOperator")
        self.assertEqual(
            captured.files,
            {
                self._image("__init__.py"): LayerFile(b"", mode=0o644),
                self._image("ops/__init__.py"): LayerFile(b"", mode=0o644),
                self._image("ops/data/x.json"): LayerFile(b'{"x": 1}\n', mode=0o644),
                self._image("ops/op.py"): LayerFile(_OPERATOR_SOURCE.encode(), mode=0o644),
                self._image("tool.sh"): LayerFile(b"#!/bin/sh\n", mode=0o755),
            },
        )
        self.assertEqual(list(captured.files), sorted(captured.files))

    def test_symlinkOutsideRootFails(self) -> None:
        self._writeOperatorPackage()
        outside = self.root / "secret.txt"
        outside.write_bytes(b"secret")
        (self.root / "src" / self.package / "ops" / "link.txt").symlink_to(outside)

        with self.assertRaises(SourceCaptureError) as raised:
            captureOperatorSource(self._importOperator(f"{self.package}.ops.op"))
        self.assertIn(f"{self.package}.ops.op:FixtureOperator", str(raised.exception))
        self.assertIn("outside", str(raised.exception))

    def test_symlinkedDirectoryOutsideRootFails(self) -> None:
        self._writeOperatorPackage()
        outsideDir = self.root / "shared"
        outsideDir.mkdir()
        (outsideDir / "common.py").write_bytes(b"X = 1\n")
        (self.root / "src" / self.package / "shared").symlink_to(outsideDir, target_is_directory=True)

        with self.assertRaises(SourceCaptureError):
            captureOperatorSource(self._importOperator(f"{self.package}.ops.op"))

    def _assertDirectorySymlinkKeepsBoth(self, linkName: str) -> None:
        self._writeOperatorPackage()
        (self.root / "src" / self.package / linkName).symlink_to(Path("ops"), target_is_directory=True)

        captured = captureOperatorSource(self._importOperator(f"{self.package}.ops.op"))

        operatorFile = LayerFile(_OPERATOR_SOURCE.encode(), mode=0o644)
        self.assertEqual(captured.files[self._image(f"{linkName}/op.py")], operatorFile)
        self.assertEqual(captured.files[self._image("ops/op.py")], operatorFile)
        self.assertIn(self._image(f"{linkName}/__init__.py"), captured.files)

    def test_directorySymlinkInsideRootKeepsBoth(self) -> None:
        # "alias" sorts before "ops", so the link is walked before its target.
        self._assertDirectorySymlinkKeepsBoth("alias")

    def test_directorySymlinkSortingAfterItsTargetKeepsBoth(self) -> None:
        self._assertDirectorySymlinkKeepsBoth("zalias")

    def test_directorySymlinkLoopFails(self) -> None:
        self._writeOperatorPackage()
        (self.root / "src" / self.package / "ops" / "back").symlink_to(Path(".."), target_is_directory=True)

        with self.assertRaises(SourceCaptureError) as raised:
            captureOperatorSource(self._importOperator(f"{self.package}.ops.op"))
        self.assertIn("makes a loop", str(raised.exception))

    def test_symlinkToExcludedFileIsExcluded(self) -> None:
        self._writeOperatorPackage()
        self._write(f"{self.package}/.secrets/key", b"KEY")
        (self.root / "src" / self.package / "creds.txt").symlink_to(Path(".secrets/key"))

        captured = captureOperatorSource(self._importOperator(f"{self.package}.ops.op"))

        self.assertNotIn(self._image("creds.txt"), captured.files)
        self.assertNotIn(b"KEY", [layerFile.data for layerFile in captured.files.values()])

    def test_symlinkToExcludedDirectoryIsExcluded(self) -> None:
        self._writeOperatorPackage()
        self._write(f"{self.package}/.secrets/key", b"KEY")
        (self.root / "src" / self.package / "visible").symlink_to(Path(".secrets"), target_is_directory=True)

        captured = captureOperatorSource(self._importOperator(f"{self.package}.ops.op"))

        self.assertNotIn(self._image("visible/key"), captured.files)
        self.assertNotIn(b"KEY", [layerFile.data for layerFile in captured.files.values()])

    def test_classNotBoundAtModuleNameIsRefused(self) -> None:
        self._writeOperatorPackage()
        self._write(
            f"{self.package}/factory.py",
            b"from lumecode.actgraph.runtime.v1.operator.operator import Operator, operator_ports\n"
            b"\n"
            b"\n"
            b"def makeOperator():\n"
            b"    class Made(Operator):\n"
            b"        pass\n"
            b"\n"
            b"    Made.__qualname__ = 'Made'\n"
            b"    return operator_ports({'ingress': [], 'egress': []})(Made)\n"
            b"\n"
            b"\n"
            b"FixtureOperator = makeOperator()\n",
        )
        operatorClass = self._importOperator(f"{self.package}.factory")
        self.assertEqual(operatorClass.__qualname__, "Made")

        with self.assertRaises(SourceCaptureError) as raised:
            captureOperatorSource(operatorClass)
        self.assertIn("not the module attribute Made", str(raised.exception))

    def test_packageInZipIsRefused(self) -> None:
        archive = self.root / "packages.zip"
        with zipfile.ZipFile(archive, "w") as zipped:
            zipped.writestr(f"{self.package}/__init__.py", "")
            zipped.writestr(f"{self.package}/op.py", _OPERATOR_SOURCE)
        sys.path.insert(0, str(archive))
        importlib.invalidate_caches()
        operatorClass = importlib.import_module(f"{self.package}.op").FixtureOperator

        with self.assertRaises(SourceCaptureError) as raised:
            captureOperatorSource(operatorClass)
        self.assertIn("is not a directory on disk", str(raised.exception))

    def test_symlinkInsideRootStoresTargetContent(self) -> None:
        self._writeOperatorPackage()
        self._write(f"{self.package}/ops/data/real.json", b"[1, 2]\n")
        (self.root / "src" / self.package / "alias.json").symlink_to(Path("ops/data/real.json"))

        captured = captureOperatorSource(self._importOperator(f"{self.package}.ops.op"))

        self.assertEqual(captured.files[self._image("alias.json")], LayerFile(b"[1, 2]\n", mode=0o644))
        self.assertEqual(captured.files[self._image("ops/data/real.json")], LayerFile(b"[1, 2]\n", mode=0o644))

    def test_splitNamespacePackageFails(self) -> None:
        # No __init__.py: a namespace package, present in two directories on sys.path.
        self._write(f"{self.package}/op.py", _OPERATOR_SOURCE.encode())
        otherRoot = self.root / "other"
        (otherRoot / self.package).mkdir(parents=True)
        (otherRoot / self.package / "helper.py").write_bytes(b"Y = 2\n")
        sys.path.insert(0, str(otherRoot))
        operatorClass = self._importOperator(f"{self.package}.op")
        self.assertEqual(len(sys.modules[self.package].__path__), 2)

        with self.assertRaises(SourceCaptureError) as raised:
            captureOperatorSource(operatorClass)
        self.assertIn("more than one directory", str(raised.exception))

    def test_namespacePackageInOneDirectoryIsCaptured(self) -> None:
        self._write(f"{self.package}/op.py", _OPERATOR_SOURCE.encode())

        captured = captureOperatorSource(self._importOperator(f"{self.package}.op"))

        self.assertEqual(list(captured.files), [self._image("op.py")])

    def test_dotfilesAndCachesAreExcluded(self) -> None:
        self._writeOperatorPackage()
        self._write(f"{self.package}/.env", b"TOKEN=x\n")
        self._write(f"{self.package}/.git/config", b"[core]\n")
        self._write(f"{self.package}/ops/.hidden/notes.txt", b"n\n")
        self._write(f"{self.package}/ops/__pycache__/op.cpython-312.pyc", b"\x00")
        self._write(f"{self.package}/ops/x.pyc", b"\x00")

        captured = captureOperatorSource(self._importOperator(f"{self.package}.ops.op"))

        self.assertEqual(
            list(captured.files),
            [self._image("__init__.py"), self._image("ops/__init__.py"), self._image("ops/op.py")],
        )

    def test_singleModuleWithoutPackage(self) -> None:
        moduleName = f"single_{self.package}"
        self._write(f"{moduleName}.py", _OPERATOR_SOURCE.encode())
        self._write("neighbour.py", b"Z = 3\n")

        captured = captureOperatorSource(self._importOperator(moduleName))

        self.assertEqual(captured.files, {f"/app/src/{moduleName}.py": LayerFile(_OPERATOR_SOURCE.encode(), mode=0o644)})

    def test_fileListIsPrinted(self) -> None:
        self._writeOperatorPackage()
        captured = captureOperatorSource(self._importOperator(f"{self.package}.ops.op"))
        stream = io.StringIO()

        printFileList(captured, stream=stream)

        self.assertEqual(
            stream.getvalue(),
            f"Code layer for {self.package}.ops.op:FixtureOperator (3 files):\n"
            f"{self._image('__init__.py')}\n"
            f"{self._image('ops/__init__.py')}\n"
            f"{self._image('ops/op.py')}\n",
        )

    def test_classFromMainIsRefused(self) -> None:
        mainOperator = operator_ports({"ingress": [], "egress": []})(
            type("MainOperator", (Operator,), {"__module__": "__main__"})
        )
        self.assertTrue(issubclass(mainOperator, Operator))

        with self.assertRaises(SourceCaptureError) as raised:
            captureOperatorSource(mainOperator)
        self.assertIn("__main__:MainOperator", str(raised.exception))

    def test_nestedClassIsRefused(self) -> None:
        self._writeOperatorPackage()
        self._write(
            f"{self.package}/nested.py",
            b"from lumecode.actgraph.runtime.v1.operator.operator import Operator, operator_ports\n"
            b"\n"
            b"\n"
            b"class Outer:\n"
            b"    @operator_ports({'ingress': [], 'egress': []})\n"
            b"    class FixtureOperator(Operator):\n"
            b"        pass\n"
            b"\n"
            b"\n"
            b"FixtureOperator = Outer.FixtureOperator\n",
        )
        operatorClass = self._importOperator(f"{self.package}.nested")
        self.assertEqual(operatorClass.__qualname__, "Outer.FixtureOperator")

        with self.assertRaises(SourceCaptureError) as raised:
            captureOperatorSource(operatorClass)
        self.assertIn("nested", str(raised.exception))


if __name__ == "__main__":
    unittest.main()
