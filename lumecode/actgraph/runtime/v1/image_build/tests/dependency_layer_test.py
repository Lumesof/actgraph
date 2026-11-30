"""Tests for the uv dependency layer (lumesof/OPERATOR_IMAGE_BUILD_DESIGN.md sections 2 and 4.1, tests 1 and 5).

Every test resolves against a local folder of small wheels written here, with
no package index, so no network is used.
"""

from __future__ import annotations

import base64
import gzip
import hashlib
import io
import logging
import os
import socket
import tarfile
import tempfile
import unittest
import zipfile
from collections.abc import Mapping, Sequence
from pathlib import Path

from lumecode.actgraph.runtime.v1.image_build.dependency_layer import (
    DependencyLayerError,
    buildDependencyLayer,
)
from lumecode.actgraph.runtime.v1.image_build.oci_image_writer import Layer

logging.basicConfig(level=logging.INFO)

# A macOS platform name from `uv pip install --help`.
_MACOS_PLATFORM = "x86_64-apple-darwin"


def _recordHash(data: bytes) -> str:
    return base64.urlsafe_b64encode(hashlib.sha256(data).digest()).rstrip(b"=").decode()


def _writeWheel(
    directory: Path,
    name: str,
    version: str = "1.0",
    requires: Sequence[str] = (),
    extraFiles: Mapping[str, bytes] | None = None,
) -> None:
    """Write a pure-Python `py3-none-any` wheel holding `<name>/__init__.py` and `extraFiles`.

    `extraFiles` paths may use `{distInfo}` for the wheel's `.dist-info` directory.
    """
    distInfo = f"{name}-{version}.dist-info"
    metadata = f"Metadata-Version: 2.1\nName: {name}\nVersion: {version}\n"
    metadata += "".join(f"Requires-Dist: {requirement}\n" for requirement in requires)
    files = {
        f"{name}/__init__.py": f"NAME = {name!r}\n".encode(),
        f"{distInfo}/METADATA": metadata.encode(),
        f"{distInfo}/WHEEL": b"Wheel-Version: 1.0\nGenerator: test\nRoot-Is-Purelib: true\nTag: py3-none-any\n",
    }
    for path, data in (extraFiles or {}).items():
        files[path.format(distInfo=distInfo)] = data
    record = [f"{path},sha256={_recordHash(data)},{len(data)}" for path, data in files.items()]
    record.append(f"{distInfo}/RECORD,,")
    files[f"{distInfo}/RECORD"] = ("\n".join(record) + "\n").encode()
    with zipfile.ZipFile(directory / f"{name}-{version}-py3-none-any.whl", "w") as wheel:
        for path, data in files.items():
            wheel.writestr(path, data)


# A build backend inside the sdist, needing nothing from an index, so the sdist
# builds offline if source builds are allowed.
_BACKEND = '''\
import base64, hashlib, os, zipfile

NAME, VERSION = "sdistonly", "1.0"


def _hash(data):
    return base64.urlsafe_b64encode(hashlib.sha256(data).digest()).rstrip(b"=").decode()


def get_requires_for_build_wheel(config_settings=None):
    return []


def build_wheel(wheel_directory, config_settings=None, metadata_directory=None):
    distInfo = f"{NAME}-{VERSION}.dist-info"
    files = {
        f"{NAME}/__init__.py": b"BUILT = True\\n",
        f"{distInfo}/METADATA": f"Metadata-Version: 2.1\\nName: {NAME}\\nVersion: {VERSION}\\n".encode(),
        f"{distInfo}/WHEEL": b"Wheel-Version: 1.0\\nGenerator: test\\nRoot-Is-Purelib: true\\nTag: py3-none-any\\n",
    }
    record = [f"{p},sha256={_hash(d)},{len(d)}" for p, d in files.items()] + [f"{distInfo}/RECORD,,"]
    files[f"{distInfo}/RECORD"] = ("\\n".join(record) + "\\n").encode()
    name = f"{NAME}-{VERSION}-py3-none-any.whl"
    with zipfile.ZipFile(os.path.join(wheel_directory, name), "w") as wheel:
        for p, d in files.items():
            wheel.writestr(p, d)
    return name
'''


def _writeSdist(directory: Path) -> None:
    """Write `sdistonly-1.0.tar.gz`, an sdist with no wheel beside it."""
    root = "sdistonly-1.0"
    files = {
        f"{root}/pyproject.toml": (
            b'[build-system]\nrequires = []\nbuild-backend = "backend"\nbackend-path = ["."]\n\n'
            b'[project]\nname = "sdistonly"\nversion = "1.0"\n'
        ),
        f"{root}/PKG-INFO": b"Metadata-Version: 2.1\nName: sdistonly\nVersion: 1.0\n",
        f"{root}/backend.py": _BACKEND.encode(),
    }
    buffer = io.BytesIO()
    with tarfile.open(fileobj=buffer, mode="w") as tar:
        for path, data in files.items():
            info = tarfile.TarInfo(path)
            info.size = len(data)
            tar.addfile(info, io.BytesIO(data))
    (directory / "sdistonly-1.0.tar.gz").write_bytes(gzip.compress(buffer.getvalue()))


def _layerPaths(layer: Layer) -> list[str]:
    with tarfile.open(fileobj=io.BytesIO(gzip.decompress(layer.blob)), mode="r:") as tar:
        return [member.name for member in tar.getmembers()]


def _topLevelPackages(layer: Layer) -> set[str]:
    prefix = "app/site-packages/"
    return {
        path[len(prefix):].split("/")[0]
        for path in _layerPaths(layer)
        if path.startswith(prefix) and "/" in path[len(prefix):] and ".dist-info" not in path
    }


class DependencyLayerTest(unittest.TestCase):
    def setUp(self) -> None:
        tempDir = tempfile.TemporaryDirectory()
        self.addCleanup(tempDir.cleanup)
        self.root = Path(tempDir.name)
        self.links = Path(tempDir.name) / "links"
        self.links.mkdir()
        # Keep uv's cache inside the test's temporary directory.
        cacheDir = Path(tempDir.name) / "uv-cache"
        previous = os.environ.get("UV_CACHE_DIR")
        os.environ["UV_CACHE_DIR"] = str(cacheDir)
        self.addCleanup(self._restoreEnv, "UV_CACHE_DIR", previous)
        _writeWheel(self.links, "app", requires=['linuxdep; sys_platform == "linux"', 'macdep; sys_platform == "darwin"'])
        _writeWheel(self.links, "app2", requires=['olddep; python_version < "3.12"'])
        for name in ("linuxdep", "macdep", "olddep", "plain"):
            _writeWheel(self.links, name)
        _writeWheel(
            self.links,
            "scripty",
            extraFiles={
                "scripty/cli.py": b"def main():\n    return 0\n",
                "{distInfo}/entry_points.txt": b"[console_scripts]\nscripty = scripty.cli:main\n",
            },
        )
        _writeWheel(self.links, "shipspyc", extraFiles={"shipspyc/__pycache__/m.cpython-312.pyc": b"\x00\x00"})

    @staticmethod
    def _restoreEnv(name: str, value: str | None) -> None:
        if value is None:
            os.environ.pop(name, None)
        else:
            os.environ[name] = value

    def _build(self, extra: Sequence[str], *, requirementsFile: str | None = None, **kwargs) -> Layer:
        return buildDependencyLayer(requirementsFile, extra, findLinks=[str(self.links)], noIndex=True, **kwargs)

    def test_requirementsFileAndItsIncludeAreInstalledWithTheExtraRequirements(self) -> None:
        requirementsDir = self.root / "operator"
        requirementsDir.mkdir()
        (requirementsDir / "requirements.txt").write_text("-r other.txt\nplain\n")
        (requirementsDir / "other.txt").write_text("app2\n")

        layer = self._build(["scripty"], requirementsFile=str(requirementsDir / "requirements.txt"))

        self.assertEqual(_topLevelPackages(layer), {"app2", "plain", "scripty"})

    def test_relativePathsInRequirementsFileAreReadFromItsDirectory(self) -> None:
        requirementsDir = self.root / "operator"
        (requirementsDir / "vendor").mkdir(parents=True)
        _writeWheel(requirementsDir / "vendor", "localdep")
        (requirementsDir / "requirements.txt").write_text("./vendor/localdep-1.0-py3-none-any.whl\nplain\n")
        # The working directory has no `vendor/`; the relative `findLinks` is
        # read from it, as the caller meant.
        savedCwd = os.getcwd()
        os.chdir(self.root)
        self.addCleanup(os.chdir, savedCwd)

        layer = buildDependencyLayer(
            str(requirementsDir / "requirements.txt"), findLinks=["links"], noIndex=True
        )

        self.assertEqual(_topLevelPackages(layer), {"localdep", "plain"})

    def test_hashOnARequirementLineIsChecked(self) -> None:
        digest = hashlib.sha256((self.links / "plain-1.0-py3-none-any.whl").read_bytes()).hexdigest()
        requirementsFile = self.root / "requirements.txt"

        # `scripty` comes in unhashed, as the builder passes the SDK pin.
        requirementsFile.write_text(f"plain==1.0 --hash=sha256:{digest}\n")
        layer = self._build(["scripty"], requirementsFile=str(requirementsFile))
        self.assertEqual(_topLevelPackages(layer), {"plain", "scripty"})

        requirementsFile.write_text(f"plain==1.0 --hash=sha256:{'0' * 64}\n")
        with self.assertRaises(DependencyLayerError) as raised:
            self._build(["scripty"], requirementsFile=str(requirementsFile))
        logging.info(f"wrong hash: {raised.exception}")
        self.assertIn("plain", str(raised.exception))

    def test_noRequirementsFileInstallsOnlyTheExtraRequirements(self) -> None:
        self.assertEqual(_topLevelPackages(self._build(["scripty"])), {"scripty"})

    def test_markersFollowTheTargetNotTheHost(self) -> None:
        self.assertEqual(_topLevelPackages(self._build(["app"])), {"app", "linuxdep"})
        self.assertEqual(_topLevelPackages(self._build(["app"], pythonPlatform=_MACOS_PLATFORM)), {"app", "macdep"})
        self.assertEqual(_topLevelPackages(self._build(["app2"])), {"app2"})
        self.assertEqual(_topLevelPackages(self._build(["app2"], pythonVersion="3.11")), {"app2", "olddep"})

    def test_requirementWithNoWheelFailsAndNamesIt(self) -> None:
        _writeSdist(self.links)
        for requirement in ("sdistonly", "absentpkg"):
            with self.subTest(requirement):
                with self.assertRaises(DependencyLayerError) as raised:
                    self._build(["plain", requirement])
                logging.info(f"{requirement}: {raised.exception}")
                self.assertIn(requirement, str(raised.exception))

    def test_layerPathsAreUnderSitePackages(self) -> None:
        self.assertEqual(
            _layerPaths(self._build(["plain"])),
            [
                "app",
                "app/site-packages",
                "app/site-packages/plain",
                "app/site-packages/plain-1.0.dist-info",
                "app/site-packages/plain-1.0.dist-info/INSTALLER",
                "app/site-packages/plain-1.0.dist-info/METADATA",
                "app/site-packages/plain-1.0.dist-info/RECORD",
                "app/site-packages/plain-1.0.dist-info/REQUESTED",
                "app/site-packages/plain-1.0.dist-info/WHEEL",
                # uv writes this for a wheel from a local folder.
                "app/site-packages/plain-1.0.dist-info/uv_cache.json",
                "app/site-packages/plain/__init__.py",
            ],
        )

    def test_consoleScriptsAreNotShipped(self) -> None:
        paths = _layerPaths(self._build(["scripty"]))
        self.assertIn("app/site-packages/scripty/cli.py", paths)
        self.assertEqual([path for path in paths if path.startswith("app/site-packages/bin")], [])

    def test_wheelShippedPycIsNotInLayer(self) -> None:
        paths = _layerPaths(self._build(["shipspyc"]))
        self.assertIn("app/site-packages/shipspyc/__init__.py", paths)
        self.assertEqual([path for path in paths if path.endswith(".pyc") or "__pycache__" in path], [])

    def test_userBytecodeAndLinkModeSettingsDoNotBreakTheBuild(self) -> None:
        saved = {name: os.environ.get(name) for name in ("UV_COMPILE_BYTECODE", "UV_LINK_MODE")}
        os.environ["UV_COMPILE_BYTECODE"] = "1"
        os.environ["UV_LINK_MODE"] = "symlink"
        try:
            layer = self._build(["app", "plain"])
        finally:
            for name, value in saved.items():
                self._restoreEnv(name, value)
        with tarfile.open(fileobj=io.BytesIO(gzip.decompress(layer.blob)), mode="r:") as tar:
            members = tar.getmembers()
        self.assertTrue(all(member.isfile() or member.isdir() for member in members))
        self.assertIn("app/site-packages/plain/__init__.py", [member.name for member in members if member.isfile()])
        self.assertEqual([member.name for member in members if member.name.endswith(".pyc")], [])

    def test_logRedactsIndexCredentials(self) -> None:
        # A closed port on 127.0.0.1: uv's requests are refused at once, with no
        # DNS lookup.
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
            sock.bind(("127.0.0.1", 0))
            port = sock.getsockname()[1]
        indexUrl = f"https://idxuser:s3cr3t-index@127.0.0.1:{port}/simple"
        requirement = f"pkg @ https://requser:s3cr3t-req@127.0.0.1:{port}/p.whl"
        with self.assertLogs("lumecode.actgraph.runtime.v1.image_build.dependency_layer", level="INFO") as logs:
            try:
                buildDependencyLayer(None, [requirement], indexUrl=indexUrl)
            except DependencyLayerError:
                pass
        commandLines = [line for line in logs.output if "running " in line]
        self.assertEqual(len(commandLines), 1)
        for secret in ("s3cr3t-index", "s3cr3t-req", "idxuser", "requser"):
            self.assertNotIn(secret, commandLines[0])
        self.assertIn(f"https://***@127.0.0.1:{port}/simple", commandLines[0])
        self.assertIn(f"pkg @ https://***@127.0.0.1:{port}/p.whl", commandLines[0])

if __name__ == "__main__":
    unittest.main()
