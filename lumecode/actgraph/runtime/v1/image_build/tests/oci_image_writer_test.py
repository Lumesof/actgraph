"""Tests for the OCI image writer (lumesof/OPERATOR_IMAGE_BUILD_DESIGN.md sections 2 and 10)."""

from __future__ import annotations

import gzip
import io
import json
import logging
import os
import stat
import tarfile
import tempfile
import time
import unittest
from pathlib import Path

from lumecode.actgraph.runtime.v1.image_build.base_image import fetchBaseImage
from lumecode.actgraph.runtime.v1.image_build.oci_image_writer import (
    CONFIG_MEDIA_TYPE,
    LAYER_MEDIA_TYPE,
    MANIFEST_MEDIA_TYPE,
    BaseImage,
    BuiltImage,
    LayerFile,
    buildImage,
    buildLayer,
    sha256Digest,
)
from lumecode.actgraph.runtime.v1.image_build.operator_image_builder import _BaseSource, _pushImage
from lumecode.actgraph.runtime.v1.image_build.tests.registry_fixture import (
    RegistryFixture,
    pushTestBase,
)

logging.basicConfig(level=logging.INFO)

_SOURCE_FILES = {
    "pkg/__init__.py": (b"", 0o644),
    "pkg/operator.py": (b"class Op:\n    pass\n", 0o644),
    "pkg/data/table.json": (b'{"a": 1}\n', 0o644),
    "run.sh": (b"#!/bin/sh\nexec python3 -m pkg\n", 0o755),
}


def _baseImage() -> BaseImage:
    return BaseImage(
        manifest={
            "schemaVersion": 2,
            "mediaType": "application/vnd.docker.distribution.manifest.v2+json",
            "layers": [
                {
                    "mediaType": "application/vnd.docker.image.rootfs.diff.tar.gzip",
                    "digest": "sha256:" + "a" * 64,
                    "size": 10,
                }
            ],
        },
        config={
            "architecture": "amd64",
            "os": "linux",
            "config": {"Env": ["PATH=/usr/bin", "LANG=C.UTF-8"], "Labels": {"base": "1", "keep": "x"}},
            "rootfs": {"type": "layers", "diff_ids": ["sha256:" + "b" * 64]},
            "history": [{"created_by": "base"}],
        },
    )


def _buildFromDirectory(sourceRoot: Path, base: BaseImage) -> BuiltImage:
    """Read every file under `sourceRoot` and build one code layer on `base`."""
    files = {}
    for path in sorted(sourceRoot.rglob("*")):
        if path.is_file():
            relative = path.relative_to(sourceRoot).as_posix()
            files[f"/app/src/{relative}"] = LayerFile(
                path.read_bytes(), mode=stat.S_IMODE(path.stat().st_mode)
            )
    return buildImage(
        base,
        [buildLayer(files)],
        entrypoint=["/usr/bin/tini", "--", "python3", "-m", "runner", "pkg.operator:Op"],
        env={"PYTHONPATH": "/app/src:/app/site-packages"},
        user="appuser",
        workingDir="/home/appuser",
        labels={"lore.name": "op"},
    )


def _writeSources(root: Path, mtime: int) -> None:
    for relative, (data, mode) in _SOURCE_FILES.items():
        path = root / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data)
        path.chmod(mode)
        os.utime(path, (mtime, mtime))


def _tarMembers(layerBlob: bytes) -> list[tarfile.TarInfo]:
    with tarfile.open(fileobj=io.BytesIO(gzip.decompress(layerBlob)), mode="r:") as tar:
        return tar.getmembers()


class OciImageWriterTest(unittest.TestCase):
    def test_layerEntriesAreSortedWithParentsAndFixedOwnerAndTime(self) -> None:
        layer = buildLayer(
            {
                "/app/src/b.py": LayerFile(b"b"),
                "/app/src/a/x.py": LayerFile(b"x", mode=0o755),
                "/app/site-packages/m.py": LayerFile(b"m"),
            }
        )
        members = _tarMembers(layer.blob)
        self.assertEqual(
            [member.name for member in members],
            [
                "app",
                "app/site-packages",
                "app/site-packages/m.py",
                "app/src",
                "app/src/a",
                "app/src/a/x.py",
                "app/src/b.py",
            ],
        )
        for member in members:
            self.assertEqual((member.uid, member.gid, member.uname, member.gname), (0, 0, "root", "root"))
            self.assertEqual(member.mtime, 0)
        byName = {member.name: member for member in members}
        self.assertTrue(byName["app/src/a"].isdir())
        self.assertEqual(byName["app/src/a"].mode, 0o755)
        self.assertEqual(byName["app/src/a/x.py"].mode, 0o755)
        self.assertEqual(byName["app/src/b.py"].mode, 0o644)

    def test_layerDigestsAreOfCompressedAndUncompressedBytes(self) -> None:
        layer = buildLayer({"/f": LayerFile(b"data")})
        self.assertEqual(layer.digest, sha256Digest(layer.blob))
        self.assertEqual(layer.diffId, sha256Digest(gzip.decompress(layer.blob)))
        # gzip header: mtime 0 (bytes 4-7) and no file name flag (bit 3 of byte 3).
        self.assertEqual(layer.blob[4:8], b"\x00\x00\x00\x00")
        self.assertEqual(layer.blob[3] & 0x08, 0)

    def test_layerRefusesPathsOutsideTheRoot(self) -> None:
        with self.assertRaises(ValueError):
            buildLayer({"/../etc/passwd": LayerFile(b"x")})

    def test_layerRefusesAPathThatIsBothFileAndDirectory(self) -> None:
        with self.assertRaises(ValueError):
            buildLayer({"/a": LayerFile(b"x"), "/a/b": LayerFile(b"y")})

    def test_layerRefusesDuplicatePath(self) -> None:
        # "/a/b" and "a/b" name the same in-image path.
        with self.assertRaises(ValueError):
            buildLayer({"/a/b": LayerFile(b"x"), "a/b": LayerFile(b"y")})

    def test_configAppendsDiffIdsAndAppliesRunSettings(self) -> None:
        first = buildLayer({"/one": LayerFile(b"1")})
        second = buildLayer({"/two": LayerFile(b"2")})
        image = buildImage(
            _baseImage(),
            [first, second],
            entrypoint=["/usr/bin/tini", "--", "python3"],
            env={"LANG": "en_US.UTF-8", "PYTHONPATH": "/app/src"},
            user="appuser",
            workingDir="/home/appuser",
            labels={"base": "2", "new": "y"},
        )
        config = json.loads(image.configBytes)
        self.assertEqual(
            config["rootfs"]["diff_ids"], ["sha256:" + "b" * 64, first.diffId, second.diffId]
        )
        self.assertEqual(config["created"], "1970-01-01T00:00:00Z")
        self.assertEqual(config["history"], [{"created_by": "base"}])
        run = config["config"]
        self.assertEqual(run["Entrypoint"], ["/usr/bin/tini", "--", "python3"])
        self.assertIsNone(run["Cmd"])
        self.assertEqual(run["Env"], ["PATH=/usr/bin", "LANG=en_US.UTF-8", "PYTHONPATH=/app/src"])
        self.assertEqual(run["User"], "appuser")
        self.assertEqual(run["WorkingDir"], "/home/appuser")
        self.assertEqual(run["Labels"], {"base": "2", "keep": "x", "new": "y"})
        self.assertEqual(image.configBytes, json.dumps(config, sort_keys=True, separators=(",", ":")).encode())

    def test_configRefusesANonAmd64Base(self) -> None:
        base = _baseImage()
        base.config["architecture"] = "arm64"
        with self.assertRaises(ValueError):
            buildImage(base, [], entrypoint=[], env={}, user="u", workingDir="/", labels={})

    def test_manifestListsConfigThenBaseThenNewLayers(self) -> None:
        layer = buildLayer({"/one": LayerFile(b"1")})
        image = buildImage(
            _baseImage(), [layer], entrypoint=["x"], env={}, user="u", workingDir="/", labels={}
        )
        manifest = json.loads(image.manifestBytes)
        self.assertEqual(manifest["schemaVersion"], 2)
        self.assertEqual(manifest["mediaType"], MANIFEST_MEDIA_TYPE)
        self.assertEqual(
            manifest["config"],
            {"mediaType": CONFIG_MEDIA_TYPE, "digest": sha256Digest(image.configBytes), "size": len(image.configBytes)},
        )
        self.assertEqual(
            manifest["layers"],
            [
                _baseImage().manifest["layers"][0],
                {"mediaType": LAYER_MEDIA_TYPE, "digest": layer.digest, "size": len(layer.blob)},
            ],
        )
        self.assertEqual(image.manifestDigest, sha256Digest(image.manifestBytes))


class OciImageWriterRegistryTest(unittest.TestCase):
    def setUp(self) -> None:
        self.registry = RegistryFixture()
        self.addCleanup(self.registry.stop)
        self.client = self.registry.client()
        baseDigest = pushTestBase(self.client)
        self.base, _ = fetchBaseImage(self.client, "base", baseDigest)

    def _push(self, image: BuiltImage) -> str:
        """Push `image` to `app` the way a build does, and return its pull address."""
        base = _BaseSource(image=self.base, client=self.client, repository="base")
        digest = _pushImage(self.client, repository="app", image=image, tag=None, base=base)
        return f"{self.registry.address}/app@{digest}"

    def test_sameInputsInSeparateDirectoriesGiveSameDigest(self) -> None:
        with tempfile.TemporaryDirectory(prefix="first-") as firstDir:
            firstRoot = Path(firstDir) / "operator"
            _writeSources(firstRoot, mtime=1_000_000_000)
            first = _buildFromDirectory(firstRoot, self.base)
            firstPushed = self._push(first)

        # A build that read the wall clock would differ after this pause.
        time.sleep(1.1)

        with tempfile.TemporaryDirectory(prefix="second-") as secondDir:
            secondRoot = Path(secondDir) / "nested" / "other"
            _writeSources(secondRoot, mtime=1_700_000_000)
            second = _buildFromDirectory(secondRoot, self.base)
            secondPushed = self._push(second)

        self.assertEqual(first.manifestDigest, second.manifestDigest)
        self.assertEqual(firstPushed, f"{self.registry.address}/app@{first.manifestDigest}")
        self.assertEqual(firstPushed, secondPushed)
        _, _, registryDigest = self.client.fetchManifest(repository="app", reference=first.manifestDigest)
        self.assertEqual(registryDigest, first.manifestDigest)


if __name__ == "__main__":
    unittest.main()
