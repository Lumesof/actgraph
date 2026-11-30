"""Tests for `fetchBaseImage` and `fetchImageConfig` against the real `distribution` registry
(lumesof/OPERATOR_IMAGE_BUILD_DESIGN.md section 2: images are `linux/amd64`; section 4.5)."""

from __future__ import annotations

import json
import logging
import unittest

from lumecode.base.python.oci.registry_client import SyncRegistryClient
from lumecode.actgraph.runtime.v1.image_build.base_image import (
    BaseImageError,
    fetchBaseImage,
    fetchImageConfig,
    registryBaseUrl,
)
from lumecode.actgraph.runtime.v1.image_build.oci_image_writer import (
    MANIFEST_MEDIA_TYPE,
    canonicalJson,
    sha256Digest,
)
from lumecode.actgraph.runtime.v1.image_build.tests.registry_fixture import RegistryFixture, pushTestBase

logging.basicConfig(level=logging.INFO)

_OCI_INDEX_MEDIA_TYPE = "application/vnd.oci.image.index.v1+json"


class RegistryBaseUrlTest(unittest.TestCase):
    def test_loopbackIsHttpAndEverythingElseHttps(self) -> None:
        self.assertEqual(registryBaseUrl("127.0.0.1:5000"), "http://127.0.0.1:5000")
        self.assertEqual(registryBaseUrl("localhost"), "http://localhost")
        self.assertEqual(registryBaseUrl("[::1]:5000"), "http://[::1]:5000")
        self.assertEqual(registryBaseUrl("us-central1-docker.pkg.dev"), "https://us-central1-docker.pkg.dev")


class FetchBaseImageTest(unittest.TestCase):
    def setUp(self) -> None:
        self.registry = RegistryFixture()
        self.addCleanup(self.registry.stop)
        self.baseDigest = pushTestBase(self.registry.client())
        self.client = SyncRegistryClient(f"http://{self.registry.address}")
        self.addCleanup(self.client.close)
        self.amd64Bytes, _, _ = self.client.fetchManifest(repository="base", reference=self.baseDigest)
        amd64 = json.loads(self.amd64Bytes)
        config = json.loads(self.client.fetchBlob(repository="base", digest=amd64["config"]["digest"]))
        armConfig = canonicalJson({**config, "architecture": "arm64"})
        self.client.uploadBlob(repository="base", digest=sha256Digest(armConfig), source=armConfig)
        self.armBytes = canonicalJson(
            {**amd64, "config": {**amd64["config"], "digest": sha256Digest(armConfig), "size": len(armConfig)}}
        )
        self.armDigest = self.client.pushManifest(
            repository="base", reference="arm", manifestBytes=self.armBytes, mediaType=MANIFEST_MEDIA_TYPE
        )

    def _entry(self, digest: str, data: bytes, architecture: str) -> dict:
        return {
            "mediaType": MANIFEST_MEDIA_TYPE,
            "digest": digest,
            "size": len(data),
            "platform": {"os": "linux", "architecture": architecture},
        }

    def _pushIndex(self, tag: str, entries: list[dict]) -> str:
        index = canonicalJson({"schemaVersion": 2, "mediaType": _OCI_INDEX_MEDIA_TYPE, "manifests": entries})
        return self.client.pushManifest(
            repository="base", reference=tag, manifestBytes=index, mediaType=_OCI_INDEX_MEDIA_TYPE
        )

    def test_indexResolvesToLinuxAmd64(self) -> None:
        self._pushIndex(
            "multi",
            [
                self._entry(self.armDigest, self.armBytes, "arm64"),
                self._entry(self.baseDigest, self.amd64Bytes, "amd64"),
            ],
        )

        image, digest = fetchBaseImage(self.client, "base", "multi")

        self.assertEqual(digest, self.baseDigest)
        self.assertEqual(image.manifest, json.loads(self.amd64Bytes))
        self.assertEqual(image.config["architecture"], "amd64")

    def test_plainManifestIsReturnedAsIs(self) -> None:
        image, digest = fetchBaseImage(self.client, "base", "latest")

        self.assertEqual(digest, self.baseDigest)
        self.assertEqual(image.config["architecture"], "amd64")

    def test_indexWithoutLinuxAmd64Fails(self) -> None:
        self._pushIndex("arm-only", [self._entry(self.armDigest, self.armBytes, "arm64")])

        with self.assertRaises(BaseImageError) as raised:
            fetchBaseImage(self.client, "base", "arm-only")
        self.assertEqual(str(raised.exception), "the image index base:arm-only has no linux/amd64 manifest")


    def test_imageConfigOfAnIndexIsTheAmd64ConfigWithTheIndexDigest(self) -> None:
        indexDigest = self._pushIndex(
            "multi",
            [
                self._entry(self.armDigest, self.armBytes, "arm64"),
                self._entry(self.baseDigest, self.amd64Bytes, "amd64"),
            ],
        )

        config, digest = fetchImageConfig(self.client, "base", "multi")

        self.assertEqual(digest, indexDigest)
        self.assertNotEqual(digest, self.baseDigest)
        self.assertEqual(config["architecture"], "amd64")
        self.assertEqual(config["config"]["Labels"], {"base": "yes"})

    def test_imageConfigOfAPlainManifestHasItsDigest(self) -> None:
        config, digest = fetchImageConfig(self.client, "base", "latest")

        self.assertEqual(digest, self.baseDigest)
        self.assertEqual(config["architecture"], "amd64")

    def test_imageConfigOfAnIndexWithoutLinuxAmd64Fails(self) -> None:
        self._pushIndex("arm-only", [self._entry(self.armDigest, self.armBytes, "arm64")])

        with self.assertRaises(BaseImageError) as raised:
            fetchImageConfig(self.client, "base", "arm-only")
        self.assertEqual(str(raised.exception), "the image index base:arm-only has no linux/amd64 manifest")


if __name__ == "__main__":
    unittest.main()
