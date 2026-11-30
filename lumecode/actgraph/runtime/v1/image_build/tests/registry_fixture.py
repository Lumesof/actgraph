"""The `distribution` registry fixture for the image build tests.

The process itself is `RegistryProcess` in
`//lumecode/base/python/oci:registry_process`. This module adds a
`SyncRegistryClient` for it and the test base image.
"""

from __future__ import annotations

from lumecode.base.python.oci.registry_client import SyncRegistryClient
from lumecode.base.python.oci.testing.registry_process import RegistryProcess
from lumecode.actgraph.runtime.v1.image_build.oci_image_writer import (
    MANIFEST_MEDIA_TYPE,
    BaseImage,
    LayerFile,
    buildImage,
    buildLayer,
)


class RegistryFixture(RegistryProcess):
    """A started registry. Call `stop()` when done; it also closes every client `client()` made.

    `client()` sends no credentials, so it cannot use a registry started with
    `htpasswd`.
    """

    def __init__(self, *, htpasswd: str | None = None) -> None:
        # Set first: a start that fails calls `stop()` from the base constructor.
        self._clients: list[SyncRegistryClient] = []
        super().__init__(htpasswd=htpasswd)

    def client(self) -> SyncRegistryClient:
        """Return a client for this registry."""
        client = SyncRegistryClient(f"http://{self.address}")
        self._clients.append(client)
        return client

    def stop(self) -> None:
        for client in self._clients:
            client.close()
        self._clients.clear()
        super().stop()


def pushTestBase(client: SyncRegistryClient, repository: str = "base") -> str:
    """Push a one-layer linux/amd64 base image and return its manifest digest.

    It stands in for `lumesof-base`. Its manifest is built by the writer on an
    empty base, so it is an ordinary OCI image manifest.
    """
    layer = buildLayer(
        {
            "/etc/os-release": LayerFile(b"ID=test-base\n"),
            "/usr/bin/python3": LayerFile(b"#!/bin/sh\n", mode=0o755),
        }
    )
    emptyBase = BaseImage(
        manifest={"layers": []},
        config={
            "architecture": "amd64",
            "os": "linux",
            "config": {"Env": ["PATH=/usr/local/bin:/usr/bin:/bin", "LANG=C.UTF-8"], "Labels": {"base": "yes"}},
            "rootfs": {"type": "layers", "diff_ids": []},
            "history": [{"created_by": "test base"}],
        },
    )
    image = buildImage(
        emptyBase,
        [layer],
        entrypoint=["/bin/sh"],
        env={},
        user="root",
        workingDir="/",
        labels={},
    )
    for digest, data in [(layer.digest, layer.blob), (image.configDigest, image.configBytes)]:
        if not client.blobExists(repository=repository, digest=digest):
            client.uploadBlob(repository=repository, digest=digest, source=data)
    return client.pushManifest(
        repository=repository, reference="latest", manifestBytes=image.manifestBytes, mediaType=MANIFEST_MEDIA_TYPE
    )
