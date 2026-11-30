"""Fetch the `linux/amd64` manifest and config of an image through `SyncRegistryClient`.

An image index resolves to its `linux/amd64` manifest
(lumesof/OPERATOR_IMAGE_BUILD_DESIGN.md section 2). The shared client returns
manifests as served, so the resolution is here. `fetchBaseImage` reads the base
of a build; `fetchImageConfig` reads the config of a published operator image
(section 4.5).
"""

from __future__ import annotations

import json
import urllib.parse
from typing import TYPE_CHECKING

from lumecode.actgraph.runtime.v1.image_build.oci_image_writer import BaseImage

if TYPE_CHECKING:
    # httpx, which the client imports, is imported only when an image is built.
    from lumecode.base.python.oci.registry_client import SyncRegistryClient

_INDEX_MEDIA_TYPES = (
    "application/vnd.oci.image.index.v1+json",
    "application/vnd.docker.distribution.manifest.list.v2+json",
)


class BaseImageError(Exception):
    """An image index has no `linux/amd64` manifest."""


def registryBaseUrl(registry: str) -> str:
    """Return the base URL of `registry` (`host[:port]`): `http` on `127.0.0.1`, `localhost` or `[::1]`, else `https`."""
    host = urllib.parse.urlsplit(f"//{registry}").hostname
    scheme = "http" if host in ("127.0.0.1", "localhost", "::1") else "https"
    return f"{scheme}://{registry}"


def _fetchAmd64Manifest(client: SyncRegistryClient, repository: str, reference: str) -> tuple[dict, str, str]:
    """Return the `linux/amd64` manifest at `reference`, its digest, and the digest `reference` names.

    The two digests differ only when `reference` names an image index.
    """
    manifestBytes, mediaType, topDigest = client.fetchManifest(repository=repository, reference=reference)
    digest = topDigest
    if mediaType in _INDEX_MEDIA_TYPES:
        for entry in json.loads(manifestBytes).get("manifests", []):
            platform = entry.get("platform", {})
            if platform.get("os") == "linux" and platform.get("architecture") == "amd64":
                manifestBytes, _, digest = client.fetchManifest(repository=repository, reference=entry["digest"])
                break
        else:
            raise BaseImageError(f"the image index {repository}:{reference} has no linux/amd64 manifest")
    return json.loads(manifestBytes), digest, topDigest


def fetchBaseImage(client: SyncRegistryClient, repository: str, reference: str) -> tuple[BaseImage, str]:
    """Return the `linux/amd64` image at `reference` in `repository`, parsed, and its manifest digest.

    An image index resolves to its `linux/amd64` manifest; an index without one
    raises `BaseImageError`.
    """
    manifest, digest, _ = _fetchAmd64Manifest(client, repository, reference)
    config = json.loads(client.fetchBlob(repository=repository, digest=manifest["config"]["digest"]))
    return BaseImage(manifest=manifest, config=config), digest


def fetchImageConfig(client: SyncRegistryClient, repository: str, reference: str) -> tuple[dict, str]:
    """Return the `linux/amd64` config at `reference` in `repository`, and the digest `reference` names.

    For an image index the digest is the index's, not its `linux/amd64`
    manifest's; an index without that manifest raises `BaseImageError`.
    """
    manifest, _, topDigest = _fetchAmd64Manifest(client, repository, reference)
    config = json.loads(client.fetchBlob(repository=repository, digest=manifest["config"]["digest"]))
    return config, topDigest
