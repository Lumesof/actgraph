"""Write a linux/amd64 OCI image on a base image, without Docker.

The writer builds gzip-compressed layer tars, the image config and the image
manifest in memory. The same inputs give the same bytes, so the same image
digest, on the same machine setup (the same Python and zlib build), in any
build directory (lumesof/OPERATOR_IMAGE_BUILD_DESIGN.md section 2,
"Determinism").

Layers follow the Bazel image layers (`bazel/pkg/pkg_tool.py`): entries sorted
by path, uid and gid 0, uname and gname `root`, mtime 0, PAX format. The gzip
header has mtime 0 and no file name.
"""

from __future__ import annotations

import copy
import dataclasses
import gzip
import hashlib
import io
import json
import posixpath
import tarfile
from collections.abc import Mapping, Sequence
from typing import Any

MANIFEST_MEDIA_TYPE = "application/vnd.oci.image.manifest.v1+json"
CONFIG_MEDIA_TYPE = "application/vnd.oci.image.config.v1+json"
LAYER_MEDIA_TYPE = "application/vnd.oci.image.layer.v1.tar+gzip"

# The `created` time of every image this writer builds.
CREATED = "1970-01-01T00:00:00Z"

_MTIME = 0
_UID = 0
_GID = 0
_UNAME = "root"
_GNAME = "root"
_DIRECTORY_MODE = 0o755


def sha256Digest(data: bytes) -> str:
    """Return the OCI digest (`sha256:<hex>`) of `data`."""
    return f"sha256:{hashlib.sha256(data).hexdigest()}"


def canonicalJson(value: Any) -> bytes:
    """Return `value` as JSON with sorted keys and no spaces."""
    return json.dumps(value, sort_keys=True, separators=(",", ":")).encode()


@dataclasses.dataclass(frozen=True)
class LayerFile:
    """One regular file of a layer: its bytes and its permission bits."""

    data: bytes
    mode: int = 0o644


@dataclasses.dataclass(frozen=True)
class Layer:
    """A built layer.

    `blob` is the gzip-compressed tar, `digest` the sha256 of `blob`, and
    `diffId` the sha256 of the uncompressed tar.
    """

    blob: bytes
    digest: str
    diffId: str

    def descriptor(self) -> dict[str, Any]:
        """Return the layer's manifest descriptor."""
        return {"mediaType": LAYER_MEDIA_TYPE, "digest": self.digest, "size": len(self.blob)}


@dataclasses.dataclass(frozen=True)
class BaseImage:
    """A fetched base image: its parsed manifest and parsed config."""

    manifest: dict[str, Any]
    config: dict[str, Any]


@dataclasses.dataclass(frozen=True)
class BuiltImage:
    """An image ready to push.

    `baseLayers` are the base manifest's layer descriptors, unchanged. `layers`
    are the new layers, in order, above them.
    """

    baseLayers: tuple[dict[str, Any], ...]
    layers: tuple[Layer, ...]
    configBytes: bytes
    manifestBytes: bytes

    @property
    def configDigest(self) -> str:
        return sha256Digest(self.configBytes)

    @property
    def manifestDigest(self) -> str:
        return sha256Digest(self.manifestBytes)


def _normalizePath(path: str) -> str:
    """Return an in-image path without its leading slash; refuse `..` and empty paths."""
    normalized = posixpath.normpath(path).lstrip("/")
    if normalized in ("", ".") or ".." in path.split("/"):
        raise ValueError(f"invalid layer path: {path!r}")
    return normalized


def _tarInfo(name: str) -> tarfile.TarInfo:
    info = tarfile.TarInfo(name)
    info.mtime = _MTIME
    info.uid = _UID
    info.gid = _GID
    info.uname = _UNAME
    info.gname = _GNAME
    return info


def buildLayer(files: Mapping[str, LayerFile]) -> Layer:
    """Build one layer from in-image paths to file contents.

    Every parent directory of a file gets its own entry, written as
    `root:root` with mode 0755. That entry replaces the base image's directory
    of the same path, so callers must not place files under a base directory
    whose owner or mode matters. All entries are written sorted by path.
    """
    entries: dict[str, LayerFile | None] = {}
    for path, layerFile in files.items():
        name = _normalizePath(path)
        if name in entries:
            raise ValueError(f"duplicate layer path: {path!r}")
        entries[name] = layerFile
    for name in list(entries):
        parent = posixpath.dirname(name)
        while parent:
            if entries.get(parent) is not None:
                raise ValueError(f"layer path {parent!r} is both a file and a directory")
            entries[parent] = None
            parent = posixpath.dirname(parent)

    tarBuffer = io.BytesIO()
    with tarfile.open(fileobj=tarBuffer, mode="w", format=tarfile.PAX_FORMAT) as tar:
        for name in sorted(entries):
            layerFile = entries[name]
            if layerFile is None:
                info = _tarInfo(name)
                info.type = tarfile.DIRTYPE
                info.mode = _DIRECTORY_MODE
                tar.addfile(info)
                continue
            info = _tarInfo(name)
            info.size = len(layerFile.data)
            info.mode = layerFile.mode
            tar.addfile(info, io.BytesIO(layerFile.data))
    tarBytes = tarBuffer.getvalue()

    # GzipFile writes the file name into the header only when given one.
    gzipBuffer = io.BytesIO()
    with gzip.GzipFile(fileobj=gzipBuffer, mode="wb", mtime=_MTIME) as compressed:
        compressed.write(tarBytes)
    blob = gzipBuffer.getvalue()
    return Layer(blob=blob, digest=sha256Digest(blob), diffId=sha256Digest(tarBytes))


def _mergeEnv(baseEnv: Sequence[str], env: Mapping[str, str]) -> list[str]:
    """Return the base `KEY=VALUE` list with `env` applied.

    A key in `env` replaces the base value in place; new keys follow the base
    entries in the order given.
    """
    merged: list[str] = []
    seen: set[str] = set()
    for entry in baseEnv:
        key = entry.partition("=")[0]
        if key in env:
            merged.append(f"{key}={env[key]}")
            seen.add(key)
        else:
            merged.append(entry)
    for key, value in env.items():
        if key not in seen:
            merged.append(f"{key}={value}")
    return merged


def _buildConfig(
    base: BaseImage,
    layers: Sequence[Layer],
    *,
    entrypoint: Sequence[str],
    env: Mapping[str, str],
    user: str,
    workingDir: str,
    labels: Mapping[str, str],
) -> bytes:
    config = copy.deepcopy(base.config)
    if config.get("os") != "linux" or config.get("architecture") != "amd64":
        raise ValueError(
            f"base image is {config.get('os')}/{config.get('architecture')}, not linux/amd64"
        )
    config["created"] = CREATED
    rootfs = config.setdefault("rootfs", {"type": "layers", "diff_ids": []})
    rootfs["diff_ids"] = list(rootfs.get("diff_ids", [])) + [layer.diffId for layer in layers]

    runConfig = config.get("config") or {}
    runConfig["Entrypoint"] = list(entrypoint)
    runConfig["Cmd"] = None
    runConfig["Env"] = _mergeEnv(runConfig.get("Env") or [], env)
    runConfig["User"] = user
    runConfig["WorkingDir"] = workingDir
    runConfig["Labels"] = {**(runConfig.get("Labels") or {}), **labels}
    config["config"] = runConfig
    return canonicalJson(config)


def _buildManifest(base: BaseImage, layers: Sequence[Layer], configBytes: bytes) -> bytes:
    manifest = {
        "schemaVersion": 2,
        "mediaType": MANIFEST_MEDIA_TYPE,
        "config": {
            "mediaType": CONFIG_MEDIA_TYPE,
            "digest": sha256Digest(configBytes),
            "size": len(configBytes),
        },
        "layers": list(base.manifest.get("layers", [])) + [layer.descriptor() for layer in layers],
    }
    return canonicalJson(manifest)


def buildImage(
    base: BaseImage,
    layers: Sequence[Layer],
    *,
    entrypoint: Sequence[str],
    env: Mapping[str, str],
    user: str,
    workingDir: str,
    labels: Mapping[str, str],
) -> BuiltImage:
    """Build the config and manifest of `layers` on `base`.

    The config keeps the base config, appends the new layers' diff ids to
    `rootfs.diff_ids`, and sets the entrypoint, a null `Cmd`, the env (base
    env with `env` applied), the user, the working directory and the labels
    (base labels with `labels` applied). History is the base's. The manifest
    lists the base layer descriptors as the base manifest states them, then
    the new layers.
    """
    configBytes = _buildConfig(
        base,
        layers,
        entrypoint=entrypoint,
        env=env,
        user=user,
        workingDir=workingDir,
        labels=labels,
    )
    manifestBytes = _buildManifest(base, layers, configBytes)
    return BuiltImage(
        baseLayers=tuple(base.manifest.get("layers", [])),
        layers=tuple(layers),
        configBytes=configBytes,
        manifestBytes=manifestBytes,
    )
