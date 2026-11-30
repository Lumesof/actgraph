"""`operators pull` of an OCI image: an image layout directory, or `--docker` (`LUMECTL_DESIGN.md`, **Images**).

The manifest is `LoreClient.fetchManifest`'s, already verified. Every blob,
the config then the layers, is downloaded through `LoreClient.downloadBlob`,
which checks its size and digest, into a temporary directory beside the
target: `oci-layout`, `index.json` naming the manifest, and the manifest's
exact bytes and every blob under `blobs/sha256/`, the layout `operators push`
reads. Directories are created `0700` and files `0600` with `O_EXCL`; each
file is fsynced.

The temporary directory becomes the target only once it is complete
(`placeLayout`). Without `-o`, by `os.rename`, which never replaces a file
or a directory holding anything: a target that appeared during the download
is `11` and left untouched (an empty directory is the one thing `rename`
does replace, and nothing is lost with it). With `-o`, a target that is an
image layout or an empty directory (`replaceableByLayout`) is moved aside,
the new one renamed in, and the old one removed; anything else at the target
is refused, before any request when it is already there.

`--docker` writes the same layout into a private temporary directory, packs
it as a tar and hands it to `docker load -q -i` (`_runDockerLoad`, through
the `DockerRunner` `OperatorsIo` carries), which loads
an OCI layout tar since Docker 25; the index names the image
`<LORe host>/<registry>/operators/<name>:<tag>` (`io.containerd.image.name`),
the name `docker pull` would give it. Pulled by digest, the tag is
`sha256-<hex>`. The temporary directory is removed on every exit path.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
import errno
import json
import logging
import os
from pathlib import Path
import secrets
import shlex
import shutil
import subprocess
import tarfile
import tempfile
from typing import Any
from urllib.parse import urlsplit

from lumecode.actgraph.lumectl.core.errors import ErrorType, LumeCliError, makeError
from lumecode.actgraph.lumectl.lore.client import BlobDescriptor, ImageManifest, LoreClient
from lumecode.actgraph.lumectl.services.commands import printable

__all__ = [
    "DOCKER_LOAD_TIMEOUT_SECONDS",
    "DockerRunner",
    "ImagePullResult",
    "dockerImageName",
    "isImageLayout",
    "loadIntoDocker",
    "placeLayout",
    "pullImageLayout",
    "replaceableByLayout",
    "runDocker",
]

_LOG = logging.getLogger(__name__)

_PRIVATE_FILE_MODE = 0o600
_PRIVATE_DIRECTORY_MODE = 0o700
_MANIFEST_MEDIA_TYPE = "application/vnd.oci.image.manifest.v1+json"
_INDEX_MEDIA_TYPE = "application/vnd.oci.image.index.v1+json"
_OCI_LAYOUT = b'{"imageLayoutVersion":"1.0.0"}'
# The name `docker load` gives an image from an OCI layout tar.
_CONTAINERD_NAME_ANNOTATION = "io.containerd.image.name"
_REF_NAME_ANNOTATION = "org.opencontainers.image.ref.name"

# A load of a large image is disk-bound; the timeout Docker image pulls get in tests.
DOCKER_LOAD_TIMEOUT_SECONDS = 600.0
# How much of `docker load`'s stderr a message carries.
_DOCKER_OUTPUT_LIMIT = 400

# `argv -> (exit status, stdout, stderr)`; raises `FileNotFoundError` when the
# program is missing and `subprocess.TimeoutExpired` past the timeout.
DockerRunner = Callable[[list[str]], tuple[int, str, str]]


@dataclass(frozen=True)
class ImagePullResult:
    digest: str
    # The manifest's and every blob's bytes, as `push` reports and `describe` lists.
    size: int
    blobCount: int


def isImageLayout(path: Path) -> bool:
    return (path / "oci-layout").is_file() and (path / "index.json").is_file()


def replaceableByLayout(path: Path) -> bool:
    """What `-o` may replace with an image layout: a directory, not a symlink, that is a layout or is empty."""
    if path.is_symlink() or not path.is_dir():
        return False
    if isImageLayout(path):
        return True
    try:
        return not any(path.iterdir())
    except OSError:
        return False


def dockerImageName(lore: LoreClient, registry: str, name: str, version: str) -> str:
    """`<LORe host>/<registry>/operators/<name>:<tag>`; for a digest the tag is `sha256-<hex>`."""
    host = urlsplit(lore.publicOrigin).netloc
    tag = version.replace(":", "-") if version.startswith("sha256:") else version
    return f"{host}/{registry}/operators/{name}:{tag}"


def pullImageLayout(
    *,
    lore: LoreClient,
    registry: str,
    name: str,
    version: str,
    manifest: ImageManifest,
    target: Path,
    replace: bool,
    details: dict[str, Any],
) -> ImagePullResult:
    """The verified image as a layout directory at `target`; see the module docstring for the placement."""
    temporary = target.parent / f".{target.name}.{secrets.token_hex(8)}.tmp"
    created = False
    try:
        failure: str | None = None
        try:
            os.mkdir(temporary, _PRIVATE_DIRECTORY_MODE)
            created = True
        except OSError as exc:
            failure = exc.strerror or type(exc).__name__
        if failure is not None:
            raise _writeError(target, failure, details)
        _writeLayout(lore, registry, name, version, manifest, temporary, target, details)
        placeLayout(temporary, target, replace=replace, details=details)
        created = False
    finally:
        if created:
            shutil.rmtree(temporary, ignore_errors=True)
    _LOG.info(f"Wrote image {registry}/{name} ({manifest.size} bytes) to {target}")
    return ImagePullResult(digest=manifest.digest, size=manifest.size, blobCount=len(manifest.blobs))


def loadIntoDocker(
    *,
    lore: LoreClient,
    registry: str,
    name: str,
    version: str,
    manifest: ImageManifest,
    runner: DockerRunner,
    details: dict[str, Any],
) -> tuple[ImagePullResult, str]:
    """The verified image loaded into the local Docker daemon; the result and the name it was loaded as."""
    imageName = dockerImageName(lore, registry, name, version)
    with tempfile.TemporaryDirectory(prefix="lumectl-pull-") as scratch:
        layout = Path(scratch) / "layout"
        os.mkdir(layout, _PRIVATE_DIRECTORY_MODE)
        _writeLayout(lore, registry, name, version, manifest, layout, layout, details, imageName=imageName)
        archive = Path(scratch) / "image.tar"
        failure: str | None = None
        try:
            _packLayout(layout, archive)
        except OSError as exc:
            failure = exc.strerror or type(exc).__name__
        if failure is not None:
            raise _writeError(archive, failure, details)
        _runDockerLoad(runner, archive, imageName, details)
    _LOG.info(f"Loaded image {registry}/{name} into Docker as {imageName}")
    return ImagePullResult(digest=manifest.digest, size=manifest.size, blobCount=len(manifest.blobs)), imageName


def runDocker(argv: list[str]) -> tuple[int, str, str]:
    """The real `DockerRunner`: `argv` from `PATH`, output captured, at most `DOCKER_LOAD_TIMEOUT_SECONDS`."""
    completed = subprocess.run(
        argv,
        stdin=subprocess.DEVNULL,
        capture_output=True,
        text=True,
        errors="replace",
        timeout=DOCKER_LOAD_TIMEOUT_SECONDS,
        check=False,
    )
    return completed.returncode, completed.stdout, completed.stderr


# -- the layout ------------------------------------------------------------------


def _writeLayout(
    lore: LoreClient,
    registry: str,
    name: str,
    version: str,
    manifest: ImageManifest,
    directory: Path,
    target: Path,
    details: dict[str, Any],
    *,
    imageName: str | None = None,
) -> None:
    """`oci-layout`, the manifest and every verified blob under `blobs/sha256/`, then `index.json`, in `directory`.

    A write failure names `target`, the path the user asked for, and is `11`;
    a download failure is `LoreClient`'s, raised unchanged.
    """
    blobs = directory / "blobs" / "sha256"
    failure: str | None = None
    try:
        os.mkdir(directory / "blobs", _PRIVATE_DIRECTORY_MODE)
        os.mkdir(blobs, _PRIVATE_DIRECTORY_MODE)
        _writeBytes(directory / "oci-layout", _OCI_LAYOUT)
        _writeBytes(blobs / manifest.digest.removeprefix("sha256:"), manifest.raw)
    except OSError as exc:
        failure = exc.strerror or type(exc).__name__
    if failure is not None:
        raise _writeError(target, failure, details)
    for position, blob in enumerate(manifest.blobs):
        path = blobs / blob.digest.removeprefix("sha256:")
        if path.exists():
            # A layer listed twice, or a layer that is also the config: written once.
            continue
        what = "the config" if position == 0 else f"layer {position - 1}"
        _downloadInto(lore, registry, name, blob, path, what, target, details)
    if imageName is None:
        imageName = dockerImageName(lore, registry, name, version)
    _, _, tag = imageName.rpartition(":")
    index = {
        "schemaVersion": 2,
        "mediaType": _INDEX_MEDIA_TYPE,
        "manifests": [
            {
                "mediaType": _MANIFEST_MEDIA_TYPE,
                "digest": manifest.digest,
                "size": len(manifest.raw),
                "annotations": {_CONTAINERD_NAME_ANNOTATION: imageName, _REF_NAME_ANNOTATION: tag},
            }
        ],
    }
    try:
        _writeBytes(directory / "index.json", json.dumps(index, indent=2).encode("utf-8") + b"\n")
    except OSError as exc:
        failure = exc.strerror or type(exc).__name__
    if failure is not None:
        raise _writeError(target, failure, details)


def _downloadInto(
    lore: LoreClient, registry: str, name: str, blob: BlobDescriptor, path: Path, what: str, target: Path, details: dict[str, Any]
) -> None:
    failure: str | None = None
    try:
        descriptor = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, _PRIVATE_FILE_MODE)
        with os.fdopen(descriptor, "wb") as sink:
            lore.downloadBlob(registry, name, blob, sink, what=what)
            sink.flush()
            os.fsync(sink.fileno())
    except OSError as exc:
        failure = exc.strerror or type(exc).__name__
    if failure is not None:
        raise _writeError(target, failure, details)


def _writeBytes(path: Path, data: bytes) -> None:
    descriptor = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, _PRIVATE_FILE_MODE)
    with os.fdopen(descriptor, "wb") as sink:
        sink.write(data)
        sink.flush()
        os.fsync(sink.fileno())


def placeLayout(temporary: Path, target: Path, *, replace: bool, details: dict[str, Any]) -> None:
    """`temporary` renamed to `target`; with `replace`, an image layout at `target` is replaced.

    Without `replace`, `os.rename` refuses a file or a directory holding
    anything (`11`, "<path> exists"). With it, an existing layout is renamed
    aside first and removed once the new one is in place; a rename failure
    puts it back.
    """
    aside: Path | None = None
    if replace and os.path.lexists(target):
        if not replaceableByLayout(target):
            # Checked before the download; this is what changed since.
            raise _notALayout(target, details)
        aside = target.parent / f".{target.name}.{secrets.token_hex(8)}.old"
    exists = False
    failure: str | None = None
    try:
        if aside is not None:
            os.rename(target, aside)
        os.rename(temporary, target)
    except (FileExistsError, IsADirectoryError, NotADirectoryError):
        exists = True
    except OSError as exc:
        # `ENOTEMPTY`: a directory holding something appeared at the target.
        exists = exc.errno in (errno.ENOTEMPTY, errno.EEXIST)
        failure = None if exists else exc.strerror or type(exc).__name__
    if exists or failure is not None:
        if aside is not None and not os.path.lexists(target):
            try:
                os.rename(aside, target)
            except OSError:
                _LOG.warning(f"Could not restore {target} from {aside}")
        if exists:
            path = printable(str(target))
            raise makeError(ErrorType.config, f"{path} exists; pass -o {shlex.quote(path)} to replace it.", details=dict(details))
        raise _writeError(target, failure or "", details)
    if aside is not None:
        shutil.rmtree(aside, ignore_errors=True)


def _packLayout(layout: Path, archive: Path) -> None:
    """`layout`'s files as an uncompressed tar, paths relative to it, every file's bytes as written."""
    descriptor = os.open(archive, os.O_CREAT | os.O_EXCL | os.O_WRONLY, _PRIVATE_FILE_MODE)
    with os.fdopen(descriptor, "wb") as sink, tarfile.open(fileobj=sink, mode="w", format=tarfile.PAX_FORMAT) as tar:
        for relative in ("oci-layout", "index.json", "blobs", "blobs/sha256"):
            tar.add(layout / relative, arcname=relative, recursive=False)
        for blob in sorted((layout / "blobs" / "sha256").iterdir()):
            tar.add(blob, arcname=f"blobs/sha256/{blob.name}", recursive=False)


def _runDockerLoad(runner: DockerRunner, archive: Path, imageName: str, details: dict[str, Any]) -> None:
    argv = ["docker", "load", "-q", "-i", str(archive)]
    status: int | None = None
    stdout = stderr = ""
    missing = False
    timedOut = False
    try:
        status, stdout, stderr = runner(argv)
    except FileNotFoundError:
        missing = True
    except subprocess.TimeoutExpired:
        timedOut = True
    if missing:
        raise makeError(
            ErrorType.config,
            "--docker needs the docker command, and it is not on PATH; pull without --docker to write an image "
            "layout directory.",
            details=dict(details),
        )
    if timedOut:
        raise makeError(
            ErrorType.dependency,
            f"docker load did not finish within {DOCKER_LOAD_TIMEOUT_SECONDS:g} seconds.",
            details=dict(details),
        )
    if status != 0:
        said = printable((stderr or stdout).strip()[:_DOCKER_OUTPUT_LIMIT]) or "no output"
        raise makeError(
            ErrorType.dependency,
            f"docker load exited {status} loading {imageName}: {said}",
            details={**details, "docker_exit_status": status},
        )
    _LOG.debug(f"docker load: {stdout.strip()}")


def _notALayout(target: Path, details: dict[str, Any]) -> LumeCliError:
    path = printable(str(target))
    return makeError(
        ErrorType.config,
        f"{path} exists and is not an image layout; -o replaces only an image layout. Pass -o with another path.",
        details=dict(details),
    )


def _writeError(target: Path, reason: str, details: dict[str, Any]) -> LumeCliError:
    return makeError(ErrorType.config, f"Could not write {printable(str(target))}: {reason}.", details=dict(details))
