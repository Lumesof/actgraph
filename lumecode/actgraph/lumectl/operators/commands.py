"""`lumectl operators` push, list, describe, pull, untag and delete-version.

`LUMECTL_DESIGN.md`, `### Operators`. Each command is a keyword-only function
taking an `OperatorsIo` (everything it touches outside the process) and
returning a `CommandResponse`; every failure is a `LumeCliError`.

Signed in first: every command passes the gate (`openService`) before it does
anything else. LORe accepts a signed-in user only, so the group's token source is
the user's (`userTokenSourceFactory`): a workload account or an access token file
is never used. Then, before any request to LORe, the names (`lore/names.py`):
the registry, the operator (given, or `push`'s default from the file name), and
a tag or digest. `pull` without `-o` then refuses a target that already exists
(`os.path.lexists`, so a dangling symlink counts), and with `-o` a directory,
before any request.

`pull` reads the manifest first (`LoreClient.fetchManifest`): an operator
file, or an OCI image. A file is written with its own bytes writer
(`_writeLayer`), not the shared text writer: a temporary file beside the
target, created `0600` with `O_EXCL`, the verified layer streamed into it and
fsynced. With `-o` it replaces the target (`os.replace`); without, it never
replaces: `io.link` (`os.link`) then the temporary file unlinked, so a target
that appeared during the download is `11` and is left untouched. The temporary
file is removed on every exit path. An image is written as an OCI image layout
directory, or with `--docker` loaded into Docker (`image_pull`).

Strings LORe controls pass through `printable` in the text `message`, with the
record's id beside every name; the JSON `data` keeps them raw.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
import logging
import os
from pathlib import Path
import secrets
import shlex
import sys
from typing import Any

from lumecode.actgraph.lumectl.auth.caller_token_source import CallerTokenSource
from lumecode.actgraph.lumectl.auth.user_token_source import UserTokenSource
from lumecode.actgraph.lumectl.core.environments import DEV_DOMAIN_ENV_VAR
from lumecode.actgraph.lumectl.core.errors import ErrorType, LumeCliError, makeError
from lumecode.actgraph.lumectl.core.types import CommandResponse
from lumecode.actgraph.lumectl.lore.client import (
    FileManifest,
    ImageManifest,
    LoreClient,
    LoreOperator,
    LoreOperatorDetail,
    LoreOperatorVersion,
    loreOriginFor,
)
from lumecode.actgraph.lumectl.lore.names import (
    defaultOperatorName,
    digestRef,
    operatorName,
    registryName,
    tagName,
)
from lumecode.actgraph.lumectl.operators.image_pull import (
    DockerRunner,
    isImageLayout,
    loadIntoDocker,
    pullImageLayout,
    replaceableByLayout,
    runDocker,
)
from lumecode.actgraph.lumectl.services.commands import ServiceIo, openService, printable, userTokenSourceFactory

__all__ = [
    "OperatorsIo",
    "describeData",
    "operatorData",
    "runDeleteVersion",
    "runDescribe",
    "runList",
    "runPull",
    "runPush",
    "runUntag",
]

_LOG = logging.getLogger(__name__)

# The pulled file is its owner's only, as `writeAtomically`'s is.
_PRIVATE_FILE_MODE = 0o600


def _defaultLoreClient(source: UserTokenSource) -> LoreClient:
    return LoreClient(origin=loreOriginFor(source.authUrl), tokenSource=source)


@dataclass(frozen=True)
class OperatorsIo(ServiceIo):
    """Everything an `operators` command touches outside its own process state.

    `ServiceIo`'s fields (its `workingDirectory` resolves a relative `<file>`
    and `-o`, and the default pull target; the token source the user's,
    `userTokenSourceFactory`), then the LORe client factory
    (given the gate's `UserTokenSource`), `link`, a file pull's final step
    without `-o`, and `runDocker`, which runs `docker load` for `pull
    --docker`. `fromProcess` is the real thing; tests pass a factory that
    points the client at an in-process server, a `link` that refuses, and a
    `runDocker` that reads the archive instead of loading it.
    """

    tokenSourceFactory: Callable[[Mapping[str, str], str], CallerTokenSource] = userTokenSourceFactory
    loreClientFactory: Callable[[UserTokenSource], LoreClient] = _defaultLoreClient
    link: Callable[[Path, Path], None] = os.link
    runDocker: DockerRunner = runDocker

    @classmethod
    def fromProcess(cls, *, userAgent: str, devDomain: str | None = None) -> OperatorsIo:
        """The process's own `OperatorsIo`.

        `devDomain` (the resolved `--dev-domain`) is folded into a copy of the
        environment as `$LUMESOF_DEV_DOMAIN`, so the token source reads that
        dev domain's active account, as `ConnectionsIo.fromProcess` does;
        `os.environ` itself is never changed.
        """
        environ: Mapping[str, str] = os.environ
        if devDomain is not None:
            environ = {**os.environ, DEV_DOMAIN_ENV_VAR: devDomain}
        return cls(
            environ=environ,
            userAgent=userAgent,
            stdin=sys.stdin,
            stderr=sys.stderr,
        )


# -- the commands ----------------------------------------------------------


def runPush(
    *, file: str, registry: str, name: str | None, tag: str | None, io: OperatorsIo
) -> CommandResponse:
    """Push `file` to `<registry>/operators/<name>`, tagged `tag` if given.

    A directory is an OCI image layout (`image_push.pushImage`), or `11` with
    nothing sent; anything else is a one-layer operator file. `name` defaults
    to the path's base name made a name (`defaultOperatorName`). The file is
    read before any request to LORe (`LoreClient.pushFile`): one that is
    missing or unreadable is `11`.
    """
    source, lore = openService(io, io.loreClientFactory)
    registryName(registry, forCreate=False)
    operator = defaultOperatorName(os.path.normpath(file)) if name is None else operatorName(name)
    if tag is not None:
        tagName(tag)
    details = _details(lore, registry, operator)
    path = _resolvePath(io.workingDirectory, file, details=details)
    if path.is_dir():
        return _pushImage(lore, source, path, registry, operator, tag, details)
    _LOG.info(f"Pushing {path} to operator {registry}/{operator}")
    pushed = lore.pushFile(registry, operator, path, tag=tag)
    tagged = f" as tag {tag}" if tag is not None else ", untagged"
    lines = [
        f"Pushed {printable(file)} ({pushed.size} bytes) to operator {registry}/{operator}{tagged}.",
        f"Digest: {pushed.digest}",
    ]
    if pushed.blobsUploaded == 0:
        lines.append("LORe already held its bytes; nothing was uploaded.")
    return CommandResponse(
        command="operators push",
        success=True,
        message="\n".join(lines),
        data={
            "registry": registry, "name": operator, "tag": tag, "digest": pushed.digest, "size": pushed.size,
            "kind": "file",
        },
    )


def _pushImage(
    lore: LoreClient, source: UserTokenSource, path: Path, registry: str, operator: str, tag: str | None,
    details: dict[str, Any],
) -> CommandResponse:
    # Imported here, as `core/cluster_api_client.py` imports httpx: the
    # uploader needs httpx, which only the `lumectl` binary's lock installs,
    # and every test that builds the parser would otherwise need it too.
    from lumecode.actgraph.lumectl.operators.image_push import pushImage

    if not isImageLayout(path):
        raise makeError(
            ErrorType.config,
            f"{printable(str(path))} is a directory but not an OCI image layout (no oci-layout and index.json).",
            details=dict(details),
        )
    _LOG.info(f"Pushing the image layout {path} to operator {registry}/{operator}")
    pushed = pushImage(
        lore=lore, source=source, layout=path, registry=registry, name=operator, tag=tag, details=details
    )
    uploaded = f"Uploaded {pushed.blobsUploaded} of {pushed.blobCount} blobs."
    if pushed.blobsUploaded == 0:
        uploaded = "LORe already held every blob; nothing was uploaded."
    tagged = f":{tag}" if tag is not None else ""
    pushedTo = f"Pushed image {printable(str(path))} to operator {registry}/{operator}{tagged}."
    data = {"registry": registry, "name": operator, "tag": tag, "digest": pushed.digest, "size": pushed.size}
    return CommandResponse(
        command="operators push",
        success=True,
        message="\n".join([pushedTo, f"Digest: {pushed.digest}", uploaded]),
        data={**data, "kind": "image"},
    )


def runList(*, registry: str, io: OperatorsIo) -> CommandResponse:
    lore = _openLore(io)
    registryName(registry, forCreate=False)
    operators = sorted(lore.listOperators(registry), key=lambda operator: (operator.name, operator.id))
    data = {"operators": [operatorData(operator) for operator in operators]}
    if not operators:
        message = f"No operators in registry {registry}."
    else:
        rows = [("NAME", "ID", "CREATED", "UPDATED")]
        rows.extend(
            (
                printable(operator.name),
                printable(operator.id),
                _timestamp(operator.createdAtUnix),
                _timestamp(operator.updatedAtUnix),
            )
            for operator in operators
        )
        count = len(operators)
        message = "\n".join(
            [f"{count} operator{'' if count == 1 else 's'} in registry {registry}:", *_table(rows)]
        )
    return CommandResponse(command="operators list", success=True, message=message, data=data)


def runDescribe(*, reference: str, io: OperatorsIo) -> CommandResponse:
    """`<registry>/<name>`: the operator and its live versions, newest first."""
    lore = _openLore(io)
    registry, name = _splitReference(reference)
    registryName(registry, forCreate=False)
    operatorName(name)
    detail = lore.getOperator(registry, name)
    data = describeData(detail)
    versions = data["versions"]
    lines = [
        f"Name: {printable(detail.name)}",
        f"ID: {printable(detail.id)}",
        f"Registry: {printable(detail.registry)}",
        f"Created: {_timestamp(detail.createdAtUnix, withUnix=True)}",
        f"Updated: {_timestamp(detail.updatedAtUnix, withUnix=True)}",
    ]
    if not versions:
        lines.append("Versions: none")
    else:
        lines.append(f"Versions: {len(versions)}")
        rows = [("DIGEST", "SIZE", "CREATED", "TAGS")]
        rows.extend(
            (
                printable(version["digest"]),
                str(version["size"]),
                _timestamp(version["created_at_unix"]),
                ", ".join(printable(tag) for tag in version["tags"]) or "none",
            )
            for version in versions
        )
        lines.extend(f"  {row}" for row in _table(rows))
    return CommandResponse(command="operators describe", success=True, message="\n".join(lines), data=data)


def runUntag(*, reference: str, tag: str, io: OperatorsIo) -> CommandResponse:
    """`<registry>/<name> --tag <tag>`: remove the tag; the version it named stays."""
    lore = _openLore(io)
    registry, name = _splitReference(reference)
    registryName(registry, forCreate=False)
    operatorName(name)
    tagName(tag)
    removed = lore.deleteOperatorTag(registry, name, tag)
    return CommandResponse(
        command="operators untag",
        success=True,
        message=f"Untagged {printable(removed)} from operator {registry}/{name}.",
        data={"registry": registry, "name": name, "tag": removed},
    )


def runDeleteVersion(*, reference: str, digest: str, io: OperatorsIo) -> CommandResponse:
    """`<registry>/<name> --digest <digest>`: delete one untagged, unreferenced version; the operator stays listed."""
    lore = _openLore(io)
    registry, name = _splitReference(reference)
    registryName(registry, forCreate=False)
    operatorName(name)
    digestRef(digest)
    removed = lore.deleteOperatorVersion(registry, name, digest)
    return CommandResponse(
        command="operators delete-version",
        success=True,
        message=f"Deleted version {printable(removed)} of operator {registry}/{name}.",
        data={"registry": registry, "name": name, "digest": removed},
    )


def runPull(*, reference: str, outputPath: str | None, docker: bool = False, io: OperatorsIo) -> CommandResponse:
    """`<registry>/<name>:<tag>` or `<registry>/<name>@<digest>` to `-o`, or to `<name>` in the working directory.

    The manifest decides what is written: an operator file as the file, an
    image as an OCI image layout directory, or with `docker` loaded into
    Docker and nothing written (`-o` and `docker` together are `10`).

    Before any request (`_refuseBeforeAnyRequest`): without `-o` an existing
    target is `11`; with `-o`, a directory (a symlink to one included) is
    `11` unless it is an image layout or empty, which only an image may
    replace. After the manifest, before any blob: a file is refused a
    directory target or a path ending in `/`; an image is refused a target
    that is not a layout or an empty directory, and `docker` is refused for a
    file. Every byte written is verified first (`LoreClient`).
    """
    lore = _openLore(io)
    registry, name, version = _splitPullReference(reference)
    details = _details(lore, registry, name)
    if docker and outputPath is not None:
        raise makeError(
            ErrorType.validation,
            "Pass -o or --docker, not both: --docker loads the image into Docker and writes no file.",
            details=dict(details),
        )
    target: Path | None = None
    # On the raw argument: `_resolvePath` drops a trailing separator, and the
    # pull would then write a file where the user named a directory.
    namesDirectory = outputPath is not None and outputPath.endswith(("/", os.sep))
    if not docker:
        target = _resolvePath(io.workingDirectory, name if outputPath is None else outputPath, details=details)
        details["path"] = str(target)
        _refuseBeforeAnyRequest(target, replace=outputPath is not None, details=details)
    manifest = lore.fetchManifest(registry, name, version)
    separator = "@" if version.startswith("sha256:") else ":"
    pulled = f"{registry}/{name}{separator}{version}"
    if isinstance(manifest, ImageManifest):
        return _pullImage(lore, registry, name, version, pulled, manifest, target, outputPath, io, details)
    if docker:
        raise makeError(
            ErrorType.validation,
            f"{registry}/{name}{separator}{version} is an operator file, not an image; --docker loads only images. "
            "Pull it without --docker.",
            details=dict(details),
        )
    assert target is not None
    if namesDirectory:
        raise _directoryRefused(target, "names a directory", details)
    if os.path.isdir(target):
        # An image layout or an empty directory, let through for an image.
        raise _directoryRefused(target, "is a directory", details)
    written = _writeLayer(lore, registry, name, manifest, target, replace=outputPath is not None, io=io, details=details)
    lines = [
        f"Pulled operator {pulled} ({written} bytes) to {printable(str(target))}.",
        f"Digest: {manifest.digest}",
    ]
    return CommandResponse(
        command="operators pull",
        success=True,
        message="\n".join(lines),
        data={"path": str(target), "digest": manifest.digest, "size": written, "kind": "file"},
    )


def _refuseBeforeAnyRequest(target: Path, *, replace: bool, details: dict[str, Any]) -> None:
    """What no manifest could make writable: `11` before LORe is asked anything."""
    if not replace:
        if not os.path.lexists(target):
            return
        if os.path.isdir(target) and not isImageLayout(target):
            raise _directoryRefused(target, "is a directory", details)
        raise _targetExists(target, details)
    if os.path.isdir(target) and not replaceableByLayout(target):
        # Following a symlink: one naming a directory is refused too, before
        # any request, rather than after the whole layer is downloaded.
        raise _directoryRefused(target, "is a directory", details)


def _pullImage(
    lore: LoreClient,
    registry: str,
    name: str,
    version: str,
    pulled: str,
    manifest: ImageManifest,
    target: Path | None,
    outputPath: str | None,
    io: OperatorsIo,
    details: dict[str, Any],
) -> CommandResponse:
    blobs = f"{len(manifest.blobs)} blob{'' if len(manifest.blobs) == 1 else 's'}"
    if target is None:
        result, imageName = loadIntoDocker(
            lore=lore, registry=registry, name=name, version=version, manifest=manifest, runner=io.runDocker,
            details=details,
        )
        lines = [
            f"Pulled image {pulled} ({result.size} bytes, {blobs}) into Docker as {imageName}.",
            f"Digest: {result.digest}",
        ]
        data = {"path": None, "image": imageName, "digest": result.digest, "size": result.size, "kind": "image"}
        return CommandResponse(command="operators pull", success=True, message="\n".join(lines), data=data)
    if outputPath is not None and os.path.lexists(target) and not replaceableByLayout(target):
        path = printable(str(target))
        raise makeError(
            ErrorType.config,
            f"{path} exists and is not an image layout; -o replaces only an image layout or an empty directory. "
            f"Pass -o with another path for image {pulled}.",
            details=dict(details),
        )
    result = pullImageLayout(
        lore=lore, registry=registry, name=name, version=version, manifest=manifest, target=target,
        replace=outputPath is not None, details=details,
    )
    lines = [
        f"Pulled image {pulled} ({result.size} bytes, {blobs}) to the image layout {printable(str(target))}.",
        f"Digest: {result.digest}",
    ]
    data = {"path": str(target), "digest": result.digest, "size": result.size, "kind": "image"}
    return CommandResponse(command="operators pull", success=True, message="\n".join(lines), data=data)


# -- rendering ---------------------------------------------------------------


def operatorData(operator: LoreOperator) -> dict[str, Any]:
    """`list`'s entry: snake_case keys, raw values."""
    return {
        "id": operator.id,
        "name": operator.name,
        "created_at_unix": operator.createdAtUnix,
        "updated_at_unix": operator.updatedAtUnix,
    }


def describeData(detail: LoreOperatorDetail) -> dict[str, Any]:
    """`describe`'s `data`: versions newest first (ties by digest), each version's tags sorted."""
    versions = sorted(detail.versions, key=lambda version: (-version.createdAtUnix, version.digest))
    return {
        "id": detail.id,
        "name": detail.name,
        "registry": detail.registry,
        "created_at_unix": detail.createdAtUnix,
        "updated_at_unix": detail.updatedAtUnix,
        "versions": [_versionData(version) for version in versions],
    }


def _versionData(version: LoreOperatorVersion) -> dict[str, Any]:
    return {
        "digest": version.digest,
        "size": version.size,
        "tags": sorted(version.tags),
        "created_at_unix": version.createdAtUnix,
    }


def _table(rows: list[tuple[str, ...]]) -> list[str]:
    widths = [max(len(row[column]) for row in rows) for column in range(len(rows[0]))]
    return ["  ".join(cell.ljust(width) for cell, width in zip(row, widths)).rstrip() for row in rows]


def _timestamp(unix: int, *, withUnix: bool = False) -> str:
    moment: datetime | None = None
    try:
        moment = datetime.fromtimestamp(unix, UTC)
    except (OverflowError, OSError, ValueError):
        pass
    if moment is None:
        return str(unix)
    text = moment.strftime("%Y-%m-%dT%H:%M:%SZ")
    return f"{text} ({unix})" if withUnix else text


# -- references and paths -------------------------------------------------------


def _splitReference(text: str) -> tuple[str, str]:
    """`<registry>/<rest>`, split on its one `/`; any other count is `10`."""
    parts = text.split("/")
    if len(parts) != 2:
        raise makeError(
            ErrorType.validation,
            f"The operator reference {printable(text)!r} is not <registry>/<name>: it must have exactly one '/'.",
            details={"reference": text},
        )
    return parts[0], parts[1]


def _splitPullReference(text: str) -> tuple[str, str, str]:
    """`(registry, name, tag or digest)` from `<registry>/<name>:<tag>` or `<registry>/<name>@<digest>`.

    Each part is checked (`10`); without `:<tag>` or `@<digest>` it is `10`:
    there is no implicit `latest`.
    """
    registry, rest = _splitReference(text)
    version: str | None = None
    isDigest = False
    if "@" in rest:
        name, _at, version = rest.partition("@")
        isDigest = True
    elif ":" in rest:
        name, _colon, version = rest.partition(":")
    else:
        name = rest
    registryName(registry, forCreate=False)
    operatorName(name)
    if version is None:
        raise makeError(
            ErrorType.validation,
            f"The operator reference {printable(text)!r} names no version: pass :<tag> or @<digest>; "
            f"`lumectl operators describe {registry}/{name}` lists them.",
            details={"reference": text},
        )
    if isDigest:
        digestRef(version)
    else:
        tagName(version)
    return registry, name, version


def _resolvePath(workingDirectory: Path | None, text: str, *, details: dict[str, Any]) -> Path:
    """`text` as a path: absolute as given, else against `workingDirectory` or the process's own.

    An absolute path reads no working directory; a process directory that no
    longer exists is `11`.
    """
    if os.path.isabs(text):
        return Path(text)
    if workingDirectory is not None:
        return workingDirectory / text
    directory: Path | None = None
    try:
        directory = Path.cwd()
    except FileNotFoundError:
        pass
    # Raised after the `except`, never in it: the error carries no `__context__`.
    if directory is None:
        raise makeError(
            ErrorType.config,
            f"The current directory no longer exists; pass an absolute path instead of {printable(text)}.",
            details=dict(details),
        )
    return directory / text


# -- the write -------------------------------------------------------------------


def _writeLayer(
    lore: LoreClient,
    registry: str,
    name: str,
    manifest: FileManifest,
    target: Path,
    *,
    replace: bool,
    io: OperatorsIo,
    details: dict[str, Any],
) -> int:
    """The verified layer at `target`; the bytes written. `LUMECTL_DESIGN.md`, `### Operators`, **The write**.

    A temporary file in `target`'s directory, created `0600` with `O_EXCL`,
    the layer streamed into it (`downloadLayer` verifies its size and digest)
    and fsynced. `replace` (`-o`): `os.replace`. Otherwise `io.link` then the
    temporary file unlinked: `FileExistsError` is `11`, "<path> exists"; any
    other `OSError` is `11`, the filesystem cannot write it without risking a
    replace. A write failure is `11`; a client error is raised unchanged. The
    temporary file is removed on every exit path, an interrupt included.
    """
    temporary = target.parent / f".{target.name}.{secrets.token_hex(8)}.tmp"
    created = False
    replaced = False
    try:
        written = 0
        reason: str | None = None
        try:
            descriptor = os.open(temporary, os.O_CREAT | os.O_EXCL | os.O_WRONLY, _PRIVATE_FILE_MODE)
            created = True
            with os.fdopen(descriptor, "wb") as sink:
                written = lore.downloadLayer(registry, name, manifest, sink)
                sink.flush()
                os.fsync(sink.fileno())
            if replace:
                os.replace(temporary, target)
                replaced = True
        except OSError as exc:
            reason = exc.strerror or type(exc).__name__
        # Raised after the `except`, never in it: the error carries no `__context__`.
        if reason is not None:
            raise makeError(
                ErrorType.config,
                f"Could not write {printable(str(target))}: {reason}.",
                details=dict(details),
            )
        if not replace:
            _linkInPlace(temporary, target, io=io, details=details)
        _LOG.info(f"Wrote {written} bytes of operator {registry}/{name} to {target}")
        return written
    finally:
        if created and not replaced:
            try:
                os.unlink(temporary)
            except OSError:
                pass


def _linkInPlace(temporary: Path, target: Path, *, io: OperatorsIo, details: dict[str, Any]) -> None:
    """`io.link(temporary, target)`, which never replaces; its refusals are `11`."""
    exists = False
    refused = False
    try:
        io.link(temporary, target)
    except FileExistsError:
        exists = True
    except OSError as exc:
        refused = True
        _LOG.info(f"link to {target} refused: {exc.strerror or type(exc).__name__}")
    if exists:
        raise _targetExists(target, details)
    if refused:
        path = printable(str(target))
        raise makeError(
            ErrorType.config,
            f"This filesystem cannot write {path} without risking a replace; pass -o {shlex.quote(path)} to "
            "write it.",
            details=dict(details),
        )


def _targetExists(target: Path, details: dict[str, Any]) -> LumeCliError:
    path = printable(str(target))
    return makeError(
        ErrorType.config,
        f"{path} exists; pass -o {shlex.quote(path)} to replace it.",
        details=dict(details),
    )


def _directoryRefused(target: Path, reason: str, details: dict[str, Any]) -> LumeCliError:
    """`11`, "<path> <reason>; pass -o <path>/<file>", the suggestion shell-quoted."""
    return makeError(
        ErrorType.config,
        f"{printable(str(target))} {reason}; pass -o {shlex.quote(printable(str(target / '<file>')))}.",
        details=dict(details),
    )


# -- the gate ----------------------------------------------------------------------


def _openLore(io: OperatorsIo) -> LoreClient:
    _source, lore = openService(io, io.loreClientFactory)
    _LOG.debug(f"Signed in for LORe at {lore.origin}")
    return lore


def _details(lore: LoreClient, registry: str, operator: str) -> dict[str, Any]:
    """An error's `details`: scalars only -- LORe's origin, the registry's and the operator's names."""
    return {"lore_origin": lore.origin, "registry": registry, "operator": operator}
