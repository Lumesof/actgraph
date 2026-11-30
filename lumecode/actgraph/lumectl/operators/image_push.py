"""`operators push` of an OCI image layout through LORe's own blob uploader (`LUMECTL_DESIGN.md`, **Images**).

Checked locally before any request: one manifest in `index.json` (`10`), its
bytes hashing to the index's digest, and a file present for every blob it
names (`11`). Nothing else is checked up front: a blob's digest and size are
checked as `LoreBlobUploader` uploads it, so such a failure can come after
earlier blobs went up. The manifest is published last, so a failed push
changes no tag and makes no version. Each blob goes up through
`LoreBlobUploader`, called as it is and skipped when LORe holds it, then the
manifest's exact bytes are `PUT`, with the gate's user token as `_token`
Basic and lumectl's `User-Agent`. Every request the uploader's client sends
must be bound for `<LORe origin>/v2/`; any other (an upload `Location`
elsewhere) is refused before it is sent (`_requireLoreV2`). Failures are
mapped in `_mappedError`; no message carries the token.
"""
from __future__ import annotations

import asyncio
from dataclasses import dataclass
import hashlib
import json
from pathlib import Path
import re
from typing import Any

import httpx

from lumecode.base.python.net.target_parser import NetTarget
from lumecode.actgraph.lumectl.auth.user_token_source import UserTokenSource, signInCommand
from lumecode.actgraph.lumectl.core.errors import ErrorType, LumeCliError, makeError
from lumecode.actgraph.lumectl.lore.client import LORE_TIMEOUT_SECONDS, LoreClient
from lumecode.actgraph.lumectl.services.commands import printable
from lumecode.lumesof.lore.v1.client.blob_uploader import (
    STAGE_APPEND_CHUNK,
    STAGE_FINALIZE,
    STAGE_PUBLISH_MANIFEST,
    STAGE_SESSION_STATE,
    LoreBlobUploader,
    LoreBlobUploadError,
    basicAuthorizationHeader,
    repositoryPath,
)

_DIGEST = re.compile(r"sha256:[a-f0-9]{64}")

# The stages whose `404` means the upload session, or a blob the manifest names,
# is gone: `### Operators`' gone-upload row, `12`, not the `15` of a missing
# registry or operator (`async_uploadBlob`'s `POST` is the only other stage
# that can answer `404`; a probe's `404` is the uploader's "absent").
_GONE_UPLOAD_STAGES = frozenset({STAGE_APPEND_CHUNK, STAGE_SESSION_STATE, STAGE_FINALIZE, STAGE_PUBLISH_MANIFEST})


class _OffOriginRequest(Exception):
    """A request the uploader was about to send somewhere other than `<LORe origin>/v2/`; never sent."""

    def __init__(self, where: str) -> None:
        super().__init__(where)
        self.where = where


@dataclass(frozen=True)
class ImagePushResult:
    digest: str
    size: int  # the manifest's and every blob's bytes: the version's size in `describe`
    blobsUploaded: int
    blobCount: int


def pushImage(
    *, lore: LoreClient, source: UserTokenSource, layout: Path, registry: str, name: str, tag: str | None,
    details: dict[str, Any],
) -> ImagePushResult:
    manifestDigest, manifestBytes, blobs = _readLayout(layout, details)
    repository = repositoryPath(loreInstanceSlug=registry, operatorName=name)
    failure: Exception | None = None
    try:
        uploaded, digest = asyncio.run(
            _async_push(lore, source, repository, tag or manifestDigest, manifestBytes, blobs)
        )
    except (LoreBlobUploadError, _OffOriginRequest, httpx.HTTPError, OSError) as exc:
        failure = exc
    # Raised after the `except`, never in it: the error carries no `__context__`.
    if failure is not None:
        raise _mappedError(lore, source, f"operator {registry}/{name}", registry, failure, details)
    size = len(manifestBytes) + sum(path.stat().st_size for _digest, path in blobs)
    return ImagePushResult(digest=digest, size=size, blobsUploaded=uploaded, blobCount=len(blobs))


async def _async_push(
    lore: LoreClient, source: UserTokenSource, repository: str, reference: str, manifest: bytes,
    blobs: list[tuple[str, Path]],
) -> tuple[int, str]:
    """The blobs uploaded (not already held), and the published manifest's digest."""
    uds = NetTarget.parseTarget(lore.origin).getPath() if lore.origin.startswith("unix:") else None
    async with httpx.AsyncClient(
        base_url=lore.publicOrigin,
        transport=httpx.AsyncHTTPTransport(uds=uds) if uds else None,
        timeout=LORE_TIMEOUT_SECONDS,
        headers={"User-Agent": source.userAgent},
        # The uploader follows an upload `Location` wherever it points, with the
        # token; this hook runs on every request before it is sent.
        event_hooks={"request": [_requireLoreV2(lore.publicOrigin)]},
    ) as client:
        uploader = LoreBlobUploader(client, headers=basicAuthorizationHeader(source.getUserToken().token))
        uploaded = 0
        for digest, path in blobs:
            with path.open("rb") as blob:
                result = await uploader.async_uploadBlob(repository=repository, source=blob, expectedDigest=digest)
            if result.digest != digest:
                raise LoreBlobUploadError(stage="verify_blob", message=f"LORe stored {result.digest}, not {digest}")
            uploaded += 0 if result.alreadyPresent else 1
        published = await uploader.async_publishManifest(
            repository=repository, reference=reference, manifestBytes=manifest
        )
    return uploaded, published.digest


def _requireLoreV2(publicOrigin: str):
    """An httpx request hook refusing any request not bound for `<publicOrigin>/v2/`, before it is sent.

    The same rule `LoreClient` applies to a `Location` it follows: scheme, host
    and port equal LORe's public origin's, and the path under its `/v2/`.
    """
    expected = httpx.URL(publicOrigin)
    prefix = expected.raw_path.rstrip(b"/") + b"/v2/"

    async def check(request: httpx.Request) -> None:
        url = request.url
        sameOrigin = (url.scheme, url.host, url.port) == (expected.scheme, expected.host, expected.port)
        if not sameOrigin or not url.raw_path.startswith(prefix):
            where = f"{url.scheme}://{url.netloc.decode('ascii', 'replace')}{url.path}"
            raise _OffOriginRequest(where)

    return check


def _readLayout(layout: Path, details: dict[str, Any]) -> tuple[str, bytes, list[tuple[str, Path]]]:
    manifests = _jsonObject(_read(layout, "index.json", details), "index.json", layout, details).get("manifests")
    count = len(manifests) if isinstance(manifests, list) else 0
    if count != 1:
        raise makeError(
            ErrorType.validation,
            f"The index.json of {printable(str(layout))} names {count} manifests; lumectl pushes exactly one.",
            details={**details, "manifest_count": count},
        )
    digest = _blobDigest(manifests[0], layout, details)
    manifestBytes = _read(layout, f"blobs/sha256/{digest[7:]}", details)
    if (actual := f"sha256:{hashlib.sha256(manifestBytes).hexdigest()}") != digest:
        raise _layoutError(layout, f"its manifest hashes to {actual}, not {digest}", details)
    manifest = _jsonObject(manifestBytes, f"manifest {digest}", layout, details)
    layers = manifest.get("layers")
    blobs = []
    for descriptor in [manifest.get("config"), *(layers if isinstance(layers, list) else [None])]:
        blobDigest = _blobDigest(descriptor, layout, details)
        if not (path := layout / "blobs" / "sha256" / blobDigest[7:]).is_file():
            raise _layoutError(layout, f"it has no blob {blobDigest}", details)
        blobs.append((blobDigest, path))
    return digest, manifestBytes, blobs


def _blobDigest(descriptor: Any, layout: Path, details: dict[str, Any]) -> str:
    digest = descriptor.get("digest") if isinstance(descriptor, dict) else None
    if not isinstance(digest, str) or _DIGEST.fullmatch(digest) is None:
        raise _layoutError(layout, "its image manifest names a blob without a sha256:<64 hex> digest", details)
    return digest


def _read(layout: Path, relative: str, details: dict[str, Any]) -> bytes:
    data: bytes | None = None
    try:
        data = (layout / relative).read_bytes()
    except OSError:
        pass
    if data is None:
        raise _layoutError(layout, f"cannot read {relative}", details)
    return data


def _jsonObject(raw: bytes, what: str, layout: Path, details: dict[str, Any]) -> dict[str, Any]:
    value: Any = None
    try:
        value = json.loads(raw)
    except (ValueError, RecursionError):
        pass
    if not isinstance(value, dict):
        raise _layoutError(layout, f"its {what} is not a JSON object", details)
    return value


def _layoutError(layout: Path, what: str, details: dict[str, Any]) -> LumeCliError:
    message = f"Cannot push the image layout {printable(str(layout))}: {what}."
    return makeError(ErrorType.config, message, details=dict(details))


def _mappedError(
    lore: LoreClient, source: UserTokenSource, subject: str, registry: str, failure: Exception, details: dict[str, Any]
) -> LumeCliError:
    """The uploader's failure as `### Operators`' `/v2` table maps its status; LORe's message through `printable`."""
    if isinstance(failure, OSError):
        reason = failure.strerror or type(failure).__name__
        message = f"Cannot read a blob to push it to {subject}: {reason}."
        return makeError(ErrorType.config, message, details=dict(details))
    if isinstance(failure, _OffOriginRequest):
        message = (
            f"LORe at {lore.origin} sent the upload to {subject} to {printable(failure.where)}, not to its own origin "
            f"{lore.publicOrigin}/v2/; lumectl sends the user token only there, and sent nothing."
        )
        return makeError(ErrorType.dependency, message, details=dict(details))
    status = getattr(failure, "statusCode", None)
    text = printable(getattr(failure, "message", None) or f"{type(failure).__name__}: {failure}")
    details = {**details, "status": status}
    where = f"LORe at {lore.origin}"
    if status == 401:
        signIn = signInCommand(source.session())
        message = f"{where} refused the user token for {subject} ({text}). Run {signIn} again."
        return makeError(ErrorType.precondition, message, details=details)
    if status == 404 and getattr(failure, "stage", None) in _GONE_UPLOAD_STAGES:
        message = (
            f"{where} answered 404 for {subject} ({text}): the upload session or a descriptor is gone; "
            "run the push again."
        )
        return makeError(ErrorType.dependency, message, details=details)
    if status in (403, 404):
        return makeError(ErrorType.precondition, f"{where} refused the image for {subject}: {text}.", details=details)
    if status in (412, 503):
        # `LoreClient.explainingStatus`: the read's own `15` is raised as is.
        registryStatus, readError = lore.explainingStatus(registry)
        if readError is not None:
            details["registry_read_error"] = readError
        elif registryStatus != "active":
            return makeError(
                ErrorType.precondition,
                f"Registry {registry} is {registryStatus}, not active, so {where} refused the image for {subject}: "
                f"{text}.",
                details={**details, "registry_status": registryStatus},
            )
    return makeError(ErrorType.dependency, f"{where} could not take the image for {subject}: {text}.", details=details)
