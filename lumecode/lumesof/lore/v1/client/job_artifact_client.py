"""Pushes and fetches LORe job artifacts over `/v2` (LORE_API_DESIGN.md "Job Artifacts").

A job is a signed protobuf file published as an OCI 1.1 artifact: an image manifest
whose `artifactType` names the job format, whose config is the empty descriptor, and
whose single layer is the job file byte for byte. The shape's values come from
`core/job_artifacts.py`; they are the same values LORe enforces on publish, most of
them fixed by OCI. LORe keeps its own literals for the manifest media type and schema
version, deliberately, since those checks apply to every repository kind.

Push refuses a job over the 16 MiB cap before uploading anything, then reuses
`blob_uploader`'s upload conversation for both blobs; its `HEAD` probe skips a blob
the registry already holds, so pushing the same job twice uploads nothing the second
time. Fetch follows LORe's `307` to storage for the manifest and checks the bytes
against the `Docker-Content-Digest` LORe set on that redirect (and against the
requested digest, for a digest reference), so storage cannot substitute another
manifest for a tag. It refuses anything that is not a job artifact before touching
its layer, and returns the layer bytes only after their sha256 matches the layer
digest. Both reads are capped and stop as soon as a body passes its cap.

Push is a Lumesof-clients-only path (LORE_API_DESIGN.md "Client Support"); this
module is that client. Credentials are the caller's: `auth` is the headers its
deployment's authentication requires, as with `blob_uploader`. They are sent to LORe
only, never to the storage URL a redirect names, which stands on its own.

Both functions build their own clients from `base_url_or_uds` and close them. A
caller that owns its clients -- the instance-creation smoke, which sets its own
timeouts and runs in CI against an in-process LORe -- passes `registry_client` (its
base URL set to LORe) and `storage_client` instead; those are used as given and left
open. A storage request never carries `Authorization` or `Cookie`, whoever built the
client: they are removed from the request itself, not just left unset.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from contextlib import AsyncExitStack
from dataclasses import dataclass
import hashlib
import io
import json
import re

import httpx

from lumecode.base.python.net.target_parser import NetTarget
from lumecode.lumesof.lore.v1.client.blob_uploader import (
    REPOSITORY_KIND_JOB,
    LoreBlobUploader,
    repositoryPath,
)
from lumecode.lumesof.lore.v1.core.job_artifacts import (
    EMPTY_CONFIG_DIGEST,
    EMPTY_CONFIG_MEDIA_TYPE,
    EMPTY_CONFIG_SIZE,
    JOB_ARTIFACT_TYPE,
    JOB_LAYER_MAX_BYTES,
    JOB_LAYER_MEDIA_TYPE,
    JOB_MANIFEST_MEDIA_TYPE,
    JOB_MANIFEST_SCHEMA_VERSION,
)


# The OCI empty descriptor's body. Checked against the shared constants on import, so
# a change to either side fails loudly instead of publishing a config LORe refuses.
_EMPTY_CONFIG_BYTES = b"{}"
if (
    f"sha256:{hashlib.sha256(_EMPTY_CONFIG_BYTES).hexdigest()}" != EMPTY_CONFIG_DIGEST
    or len(_EMPTY_CONFIG_BYTES) != EMPTY_CONFIG_SIZE
):
    raise RuntimeError("the empty config body does not match core/job_artifacts.py")

# The host httpx needs in a URL when the registry is reached over a Unix socket; the
# socket, not the host, decides where the request goes.
_UDS_BASE_URL = "http://lore"

# Generous, because one request may forward a whole chunk to storage before LORe
# answers (see `blob_uploader`).
_TIMEOUT = httpx.Timeout(300.0)

_REDIRECT_STATUS_CODES = frozenset({301, 302, 303, 307, 308})

# A manifest is kilobytes; this caps what a misbehaving endpoint can make the client
# buffer, at the scale of LORe's own cap on the image configs it reads.
_MANIFEST_MAX_BYTES = 1024 * 1024

# The only digest this client verifies. OCI tags admit no `:`, so any reference with
# one is a digest, and one in another algorithm is refused rather than treated as a tag.
_SHA256_DIGEST = re.compile(r"sha256:[0-9a-f]{64}")

# Never sent to storage: a signed URL stands on its own, and LORe's credential is not
# storage's business.
_STORAGE_FORBIDDEN_HEADERS = ("Authorization", "Cookie")

STAGE_FETCH_MANIFEST = "fetch_manifest"
STAGE_CHECK_MANIFEST = "check_manifest"
STAGE_FETCH_LAYER = "fetch_layer"
STAGE_VERIFY_LAYER = "verify_layer"
STAGE_CHECK_PAYLOAD = "check_payload"

# Which request answered, on a fetch-stage error: LORe itself, or the storage URL its
# redirect named. A caller that maps errors to outcomes needs it, because the stage and
# the status alone cannot tell a LORe 404 from a storage 404.
LEG_LORE = "lore"
LEG_STORAGE = "storage"

# What kind of failure an error is, so a caller classifies without parsing `message`.
CAUSE_STATUS = "status"  # a non-200 answer
CAUSE_CAP = "cap"  # a body passed its cap
CAUSE_ENCODING = "encoding"  # storage answered with a Content-Encoding
CAUSE_TRANSPORT = "transport"  # an httpx failure
CAUSE_NO_LOCATION = "no_location"  # a redirect without a Location
CAUSE_NO_DIGEST_HEADER = "no_digest_header"  # LORe's answer without Docker-Content-Digest
CAUSE_DIGEST = "digest"  # a digest missing, unsupported or not matching
CAUSE_SHAPE = "shape"  # a manifest that is not a job artifact
CAUSE_SIZE = "size"  # a job over the cap, or a layer not its declared size


class LoreJobArtifactError(Exception):
    """A push refused before upload, or a fetch that could not return verified job
    bytes, with the stage it failed at."""

    def __init__(
        self,
        *,
        stage: str,
        message: str,
        statusCode: int | None = None,
        leg: str = "",
        cause: str = "",
    ) -> None:
        super().__init__(f"{stage}: {message}")
        self.stage = stage
        self.message = message
        self.statusCode = statusCode
        # `LEG_LORE` or `LEG_STORAGE` on errors from a request; "" otherwise.
        self.leg = leg
        # One of the `CAUSE_*` constants.
        self.cause = cause


@dataclass(frozen=True)
class LorePushedJobArtifact:
    manifest_digest: str
    layer_digest: str
    size_bytes: int


def jobManifestBytes(*, layerDigest: str, layerSizeBytes: int) -> bytes:
    """The job artifact manifest naming one layer, as LORe's publish policy requires."""
    return json.dumps(
        {
            "schemaVersion": JOB_MANIFEST_SCHEMA_VERSION,
            "mediaType": JOB_MANIFEST_MEDIA_TYPE,
            "artifactType": JOB_ARTIFACT_TYPE,
            "config": {
                "mediaType": EMPTY_CONFIG_MEDIA_TYPE,
                "digest": EMPTY_CONFIG_DIGEST,
                "size": EMPTY_CONFIG_SIZE,
            },
            "layers": [
                {
                    "mediaType": JOB_LAYER_MEDIA_TYPE,
                    "digest": layerDigest,
                    "size": layerSizeBytes,
                }
            ],
        },
        separators=(",", ":"),
    ).encode("utf-8")


async def async_pushJobArtifact(
    *,
    base_url_or_uds: str,
    auth: Mapping[str, str],
    lore_instance_slug: str,
    job_name: str,
    signed_job_bytes: bytes,
    tag: str | None = None,
    registry_client: httpx.AsyncClient | None = None,
    storage_client: httpx.AsyncClient | None = None,
) -> LorePushedJobArtifact:
    """Push one job: its layer and the empty config, then the manifest.

    Each blob is probed first and uploaded only when the registry lacks it. The
    manifest is published under `tag` when one is given, otherwise by its digest.
    A job over `JOB_LAYER_MAX_BYTES` raises `LoreJobArtifactError` before anything
    is sent. A refusal from LORe surfaces as `blob_uploader.LoreBlobUploadError`,
    carrying LORe's message (for a policy refusal, `job manifest rejected: <rule>`).

    `registry_client`, when given, is used instead of one built from
    `base_url_or_uds` and is not closed. Push reads nothing from storage, so
    `storage_client` is accepted for symmetry with fetch and unused.
    """
    del storage_client
    if len(signed_job_bytes) > JOB_LAYER_MAX_BYTES:
        # LORe refuses this at manifest publish; refusing here saves uploading the
        # whole layer first and leaving it orphaned.
        raise LoreJobArtifactError(
            stage=STAGE_CHECK_PAYLOAD,
            message=(
                f"the job is {len(signed_job_bytes)} bytes, over the "
                f"{JOB_LAYER_MAX_BYTES}-byte job cap"
            ),
            cause=CAUSE_SIZE,
        )
    repository = repositoryPath(
        loreInstanceSlug=lore_instance_slug,
        operatorName=job_name,
        repositoryKind=REPOSITORY_KIND_JOB,
    )
    layerDigest = _sha256Digest(signed_job_bytes)
    manifestBytes = jobManifestBytes(
        layerDigest=layerDigest, layerSizeBytes=len(signed_job_bytes)
    )
    manifestDigest = _sha256Digest(manifestBytes)
    async with AsyncExitStack() as owned:
        client = registry_client or await owned.enter_async_context(
            _registryClient(base_url_or_uds)
        )
        uploader = LoreBlobUploader(client, headers=dict(auth))
        await uploader.async_uploadBlob(
            repository=repository,
            source=io.BytesIO(signed_job_bytes),
            expectedDigest=layerDigest,
        )
        await uploader.async_uploadBlob(
            repository=repository,
            source=io.BytesIO(_EMPTY_CONFIG_BYTES),
            expectedDigest=EMPTY_CONFIG_DIGEST,
        )
        await uploader.async_publishManifest(
            repository=repository,
            reference=tag or manifestDigest,
            manifestBytes=manifestBytes,
            mediaType=JOB_MANIFEST_MEDIA_TYPE,
        )
    return LorePushedJobArtifact(
        manifest_digest=manifestDigest,
        layer_digest=layerDigest,
        size_bytes=len(signed_job_bytes),
    )


async def async_fetchJobArtifact(
    *,
    base_url_or_uds: str,
    auth: Mapping[str, str],
    lore_instance_slug: str,
    job_name: str,
    reference: str,
    registry_client: httpx.AsyncClient | None = None,
    storage_client: httpx.AsyncClient | None = None,
) -> bytes:
    """The job file a tag or digest names, verified against its layer digest.

    Raises `LoreJobArtifactError` for anything other than verified job bytes,
    including every httpx failure: a digest reference that is not sha256; a manifest
    redirect without `Docker-Content-Digest`, or naming a digest other than the one
    requested; manifest bytes that do not hash to that digest; a manifest that is
    not a job artifact (refused before its layer is read); a body over its cap; or a
    layer whose bytes do not match its digest or declared size.

    `registry_client` and `storage_client`, when given, are used instead of clients
    this function builds, and are not closed.
    """
    requestedDigest = ""
    if ":" in reference:
        if not _SHA256_DIGEST.fullmatch(reference):
            raise LoreJobArtifactError(
                stage=STAGE_CHECK_MANIFEST,
                message=f"unsupported digest algorithm in reference {reference!r}",
                cause=CAUSE_DIGEST,
            )
        requestedDigest = reference
    repository = repositoryPath(
        loreInstanceSlug=lore_instance_slug,
        operatorName=job_name,
        repositoryKind=REPOSITORY_KIND_JOB,
    )
    async with AsyncExitStack() as owned:
        client = registry_client or await owned.enter_async_context(
            _registryClient(base_url_or_uds)
        )
        storageClient = storage_client or await owned.enter_async_context(
            httpx.AsyncClient(timeout=_TIMEOUT)
        )

        def _requireManifestDigest(loreResponse: httpx.Response) -> None:
            # Checked on LORe's own answer, before storage is asked for anything.
            servedDigest = loreResponse.headers.get("Docker-Content-Digest", "").strip()
            if not servedDigest:
                raise LoreJobArtifactError(
                    stage=STAGE_FETCH_MANIFEST,
                    message=(
                        f"LORe answered {loreResponse.status_code} for {reference} "
                        "without Docker-Content-Digest"
                    ),
                    statusCode=loreResponse.status_code,
                    leg=LEG_LORE,
                    # LORe's protocol fault, not the artifact's: nothing was
                    # read to fail a digest check.
                    cause=CAUSE_NO_DIGEST_HEADER,
                )
            if requestedDigest and servedDigest != requestedDigest:
                raise LoreJobArtifactError(
                    stage=STAGE_CHECK_MANIFEST,
                    message=f"LORe resolved {requestedDigest} to {servedDigest}",
                    cause=CAUSE_DIGEST,
                )
            manifestDigests.append(servedDigest)

        manifestDigests: list[str] = []
        manifestBytes = await _async_readThroughRedirect(
            client,
            storageClient,
            path=f"/v2/{repository}/manifests/{reference}",
            headers={**auth, "Accept": JOB_MANIFEST_MEDIA_TYPE},
            stage=STAGE_FETCH_MANIFEST,
            maxBytes=_MANIFEST_MAX_BYTES,
            checkLoreResponse=_requireManifestDigest,
        )
        [expectedManifestDigest] = manifestDigests
        if _sha256Digest(manifestBytes) != expectedManifestDigest:
            raise LoreJobArtifactError(
                stage=STAGE_CHECK_MANIFEST,
                message=(
                    f"manifest bytes hash to {_sha256Digest(manifestBytes)}, not "
                    f"{expectedManifestDigest}"
                ),
                cause=CAUSE_DIGEST,
            )
        layerDigest, layerSizeBytes = _jobLayerFromManifest(manifestBytes)
        layerBytes = await _async_readThroughRedirect(
            client,
            storageClient,
            path=f"/v2/{repository}/blobs/{layerDigest}",
            headers=dict(auth),
            stage=STAGE_FETCH_LAYER,
            maxBytes=JOB_LAYER_MAX_BYTES,
        )
    servedDigest = _sha256Digest(layerBytes)
    if servedDigest != layerDigest or len(layerBytes) != layerSizeBytes:
        raise LoreJobArtifactError(
            stage=STAGE_VERIFY_LAYER,
            message=(
                f"layer bytes hash to {servedDigest} ({len(layerBytes)} bytes), "
                f"not {layerDigest} ({layerSizeBytes} bytes)"
            ),
            cause=CAUSE_DIGEST if servedDigest != layerDigest else CAUSE_SIZE,
        )
    return layerBytes


def _registryClient(base_url_or_uds: str) -> httpx.AsyncClient:
    """A client for LORe at an `https://` base URL or a `unix:///` socket target."""
    if base_url_or_uds.startswith("unix:"):
        socketPath = NetTarget.parseTarget(base_url_or_uds).getPath()
        return httpx.AsyncClient(
            transport=httpx.AsyncHTTPTransport(uds=socketPath),
            base_url=_UDS_BASE_URL,
            timeout=_TIMEOUT,
        )
    return httpx.AsyncClient(base_url=base_url_or_uds.rstrip("/"), timeout=_TIMEOUT)


async def _async_readThroughRedirect(
    client: httpx.AsyncClient,
    storageClient: httpx.AsyncClient,
    *,
    path: str,
    headers: Mapping[str, str],
    stage: str,
    maxBytes: int,
    checkLoreResponse: Callable[[httpx.Response], None] | None = None,
) -> bytes:
    """GET from LORe; follow a redirect to storage without LORe's credentials.

    `checkLoreResponse` sees LORe's own answer before storage is asked. Each body is
    read incrementally and refused as soon as it passes `maxBytes`.
    """
    status, response, body = await _async_getCapped(
        client, path, headers=headers, stage=stage, maxBytes=maxBytes
    )
    answeredBy = LEG_LORE
    if checkLoreResponse is not None and (
        status in _REDIRECT_STATUS_CODES or status == 200
    ):
        checkLoreResponse(response)
    if status in _REDIRECT_STATUS_CODES:
        location = response.headers.get("Location", "").strip()
        if not location:
            raise LoreJobArtifactError(
                stage=stage,
                message=f"{path}: {status} carried no Location",
                statusCode=status,
                leg=LEG_LORE,
                cause=CAUSE_NO_LOCATION,
            )
        status, response, body = await _async_getCapped(
            storageClient,
            location,
            # Identity only; a response that is encoded anyway is refused below.
            headers={"Accept-Encoding": "identity"},
            stage=stage,
            maxBytes=maxBytes,
            stripCredentials=True,
        )
        answeredBy = LEG_STORAGE
    if status != 200:
        text = body.decode("utf-8", errors="replace").strip()[:400]
        raise LoreJobArtifactError(
            stage=stage,
            message=f"{path}: got {status}" + (f" -- {text}" if text else ""),
            statusCode=status,
            leg=answeredBy,
            cause=CAUSE_STATUS,
        )
    return body


async def _async_getCapped(
    client: httpx.AsyncClient,
    url: str,
    *,
    headers: Mapping[str, str],
    stage: str,
    maxBytes: int,
    stripCredentials: bool = False,
) -> tuple[int, httpx.Response, bytes]:
    """One GET, its body read to at most `maxBytes`; every httpx failure is staged."""
    leg = LEG_STORAGE if stripCredentials else LEG_LORE
    try:
        request = client.build_request("GET", url, headers=dict(headers))
        if stripCredentials:
            # Removed from the built request, so a client's default headers cannot
            # carry a credential to storage either.
            for header in _STORAGE_FORBIDDEN_HEADERS:
                request.headers.pop(header, None)
        # `auth=None` for storage: a client-level `auth=` is applied inside `send`,
        # after the headers above, and would otherwise re-add `Authorization`.
        response = await client.send(
            request,
            stream=True,
            follow_redirects=False,
            **({"auth": None} if stripCredentials else {}),
        )
        try:
            encoding = response.headers.get("Content-Encoding", "").strip().lower()
            if stripCredentials and encoding not in ("", "identity"):
                # Refused before the body is read: the cap below counts the bytes
                # httpx hands over, and those are the stored bytes only when nothing
                # was decoded on the way.
                raise LoreJobArtifactError(
                    stage=stage,
                    message=f"{url}: storage answered with Content-Encoding {encoding!r}",
                    statusCode=response.status_code,
                    leg=leg,
                    cause=CAUSE_ENCODING,
                )
            body = bytearray()
            async for piece in response.aiter_bytes():
                body.extend(piece)
                if len(body) > maxBytes:
                    raise LoreJobArtifactError(
                        stage=stage,
                        message=f"{url}: the body passed its {maxBytes}-byte cap",
                        statusCode=response.status_code,
                        leg=leg,
                        cause=CAUSE_CAP,
                    )
        finally:
            await response.aclose()
    # `InvalidURL` is not an `HTTPError` in httpx 0.28; a malformed redirect raises it.
    except (httpx.HTTPError, httpx.InvalidURL) as exc:
        raise LoreJobArtifactError(
            stage=stage,
            message=f"{url}: request failed: {type(exc).__name__}: {exc}",
            leg=leg,
            cause=CAUSE_TRANSPORT,
        ) from exc
    return response.status_code, response, bytes(body)


def _jobLayerFromManifest(manifestBytes: bytes) -> tuple[str, int]:
    """The single job layer's digest and size, or a refusal naming what is wrong.

    The whole job shape LORe enforces on publish, checked again here before any
    layer is requested: the manifest checks of `_parseAndValidateManifestPayload`
    (media type, schema version), the job rules of `_validateJobManifestPayload`
    (artifact type, empty config, one job layer within the cap) and the descriptor
    rules of `_descriptorFromJson` (a size that is a plain int), all in LORe's
    `services/upload_service.py`. A manifest the client reads may have reached
    storage some other way, and only a job may be returned as one.
    """

    def _refuse(reason: str, cause: str = CAUSE_SHAPE) -> LoreJobArtifactError:
        return LoreJobArtifactError(
            stage=STAGE_CHECK_MANIFEST,
            message=f"not a job artifact: {reason}",
            cause=cause,
        )

    try:
        payload = json.loads(manifestBytes)
    except (ValueError, UnicodeDecodeError) as exc:
        raise _refuse("the manifest is not JSON") from exc
    if not isinstance(payload, dict):
        raise _refuse("the manifest is not a JSON object")
    if payload.get("mediaType") != JOB_MANIFEST_MEDIA_TYPE:
        raise _refuse(f"the manifest media type is {payload.get('mediaType')!r}")
    schemaVersion = payload.get("schemaVersion")
    if not _isPlainInt(schemaVersion) or schemaVersion != JOB_MANIFEST_SCHEMA_VERSION:
        raise _refuse(f"schemaVersion is {schemaVersion!r}")
    if payload.get("artifactType") != JOB_ARTIFACT_TYPE:
        raise _refuse(f"artifactType is {payload.get('artifactType')!r}")
    config = payload.get("config")
    if (
        not isinstance(config, dict)
        or config.get("mediaType") != EMPTY_CONFIG_MEDIA_TYPE
        or config.get("digest") != EMPTY_CONFIG_DIGEST
        or not _isPlainInt(config.get("size"))
        or config.get("size") != EMPTY_CONFIG_SIZE
    ):
        raise _refuse(f"the config is {config!r}, not the empty descriptor")
    layers = payload.get("layers")
    if not isinstance(layers, list) or len(layers) != 1 or not isinstance(layers[0], dict):
        raise _refuse("a job manifest has exactly one layer")
    layer = layers[0]
    if layer.get("mediaType") != JOB_LAYER_MEDIA_TYPE:
        raise _refuse(f"the layer media type is {layer.get('mediaType')!r}")
    digest, size = layer.get("digest"), layer.get("size")
    if not isinstance(digest, str) or not _SHA256_DIGEST.fullmatch(digest):
        raise _refuse(f"the layer digest is {digest!r}")
    if not _isPlainInt(size) or not 0 <= size <= JOB_LAYER_MAX_BYTES:
        # Not a plain int is the shape; past the cap is the size the cap refuses.
        raise _refuse(
            f"the layer size is {size!r}",
            CAUSE_SIZE if _isPlainInt(size) else CAUSE_SHAPE,
        )
    return digest, size


def _isPlainInt(value: object) -> bool:
    """An `int` that is not a `bool`: JSON `true` would otherwise pass as 1."""
    return isinstance(value, int) and not isinstance(value, bool)


def _sha256Digest(payload: bytes) -> str:
    return f"sha256:{hashlib.sha256(payload).hexdigest()}"
