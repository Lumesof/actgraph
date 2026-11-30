"""LORe's management and OCI `/v2` routes, as `lumectl registries` and `lumectl operators` call them.

`LUMECTL_DESIGN.md`, `### Registries` and `### Operators`. Every request carries
the user token `UserTokenSource` exchanged for the stored session, as `_token`
Basic (`ServiceClient`), and lumectl's `User-Agent`, and goes to the
LORe origin only (`ServiceClient`); nothing sends a `customer_id`:

    listInstances     GET    /management/v1/instances?page_size=200[&page_token=]          200
    getInstance       GET    /management/v1/instances/{registry}                          200
    createInstance    POST   /management/v1/instances {slug, cloud_connection_id[, cloud_region]}  202
    deleteInstance    DELETE /management/v1/instances/{registry}                          202
    listOperators     GET    /management/v1/instances/{registry}/operators?page_size=...  200
    getOperator       GET    /management/v1/instances/{registry}/operators/{name}?...    200
    deleteOperatorTag DELETE /management/v1/instances/{registry}/operators/{name}/tags/{tag}  200
    deleteOperatorVersion DELETE .../operators/{name}/versions/{digest}                    200
    listJobs          GET    /management/v1/instances/{registry}/jobs?page_size=...       200
    getJob            GET    /management/v1/instances/{registry}/jobs/{name}?...          200
    deleteJobTag      DELETE /management/v1/instances/{registry}/jobs/{name}/tags/{tag}       200
    deleteJobVersion  DELETE .../jobs/{name}/versions/{digest}                         200

    pushFile          HEAD   /v2/{registry}/operators/{name}/blobs/{digest}       200 present, 404 absent
                      POST   /v2/{registry}/operators/{name}/blobs/uploads/       202 + Location
                      PATCH  <Location>                                           202 + Location, Range
                      GET    <Location>      (recovery: the upload's state)       204 + Location, Range
                      PUT    <Location>[&|?]digest=<digest>                       201
                      PUT    /v2/{registry}/operators/{name}/manifests/{tag or digest}  201
    fetchManifest     GET    /v2/{registry}/operators/{name}/manifests/{ref}      307 -> storage
    downloadBlob      GET    /v2/{registry}/operators/{name}/blobs/{digest}       307 -> storage

Management answers follow `ServiceClient`'s table plus LORe's two rows: `400`
is `10` with LORe's `message` (`_serviceStatusError`); `412` with `code`
`CLOUD_CONNECTION_INACTIVE` on `createInstance` is `15`, pointing to
`lumectl connections validate <connection name>` (the name its caller passes;
the id only in `details`). Any other `412` is the generic row.
The four deletes add their own rows (`_versionDeleteRefusal`; LORe API design,
"Job Endpoints" and "External API 3"): a `409` whose `error` is
`*_version_tagged` is `15` naming the body's `tags` (untag first), and one
whose `error` is `*_version_referenced` is `15` naming its
`referencing_versions`, each list in `details`; `503 work_permit_unavailable`
is `12`, retryable. A `404`'s `error` (`job_not_found`, `tag_not_found`,
`*_version_not_found`, `lore_instance_not_found`) is in `details` as `error`;
every other answer is `ServiceClient`'s table.
`createInstance` adds "the registry may still be created" once the request
may have been processed (a failure while reading the answer, a `5xx`, an
answer lumectl cannot use); a failure to connect or send adds nothing.

`/v2` answers follow `### Operators`' own table (`_ociStatusError`), handled
here before `ServiceClient`'s, so the management rows never apply to them:
`404` on a `PATCH`, a closing `PUT`, an upload-state `GET` or the manifest `PUT`
is `12`, "the upload session or a descriptor is gone"; `409
object_deletion_in_progress` on a closing or manifest `PUT` is waited out
(every 10 s, for at most 900 s), then `12` naming the code; `400` is `12`,
lumectl's defect; `412` or `503` reads the registry: not `active` is `15`
naming its status, `active` is `12` for a `412` and `ServiceClient`'s `5xx` row
for a `503` (LORe refuses an upload into a registry that is not `active` with
`503`: `BLOB_UPLOAD_INVALID` on the `POST`, `BLOB_UPLOAD_UNKNOWN` on a
`PATCH`, the closing `PUT` and the state `GET`); `401`, `403`, any other `404`
and `5xx` are `ServiceClient`'s rows; any other status is `12`. A request the
upload recovers meets the table only once recovery has given up, with its
last answer.

**The upload.** Standard library only, on `ServiceClient`'s transports: the
`lumectl` binary installs `cluster_requirements.lock`, which has no httpx, so
`//lumecode/lumesof/lore/v1/client:blob_uploader` is not used. Its semantics
are mirrored (`client/blob_uploader.py`): `HEAD` before uploading
(`_async_probeBlob`, 266-296; `404` is absent); `POST` and its `Location`
(`_async_createSession`, 461-477); `PATCH` chunks to the latest `Location`,
each answer's `Location` replacing it (`_async_appendChunk`, 470-489, with
`Content-Type: application/octet-stream`); a closing `PUT` merging `digest`
into the `Location`'s own query and carrying the final chunk, so a blob no
larger than one chunk is `POST` then `PUT` with no `PATCH` (`_async_finalize`,
705-725; the chunker's rule, module docstring 6-12); recovery of a `PATCH`
that failed in transport or with `408`, `429`, `500`, `502`, `503` or `504`
by asking the upload's state, at most three attempts per chunk with at most
three state queries after each (`_async_appendChunkReconciling`, 491-553;
`_async_sessionStateWithRetry`, 624-652; `_RETRYABLE_STATUS_CODES`, 100); a
failed closing `PUT` settled by `HEAD` on the blob (`_async_finalizeReconciling`,
555-622); `Range` read as `_confirmedOffsetFromRange` (763-776). Two
differences: the state query is sent to the latest `Location` itself (LORe's
upload `Location` is that path, `upload_service._uploadLocationForSession`),
and every non-final chunk is exactly `chunkSizeBytes`, a multiple of 262144
(below 32 MiB), where the design asks only that it be at least 256 KiB: what
GCS confirms for an unaligned non-final write is unmeasured
(`runtime/gcs_clients.py`).

**`Location`s.** LORe writes absolute `Location`s on its public base URL
(`upload_service._uploadLocationForSession`; `LORE_UPLOAD_PUBLIC_BASE_URL`,
the LORe origin in staging). The client follows one only when it is
`publicOrigin + "/v2/..."` (`publicOrigin` is `origin` unless given; a test
reaching LORe over a Unix socket passes the public base URL LORe writes),
checked every time; any other is `12`. It then sends the `Location`'s path and
query to its own origin, with the user token.

**Pull.** LORe answers manifest and blob `GET`s with `307` to a signed storage
URL. That URL is followed by a separate request built here (`_StorageFetcher`),
with lumectl's `User-Agent` and nothing else: no `Authorization`, no cookie.
`https://` goes through a urllib opener as `buildOpener` builds it (the
environment's proxy settings, no redirect followed); `http://` only to
`127.0.0.1` or `localhost`, direct; anything else is `12`. A storage answer
other than `200` is `12`. The signed URL's query is a credential: no message,
detail or log carries it (only the storage host), nor the user token, nor a
file's bytes.

Synchronous and blocking, like `ServiceClient`; a caller on an event loop runs
it off the loop.
"""

from __future__ import annotations

from collections.abc import Callable
import dataclasses
from dataclasses import dataclass, field
import hashlib
import http.client
import json
import logging
import os
import re
import time
from typing import Any, BinaryIO
import urllib.error
from urllib.parse import quote, urlencode, urlsplit
import urllib.request

from lumecode.actgraph.lumectl.auth.user_token_source import (
    UserTokenSource,
    buildOpener,
    sanitizeDetail,
)
from lumecode.actgraph.lumectl.core.errors import ErrorType, LumeCliError, makeError
from lumecode.actgraph.lumectl.services.client import (
    MAX_RESPONSE_BYTES,
    Answer,
    Malformed,
    ServiceClient,
    ServiceUnreachableError,
    deriveServiceOrigin,
    expectObject,
    expectString,
    jsonObjectOrNone,
    jsonValue,
)
from lumecode.actgraph.lumectl.services.commands import printable

__all__ = [
    "CHUNK_ALIGNMENT_BYTES",
    "DEFAULT_CHUNK_SIZE_BYTES",
    "EMPTY_CONFIG_DIGEST",
    "FILE_ARTIFACT_TYPE",
    "INSTANCE_STATUS_NAMES",
    "INSTANCES_PATH",
    "LIST_PAGE_SIZE",
    "LORE_CREATE_TIMEOUT_SECONDS",
    "LORE_TIMEOUT_SECONDS",
    "LORE_UPLOAD_TIMEOUT_SECONDS",
    "MAX_CHUNK_SIZE_BYTES",
    "OBJECT_DELETION_IN_PROGRESS",
    "OBJECT_DELETION_POLL_INTERVAL_SECONDS",
    "OBJECT_DELETION_WAIT_BUDGET_SECONDS",
    "STORAGE_BACKEND_NAMES",
    "BlobDescriptor",
    "FileManifest",
    "ImageManifest",
    "LoreClient",
    "LoreInstance",
    "LoreInstanceRef",
    "LoreJob",
    "LoreJobDetail",
    "LoreJobVersion",
    "LoreOperator",
    "LoreOperatorDetail",
    "LoreOperatorVersion",
    "PushResult",
    "loreOriginFor",
]

_LOG = logging.getLogger(__name__)

_SERVICE_NAME = "LORe"
# SVCDEP's route namespace for `lore-api` (`### Registries`, "Which server").
_LORE_HOST_PREFIX = "lore.api."

INSTANCES_PATH = "/management/v1/instances"

# `services/metadata_service.py` `_MAX_PAGE_SIZE`: LORe's largest page. Read
# at each call, so a test may lower it to make a short list span pages.
LIST_PAGE_SIZE = 200

# Every request but the ones below: as the gateway client's.
LORE_TIMEOUT_SECONDS = 30.0
# `create` provisions the bucket inside the request; Cloud Run gives a LORe
# request at most 300 s (`services.yaml` `timeoutSeconds`), so lumectl waits
# longer and a slow create ends in Cloud Run's `504`, not lumectl's timeout.
LORE_CREATE_TIMEOUT_SECONDS = 330.0
# The upload's writes (`POST`, `PATCH`, closing `PUT`, manifest `PUT`): LORe
# forwards each chunk to storage inside the request, and a timeout shorter
# than the server's own would give up on a request still running there and
# race its retry against it (`blob_uploader.py`, module docstring).
LORE_UPLOAD_TIMEOUT_SECONDS = 330.0

# `base/python/chunking/chunker.py`: GCS's 262144-byte minimum for a non-final
# write (every non-final chunk is a multiple of it here, see the module
# docstring), Cloud Run's 32 MiB request ceiling, and LORe's 4 MiB default.
CHUNK_ALIGNMENT_BYTES = 262_144
MAX_CHUNK_SIZE_BYTES = 32 * 1024 * 1024
DEFAULT_CHUNK_SIZE_BYTES = 4 * 1024 * 1024

# `blob_uploader.py` lines 100-125.
_RETRYABLE_STATUS_CODES = frozenset({408, 429, 500, 502, 503, 504})
_MAX_ATTEMPTS = 3
OBJECT_DELETION_IN_PROGRESS = "object_deletion_in_progress"
OBJECT_DELETION_WAIT_BUDGET_SECONDS = 900.0
OBJECT_DELETION_POLL_INTERVAL_SECONDS = 10.0

# `### Registries`, list/describe: `proto/lore_types.proto` lines 27-41, each
# value's name without its prefix, lower-cased. Checked against `lore_types_pb2`
# by `lore_client_test`; this module does not import the proto.
INSTANCE_STATUS_NAMES: dict[int, str] = {
    0: "unspecified",
    1: "provisioning_pending",
    2: "active",
    3: "deletion_pending",
    4: "provisioning_failed",
    5: "deletion_failed",
}
STORAGE_BACKEND_NAMES: dict[int, str] = {
    0: "unspecified",
    1: "gcs",
    2: "s3",
    3: "azure_blob",
}
_ACTIVE = "active"

# A version delete's refusals (`http/management_api.py`,
# `_async_handleDeleteRepositoryVersion`): the `409` `error` suffixes, whose
# body names the tags or the referencing versions, and the `503` LORe answers
# when it cannot obtain the work permit its reclamation sweep needs.
_VERSION_TAGGED_SUFFIX = "_version_tagged"
_VERSION_REFERENCED_SUFFIX = "_version_referenced"
_WORK_PERMIT_UNAVAILABLE = "work_permit_unavailable"

# `core/errors.py` `ErrorCode.CLOUD_CONNECTION_INACTIVE`, as LORe's `code`.
_CLOUD_CONNECTION_INACTIVE = "CLOUD_CONNECTION_INACTIVE"

# `### Operators`, push.
_MANIFEST_MEDIA_TYPE = "application/vnd.oci.image.manifest.v1+json"
# LORe stores these two only (`upload_service._descriptorEntriesFromPayload`).
_INDEX_MEDIA_TYPE = "application/vnd.oci.image.index.v1+json"
FILE_ARTIFACT_TYPE = "application/vnd.lumesof.operator.file.v1"
_EMPTY_CONFIG_MEDIA_TYPE = "application/vnd.oci.empty.v1+json"
_EMPTY_CONFIG = b"{}"
EMPTY_CONFIG_DIGEST = "sha256:44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a"
_LAYER_MEDIA_TYPE = "application/octet-stream"
_TITLE_ANNOTATION = "org.opencontainers.image.title"

_DIGEST_PATTERN = re.compile(r"sha256:[a-f0-9]{64}")
_RANGE_PATTERN = re.compile(r"0-([0-9]+)")

# Bounded reads: the file while hashing, the layer while downloading.
_READ_BLOCK_BYTES = 1024 * 1024

_GONE_MESSAGE = "the upload session or a descriptor is gone; run the push again"


def loreOriginFor(authUrl: str) -> str:
    """`https://auth.api.<domain>[:port]` -> `https://lore.api.<domain>[:port]`; any other host is `11`."""
    return deriveServiceOrigin(authUrl, _LORE_HOST_PREFIX, serviceName=_SERVICE_NAME)


# -- what LORe answers -------------------------------------------------------


@dataclass(frozen=True)
class LoreInstance:
    """A registry (`_loreInstanceJson`), under `### Registries`' **Output** names.

    `storageBackend` and `status` are names (`STORAGE_BACKEND_NAMES`,
    `INSTANCE_STATUS_NAMES`), or LORe's integer for a value lumectl does not
    know.
    """

    id: str
    name: str
    organizationId: str
    connectionId: str
    storageBackend: str | int
    region: str
    bucket: str
    status: str | int
    createdByUserId: str
    createdAtUnix: int
    updatedAtUnix: int


@dataclass(frozen=True)
class LoreInstanceRef:
    """The registry a `202` names (`_operationJson`); its operation id is never read."""

    id: str
    name: str


@dataclass(frozen=True)
class LoreOperator:
    """An operator (`_operatorJson`)."""

    id: str
    name: str
    createdAtUnix: int
    updatedAtUnix: int


@dataclass(frozen=True)
class LoreOperatorVersion:
    """One live version: its manifest digest, stored size, tags and creation time."""

    digest: str
    size: int
    tags: tuple[str, ...]
    createdAtUnix: int


@dataclass(frozen=True)
class LoreOperatorDetail:
    """An operator and every live version, each page followed."""

    id: str
    name: str
    registry: str
    createdAtUnix: int
    updatedAtUnix: int
    versions: tuple[LoreOperatorVersion, ...]


@dataclass(frozen=True)
class LoreJob:
    """A job repository (`_repositoryJson`, with the job vocabulary)."""

    id: str
    name: str
    createdAtUnix: int
    updatedAtUnix: int


@dataclass(frozen=True)
class LoreJobVersion:
    """One live job version: its manifest digest, stored size, tags and creation time."""

    digest: str
    size: int
    tags: tuple[str, ...]
    createdAtUnix: int


@dataclass(frozen=True)
class LoreJobDetail:
    """A job repository and every live version, each page followed."""

    id: str
    name: str
    instance: str
    createdAtUnix: int
    updatedAtUnix: int
    versions: tuple[LoreJobVersion, ...]


@dataclass(frozen=True)
class PushResult:
    """`digest` is the manifest's, as LORe returned it; `size` the file's bytes."""

    digest: str
    size: int
    # Blobs actually uploaded: `0` when LORe held both, at most `2`.
    blobsUploaded: int


@dataclass(frozen=True)
class FileManifest:
    """A verified operator-file manifest: its digest, its one layer, its bytes."""

    digest: str
    layerDigest: str
    layerSize: int
    raw: bytes = field(repr=False)


@dataclass(frozen=True)
class BlobDescriptor:
    digest: str
    size: int


@dataclass(frozen=True)
class ImageManifest:
    """A verified OCI image manifest: its digest, its config then every layer, its exact bytes."""

    digest: str
    blobs: tuple[BlobDescriptor, ...]
    raw: bytes = field(repr=False)

    @property
    def size(self) -> int:
        """The manifest's and every blob's bytes: the version's size in `describe`, as `push` reports it."""
        return len(self.raw) + sum(blob.size for blob in self.blobs)


@dataclass(frozen=True)
class _FailedAnswer:
    """A retryable status recovery may still retry; it meets the `/v2` table only if recovery gives up."""

    answer: Answer
    goneOn404: bool


@dataclass(frozen=True)
class _Chunk:
    index: int
    start: int
    payload: bytes = field(repr=False)

    @property
    def end(self) -> int:
        return self.start + len(self.payload)


# -- the client --------------------------------------------------------------


class LoreClient(ServiceClient):
    """LORe's management and `/v2` routes for the signed-in user.

    `origin` is where requests go (`loreOriginFor`, or `unix:///` in tests);
    `publicOrigin` the origin LORe writes its `Location`s on (`origin` when
    `None`). `sleep` and `monotonic` time the `409` wait. `chunkSizeBytes` is
    every non-final `PATCH`'s length: a positive multiple of 262144, below 32
    MiB (`ValueError` otherwise). `onResponse(method, pathWithQuery, status)`
    is called once for every LORe response, retries included; never for
    storage.
    """

    def __init__(
        self,
        *,
        origin: str,
        tokenSource: UserTokenSource,
        onResponse: Callable[[str, str, int], None] | None = None,
        requestTimeoutSeconds: float = LORE_TIMEOUT_SECONDS,
        publicOrigin: str | None = None,
        sleep: Callable[[float], None] = time.sleep,
        monotonic: Callable[[], float] = time.monotonic,
        chunkSizeBytes: int = DEFAULT_CHUNK_SIZE_BYTES,
    ) -> None:
        if (
            chunkSizeBytes <= 0
            or chunkSizeBytes % CHUNK_ALIGNMENT_BYTES
            or chunkSizeBytes >= MAX_CHUNK_SIZE_BYTES
        ):
            raise ValueError(
                f"chunkSizeBytes {chunkSizeBytes} is not a positive multiple of {CHUNK_ALIGNMENT_BYTES} "
                f"below {MAX_CHUNK_SIZE_BYTES}"
            )
        super().__init__(
            origin=origin,
            tokenSource=tokenSource,
            onResponse=onResponse,
            requestTimeoutSeconds=requestTimeoutSeconds,
            serviceName=_SERVICE_NAME,
            originDetailKey="lore_origin",
            resourceIdDetailKey="registry",
            logger=_LOG,
        )
        self._publicOrigin = (origin if publicOrigin is None else publicOrigin).rstrip("/")
        self._sleep = sleep
        self._monotonic = monotonic
        self._chunkSizeBytes = chunkSizeBytes
        self._storage = _StorageFetcher(userAgent=tokenSource.userAgent, timeoutSeconds=requestTimeoutSeconds)

    @property
    def publicOrigin(self) -> str:
        return self._publicOrigin

    # -- management ------------------------------------------------------------

    def listInstances(self) -> list[LoreInstance]:
        """The organization's registries, in every status, every page followed."""
        return self._pages(
            INSTANCES_PATH,
            subject="the registries list",
            resourceId=None,
            itemsKey="instances",
            parseItem=_parseInstance,
        )

    def getInstance(self, slug: str) -> LoreInstance:
        subject = _registrySubject(slug)
        answer = self._call("GET", _instancePath(slug), subject=subject, resourceId=slug, customerIn=None)
        self._expectStatus(answer, 200, subject=subject, resourceId=slug)
        return self._parse(answer, subject, slug, lambda a: _parseInstance(jsonValue(a)))

    def explainingStatus(self, slug: str) -> tuple[str | int | None, str | None]:
        """The registry's status, read to explain a `/v2` `412` or `503`, or why the read could not say.

        Returns `(status, None)` when the read succeeds. The read's own `15`
        (the registry is gone or another organization's, or LORe refused the
        token) is raised as is: it says why the `/v2` request failed. Any other
        failure of the read (`11`, `12`) cannot classify the `/v2` answer, so it
        is returned as `(None, <its error code>)` and the caller keeps the
        `/v2` answer's own row (`### Operators`, the `412` and `503` row).
        """
        failure: LumeCliError | None = None
        try:
            return self.getInstance(slug).status, None
        except LumeCliError as exc:
            if exc.exitCode == ErrorType.precondition.exitCode:
                raise
            failure = exc
        _LOG.debug(f"Reading registry {slug} to explain a /v2 refusal failed ({failure.code}); keeping the /v2 answer")
        return None, failure.code

    def createInstance(
        self, slug: str, *, connectionId: str, connectionName: str, region: str | None
    ) -> LoreInstanceRef:
        """`POST` the registry; LORe answers `202` once it is provisioned (or failed, `503`).

        Without `region` LORe uses its default. Once the request may have been
        processed, a failure says the registry may still be created.
        `connectionName` is the connection's display name, as the caller
        resolved `connectionId` from it: a `412 CLOUD_CONNECTION_INACTIVE`
        points to `lumectl connections validate <connectionName>`.
        """
        subject = _registrySubject(slug)
        note = f"The registry may still be created; check with `lumectl registries describe {slug}`."
        body: dict[str, Any] = {"slug": slug, "cloud_connection_id": connectionId}
        if region is not None:
            body["cloud_region"] = region
        answer = self._call(
            "POST",
            INSTANCES_PATH,
            subject=subject,
            resourceId=slug,
            customerIn=None,
            body=body,
            timeoutSeconds=LORE_CREATE_TIMEOUT_SECONDS,
            processedNote=note,
        )
        if answer.status == 412 and _bodyCode(answer) == _CLOUD_CONNECTION_INACTIVE:
            raise self._inactiveConnectionError(
                answer, subject=subject, slug=slug, connectionId=connectionId, connectionName=connectionName
            )
        if answer.status != 202:
            raise self._statusError(answer, subject=subject, resourceId=slug, serverFailureNote=note)
        return self._parse(answer, subject, slug, _parseInstanceRef, processedNote=note)

    def _inactiveConnectionError(
        self, answer: Answer, *, subject: str, slug: str, connectionId: str, connectionName: str
    ) -> LumeCliError:
        """`### Registries`' `412 CLOUD_CONNECTION_INACTIVE` row: `15`, naming the connection as the user does."""
        detail = sanitizeDetail(self.readErrorDetail(answer))
        suffix = f": {detail}" if detail else ""
        details = self._details(slug, status=412, cloud_connection_id=connectionId)
        if detail:
            details["detail"] = detail
        return makeError(
            ErrorType.precondition,
            f"{self._serviceName} at {self._origin} refused the request for {subject}: its Cloud "
            f"Connection is not ACTIVE (status 412){suffix}. Run "
            f"`lumectl connections validate {printable(connectionName)}`.",
            details=details,
        )

    def deleteInstance(self, slug: str) -> LoreInstanceRef:
        """Mark the registry `deletion_pending` (`202`); LORe's sweep removes it later."""
        subject = _registrySubject(slug)
        answer = self._call("DELETE", _instancePath(slug), subject=subject, resourceId=slug, customerIn=None)
        self._expectStatus(answer, 202, subject=subject, resourceId=slug)
        return self._parse(answer, subject, slug, _parseInstanceRef)

    def listOperators(self, slug: str) -> list[LoreOperator]:
        return self._pages(
            f"{_instancePath(slug)}/operators",
            subject=f"the operators of registry {slug}",
            resourceId=slug,
            itemsKey="operators",
            parseItem=_parseOperator,
        )

    def getOperator(self, slug: str, name: str) -> LoreOperatorDetail:
        """The operator and its live versions, every page followed."""
        subject = _operatorSubject(slug, name)
        path = f"{_instancePath(slug)}/operators/{_segment(name)}"
        operator: LoreOperator | None = None
        versions: list[LoreOperatorVersion] = []
        for page in self._pageBodies(path, subject=subject, resourceId=slug):
            if operator is None:
                operator = self._parse(page, subject, slug, lambda a: _parseOperator(jsonValue(a)))
            versions.extend(self._parse(page, subject, slug, _parseVersions))
        assert operator is not None
        return LoreOperatorDetail(
            id=operator.id,
            name=operator.name,
            registry=slug,
            createdAtUnix=operator.createdAtUnix,
            updatedAtUnix=operator.updatedAtUnix,
            versions=tuple(versions),
        )

    def deleteOperatorTag(self, slug: str, name: str, tag: str) -> str:
        """Untag: LORe removes the live tag only. Returns the removed tag, as LORe's answer names it."""
        return self._deleteNamed(
            f"{_instancePath(slug)}/operators/{_segment(name)}/tags/{_segment(tag)}",
            subject=f"tag {tag} of {_operatorSubject(slug, name)}",
            slug=slug,
            nameKey="operator_name",
            removedKey="tag",
        )

    def deleteOperatorVersion(self, slug: str, name: str, digest: str) -> str:
        """Delete one version; refused while tagged or referenced. Returns the removed digest."""
        return self._deleteNamed(
            f"{_instancePath(slug)}/operators/{_segment(name)}/versions/{_segment(digest)}",
            subject=f"version {digest} of {_operatorSubject(slug, name)}",
            slug=slug,
            nameKey="operator_name",
            removedKey="digest",
        )

    def listJobs(self, slug: str) -> list[LoreJob]:
        """The instance's job repositories, every page followed."""
        return self._pages(
            f"{_instancePath(slug)}/jobs",
            subject=f"the jobs of LORe instance {slug}",
            resourceId=slug,
            itemsKey="jobs",
            parseItem=_parseJob,
        )

    def getJob(self, slug: str, name: str) -> LoreJobDetail:
        """The job repository and its live versions, every page followed."""
        subject = _jobSubject(slug, name)
        path = f"{_instancePath(slug)}/jobs/{_segment(name)}"
        job: LoreJob | None = None
        versions: list[LoreJobVersion] = []
        for page in self._pageBodies(path, subject=subject, resourceId=slug):
            if job is None:
                job = self._parse(page, subject, slug, lambda a: _parseJob(jsonValue(a)))
            versions.extend(self._parse(page, subject, slug, _parseJobVersions))
        assert job is not None
        return LoreJobDetail(
            id=job.id,
            name=job.name,
            instance=slug,
            createdAtUnix=job.createdAtUnix,
            updatedAtUnix=job.updatedAtUnix,
            versions=tuple(versions),
        )

    def deleteJobTag(self, slug: str, name: str, tag: str) -> str:
        """Untag a job version: LORe removes the live tag only. Returns the removed tag."""
        return self._deleteNamed(
            f"{_instancePath(slug)}/jobs/{_segment(name)}/tags/{_segment(tag)}",
            subject=f"tag {tag} of {_jobSubject(slug, name)}",
            slug=slug,
            nameKey="job_name",
            removedKey="tag",
        )

    def deleteJobVersion(self, slug: str, name: str, digest: str) -> str:
        """Delete one job version; refused while tagged or referenced. Returns the removed digest."""
        return self._deleteNamed(
            f"{_instancePath(slug)}/jobs/{_segment(name)}/versions/{_segment(digest)}",
            subject=f"version {digest} of {_jobSubject(slug, name)}",
            slug=slug,
            nameKey="job_name",
            removedKey="digest",
        )

    def _deleteNamed(self, path: str, *, subject: str, slug: str, nameKey: str, removedKey: str) -> str:
        """`DELETE path`; its `200` body names the repository under `nameKey` and what went under `removedKey`."""
        answer = self._call("DELETE", path, subject=subject, resourceId=slug, customerIn=None)
        if answer.status != 200:
            refusal = self._versionDeleteRefusal(answer, subject=subject, slug=slug)
            if refusal is not None:
                raise refusal
            error = self._statusError(answer, subject=subject, resourceId=slug)
            code = _bodyError(answer)
            if answer.status == 404 and code is not None and error.details is not None:
                # Which of the instance, the repository, the tag or the version is unknown.
                error.details["error"] = code
            raise error
        # LORe answered 200, so it processed the delete: an answer lumectl cannot
        # read does not mean nothing was removed.
        note = "The delete may already have taken effect; running it again answers 404 if it did."
        return self._parse(
            answer, subject, slug, lambda a: _parseRemoved(a, nameKey, removedKey), processedNote=note
        )

    def _versionDeleteRefusal(self, answer: Answer, *, subject: str, slug: str) -> LumeCliError | None:
        """A delete's own rows, ahead of `ServiceClient`'s: the `409`s naming tags or versions, and the `503`.

        `None` for any other answer, which the generic table maps.
        """
        code = _bodyError(answer)
        if code is None:
            return None
        if answer.status == 409 and code.endswith((_VERSION_TAGGED_SUFFIX, _VERSION_REFERENCED_SUFFIX)):
            tagged = code.endswith(_VERSION_TAGGED_SUFFIX)
            key = "tags" if tagged else "referencing_versions"
            payload = jsonObjectOrNone(answer.body) or {}
            listed = payload.get(key)
            names = [name for name in listed if isinstance(name, str)] if isinstance(listed, list) else []
            shown = ", ".join(printable(name) for name in names) or "none named"
            if tagged:
                reason = f"it is tagged {shown}; untag it first"
            else:
                reason = f"other versions reference it ({shown}); delete those first"
            return makeError(
                ErrorType.precondition,
                f"{self._serviceName} at {self._origin} refused to delete {subject}: {reason} "
                f"(status 409, {printable(code)}).",
                details=self._details(slug, status=409, error=code, **{key: names}),
            )
        if answer.status == 503 and code == _WORK_PERMIT_UNAVAILABLE:
            return makeError(
                ErrorType.dependency,
                f"{self._serviceName} at {self._origin} could not obtain the work permit to delete {subject} "
                f"(status 503, {printable(code)}). Try again shortly.",
                details=self._details(slug, status=503, error=code),
            )
        return None

    def _pages(
        self,
        path: str,
        *,
        subject: str,
        resourceId: str | None,
        itemsKey: str,
        parseItem: Callable[[Any], Any],
    ) -> list[Any]:
        items: list[Any] = []
        for page in self._pageBodies(path, subject=subject, resourceId=resourceId):
            items.extend(
                self._parse(page, subject, resourceId, lambda a: [parseItem(item) for item in _pageItems(a, itemsKey)])
            )
        return items

    def _pageBodies(self, path: str, *, subject: str, resourceId: str | None):  # noqa: ANN202 - a generator of `Answer`
        """Each page's `200` answer, `next_page_token` followed until it is empty."""
        token = ""
        seen: set[str] = set()
        while True:
            query = {"page_size": str(LIST_PAGE_SIZE)}
            if token:
                query["page_token"] = token
            answer = self._call("GET", path, subject=subject, resourceId=resourceId, customerIn=None, query=query)
            self._expectStatus(answer, 200, subject=subject, resourceId=resourceId)
            yield answer
            token = self._parse(answer, subject, resourceId, _nextPageToken)
            if not token:
                return
            if token in seen:
                raise self._unusable(subject, resourceId, "a page token repeats")
            seen.add(token)

    # -- the error table: LORe's management rows ----------------------------------

    def readErrorDetail(self, answer: Answer) -> str:
        """`/v2`: `errors[0].code: errors[0].message`; management: `message`, else `error`; else the base's."""
        payload = jsonObjectOrNone(answer.body)
        if payload is not None:
            errors = payload.get("errors")
            if isinstance(errors, list) and errors and isinstance(errors[0], dict):
                code, message = errors[0].get("code"), errors[0].get("message")
                parts = [part for part in (code, message) if isinstance(part, str) and part]
                if parts:
                    return ": ".join(parts)
            for key in ("message", "error"):
                value = payload.get(key)
                if isinstance(value, str) and value:
                    return value
        return super().readErrorDetail(answer)

    def _serviceStatusError(
        self,
        answer: Answer,
        *,
        subject: str,
        resourceId: str | None,
        detail: str,
        details: dict[str, Any],
    ) -> LumeCliError | None:
        suffix = f": {detail}" if detail else ""
        if answer.status == 400:
            return makeError(
                ErrorType.validation,
                f"{self._serviceName} at {self._origin} refused the request for {subject} as invalid "
                f"(status 400){suffix}.",
                details=details,
            )
        return None

    # -- push -------------------------------------------------------------------

    def pushFile(self, slug: str, name: str, path: str | os.PathLike[str], *, tag: str | None) -> PushResult:
        """Push the file as a one-layer OCI artifact in `<slug>/operators/<name>`, tagged `tag` if given.

        The file is read once to hash it and again, chunk by chunk, to upload
        it; it is never held whole. The empty config and the file go up first
        (each skipped when LORe has it), then the manifest, by `tag` or by its
        digest. The digest returned is LORe's `Docker-Content-Digest`, which
        must be the manifest's own.
        """
        oci = _OciTarget(slug=slug, name=name)
        fileDigest, fileSize = self._hashFile(oci, path)
        uploaded = 0
        if not self._blobPresent(oci, EMPTY_CONFIG_DIGEST):
            self._uploadBlob(oci, EMPTY_CONFIG_DIGEST, len(_EMPTY_CONFIG), _BytesSource(_EMPTY_CONFIG))
            uploaded += 1
        if not self._blobPresent(oci, fileDigest):
            source = _FileSource.open(self, oci, path)
            try:
                self._uploadBlob(oci, fileDigest, fileSize, source)
            finally:
                source.close()
            uploaded += 1
        manifest = _fileManifestBytes(fileDigest, fileSize, os.path.basename(os.fspath(path)))
        digest = self._publishManifest(oci, manifest, tag)
        return PushResult(digest=digest, size=fileSize, blobsUploaded=uploaded)

    def _hashFile(self, oci: _OciTarget, path: str | os.PathLike[str]) -> tuple[str, int]:
        digest = hashlib.sha256()
        size = 0
        failure: str | None = None
        try:
            with open(path, "rb") as handle:
                while block := handle.read(_READ_BLOCK_BYTES):
                    digest.update(block)
                    size += len(block)
        except OSError as exc:
            failure = exc.strerror or type(exc).__name__
        if failure is not None:
            raise makeError(
                ErrorType.config,
                f"Cannot read {printable(os.fspath(path))} to push it to {oci.subject}: {failure}.",
                details=self._ociDetails(oci),
            )
        return f"sha256:{digest.hexdigest()}", size

    def _blobPresent(self, oci: _OciTarget, digest: str) -> bool:
        answer = self._ociCall(oci, "HEAD", f"{oci.repositoryPath}/blobs/{digest}", accept="*/*")
        if answer.status == 200:
            return True
        if answer.status == 404:
            # The expected "absent: upload it".
            return False
        raise self._ociStatusError(oci, answer, goneOn404=False)

    def _uploadBlob(self, oci: _OciTarget, digest: str, size: int, source: _ChunkSource) -> None:
        answer = self._ociCall(
            oci, "POST", f"{oci.repositoryPath}/blobs/uploads/", accept="*/*", timeoutSeconds=LORE_UPLOAD_TIMEOUT_SECONDS
        )
        if answer.status != 202:
            raise self._ociStatusError(oci, answer, goneOn404=False)
        location = self._followable(oci, answer)
        uploadedDigest = hashlib.sha256()
        chunkCount = max(1, -(-size // self._chunkSizeBytes))
        for index in range(chunkCount):
            start = index * self._chunkSizeBytes
            payload = source.read(start, min(self._chunkSizeBytes, size - start))
            uploadedDigest.update(payload)
            chunk = _Chunk(index=index, start=start, payload=payload)
            if index == chunkCount - 1:
                if f"sha256:{uploadedDigest.hexdigest()}" != digest:
                    raise self._fileChanged(oci)
                self._closeUpload(oci, location, digest, chunk)
                return
            location = self._appendChunk(oci, location, chunk)

    def _appendChunk(self, oci: _OciTarget, location: str, chunk: _Chunk) -> str:
        """`PATCH` the chunk; recover an ambiguous failure from the upload's state. The next `Location`."""
        failure: LumeCliError | _FailedAnswer | None = None
        for _attempt in range(_MAX_ATTEMPTS):
            answer: Answer | None = None
            try:
                answer = self._ociCall(
                    oci,
                    "PATCH",
                    location,
                    rawBody=chunk.payload,
                    contentType=_LAYER_MEDIA_TYPE,
                    accept="*/*",
                    timeoutSeconds=LORE_UPLOAD_TIMEOUT_SECONDS,
                )
            except ServiceUnreachableError as exc:
                failure = exc
            if answer is not None:
                if answer.status in (202, 204):
                    return self._followable(oci, answer, current=location)
                if answer.status not in _RETRYABLE_STATUS_CODES:
                    raise self._ociStatusError(oci, answer, goneOn404=True)
                failure = _FailedAnswer(answer=answer, goneOn404=True)
            _LOG.info(
                f"chunk {chunk.index} of {oci.subject} at offset {chunk.start} got no usable answer; "
                "asking LORe for the upload's state"
            )
            committed, location = self._uploadState(oci, location)
            if committed == chunk.end:
                # It landed; only the answer was lost.
                return location
            if committed != chunk.start:
                raise makeError(
                    ErrorType.dependency,
                    f"{self._serviceName} at {self._origin} has committed {committed} bytes of the upload to "
                    f"{oci.subject}, neither the start ({chunk.start}) nor the end ({chunk.end}) of chunk "
                    f"{chunk.index}; resuming would need bytes lumectl no longer holds. Run the push again.",
                    details=self._ociDetails(oci),
                )
            # Not committed: the same chunk again, the same start, length and bytes.
        assert failure is not None
        raise self._gaveUp(
            oci,
            failure,
            f"{self._serviceName} at {self._origin} did not accept chunk {chunk.index} of the upload to "
            f"{oci.subject} after {_MAX_ATTEMPTS} attempts",
        )

    def _uploadState(self, oci: _OciTarget, location: str) -> tuple[int, str]:
        """The upload's committed offset and its `Location`, asked at most three times; never guessed."""
        failure: LumeCliError | _FailedAnswer | None = None
        for _query in range(_MAX_ATTEMPTS):
            answer: Answer | None = None
            try:
                answer = self._ociCall(oci, "GET", location, accept="*/*")
            except ServiceUnreachableError as exc:
                failure = exc
            if answer is None:
                continue
            if answer.status in (200, 204):
                committed = self._parse(answer, oci.subject, oci.slug, _committedOffset)
                return committed, self._followable(oci, answer, current=location)
            if answer.status not in _RETRYABLE_STATUS_CODES:
                raise self._ociStatusError(oci, answer, goneOn404=True)
            failure = _FailedAnswer(answer=answer, goneOn404=True)
        assert failure is not None
        raise self._remaining(oci, failure)

    def _remaining(self, oci: _OciTarget, failure: LumeCliError | _FailedAnswer) -> LumeCliError:
        """What recovery gave up on: a transport failure as it is; a status through the table, read only now."""
        if isinstance(failure, _FailedAnswer):
            return self._ociStatusError(oci, failure.answer, goneOn404=failure.goneOn404)
        return failure

    def _gaveUp(self, oci: _OciTarget, failure: LumeCliError | _FailedAnswer, what: str) -> LumeCliError:
        """`12`, "`what`: <the last failure>"; the table's own `15` (a registry not `active`) unchanged."""
        remaining = self._remaining(oci, failure)
        if remaining.exitCode != ErrorType.dependency.exitCode:
            return remaining
        return makeError(ErrorType.dependency, f"{what}: {remaining.message}", details=self._ociDetails(oci))

    def _closeUpload(self, oci: _OciTarget, location: str, digest: str, chunk: _Chunk) -> None:
        """The closing `PUT ?digest=` with the final chunk; a failed one is settled by `HEAD` on the blob."""
        separator = "&" if "?" in location else "?"
        target = f"{location}{separator}{urlencode({'digest': digest})}"
        failure: LumeCliError | _FailedAnswer | None = None
        refusedSince: float | None = None
        attempt = 0
        while attempt < _MAX_ATTEMPTS:
            answer: Answer | None = None
            try:
                answer = self._ociCall(
                    oci,
                    "PUT",
                    target,
                    rawBody=chunk.payload,
                    contentType=_LAYER_MEDIA_TYPE,
                    accept="*/*",
                    timeoutSeconds=LORE_UPLOAD_TIMEOUT_SECONDS,
                )
            except ServiceUnreachableError as exc:
                failure = exc
            if answer is not None:
                if answer.status == 201:
                    return
                if _isObjectDeletionInProgress(answer):
                    # Refused, not lost: waited out without spending an attempt.
                    refusedSince = self._waitOutObjectDeletion(oci, answer, refusedSince)
                    continue
                if answer.status not in _RETRYABLE_STATUS_CODES:
                    raise self._ociStatusError(oci, answer, goneOn404=True)
                failure = _FailedAnswer(answer=answer, goneOn404=True)
            # A probe that fails transiently is "unknown", not "absent": the
            # next attempt repeats the `PUT`, which LORe takes as the same
            # request.
            probe: Answer | None = None
            try:
                probe = self._ociCall(oci, "HEAD", f"{oci.repositoryPath}/blobs/{digest}", accept="*/*")
            except ServiceUnreachableError as exc:
                failure = exc
            if probe is not None:
                if probe.status == 200:
                    # Finalized; only the answer was lost.
                    return
                if probe.status != 404 and probe.status not in _RETRYABLE_STATUS_CODES:
                    raise self._ociStatusError(oci, probe, goneOn404=False)
                if probe.status != 404:
                    failure = _FailedAnswer(answer=probe, goneOn404=False)
            attempt += 1
        assert failure is not None
        raise self._gaveUp(
            oci,
            failure,
            f"{self._serviceName} at {self._origin} did not finalize {digest} in {oci.subject} after "
            f"{_MAX_ATTEMPTS} attempts",
        )

    def _publishManifest(self, oci: _OciTarget, manifest: bytes, tag: str | None) -> str:
        localDigest = f"sha256:{hashlib.sha256(manifest).hexdigest()}"
        reference = localDigest if tag is None else tag
        refusedSince: float | None = None
        while True:
            answer = self._ociCall(
                oci,
                "PUT",
                f"{oci.repositoryPath}/manifests/{_segment(reference, safe=':')}",
                rawBody=manifest,
                contentType=_MANIFEST_MEDIA_TYPE,
                timeoutSeconds=LORE_UPLOAD_TIMEOUT_SECONDS,
            )
            if not _isObjectDeletionInProgress(answer):
                break
            refusedSince = self._waitOutObjectDeletion(oci, answer, refusedSince)
        if answer.status != 201:
            raise self._ociStatusError(oci, answer, goneOn404=True)
        if answer.dockerContentDigest != localDigest:
            raise self._unusable(
                oci.subject,
                oci.slug,
                f"the manifest's Docker-Content-Digest is {sanitizeDetail(answer.dockerContentDigest or 'absent')}, "
                f"not its digest {localDigest}",
            )
        return localDigest

    def _waitOutObjectDeletion(self, oci: _OciTarget, answer: Answer, refusedSince: float | None) -> float:
        """Sleep before asking again, or `12` naming the code once 900 s have passed since the first refusal."""
        now = self._monotonic()
        since = now if refusedSince is None else refusedSince
        waited = now - since
        if waited >= OBJECT_DELETION_WAIT_BUDGET_SECONDS:
            detail = sanitizeDetail(self.readErrorDetail(answer))
            raise makeError(
                ErrorType.dependency,
                f"{self._serviceName} at {self._origin} still answers {OBJECT_DELETION_IN_PROGRESS} for "
                f"{oci.subject} after {waited:.0f} s: its storage sweep owns an object this push needs. "
                f"Run the push again later ({detail}).",
                details=self._ociDetails(oci, status=409, code=OBJECT_DELETION_IN_PROGRESS),
            )
        delay = min(OBJECT_DELETION_POLL_INTERVAL_SECONDS, OBJECT_DELETION_WAIT_BUDGET_SECONDS - waited)
        _LOG.info(
            f"{oci.subject}: {OBJECT_DELETION_IN_PROGRESS}; asking again in {delay:.0f} s "
            f"(waited {waited:.0f} s of {OBJECT_DELETION_WAIT_BUDGET_SECONDS:.0f} s)"
        )
        self._sleep(delay)
        return since

    def _fileChanged(self, oci: _OciTarget) -> LumeCliError:
        return makeError(
            ErrorType.config,
            f"The file pushed to {oci.subject} changed while it was being pushed; push it again.",
            details=self._ociDetails(oci),
        )

    # -- pull ---------------------------------------------------------------------

    def fetchManifest(self, slug: str, name: str, reference: str) -> FileManifest | ImageManifest:
        """The version's manifest by tag or `sha256:` digest, read from storage and verified, as a file or an image.

        Its bytes must hash to the digest asked for or, for a tag, to the
        `Docker-Content-Digest` of LORe's `307`. `artifactType`
        `application/vnd.lumesof.operator.file.v1` is an operator file
        (`_parseFileManifest`); otherwise it must be an OCI image manifest, a
        config and its layers (`_parseImageManifest`). An image index, or
        anything else, is `12`.
        """
        oci, expected, raw, answer = self._fetchVerifiedManifest(slug, name, reference)
        return self._parse(answer, oci.subject, slug, lambda _a: _parseManifest(expected, raw))

    def fetchFileManifest(self, slug: str, name: str, reference: str) -> FileManifest:
        """`fetchManifest`, for an operator file only: any other manifest is `12`, "not an operator file"."""
        oci, expected, raw, answer = self._fetchVerifiedManifest(slug, name, reference)
        return self._parse(answer, oci.subject, slug, lambda _a: _parseFileManifest(expected, raw))

    def _fetchVerifiedManifest(self, slug: str, name: str, reference: str) -> tuple[_OciTarget, str, bytes, Answer]:
        oci = _OciTarget(slug=slug, name=name)
        answer = self._ociCall(
            oci,
            "GET",
            f"{oci.repositoryPath}/manifests/{_segment(reference, safe=':')}",
            accept=f"{_MANIFEST_MEDIA_TYPE}, {_INDEX_MEDIA_TYPE}",
        )
        if answer.status != 307:
            raise self._ociStatusError(oci, answer, goneOn404=False)
        if _DIGEST_PATTERN.fullmatch(reference):
            expected = reference
        else:
            expected = answer.dockerContentDigest or ""
            if not _DIGEST_PATTERN.fullmatch(expected):
                raise self._unusable(oci.subject, slug, "the redirect carries no Docker-Content-Digest")
        what = f"the manifest of {oci.subject}"
        raw = self._storage.fetchBounded(self, oci, self._redirectTarget(oci, answer), what)
        actual = f"sha256:{hashlib.sha256(raw).hexdigest()}"
        if actual != expected:
            raise self._storageError(oci, f"{what} hashes to {actual}, not {expected}")
        return oci, expected, raw, answer

    def downloadLayer(self, slug: str, name: str, manifest: FileManifest, sink: BinaryIO) -> int:
        """`downloadBlob` for an operator file's one layer."""
        return self.downloadBlob(
            slug, name, BlobDescriptor(digest=manifest.layerDigest, size=manifest.layerSize), sink, what="the layer"
        )

    def downloadBlob(
        self, slug: str, name: str, blob: BlobDescriptor, sink: BinaryIO, *, what: str = "a blob"
    ) -> int:
        """Stream `blob` from storage into `sink`, verified; the bytes written.

        Read in bounded blocks and hashed; reading stops at the first byte past
        `blob.size`, which is never written. Short, long or mismatched is `12`.
        The caller owns `sink` (and removes what it holds on an error).
        """
        oci = _OciTarget(slug=slug, name=name)
        answer = self._ociCall(oci, "GET", f"{oci.repositoryPath}/blobs/{blob.digest}", accept="*/*")
        if answer.status != 307:
            raise self._ociStatusError(oci, answer, goneOn404=False)
        what = f"{what} of {oci.subject}"
        digest = hashlib.sha256()
        written = 0
        response = self._storage.open(self, oci, self._redirectTarget(oci, answer), what)
        try:
            while True:
                remaining = blob.size - written
                block = self._storage.read(self, oci, response, min(_READ_BLOCK_BYTES, remaining + 1), what)
                if not block:
                    break
                if len(block) > remaining:
                    raise self._storageError(oci, f"{what} is longer than its {blob.size} bytes")
                digest.update(block)
                sink.write(block)
                written += len(block)
        finally:
            response.response.close()
        if written != blob.size:
            raise self._storageError(oci, f"{what} is {written} bytes, not {blob.size}")
        actual = f"sha256:{digest.hexdigest()}"
        if actual != blob.digest:
            raise self._storageError(oci, f"{what} hashes to {actual}, not {blob.digest}")
        return written

    def _redirectTarget(self, oci: _OciTarget, answer: Answer) -> str:
        if not answer.location:
            raise self._unusable(oci.subject, oci.slug, "the redirect carries no Location")
        return answer.location

    def _storageError(self, oci: _OciTarget, what: str, **extra: Any) -> LumeCliError:
        return makeError(
            ErrorType.dependency,
            f"Cannot pull {oci.subject}: {what}.",
            details=self._ociDetails(oci, **extra),
        )

    # -- `/v2` requests and their table --------------------------------------------

    def _ociCall(self, oci: _OciTarget, method: str, path: str, **kwargs: Any) -> Answer:
        """`_call` for `oci`; its errors (`ServiceUnreachableError` included) also name the operator."""
        failure: LumeCliError | None = None
        try:
            return self._call(method, path, subject=oci.subject, resourceId=oci.slug, customerIn=None, **kwargs)
        except LumeCliError as exc:
            failure = exc
        raise self._namingOperator(oci, failure)

    def _namingOperator(self, oci: _OciTarget, error: LumeCliError) -> LumeCliError:
        # Only LORe's own errors; the token source's are raised unchanged.
        if error.details is None or self._originDetailKey not in error.details:
            return error
        return dataclasses.replace(error, details={**error.details, "operator": oci.name})

    def _ociDetails(self, oci: _OciTarget, **extra: Any) -> dict[str, Any]:
        return self._details(oci.slug, operator=oci.name, **extra)

    def _ociStatusError(self, oci: _OciTarget, answer: Answer, *, goneOn404: bool) -> LumeCliError:
        """`### Operators`' `/v2` table; `401`, `403`, any other `404` and `5xx` are `ServiceClient`'s rows.

        A `412` or `503` reads the registry (`explainingStatus`): one that is
        not `active` is `15` naming its status. The read's own `15` is raised
        unchanged; any other failure of the read keeps this answer's own row,
        with `registry_read_error` in `details`. LORe answers an upload into such a registry `503`, with
        `BLOB_UPLOAD_INVALID` on the `POST` and `BLOB_UPLOAD_UNKNOWN` on a
        `PATCH`, the closing `PUT` and the state `GET`
        (`storagePlacementFromLoreInstance` refuses it before
        `_placementFromLoreInstance`'s own `412` checks). Built only for
        an error raised now, never for a failure recovery may still retry.
        """
        status = answer.status
        detail = sanitizeDetail(self.readErrorDetail(answer))
        suffix = f": {detail}" if detail else ""
        details = self._ociDetails(oci, status=status)
        if detail:
            details["detail"] = detail
        if status == 404 and goneOn404:
            return makeError(
                ErrorType.dependency,
                f"{self._serviceName} at {self._origin} answered 404 for {oci.subject}{suffix}: {_GONE_MESSAGE}.",
                details=details,
            )
        if status == 400:
            return makeError(
                ErrorType.dependency,
                f"{self._serviceName} at {self._origin} refused a request lumectl built for {oci.subject} "
                f"(status 400){suffix}. This is a lumectl defect, not your input.",
                details=details,
            )
        readError: str | None = None
        if status in (412, 503):
            registryStatus, readError = self.explainingStatus(oci.slug)
            if readError is not None:
                details["registry_read_error"] = readError
            elif registryStatus != _ACTIVE:
                details["registry_status"] = registryStatus
                return makeError(
                    ErrorType.precondition,
                    f"Registry {oci.slug} is {registryStatus}, not active, so {self._serviceName} at "
                    f"{self._origin} refused the request for {oci.subject} (status {status}){suffix}.",
                    details=details,
                )
        if status == 412:
            return makeError(
                ErrorType.dependency,
                f"{self._serviceName} at {self._origin} refused the request for {oci.subject} (status 412){suffix}.",
                details=details,
            )
        if status in (401, 403, 404) or 500 <= status <= 599:
            error = self._namingOperator(oci, self._statusError(answer, subject=oci.subject, resourceId=oci.slug))
            if readError is None:
                return error
            return dataclasses.replace(error, details={**(error.details or {}), "registry_read_error": readError})
        return makeError(
            ErrorType.dependency,
            f"{self._serviceName} at {self._origin} could not answer the request for {oci.subject} "
            f"(status {status}){suffix}.",
            details=details,
        )

    def _followable(self, oci: _OciTarget, answer: Answer, *, current: str | None = None) -> str:
        """The answer's upload `Location` as a path and query on LORe's origin; `current` when it carries none.

        Only `publicOrigin + "/v2/..."` is followed, every time; any other
        origin is `12` (`### Operators`, `Location`).
        """
        location = (answer.location or "").strip()
        if not location:
            if current is not None:
                return current
            raise self._unusable(oci.subject, oci.slug, "the upload answer carries no Location")
        prefix = f"{self._publicOrigin}/v2/"
        usable = (
            location.startswith(prefix)
            and all("\x21" <= character <= "\x7e" for character in location)
            and "#" not in location
        )
        if not usable:
            parts = urlsplit(location) if location.isascii() else None
            where = f"{parts.scheme}://{parts.netloc}" if parts is not None and parts.netloc else "an unusable URL"
            raise makeError(
                ErrorType.dependency,
                f"{self._serviceName} at {self._origin} sent the upload to {oci.subject} to "
                f"{sanitizeDetail(where)}, not to its own origin {self._publicOrigin}; lumectl sends the user "
                "token only there.",
                details=self._ociDetails(oci),
            )
        return location[len(self._publicOrigin):]


# -- the target of an OCI request -----------------------------------------------


@dataclass(frozen=True)
class _OciTarget:
    slug: str
    name: str

    @property
    def subject(self) -> str:
        return _operatorSubject(self.slug, self.name)

    @property
    def repositoryPath(self) -> str:
        return f"/v2/{_segment(self.slug)}/operators/{_segment(self.name)}"


# -- the file, chunk by chunk ---------------------------------------------------


class _ChunkSource:
    def read(self, start: int, length: int) -> bytes:  # pragma: no cover - interface
        raise NotImplementedError


class _BytesSource(_ChunkSource):
    def __init__(self, data: bytes) -> None:
        self._data = data

    def read(self, start: int, length: int) -> bytes:
        return self._data[start : start + length]


class _FileSource(_ChunkSource):
    """The file, read by offset: exactly `length` bytes at `start`, or the push stops."""

    def __init__(self, client: LoreClient, oci: _OciTarget, handle: BinaryIO) -> None:
        self._client = client
        self._oci = oci
        self._handle = handle

    @classmethod
    def open(cls, client: LoreClient, oci: _OciTarget, path: str | os.PathLike[str]) -> _FileSource:
        """The file opened for reading; the caller closes it (`close`).

        Not a `contextlib.contextmanager`: one sets `__traceback__` on the
        exception passing through it, which a frozen `LumeCliError` refuses.
        """
        handle: BinaryIO | None = None
        failure: str | None = None
        try:
            handle = open(path, "rb")  # noqa: SIM115 - closed below
        except OSError as exc:
            failure = exc.strerror or type(exc).__name__
        if handle is None:
            raise makeError(
                ErrorType.config,
                f"Cannot read {printable(os.fspath(path))} to push it to {oci.subject}: {failure}.",
                details=client._ociDetails(oci),
            )
        return cls(client, oci, handle)

    def close(self) -> None:
        self._handle.close()

    def read(self, start: int, length: int) -> bytes:
        payload = b""
        failure: str | None = None
        try:
            self._handle.seek(start)
            payload = self._handle.read(length)
        except OSError as exc:
            failure = exc.strerror or type(exc).__name__
        if failure is not None or len(payload) != length:
            raise self._client._fileChanged(self._oci)
        return payload


def _fileManifestBytes(fileDigest: str, fileSize: int, title: str) -> bytes:
    """`### Operators`, push: byte-stable JSON (sorted keys, no spaces)."""
    manifest = {
        "schemaVersion": 2,
        "mediaType": _MANIFEST_MEDIA_TYPE,
        "artifactType": FILE_ARTIFACT_TYPE,
        "config": {
            "mediaType": _EMPTY_CONFIG_MEDIA_TYPE,
            "digest": EMPTY_CONFIG_DIGEST,
            "size": len(_EMPTY_CONFIG),
        },
        "layers": [
            {
                "mediaType": _LAYER_MEDIA_TYPE,
                "digest": fileDigest,
                "size": fileSize,
                "annotations": {_TITLE_ANNOTATION: title},
            }
        ],
    }
    return json.dumps(manifest, separators=(",", ":"), sort_keys=True).encode("utf-8")


def _isObjectDeletionInProgress(answer: Answer) -> bool:
    if answer.status != 409:
        return False
    payload = jsonObjectOrNone(answer.body)
    errors = None if payload is None else payload.get("errors")
    first = errors[0] if isinstance(errors, list) and errors else None
    return isinstance(first, dict) and first.get("code") == OBJECT_DELETION_IN_PROGRESS


# -- storage ----------------------------------------------------------------------


class _StorageFetcher:
    """A signed storage URL, fetched with no LORe credential.

    Only lumectl's `User-Agent` is set. `https://` through an opener as
    `buildOpener` builds it (the environment's proxy settings; no redirect
    followed); `http://` only to `127.0.0.1` or `localhost`, direct. Messages,
    details and logs name the storage host, never the URL: its query is a
    credential.
    """

    def __init__(self, *, userAgent: str, timeoutSeconds: float) -> None:
        self._userAgent = userAgent
        self._timeoutSeconds = timeoutSeconds
        self._openers: dict[str, urllib.request.OpenerDirector] = {}

    def _opener(self, scheme: str) -> urllib.request.OpenerDirector:
        opener = self._openers.get(scheme)
        if opener is None:
            if scheme == "https":
                opener = buildOpener()
            else:
                opener = buildOpener(urllib.request.ProxyHandler({}))
            self._openers[scheme] = opener
        return opener

    def open(self, client: LoreClient, oci: _OciTarget, url: str, what: str) -> _StorageResponse:
        """The open `200` response for `url`, which the caller closes; anything else is `12`.

        Not a `contextlib.contextmanager`: see `_FileSource.open`.
        """
        scheme, host = _storageOrigin(url)
        if scheme is None:
            raise client._storageError(oci, f"LORe redirected {what} to a URL lumectl does not follow ({host})")
        request = urllib.request.Request(url, headers={"User-Agent": self._userAgent}, method="GET")
        response: Any = None
        status: int | None = None
        failure: str | None = None
        try:
            response = self._opener(scheme).open(request, timeout=self._timeoutSeconds)
            status = response.status
        except urllib.error.HTTPError as exc:
            status = exc.code
            exc.close()
        except (OSError, http.client.HTTPException, ValueError) as exc:
            failure = _describeStorageFailure(exc, self._timeoutSeconds)
        _LOG.debug(f"storage at {host}: GET for {what} -> {status if failure is None else failure}")
        if failure is not None:
            raise client._storageError(oci, f"cannot reach storage at {host} for {what}: {failure}", storage_host=host)
        if status != 200:
            if response is not None:
                response.close()
            raise client._storageError(
                oci, f"storage at {host} answered {status} for {what}", storage_host=host, storage_status=status
            )
        return _StorageResponse(response=response, host=host)

    def read(self, client: LoreClient, oci: _OciTarget, response: _StorageResponse, size: int, what: str) -> bytes:
        block = b""
        failure: str | None = None
        try:
            block = response.response.read(size)
        except (OSError, http.client.HTTPException, ValueError) as exc:
            failure = _describeStorageFailure(exc, self._timeoutSeconds)
        if failure is not None:
            raise client._storageError(
                oci, f"reading {what} from storage at {response.host} failed: {failure}", storage_host=response.host
            )
        return block

    def fetchBounded(self, client: LoreClient, oci: _OciTarget, url: str, what: str) -> bytes:
        """The whole `200` body, at most `MAX_RESPONSE_BYTES`."""
        response = self.open(client, oci, url, what)
        try:
            raw = self.read(client, oci, response, MAX_RESPONSE_BYTES + 1, what)
            # `read(n)` may return short before the end; read until it ends or overflows.
            while len(raw) <= MAX_RESPONSE_BYTES:
                more = self.read(client, oci, response, MAX_RESPONSE_BYTES + 1 - len(raw), what)
                if not more:
                    break
                raw += more
        finally:
            response.response.close()
        if len(raw) > MAX_RESPONSE_BYTES:
            raise client._storageError(oci, f"{what} is larger than {MAX_RESPONSE_BYTES} bytes")
        return raw


@dataclass(frozen=True)
class _StorageResponse:
    response: Any
    host: str


def _storageOrigin(url: str) -> tuple[str | None, str]:
    """`(scheme, host)` for a storage URL lumectl follows, else `(None, a description)`."""
    if not url.isascii() or not all("\x21" <= character <= "\x7e" for character in url):
        return None, "an unusable URL"
    parts = urlsplit(url)
    host = parts.hostname or ""
    if "@" in parts.netloc or not host:
        return None, "an unusable URL"
    if parts.scheme == "https":
        return "https", parts.netloc
    if parts.scheme == "http" and host in ("127.0.0.1", "localhost"):
        return "http", parts.netloc
    return None, sanitizeDetail(f"{parts.scheme}://{parts.netloc}")


def _describeStorageFailure(error: BaseException, timeoutSeconds: float) -> str:
    # By the `URLError`'s reason or the type only, never the text: it can
    # repeat the URL.
    cause = error.reason if isinstance(error, urllib.error.URLError) else error
    if isinstance(cause, TimeoutError):
        return f"no answer within {timeoutSeconds:g} seconds"
    return type(cause).__name__ if isinstance(cause, BaseException) else "URLError"


# -- reading bodies ------------------------------------------------------------------


def _registrySubject(slug: str) -> str:
    return f"registry {slug}"


def _operatorSubject(slug: str, name: str) -> str:
    return f"operator {slug}/{name}"


def _jobSubject(slug: str, name: str) -> str:
    return f"job {slug}/jobs/{name}"


def _segment(value: str, *, safe: str = "") -> str:
    if not value:
        raise makeError(ErrorType.validation, "A registry, operator or reference name is required.")
    return quote(value, safe=safe)


def _instancePath(slug: str) -> str:
    return f"{INSTANCES_PATH}/{_segment(slug)}"


def _bodyCode(answer: Answer) -> str | None:
    payload = jsonObjectOrNone(answer.body)
    code = None if payload is None else payload.get("code")
    return code if isinstance(code, str) else None


def _bodyError(answer: Answer) -> str | None:
    """A management refusal's `error` slug (`_listingRefusal`'s body), or `None`."""
    payload = jsonObjectOrNone(answer.body)
    code = None if payload is None else payload.get("error")
    return code if isinstance(code, str) and code else None


def _parseRemoved(answer: Answer, nameKey: str, removedKey: str) -> str:
    where = "the delete's answer"
    removed = expectObject(jsonValue(answer), where)
    expectString(removed, nameKey, where)
    return expectString(removed, removedKey, where)


def _expectInt(source: dict[str, Any], key: str, where: str) -> int:
    value = source.get(key)
    if isinstance(value, bool) or not isinstance(value, int):
        raise Malformed(f"{where} has no integer {key}")
    return value


def _enumName(source: dict[str, Any], key: str, where: str, names: dict[int, str]) -> str | int:
    value = _expectInt(source, key, where)
    return names.get(value, value)


def _parseInstance(value: Any) -> LoreInstance:
    where = "a registry"
    instance = expectObject(value, where)
    return LoreInstance(
        id=expectString(instance, "lore_instance_id", where),
        name=expectString(instance, "slug", where),
        organizationId=expectString(instance, "organization_id", where),
        connectionId=expectString(instance, "cloud_connection_id", where),
        storageBackend=_enumName(instance, "storage_backend", where, STORAGE_BACKEND_NAMES),
        region=expectString(instance, "cloud_region", where),
        bucket=expectString(instance, "storage_container_or_bucket", where),
        status=_enumName(instance, "status", where, INSTANCE_STATUS_NAMES),
        createdByUserId=expectString(instance, "created_by_user_id", where),
        createdAtUnix=_expectInt(instance, "created_at_unix", where),
        updatedAtUnix=_expectInt(instance, "updated_at_unix", where),
    )


def _parseInstanceRef(answer: Answer) -> LoreInstanceRef:
    where = "the operation"
    operation = expectObject(jsonValue(answer), where)
    return LoreInstanceRef(
        id=expectString(operation, "lore_instance_id", where),
        name=expectString(operation, "lore_instance_slug", where),
    )


def _parseOperator(value: Any) -> LoreOperator:
    where = "an operator"
    operator = expectObject(value, where)
    return LoreOperator(
        id=expectString(operator, "operator_id", where),
        name=expectString(operator, "operator_name", where),
        createdAtUnix=_expectInt(operator, "created_at_unix", where),
        updatedAtUnix=_expectInt(operator, "updated_at_unix", where),
    )


def _parseVersion(value: Any) -> LoreOperatorVersion:
    where = "a version"
    version = expectObject(value, where)
    tags = version.get("tags")
    if not isinstance(tags, list) or not all(isinstance(tag, str) for tag in tags):
        raise Malformed(f"{where} has no list of string tags")
    return LoreOperatorVersion(
        digest=expectString(version, "digest", where),
        size=_expectInt(version, "size_bytes", where),
        tags=tuple(tags),
        createdAtUnix=_expectInt(version, "created_at_unix", where),
    )


def _parseVersions(answer: Answer) -> list[LoreOperatorVersion]:
    return [_parseVersion(item) for item in _pageItems(answer, "versions")]


def _parseJob(value: Any) -> LoreJob:
    where = "a job"
    job = expectObject(value, where)
    return LoreJob(
        id=expectString(job, "job_id", where),
        name=expectString(job, "job_name", where),
        createdAtUnix=_expectInt(job, "created_at_unix", where),
        updatedAtUnix=_expectInt(job, "updated_at_unix", where),
    )


def _parseJobVersions(answer: Answer) -> list[LoreJobVersion]:
    # A job version's body is an operator version's (`_async_handleGetRepository`).
    return [
        LoreJobVersion(digest=v.digest, size=v.size, tags=v.tags, createdAtUnix=v.createdAtUnix)
        for v in _parseVersions(answer)
    ]


def _pageItems(answer: Answer, key: str) -> list[Any]:
    page = expectObject(jsonValue(answer), "the page")
    items = page.get(key)
    if not isinstance(items, list):
        raise Malformed(f"the page has no {key} list")
    return items


def _nextPageToken(answer: Answer) -> str:
    page = expectObject(jsonValue(answer), "the page")
    token = page.get("next_page_token", "")
    if not isinstance(token, str):
        raise Malformed("the page has a next_page_token that is not a string")
    return token


def _committedOffset(answer: Answer) -> int:
    """`Range: 0-<n>` -> `n + 1`; `0-0` and an absent `Range` -> `0` (`_confirmedOffsetFromRange`)."""
    if answer.range is None:
        return 0
    match = _RANGE_PATTERN.fullmatch(answer.range.strip())
    if match is None:
        raise Malformed("the upload state's Range is not 0-<n>")
    last = int(match.group(1))
    return last + 1 if last > 0 else 0


def _parseManifest(digest: str, raw: bytes) -> FileManifest | ImageManifest:
    manifest = expectObject(_loadManifest(raw), "the manifest")
    if manifest.get("artifactType") == FILE_ARTIFACT_TYPE:
        return _parseFileManifest(digest, raw)
    return _parseImageManifest(digest, manifest, raw)


def _parseFileManifest(digest: str, raw: bytes) -> FileManifest:
    where = "the manifest"
    manifest = expectObject(_loadManifest(raw), where)
    if manifest.get("artifactType") != FILE_ARTIFACT_TYPE:
        raise Malformed(f"{where} is not an operator file (its artifactType is not {FILE_ARTIFACT_TYPE})")
    layers = manifest.get("layers")
    if not isinstance(layers, list) or len(layers) != 1:
        raise Malformed(f"{where} does not have exactly one layer")
    layer = _parseDescriptor(layers[0], "the layer")
    return FileManifest(digest=digest, layerDigest=layer.digest, layerSize=layer.size, raw=raw)


def _parseImageManifest(digest: str, manifest: dict[str, Any], raw: bytes) -> ImageManifest:
    """An OCI image manifest: a config descriptor and a list of layer descriptors, each `sha256:` with a size."""
    mediaType = manifest.get("mediaType")
    if mediaType == _INDEX_MEDIA_TYPE:
        raise Malformed("the manifest is an image index; lumectl pulls an image with one manifest")
    if mediaType != _MANIFEST_MEDIA_TYPE:
        raise Malformed(f"the manifest's mediaType is not {_MANIFEST_MEDIA_TYPE}")
    layers = manifest.get("layers")
    if not isinstance(layers, list):
        raise Malformed("the image manifest has no list of layers")
    blobs = [_parseDescriptor(manifest.get("config"), "the config")]
    blobs.extend(_parseDescriptor(layer, f"layer {index}") for index, layer in enumerate(layers))
    return ImageManifest(digest=digest, blobs=tuple(blobs), raw=raw)


def _parseDescriptor(value: Any, where: str) -> BlobDescriptor:
    descriptor = expectObject(value, where)
    blobDigest = expectString(descriptor, "digest", where)
    if not _DIGEST_PATTERN.fullmatch(blobDigest):
        raise Malformed(f"{where}'s digest is not sha256:<64 hex>")
    size = _expectInt(descriptor, "size", where)
    if size < 0:
        raise Malformed(f"{where}'s size is negative")
    return BlobDescriptor(digest=blobDigest, size=size)


def _loadManifest(raw: bytes) -> Any:
    try:
        return json.loads(raw)
    except (ValueError, RecursionError):
        pass
    raise Malformed("the manifest is not JSON")
