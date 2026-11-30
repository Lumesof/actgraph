"""An async OCI distribution (`/v2`) client for any registry.

It checks access (`GET /v2/`), asks whether a blob exists (`HEAD`), uploads a
blob in chunks, fetches a blob, and pushes and fetches manifests
(lumesof/OPERATOR_IMAGE_BUILD_DESIGN.md section 6.1).

Auth: with `username` and `password`, every request to the registry carries
Basic auth. When the registry answers 401 with `WWW-Authenticate: Bearer ...`,
the client fetches a token from the challenge's realm, caches it per scope, and
sends the request again once with the token. A second 401 is final. Only
requests to the registry's own origin (scheme, host and port of `baseUrl`)
carry these credentials. An upload Location on another origin, such as a
storage host, gets no Authorization header, and a 401 from it gets no token
exchange.

Chunked upload: `POST` opens a session, one `PATCH` sends each chunk but the
last, and `PUT` sends the last chunk with the digest. Chunk boundaries come from
`StreamChunker`, so a retry resends identical bytes. A blob smaller than one
chunk goes out as `POST` then `PUT`. The `Location` of the `POST` answer names
the session; later answers may move it, and the client always uses the latest.

A failed `PATCH` is ambiguous: the bytes may have landed with only the response
lost. The client asks the session state with a `GET` on the latest Location, as
given (host, path and query), and reads the `Range` the registry reports. A
confirmed offset at the chunk's end means the chunk landed; inside the chunk,
only the missing tail is sent, with a `Content-Range` (`distribution` keeps the
bytes of a request cut off mid-body;
every `PATCH` names its range, so a send at the wrong offset is refused with
`416`, which is reconciled like a lost response: the state is asked again);
outside the chunk is an error, because the client no longer holds those bytes.
An answer without a usable `Range` is an error too. A chunk is never resent
without an answer from that query. Per chunk there are at most `maxAttempts`
appends, and after each failed append at most `maxAttempts` state queries.

A failed final `PUT` is reconciled with a `HEAD` on the blob: a blob present
under its digest means the upload is done. Otherwise the client asks the session
state and the next `PUT` sends only the bytes the session lacks, at the Location
the state answer gives; this also follows a probe that failed transiently, and
a `416` on the `PUT`. A session that is gone ends the upload.

408, 429, 500, 502, 503, 504 and transport failures are retried at once,
without sleeping. A `409` with the error code `object_deletion_in_progress` is
waited out, outside the attempt budget: polled every 10 s for at most 900 s.

A failed upload leaves its session on the registry, which expires it. The
source is read on the event loop one chunk at a time, so it should be a local
file or an in-memory buffer.
"""

from __future__ import annotations

import asyncio
import base64
from collections.abc import Awaitable, Callable, Coroutine
from dataclasses import dataclass
import hashlib
import io
import json
import logging
import re
import threading
from typing import Any, BinaryIO, TypeVar
import urllib.parse

import httpx

from lumecode.base.python.chunking.chunker import Chunk, StreamChunker

logger = logging.getLogger(__name__)

# The chunker's own default stays 4 MiB. 8 MiB is above GCS's 256 KiB and ECR's
# 5 MiB minimum for a non-final chunk and under Cloud Run's 32 MiB request cap.
DEFAULT_CHUNK_SIZE_BYTES = 8 * 1024 * 1024

STAGE_CHECK_ACCESS = "check_access"
STAGE_FETCH_TOKEN = "fetch_token"
STAGE_PROBE_BLOB = "probe_blob"
STAGE_CREATE_SESSION = "create_upload_session"
STAGE_APPEND_CHUNK = "append_chunk"
STAGE_SESSION_STATE = "read_session_state"
STAGE_FINALIZE = "finalize_upload"
STAGE_FETCH_BLOB = "fetch_blob"
STAGE_PUSH_MANIFEST = "push_manifest"
STAGE_FETCH_MANIFEST = "fetch_manifest"

# The statuses that mean "try again later", not "this request is wrong".
_RETRYABLE_STATUS_CODES = frozenset({408, 429, 500, 502, 503, 504})

# LORe sends this `409` code while its storage sweep owns the object; it is waited out.
OBJECT_DELETION_IN_PROGRESS_ERROR_CODE = "object_deletion_in_progress"

# Three sweep ticks of 300 s: a tick drains a bounded batch, so an object can wait
# behind earlier batches.
OBJECT_DELETION_WAIT_BUDGET_SECONDS = 900.0
OBJECT_DELETION_POLL_INTERVAL_SECONDS = 10.0

DEFAULT_MAX_ATTEMPTS = 3

# Reads and writes get long enough for one 8 MiB chunk on a slow link; a host
# that does not answer fails the connect within 10 s.
_REQUEST_TIMEOUT = httpx.Timeout(300.0, connect=10.0)

# The longest part of a response body kept in an error.
_ERROR_BODY_LIMIT = 400

OCI_MANIFEST_MEDIA_TYPE = "application/vnd.oci.image.manifest.v1+json"
OCI_INDEX_MEDIA_TYPE = "application/vnd.oci.image.index.v1+json"
DOCKER_MANIFEST_LIST_MEDIA_TYPE = "application/vnd.docker.distribution.manifest.list.v2+json"
DOCKER_MANIFEST_MEDIA_TYPE = "application/vnd.docker.distribution.manifest.v2+json"

# The manifest media types `async_fetchManifest` accepts.
_MANIFEST_ACCEPT = ", ".join(
    [OCI_INDEX_MEDIA_TYPE, OCI_MANIFEST_MEDIA_TYPE, DOCKER_MANIFEST_LIST_MEDIA_TYPE, DOCKER_MANIFEST_MEDIA_TYPE]
)

_CHALLENGE_PARAM = re.compile(r'(\w+)\s*=\s*"([^"]*)"')

_T = TypeVar("_T")


class RegistryError(Exception):
    """A registry request failed.

    `stage` names the step, `method` and `url` the request, `status` the HTTP
    status (0 when no answer arrived), and `body` the start of the response body.
    `errorCode` is the first `errors[].code` of an OCI error body, or "".
    """

    def __init__(
        self,
        *,
        stage: str,
        method: str,
        url: str,
        status: int,
        body: str = "",
        detail: str = "",
    ) -> None:
        self.stage = stage
        self.method = method
        self.url = url
        self.status = status
        self.body = body[:_ERROR_BODY_LIMIT]
        self.detail = detail
        self.errorCode = _registryErrorCode(body)
        parts = [f"{stage}: {method} {url}"]
        if detail:
            parts.append(detail)
        parts.append(f"status {status}")
        if self.body:
            parts.append(self.body)
        super().__init__(": ".join(parts))


@dataclass(frozen=True)
class UploadResult:
    """What `async_uploadBlob` sent: the bytes read from the source, and in how many chunks.

    An empty source is one chunk of 0 bytes, sent on the closing `PUT`.
    """

    sizeBytes: int
    chunkCount: int


@dataclass(frozen=True)
class _BearerChallenge:
    realm: str
    service: str
    scope: str


class RegistryClient:
    """Talks to one registry at `baseUrl` (`http://` or `https://`, host, optional port)."""

    def __init__(
        self,
        baseUrl: str,
        *,
        username: str | None = None,
        password: str | None = None,
        chunkSizeBytes: int = DEFAULT_CHUNK_SIZE_BYTES,
        httpClient: httpx.AsyncClient | None = None,
        maxAttempts: int = DEFAULT_MAX_ATTEMPTS,
        deletionWaitBudgetSeconds: float = OBJECT_DELETION_WAIT_BUDGET_SECONDS,
        deletionPollIntervalSeconds: float = OBJECT_DELETION_POLL_INTERVAL_SECONDS,
        sleepFn: Callable[[float], Awaitable[None]] = asyncio.sleep,
    ) -> None:
        self._baseUrl = _normalizeBaseUrl(baseUrl)
        if (username is None) != (password is None):
            raise ValueError("username and password must be given together or not at all")
        self._basicAuthorization = None
        if username is not None:
            credential = base64.b64encode(f"{username}:{password}".encode("utf-8")).decode("ascii")
            self._basicAuthorization = f"Basic {credential}"
        self._chunkSizeBytes = chunkSizeBytes
        self._ownsHttpClient = httpClient is None
        self._httpClient = httpClient or httpx.AsyncClient(timeout=_REQUEST_TIMEOUT)
        self._maxAttempts = max(1, maxAttempts)
        self._deletionWaitBudgetSeconds = max(0.0, deletionWaitBudgetSeconds)
        # A non-positive interval would poll as fast as the server answers.
        self._deletionPollIntervalSeconds = max(1.0, deletionPollIntervalSeconds)
        self._sleepFn = sleepFn
        self._tokenByScope: dict[str, str] = {}
        # The scope whose token a repository's requests carry ("" for `/v2/`).
        self._scopeByRepository: dict[str, str] = {}

    @property
    def baseUrl(self) -> str:
        return self._baseUrl

    async def __aenter__(self) -> RegistryClient:
        return self

    async def __aexit__(self, *excInfo: object) -> None:
        await self.async_close()

    async def async_close(self) -> None:
        """Close the HTTP client when this client created it."""
        if self._ownsHttpClient:
            await self._httpClient.aclose()

    async def async_checkAccess(self) -> None:
        """Send `GET /v2/` with the credentials; raise unless the registry answers 200."""
        url = f"{self._baseUrl}/v2/"
        response = await self._async_send(stage=STAGE_CHECK_ACCESS, method="GET", url=url, repository=None)
        if response.status_code in (401, 403):
            raise _responseError(STAGE_CHECK_ACCESS, response, "the registry refused the credentials")
        if response.status_code != 200:
            raise _responseError(STAGE_CHECK_ACCESS, response, f"the registry at {url} did not answer 200")

    async def async_blobExists(self, *, repository: str, digest: str) -> bool:
        """Whether the registry holds blob `digest` in `repository`."""
        response = await self._async_send(
            stage=STAGE_PROBE_BLOB,
            method="HEAD",
            url=f"{self._baseUrl}/v2/{repository}/blobs/{digest}",
            repository=repository,
        )
        _requireStatus(response, expected={200, 404}, stage=STAGE_PROBE_BLOB, detail=f"{repository} {digest}")
        return response.status_code == 200

    async def async_uploadBlob(self, *, repository: str, digest: str, source: BinaryIO | bytes) -> UploadResult:
        """Upload `source` in chunks as blob `digest` in `repository`.

        The source is read to its end before the final `PUT`, and a source that
        does not hash to `digest` fails before that `PUT`. It does not ask whether
        the blob is already there; call `async_blobExists` for that.
        """
        if isinstance(source, (bytes, bytearray, memoryview)):
            source = io.BytesIO(bytes(source))
        chunker = StreamChunker(source, chunkSizeBytes=self._chunkSizeBytes)
        location = await self._async_createSession(repository)

        # The last chunk travels on the `PUT` with the digest, which is only known
        # once the whole source has been read.
        finalChunk: Chunk | None = None
        chunkCount = 0
        for chunk in chunker.chunks():
            chunkCount += 1
            if chunk.isFinal:
                finalChunk = chunk
                continue
            location = await self._async_appendChunkReconciling(location=location, chunk=chunk, repository=repository)
        if finalChunk is None:
            # The chunker always ends with a final chunk, even for an empty source.
            raise RegistryError(
                stage=STAGE_FINALIZE, method="PUT", url=location, status=0, detail="the chunker produced no final chunk"
            )
        actualDigest = chunker.digest()
        if actualDigest != digest:
            raise RegistryError(
                stage=STAGE_FINALIZE,
                method="PUT",
                url=location,
                status=0,
                detail=f"the source hashed to {actualDigest}, but the caller gave {digest}",
            )
        await self._async_finalizeReconciling(location=location, chunk=finalChunk, digest=digest, repository=repository)
        return UploadResult(sizeBytes=chunker.totalBytesRead(), chunkCount=chunkCount)

    async def async_fetchBlob(self, *, repository: str, digest: str) -> bytes:
        """Return blob `digest` from `repository`, following redirects, checked against the digest.

        Errors name the URL asked for, never the redirect target, which can be a
        signed storage URL.
        """
        response = await self._async_send(
            stage=STAGE_FETCH_BLOB,
            method="GET",
            url=f"{self._baseUrl}/v2/{repository}/blobs/{digest}",
            repository=repository,
            followRedirects=True,
        )
        _requireStatus(response, expected={200}, stage=STAGE_FETCH_BLOB, detail=f"{repository} {digest}")
        body = response.content
        actual = _sha256Digest(body)
        if digest.startswith("sha256:") and actual != digest:
            raise _responseError(STAGE_FETCH_BLOB, response, f"the blob hashed to {actual}, expected {digest}")
        return body

    async def async_pushManifest(
        self, *, repository: str, reference: str, manifestBytes: bytes, mediaType: str
    ) -> str:
        """Put a manifest at `reference` (a tag or digest) and return its digest.

        The registry's `Docker-Content-Digest`, when sent, must equal the sha256 of
        `manifestBytes`.
        """
        url = f"{self._baseUrl}/v2/{repository}/manifests/{reference}"
        waitedSeconds = 0.0
        while True:
            response = await self._async_send(
                stage=STAGE_PUSH_MANIFEST,
                method="PUT",
                url=url,
                repository=repository,
                headers={"Content-Type": mediaType},
                content=manifestBytes,
            )
            try:
                _requireStatus(
                    response, expected={201, 202}, stage=STAGE_PUSH_MANIFEST, detail=f"{repository}:{reference}"
                )
                break
            except RegistryError as exc:
                # Pushing the same manifest again is idempotent, so only this wait
                # is retried; every other failure is final.
                if not _isObjectDeletionInProgress(exc):
                    raise
                waitedSeconds = await self._async_waitOutObjectDeletion(
                    exc, subject=f"manifest {repository}:{reference}", waitedSeconds=waitedSeconds
                )
        expected = _sha256Digest(manifestBytes)
        returned = response.headers.get("Docker-Content-Digest")
        if returned is not None and returned != expected:
            raise _responseError(STAGE_PUSH_MANIFEST, response, f"the registry digest is {returned}, expected {expected}")
        return expected

    async def async_fetchManifest(self, *, repository: str, reference: str) -> tuple[bytes, str, str]:
        """Return `(bytes, mediaType, digest)` of the manifest at `reference`, as served.

        A digest reference, and the registry's `Docker-Content-Digest`, must match
        the sha256 of the bytes.
        """
        response = await self._async_send(
            stage=STAGE_FETCH_MANIFEST,
            method="GET",
            url=f"{self._baseUrl}/v2/{repository}/manifests/{reference}",
            repository=repository,
            headers={"Accept": _MANIFEST_ACCEPT},
        )
        _requireStatus(response, expected={200}, stage=STAGE_FETCH_MANIFEST, detail=f"{repository}:{reference}")
        body = response.content
        digest = _sha256Digest(body)
        returned = response.headers.get("Docker-Content-Digest")
        if returned is not None and returned != digest:
            raise _responseError(STAGE_FETCH_MANIFEST, response, f"the registry digest is {returned}, bytes are {digest}")
        if reference.startswith("sha256:") and reference != digest:
            raise _responseError(STAGE_FETCH_MANIFEST, response, f"the manifest digest is {digest}, expected {reference}")
        try:
            declared = json.loads(body).get("mediaType")
        except (ValueError, AttributeError):
            declared = None
        if isinstance(declared, str) and declared:
            mediaType = declared
        else:
            mediaType = response.headers.get("Content-Type", "").split(";")[0].strip()
        return body, mediaType, digest

    # Requests and auth.

    async def _async_send(
        self,
        *,
        stage: str,
        method: str,
        url: str | httpx.URL,
        repository: str | None,
        headers: dict[str, str] | None = None,
        content: bytes | None = None,
        followRedirects: bool = False,
    ) -> httpx.Response:
        """Send one request with the current credentials, doing the token exchange on a Bearer challenge.

        A request to another origin than the registry's goes out without
        credentials and its answer is returned as is. A transport failure raises
        `RegistryError` with status 0.
        """
        if not self._isRegistryOrigin(url):
            return await self._async_sendOnce(stage, method, url, headers, content, None, followRedirects)
        repositoryKey = repository or ""
        authorization = self._authorizationFor(repositoryKey)
        response = await self._async_sendOnce(
            stage, method, url, headers, content, authorization, followRedirects
        )
        if response.status_code != 401:
            return response
        challenge = _bearerChallenge(response.headers.get("WWW-Authenticate", ""))
        if challenge is None:
            return response
        scope = challenge.scope or (f"repository:{repository}:pull,push" if repository else "")
        token = self._tokenByScope.get(scope)
        if token is None or authorization == f"Bearer {token}":
            # No token yet, or the cached one was just refused.
            token = await self._async_fetchToken(challenge, scope)
            self._tokenByScope[scope] = token
        self._scopeByRepository[repositoryKey] = scope
        return await self._async_sendOnce(
            stage, method, url, headers, content, f"Bearer {token}", followRedirects
        )

    def _isRegistryOrigin(self, url: str | httpx.URL) -> bool:
        """Whether `url` has the scheme, host and port of `baseUrl`."""
        return _origin(httpx.URL(url)) == _origin(httpx.URL(self._baseUrl))

    def _authorizationFor(self, repositoryKey: str) -> str | None:
        scope = self._scopeByRepository.get(repositoryKey)
        if scope is not None and scope in self._tokenByScope:
            return f"Bearer {self._tokenByScope[scope]}"
        return self._basicAuthorization

    async def _async_sendOnce(
        self,
        stage: str,
        method: str,
        url: str | httpx.URL,
        headers: dict[str, str] | None,
        content: bytes | None,
        authorization: str | None,
        followRedirects: bool,
    ) -> httpx.Response:
        requestHeaders = dict(headers or {})
        if authorization is not None:
            requestHeaders["Authorization"] = authorization
        try:
            return await self._httpClient.request(
                method, url, headers=requestHeaders, content=content, follow_redirects=followRedirects
            )
        except httpx.TransportError as exc:
            raise RegistryError(
                stage=stage, method=method, url=str(url), status=0, body=str(exc), detail="transport failure"
            ) from exc

    async def _async_fetchToken(self, challenge: _BearerChallenge, scope: str) -> str:
        params = {}
        if challenge.service:
            params["service"] = challenge.service
        if scope:
            params["scope"] = scope
        url = httpx.URL(challenge.realm).copy_merge_params(params)
        logger.info(f"fetching a registry token from {challenge.realm} for scope {scope!r}")
        response = await self._async_sendOnce(
            STAGE_FETCH_TOKEN, "GET", url, None, None, self._basicAuthorization, False
        )
        if response.status_code in (401, 403):
            raise _responseError(STAGE_FETCH_TOKEN, response, "the registry refused the credentials")
        _requireStatus(response, expected={200}, stage=STAGE_FETCH_TOKEN, detail=f"scope {scope!r}")
        try:
            parsed = response.json()
        except ValueError:
            parsed = None
        token = None
        if isinstance(parsed, dict):
            token = parsed.get("token") or parsed.get("access_token")
        if not isinstance(token, str) or not token:
            # The body is left out: it is a token response.
            raise RegistryError(
                stage=STAGE_FETCH_TOKEN,
                method="GET",
                url=str(url),
                status=response.status_code,
                detail="the token response carried no token or access_token",
            )
        return token

    # Upload.

    def _resolve(self, location: str) -> str:
        """An upload Location may be relative to the registry."""
        return str(httpx.URL(self._baseUrl).join(location))

    async def _async_createSession(self, repository: str) -> str:
        """Open an upload session and return its resolved Location."""
        response = await self._async_send(
            stage=STAGE_CREATE_SESSION,
            method="POST",
            url=f"{self._baseUrl}/v2/{repository}/blobs/uploads/",
            repository=repository,
        )
        _requireStatus(response, expected={202}, stage=STAGE_CREATE_SESSION, detail=f"repository {repository}")
        location = response.headers.get("Location", "").strip()
        if not location:
            raise _responseError(STAGE_CREATE_SESSION, response, "the upload session response carried no Location header")
        return self._resolve(location)

    async def _async_appendChunk(self, *, location: str, chunk: Chunk, fromOffset: int, repository: str) -> str:
        """Send the chunk's bytes from `fromOffset` on, with their `Content-Range`.

        Every `PATCH` names its range, so `distribution` refuses a send at the
        wrong offset with `416` and does not add the bytes twice. The caller
        treats a `416` like a lost response: it asks the session state again.
        """
        payload = chunk.payload[fromOffset - chunk.startOffset :]
        contentRange = f"{fromOffset}-{chunk.endOffset - 1}"
        # LORe's `/v2` reads no `Content-Range`, so the header changes nothing there.
        headers = {"Content-Type": "application/octet-stream", "Content-Range": contentRange}
        response = await self._async_send(
            stage=STAGE_APPEND_CHUNK,
            method="PATCH",
            url=location,
            repository=repository,
            headers=headers,
            content=payload,
        )
        _requireStatus(
            response,
            expected={202, 204},
            stage=STAGE_APPEND_CHUNK,
            detail=f"chunk {chunk.index} at offset {fromOffset} (Content-Range {contentRange}, {len(payload)} bytes)",
        )
        # A registry may hand back a new location per chunk. An empty header keeps
        # the current one.
        newLocation = response.headers.get("Location", "").strip()
        return self._resolve(newLocation) if newLocation else location

    async def _async_appendChunkReconciling(self, *, location: str, chunk: Chunk, repository: str) -> str:
        """Append a chunk; after a failed attempt, ask the session where it stands.

        The next attempt sends the bytes from the confirmed offset on: the whole
        chunk at its start, the tail when the offset is inside it. The last failed
        attempt is reconciled too, so a chunk that landed with its response lost
        is not reported as failed.
        """
        lastFailure: RegistryError | None = None
        fromOffset = chunk.startOffset
        for _attempt in range(self._maxAttempts):
            try:
                return await self._async_appendChunk(
                    location=location, chunk=chunk, fromOffset=fromOffset, repository=repository
                )
            except RegistryError as exc:
                if not _isRetryableUploadSend(exc):
                    raise
                lastFailure = exc
            confirmedOffset, reportedLocation = await self._async_sessionStateWithRetry(
                repository=repository, location=location
            )
            location = reportedLocation or location
            if confirmedOffset == chunk.endOffset:
                # The chunk landed; only the response was lost.
                return location
            if not chunk.startOffset <= confirmedOffset < chunk.endOffset:
                raise RegistryError(
                    stage=STAGE_APPEND_CHUNK,
                    method="PATCH",
                    url=location,
                    status=lastFailure.status,
                    detail=(
                        f"the session confirmed offset {confirmedOffset}, outside chunk {chunk.index} "
                        f"({chunk.startOffset} to {chunk.endOffset}); this client no longer holds the "
                        "bytes it would need"
                    ),
                ) from lastFailure
            fromOffset = confirmedOffset
        assert lastFailure is not None
        raise RegistryError(
            stage=STAGE_APPEND_CHUNK,
            method="PATCH",
            url=location,
            status=lastFailure.status,
            detail=(
                f"chunk {chunk.index} was not accepted after {self._maxAttempts} attempts, the last sent from "
                f"offset {fromOffset}; last failure: {lastFailure}"
            ),
        ) from lastFailure

    async def _async_sessionStateWithRetry(self, *, repository: str, location: str) -> tuple[int, str]:
        """Ask the session state, asking again after a transient failure.

        Returns only with an answer, so the caller never resends without the
        confirmed offset.
        """
        lastFailure: RegistryError | None = None
        for _attempt in range(self._maxAttempts):
            try:
                return await self._async_sessionState(repository=repository, location=location)
            except RegistryError as exc:
                if not _isRetryable(exc):
                    raise
                lastFailure = exc
        assert lastFailure is not None
        raise lastFailure

    async def _async_sessionState(self, *, repository: str, location: str) -> tuple[int, str]:
        """The offset the registry confirmed, and the location to continue at.

        The request goes to the latest Location as given: its host, path and
        query. A registry may keep the upload's state in that query.
        """
        response = await self._async_send(stage=STAGE_SESSION_STATE, method="GET", url=location, repository=repository)
        _requireStatus(response, expected={200, 204}, stage=STAGE_SESSION_STATE, detail="upload session state")
        confirmedOffset = _confirmedOffsetFromRange(response.headers.get("Range", ""))
        if confirmedOffset is None:
            # Without the offset, a resend could append bytes the registry holds.
            raise _responseError(
                STAGE_SESSION_STATE, response, "the upload session answer carried no usable Range header"
            )
        reportedLocation = response.headers.get("Location", "").strip()
        return confirmedOffset, self._resolve(reportedLocation) if reportedLocation else ""

    async def _async_finalize(
        self, *, location: str, chunk: Chunk, fromOffset: int, digest: str, repository: str
    ) -> None:
        payload = chunk.payload[fromOffset - chunk.startOffset :]
        # Merged into the Location's own query: `distribution` keeps `_state` there
        # and refuses a PUT without it.
        response = await self._async_send(
            stage=STAGE_FINALIZE,
            method="PUT",
            url=httpx.URL(location).copy_merge_params({"digest": digest}),
            repository=repository,
            headers={"Content-Type": "application/octet-stream"},
            content=payload,
        )
        _requireStatus(
            response,
            expected={201, 202, 204},
            stage=STAGE_FINALIZE,
            detail=f"{digest} with a {len(payload)}-byte closing request from offset {fromOffset}",
        )

    async def _async_finalizeReconciling(self, *, location: str, chunk: Chunk, digest: str, repository: str) -> None:
        """Finalize; after each transient failure, probe the blob to see whether it landed.

        When the probe does not show the blob (absent, or the probe failed
        transiently) and another attempt remains, the session state says which
        bytes the next `PUT` sends and where. `distribution` keeps the bytes of a
        `PUT` cut off mid-body, so sending the whole chunk again would add them
        twice and fail on the digest.
        """
        lastFailure: RegistryError | None = None
        waitedSeconds = 0.0
        attempt = 0
        fromOffset = chunk.startOffset
        while attempt < self._maxAttempts:
            try:
                await self._async_finalize(
                    location=location, chunk=chunk, fromOffset=fromOffset, digest=digest, repository=repository
                )
                return
            except RegistryError as exc:
                if _isObjectDeletionInProgress(exc):
                    # Refused, not lost: wait without spending an attempt.
                    waitedSeconds = await self._async_waitOutObjectDeletion(
                        exc, subject=f"blob {digest}", waitedSeconds=waitedSeconds
                    )
                    continue
                if not _isRetryableUploadSend(exc):
                    raise
                lastFailure = exc
            probeAnswered = True
            try:
                present = await self.async_blobExists(repository=repository, digest=digest)
            except RegistryError as exc:
                if not _isRetryable(exc):
                    raise
                lastFailure = exc
                probeAnswered = False
                present = False
            if present:
                # The registry finalized it; only the response was lost.
                return
            attempt += 1
            if attempt >= self._maxAttempts:
                break
            try:
                confirmedOffset, reportedLocation = await self._async_sessionStateWithRetry(
                    repository=repository, location=location
                )
            except RegistryError as exc:
                if exc.status != 404:
                    raise
                # A committed upload has no session. When the probe did not
                # answer, ask it once more before calling the session gone.
                if not probeAnswered and await self.async_blobExists(repository=repository, digest=digest):
                    return
                raise RegistryError(
                    stage=STAGE_FINALIZE,
                    method=exc.method,
                    url=exc.url,
                    status=exc.status,
                    body=exc.body,
                    detail=f"{digest}: the upload session is gone and the blob is not in the registry",
                ) from exc
            location = reportedLocation or location
            if not chunk.startOffset <= confirmedOffset <= chunk.endOffset:
                raise RegistryError(
                    stage=STAGE_FINALIZE,
                    method="PUT",
                    url=location,
                    status=lastFailure.status,
                    detail=(
                        f"the session confirmed offset {confirmedOffset}, outside the last chunk "
                        f"({chunk.startOffset} to {chunk.endOffset}); this client no longer holds the "
                        "bytes it would need"
                    ),
                ) from lastFailure
            # At the chunk end the next `PUT` is empty and only commits the digest.
            fromOffset = confirmedOffset
        assert lastFailure is not None
        raise RegistryError(
            stage=STAGE_FINALIZE,
            method="PUT",
            url=location,
            status=lastFailure.status,
            detail=(
                f"{digest} was not finalized after {self._maxAttempts} attempts, the last sent from offset "
                f"{fromOffset}; last failure: {lastFailure}"
            ),
        ) from lastFailure

    async def _async_waitOutObjectDeletion(self, error: RegistryError, *, subject: str, waitedSeconds: float) -> float:
        """Wait once for the sweep to release an object; return the new total waited.

        Raises once the budget is spent.
        """
        remaining = self._deletionWaitBudgetSeconds - waitedSeconds
        if remaining <= 0:
            raise RegistryError(
                stage=error.stage,
                method=error.method,
                url=error.url,
                status=error.status,
                body=error.body,
                detail=(
                    f"{subject}: object deletion still in progress after waiting {waitedSeconds:.0f}s; "
                    "re-run the push later"
                ),
            ) from error
        delay = min(self._deletionPollIntervalSeconds, remaining)
        logger.info(
            f"object deletion in progress for {subject}; waiting {delay:.1f}s "
            f"(waited {waitedSeconds:.1f}s of a {self._deletionWaitBudgetSeconds:.0f}s budget)"
        )
        await self._sleepFn(delay)
        return waitedSeconds + delay


class SyncRegistryClient:
    """A blocking `RegistryClient`, for sync callers.

    It runs the client on an event loop in a thread it owns, so it also works
    when called from inside a running event loop. Call `close()`, or use it as a
    context manager.
    """

    def __init__(
        self,
        baseUrl: str,
        *,
        username: str | None = None,
        password: str | None = None,
        chunkSizeBytes: int = DEFAULT_CHUNK_SIZE_BYTES,
        httpClient: httpx.AsyncClient | None = None,
        maxAttempts: int = DEFAULT_MAX_ATTEMPTS,
        deletionWaitBudgetSeconds: float = OBJECT_DELETION_WAIT_BUDGET_SECONDS,
        deletionPollIntervalSeconds: float = OBJECT_DELETION_POLL_INTERVAL_SECONDS,
        sleepFn: Callable[[float], Awaitable[None]] = asyncio.sleep,
    ) -> None:
        # Built first, so a bad argument raises before a thread exists.
        self._client = RegistryClient(
            baseUrl,
            username=username,
            password=password,
            chunkSizeBytes=chunkSizeBytes,
            httpClient=httpClient,
            maxAttempts=maxAttempts,
            deletionWaitBudgetSeconds=deletionWaitBudgetSeconds,
            deletionPollIntervalSeconds=deletionPollIntervalSeconds,
            sleepFn=sleepFn,
        )
        self._loop = asyncio.new_event_loop()
        self._thread = threading.Thread(target=self._loop.run_forever, name="registry-client", daemon=True)
        self._thread.start()
        self._closed = False

    @property
    def baseUrl(self) -> str:
        return self._client.baseUrl

    def __enter__(self) -> SyncRegistryClient:
        return self

    def __exit__(self, *excInfo: object) -> None:
        self.close()

    def _run(self, coroutine: Coroutine[Any, Any, _T]) -> _T:
        if self._closed:
            coroutine.close()
            raise RuntimeError("this SyncRegistryClient is closed")
        return asyncio.run_coroutine_threadsafe(coroutine, self._loop).result()

    def close(self) -> None:
        """Close the client, stop the loop and join the thread. Safe to call twice."""
        if self._closed:
            return
        try:
            self._run(self._client.async_close())
        finally:
            self._closed = True
            self._loop.call_soon_threadsafe(self._loop.stop)
            self._thread.join()
            self._loop.close()

    def checkAccess(self) -> None:
        self._run(self._client.async_checkAccess())

    def blobExists(self, *, repository: str, digest: str) -> bool:
        return self._run(self._client.async_blobExists(repository=repository, digest=digest))

    def uploadBlob(self, *, repository: str, digest: str, source: BinaryIO | bytes) -> UploadResult:
        return self._run(self._client.async_uploadBlob(repository=repository, digest=digest, source=source))

    def fetchBlob(self, *, repository: str, digest: str) -> bytes:
        return self._run(self._client.async_fetchBlob(repository=repository, digest=digest))

    def pushManifest(self, *, repository: str, reference: str, manifestBytes: bytes, mediaType: str) -> str:
        return self._run(
            self._client.async_pushManifest(
                repository=repository, reference=reference, manifestBytes=manifestBytes, mediaType=mediaType
            )
        )

    def fetchManifest(self, *, repository: str, reference: str) -> tuple[bytes, str, str]:
        return self._run(self._client.async_fetchManifest(repository=repository, reference=reference))


def _normalizeBaseUrl(baseUrl: str) -> str:
    parts = urllib.parse.urlsplit(baseUrl)
    if parts.scheme not in ("http", "https") or not parts.hostname:
        raise ValueError(f"baseUrl must be an http or https URL, got {baseUrl!r}")
    if parts.username is not None or parts.password is not None:
        raise ValueError("baseUrl must not carry a user or password; pass username= and password=")
    if parts.path not in ("", "/") or parts.query or parts.fragment:
        raise ValueError(f"baseUrl must have no path, query or fragment, got {baseUrl!r}")
    return f"{parts.scheme}://{parts.netloc}"


_DEFAULT_PORTS = {"http": 80, "https": 443}


def _origin(url: httpx.URL) -> tuple[str, str, int | None]:
    """The scheme, host and port of `url`, with the scheme's default port filled in."""
    return url.scheme, url.host, url.port or _DEFAULT_PORTS.get(url.scheme)


def _bearerChallenge(header: str) -> _BearerChallenge | None:
    """Parse `Bearer realm="...",service="...",scope="..."`; None for any other scheme."""
    scheme, _, rest = header.strip().partition(" ")
    if scheme.lower() != "bearer":
        return None
    params = {key.lower(): value for key, value in _CHALLENGE_PARAM.findall(rest)}
    realm = params.get("realm", "")
    if not realm:
        return None
    return _BearerChallenge(realm=realm, service=params.get("service", ""), scope=params.get("scope", ""))


def _responseError(stage: str, response: httpx.Response, detail: str) -> RegistryError:
    """An error naming the request the client sent.

    After a redirect, the error names the first request and leaves out the body:
    the redirect target can be a signed URL, and its answer can repeat it.
    """
    first = response.history[0] if response.history else response
    return RegistryError(
        stage=stage,
        method=first.request.method,
        url=str(first.request.url),
        status=response.status_code,
        body="" if response.history else response.text.strip(),
        detail=detail,
    )


def _requireStatus(response: httpx.Response, *, expected: set[int], stage: str, detail: str) -> None:
    if response.status_code in expected:
        return
    raise _responseError(stage, response, f"{detail}: expected one of {sorted(expected)}")


def _isRetryable(error: RegistryError) -> bool:
    if isinstance(error.__cause__, httpx.TransportError):
        return True
    return error.status in _RETRYABLE_STATUS_CODES


def _isRetryableUploadSend(error: RegistryError) -> bool:
    """For a chunk `PATCH` or the closing `PUT`, a `416` is also retried.

    It means the session holds a different offset than the client sent from,
    for example when a state answer came before the registry finished a cut-off
    request. The reconcile asks the state again.
    """
    return _isRetryable(error) or error.status == 416


def _isObjectDeletionInProgress(error: RegistryError) -> bool:
    return error.status == 409 and error.errorCode == OBJECT_DELETION_IN_PROGRESS_ERROR_CODE


def _registryErrorCode(body: str) -> str:
    """The first `errors[].code` of an OCI error body, or "" for any other body."""
    try:
        errors = json.loads(body).get("errors")
        code = errors[0].get("code") if isinstance(errors, list) and errors else ""
    except Exception:
        return ""
    return code if isinstance(code, str) else ""


def _confirmedOffsetFromRange(rangeHeader: str) -> int | None:
    """Turn `Range: 0-<n-1>` into the next offset the registry expects; None when absent or unparsable.

    `0-0` is ambiguous: `distribution` answers it for a session with no bytes
    and for one with one byte. It reads as offset 0. After a cut that kept one
    byte, a `PATCH` resent from 0 carries `Content-Range: 0-...`, which
    `distribution` refuses with `416` until the attempts run out. A single-chunk
    closing `PUT` resent from 0 sends no `Content-Range` and ends on
    `400 DIGEST_INVALID`. Either way nothing is committed under a wrong digest.
    """
    first, separator, upperBound = rangeHeader.strip().removeprefix("bytes=").partition("-")
    try:
        parsedFirst = int(first)
        parsed = int(upperBound)
    except ValueError:
        return None
    if not separator or parsedFirst != 0 or parsed < 0:
        return None
    return parsed + 1 if parsed > 0 else 0


def _sha256Digest(data: bytes) -> str:
    return f"sha256:{hashlib.sha256(data).hexdigest()}"
