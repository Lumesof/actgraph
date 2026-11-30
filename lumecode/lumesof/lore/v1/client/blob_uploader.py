"""Uploads a blob to LORe's `/v2` surface in chunks.

Drives `POST` -> `PATCH` x n -> `PUT`, taking its chunk boundaries from
`//lumecode/base/python/chunking` so that a retry can resend identical bytes. This
module owns the conversation; the chunker owns the arithmetic.

Two shapes fall out of the chunker's rules rather than being special-cased here:

  * a blob larger than one chunk becomes `POST`, some `PATCH`es, then a `PUT`
    carrying the remainder and the digest
  * a blob smaller than one chunk becomes `POST` then `PUT` with no `PATCH` at all,
    because cloud storage refuses a non-final request below its minimum and the
    final request is exempt

Credentials are not this module's business. The caller supplies a configured client
and whatever headers its deployment's authentication requires; LORe accepts a user
token as either a `Bearer` or a `Basic` password, and which of those a caller uses
is a question about the caller, not about uploading bytes.

A failed upload does not cancel its server-side session: LORe's upload-session sweep
expires it, and sending `DELETE` from here is deliberately not done. The source is
read synchronously on the event loop, one chunk at a time, so it should be a local
file or an in-memory buffer; a caller with a slow or non-blocking source offloads
the read itself.

An interrupted chunk is reconciled rather than blindly resent. LORe stages a chunk
proposal before storage confirms it, so a failed `PATCH` leaves the session in one of
two states and the client cannot tell which from the failure alone: the bytes landed
and the response was lost, or they did not. Asking
`GET /v2/<repo>/blobs/uploads/<id>` distinguishes them. What it reports is LORe's
committed offset -- its `next_offset`, which always sits on a proposal boundary --
not whatever the storage provider happens to hold. An offset at the chunk's end
means LORe committed the chunk, so the uploader moves on. An offset at the chunk's
start means LORe did not, so the uploader resends the *same* bytes -- which the
chunker guarantees are reproducible -- and LORe's byte-identity check against the
proposal it is holding either absorbs the resend as a duplicate or refuses it as a
mismatch. A chunk is never resent without an answer from the state query --
resending without knowing the committed offset would append a committed chunk a
second time, because LORe's byte-identity check only covers a proposal that is
still pending -- so a transiently failing query is asked again, and a query that
fails permanently or keeps failing aborts the upload. The bound, per chunk: at most
`maxAttempts` appends, and at most `maxAttempts` state-query tries after each failed
append -- so at most `maxAttempts * maxAttempts` queries -- all without sleeping.

Reconciliation only covers what the module still has in hand: the current chunk.
A session confirmed further back than that would need bytes already discarded, and
the source may be a pipe that cannot be rewound, so that case is an error rather
than a silent partial upload.

Retries are immediate, with no delay between attempts, with one exception: LORe's
`409 object_deletion_in_progress` is waited out, polling for at most one
storage-reclamation sweep tick (~300 s), and then surfaced. The caller's client timeout
therefore has to exceed the worst-case time LORe takes to forward one chunk to
storage: a timeout shorter than that gives up on a request still running
server-side, and the retry then races it.

A `412` from LORe is treated as terminal, even though some `412`s describe a session
that wants the same chunk resent; that recovery is deliberately not attempted here.
An expected-digest mismatch is likewise terminal and, as with any other failure, the
session is left for LORe's sweep.
"""

from __future__ import annotations

import asyncio
import base64
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
import hashlib
import json
import logging
from typing import BinaryIO

import httpx

from lumecode.base.python.chunking.chunker import (
    DEFAULT_CHUNK_SIZE_BYTES,
    Chunk,
    StreamChunker,
)

# The repository paths LORe's `/v2` surface defines (LORE_API_DESIGN.md "Repository
# Shape"): `<lore-instance-slug>/operators/<operator-name>` and
# `<lore-instance-slug>/jobs/<job-name>`. The middle segment is the repository kind.
# Mirrors LORe's `metadata/repository_paths.py` rather than importing it: that
# module carries LORe's protos, and this client deliberately depends on httpx alone.
REPOSITORY_KIND_OPERATOR = "operator"
REPOSITORY_KIND_JOB = "job"
_PATH_SEGMENT_BY_KIND = {
    REPOSITORY_KIND_OPERATOR: "operators",
    REPOSITORY_KIND_JOB: "jobs",
}

# The header LORe names an authentication refusal's reason in, on every refusal
# including a `HEAD`'s, which has no body. Mirrors `AUTH_REASON_HEADER` in LORe's
# `http/request_context.py` rather than importing it, for the reason the repository
# kinds above are mirrored; `job_artifact_client_test` asserts the two agree.
AUTH_REASON_HEADER = "X-Lore-Auth-Reason"

# LORe reads the user token as the password and ignores the username, but `Basic`
# requires the field to exist at all.
_BASIC_USERNAME = "_token"

STAGE_PROBE_BLOB = "probe_blob"
STAGE_CREATE_SESSION = "create_upload_session"
STAGE_APPEND_CHUNK = "append_chunk"
STAGE_SESSION_STATE = "read_session_state"
STAGE_FINALIZE = "finalize_upload"
STAGE_PUBLISH_MANIFEST = "publish_manifest"

# Worth another attempt. A 4xx is the service saying the request itself is wrong, and
# resending it unchanged would only waste the round trip; these are the codes that
# mean "not now" rather than "not this".
_RETRYABLE_STATUS_CODES = frozenset({408, 429, 500, 502, 503, 504})

logger = logging.getLogger(__name__)

# LORe's `409` for a push that met an object its storage-reclamation sweep owns
# (`deletion_pending`). Unlike other 4xx it means "not now": the object is queued
# for the sweep (LORE_API_DESIGN.md, "Concurrent pushes"), and once a tick drains
# it the object is released or returned to `active` and the same request succeeds.
# It is the one refusal waited out rather than retried at once, and the wait does
# not spend the attempt budget the codes above share.
OBJECT_DELETION_IN_PROGRESS_ERROR_CODE = "object_deletion_in_progress"

# The total wait for one request against `object_deletion_in_progress`: three
# sweep ticks, not one. The storage-reclamation sweep runs every 300 s
# (`frequencySeconds: 300` in LORe's services.yaml, the cadence of
# `loreObjectReclamationSweep`), but a tick drains a bounded batch under its
# per-instance and global fairness caps, so a marked object can be queued behind
# earlier batches -- one tick is a promise the sweep does not make. Three ticks
# bounds the wait while covering a queue several batches deep; a row still
# refusing after that is surfaced for the caller to re-run later.
OBJECT_DELETION_WAIT_BUDGET_SECONDS = 900.0

# How long to wait between asks while the sweep owns the object.
OBJECT_DELETION_POLL_INTERVAL_SECONDS = 10.0

_DEFAULT_MAX_ATTEMPTS = 3

# What a manifest is published as when it does not name its own type. A client
# reading the bytes back cannot tell an image manifest from an index without this.
_DEFAULT_MANIFEST_MEDIA_TYPE = "application/vnd.oci.image.manifest.v1+json"


class LoreBlobUploadError(Exception):
    """A stage name, because a bare status code does not say what was being done.

    `409` while creating a session and `409` while finalizing are different
    problems, and the caller almost always wants to know which.
    """

    def __init__(
        self,
        *,
        stage: str,
        message: str,
        statusCode: int | None = None,
        registryErrorCode: str = "",
        reason: str = "",
    ) -> None:
        super().__init__(f"{stage}: {message}")
        self.stage = stage
        self.message = message
        self.statusCode = statusCode
        # The first `errors[].code` of a registry error body, when it had one.
        self.registryErrorCode = registryErrorCode
        # The top-level `reason` of LORe's authentication refusal body, when it had
        # one: on a `401` a `CallerAuthenticationReason` wire value such as
        # `user_token_expired` (`lore/v1/http/request_context.py`). A `HEAD` refusal
        # carries no body; its reason is read from `AUTH_REASON_HEADER` instead.
        self.reason = reason


@dataclass(frozen=True)
class BlobUploadResult:
    digest: str
    # The bytes read and stored; for a skipped blob, the size the registry's `HEAD`
    # reported (`0` if it reported none), since nothing was read.
    sizeBytes: int
    chunkCount: int
    uploadSessionId: str
    # True when the registry already held the blob and nothing was uploaded. Reported
    # rather than folded into success, because "stored" and "was already stored" are
    # different facts and a caller measuring transfer needs to tell them apart.
    alreadyPresent: bool = False


@dataclass(frozen=True)
class ManifestPublishResult:
    digest: str
    sizeBytes: int
    mediaType: str


def repositoryPath(
    *,
    loreInstanceSlug: str,
    operatorName: str,
    repositoryKind: str = REPOSITORY_KIND_OPERATOR,
) -> str:
    """The `/v2` repository path; an operator's unless `repositoryKind` says job.

    `operatorName` is the repository's name whatever its kind; it keeps the name
    every existing caller passes.
    """
    try:
        segment = _PATH_SEGMENT_BY_KIND[repositoryKind]
    except KeyError:
        raise ValueError(f"unknown repository kind {repositoryKind!r}") from None
    return f"{loreInstanceSlug}/{segment}/{operatorName}"


def basicAuthorizationHeader(userToken: str) -> dict[str, str]:
    """Offered so callers do not each re-derive the encoding, not to own auth."""
    credential = base64.b64encode(
        f"{_BASIC_USERNAME}:{userToken}".encode("utf-8")
    ).decode("ascii")
    return {"Authorization": f"Basic {credential}"}


class LoreBlobUploader:
    def __init__(
        self,
        client: httpx.AsyncClient,
        *,
        headers: dict[str, str] | None = None,
        chunkSizeBytes: int = DEFAULT_CHUNK_SIZE_BYTES,
        maxAttempts: int = _DEFAULT_MAX_ATTEMPTS,
        deletionWaitBudgetSeconds: float = OBJECT_DELETION_WAIT_BUDGET_SECONDS,
        deletionPollIntervalSeconds: float = OBJECT_DELETION_POLL_INTERVAL_SECONDS,
        sleepFn: Callable[[float], Awaitable[None]] = asyncio.sleep,
    ) -> None:
        self._client = client
        self._headers = dict(headers or {})
        self._chunkSizeBytes = chunkSizeBytes
        self._maxAttempts = max(1, maxAttempts)
        self._deletionWaitBudgetSeconds = max(0.0, deletionWaitBudgetSeconds)
        # A non-positive interval would poll a refusing server as fast as it
        # answers and never spend the budget; floor it at one second.
        self._deletionPollIntervalSeconds = max(1.0, deletionPollIntervalSeconds)
        self._sleepFn = sleepFn

    async def _async_waitOutObjectDeletion(
        self,
        error: LoreBlobUploadError,
        *,
        subject: str,
        waitedSeconds: float,
    ) -> float:
        """Wait once for the sweep to finish with an object; the new total waited.

        Raises `error`, reworded, once the budget is spent: the 409 is surfaced and
        the push has to be re-run after the sweep tick.
        """
        remaining = self._deletionWaitBudgetSeconds - waitedSeconds
        if remaining <= 0:
            raise LoreBlobUploadError(
                stage=error.stage,
                message=(
                    f"{subject}: object deletion still in progress after waiting "
                    f"{waitedSeconds:.0f}s; the object is queued for the "
                    "storage-reclamation sweep, which drains a bounded batch per "
                    f"tick; re-run the push later -- {error.message}"
                ),
                statusCode=error.statusCode,
                registryErrorCode=error.registryErrorCode,
                reason=error.reason,
            ) from error
        delay = min(self._deletionPollIntervalSeconds, remaining)
        logger.info(
            f"object deletion in progress for {subject}; waiting {delay:.1f}s "
            f"(waited {waitedSeconds:.1f}s of a {self._deletionWaitBudgetSeconds:.0f}s "
            f"budget, {remaining:.1f}s remaining)"
        )
        await self._sleepFn(delay)
        return waitedSeconds + delay

    async def _async_request(self, stage: str, detail: str, send):
        """Run one request, turning a transport failure into a staged error.

        Without this a connection reset during, say, session creation escapes as a
        raw `httpx` exception past every caller's handler -- so a smoke run crashes
        with a traceback instead of reporting which step failed. Retry loops handle
        their own transport failures; this covers the single-shot requests.
        """
        try:
            return await send()
        except httpx.TransportError as exc:
            raise LoreBlobUploadError(
                stage=stage, message=f"{detail}: transport failure: {exc}"
            ) from exc

    async def async_blobExists(self, *, repository: str, digest: str) -> bool:
        """Whether the registry already holds this blob.

        LORe answers this from metadata without touching storage, which is why a
        client is expected to ask before every upload rather than after.
        """
        return (await self._async_probeBlob(repository=repository, digest=digest))[0]

    async def _async_probeBlob(
        self, *, repository: str, digest: str
    ) -> tuple[bool, int]:
        """Whether the blob is present, and its size as the `HEAD` reports it.

        The size is `0` when the header is absent or unparseable; it is reported
        for the caller's accounting, not relied on for correctness.
        """
        response = await self._async_request(
            STAGE_PROBE_BLOB,
            f"{repository} {digest}",
            lambda: self._client.head(
                f"/v2/{repository}/blobs/{digest}", headers=self._headers
            ),
        )
        if response.status_code == 200:
            raw = response.headers.get("Content-Length", "").strip()
            # `isdigit` alone accepts non-ASCII digits such as a latin-1 `\xb2`,
            # which `int` then rejects.
            sizeBytes = int(raw) if raw.isascii() and raw.isdigit() else 0
            return True, sizeBytes
        if response.status_code == 404:
            return False, 0
        self._requireStatus(
            response,
            expected={200, 404},
            stage=STAGE_PROBE_BLOB,
            detail=f"{repository} {digest}",
        )
        return False, 0

    async def async_publishManifest(
        self,
        *,
        repository: str,
        reference: str,
        manifestBytes: bytes,
        mediaType: str = "",
    ) -> ManifestPublishResult:
        """Publish a manifest. One request, no chunking -- a manifest is kilobytes.

        The media type is taken from the manifest itself when it declares one, which
        it almost always does, because publishing an index as though it were an image
        manifest is not something the registry can detect for the caller.
        """
        resolvedMediaType = mediaType.strip() or _manifestMediaType(manifestBytes)
        # Only an object-deletion-in-progress refusal is retried here, after a wait
        # within the sweep-tick budget. Publishing the same manifest again is
        # idempotent; every other failure stays single-shot, as it always was.
        waitedSeconds = 0.0
        while True:
            response = await self._async_request(
                STAGE_PUBLISH_MANIFEST,
                f"{repository}:{reference}",
                lambda: self._client.put(
                    f"/v2/{repository}/manifests/{reference}",
                    headers={**self._headers, "Content-Type": resolvedMediaType},
                    content=manifestBytes,
                ),
            )
            try:
                self._requireStatus(
                    response,
                    expected={201, 202},
                    stage=STAGE_PUBLISH_MANIFEST,
                    detail=f"{repository}:{reference}",
                )
                break
            except LoreBlobUploadError as exc:
                if not _isObjectDeletionInProgress(exc):
                    raise
                waitedSeconds = await self._async_waitOutObjectDeletion(
                    exc,
                    subject=f"manifest {repository}:{reference}",
                    waitedSeconds=waitedSeconds,
                )
        return ManifestPublishResult(
            digest=f"sha256:{hashlib.sha256(manifestBytes).hexdigest()}",
            sizeBytes=len(manifestBytes),
            mediaType=resolvedMediaType,
        )

    async def async_uploadBlob(
        self,
        *,
        repository: str,
        source: BinaryIO,
        expectedDigest: str = "",
    ) -> BlobUploadResult:
        """Read `source` to its end, storing it as one blob in `repository`.

        The digest is not known until the whole source has been read, and it has to
        travel on the closing request. So the final chunk is held back, the chunker
        is run to exhaustion, and only then is the finalizing `PUT` sent -- which
        costs one chunk of memory and is the reason the chunker refuses to hand out
        a digest before it has seen everything.

        `expectedDigest` lets the upload be skipped when the registry already holds
        the blob. It has to be supplied rather than discovered: the digest is only
        known after reading the source, and by then the transfer this would avoid has
        already happened. A caller pushing an OCI image has every blob's digest from
        the manifest; a caller streaming an unknown source does not, and simply
        uploads.
        """
        if expectedDigest:
            present, presentSizeBytes = await self._async_probeBlob(
                repository=repository, digest=expectedDigest
            )
        else:
            present, presentSizeBytes = False, 0
        if present:
            return BlobUploadResult(
                digest=expectedDigest,
                sizeBytes=presentSizeBytes,
                chunkCount=0,
                uploadSessionId="",
                alreadyPresent=True,
            )

        chunker = StreamChunker(source, chunkSizeBytes=self._chunkSizeBytes)
        location, uploadSessionId = await self._async_createSession(repository)

        finalChunk: Chunk | None = None
        chunkCount = 0
        for chunk in chunker.chunks():
            chunkCount += 1
            if chunk.isFinal:
                finalChunk = chunk
                continue
            location = await self._async_appendChunkReconciling(
                location=location,
                chunk=chunk,
                repository=repository,
                uploadSessionId=uploadSessionId,
            )

        if finalChunk is None:
            # Unreachable against the current chunker, which always terminates with a
            # final chunk even for an empty source. Checked rather than assumed
            # because the alternative is finalizing an upload with bytes missing.
            raise LoreBlobUploadError(
                stage=STAGE_FINALIZE,
                message="the chunker produced no final chunk",
            )

        digest = chunker.digest()
        if expectedDigest and digest != expectedDigest:
            # Worth failing over rather than uploading anyway. The caller used this
            # digest to decide whether to upload at all, so a mismatch means the
            # decision was taken on the wrong identity.
            raise LoreBlobUploadError(
                stage=STAGE_FINALIZE,
                message=(
                    f"source hashed to {digest}, but the caller expected "
                    f"{expectedDigest}"
                ),
            )
        await self._async_finalizeReconciling(
            location=location,
            chunk=finalChunk,
            digest=digest,
            repository=repository,
        )
        return BlobUploadResult(
            digest=digest,
            sizeBytes=chunker.totalBytesRead(),
            chunkCount=chunkCount,
            uploadSessionId=uploadSessionId,
        )

    async def _async_createSession(self, repository: str) -> tuple[str, str]:
        response = await self._async_request(
            STAGE_CREATE_SESSION,
            f"repository {repository}",
            lambda: self._client.post(
                f"/v2/{repository}/blobs/uploads/", headers=self._headers
            ),
        )
        self._requireStatus(
            response,
            expected={202},
            stage=STAGE_CREATE_SESSION,
            detail=f"repository {repository}",
        )
        location = response.headers.get("Location", "").strip()
        if not location:
            raise LoreBlobUploadError(
                stage=STAGE_CREATE_SESSION,
                message="upload session response carried no Location header",
                statusCode=response.status_code,
            )
        uploadSessionId = response.headers.get("Docker-Upload-UUID", "").strip()
        if not uploadSessionId:
            # Required here rather than discovered later: reconciliation asks the
            # session by this id, so without it the first failed chunk would turn
            # into a query against a session path with no id in it.
            raise LoreBlobUploadError(
                stage=STAGE_CREATE_SESSION,
                message="upload session response carried no Docker-Upload-UUID header",
                statusCode=response.status_code,
            )
        return location, uploadSessionId

    async def _async_appendChunk(self, *, location: str, chunk: Chunk) -> str:
        response = await self._client.patch(
            location,
            headers={**self._headers, "Content-Type": "application/octet-stream"},
            content=chunk.payload,
        )
        self._requireStatus(
            response,
            expected={202, 204},
            stage=STAGE_APPEND_CHUNK,
            detail=(
                f"chunk {chunk.index} at offset {chunk.startOffset} "
                f"({len(chunk.payload)} bytes)"
            ),
        )
        # The spec lets a registry hand back a new upload location per chunk, and a
        # client that kept using the first one would break the moment LORe started.
        # A present-but-empty header is treated like an absent one; following it
        # would send the next request to the base URL.
        return response.headers.get("Location", "").strip() or location

    async def _async_appendChunkReconciling(
        self,
        *,
        location: str,
        chunk: Chunk,
        repository: str,
        uploadSessionId: str,
    ) -> str:
        """Append a chunk, asking the session what happened if the attempt fails.

        A failed `PATCH` is ambiguous: LORe stages the proposal before storage
        confirms it, so the bytes may have landed with only the response lost.
        Resending blindly would append them a second time if LORe had committed them;
        giving up would abandon an upload that is fine. LORe's committed offset settles
        it, so a failed state query is asked again, never answered with a resend.

        The attempt budget bounds resends, not the query: the last failed attempt is
        reconciled like any other, so a lost response on it is not reported as a
        failure for a chunk LORe committed. Each reconciling query is itself tried up
        to `maxAttempts` times, whichever append attempt triggered it, so a lost
        response on the final append is still reconciled through a flaky query.
        """
        lastFailure: Exception | None = None
        for _attempt in range(self._maxAttempts):
            try:
                return await self._async_appendChunk(location=location, chunk=chunk)
            except LoreBlobUploadError as exc:
                if not _isRetryable(exc):
                    raise
                lastFailure = exc
            except httpx.TransportError as exc:
                lastFailure = exc

            confirmedOffset, reportedLocation = (
                await self._async_sessionStateWithRetry(
                    repository=repository,
                    uploadSessionId=uploadSessionId,
                    location=location,
                    attemptsBudget=self._maxAttempts,
                )
            )
            location = reportedLocation or location
            if confirmedOffset == chunk.endOffset:
                # It landed after all; only the response was lost.
                return location
            if confirmedOffset != chunk.startOffset:
                raise LoreBlobUploadError(
                    stage=STAGE_APPEND_CHUNK,
                    message=(
                        f"session confirmed offset {confirmedOffset}, which is "
                        f"neither the start ({chunk.startOffset}) nor the end "
                        f"({chunk.endOffset}) of chunk {chunk.index}; resuming would "
                        "need bytes this uploader no longer holds"
                    ),
                )
            # Confirmed offset still at the chunk start: resend the identical bytes
            # the chunker produced, which is what LORe requires of a retry.
        raise LoreBlobUploadError(
            stage=STAGE_APPEND_CHUNK,
            message=f"chunk {chunk.index} was not accepted after "
            f"{self._maxAttempts} attempts; last failure: {lastFailure}",
            statusCode=_statusCodeOf(lastFailure),
        ) from lastFailure

    async def _async_finalizeReconciling(
        self,
        *,
        location: str,
        chunk: Chunk,
        digest: str,
        repository: str,
    ) -> None:
        """Finalize, reconciling each transient failure with a blob probe.

        A failed `PUT` is ambiguous: LORe may have finalized the blob with only the
        response lost. The probe, not a repeated `PUT`, decides it: a blob present
        under its digest means the upload is done, including after the last attempt
        the budget allows. Repeating the `PUT` is still safe -- LORe treats
        finalizing an already-completed session as the same request -- but the
        budget bounds those resends, not the probe. A probe that fails transiently
        counts as unknown, not absent, and the next attempt repeats the `PUT`.
        """
        lastFailure: Exception | None = None
        waitedSeconds = 0.0
        attempt = 0
        while attempt < self._maxAttempts:
            try:
                await self._async_finalize(
                    location=location, chunk=chunk, digest=digest
                )
                return
            except LoreBlobUploadError as exc:
                if _isObjectDeletionInProgress(exc):
                    # Waited out within the sweep-tick budget, without spending an
                    # attempt: the PUT is refused, not lost, so nothing to reconcile.
                    waitedSeconds = await self._async_waitOutObjectDeletion(
                        exc,
                        subject=f"blob {digest}",
                        waitedSeconds=waitedSeconds,
                    )
                    continue
                if not _isRetryable(exc):
                    raise
                lastFailure = exc
            except httpx.TransportError as exc:
                lastFailure = exc

            try:
                present, _sizeBytes = await self._async_probeBlob(
                    repository=repository, digest=digest
                )
            except LoreBlobUploadError as exc:
                if not _isRetryable(exc):
                    raise
                # The probe is a request too and can fail for the same transient
                # reason the PUT did. Unknown is not "absent": spend the next attempt
                # on a PUT, which is safe to repeat, rather than give up.
                lastFailure = exc
                attempt += 1
                continue
            if present:
                # LORe finalized it; only the response was lost.
                return
            attempt += 1
        # Reached only when every attempt failed and the probe never found the blob.
        # Reporting it finalized here would be the one failure that is silent.
        raise LoreBlobUploadError(
            stage=STAGE_FINALIZE,
            message=f"{digest} was not finalized after {self._maxAttempts} "
            f"attempts; last failure: {lastFailure}",
            statusCode=_statusCodeOf(lastFailure),
        ) from lastFailure

    async def _async_sessionStateWithRetry(
        self,
        *,
        repository: str,
        uploadSessionId: str,
        location: str,
        attemptsBudget: int,
    ) -> tuple[int, str]:
        """Ask the session state, asking again after a transient failure.

        Returns only with an answer: a non-retryable failure is raised at once, and
        the last failure is raised once `attemptsBudget` queries have all failed. The
        caller therefore never reaches its resend path without a committed offset.
        Like every retry here, there is no delay between attempts.
        """
        lastFailure: LoreBlobUploadError | None = None
        for _attempt in range(max(1, attemptsBudget)):
            try:
                return await self._async_sessionState(
                    repository=repository,
                    uploadSessionId=uploadSessionId,
                    location=location,
                )
            except LoreBlobUploadError as exc:
                if not _isRetryable(exc):
                    raise
                lastFailure = exc
        assert lastFailure is not None
        raise lastFailure

    async def _async_sessionState(
        self,
        *,
        repository: str,
        uploadSessionId: str,
        location: str,
    ) -> tuple[int, str]:
        """LORe's committed offset (`next_offset`), and the location to continue at.

        The request goes to LORe's session-state path. It carries the query of
        `location`, the latest upload Location, because a registry may keep the
        upload's state there.
        """
        url = httpx.URL(
            f"/v2/{repository}/blobs/uploads/{uploadSessionId}"
        ).copy_merge_params(httpx.URL(location).params)
        response = await self._async_request(
            STAGE_SESSION_STATE,
            f"session {uploadSessionId}",
            lambda: self._client.get(
                url,
                headers=self._headers,
            ),
        )
        self._requireStatus(
            response,
            expected={200, 204},
            stage=STAGE_SESSION_STATE,
            detail=f"session {uploadSessionId}",
        )
        return (
            _confirmedOffsetFromRange(response.headers.get("Range", "")),
            response.headers.get("Location", "").strip(),
        )

    async def _async_finalize(
        self,
        *,
        location: str,
        chunk: Chunk,
        digest: str,
    ) -> None:
        # Merged into the Location's own query: `params=` would replace it, and a
        # registry may keep the upload's state there (`distribution` sends
        # `?_state=...` and refuses a PUT without it).
        response = await self._client.put(
            httpx.URL(location).copy_merge_params({"digest": digest}),
            headers={**self._headers, "Content-Type": "application/octet-stream"},
            content=chunk.payload,
        )
        self._requireStatus(
            response,
            expected={201, 202, 204},
            stage=STAGE_FINALIZE,
            detail=f"{digest} with a {len(chunk.payload)}-byte closing request",
        )

    @staticmethod
    def _requireStatus(
        response: httpx.Response,
        *,
        expected: set[int],
        stage: str,
        detail: str,
    ) -> None:
        if response.status_code in expected:
            return
        body = response.text.strip()
        raise LoreBlobUploadError(
            stage=stage,
            message=(
                f"{detail}: expected one of {sorted(expected)}, got "
                f"{response.status_code}" + (f" -- {body[:400]}" if body else "")
            ),
            statusCode=response.status_code,
            registryErrorCode=_registryErrorCode(body),
            reason=_authenticationReason(body)
            or response.headers.get(AUTH_REASON_HEADER, "").strip(),
        )


def _statusCodeOf(error: Exception | None) -> int | None:
    """The HTTP status of the last failed attempt, if it got as far as a response."""
    return error.statusCode if isinstance(error, LoreBlobUploadError) else None


def _isRetryable(error: LoreBlobUploadError) -> bool:
    # A transport failure that `_async_request` staged carries no status; it is as
    # transient as a 503 and is retried where one would be.
    if isinstance(error.__cause__, httpx.TransportError):
        return True
    return error.statusCode in _RETRYABLE_STATUS_CODES


def _isObjectDeletionInProgress(error: LoreBlobUploadError) -> bool:
    return (
        error.statusCode == 409
        and error.registryErrorCode == OBJECT_DELETION_IN_PROGRESS_ERROR_CODE
    )


def _registryErrorCode(body: str) -> str:
    """The first `errors[].code` of an OCI error body, or "" for any other body."""
    try:
        errors = json.loads(body).get("errors")
        code = errors[0].get("code") if isinstance(errors, list) and errors else ""
    except Exception:
        return ""
    return code if isinstance(code, str) else ""


def _authenticationReason(body: str) -> str:
    """The top-level string `reason` of a JSON object body, or "" for any other body."""
    try:
        reason = json.loads(body).get("reason")
    except Exception:
        return ""
    return reason if isinstance(reason, str) else ""


def _confirmedOffsetFromRange(rangeHeader: str) -> int:
    """Turn LORe's `Range: 0-<n-1>` into the next offset it expects.

    LORe renders a session with nothing confirmed as `0-0`, which is also what one
    confirmed byte would render as. The ambiguity is harmless in practice because a
    non-final chunk can never be one byte -- the provider minimum is 262144 -- but it
    is the reason this reads as "nothing confirmed" rather than "one byte confirmed".
    """
    upperBound = rangeHeader.strip().rpartition("-")[2]
    try:
        parsed = int(upperBound)
    except ValueError:
        return 0
    return parsed + 1 if parsed > 0 else 0


def _manifestMediaType(manifestBytes: bytes) -> str:
    try:
        declared = json.loads(manifestBytes).get("mediaType")
    except Exception:
        declared = None
    if isinstance(declared, str) and declared.strip():
        return declared.strip()
    return _DEFAULT_MANIFEST_MEDIA_TYPE
