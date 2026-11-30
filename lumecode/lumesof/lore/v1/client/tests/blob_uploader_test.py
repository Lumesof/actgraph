"""Covers the request shapes the uploader produces.

The shapes are the whole contract. Cloud storage refuses a non-final request below
its minimum and accepts a final one at any size, so whether a given chunk goes out
as a `PATCH` or as the closing `PUT` decides whether the upload works at all -- and
a fake registry that merely reassembles bytes would accept either.
"""

from __future__ import annotations

import hashlib
import io
import json
import logging
import unittest
from unittest import IsolatedAsyncioTestCase

import httpx

from lumecode.base.python.chunking.chunker import PROVIDER_MINIMUM_CHUNK_BYTES
from lumecode.lumesof.lore.v1.client.blob_uploader import (
    STAGE_APPEND_CHUNK,
    STAGE_CREATE_SESSION,
    STAGE_FINALIZE,
    STAGE_PROBE_BLOB,
    STAGE_PUBLISH_MANIFEST,
    STAGE_SESSION_STATE,
    OBJECT_DELETION_WAIT_BUDGET_SECONDS,
    LoreBlobUploader,
    LoreBlobUploadError,
    basicAuthorizationHeader,
    repositoryPath,
)

_BASE_URL = "https://lore.test"
_REPOSITORY = "acme/operators/smoke-operator"
_CHUNK_SIZE = PROVIDER_MINIMUM_CHUNK_BYTES


def _payload(size: int) -> bytes:
    pattern = b"uploader-fixture-"
    return (pattern * (size // len(pattern) + 1))[:size]


class _FakeRegistry:
    """Stores what it is given and records how it was given.

    Deliberately permissive about sizes: it accepts a `PATCH` of any length, so a
    test asserting the upload merely succeeded would pass even for request shapes
    real storage rejects. The assertions have to look at the sequence.
    """

    def __init__(
        self,
        *,
        rotateLocationPerChunk: bool = False,
        failStatusByMethod: dict[str, int] | None = None,
        expectedAuthorization: str | None = None,
        emptyLocationOnPatch: bool = False,
        omitLocationOnPost: bool = False,
        stateInLocationQuery: bool = False,
        failPatchAttempts: tuple[int, ...] = (),
    ) -> None:
        self.requests: list[tuple[str, str, int]] = []
        # The `_state` query value of every request, in order ("" when absent).
        self.states: list[str] = []
        self.storedByDigest: dict[str, bytes] = {}
        self._sessions: dict[str, bytearray] = {}
        self._rotateLocationPerChunk = rotateLocationPerChunk
        self._failStatusByMethod = failStatusByMethod or {}
        self._rotations = 0
        self._expectedAuthorization = expectedAuthorization
        self._emptyLocationOnPatch = emptyLocationOnPatch
        self._omitLocationOnPost = omitLocationOnPost
        # Every Location carries `?_state=<token>`, one fixed token per session, and
        # a PATCH, PUT or session-state GET without that token is refused.
        self._stateInLocationQuery = stateInLocationQuery
        # 1-based PATCH attempts answered with a 503, storing nothing.
        self._failPatchAttempts = set(failPatchAttempts)
        self._patchAttempts = 0

    def _sessionIdFor(self, path: str) -> str:
        return path.rsplit("/", 1)[1].split("-rot")[0]

    def _absoluteLocation(self, sessionId: str) -> str:
        # LORe answers with an absolute URL, so the fake does too.
        location = f"{_BASE_URL}/v2/{_REPOSITORY}/blobs/uploads/{sessionId}"
        if self._stateInLocationQuery:
            location = f"{location}?_state=token-{sessionId}"
        return location

    def handler(self, request: httpx.Request) -> httpx.Response:
        path = request.url.path
        body = request.content or b""
        self.requests.append((request.method, path, len(body)))
        self.states.append(request.url.params.get("_state", ""))

        if (
            self._expectedAuthorization is not None
            and request.headers.get("authorization") != self._expectedAuthorization
        ):
            return httpx.Response(401, request=request)

        failure = self._failStatusByMethod.get(request.method)
        if failure:
            return httpx.Response(
                failure, json={"errors": [{"code": "DENIED"}]}, request=request
            )

        if request.method == "POST":
            sessionId = f"session{len(self._sessions)}"
            self._sessions[sessionId] = bytearray()
            if self._omitLocationOnPost:
                return httpx.Response(202, request=request)
            return httpx.Response(
                202,
                headers={
                    "Location": self._absoluteLocation(sessionId),
                    "Docker-Upload-UUID": sessionId,
                    "Range": "0-0",
                },
                request=request,
            )
        if (
            self._stateInLocationQuery
            and request.method in ("PATCH", "PUT", "GET")
            and request.url.params.get("_state") != f"token-{self._sessionIdFor(path)}"
        ):
            return httpx.Response(
                404,
                json={"errors": [{"code": "BLOB_UPLOAD_INVALID", "detail": "invalid secret"}]},
                request=request,
            )
        if request.method == "GET" and "/blobs/uploads/" in path:
            sessionId = self._sessionIdFor(path)
            committed = len(self._sessions[sessionId])
            return httpx.Response(
                204,
                headers={
                    "Location": self._absoluteLocation(sessionId),
                    "Range": f"0-{max(committed - 1, 0)}",
                },
                request=request,
            )
        if request.method == "PATCH":
            self._patchAttempts += 1
            if self._patchAttempts in self._failPatchAttempts:
                return httpx.Response(503, request=request)
            sessionId = self._sessionIdFor(path)
            self._sessions[sessionId].extend(body)
            location = self._absoluteLocation(sessionId)
            if self._rotateLocationPerChunk:
                self._rotations += 1
                location = f"{location}-rot{self._rotations}"
            if self._emptyLocationOnPatch:
                location = ""
            return httpx.Response(
                202,
                headers={
                    "Location": location,
                    "Range": f"0-{max(len(self._sessions[sessionId]) - 1, 0)}",
                },
                request=request,
            )
        if request.method == "PUT":
            sessionId = self._sessionIdFor(path)
            self._sessions[sessionId].extend(body)
            digest = request.url.params.get("digest", "")
            self.storedByDigest[digest] = bytes(self._sessions[sessionId])
            return httpx.Response(201, request=request)
        return httpx.Response(405, request=request)

    def client(self) -> httpx.AsyncClient:
        return httpx.AsyncClient(
            base_url=_BASE_URL, transport=httpx.MockTransport(self.handler)
        )

    def methodSequence(self) -> list[str]:
        return [method for method, _path, _size in self.requests]

    def bodySizes(self, method: str) -> list[int]:
        return [size for verb, _path, size in self.requests if verb == method]


_CALLER_HEADERS = basicAuthorizationHeader("user-token-1")


def _authenticatedRegistry(**kwargs) -> _FakeRegistry:
    return _FakeRegistry(
        expectedAuthorization=_CALLER_HEADERS["Authorization"], **kwargs
    )


class LoreBlobUploaderTest(IsolatedAsyncioTestCase):
    async def _async_upload(self, registry: _FakeRegistry, payload: bytes):
        client = registry.client()
        try:
            uploader = LoreBlobUploader(
                client,
                headers=_CALLER_HEADERS,
                chunkSizeBytes=_CHUNK_SIZE,
            )
            return await uploader.async_uploadBlob(
                repository=_REPOSITORY, source=io.BytesIO(payload)
            )
        finally:
            await client.aclose()

    async def test_aMultiChunkBlobSendsPatchesThenAClosingPut(self) -> None:
        payload = _payload(_CHUNK_SIZE * 2 + 1000)
        registry = _authenticatedRegistry()

        result = await self._async_upload(registry, payload)

        self.assertEqual(registry.methodSequence(), ["POST", "PATCH", "PATCH", "PUT"])
        self.assertEqual(registry.bodySizes("PATCH"), [_CHUNK_SIZE, _CHUNK_SIZE])
        self.assertEqual(registry.bodySizes("PUT"), [1000])
        self.assertEqual(result.chunkCount, 3)
        self.assertEqual(result.sizeBytes, len(payload))

    async def test_finalizeKeepsTheLocationQuery(self) -> None:
        """The POST's Location token comes back on every PATCH and on the PUT."""
        for size, expectedMethods in [
            (400, ["POST", "PUT"]),
            (_CHUNK_SIZE * 2 + 1000, ["POST", "PATCH", "PATCH", "PUT"]),
        ]:
            with self.subTest(size=size):
                payload = _payload(size)
                registry = _authenticatedRegistry(stateInLocationQuery=True)

                result = await self._async_upload(registry, payload)

                self.assertEqual(registry.methodSequence(), expectedMethods)
                self.assertEqual(registry.states[1:], ["token-session0"] * (len(expectedMethods) - 1))
                self.assertEqual(registry.storedByDigest[result.digest], payload)

    async def test_sessionStateKeepsTheLocationQuery(self) -> None:
        """After a failed PATCH, the session-state GET carries the Location's token."""
        payload = _payload(_CHUNK_SIZE * 2 + 1000)
        registry = _authenticatedRegistry(
            stateInLocationQuery=True, failPatchAttempts=(1,)
        )

        result = await self._async_upload(registry, payload)

        self.assertEqual(
            registry.methodSequence(),
            ["POST", "PATCH", "GET", "PATCH", "PATCH", "PUT"],
        )
        self.assertEqual(registry.states[1:], ["token-session0"] * 5)
        self.assertEqual(registry.storedByDigest[result.digest], payload)

    async def test_aSubChunkBlobSendsNoPatchAtAll(self) -> None:
        """The case every image config blob hits.

        A few hundred bytes cannot go out as a `PATCH`: storage refuses a non-final
        request under its minimum. They have to ride the closing request.
        """
        payload = _payload(400)
        registry = _authenticatedRegistry()

        await self._async_upload(registry, payload)

        self.assertEqual(registry.methodSequence(), ["POST", "PUT"])
        self.assertEqual(registry.bodySizes("PUT"), [400])

    async def test_theStoredBytesReassembleToTheSourceDigest(self) -> None:
        payload = _payload(_CHUNK_SIZE * 3 + 77)
        registry = _authenticatedRegistry()

        result = await self._async_upload(registry, payload)

        expected = f"sha256:{hashlib.sha256(payload).hexdigest()}"
        self.assertEqual(result.digest, expected)
        self.assertEqual(registry.storedByDigest[expected], payload)

    async def test_anEmptyBlobStillSendsAClosingRequest(self) -> None:
        registry = _authenticatedRegistry()

        result = await self._async_upload(registry, b"")

        self.assertEqual(registry.methodSequence(), ["POST", "PUT"])
        self.assertEqual(registry.bodySizes("PUT"), [0])
        self.assertEqual(result.digest, f"sha256:{hashlib.sha256(b'').hexdigest()}")

    async def test_aRotatedUploadLocationIsFollowed(self) -> None:
        """The spec permits a new location per chunk; ignoring it would break.

        Nothing in LORe rotates today, which is exactly why this is worth asserting
        now rather than discovering the first time it does.
        """
        payload = _payload(_CHUNK_SIZE * 2 + 5)
        registry = _authenticatedRegistry(rotateLocationPerChunk=True)

        result = await self._async_upload(registry, payload)

        patchPaths = [
            path for method, path, _size in registry.requests if method == "PATCH"
        ]
        putPaths = [
            path for method, path, _size in registry.requests if method == "PUT"
        ]
        self.assertTrue(patchPaths[1].endswith("-rot1"), patchPaths)
        self.assertTrue(putPaths[0].endswith("-rot2"), putPaths)
        self.assertEqual(result.sizeBytes, len(payload))
        # Every request followed a rotated location; the bytes must still have
        # arrived intact and in order under the new paths.
        self.assertEqual(registry.storedByDigest[result.digest], payload)

    async def test_anEmptyLocationHeaderKeepsTheCurrentLocation(self) -> None:
        """A present-but-empty `Location:` must not redirect to the base URL."""
        payload = _payload(_CHUNK_SIZE * 2 + 5)
        registry = _authenticatedRegistry(emptyLocationOnPatch=True)

        result = await self._async_upload(registry, payload)

        sessionPath = f"/v2/{_REPOSITORY}/blobs/uploads/session0"
        followedPaths = [
            path
            for method, path, _size in registry.requests
            if method in ("PATCH", "PUT")
        ]
        self.assertEqual(followedPaths, [sessionPath] * 3)
        self.assertEqual(registry.storedByDigest[result.digest], payload)

    async def test_theDigestTravelsOnTheClosingRequest(self) -> None:
        payload = _payload(_CHUNK_SIZE + 10)
        registry = _authenticatedRegistry()

        result = await self._async_upload(registry, payload)

        self.assertIn(result.digest, registry.storedByDigest)


class LoreBlobUploaderFailureTest(IsolatedAsyncioTestCase):
    async def _async_expectFailure(self, failStatusByMethod, payload: bytes):
        registry = _FakeRegistry(failStatusByMethod=failStatusByMethod)
        client = registry.client()
        try:
            uploader = LoreBlobUploader(client, chunkSizeBytes=_CHUNK_SIZE)
            with self.assertRaises(LoreBlobUploadError) as caught:
                await uploader.async_uploadBlob(
                    repository=_REPOSITORY, source=io.BytesIO(payload)
                )
            return caught.exception
        finally:
            await client.aclose()

    async def test_aRejectedSessionIsReportedAgainstCreation(self) -> None:
        error = await self._async_expectFailure({"POST": 403}, _payload(100))

        self.assertEqual(error.stage, STAGE_CREATE_SESSION)
        self.assertEqual(error.statusCode, 403)

    async def test_aSessionResponseWithoutALocationIsReportedAgainstCreation(
        self,
    ) -> None:
        registry = _FakeRegistry(omitLocationOnPost=True)
        client = registry.client()
        try:
            uploader = LoreBlobUploader(client, chunkSizeBytes=_CHUNK_SIZE)
            with self.assertRaises(LoreBlobUploadError) as caught:
                await uploader.async_uploadBlob(
                    repository=_REPOSITORY, source=io.BytesIO(_payload(100))
                )
        finally:
            await client.aclose()

        self.assertEqual(caught.exception.stage, STAGE_CREATE_SESSION)
        self.assertEqual(caught.exception.statusCode, 202)
        self.assertIn("Location", caught.exception.message)

    async def test_aSessionResponseWithoutAnUploadIdIsReportedAgainstCreation(
        self,
    ) -> None:
        """Reconciliation asks the session by this id, so it is required up front.

        Discovering its absence at the first failed chunk would turn a transient
        failure into a query against a session path with no id in it.
        """
        registry = _ReconcilingRegistry(omitUploadIdOnPost=True)
        client = registry.client()
        try:
            uploader = LoreBlobUploader(client, chunkSizeBytes=_CHUNK_SIZE)
            with self.assertRaises(LoreBlobUploadError) as caught:
                await uploader.async_uploadBlob(
                    repository=_REPOSITORY, source=io.BytesIO(_payload(100))
                )
        finally:
            await client.aclose()

        self.assertEqual(caught.exception.stage, STAGE_CREATE_SESSION)
        self.assertEqual(caught.exception.statusCode, 202)
        self.assertIn("Docker-Upload-UUID", caught.exception.message)
        self.assertEqual(registry.methodSequence(), ["POST"])

    async def test_aRejectedChunkIsReportedAgainstTheAppend(self) -> None:
        """A 400 here and a 400 at finalize are different problems."""
        error = await self._async_expectFailure(
            {"PATCH": 400}, _payload(_CHUNK_SIZE * 2)
        )

        self.assertEqual(error.stage, STAGE_APPEND_CHUNK)
        self.assertIn("offset 0", error.message)

    async def test_aRejectedFinalizeIsReportedAgainstFinalization(self) -> None:
        error = await self._async_expectFailure({"PUT": 400}, _payload(100))

        self.assertEqual(error.stage, STAGE_FINALIZE)

    async def test_anAuthenticationRefusalCarriesLoresReason(self) -> None:
        """LORe's `401` body is `{"reason", "message"}` (`http/request_context.py`).

        The reason is read from the body's field, so a caller can tell an expired
        token from a refused one without matching the message text.
        """

        def _refuseSessions(request: httpx.Request) -> httpx.Response:
            if request.method == "POST":
                return httpx.Response(
                    401,
                    json={
                        "reason": "user_token_expired",
                        "message": "request did not include a valid identity credential",
                    },
                )
            return httpx.Response(404)

        client = httpx.AsyncClient(
            base_url=_BASE_URL, transport=httpx.MockTransport(_refuseSessions)
        )
        try:
            uploader = LoreBlobUploader(client, chunkSizeBytes=_CHUNK_SIZE)
            with self.assertRaises(LoreBlobUploadError) as caught:
                await uploader.async_uploadBlob(
                    repository=_REPOSITORY, source=io.BytesIO(_payload(100))
                )
        finally:
            await client.aclose()

        self.assertEqual(caught.exception.stage, STAGE_CREATE_SESSION)
        self.assertEqual(caught.exception.statusCode, 401)
        self.assertEqual(caught.exception.reason, "user_token_expired")

    async def test_aRefusalWithoutAReasonFieldCarriesNone(self) -> None:
        error = await self._async_expectFailure({"POST": 403}, _payload(100))

        self.assertEqual(error.reason, "")

    async def _async_probeRefusal(self, headers: dict[str, str]) -> LoreBlobUploadError:
        """A blob `HEAD` refused `401` with no body, as LORe answers one."""

        def _refuseProbes(request: httpx.Request) -> httpx.Response:
            self.assertEqual(request.method, "HEAD")
            return httpx.Response(401, headers=headers)

        client = httpx.AsyncClient(
            base_url=_BASE_URL, transport=httpx.MockTransport(_refuseProbes)
        )
        payload = _payload(100)
        try:
            uploader = LoreBlobUploader(client, chunkSizeBytes=_CHUNK_SIZE)
            with self.assertRaises(LoreBlobUploadError) as caught:
                await uploader.async_uploadBlob(
                    repository=_REPOSITORY,
                    source=io.BytesIO(payload),
                    expectedDigest=f"sha256:{hashlib.sha256(payload).hexdigest()}",
                )
        finally:
            await client.aclose()
        self.assertEqual(caught.exception.stage, STAGE_PROBE_BLOB)
        self.assertEqual(caught.exception.statusCode, 401)
        return caught.exception

    async def test_aBodylessRefusalCarriesTheReasonHeader(self) -> None:
        # Any case: HTTP header names are case-insensitive.
        error = await self._async_probeRefusal({"x-lore-auth-reason": "user_token_expired"})

        self.assertEqual(error.reason, "user_token_expired")

    async def test_aBodylessRefusalWithoutTheHeaderCarriesNoReason(self) -> None:
        error = await self._async_probeRefusal({})

        self.assertEqual(error.reason, "")


class RepositoryPathTest(unittest.TestCase):
    def test_theRepositoryPathMatchesLoresSurface(self) -> None:
        self.assertEqual(
            repositoryPath(loreInstanceSlug="acme", operatorName="smoke-operator"),
            "acme/operators/smoke-operator",
        )


class _ReconcilingRegistry:
    """A registry that can lose responses, reject chunks, and already hold blobs.

    The distinction it exists to model: a `PATCH` that fails after the bytes were
    applied, versus one that fails before. Those are indistinguishable to the client
    from the failure alone, they require opposite recoveries, and getting them the
    wrong way round either corrupts the blob or abandons a healthy upload.
    """

    def __init__(
        self,
        *,
        existingBlobDigests: tuple[str, ...] = (),
        failPatchAttempts: tuple[int, ...] = (),
        applyBytesBeforeFailing: bool = False,
        applyBytesOnAttempts: tuple[int, ...] = (),
        storeBeforeFailingPut: bool = False,
        confirmedOffsetOverride: int | None = None,
        raiseTransportOn: str = "",
        failSessionStateAttempts: tuple[int, ...] = (),
        sessionStateFailureStatus: int = 503,
        failPutAttempts: tuple[int, ...] = (),
        patchFailureStatus: int = 503,
        omitUploadIdOnPost: bool = False,
        existingBlobSizes: dict[str, int] | None = None,
        rawContentLength: dict[str, str | bytes] | None = None,
        failHeadAttempts: tuple[int, ...] = (),
        headFailureStatus: int = 503,
        raiseTransportOnHeadAttempts: tuple[int, ...] = (),
        deletionInProgressPutAttempts: tuple[int, ...] = (),
        deletionInProgressManifestAttempts: tuple[int, ...] = (),
        conflictWithoutCodePutAttempts: tuple[int, ...] = (),
    ) -> None:
        self.patchBodies: list[bytes] = []
        self.requests: list[tuple[str, str]] = []
        self.storedByDigest: dict[str, bytes] = {}
        self.publishedManifests: list[tuple[str, str, bytes]] = []
        self._existing = set(existingBlobDigests)
        self._failPatchAttempts = set(failPatchAttempts)
        self._applyBytesBeforeFailing = applyBytesBeforeFailing
        # 1-based failing `PATCH` attempts that apply their bytes before failing;
        # `applyBytesBeforeFailing` means every failing attempt does.
        self._applyBytesOnAttempts = set(applyBytesOnAttempts)
        # A failing closing `PUT` still stores the blob, so a later `HEAD` finds it:
        # LORe finalized it and only the response was lost.
        self._storeBeforeFailingPut = storeBeforeFailingPut
        self._confirmedOffsetOverride = confirmedOffsetOverride
        self._raiseTransportOn = raiseTransportOn
        self._session = bytearray()
        self._patchAttempts = 0
        # 1-based counts of `GET .../uploads/<id>` calls answered with
        # `sessionStateFailureStatus`, and of blob-upload `PUT` calls answered with
        # `503`.
        self._failSessionStateAttempts = set(failSessionStateAttempts)
        self._sessionStateFailureStatus = sessionStateFailureStatus
        self._sessionStateAttempts = 0
        self._failPutAttempts = set(failPutAttempts)
        self._putAttempts = 0
        self._patchFailureStatus = patchFailureStatus
        self._omitUploadIdOnPost = omitUploadIdOnPost
        self._existingSizes = dict(existingBlobSizes or {})
        # A `HEAD` `Content-Length` sent verbatim, for headers no int can produce.
        self._rawContentLength = dict(rawContentLength or {})
        # 1-based counts of blob `HEAD` calls answered with `headFailureStatus`.
        self._failHeadAttempts = set(failHeadAttempts)
        self._headAttempts = 0
        self._headFailureStatus = headFailureStatus
        # 1-based counts of blob `HEAD` calls that drop the connection instead of
        # answering.
        self._raiseTransportOnHeadAttempts = set(raiseTransportOnHeadAttempts)
        # 1-based blob-upload `PUT` and manifest `PUT` attempts LORe answers with its
        # retryable `409 object_deletion_in_progress`, storing nothing.
        self._deletionInProgressPutAttempts = set(deletionInProgressPutAttempts)
        self._deletionInProgressManifestAttempts = set(deletionInProgressManifestAttempts)
        self._manifestAttempts = 0
        # 1-based blob-upload `PUT` attempts answered with a `409` carrying another code.
        self._conflictWithoutCodePutAttempts = set(conflictWithoutCodePutAttempts)

    @staticmethod
    def _deletionInProgress(request: httpx.Request, code: str = "object_deletion_in_progress") -> httpx.Response:
        return httpx.Response(
            409,
            json={"errors": [{"code": code, "message": "object is being deleted; retry the push"}]},
            request=request,
        )

    def handler(self, request: httpx.Request) -> httpx.Response:
        path = request.url.path
        body = request.content or b""
        self.requests.append((request.method, path))

        if request.method == self._raiseTransportOn:
            raise httpx.ConnectError("connection reset by peer", request=request)

        if request.method == "HEAD" and "/blobs/" in path:
            self._headAttempts += 1
            if self._headAttempts in self._raiseTransportOnHeadAttempts:
                raise httpx.ConnectError("connection reset by peer", request=request)
            if self._headAttempts in self._failHeadAttempts:
                return httpx.Response(self._headFailureStatus, request=request)
            digest = path.rsplit("/", 1)[1]
            present = digest in self._existing
            return httpx.Response(
                200 if present else 404,
                headers=(
                    {
                        "Docker-Content-Digest": digest,
                        "Content-Length": self._rawContentLength.get(
                            digest, str(self._existingSizes.get(digest, 0))
                        ),
                    }
                    if present
                    else {}
                ),
                request=request,
            )
        if request.method == "POST":
            headers = {"Location": f"/v2/{_REPOSITORY}/blobs/uploads/session0"}
            if not self._omitUploadIdOnPost:
                headers["Docker-Upload-UUID"] = "session0"
            return httpx.Response(202, headers=headers, request=request)
        if request.method == "GET" and "/blobs/uploads/" in path:
            self._sessionStateAttempts += 1
            if self._sessionStateAttempts in self._failSessionStateAttempts:
                return httpx.Response(
                    self._sessionStateFailureStatus, request=request
                )
            confirmed = (
                self._confirmedOffsetOverride
                if self._confirmedOffsetOverride is not None
                else len(self._session)
            )
            rangeHeader = f"0-{confirmed - 1}" if confirmed > 0 else "0-0"
            return httpx.Response(
                204, headers={"Range": rangeHeader}, request=request
            )
        if request.method == "PATCH":
            self._patchAttempts += 1
            self.patchBodies.append(body)
            if self._patchAttempts in self._failPatchAttempts:
                if (
                    self._applyBytesBeforeFailing
                    or self._patchAttempts in self._applyBytesOnAttempts
                ):
                    self._session.extend(body)
                return httpx.Response(self._patchFailureStatus, request=request)
            self._session.extend(body)
            return httpx.Response(202, request=request)
        if request.method == "PUT" and "/blobs/uploads/" in path:
            self._putAttempts += 1
            if self._putAttempts in self._deletionInProgressPutAttempts:
                return self._deletionInProgress(request)
            if self._putAttempts in self._conflictWithoutCodePutAttempts:
                return self._deletionInProgress(request, code="BLOB_UPLOAD_INVALID")
            failing = self._putAttempts in self._failPutAttempts
            if failing and not self._storeBeforeFailingPut:
                return httpx.Response(503, request=request)
            self._session.extend(body)
            digest = request.url.params.get("digest", "")
            self.storedByDigest[digest] = bytes(self._session)
            self._existing.add(digest)
            if failing:
                return httpx.Response(503, request=request)
            return httpx.Response(201, request=request)
        if request.method == "PUT" and "/manifests/" in path:
            self._manifestAttempts += 1
            if self._manifestAttempts in self._deletionInProgressManifestAttempts:
                return self._deletionInProgress(request)
            self.publishedManifests.append(
                (path.rsplit("/", 1)[1], request.headers.get("content-type", ""), body)
            )
            return httpx.Response(201, request=request)
        return httpx.Response(405, request=request)

    def client(self) -> httpx.AsyncClient:
        return httpx.AsyncClient(
            base_url=_BASE_URL, transport=httpx.MockTransport(self.handler)
        )

    def methodSequence(self) -> list[str]:
        return [method for method, _path in self.requests]

    def sessionBytes(self) -> bytes:
        """The bytes appended to the single upload session so far."""
        return bytes(self._session)


class LoreBlobUploaderReconcileTest(IsolatedAsyncioTestCase):
    async def _async_upload(
        self, registry, payload: bytes, *, maxAttempts: int = 3, **kwargs
    ):
        client = registry.client()
        try:
            uploader = LoreBlobUploader(
                client, chunkSizeBytes=_CHUNK_SIZE, maxAttempts=maxAttempts
            )
            return await uploader.async_uploadBlob(
                repository=_REPOSITORY, source=io.BytesIO(payload), **kwargs
            )
        finally:
            await client.aclose()

    async def test_aChunkLostBeforeItLandedIsResentByteIdentically(self) -> None:
        """LORe rejects a retry whose size does not match its staged proposal.

        Asserting the bytes rather than the length, because a chunker that produced a
        same-sized but differently-aligned retry would satisfy LORe's check and
        corrupt the blob.
        """
        payload = _payload(_CHUNK_SIZE * 2 + 50)
        registry = _ReconcilingRegistry(failPatchAttempts=(1,))

        result = await self._async_upload(registry, payload)

        self.assertEqual(registry.patchBodies[0], registry.patchBodies[1])
        self.assertEqual(registry.storedByDigest[result.digest], payload)

    async def test_aLostResponseDoesNotDuplicateTheChunk(self) -> None:
        """The failure that corrupts a blob if recovered the obvious way.

        The bytes landed and the response was lost. A client that simply resent would
        append them twice; asking the session first is what prevents it.
        """
        payload = _payload(_CHUNK_SIZE * 2 + 50)
        registry = _ReconcilingRegistry(
            failPatchAttempts=(1,), applyBytesBeforeFailing=True
        )

        result = await self._async_upload(registry, payload)

        self.assertEqual(registry.storedByDigest[result.digest], payload)
        self.assertEqual(
            result.digest, f"sha256:{hashlib.sha256(payload).hexdigest()}"
        )

    async def test_anInterruptedUploadEndsAtTheSameDigestAsACleanOne(self) -> None:
        payload = _payload(_CHUNK_SIZE * 3 + 77)

        clean = _ReconcilingRegistry()
        cleanResult = await self._async_upload(clean, payload)

        interrupted = _ReconcilingRegistry(failPatchAttempts=(2,))
        interruptedResult = await self._async_upload(interrupted, payload)

        self.assertEqual(cleanResult.digest, interruptedResult.digest)
        self.assertEqual(
            clean.storedByDigest[cleanResult.digest],
            interrupted.storedByDigest[interruptedResult.digest],
        )

    async def test_aSessionConfirmedSomewhereUnreachableIsAnError(self) -> None:
        """Resuming from there would need bytes the uploader no longer holds.

        The source may be a pipe, so there is nothing to rewind to. Failing is the
        honest outcome; continuing would upload a blob with a hole in it.
        """
        payload = _payload(_CHUNK_SIZE * 2 + 50)
        registry = _ReconcilingRegistry(
            failPatchAttempts=(1,), confirmedOffsetOverride=7
        )

        client = registry.client()
        try:
            uploader = LoreBlobUploader(client, chunkSizeBytes=_CHUNK_SIZE)
            with self.assertRaises(LoreBlobUploadError) as caught:
                await uploader.async_uploadBlob(
                    repository=_REPOSITORY, source=io.BytesIO(payload)
                )
        finally:
            await client.aclose()

        self.assertEqual(caught.exception.stage, STAGE_APPEND_CHUNK)
        self.assertIn("no longer holds", caught.exception.message)

    async def test_aTransientStateQueryIsRetriedNotFatal(self) -> None:
        """A flaky query is asked again; the second `GET`, not a `PATCH`, recovers.

        The chunk did not land, so once the query answers the start offset the
        identical bytes are resent.
        """
        payload = _payload(_CHUNK_SIZE + 50)
        registry = _ReconcilingRegistry(
            failPatchAttempts=(1,), failSessionStateAttempts=(1,)
        )

        result = await self._async_upload(registry, payload, maxAttempts=3)

        self.assertEqual(
            registry.methodSequence(), ["POST", "PATCH", "GET", "GET", "PATCH", "PUT"]
        )
        self.assertEqual(registry.storedByDigest[result.digest], payload)

    async def test_aCommittedChunkWithFlakyQueriesIsNeverResent(self) -> None:
        """Without the committed offset, a resend can append a committed chunk twice.

        The first chunk lands and its response is lost, then the state query fails.
        LORe's byte-identity check only covers a proposal still pending; once the
        chunk is committed a resend is staged as new bytes at the next offset. So
        the failed query is asked again, and its answer -- the chunk's end -- means
        the chunk is not sent a second time.
        """
        payload = _payload(_CHUNK_SIZE + 50)
        registry = _ReconcilingRegistry(
            failPatchAttempts=(1,),
            applyBytesBeforeFailing=True,
            failSessionStateAttempts=(1,),
        )

        result = await self._async_upload(registry, payload, maxAttempts=3)

        # Checked before the stored bytes so a regression reports the resend itself.
        self.assertEqual(
            registry.methodSequence(), ["POST", "PATCH", "GET", "GET", "PUT"]
        )
        self.assertEqual(registry.methodSequence().count("PATCH"), 1)
        self.assertEqual(registry.storedByDigest[result.digest], payload)

    async def test_anExhaustedQueryBudgetReportsTheQueryFailure(self) -> None:
        """A query that never answers is reported as the query, with no resend."""
        payload = _payload(_CHUNK_SIZE + 50)
        registry = _ReconcilingRegistry(
            failPatchAttempts=(1,), failSessionStateAttempts=tuple(range(1, 10))
        )

        with self.assertRaises(LoreBlobUploadError) as caught:
            await self._async_upload(registry, payload, maxAttempts=2)

        self.assertEqual(caught.exception.stage, STAGE_SESSION_STATE)
        self.assertIn("503", caught.exception.message)
        self.assertEqual(registry.methodSequence().count("PATCH"), 1)
        self.assertEqual(registry.methodSequence(), ["POST", "PATCH", "GET", "GET"])

    async def test_aNonRetryableQueryFailureAbortsAtOnce(self) -> None:
        payload = _payload(_CHUNK_SIZE + 50)
        registry = _ReconcilingRegistry(
            failPatchAttempts=(1,),
            failSessionStateAttempts=(1,),
            sessionStateFailureStatus=404,
        )

        with self.assertRaises(LoreBlobUploadError) as caught:
            await self._async_upload(registry, payload, maxAttempts=3)

        self.assertEqual(caught.exception.stage, STAGE_SESSION_STATE)
        self.assertEqual(caught.exception.statusCode, 404)
        self.assertIn("404", caught.exception.message)
        self.assertEqual(registry.methodSequence().count("GET"), 1)
        self.assertEqual(registry.methodSequence().count("PATCH"), 1)

    async def test_aTransientFinalizeFailureIsRetriedWithTheSameBytesAndDigest(
        self,
    ) -> None:
        payload = _payload(400)
        registry = _ReconcilingRegistry(failPutAttempts=(1,))

        result = await self._async_upload(registry, payload)

        self.assertEqual(registry.methodSequence()[-3:], ["PUT", "HEAD", "PUT"])
        self.assertEqual(
            result.digest, f"sha256:{hashlib.sha256(payload).hexdigest()}"
        )
        self.assertEqual(registry.storedByDigest[result.digest], payload)

    async def test_aPermanentFinalizeFailureIsReportedAfterTheAttemptBudget(
        self,
    ) -> None:
        registry = _ReconcilingRegistry(failPutAttempts=(1, 2, 3))

        with self.assertRaises(LoreBlobUploadError) as caught:
            await self._async_upload(registry, _payload(400), maxAttempts=3)

        self.assertEqual(caught.exception.stage, STAGE_FINALIZE)
        self.assertEqual(caught.exception.statusCode, 503)
        # Each failed `PUT` is followed by a probe, which finds nothing to accept.
        self.assertEqual(
            registry.methodSequence()[-6:],
            ["PUT", "HEAD", "PUT", "HEAD", "PUT", "HEAD"],
        )
        self.assertEqual(registry.methodSequence().count("PUT"), 3)
        self.assertEqual(registry.storedByDigest, {})

    def _waitingUploader(self, client, *, budget: float = 300.0, interval: float = 10.0, maxAttempts: int = 3):
        sleeps: list[float] = []

        async def _async_recordSleep(seconds: float) -> None:
            sleeps.append(seconds)

        uploader = LoreBlobUploader(
            client,
            chunkSizeBytes=_CHUNK_SIZE,
            maxAttempts=maxAttempts,
            deletionWaitBudgetSeconds=budget,
            deletionPollIntervalSeconds=interval,
            sleepFn=_async_recordSleep,
        )
        return uploader, sleeps

    async def _async_waitingUpload(self, registry, payload: bytes, **kwargs):
        client = registry.client()
        try:
            uploader, sleeps = self._waitingUploader(client, **kwargs)
            try:
                result = await uploader.async_uploadBlob(
                    repository=_REPOSITORY, source=io.BytesIO(payload)
                )
            except LoreBlobUploadError as exc:
                return exc, sleeps
            return result, sleeps
        finally:
            await client.aclose()

    async def test_aDeletionInProgressFinalizeWaitsAndThenLands(self) -> None:
        # The retry waits out the sweep, up to a bounded number of ticks
        # (LORE_API_DESIGN.md, "Concurrent pushes"). Carried item, PR 7.
        payload = _payload(400)
        registry = _ReconcilingRegistry(deletionInProgressPutAttempts=(1, 2))

        with self.assertLogs("lumecode.lumesof.lore.v1.client.blob_uploader", level="INFO") as logs:
            result, sleeps = await self._async_waitingUpload(registry, payload)

        self.assertEqual(sleeps, [10.0, 10.0])
        # A refused PUT is not a lost one: no reconciling probe between them.
        self.assertEqual(registry.methodSequence()[-3:], ["PUT", "PUT", "PUT"])
        self.assertEqual(registry.storedByDigest[result.digest], payload)
        self.assertTrue(any(result.digest in line for line in logs.output))

    async def test_theDeletionWaitIsBoundedByItsBudgetAndSurfacesThe409(self) -> None:
        registry = _ReconcilingRegistry(deletionInProgressPutAttempts=tuple(range(1, 100)))

        error, sleeps = await self._async_waitingUpload(
            registry, _payload(400), budget=25.0, interval=10.0
        )

        self.assertIsInstance(error, LoreBlobUploadError)
        self.assertEqual(error.stage, STAGE_FINALIZE)
        self.assertEqual(error.statusCode, 409)
        self.assertEqual(error.registryErrorCode, "object_deletion_in_progress")
        self.assertIn("re-run the push", error.message)
        self.assertEqual(sleeps, [10.0, 10.0, 5.0])
        self.assertEqual(registry.methodSequence().count("PUT"), 4)
        self.assertEqual(registry.storedByDigest, {})

    async def test_aConflictWithAnotherCodeIsTerminalWithoutWaiting(self) -> None:
        registry = _ReconcilingRegistry(conflictWithoutCodePutAttempts=(1,))

        error, sleeps = await self._async_waitingUpload(registry, _payload(400))

        self.assertIsInstance(error, LoreBlobUploadError)
        self.assertEqual(error.statusCode, 409)
        self.assertEqual(sleeps, [])
        self.assertEqual(registry.methodSequence().count("PUT"), 1)

    async def test_aDeletionInProgressManifestPublishWaitsAndThenLands(self) -> None:
        registry = _ReconcilingRegistry(deletionInProgressManifestAttempts=(1,))
        manifest = b'{"schemaVersion":2,"mediaType":"application/vnd.oci.image.manifest.v1+json"}'
        client = registry.client()
        try:
            uploader, sleeps = self._waitingUploader(client)
            await uploader.async_publishManifest(
                repository=_REPOSITORY, reference="v1", manifestBytes=manifest
            )
        finally:
            await client.aclose()

        self.assertEqual(sleeps, [10.0])
        self.assertEqual(registry.methodSequence(), ["PUT", "PUT"])
        self.assertEqual(len(registry.publishedManifests), 1)

    async def test_anExhaustedManifestDeletionWaitSurfacesThe409(self) -> None:
        registry = _ReconcilingRegistry(deletionInProgressManifestAttempts=tuple(range(1, 100)))
        client = registry.client()
        try:
            uploader, sleeps = self._waitingUploader(client, budget=20.0, interval=10.0)
            with self.assertRaises(LoreBlobUploadError) as caught:
                await uploader.async_publishManifest(
                    repository=_REPOSITORY, reference="v1", manifestBytes=b"{}"
                )
        finally:
            await client.aclose()

        self.assertEqual(caught.exception.stage, STAGE_PUBLISH_MANIFEST)
        self.assertEqual(caught.exception.statusCode, 409)
        self.assertEqual(sleeps, [10.0, 10.0])
        self.assertEqual(registry.methodSequence(), ["PUT", "PUT", "PUT"])

    def test_theDefaultBudgetCoversThreeSweepTicks(self) -> None:
        # One tick is not a promise the sweep makes: a tick drains a bounded
        # batch under fairness caps, so a marked row can wait out earlier
        # batches before its turn.
        self.assertEqual(OBJECT_DELETION_WAIT_BUDGET_SECONDS, 900.0)

    async def test_aRowQueuedBeyondTheFirstSweepBatchIsOutwaited(self) -> None:
        """A 409 that outlives one whole tick still lands within the budget.

        The sweep's per-instance and global caps can leave a marked row untouched
        by the first tick (or the second); the wait must survive that rather than
        fail a healthy push at the one-tick mark.
        """
        # 32 refusals at the 10 s poll interval = 320 s waited, past one 300 s
        # tick, before the sweep finally drains the row.
        registry = _ReconcilingRegistry(deletionInProgressPutAttempts=tuple(range(1, 33)))

        result, sleeps = await self._async_waitingUpload(
            registry, _payload(400), budget=OBJECT_DELETION_WAIT_BUDGET_SECONDS
        )

        self.assertNotIsInstance(result, LoreBlobUploadError)
        self.assertGreater(sum(sleeps), 300.0)
        self.assertEqual(registry.storedByDigest[result.digest], _payload(400))

    async def test_theLastAppendAttemptIsStillReconciled(self) -> None:
        """The budget bounds resends, not the query that decides whether to resend.

        The third and last `PATCH` lands with its response lost. Raising before the
        state query would report failure for a chunk LORe committed.
        """
        payload = _payload(_CHUNK_SIZE + 50)
        registry = _ReconcilingRegistry(
            failPatchAttempts=(1, 2, 3), applyBytesOnAttempts=(3,)
        )

        result = await self._async_upload(registry, payload, maxAttempts=3)

        self.assertEqual(
            registry.methodSequence(),
            ["POST", "PATCH", "GET", "PATCH", "GET", "PATCH", "GET", "PUT"],
        )
        self.assertEqual(registry.storedByDigest[result.digest], payload)

    async def test_aSingleAttemptBudgetStillReconciles(self) -> None:
        payload = _payload(_CHUNK_SIZE + 50)
        registry = _ReconcilingRegistry(
            failPatchAttempts=(1,), applyBytesBeforeFailing=True
        )

        result = await self._async_upload(registry, payload, maxAttempts=1)

        self.assertEqual(registry.methodSequence(), ["POST", "PATCH", "GET", "PUT"])
        self.assertEqual(registry.storedByDigest[result.digest], payload)

    async def test_aLostResponseOnTheLastAttemptSurvivesAFlakyQuery(self) -> None:
        """Each reconciling query gets the full budget, whichever append it follows.

        The first two `PATCH`es fail before landing; the third lands with its
        response lost. The query reconciling it then fails twice. A budget that
        shrank with the append attempt would give that query one try and report a
        committed chunk as failed.
        """
        payload = _payload(_CHUNK_SIZE + 50)
        registry = _ReconcilingRegistry(
            failPatchAttempts=(1, 2, 3),
            applyBytesOnAttempts=(3,),
            failSessionStateAttempts=(3, 4),
        )

        result = await self._async_upload(registry, payload, maxAttempts=3)

        self.assertEqual(
            registry.methodSequence(),
            ["POST", "PATCH", "GET", "PATCH", "GET", "PATCH", "GET", "GET", "GET", "PUT"],
        )
        self.assertEqual(registry.methodSequence().count("PATCH"), 3)
        self.assertEqual(registry.storedByDigest[result.digest], payload)

    async def test_aSingleAttemptUploadGetsOneQueryTry(self) -> None:
        """At `maxAttempts=1` the fixed query budget is one, so one flake aborts."""
        payload = _payload(_CHUNK_SIZE + 50)
        registry = _ReconcilingRegistry(
            failPatchAttempts=(1,),
            applyBytesBeforeFailing=True,
            failSessionStateAttempts=(1,),
        )

        with self.assertRaises(LoreBlobUploadError) as caught:
            await self._async_upload(registry, payload, maxAttempts=1)

        self.assertEqual(caught.exception.stage, STAGE_SESSION_STATE)
        self.assertEqual(registry.methodSequence(), ["POST", "PATCH", "GET"])

    async def test_anExhaustedBudgetStillReportsTheLastFailure(self) -> None:
        payload = _payload(_CHUNK_SIZE + 50)
        registry = _ReconcilingRegistry(failPatchAttempts=(1, 2))

        with self.assertRaises(LoreBlobUploadError) as caught:
            await self._async_upload(registry, payload, maxAttempts=2)

        self.assertEqual(caught.exception.stage, STAGE_APPEND_CHUNK)
        self.assertIn("after 2 attempts", caught.exception.message)
        self.assertIn("503", caught.exception.message)
        self.assertEqual(
            registry.methodSequence(), ["POST", "PATCH", "GET", "PATCH", "GET"]
        )

    async def test_theLastFinalizeAttemptIsReconciledByProbe(self) -> None:
        """LORe finalized the blob and the response was lost on the only attempt."""
        payload = _payload(400)
        registry = _ReconcilingRegistry(
            failPutAttempts=(1,), storeBeforeFailingPut=True
        )

        result = await self._async_upload(registry, payload, maxAttempts=1)

        self.assertEqual(registry.methodSequence()[-2:], ["PUT", "HEAD"])
        self.assertEqual(registry.storedByDigest[result.digest], payload)

    async def test_aTransientProbeFailureDuringFinalizeIsRetried(self) -> None:
        """A probe that fails transiently is unknown, not absent: the `PUT` repeats."""
        payload = _payload(400)
        registry = _ReconcilingRegistry(failPutAttempts=(1,), failHeadAttempts=(1,))

        result = await self._async_upload(registry, payload, maxAttempts=3)

        self.assertEqual(registry.methodSequence()[-3:], ["PUT", "HEAD", "PUT"])
        self.assertEqual(registry.storedByDigest[result.digest], payload)

    async def test_aTransportFailureOnTheFinalizeProbeIsRetried(self) -> None:
        """A dropped connection on the probe is unknown, not fatal: the `PUT` repeats."""
        payload = _payload(400)
        registry = _ReconcilingRegistry(
            failPutAttempts=(1,), raiseTransportOnHeadAttempts=(1,)
        )

        result = await self._async_upload(registry, payload, maxAttempts=3)

        self.assertEqual(registry.methodSequence()[-3:], ["PUT", "HEAD", "PUT"])
        self.assertEqual(registry.storedByDigest[result.digest], payload)

    async def test_aPermanentProbeFailureDuringFinalizeAborts(self) -> None:
        registry = _ReconcilingRegistry(
            failPutAttempts=(1,), failHeadAttempts=(1,), headFailureStatus=401
        )

        with self.assertRaises(LoreBlobUploadError) as caught:
            await self._async_upload(registry, _payload(400), maxAttempts=3)

        self.assertEqual(caught.exception.stage, STAGE_PROBE_BLOB)
        self.assertEqual(caught.exception.statusCode, 401)
        self.assertEqual(registry.methodSequence().count("PUT"), 1)

    async def test_aBudgetEndingOnAProbeFailureReportsIt(self) -> None:
        # The probe answers 502 and the `PUT` 503, so the status in the message
        # shows which failure was reported.
        registry = _ReconcilingRegistry(
            failPutAttempts=(1,), failHeadAttempts=(1,), headFailureStatus=502
        )

        with self.assertRaises(LoreBlobUploadError) as caught:
            await self._async_upload(registry, _payload(400), maxAttempts=1)

        self.assertEqual(caught.exception.stage, STAGE_FINALIZE)
        self.assertIn("after 1 attempts", caught.exception.message)
        self.assertIn("502", caught.exception.message)

    async def test_aTimeoutOrRateLimitedAppendIsRetried(self) -> None:
        payload = _payload(_CHUNK_SIZE * 2 + 50)
        for patchFailureStatus in (408, 429):
            with self.subTest(patchFailureStatus=patchFailureStatus):
                registry = _ReconcilingRegistry(
                    failPatchAttempts=(1,), patchFailureStatus=patchFailureStatus
                )

                result = await self._async_upload(registry, payload)

                self.assertEqual(registry.storedByDigest[result.digest], payload)
                self.assertEqual(
                    registry.methodSequence()[:4], ["POST", "PATCH", "GET", "PATCH"]
                )

    async def test_aPermanentRejectionIsNotRetried(self) -> None:
        """A 400 means the request is wrong; resending it unchanged wastes a trip."""
        payload = _payload(_CHUNK_SIZE * 2)
        registry = _FakeRegistry(failStatusByMethod={"PATCH": 400})
        client = registry.client()
        try:
            uploader = LoreBlobUploader(client, chunkSizeBytes=_CHUNK_SIZE)
            with self.assertRaises(LoreBlobUploadError):
                await uploader.async_uploadBlob(
                    repository=_REPOSITORY, source=io.BytesIO(payload)
                )
        finally:
            await client.aclose()

        self.assertEqual(registry.bodySizes("PATCH"), [_CHUNK_SIZE])


class LoreBlobUploaderTransportFailureTest(IsolatedAsyncioTestCase):
    """A dropped connection must name the step, not escape as a raw httpx error.

    The retry loops handled their own transport failures; the single-shot requests
    did not, so a reset during session creation propagated past every caller's
    handler and crashed a smoke run with a traceback instead of reporting a stage.
    """

    async def _async_failureFor(self, method: str, **kwargs):
        _registry, error = await self._async_failureWithRegistryFor(method, **kwargs)
        return error

    async def _async_failureWithRegistryFor(self, method: str, **kwargs):
        registry = _ReconcilingRegistry(raiseTransportOn=method)
        client = registry.client()
        try:
            uploader = LoreBlobUploader(
                client, chunkSizeBytes=_CHUNK_SIZE, maxAttempts=2
            )
            with self.assertRaises(LoreBlobUploadError) as caught:
                if method == "PUT-manifest":
                    await uploader.async_publishManifest(
                        repository=_REPOSITORY,
                        reference="v1",
                        manifestBytes=b'{"schemaVersion":2}',
                    )
                else:
                    await uploader.async_uploadBlob(
                        repository=_REPOSITORY,
                        source=io.BytesIO(_payload(_CHUNK_SIZE * 2)),
                        **kwargs,
                    )
            return registry, caught.exception
        finally:
            await client.aclose()

    async def test_aResetWhileProbingIsReportedAgainstTheProbe(self) -> None:
        digest = f"sha256:{hashlib.sha256(_payload(10)).hexdigest()}"

        error = await self._async_failureFor("HEAD", expectedDigest=digest)

        self.assertEqual(error.stage, STAGE_PROBE_BLOB)
        self.assertIn("transport failure", error.message)

    async def test_aResetWhileCreatingTheSessionIsReportedAgainstCreation(self) -> None:
        error = await self._async_failureFor("POST")

        self.assertEqual(error.stage, STAGE_CREATE_SESSION)
        self.assertIn("transport failure", error.message)

    async def test_aResetWhilePublishingAManifestIsReportedAgainstPublish(self) -> None:
        registry = _ReconcilingRegistry(raiseTransportOn="PUT")
        client = registry.client()
        try:
            uploader = LoreBlobUploader(client)
            with self.assertRaises(LoreBlobUploadError) as caught:
                await uploader.async_publishManifest(
                    repository=_REPOSITORY,
                    reference="v1",
                    manifestBytes=b'{"schemaVersion":2}',
                )
        finally:
            await client.aclose()

        self.assertEqual(caught.exception.stage, STAGE_PUBLISH_MANIFEST)

    async def test_aResetWhileAppendingIsRetriedThenReported(self) -> None:
        """The retry loop already covered this; asserted so it stays covered."""
        registry, error = await self._async_failureWithRegistryFor("PATCH")

        self.assertEqual(error.stage, STAGE_APPEND_CHUNK)
        self.assertIn("connection reset by peer", error.message)
        # With two attempts: each reset is reconciled, the first is resent and the
        # second reported once the session confirms the chunk never landed. Without
        # this the test would pass for a loop that never retried.
        self.assertEqual(
            registry.methodSequence(), ["POST", "PATCH", "GET", "PATCH", "GET"]
        )


class LoreBlobSkipAndManifestTest(IsolatedAsyncioTestCase):
    async def test_aBlobTheRegistryAlreadyHoldsIsNotUploaded(self) -> None:
        payload = _payload(_CHUNK_SIZE * 2)
        digest = f"sha256:{hashlib.sha256(payload).hexdigest()}"
        registry = _ReconcilingRegistry(
            existingBlobDigests=(digest,), existingBlobSizes={digest: len(payload)}
        )
        client = registry.client()
        try:
            uploader = LoreBlobUploader(client, chunkSizeBytes=_CHUNK_SIZE)
            result = await uploader.async_uploadBlob(
                repository=_REPOSITORY,
                source=io.BytesIO(payload),
                expectedDigest=digest,
            )
        finally:
            await client.aclose()

        self.assertTrue(result.alreadyPresent)
        self.assertEqual(result.digest, digest)
        self.assertEqual(result.sizeBytes, len(payload))
        self.assertEqual(registry.methodSequence(), ["HEAD"])

    async def test_aMalformedContentLengthReportsZero(self) -> None:
        """`int` accepts a sign, underscores and non-ASCII digits; a size does not.

        `\\xb2` arrives as the latin-1 superscript two, which `str.isdigit` accepts
        and `int` rejects, so it must be refused rather than raise.
        """
        payload = _payload(_CHUNK_SIZE)
        digest = f"sha256:{hashlib.sha256(payload).hexdigest()}"
        for rawValue in ("-5", "+7", "1_000", b"\xb2"):
            with self.subTest(rawValue=rawValue):
                registry = _ReconcilingRegistry(
                    existingBlobDigests=(digest,),
                    rawContentLength={digest: rawValue},
                )
                client = registry.client()
                try:
                    uploader = LoreBlobUploader(client, chunkSizeBytes=_CHUNK_SIZE)
                    result = await uploader.async_uploadBlob(
                        repository=_REPOSITORY,
                        source=io.BytesIO(payload),
                        expectedDigest=digest,
                    )
                finally:
                    await client.aclose()

                self.assertTrue(result.alreadyPresent)
                self.assertEqual(result.sizeBytes, 0)

    async def test_aBlobTheRegistryLacksIsUploadedNormally(self) -> None:
        payload = _payload(400)
        digest = f"sha256:{hashlib.sha256(payload).hexdigest()}"
        registry = _ReconcilingRegistry()
        client = registry.client()
        try:
            uploader = LoreBlobUploader(client, chunkSizeBytes=_CHUNK_SIZE)
            result = await uploader.async_uploadBlob(
                repository=_REPOSITORY,
                source=io.BytesIO(payload),
                expectedDigest=digest,
            )
        finally:
            await client.aclose()

        self.assertFalse(result.alreadyPresent)
        self.assertEqual(registry.methodSequence(), ["HEAD", "POST", "PUT"])

    async def test_anExpectedDigestThatDoesNotMatchIsAnError(self) -> None:
        """The skip decision was taken on this digest, so it has to be right."""
        registry = _ReconcilingRegistry()
        client = registry.client()
        try:
            uploader = LoreBlobUploader(client, chunkSizeBytes=_CHUNK_SIZE)
            with self.assertRaises(LoreBlobUploadError) as caught:
                await uploader.async_uploadBlob(
                    repository=_REPOSITORY,
                    source=io.BytesIO(_payload(400)),
                    expectedDigest="sha256:" + "0" * 64,
                )
        finally:
            await client.aclose()

        self.assertEqual(caught.exception.stage, STAGE_FINALIZE)
        self.assertIn("expected", caught.exception.message)

    async def test_aManifestIsPublishedWithItsOwnMediaType(self) -> None:
        """An index published as an image manifest is not something LORe can detect."""
        manifestBytes = json.dumps(
            {"schemaVersion": 2, "mediaType": "application/vnd.oci.image.index.v1+json"},
            separators=(",", ":"),
        ).encode("utf-8")
        registry = _ReconcilingRegistry()
        client = registry.client()
        try:
            uploader = LoreBlobUploader(client)
            result = await uploader.async_publishManifest(
                repository=_REPOSITORY, reference="v1", manifestBytes=manifestBytes
            )
        finally:
            await client.aclose()

        reference, contentType, body = registry.publishedManifests[0]
        self.assertEqual(reference, "v1")
        self.assertEqual(contentType, "application/vnd.oci.image.index.v1+json")
        self.assertEqual(body, manifestBytes)
        self.assertEqual(
            result.digest, f"sha256:{hashlib.sha256(manifestBytes).hexdigest()}"
        )

    async def test_aManifestWithNoDeclaredTypeFallsBackToTheImageManifest(self) -> None:
        manifestBytes = b'{"schemaVersion":2}'
        registry = _ReconcilingRegistry()
        client = registry.client()
        try:
            uploader = LoreBlobUploader(client)
            await uploader.async_publishManifest(
                repository=_REPOSITORY, reference="v1", manifestBytes=manifestBytes
            )
        finally:
            await client.aclose()

        _reference, contentType, _body = registry.publishedManifests[0]
        self.assertEqual(contentType, "application/vnd.oci.image.manifest.v1+json")


if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    unittest.main()
