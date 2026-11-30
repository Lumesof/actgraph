"""The request shapes, retries and auth of `RegistryClient`, against fake registries.

The fakes are `httpx.MockTransport` handlers that record every request and
enforce what a real registry would. Cloud storage refuses a non-final request
below its minimum and accepts a final one of any size, so whether a chunk goes
out as a `PATCH` or as the closing `PUT` decides whether an upload works. A fake
that only reassembles bytes would accept either, so the tests check the
sequence too.
"""

from __future__ import annotations

import base64
import hashlib
import io
import json
import logging
import unittest
from unittest import IsolatedAsyncioTestCase

import httpx

from lumecode.base.python.chunking.chunker import PROVIDER_MINIMUM_CHUNK_BYTES
from lumecode.base.python.oci.registry_client import (
    DEFAULT_CHUNK_SIZE_BYTES,
    OBJECT_DELETION_WAIT_BUDGET_SECONDS,
    STAGE_APPEND_CHUNK,
    STAGE_CHECK_ACCESS,
    STAGE_CREATE_SESSION,
    STAGE_FETCH_BLOB,
    STAGE_FETCH_MANIFEST,
    STAGE_FETCH_TOKEN,
    STAGE_FINALIZE,
    STAGE_PROBE_BLOB,
    STAGE_PUSH_MANIFEST,
    STAGE_SESSION_STATE,
    RegistryClient,
    RegistryError,
    UploadResult,
)

_BASE_URL = "https://registry.test"
_REPOSITORY = "acme/operators/smoke-operator"
_CHUNK_SIZE = PROVIDER_MINIMUM_CHUNK_BYTES
_USERNAME = "robot"
_PASSWORD = "user-token-1"
_BASIC = "Basic " + base64.b64encode(f"{_USERNAME}:{_PASSWORD}".encode()).decode()
_MANIFEST_MEDIA_TYPE = "application/vnd.oci.image.manifest.v1+json"


def _payload(size: int) -> bytes:
    pattern = b"uploader-fixture-"
    return (pattern * (size // len(pattern) + 1))[:size]


def _digest(data: bytes) -> str:
    return f"sha256:{hashlib.sha256(data).hexdigest()}"


def _client(handler, **kwargs) -> RegistryClient:
    kwargs.setdefault("chunkSizeBytes", _CHUNK_SIZE)
    return RegistryClient(_BASE_URL, httpClient=httpx.AsyncClient(transport=httpx.MockTransport(handler)), **kwargs)


class _FakeRegistry:
    """Stores what it is given and records how it was given.

    It accepts a `PATCH` of any length, so a test that only checked success would
    pass for request shapes real storage rejects. The tests check the sequence.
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
        # Every Location carries `?_state=<token>`, one per session, and a PATCH,
        # PUT or session-state GET without it is refused, as `distribution` does.
        self._stateInLocationQuery = stateInLocationQuery
        # 1-based PATCH attempts answered with a 503, storing nothing.
        self._failPatchAttempts = set(failPatchAttempts)
        self._patchAttempts = 0

    def _sessionIdFor(self, path: str) -> str:
        return path.rsplit("/", 1)[1].split("-rot")[0]

    def _absoluteLocation(self, sessionId: str) -> str:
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
            return httpx.Response(failure, json={"errors": [{"code": "DENIED"}]}, request=request)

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
                headers={"Location": self._absoluteLocation(sessionId), "Range": f"0-{max(committed - 1, 0)}"},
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
                headers={"Location": location, "Range": f"0-{max(len(self._sessions[sessionId]) - 1, 0)}"},
                request=request,
            )
        if request.method == "PUT":
            sessionId = self._sessionIdFor(path)
            self._sessions[sessionId].extend(body)
            digest = request.url.params.get("digest", "")
            self.storedByDigest[digest] = bytes(self._sessions[sessionId])
            return httpx.Response(201, request=request)
        return httpx.Response(405, request=request)

    def methodSequence(self) -> list[str]:
        return [method for method, _path, _size in self.requests]

    def bodySizes(self, method: str) -> list[int]:
        return [size for verb, _path, size in self.requests if verb == method]


def _authenticatedRegistry(**kwargs) -> _FakeRegistry:
    return _FakeRegistry(expectedAuthorization=_BASIC, **kwargs)


class UploadShapeTest(IsolatedAsyncioTestCase):
    async def _async_upload(self, registry: _FakeRegistry, payload: bytes, *, asBytes: bool = False) -> UploadResult:
        async with _client(registry.handler, username=_USERNAME, password=_PASSWORD) as client:
            return await client.async_uploadBlob(
                repository=_REPOSITORY,
                digest=_digest(payload),
                source=payload if asBytes else io.BytesIO(payload),
            )

    async def test_aMultiChunkBlobSendsPatchesThenAClosingPut(self) -> None:
        payload = _payload(_CHUNK_SIZE * 2 + 1000)
        registry = _authenticatedRegistry()

        await self._async_upload(registry, payload)

        self.assertEqual(registry.methodSequence(), ["POST", "PATCH", "PATCH", "PUT"])
        self.assertEqual(registry.bodySizes("PATCH"), [_CHUNK_SIZE, _CHUNK_SIZE])
        self.assertEqual(registry.bodySizes("PUT"), [1000])
        self.assertEqual(registry.storedByDigest[_digest(payload)], payload)

    async def test_bytesAreAcceptedAsTheSource(self) -> None:
        payload = _payload(_CHUNK_SIZE + 7)
        registry = _authenticatedRegistry()

        await self._async_upload(registry, payload, asBytes=True)

        self.assertEqual(registry.methodSequence(), ["POST", "PATCH", "PUT"])
        self.assertEqual(registry.storedByDigest[_digest(payload)], payload)

    async def test_finalizeKeepsTheLocationQuery(self) -> None:
        """The POST's Location token comes back on every PATCH and on the PUT."""
        for size, expectedMethods in [
            (400, ["POST", "PUT"]),
            (_CHUNK_SIZE * 2 + 1000, ["POST", "PATCH", "PATCH", "PUT"]),
        ]:
            with self.subTest(size=size):
                payload = _payload(size)
                registry = _authenticatedRegistry(stateInLocationQuery=True)

                await self._async_upload(registry, payload)

                self.assertEqual(registry.methodSequence(), expectedMethods)
                self.assertEqual(registry.states[1:], ["token-session0"] * (len(expectedMethods) - 1))
                self.assertEqual(registry.storedByDigest[_digest(payload)], payload)

    async def test_sessionStateKeepsTheLocationQuery(self) -> None:
        """After a failed PATCH, the session-state GET carries the Location's token."""
        payload = _payload(_CHUNK_SIZE * 2 + 1000)
        registry = _authenticatedRegistry(stateInLocationQuery=True, failPatchAttempts=(1,))

        await self._async_upload(registry, payload)

        self.assertEqual(registry.methodSequence(), ["POST", "PATCH", "GET", "PATCH", "PATCH", "PUT"])
        self.assertEqual(registry.states[1:], ["token-session0"] * 5)
        self.assertEqual(registry.storedByDigest[_digest(payload)], payload)

    async def test_aSubChunkBlobSendsNoPatchAtAll(self) -> None:
        """A few hundred bytes cannot go out as a `PATCH`; they ride the closing request."""
        payload = _payload(400)
        registry = _authenticatedRegistry()

        await self._async_upload(registry, payload)

        self.assertEqual(registry.methodSequence(), ["POST", "PUT"])
        self.assertEqual(registry.bodySizes("PUT"), [400])

    async def test_theStoredBytesReassembleToTheSourceDigest(self) -> None:
        payload = _payload(_CHUNK_SIZE * 3 + 77)
        registry = _authenticatedRegistry()

        await self._async_upload(registry, payload)

        self.assertEqual(registry.storedByDigest[_digest(payload)], payload)

    async def test_anEmptyBlobStillSendsAClosingRequest(self) -> None:
        registry = _authenticatedRegistry()

        await self._async_upload(registry, b"")

        self.assertEqual(registry.methodSequence(), ["POST", "PUT"])
        self.assertEqual(registry.bodySizes("PUT"), [0])
        self.assertEqual(registry.storedByDigest[_digest(b"")], b"")

    async def test_aRotatedUploadLocationIsFollowed(self) -> None:
        payload = _payload(_CHUNK_SIZE * 2 + 5)
        registry = _authenticatedRegistry(rotateLocationPerChunk=True)

        await self._async_upload(registry, payload)

        patchPaths = [path for method, path, _size in registry.requests if method == "PATCH"]
        putPaths = [path for method, path, _size in registry.requests if method == "PUT"]
        self.assertTrue(patchPaths[1].endswith("-rot1"), patchPaths)
        self.assertTrue(putPaths[0].endswith("-rot2"), putPaths)
        self.assertEqual(registry.storedByDigest[_digest(payload)], payload)

    async def test_anEmptyLocationHeaderKeepsTheCurrentLocation(self) -> None:
        """A present-but-empty `Location:` must not send the next request to the base URL."""
        payload = _payload(_CHUNK_SIZE * 2 + 5)
        registry = _authenticatedRegistry(emptyLocationOnPatch=True)

        await self._async_upload(registry, payload)

        sessionPath = f"/v2/{_REPOSITORY}/blobs/uploads/session0"
        followedPaths = [path for method, path, _size in registry.requests if method in ("PATCH", "PUT")]
        self.assertEqual(followedPaths, [sessionPath] * 3)
        self.assertEqual(registry.storedByDigest[_digest(payload)], payload)

    async def test_theResultCountsTheBytesAndChunksOfAMultiChunkBlob(self) -> None:
        payload = _payload(_CHUNK_SIZE * 2 + 1000)

        result = await self._async_upload(_authenticatedRegistry(), payload)

        self.assertEqual(result, UploadResult(sizeBytes=len(payload), chunkCount=3))

    async def test_theResultOfASubChunkBlobIsOneChunk(self) -> None:
        payload = _payload(400)

        result = await self._async_upload(_authenticatedRegistry(), payload)

        self.assertEqual(result, UploadResult(sizeBytes=400, chunkCount=1))

    async def test_theResultOfAnEmptyBlobIsOneEmptyChunk(self) -> None:
        result = await self._async_upload(_authenticatedRegistry(), b"")

        self.assertEqual(result, UploadResult(sizeBytes=0, chunkCount=1))

    async def test_theDigestTravelsOnTheClosingRequest(self) -> None:
        payload = _payload(_CHUNK_SIZE + 10)
        registry = _authenticatedRegistry()

        await self._async_upload(registry, payload)

        self.assertIn(_digest(payload), registry.storedByDigest)


class UploadFailureTest(IsolatedAsyncioTestCase):
    async def _async_expectFailure(self, registry, payload: bytes) -> RegistryError:
        async with _client(registry.handler) as client:
            with self.assertRaises(RegistryError) as caught:
                await client.async_uploadBlob(
                    repository=_REPOSITORY, digest=_digest(payload), source=io.BytesIO(payload)
                )
        return caught.exception

    async def test_aRejectedSessionIsReportedAgainstCreation(self) -> None:
        error = await self._async_expectFailure(_FakeRegistry(failStatusByMethod={"POST": 403}), _payload(100))

        self.assertEqual(error.stage, STAGE_CREATE_SESSION)
        self.assertEqual(error.status, 403)

    async def test_aSessionResponseWithoutALocationIsReportedAgainstCreation(self) -> None:
        error = await self._async_expectFailure(_FakeRegistry(omitLocationOnPost=True), _payload(100))

        self.assertEqual(error.stage, STAGE_CREATE_SESSION)
        self.assertEqual(error.status, 202)
        self.assertIn("Location", str(error))

    async def test_aRejectedChunkIsReportedAgainstTheAppend(self) -> None:
        error = await self._async_expectFailure(_FakeRegistry(failStatusByMethod={"PATCH": 400}), _payload(_CHUNK_SIZE * 2))

        self.assertEqual(error.stage, STAGE_APPEND_CHUNK)
        self.assertIn("offset 0", str(error))

    async def test_aRejectedFinalizeIsReportedAgainstFinalization(self) -> None:
        error = await self._async_expectFailure(_FakeRegistry(failStatusByMethod={"PUT": 400}), _payload(100))

        self.assertEqual(error.stage, STAGE_FINALIZE)

    async def test_aDigestThatDoesNotMatchTheSourceIsAnError(self) -> None:
        """The caller decided what to upload by this digest, so a wrong one stops the PUT."""
        registry = _ReconcilingRegistry()
        async with _client(registry.handler) as client:
            with self.assertRaises(RegistryError) as caught:
                await client.async_uploadBlob(
                    repository=_REPOSITORY, digest="sha256:" + "0" * 64, source=io.BytesIO(_payload(400))
                )

        self.assertEqual(caught.exception.stage, STAGE_FINALIZE)
        self.assertIn("hashed to", str(caught.exception))
        self.assertNotIn("PUT", registry.methodSequence())
        self.assertEqual(registry.storedByDigest, {})


class _ReconcilingRegistry:
    """A registry that can lose responses, reject chunks, and already hold blobs.

    It tells apart a `PATCH` that fails after its bytes were applied from one
    that fails before. The client cannot tell them apart from the failure, and
    they need opposite recoveries.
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
        failHeadAttempts: tuple[int, ...] = (),
        headFailureStatus: int = 503,
        raiseTransportOnHeadAttempts: tuple[int, ...] = (),
        deletionInProgressPutAttempts: tuple[int, ...] = (),
        deletionInProgressManifestAttempts: tuple[int, ...] = (),
        conflictWithoutCodePutAttempts: tuple[int, ...] = (),
        partialPatchBytes: dict[int, int] | None = None,
        partialPutBytes: dict[int, int] | None = None,
        rangeHeader: str | None = None,
        stateLocation: str = "",
        overrideStateAttempts: tuple[int, ...] | None = None,
        put416Attempts: tuple[int, ...] = (),
        headStatusByAttempt: dict[int, int] | None = None,
        uploadLocation: str = f"/v2/{_REPOSITORY}/blobs/uploads/session0",
    ) -> None:
        self.patchBodies: list[bytes] = []
        # The URL and the Authorization header ("" when absent) of every request, in order.
        self.urls: list[httpx.URL] = []
        self.authorizations: list[str] = []
        # The query of every request, in order.
        self.queries: list[str] = []
        self.putBodies: list[bytes] = []
        # The `Content-Range` of every `PATCH`, "" when absent.
        self.patchContentRanges: list[str] = []
        self.requests: list[tuple[str, str]] = []
        self.storedByDigest: dict[str, bytes] = {}
        self.publishedManifests: list[tuple[str, str, bytes]] = []
        self._existing = set(existingBlobDigests)
        self._failPatchAttempts = set(failPatchAttempts)
        self._applyBytesBeforeFailing = applyBytesBeforeFailing
        # 1-based failing `PATCH` attempts that apply their bytes before failing;
        # `applyBytesBeforeFailing` means every failing attempt does.
        self._applyBytesOnAttempts = set(applyBytesOnAttempts)
        # A failing closing `PUT` still stores the blob, so a later `HEAD` finds it.
        self._storeBeforeFailingPut = storeBeforeFailingPut
        self._confirmedOffsetOverride = confirmedOffsetOverride
        self._raiseTransportOn = raiseTransportOn
        self._session = bytearray()
        self._patchAttempts = 0
        self._failSessionStateAttempts = set(failSessionStateAttempts)
        self._sessionStateFailureStatus = sessionStateFailureStatus
        self._sessionStateAttempts = 0
        self._failPutAttempts = set(failPutAttempts)
        self._putAttempts = 0
        self._patchFailureStatus = patchFailureStatus
        self._omitUploadIdOnPost = omitUploadIdOnPost
        self._failHeadAttempts = set(failHeadAttempts)
        self._headAttempts = 0
        self._headFailureStatus = headFailureStatus
        # 1-based blob `HEAD` attempts answered with the given status, overriding the above.
        self._headStatusByAttempt = dict(headStatusByAttempt or {})
        self._raiseTransportOnHeadAttempts = set(raiseTransportOnHeadAttempts)
        # 1-based blob `PUT` and manifest `PUT` attempts answered with
        # `409 object_deletion_in_progress`, storing nothing.
        self._deletionInProgressPutAttempts = set(deletionInProgressPutAttempts)
        self._deletionInProgressManifestAttempts = set(deletionInProgressManifestAttempts)
        self._manifestAttempts = 0
        # 1-based blob `PUT` attempts answered with a `409` carrying another code.
        self._conflictWithoutCodePutAttempts = set(conflictWithoutCodePutAttempts)
        # 1-based failing `PATCH` and `PUT` attempts that keep only their first
        # n bytes, as `distribution` does with a request cut off mid-body.
        self._partialPatchBytes = dict(partialPatchBytes or {})
        self._partialPutBytes = dict(partialPutBytes or {})
        # Sent in place of the computed `Range` on a session-state answer; "" omits it.
        self._rangeHeader = rangeHeader
        # Sent as the `Location` of every session-state answer when given.
        self._stateLocation = stateLocation
        # 1-based session-state answers that use `confirmedOffsetOverride`; None means all.
        self._overrideStateAttempts = None if overrideStateAttempts is None else set(overrideStateAttempts)
        # 1-based blob `PUT` attempts refused with `416`, storing nothing, as
        # `distribution` refuses a PUT whose Location offset is stale.
        self._put416Attempts = set(put416Attempts)
        # The POST answers with this Location. Only requests to its host and path
        # reach the session, and when it has a query, they must carry it.
        self._uploadLocation = uploadLocation
        self._uploadUrl = httpx.URL(_BASE_URL).join(uploadLocation)

    def _isSession(self, request: httpx.Request) -> bool:
        return request.url.host == self._uploadUrl.host and request.url.path == self._uploadUrl.path

    def _carriesUploadQuery(self, request: httpx.Request) -> bool:
        return all(request.url.params.get(key) == value for key, value in self._uploadUrl.params.items())

    @staticmethod
    def _conflict(request: httpx.Request, code: str = "object_deletion_in_progress") -> httpx.Response:
        return httpx.Response(
            409, json={"errors": [{"code": code, "message": "object is being deleted; retry the push"}]}, request=request
        )

    def handler(self, request: httpx.Request) -> httpx.Response:
        path = request.url.path
        body = request.content or b""
        self.requests.append((request.method, path))
        self.queries.append(request.url.query.decode())
        self.urls.append(request.url)
        self.authorizations.append(request.headers.get("authorization", ""))

        if request.method == self._raiseTransportOn:
            raise httpx.ConnectError("connection reset by peer", request=request)

        if request.method == "HEAD" and "/blobs/" in path:
            self._headAttempts += 1
            if self._headAttempts in self._raiseTransportOnHeadAttempts:
                raise httpx.ConnectError("connection reset by peer", request=request)
            if self._headAttempts in self._headStatusByAttempt:
                return httpx.Response(self._headStatusByAttempt[self._headAttempts], request=request)
            if self._headAttempts in self._failHeadAttempts:
                return httpx.Response(self._headFailureStatus, request=request)
            digest = path.rsplit("/", 1)[1]
            present = digest in self._existing
            return httpx.Response(
                200 if present else 404, headers={"Docker-Content-Digest": digest} if present else {}, request=request
            )
        if request.method == "POST":
            headers = {"Location": self._uploadLocation}
            if not self._omitUploadIdOnPost:
                headers["Docker-Upload-UUID"] = "session0"
            return httpx.Response(202, headers=headers, request=request)
        if request.method in ("GET", "PATCH", "PUT") and "/manifests/" not in path:
            if not self._isSession(request):
                return httpx.Response(404, json={"errors": [{"code": "BLOB_UPLOAD_UNKNOWN"}]}, request=request)
            if not self._carriesUploadQuery(request):
                return httpx.Response(404, json={"errors": [{"code": "BLOB_UPLOAD_INVALID"}]}, request=request)
        if request.method == "GET":
            self._sessionStateAttempts += 1
            if self._sessionStateAttempts in self._failSessionStateAttempts:
                return httpx.Response(self._sessionStateFailureStatus, request=request)
            useOverride = self._confirmedOffsetOverride is not None and (
                self._overrideStateAttempts is None or self._sessionStateAttempts in self._overrideStateAttempts
            )
            confirmed = self._confirmedOffsetOverride if useOverride else len(self._session)
            rangeHeader = f"0-{confirmed - 1}" if confirmed > 0 else "0-0"
            if self._rangeHeader is not None:
                rangeHeader = self._rangeHeader
            headers = {"Range": rangeHeader} if rangeHeader else {}
            if self._stateLocation:
                headers["Location"] = self._stateLocation
            return httpx.Response(204, headers=headers, request=request)
        if request.method == "PATCH":
            self._patchAttempts += 1
            self.patchBodies.append(body)
            contentRange = request.headers.get("content-range", "")
            self.patchContentRanges.append(contentRange)
            if contentRange and contentRange.split("-")[0] != str(len(self._session)):
                return httpx.Response(416, json={"errors": [{"code": "RANGE_INVALID"}]}, request=request)
            if self._patchAttempts in self._failPatchAttempts:
                if self._applyBytesBeforeFailing or self._patchAttempts in self._applyBytesOnAttempts:
                    self._session.extend(body)
                if self._patchAttempts in self._partialPatchBytes:
                    self._session.extend(body[: self._partialPatchBytes[self._patchAttempts]])
                return httpx.Response(self._patchFailureStatus, request=request)
            self._session.extend(body)
            return httpx.Response(202, request=request)
        if request.method == "PUT" and "/manifests/" not in path:
            self._putAttempts += 1
            if self._putAttempts in self._deletionInProgressPutAttempts:
                return self._conflict(request)
            if self._putAttempts in self._conflictWithoutCodePutAttempts:
                return self._conflict(request, code="BLOB_UPLOAD_INVALID")
            self.putBodies.append(body)
            if self._putAttempts in self._put416Attempts:
                return httpx.Response(416, json={"errors": [{"code": "RANGE_INVALID"}]}, request=request)
            failing = self._putAttempts in self._failPutAttempts
            if failing and self._putAttempts in self._partialPutBytes:
                self._session.extend(body[: self._partialPutBytes[self._putAttempts]])
                return httpx.Response(503, request=request)
            if failing and not self._storeBeforeFailingPut:
                return httpx.Response(503, request=request)
            self._session.extend(body)
            digest = request.url.params.get("digest", "")
            if _digest(bytes(self._session)) != digest:
                return httpx.Response(400, json={"errors": [{"code": "DIGEST_INVALID"}]}, request=request)
            self.storedByDigest[digest] = bytes(self._session)
            self._existing.add(digest)
            if failing:
                return httpx.Response(503, request=request)
            return httpx.Response(201, request=request)
        if request.method == "PUT" and "/manifests/" in path:
            self._manifestAttempts += 1
            if self._manifestAttempts in self._deletionInProgressManifestAttempts:
                return self._conflict(request)
            self.publishedManifests.append((path.rsplit("/", 1)[1], request.headers.get("content-type", ""), body))
            return httpx.Response(201, headers={"Docker-Content-Digest": _digest(body)}, request=request)
        return httpx.Response(405, request=request)

    def methodSequence(self) -> list[str]:
        return [method for method, _path in self.requests]


class UploadReconcileTest(IsolatedAsyncioTestCase):
    async def _async_upload(self, registry, payload: bytes, *, maxAttempts: int = 3, **clientOptions) -> None:
        async with _client(registry.handler, maxAttempts=maxAttempts, **clientOptions) as client:
            await client.async_uploadBlob(repository=_REPOSITORY, digest=_digest(payload), source=io.BytesIO(payload))

    async def test_aChunkLostBeforeItLandedIsResentByteIdentically(self) -> None:
        """The bytes are compared, not the length: a same-sized but shifted retry would corrupt the blob."""
        payload = _payload(_CHUNK_SIZE * 2 + 50)
        registry = _ReconcilingRegistry(failPatchAttempts=(1,))

        await self._async_upload(registry, payload)

        self.assertEqual(registry.patchBodies[0], registry.patchBodies[1])
        self.assertEqual(registry.storedByDigest[_digest(payload)], payload)

    async def test_aLostResponseDoesNotDuplicateTheChunk(self) -> None:
        """The bytes landed and the response was lost; resending would append them twice."""
        payload = _payload(_CHUNK_SIZE * 2 + 50)
        registry = _ReconcilingRegistry(failPatchAttempts=(1,), applyBytesBeforeFailing=True)

        await self._async_upload(registry, payload)

        self.assertEqual(registry.storedByDigest[_digest(payload)], payload)
        self.assertEqual(registry.methodSequence(), ["POST", "PATCH", "GET", "PATCH", "PUT"])

    async def test_anInterruptedUploadEndsAtTheSameBytesAsACleanOne(self) -> None:
        payload = _payload(_CHUNK_SIZE * 3 + 77)

        clean = _ReconcilingRegistry()
        await self._async_upload(clean, payload)
        interrupted = _ReconcilingRegistry(failPatchAttempts=(2,))
        await self._async_upload(interrupted, payload)

        self.assertEqual(clean.storedByDigest[_digest(payload)], interrupted.storedByDigest[_digest(payload)])

    async def test_aSessionConfirmedOutsideTheChunkIsAnError(self) -> None:
        """Resuming from before the chunk would need bytes the client no longer holds."""
        payload = _payload(_CHUNK_SIZE * 3 + 50)
        # The second chunk fails; the session reports an offset before it, or past it.
        for override in (7, _CHUNK_SIZE * 2 + 1):
            with self.subTest(confirmedOffset=override):
                registry = _ReconcilingRegistry(failPatchAttempts=(2,), confirmedOffsetOverride=override)

                with self.assertRaises(RegistryError) as caught:
                    await self._async_upload(registry, payload)

                self.assertEqual(caught.exception.stage, STAGE_APPEND_CHUNK)
                self.assertIn("outside chunk 1", str(caught.exception))
                self.assertEqual(registry.methodSequence(), ["POST", "PATCH", "PATCH", "GET"])

    async def test_aChunkCutOffMidBodyResendsOnlyTheTail(self) -> None:
        """The session kept part of the chunk; the next `PATCH` carries exactly the rest."""
        payload = _payload(_CHUNK_SIZE * 2 + 50)
        registry = _ReconcilingRegistry(failPatchAttempts=(2,), partialPatchBytes={2: 1000})

        await self._async_upload(registry, payload)

        self.assertEqual(registry.methodSequence(), ["POST", "PATCH", "PATCH", "GET", "PATCH", "PUT"])
        self.assertEqual(registry.patchBodies[2], payload[_CHUNK_SIZE + 1000 : _CHUNK_SIZE * 2])
        self.assertEqual(
            registry.patchContentRanges,
            [f"0-{_CHUNK_SIZE - 1}", f"{_CHUNK_SIZE}-{_CHUNK_SIZE * 2 - 1}", f"{_CHUNK_SIZE + 1000}-{_CHUNK_SIZE * 2 - 1}"],
        )
        self.assertEqual(registry.storedByDigest[_digest(payload)], payload)

    async def test_everyPatchNamesItsRange(self) -> None:
        """The first send of each chunk carries its `Content-Range` too."""
        payload = _payload(_CHUNK_SIZE * 3 + 50)
        registry = _ReconcilingRegistry()

        await self._async_upload(registry, payload)

        self.assertEqual(
            registry.patchContentRanges,
            [f"{index * _CHUNK_SIZE}-{(index + 1) * _CHUNK_SIZE - 1}" for index in range(3)],
        )

    async def test_aRefusedRangeAsksTheSessionAgain(self) -> None:
        """A state answer behind the session's real size makes the tail start too early.

        The registry refuses it with `416`; the client asks the state again and
        sends from the offset it now reports.
        """
        payload = _payload(_CHUNK_SIZE * 2 + 50)
        registry = _ReconcilingRegistry(
            failPatchAttempts=(2,),
            partialPatchBytes={2: 1000},
            confirmedOffsetOverride=_CHUNK_SIZE + 500,
            overrideStateAttempts=(1,),
        )

        await self._async_upload(registry, payload)

        self.assertEqual(
            registry.methodSequence(), ["POST", "PATCH", "PATCH", "GET", "PATCH", "GET", "PATCH", "PUT"]
        )
        self.assertEqual(
            registry.patchContentRanges[2:],
            [f"{_CHUNK_SIZE + 500}-{_CHUNK_SIZE * 2 - 1}", f"{_CHUNK_SIZE + 1000}-{_CHUNK_SIZE * 2 - 1}"],
        )
        self.assertEqual(registry.storedByDigest[_digest(payload)], payload)

    async def test_aRangeRefusedOnEveryAttemptUsesUpTheBudget(self) -> None:
        payload = _payload(_CHUNK_SIZE * 2 + 50)
        registry = _ReconcilingRegistry(
            failPatchAttempts=(2,), partialPatchBytes={2: 1000}, confirmedOffsetOverride=_CHUNK_SIZE + 500
        )

        with self.assertRaises(RegistryError) as caught:
            await self._async_upload(registry, payload, maxAttempts=3)

        self.assertEqual(caught.exception.stage, STAGE_APPEND_CHUNK)
        self.assertEqual(caught.exception.status, 416)
        self.assertIn(f"after 3 attempts, the last sent from offset {_CHUNK_SIZE + 500}", str(caught.exception))
        self.assertEqual(
            registry.methodSequence(), ["POST", "PATCH", "PATCH", "GET", "PATCH", "GET", "PATCH", "GET"]
        )

    async def test_aRefusedClosingPutAsksTheSessionAgain(self) -> None:
        payload = _payload(_CHUNK_SIZE + 5000)
        registry = _ReconcilingRegistry(failPutAttempts=(1,), partialPutBytes={1: 3000}, put416Attempts=(2,))

        await self._async_upload(registry, payload)

        self.assertEqual(
            registry.methodSequence(), ["POST", "PATCH", "PUT", "HEAD", "GET", "PUT", "HEAD", "GET", "PUT"]
        )
        self.assertEqual(registry.putBodies[1:], [payload[_CHUNK_SIZE + 3000 :]] * 2)
        self.assertEqual(registry.storedByDigest[_digest(payload)], payload)

    async def test_aTailThatFailsAgainIsReconciledFromTheNewOffset(self) -> None:
        """The tail resend counts as an attempt and is itself reconciled."""
        payload = _payload(_CHUNK_SIZE + 50)
        registry = _ReconcilingRegistry(failPatchAttempts=(1, 2), partialPatchBytes={1: 1000, 2: 500})

        await self._async_upload(registry, payload, maxAttempts=3)

        self.assertEqual(registry.methodSequence(), ["POST", "PATCH", "GET", "PATCH", "GET", "PATCH", "PUT"])
        self.assertEqual(registry.patchContentRanges[1:], [f"1000-{_CHUNK_SIZE - 1}", f"1500-{_CHUNK_SIZE - 1}"])
        self.assertEqual(registry.storedByDigest[_digest(payload)], payload)

    async def test_tailResendsSpendTheAttemptBudget(self) -> None:
        payload = _payload(_CHUNK_SIZE + 50)
        registry = _ReconcilingRegistry(failPatchAttempts=(1, 2), partialPatchBytes={1: 1000, 2: 500})

        with self.assertRaises(RegistryError) as caught:
            await self._async_upload(registry, payload, maxAttempts=2)

        self.assertEqual(caught.exception.stage, STAGE_APPEND_CHUNK)
        self.assertIn("after 2 attempts", str(caught.exception))
        self.assertEqual(registry.methodSequence(), ["POST", "PATCH", "GET", "PATCH", "GET"])

    async def test_aNonRetryableTailFailureAbortsAtOnce(self) -> None:
        payload = _payload(_CHUNK_SIZE + 50)
        registry = _ReconcilingRegistry(failPatchAttempts=(1,), partialPatchBytes={1: 1000})

        # The tail is refused outright.
        def refuseTail(request: httpx.Request, inner=registry.handler) -> httpx.Response:
            if request.method == "PATCH" and request.headers.get("content-range", "").startswith("1000-"):
                registry.requests.append((request.method, request.url.path))
                return httpx.Response(400, json={"errors": [{"code": "BLOB_UPLOAD_INVALID"}]}, request=request)
            return inner(request)

        async with _client(refuseTail) as client:
            with self.assertRaises(RegistryError) as caught:
                await client.async_uploadBlob(repository=_REPOSITORY, digest=_digest(payload), source=payload)

        self.assertEqual(caught.exception.stage, STAGE_APPEND_CHUNK)
        self.assertEqual(caught.exception.status, 400)
        self.assertEqual(registry.methodSequence(), ["POST", "PATCH", "GET", "PATCH"])

    async def test_aSessionStateWithoutAUsableRangeIsAnError(self) -> None:
        """Without the offset a resend could append bytes the registry holds."""
        payload = _payload(_CHUNK_SIZE + 50)
        for rangeHeader in ("", "garbage", "5-9"):
            with self.subTest(rangeHeader=rangeHeader):
                registry = _ReconcilingRegistry(failPatchAttempts=(1,), rangeHeader=rangeHeader)

                with self.assertRaises(RegistryError) as caught:
                    await self._async_upload(registry, payload)

                self.assertEqual(caught.exception.stage, STAGE_SESSION_STATE)
                self.assertIn("Range", str(caught.exception))
                self.assertEqual(registry.methodSequence(), ["POST", "PATCH", "GET"])

    async def test_aTransientStateQueryIsRetriedNotFatal(self) -> None:
        payload = _payload(_CHUNK_SIZE + 50)
        registry = _ReconcilingRegistry(failPatchAttempts=(1,), failSessionStateAttempts=(1,))

        await self._async_upload(registry, payload, maxAttempts=3)

        self.assertEqual(registry.methodSequence(), ["POST", "PATCH", "GET", "GET", "PATCH", "PUT"])
        self.assertEqual(registry.storedByDigest[_digest(payload)], payload)

    async def test_aCommittedChunkWithFlakyQueriesIsNeverResent(self) -> None:
        """The chunk landed and the query flaked; it is asked again, and the chunk is not resent."""
        payload = _payload(_CHUNK_SIZE + 50)
        registry = _ReconcilingRegistry(
            failPatchAttempts=(1,), applyBytesBeforeFailing=True, failSessionStateAttempts=(1,)
        )

        await self._async_upload(registry, payload, maxAttempts=3)

        self.assertEqual(registry.methodSequence(), ["POST", "PATCH", "GET", "GET", "PUT"])
        self.assertEqual(registry.storedByDigest[_digest(payload)], payload)

    async def test_anExhaustedQueryBudgetReportsTheQueryFailure(self) -> None:
        payload = _payload(_CHUNK_SIZE + 50)
        registry = _ReconcilingRegistry(failPatchAttempts=(1,), failSessionStateAttempts=tuple(range(1, 10)))

        with self.assertRaises(RegistryError) as caught:
            await self._async_upload(registry, payload, maxAttempts=2)

        self.assertEqual(caught.exception.stage, STAGE_SESSION_STATE)
        self.assertEqual(caught.exception.status, 503)
        self.assertEqual(registry.methodSequence(), ["POST", "PATCH", "GET", "GET"])

    async def test_aNonRetryableQueryFailureAbortsAtOnce(self) -> None:
        payload = _payload(_CHUNK_SIZE + 50)
        registry = _ReconcilingRegistry(
            failPatchAttempts=(1,), failSessionStateAttempts=(1,), sessionStateFailureStatus=404
        )

        with self.assertRaises(RegistryError) as caught:
            await self._async_upload(registry, payload, maxAttempts=3)

        self.assertEqual(caught.exception.stage, STAGE_SESSION_STATE)
        self.assertEqual(caught.exception.status, 404)
        self.assertEqual(registry.methodSequence(), ["POST", "PATCH", "GET"])

    async def test_aTransientFinalizeFailureIsRetriedWithTheSameBytesAndDigest(self) -> None:
        payload = _payload(400)
        registry = _ReconcilingRegistry(failPutAttempts=(1,))

        await self._async_upload(registry, payload)

        self.assertEqual(registry.methodSequence()[-4:], ["PUT", "HEAD", "GET", "PUT"])
        self.assertEqual(registry.putBodies, [payload, payload])
        self.assertEqual(registry.storedByDigest[_digest(payload)], payload)

    async def test_aFinalPutCutOffMidBodySendsOnlyTheTail(self) -> None:
        """`distribution` keeps the bytes of a cut-off PUT; the whole chunk again would fail on the digest."""
        payload = _payload(_CHUNK_SIZE + 5000)
        registry = _ReconcilingRegistry(failPutAttempts=(1,), partialPutBytes={1: 3000})

        await self._async_upload(registry, payload)

        self.assertEqual(registry.methodSequence(), ["POST", "PATCH", "PUT", "HEAD", "GET", "PUT"])
        self.assertEqual(registry.putBodies, [payload[_CHUNK_SIZE:], payload[_CHUNK_SIZE + 3000 :]])
        self.assertEqual(registry.storedByDigest[_digest(payload)], payload)

    async def test_aGoneSessionAfterAFailedPutIsReportedAgainstFinalization(self) -> None:
        registry = _ReconcilingRegistry(
            failPutAttempts=(1,), failSessionStateAttempts=(1,), sessionStateFailureStatus=404
        )

        with self.assertRaises(RegistryError) as caught:
            await self._async_upload(registry, _payload(400))

        self.assertEqual(caught.exception.stage, STAGE_FINALIZE)
        self.assertEqual(caught.exception.status, 404)
        self.assertIn("session is gone", str(caught.exception))
        self.assertEqual(registry.methodSequence(), ["POST", "PUT", "HEAD", "GET"])

    async def test_aFinalizeOffsetOutsideTheLastChunkIsAnError(self) -> None:
        payload = _payload(_CHUNK_SIZE + 400)
        registry = _ReconcilingRegistry(failPutAttempts=(1,), confirmedOffsetOverride=_CHUNK_SIZE - 10)

        with self.assertRaises(RegistryError) as caught:
            await self._async_upload(registry, payload)

        self.assertEqual(caught.exception.stage, STAGE_FINALIZE)
        self.assertIn("outside the last chunk", str(caught.exception))
        self.assertEqual(registry.methodSequence(), ["POST", "PATCH", "PUT", "HEAD", "GET"])

    async def test_aPermanentFinalizeFailureIsReportedAfterTheAttemptBudget(self) -> None:
        registry = _ReconcilingRegistry(failPutAttempts=(1, 2, 3))

        with self.assertRaises(RegistryError) as caught:
            await self._async_upload(registry, _payload(400), maxAttempts=3)

        self.assertEqual(caught.exception.stage, STAGE_FINALIZE)
        self.assertEqual(caught.exception.status, 503)
        # The session state is asked only while another attempt remains.
        self.assertEqual(
            registry.methodSequence()[-8:], ["PUT", "HEAD", "GET", "PUT", "HEAD", "GET", "PUT", "HEAD"]
        )
        self.assertEqual(registry.storedByDigest, {})

    def _waitingClient(self, registry, *, budget: float = 300.0, interval: float = 10.0, maxAttempts: int = 3):
        sleeps: list[float] = []

        async def _async_recordSleep(seconds: float) -> None:
            sleeps.append(seconds)

        client = _client(
            registry.handler,
            maxAttempts=maxAttempts,
            deletionWaitBudgetSeconds=budget,
            deletionPollIntervalSeconds=interval,
            sleepFn=_async_recordSleep,
        )
        return client, sleeps

    async def _async_waitingUpload(self, registry, payload: bytes, **kwargs):
        client, sleeps = self._waitingClient(registry, **kwargs)
        async with client:
            try:
                await client.async_uploadBlob(
                    repository=_REPOSITORY, digest=_digest(payload), source=io.BytesIO(payload)
                )
            except RegistryError as exc:
                return exc, sleeps
        return None, sleeps

    async def test_aDeletionInProgressFinalizeWaitsAndThenLands(self) -> None:
        payload = _payload(400)
        registry = _ReconcilingRegistry(deletionInProgressPutAttempts=(1, 2))

        with self.assertLogs("lumecode.base.python.oci.registry_client", level="INFO") as logs:
            error, sleeps = await self._async_waitingUpload(registry, payload)

        self.assertIsNone(error)
        self.assertEqual(sleeps, [10.0, 10.0])
        # A refused PUT is not a lost one: no probe between them.
        self.assertEqual(registry.methodSequence()[-3:], ["PUT", "PUT", "PUT"])
        self.assertEqual(registry.storedByDigest[_digest(payload)], payload)
        self.assertTrue(any(_digest(payload) in line for line in logs.output))

    async def test_theDeletionWaitIsBoundedByItsBudgetAndSurfacesThe409(self) -> None:
        registry = _ReconcilingRegistry(deletionInProgressPutAttempts=tuple(range(1, 100)))

        error, sleeps = await self._async_waitingUpload(registry, _payload(400), budget=25.0, interval=10.0)

        self.assertIsInstance(error, RegistryError)
        self.assertEqual(error.stage, STAGE_FINALIZE)
        self.assertEqual(error.status, 409)
        self.assertEqual(error.errorCode, "object_deletion_in_progress")
        self.assertIn("re-run the push", str(error))
        self.assertEqual(sleeps, [10.0, 10.0, 5.0])
        self.assertEqual(registry.methodSequence().count("PUT"), 4)
        self.assertEqual(registry.storedByDigest, {})

    async def test_aConflictWithAnotherCodeIsTerminalWithoutWaiting(self) -> None:
        registry = _ReconcilingRegistry(conflictWithoutCodePutAttempts=(1,))

        error, sleeps = await self._async_waitingUpload(registry, _payload(400))

        self.assertIsInstance(error, RegistryError)
        self.assertEqual(error.status, 409)
        self.assertEqual(sleeps, [])
        self.assertEqual(registry.methodSequence().count("PUT"), 1)

    async def test_aDeletionInProgressManifestPushWaitsAndThenLands(self) -> None:
        registry = _ReconcilingRegistry(deletionInProgressManifestAttempts=(1,))
        manifest = b'{"schemaVersion":2,"mediaType":"application/vnd.oci.image.manifest.v1+json"}'
        client, sleeps = self._waitingClient(registry)
        async with client:
            digest = await client.async_pushManifest(
                repository=_REPOSITORY, reference="v1", manifestBytes=manifest, mediaType=_MANIFEST_MEDIA_TYPE
            )

        self.assertEqual(digest, _digest(manifest))
        self.assertEqual(sleeps, [10.0])
        self.assertEqual(registry.methodSequence(), ["PUT", "PUT"])
        self.assertEqual(len(registry.publishedManifests), 1)

    async def test_anExhaustedManifestDeletionWaitSurfacesThe409(self) -> None:
        registry = _ReconcilingRegistry(deletionInProgressManifestAttempts=tuple(range(1, 100)))
        client, sleeps = self._waitingClient(registry, budget=20.0, interval=10.0)
        async with client:
            with self.assertRaises(RegistryError) as caught:
                await client.async_pushManifest(
                    repository=_REPOSITORY, reference="v1", manifestBytes=b"{}", mediaType=_MANIFEST_MEDIA_TYPE
                )

        self.assertEqual(caught.exception.stage, STAGE_PUSH_MANIFEST)
        self.assertEqual(caught.exception.status, 409)
        self.assertEqual(sleeps, [10.0, 10.0])
        self.assertEqual(registry.methodSequence(), ["PUT", "PUT", "PUT"])

    def test_theDefaultBudgetCoversThreeSweepTicks(self) -> None:
        self.assertEqual(OBJECT_DELETION_WAIT_BUDGET_SECONDS, 900.0)

    async def test_aRowQueuedBeyondTheFirstSweepBatchIsOutwaited(self) -> None:
        """32 refusals at 10 s each wait 320 s, past one 300 s tick, and the push still lands."""
        registry = _ReconcilingRegistry(deletionInProgressPutAttempts=tuple(range(1, 33)))

        error, sleeps = await self._async_waitingUpload(
            registry, _payload(400), budget=OBJECT_DELETION_WAIT_BUDGET_SECONDS
        )

        self.assertIsNone(error)
        self.assertGreater(sum(sleeps), 300.0)
        self.assertEqual(registry.storedByDigest[_digest(_payload(400))], _payload(400))

    async def test_theLastAppendAttemptIsStillReconciled(self) -> None:
        """The third and last `PATCH` lands with its response lost; that is success, not failure."""
        payload = _payload(_CHUNK_SIZE + 50)
        registry = _ReconcilingRegistry(failPatchAttempts=(1, 2, 3), applyBytesOnAttempts=(3,))

        await self._async_upload(registry, payload, maxAttempts=3)

        self.assertEqual(
            registry.methodSequence(), ["POST", "PATCH", "GET", "PATCH", "GET", "PATCH", "GET", "PUT"]
        )
        self.assertEqual(registry.storedByDigest[_digest(payload)], payload)

    async def test_aSingleAttemptBudgetStillReconciles(self) -> None:
        payload = _payload(_CHUNK_SIZE + 50)
        registry = _ReconcilingRegistry(failPatchAttempts=(1,), applyBytesBeforeFailing=True)

        await self._async_upload(registry, payload, maxAttempts=1)

        self.assertEqual(registry.methodSequence(), ["POST", "PATCH", "GET", "PUT"])
        self.assertEqual(registry.storedByDigest[_digest(payload)], payload)

    async def test_aLostResponseOnTheLastAttemptSurvivesAFlakyQuery(self) -> None:
        """Each reconciling query gets the full budget, whichever append it follows."""
        payload = _payload(_CHUNK_SIZE + 50)
        registry = _ReconcilingRegistry(
            failPatchAttempts=(1, 2, 3), applyBytesOnAttempts=(3,), failSessionStateAttempts=(3, 4)
        )

        await self._async_upload(registry, payload, maxAttempts=3)

        self.assertEqual(
            registry.methodSequence(),
            ["POST", "PATCH", "GET", "PATCH", "GET", "PATCH", "GET", "GET", "GET", "PUT"],
        )
        self.assertEqual(registry.storedByDigest[_digest(payload)], payload)

    async def test_aSingleAttemptUploadGetsOneQueryTry(self) -> None:
        payload = _payload(_CHUNK_SIZE + 50)
        registry = _ReconcilingRegistry(
            failPatchAttempts=(1,), applyBytesBeforeFailing=True, failSessionStateAttempts=(1,)
        )

        with self.assertRaises(RegistryError) as caught:
            await self._async_upload(registry, payload, maxAttempts=1)

        self.assertEqual(caught.exception.stage, STAGE_SESSION_STATE)
        self.assertEqual(registry.methodSequence(), ["POST", "PATCH", "GET"])

    async def test_anExhaustedBudgetStillReportsTheLastFailure(self) -> None:
        payload = _payload(_CHUNK_SIZE + 50)
        registry = _ReconcilingRegistry(failPatchAttempts=(1, 2))

        with self.assertRaises(RegistryError) as caught:
            await self._async_upload(registry, payload, maxAttempts=2)

        self.assertEqual(caught.exception.stage, STAGE_APPEND_CHUNK)
        self.assertIn("after 2 attempts", str(caught.exception))
        self.assertEqual(caught.exception.status, 503)
        self.assertEqual(registry.methodSequence(), ["POST", "PATCH", "GET", "PATCH", "GET"])

    async def test_theLastFinalizeAttemptIsReconciledByProbe(self) -> None:
        payload = _payload(400)
        registry = _ReconcilingRegistry(failPutAttempts=(1,), storeBeforeFailingPut=True)

        await self._async_upload(registry, payload, maxAttempts=1)

        self.assertEqual(registry.methodSequence()[-2:], ["PUT", "HEAD"])
        self.assertEqual(registry.storedByDigest[_digest(payload)], payload)

    async def test_aTransientProbeFailureDuringFinalizeIsRetried(self) -> None:
        payload = _payload(400)
        registry = _ReconcilingRegistry(failPutAttempts=(1,), failHeadAttempts=(1,))

        await self._async_upload(registry, payload, maxAttempts=3)

        self.assertEqual(registry.methodSequence()[-4:], ["PUT", "HEAD", "GET", "PUT"])
        self.assertEqual(registry.storedByDigest[_digest(payload)], payload)

    async def test_aTransportFailureOnTheFinalizeProbeIsRetried(self) -> None:
        payload = _payload(400)
        registry = _ReconcilingRegistry(failPutAttempts=(1,), raiseTransportOnHeadAttempts=(1,))

        await self._async_upload(registry, payload, maxAttempts=3)

        self.assertEqual(registry.methodSequence()[-4:], ["PUT", "HEAD", "GET", "PUT"])
        self.assertEqual(registry.storedByDigest[_digest(payload)], payload)

    async def test_aCutPutThenAFlakyProbeSendsTheTailFromTheSessionState(self) -> None:
        """An unknown probe still asks the session, so the next PUT carries only the missing bytes."""
        payload = _payload(_CHUNK_SIZE + 5000)
        registry = _ReconcilingRegistry(failPutAttempts=(1,), partialPutBytes={1: 3000}, failHeadAttempts=(1,))

        await self._async_upload(registry, payload)

        self.assertEqual(registry.methodSequence(), ["POST", "PATCH", "PUT", "HEAD", "GET", "PUT"])
        self.assertEqual(registry.putBodies[1], payload[_CHUNK_SIZE + 3000 :])
        self.assertEqual(registry.storedByDigest[_digest(payload)], payload)

    async def test_aFlakyProbeThenAGoneSessionAsksTheProbeAgain(self) -> None:
        """A committed upload has no session, so a 404 after an unknown probe is checked with one more probe.

        That probe decides: the blob present ends in success, absent in "the
        upload session is gone", and a failure of the probe itself ends the push
        with the probe's stage and status.
        """
        cases = {
            "committed": dict(storeBeforeFailingPut=True),
            "absent": dict(),
            "second probe 503": dict(headStatusByAttempt={2: 503}),
            "second probe 401": dict(headStatusByAttempt={2: 401}),
        }
        for name, options in cases.items():
            with self.subTest(case=name):
                payload = _payload(400)
                registry = _ReconcilingRegistry(
                    failPutAttempts=(1,),
                    failHeadAttempts=(1,),
                    failSessionStateAttempts=(1,),
                    sessionStateFailureStatus=404,
                    **options,
                )

                if name == "committed":
                    await self._async_upload(registry, payload)
                    self.assertEqual(registry.storedByDigest[_digest(payload)], payload)
                else:
                    with self.assertRaises(RegistryError) as caught:
                        await self._async_upload(registry, payload)
                    if name == "absent":
                        self.assertEqual(caught.exception.stage, STAGE_FINALIZE)
                        self.assertEqual(caught.exception.status, 404)
                        self.assertIn("session is gone", str(caught.exception))
                    else:
                        self.assertEqual(caught.exception.stage, STAGE_PROBE_BLOB)
                        self.assertEqual(caught.exception.status, int(name.rsplit(" ", 1)[1]))
                        self.assertNotIn("session is gone", str(caught.exception))
                self.assertEqual(registry.methodSequence(), ["POST", "PUT", "HEAD", "GET", "HEAD"])

    async def test_aSessionStateFailureOtherThan404EndsTheFinalize(self) -> None:
        cases = {
            "401": dict(failSessionStateAttempts=(1,), sessionStateFailureStatus=401),
            "no Range": dict(rangeHeader=""),
            "retries used up": dict(failSessionStateAttempts=(1, 2, 3)),
        }
        for name, options in cases.items():
            with self.subTest(case=name):
                registry = _ReconcilingRegistry(failPutAttempts=(1,), **options)

                with self.assertRaises(RegistryError) as caught:
                    await self._async_upload(registry, _payload(400), maxAttempts=3)

                self.assertEqual(caught.exception.stage, STAGE_SESSION_STATE)
                self.assertEqual(registry.methodSequence().count("PUT"), 1)

    async def test_aSessionHoldingTheWholeLastChunkGetsAnEmptyClosingPut(self) -> None:
        """Every byte landed but the commit did not; the next PUT carries no body, only the digest."""
        payload = _payload(_CHUNK_SIZE + 400)
        registry = _ReconcilingRegistry(failPutAttempts=(1,), partialPutBytes={1: 400})

        await self._async_upload(registry, payload)

        self.assertEqual(registry.methodSequence(), ["POST", "PATCH", "PUT", "HEAD", "GET", "PUT"])
        self.assertEqual(registry.putBodies, [payload[_CHUNK_SIZE:], b""])
        self.assertEqual(registry.storedByDigest[_digest(payload)], payload)

    async def test_theLocationOfTheSessionStateIsFollowed(self) -> None:
        stateLocation = f"/v2/{_REPOSITORY}/blobs/uploads/session0?_state=from-state"
        for method, options in (
            ("PATCH", dict(failPatchAttempts=(1,), partialPatchBytes={1: 1000})),
            ("PUT", dict(failPutAttempts=(1,), partialPutBytes={1: 10})),
        ):
            with self.subTest(method=method):
                payload = _payload(_CHUNK_SIZE + 400)
                registry = _ReconcilingRegistry(stateLocation=stateLocation, **options)

                await self._async_upload(registry, payload)

                retried = [
                    query for (verb, _path), query in zip(registry.requests, registry.queries) if verb == method
                ][1]
                self.assertIn("_state=from-state", retried)
                self.assertEqual(registry.storedByDigest[_digest(payload)], payload)

    async def test_aPermanentProbeFailureDuringFinalizeAborts(self) -> None:
        registry = _ReconcilingRegistry(failPutAttempts=(1,), failHeadAttempts=(1,), headFailureStatus=401)

        with self.assertRaises(RegistryError) as caught:
            await self._async_upload(registry, _payload(400), maxAttempts=3)

        self.assertEqual(caught.exception.stage, STAGE_PROBE_BLOB)
        self.assertEqual(caught.exception.status, 401)
        self.assertEqual(registry.methodSequence().count("PUT"), 1)

    async def test_aBudgetEndingOnAProbeFailureReportsIt(self) -> None:
        # The probe answers 502 and the PUT 503, so the status shows which was reported.
        registry = _ReconcilingRegistry(failPutAttempts=(1,), failHeadAttempts=(1,), headFailureStatus=502)

        with self.assertRaises(RegistryError) as caught:
            await self._async_upload(registry, _payload(400), maxAttempts=1)

        self.assertEqual(caught.exception.stage, STAGE_FINALIZE)
        self.assertIn("after 1 attempts", str(caught.exception))
        self.assertEqual(caught.exception.status, 502)

    async def test_aTimeoutOrRateLimitedAppendIsRetried(self) -> None:
        payload = _payload(_CHUNK_SIZE * 2 + 50)
        for patchFailureStatus in (408, 429, 500, 502, 503, 504):
            with self.subTest(patchFailureStatus=patchFailureStatus):
                registry = _ReconcilingRegistry(failPatchAttempts=(1,), patchFailureStatus=patchFailureStatus)

                await self._async_upload(registry, payload)

                self.assertEqual(registry.storedByDigest[_digest(payload)], payload)
                self.assertEqual(registry.methodSequence()[:4], ["POST", "PATCH", "GET", "PATCH"])

    async def test_aPermanentRejectionIsNotRetried(self) -> None:
        """A 400 means the request is wrong; resending it unchanged would not help."""
        payload = _payload(_CHUNK_SIZE * 2)
        registry = _FakeRegistry(failStatusByMethod={"PATCH": 400})

        with self.assertRaises(RegistryError):
            await self._async_upload(registry, payload)

        self.assertEqual(registry.bodySizes("PATCH"), [_CHUNK_SIZE])


class UploadLocationTest(IsolatedAsyncioTestCase):
    """The POST's Location is the session: its host, path and query, whatever their shape."""

    async def _async_upload(self, registry: _ReconcilingRegistry, payload: bytes, **clientOptions) -> None:
        async with _client(registry.handler, **clientOptions) as client:
            await client.async_uploadBlob(repository=_REPOSITORY, digest=_digest(payload), source=io.BytesIO(payload))

    async def test_anUploadWithoutADockerUploadUuidCompletes(self) -> None:
        payload = _payload(_CHUNK_SIZE * 2 + 1000)
        registry = _ReconcilingRegistry(omitUploadIdOnPost=True, uploadLocation="/upload/opaque")

        await self._async_upload(registry, payload)

        self.assertEqual(
            registry.requests,
            [
                ("POST", f"/v2/{_REPOSITORY}/blobs/uploads/"),
                ("PATCH", "/upload/opaque"),
                ("PATCH", "/upload/opaque"),
                ("PUT", "/upload/opaque"),
            ],
        )
        self.assertEqual(registry.storedByDigest[_digest(payload)], payload)

    async def test_theStateOfAFailedPatchIsAskedAtTheUploadLocation(self) -> None:
        for omitUploadId in (False, True):
            with self.subTest(omitUploadId=omitUploadId):
                payload = _payload(_CHUNK_SIZE * 2 + 1000)
                registry = _ReconcilingRegistry(
                    uploadLocation="/upload/opaque?state=x",
                    omitUploadIdOnPost=omitUploadId,
                    failPatchAttempts=(1,),
                )

                await self._async_upload(registry, payload)

                self.assertEqual(registry.methodSequence(), ["POST", "PATCH", "GET", "PATCH", "PATCH", "PUT"])
                stateUrl = registry.urls[2]
                self.assertEqual(str(stateUrl), "https://registry.test/upload/opaque?state=x")
                self.assertEqual(registry.storedByDigest[_digest(payload)], payload)

    async def test_theStateAfterAFailedPutIsAskedAtTheUploadLocation(self) -> None:
        payload = _payload(_CHUNK_SIZE + 5000)
        registry = _ReconcilingRegistry(
            uploadLocation="/upload/opaque?state=x", failPutAttempts=(1,), partialPutBytes={1: 3000}
        )

        await self._async_upload(registry, payload)

        self.assertEqual(registry.methodSequence(), ["POST", "PATCH", "PUT", "HEAD", "GET", "PUT"])
        stateUrl = registry.urls[4]
        self.assertEqual(str(stateUrl), "https://registry.test/upload/opaque?state=x")
        self.assertEqual(registry.putBodies, [payload[_CHUNK_SIZE:], payload[_CHUNK_SIZE + 3000 :]])
        self.assertEqual(registry.storedByDigest[_digest(payload)], payload)

    async def test_anUploadLocationOnAnotherHostGetsNoBasicCredentials(self) -> None:
        """The PATCH, the state GET and the PUT go to storage without Authorization; the POST and HEAD keep it."""
        payload = _payload(_CHUNK_SIZE * 2 + 1000)
        registry = _ReconcilingRegistry(
            uploadLocation="https://storage.test/upload/opaque?signature=s3cr3t",
            failPatchAttempts=(1,),
            failPutAttempts=(1,),
        )

        await self._async_upload(registry, payload, username=_USERNAME, password=_PASSWORD)

        sent = [
            (method, url.host, authorization)
            for (method, _path), url, authorization in zip(registry.requests, registry.urls, registry.authorizations)
        ]
        self.assertEqual(
            sent,
            [
                ("POST", "registry.test", _BASIC),
                ("PATCH", "storage.test", ""),
                ("GET", "storage.test", ""),
                ("PATCH", "storage.test", ""),
                ("PATCH", "storage.test", ""),
                ("PUT", "storage.test", ""),
                ("HEAD", "registry.test", _BASIC),
                ("GET", "storage.test", ""),
                ("PUT", "storage.test", ""),
            ],
        )
        self.assertEqual(registry.storedByDigest[_digest(payload)], payload)

    async def test_anUploadLocationOnAnotherPortOrSchemeGetsNoCredentials(self) -> None:
        for location in ("https://registry.test:8443/upload/opaque", "http://registry.test/upload/opaque"):
            with self.subTest(location=location):
                payload = _payload(400)
                registry = _ReconcilingRegistry(uploadLocation=location)

                await self._async_upload(registry, payload, username=_USERNAME, password=_PASSWORD)

                self.assertEqual(registry.methodSequence(), ["POST", "PUT"])
                self.assertEqual(registry.authorizations, [_BASIC, ""])
                self.assertEqual(registry.storedByDigest[_digest(payload)], payload)

    async def test_anUploadLocationOnTheRegistryOriginKeepsTheCredentials(self) -> None:
        """An absolute Location with the registry's own default port is the same origin."""
        payload = _payload(400)
        registry = _ReconcilingRegistry(uploadLocation="https://registry.test:443/upload/opaque")

        await self._async_upload(registry, payload, username=_USERNAME, password=_PASSWORD)

        self.assertEqual(registry.authorizations, [_BASIC, _BASIC])
        self.assertEqual(registry.storedByDigest[_digest(payload)], payload)


class TransportFailureTest(IsolatedAsyncioTestCase):
    """A dropped connection names the step; it does not escape as a raw httpx error."""

    async def test_aResetWhileProbingIsReportedAgainstTheProbe(self) -> None:
        registry = _ReconcilingRegistry(raiseTransportOn="HEAD")
        async with _client(registry.handler) as client:
            with self.assertRaises(RegistryError) as caught:
                await client.async_blobExists(repository=_REPOSITORY, digest=_digest(b"x"))

        self.assertEqual(caught.exception.stage, STAGE_PROBE_BLOB)
        self.assertEqual(caught.exception.status, 0)
        self.assertIn("transport failure", str(caught.exception))

    async def test_aResetWhileCreatingTheSessionIsReportedAgainstCreation(self) -> None:
        registry = _ReconcilingRegistry(raiseTransportOn="POST")
        async with _client(registry.handler) as client:
            with self.assertRaises(RegistryError) as caught:
                await client.async_uploadBlob(repository=_REPOSITORY, digest=_digest(b"x"), source=b"x")

        self.assertEqual(caught.exception.stage, STAGE_CREATE_SESSION)
        self.assertIn("transport failure", str(caught.exception))

    async def test_aResetWhilePushingAManifestIsReportedAgainstThePush(self) -> None:
        registry = _ReconcilingRegistry(raiseTransportOn="PUT")
        async with _client(registry.handler) as client:
            with self.assertRaises(RegistryError) as caught:
                await client.async_pushManifest(
                    repository=_REPOSITORY,
                    reference="v1",
                    manifestBytes=b'{"schemaVersion":2}',
                    mediaType=_MANIFEST_MEDIA_TYPE,
                )

        self.assertEqual(caught.exception.stage, STAGE_PUSH_MANIFEST)

    async def test_aResetWhileAppendingIsRetriedThenReported(self) -> None:
        registry = _ReconcilingRegistry(raiseTransportOn="PATCH")
        payload = _payload(_CHUNK_SIZE * 2)
        async with _client(registry.handler, maxAttempts=2) as client:
            with self.assertRaises(RegistryError) as caught:
                await client.async_uploadBlob(repository=_REPOSITORY, digest=_digest(payload), source=payload)

        self.assertEqual(caught.exception.stage, STAGE_APPEND_CHUNK)
        self.assertIn("connection reset by peer", str(caught.exception))
        # Each reset is reconciled; the first is resent, the second reported.
        self.assertEqual(registry.methodSequence(), ["POST", "PATCH", "GET", "PATCH", "GET"])


class BlobAndManifestTest(IsolatedAsyncioTestCase):
    async def test_blobExistsReportsWhatTheRegistryHolds(self) -> None:
        held = _digest(b"held")
        registry = _ReconcilingRegistry(existingBlobDigests=(held,))
        async with _client(registry.handler) as client:
            self.assertTrue(await client.async_blobExists(repository=_REPOSITORY, digest=held))
            self.assertFalse(await client.async_blobExists(repository=_REPOSITORY, digest=_digest(b"absent")))

        self.assertEqual(registry.methodSequence(), ["HEAD", "HEAD"])

    async def test_aManifestIsPushedWithTheGivenMediaType(self) -> None:
        manifestBytes = json.dumps(
            {"schemaVersion": 2, "mediaType": "application/vnd.oci.image.index.v1+json"}, separators=(",", ":")
        ).encode("utf-8")
        registry = _ReconcilingRegistry()
        async with _client(registry.handler) as client:
            digest = await client.async_pushManifest(
                repository=_REPOSITORY,
                reference="v1",
                manifestBytes=manifestBytes,
                mediaType="application/vnd.oci.image.index.v1+json",
            )

        reference, contentType, body = registry.publishedManifests[0]
        self.assertEqual(reference, "v1")
        self.assertEqual(contentType, "application/vnd.oci.image.index.v1+json")
        self.assertEqual(body, manifestBytes)
        self.assertEqual(digest, _digest(manifestBytes))

    async def test_aRegistryDigestThatDiffersFromTheManifestIsAnError(self) -> None:
        def handler(request: httpx.Request) -> httpx.Response:
            return httpx.Response(201, headers={"Docker-Content-Digest": _digest(b"other")}, request=request)

        async with _client(handler) as client:
            with self.assertRaises(RegistryError) as caught:
                await client.async_pushManifest(
                    repository=_REPOSITORY, reference="v1", manifestBytes=b"{}", mediaType=_MANIFEST_MEDIA_TYPE
                )

        self.assertEqual(caught.exception.stage, STAGE_PUSH_MANIFEST)

    async def test_fetchBlobFollowsARedirectAndChecksTheDigest(self) -> None:
        blob = b"redirected blob"
        seen: list[str] = []

        def handler(request: httpx.Request) -> httpx.Response:
            seen.append(str(request.url))
            if request.url.host == "registry.test":
                return httpx.Response(307, headers={"Location": "https://storage.test/blob"}, request=request)
            # Authorization must not follow the redirect to another host.
            if "authorization" in request.headers:
                return httpx.Response(400, request=request)
            return httpx.Response(200, content=blob, request=request)

        async with _client(handler, username=_USERNAME, password=_PASSWORD) as client:
            self.assertEqual(await client.async_fetchBlob(repository=_REPOSITORY, digest=_digest(blob)), blob)
            with self.assertRaises(RegistryError) as caught:
                await client.async_fetchBlob(repository=_REPOSITORY, digest=_digest(b"another"))

        self.assertEqual(seen[1], "https://storage.test/blob")
        self.assertEqual(caught.exception.stage, STAGE_FETCH_BLOB)
        self.assertEqual(caught.exception.status, 200)
        self.assertIn("hashed to", str(caught.exception))

    async def test_aRedirectedFetchErrorNamesTheRequestedUrl(self) -> None:
        """A signed storage URL grants access until it expires, so it stays out of errors."""
        signedQuery = "X-Amz-Signature=deadbeefsignature&X-Amz-Credential=AKIAEXAMPLE"
        requested = f"{_BASE_URL}/v2/{_REPOSITORY}/blobs/{_digest(b'x')}"

        def handler(request: httpx.Request) -> httpx.Response:
            if request.url.host == "registry.test":
                return httpx.Response(
                    307, headers={"Location": f"https://storage.test/blob?{signedQuery}"}, request=request
                )
            # Storage error bodies can echo the signed request.
            return httpx.Response(403, text=f"AccessDenied for /blob?{signedQuery}", request=request)

        async with _client(handler) as client:
            with self.assertRaises(RegistryError) as caught:
                await client.async_fetchBlob(repository=_REPOSITORY, digest=_digest(b"x"))

        self.assertEqual(caught.exception.status, 403)
        self.assertEqual(caught.exception.url, requested)
        for part in ("deadbeefsignature", "AKIAEXAMPLE", "X-Amz", "storage.test"):
            self.assertNotIn(part, str(caught.exception))
            self.assertNotIn(part, caught.exception.url)


class FetchManifestTest(IsolatedAsyncioTestCase):
    _MANIFEST = b'{"schemaVersion":2,"mediaType":"application/vnd.oci.image.manifest.v1+json"}'

    async def _async_fetch(self, *, reference: str, body: bytes, headers: dict[str, str]):
        def handler(request: httpx.Request) -> httpx.Response:
            self.accept = request.headers.get("accept", "")
            return httpx.Response(200, content=body, headers=headers, request=request)

        async with _client(handler) as client:
            return await client.async_fetchManifest(repository=_REPOSITORY, reference=reference)

    async def test_aManifestIsReturnedWithItsTypeAndDigest(self) -> None:
        result = await self._async_fetch(
            reference="v1", body=self._MANIFEST, headers={"Docker-Content-Digest": _digest(self._MANIFEST)}
        )

        self.assertEqual(result, (self._MANIFEST, _MANIFEST_MEDIA_TYPE, _digest(self._MANIFEST)))
        self.assertEqual(
            self.accept,
            "application/vnd.oci.image.index.v1+json, application/vnd.oci.image.manifest.v1+json, "
            "application/vnd.docker.distribution.manifest.list.v2+json, "
            "application/vnd.docker.distribution.manifest.v2+json",
        )

    async def test_aRegistryDigestThatDiffersFromTheBytesIsAnError(self) -> None:
        with self.assertRaises(RegistryError) as caught:
            await self._async_fetch(
                reference="v1", body=self._MANIFEST, headers={"Docker-Content-Digest": _digest(b"other")}
            )

        self.assertEqual(caught.exception.stage, STAGE_FETCH_MANIFEST)
        self.assertIn("the registry digest is", str(caught.exception))

    async def test_aDigestReferenceWhoseBytesHashDifferentlyIsAnError(self) -> None:
        with self.assertRaises(RegistryError) as caught:
            await self._async_fetch(reference=_digest(b"other"), body=self._MANIFEST, headers={})

        self.assertEqual(caught.exception.stage, STAGE_FETCH_MANIFEST)
        self.assertIn(f"expected {_digest(b'other')}", str(caught.exception))

    async def test_aManifestWithoutAMediaTypeTakesTheContentType(self) -> None:
        body = b'{"schemaVersion":2}'
        result = await self._async_fetch(
            reference="v1",
            body=body,
            headers={"Content-Type": "application/vnd.docker.distribution.manifest.v2+json; charset=utf-8"},
        )

        self.assertEqual(result[1], "application/vnd.docker.distribution.manifest.v2+json")


class ConstructorTest(unittest.TestCase):
    def test_theDefaultChunkSizeIsEightMebibytes(self) -> None:
        self.assertEqual(DEFAULT_CHUNK_SIZE_BYTES, 8 * 1024 * 1024)

    def test_usernameAndPasswordGoTogether(self) -> None:
        with self.assertRaises(ValueError):
            RegistryClient(_BASE_URL, username="robot")
        with self.assertRaises(ValueError):
            RegistryClient(_BASE_URL, password="secret")

    def test_theBaseUrlIsASchemeAndAHost(self) -> None:
        for bad in ("registry.test", "ftp://registry.test", "https://registry.test/v2", "https://u:p@registry.test"):
            with self.subTest(baseUrl=bad):
                with self.assertRaises(ValueError):
                    RegistryClient(bad)


class _TokenRegistry:
    """A registry with token auth: 401 with a Bearer challenge, a token endpoint, and only its tokens accepted.

    The token endpoint checks the Basic credentials and records the scope of
    every token it issues.
    """

    def __init__(
        self,
        *,
        tokenField: str = "token",
        challengeScope: bool = True,
        acceptTokens: bool = True,
        tokenStatus: int = 200,
        tokenUses: int | None = None,
        storageHost: str = "",
        storageChallenges: bool = False,
    ) -> None:
        self.tokenRequests: list[tuple[str, str]] = []
        self.registryAuthorizations: list[str] = []
        # The method and Authorization header ("" when absent) of every request to the storage host.
        self.storageRequests: list[tuple[str, str]] = []
        # When set, the upload Location points at this host.
        self._storageHost = storageHost
        # The storage host answers every request with a 401 and a Bearer challenge.
        self._storageChallenges = storageChallenges
        self.storedByDigest: dict[str, bytes] = {}
        self._tokenField = tokenField
        self._challengeScope = challengeScope
        self._acceptTokens = acceptTokens
        self._tokenStatus = tokenStatus
        self._scopeByToken: dict[str, str] = {}
        self._session = bytearray()
        # A token expires after this many accepted requests; None never expires.
        self._tokenUses = tokenUses
        self._usesByToken: dict[str, int] = {}

    @staticmethod
    def _scopeFor(path: str) -> str:
        if path == "/v2/":
            return ""
        repository = path.removeprefix("/v2/").split("/blobs/")[0].split("/manifests/")[0]
        return f"repository:{repository}:pull,push"

    def handler(self, request: httpx.Request) -> httpx.Response:
        if request.url.host == "auth.test":
            return self._token(request)
        if self._storageHost and request.url.host == self._storageHost:
            return self._storage(request)
        path = request.url.path
        authorization = request.headers.get("authorization", "")
        self.registryAuthorizations.append(authorization)
        scope = self._scopeFor(path)
        token = authorization.removeprefix("Bearer ")
        expired = self._tokenUses is not None and self._usesByToken.get(token, 0) >= self._tokenUses
        if expired or not (
            self._acceptTokens and authorization.startswith("Bearer ") and self._scopeByToken.get(token) == scope
        ):
            challenge = 'Bearer realm="https://auth.test/token",service="registry.test"'
            if scope and self._challengeScope:
                challenge += f',scope="{scope}"'
            return httpx.Response(
                401, headers={"WWW-Authenticate": challenge}, json={"errors": [{"code": "UNAUTHORIZED"}]}, request=request
            )
        self._usesByToken[token] = self._usesByToken.get(token, 0) + 1
        if path == "/v2/":
            return httpx.Response(200, request=request)
        if request.method == "HEAD":
            return httpx.Response(200 if path.rsplit("/", 1)[1] in self.storedByDigest else 404, request=request)
        if request.method == "POST":
            location = f"{path}session0"
            if self._storageHost:
                location = f"https://{self._storageHost}/upload/session0"
            return httpx.Response(
                202,
                headers={"Location": location, "Docker-Upload-UUID": "session0"},
                request=request,
            )
        if request.method == "PATCH":
            self._session.extend(request.content)
            return httpx.Response(202, request=request)
        if request.method == "PUT" and "/blobs/uploads/" in path:
            self._session.extend(request.content)
            self.storedByDigest[request.url.params["digest"]] = bytes(self._session)
            return httpx.Response(201, request=request)
        if request.method == "PUT" and "/manifests/" in path:
            return httpx.Response(201, request=request)
        return httpx.Response(405, request=request)

    def _storage(self, request: httpx.Request) -> httpx.Response:
        self.storageRequests.append((request.method, request.headers.get("authorization", "")))
        if self._storageChallenges:
            return httpx.Response(
                401,
                headers={"WWW-Authenticate": 'Bearer realm="https://auth.test/token",service="storage.test"'},
                request=request,
            )
        if request.method == "PATCH":
            self._session.extend(request.content)
            return httpx.Response(202, request=request)
        if request.method == "PUT":
            self._session.extend(request.content)
            self.storedByDigest[request.url.params["digest"]] = bytes(self._session)
            return httpx.Response(201, request=request)
        return httpx.Response(405, request=request)

    def _token(self, request: httpx.Request) -> httpx.Response:
        if request.headers.get("authorization") != _BASIC:
            return httpx.Response(401, json={"details": "bad credentials"}, request=request)
        service = request.url.params.get("service", "")
        scope = request.url.params.get("scope", "")
        self.tokenRequests.append((service, scope))
        if self._tokenStatus != 200:
            return httpx.Response(self._tokenStatus, text="token service unavailable", request=request)
        token = f"issued-token-{len(self.tokenRequests)}"
        self._scopeByToken[token] = scope
        return httpx.Response(200, json={self._tokenField: token}, request=request)


class TokenExchangeTest(IsolatedAsyncioTestCase):
    async def test_aBearerChallengeIsAnsweredWithATokenFetchedOncePerScope(self) -> None:
        registry = _TokenRegistry()
        payload = _payload(_CHUNK_SIZE * 2 + 9)
        manifest = b'{"schemaVersion":2}'
        async with _client(registry.handler, username=_USERNAME, password=_PASSWORD) as client:
            await client.async_checkAccess()
            self.assertFalse(await client.async_blobExists(repository="app", digest=_digest(payload)))
            await client.async_uploadBlob(repository="app", digest=_digest(payload), source=payload)
            self.assertTrue(await client.async_blobExists(repository="app", digest=_digest(payload)))
            await client.async_pushManifest(
                repository="app", reference="v1", manifestBytes=manifest, mediaType=_MANIFEST_MEDIA_TYPE
            )
            await client.async_checkAccess()

        self.assertEqual(
            registry.tokenRequests,
            [("registry.test", ""), ("registry.test", "repository:app:pull,push")],
        )
        self.assertEqual(registry.storedByDigest[_digest(payload)], payload)
        # One refused request per scope: the first, sent with Basic. Every later
        # request carries the cached token.
        refused = [auth for auth in registry.registryAuthorizations if not auth.startswith("Bearer ")]
        self.assertEqual(refused, [_BASIC, _BASIC])
        # checkAccess 2, blobExists 2, upload 4 (POST, PATCH, PATCH, PUT), blobExists 1,
        # pushManifest 1, checkAccess 1.
        self.assertEqual(len(registry.registryAuthorizations), 11)

    async def test_aRefusedCachedTokenIsReplacedOnce(self) -> None:
        """An expired cached token gets a new token and one resend, not a failure."""
        registry = _TokenRegistry(tokenUses=2)
        async with _client(registry.handler, username=_USERNAME, password=_PASSWORD) as client:
            for _ in range(3):
                self.assertFalse(await client.async_blobExists(repository="app", digest=_digest(b"x")))

        scope = ("registry.test", "repository:app:pull,push")
        self.assertEqual(registry.tokenRequests, [scope, scope])
        # Basic refused, token 1 twice, token 1 refused, token 2.
        self.assertEqual(
            registry.registryAuthorizations,
            [_BASIC, "Bearer issued-token-1", "Bearer issued-token-1", "Bearer issued-token-1", "Bearer issued-token-2"],
        )

    async def test_anAccessTokenFieldIsAccepted(self) -> None:
        registry = _TokenRegistry(tokenField="access_token")
        async with _client(registry.handler, username=_USERNAME, password=_PASSWORD) as client:
            await client.async_checkAccess()

        self.assertEqual(registry.tokenRequests, [("registry.test", "")])

    async def test_aChallengeWithoutAScopeUsesPullAndPushOnTheRepository(self) -> None:
        registry = _TokenRegistry(challengeScope=False)
        async with _client(registry.handler, username=_USERNAME, password=_PASSWORD) as client:
            self.assertFalse(await client.async_blobExists(repository="team/app", digest=_digest(b"x")))

        self.assertEqual(registry.tokenRequests, [("registry.test", "repository:team/app:pull,push")])

    async def test_aSecondUnauthorizedIsFinal(self) -> None:
        registry = _TokenRegistry(acceptTokens=False)
        async with _client(registry.handler, username=_USERNAME, password=_PASSWORD) as client:
            with self.assertRaises(RegistryError) as caught:
                await client.async_checkAccess()

        self.assertEqual(caught.exception.stage, STAGE_CHECK_ACCESS)
        self.assertEqual(caught.exception.status, 401)
        self.assertIn("the registry refused the credentials", str(caught.exception))
        self.assertEqual(len(registry.tokenRequests), 1)
        self.assertEqual(len(registry.registryAuthorizations), 2)

    async def test_anUploadLocationOnAnotherHostGetsNoBearerToken(self) -> None:
        registry = _TokenRegistry(storageHost="storage.test")
        payload = _payload(_CHUNK_SIZE * 2 + 9)
        async with _client(registry.handler, username=_USERNAME, password=_PASSWORD) as client:
            await client.async_uploadBlob(repository="app", digest=_digest(payload), source=payload)
            self.assertTrue(await client.async_blobExists(repository="app", digest=_digest(payload)))

        self.assertEqual(registry.storageRequests, [("PATCH", ""), ("PATCH", ""), ("PUT", "")])
        # The POST is refused once with Basic, then sent with the token; the HEAD reuses it.
        self.assertEqual(registry.registryAuthorizations, [_BASIC, "Bearer issued-token-1", "Bearer issued-token-1"])
        self.assertEqual(registry.storedByDigest[_digest(payload)], payload)

    async def test_aChallengeFromAnotherHostIsNotAnsweredWithAToken(self) -> None:
        registry = _TokenRegistry(storageHost="storage.test", storageChallenges=True)
        async with _client(registry.handler, username=_USERNAME, password=_PASSWORD) as client:
            with self.assertRaises(RegistryError) as caught:
                await client.async_uploadBlob(repository="app", digest=_digest(b"abc"), source=b"abc")

        self.assertEqual(caught.exception.stage, STAGE_FINALIZE)
        self.assertEqual(caught.exception.status, 401)
        self.assertEqual(registry.storageRequests, [("PUT", "")])
        # One token, for the POST to the registry; none for the storage host's challenge.
        self.assertEqual(registry.tokenRequests, [("registry.test", "repository:app:pull,push")])

    async def test_aRefusedTokenRequestReportsRefusedCredentials(self) -> None:
        registry = _TokenRegistry()
        async with _client(registry.handler, username=_USERNAME, password="wrong") as client:
            with self.assertRaises(RegistryError) as caught:
                await client.async_checkAccess()

        self.assertEqual(caught.exception.stage, STAGE_FETCH_TOKEN)
        self.assertEqual(caught.exception.status, 401)
        self.assertIn("the registry refused the credentials", str(caught.exception))


class CheckAccessTest(IsolatedAsyncioTestCase):
    async def test_basicCredentialsAreSentAndA401IsRefusedCredentials(self) -> None:
        for password, refused in ((_PASSWORD, False), ("wrong", True)):
            with self.subTest(password=password):

                def handler(request: httpx.Request) -> httpx.Response:
                    if request.headers.get("authorization") != _BASIC:
                        return httpx.Response(401, headers={"WWW-Authenticate": 'Basic realm="test"'}, request=request)
                    return httpx.Response(200, request=request)

                async with _client(handler, username=_USERNAME, password=password) as client:
                    if not refused:
                        await client.async_checkAccess()
                        continue
                    with self.assertRaises(RegistryError) as caught:
                        await client.async_checkAccess()
                self.assertIn("the registry refused the credentials", str(caught.exception))

    async def test_anotherStatusOrNoAnswerNamesTheUrl(self) -> None:
        def answers500(request: httpx.Request) -> httpx.Response:
            return httpx.Response(500, request=request)

        def drops(request: httpx.Request) -> httpx.Response:
            raise httpx.ConnectError("connection refused", request=request)

        for handler, status in ((answers500, 500), (drops, 0)):
            with self.subTest(status=status):
                async with _client(handler) as client:
                    with self.assertRaises(RegistryError) as caught:
                        await client.async_checkAccess()
                self.assertEqual(caught.exception.status, status)
                self.assertIn(f"{_BASE_URL}/v2/", str(caught.exception))
                self.assertNotIn("refused the credentials", str(caught.exception))


class CredentialHidingTest(IsolatedAsyncioTestCase):
    _SECRET_PASSWORD = "s3cret-pass-do-not-log"

    def _assertHidden(self, error: RegistryError, secrets: list[str]) -> None:
        texts = [str(error), repr(error), error.body, error.url, error.detail, str(error.__cause__ or "")]
        for secret in secrets:
            for text in texts:
                self.assertNotIn(secret, text)

    async def test_errorsHideCredentials(self) -> None:
        basic = base64.b64encode(f"{_USERNAME}:{self._SECRET_PASSWORD}".encode()).decode()
        issued: list[str] = []

        def refusesEverything(request: httpx.Request) -> httpx.Response:
            if request.url.host == "auth.test":
                issued.append("secret-bearer-token-123")
                return httpx.Response(200, json={"token": issued[-1]}, request=request)
            return httpx.Response(
                401,
                headers={"WWW-Authenticate": 'Bearer realm="https://auth.test/token",service="registry.test"'},
                request=request,
            )

        def tokenServiceFails(request: httpx.Request) -> httpx.Response:
            if request.url.host == "auth.test":
                return httpx.Response(500, text="internal error", request=request)
            return refusesEverything(request)

        def tokenServiceDrops(request: httpx.Request) -> httpx.Response:
            if request.url.host == "auth.test":
                raise httpx.ConnectError("connection reset by peer", request=request)
            return refusesEverything(request)

        def basicRefused(request: httpx.Request) -> httpx.Response:
            return httpx.Response(401, headers={"WWW-Authenticate": 'Basic realm="r"'}, request=request)

        signedQuery = "X-Goog-Signature=abcdef0123456789"

        def redirectsToSignedStorage(request: httpx.Request) -> httpx.Response:
            if request.url.host == "storage.test":
                return httpx.Response(403, text=f"denied {signedQuery}", request=request)
            if request.method == "GET" and "/blobs/" in request.url.path:
                return httpx.Response(
                    307, headers={"Location": f"https://storage.test/b?{signedQuery}"}, request=request
                )
            return basicRefused(request)

        async with _client(redirectsToSignedStorage, username=_USERNAME, password=self._SECRET_PASSWORD) as client:
            with self.assertRaises(RegistryError) as caughtFetch:
                await client.async_fetchBlob(repository="app", digest=_digest(b"x"))
        self._assertHidden(caughtFetch.exception, [self._SECRET_PASSWORD, basic, signedQuery, "abcdef0123456789"])

        for handler in (refusesEverything, tokenServiceFails, tokenServiceDrops, basicRefused):
            with self.subTest(handler=handler.__name__):
                async with _client(handler, username=_USERNAME, password=self._SECRET_PASSWORD) as client:
                    with self.assertRaises(RegistryError) as caught:
                        await client.async_checkAccess()
                    with self.assertRaises(RegistryError) as caughtUpload:
                        await client.async_uploadBlob(repository="app", digest=_digest(b"x"), source=b"x")
                for error in (caught.exception, caughtUpload.exception):
                    self._assertHidden(error, [self._SECRET_PASSWORD, basic, "secret-bearer-token-123"])
        # The refusing registry did issue the token, so its absence above is real.
        self.assertTrue(issued)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    unittest.main()
