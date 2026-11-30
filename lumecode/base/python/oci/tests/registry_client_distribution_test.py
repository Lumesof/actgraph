"""`RegistryClient` and `SyncRegistryClient` against the real `distribution` registry.

Uploads, manifests and the access check go to a registry process started per
test, so the request shapes are the ones a real registry accepts.
"""

from __future__ import annotations

import asyncio
import hashlib
import io
import json
import logging
import unittest
from collections.abc import AsyncIterator
from unittest import IsolatedAsyncioTestCase

import httpx

from lumecode.base.python.chunking.chunker import PROVIDER_MINIMUM_CHUNK_BYTES
from lumecode.base.python.oci.registry_client import (
    RegistryClient,
    RegistryError,
    SyncRegistryClient,
)
from lumecode.base.python.oci.testing.registry_process import RegistryProcess

_CHUNK_SIZE = PROVIDER_MINIMUM_CHUNK_BYTES
_MANIFEST_MEDIA_TYPE = "application/vnd.oci.image.manifest.v1+json"
_CONFIG_MEDIA_TYPE = "application/vnd.oci.image.config.v1+json"
_LAYER_MEDIA_TYPE = "application/vnd.oci.image.layer.v1.tar"
_USERNAME = "alice"
_PASSWORD = "registry-pass"
# `alice` with password `registry-pass`. Made with
# `bcrypt.hashpw(b"registry-pass", bcrypt.gensalt(rounds=4))`.
_HTPASSWD = "alice:$2b$04$jOfHODOU.vAA/yRYm4Yna.nQBqvFsogI.m0ryvNMNkze4pdmno4fO\n"


def _digest(data: bytes) -> str:
    return f"sha256:{hashlib.sha256(data).hexdigest()}"


def _payload(size: int) -> bytes:
    pattern = b"distribution-fixture-"
    return (pattern * (size // len(pattern) + 1))[:size]


def _manifest(config: bytes, layer: bytes) -> bytes:
    return json.dumps(
        {
            "schemaVersion": 2,
            "mediaType": _MANIFEST_MEDIA_TYPE,
            "config": {"mediaType": _CONFIG_MEDIA_TYPE, "digest": _digest(config), "size": len(config)},
            "layers": [{"mediaType": _LAYER_MEDIA_TYPE, "digest": _digest(layer), "size": len(layer)}],
        },
        separators=(",", ":"),
        sort_keys=True,
    ).encode("utf-8")


class _CutOffBody(httpx.AsyncByteStream):
    """Sends the first `keepBytes` of a body, then fails the write, so the connection closes mid-body."""

    def __init__(self, body: bytes, keepBytes: int) -> None:
        self._body = body
        self._keepBytes = keepBytes

    async def __aiter__(self) -> AsyncIterator[bytes]:
        if self._keepBytes:
            yield self._body[: self._keepBytes]
        raise httpx.WriteError("connection cut off by the test")


class _CuttingTransport(httpx.AsyncBaseTransport):
    """A real HTTP transport that cuts off one request mid-body.

    The `cutNumber`-th request with method `cutMethod` declares its full
    `Content-Length` but sends only `keepBytes` bytes before the connection
    closes. Every request's method and `Content-Range` are recorded.
    """

    def __init__(self, *, cutMethod: str, cutNumber: int, keepBytes: int) -> None:
        self._inner = httpx.AsyncHTTPTransport()
        self._cutMethod = cutMethod
        self._cutNumber = cutNumber
        self._keepBytes = keepBytes
        self._seen = 0
        self.sent: list[tuple[str, str]] = []
        # The declared body length of every `PUT`.
        self.putLengths: list[int] = []

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        self.sent.append((request.method, request.headers.get("content-range", "")))
        if request.method == "PUT":
            self.putLengths.append(int(request.headers.get("content-length", "0")))
        if request.method == self._cutMethod:
            self._seen += 1
            if self._seen == self._cutNumber:
                body = await request.aread()
                cut = httpx.Request(
                    request.method, request.url, headers=request.headers, stream=_CutOffBody(body, self._keepBytes)
                )
                return await self._inner.handle_async_request(cut)
        return await self._inner.handle_async_request(request)

    async def aclose(self) -> None:
        await self._inner.aclose()


class _UncommittedPutTransport(httpx.AsyncBaseTransport):
    """Turns the first closing `PUT` into a `PATCH` of the same bytes and answers `503`.

    The registry then holds every byte of the blob without having committed it,
    as after a `PUT` whose commit was lost.
    """

    def __init__(self) -> None:
        self._inner = httpx.AsyncHTTPTransport()
        self.sent: list[tuple[str, int]] = []
        self._done = False

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        body = await request.aread()
        self.sent.append((request.method, len(body)))
        if request.method == "PUT" and "/blobs/uploads/" in request.url.path and not self._done:
            self._done = True
            patch = httpx.Request(
                "PATCH",
                request.url.copy_remove_param("digest"),
                headers={"Content-Type": "application/octet-stream"},
                content=body,
            )
            response = await self._inner.handle_async_request(patch)
            await response.aread()
            if response.status_code != 202:
                raise AssertionError(f"the stand-in PATCH answered {response.status_code}")
            return httpx.Response(503, request=request)
        return await self._inner.handle_async_request(request)

    async def aclose(self) -> None:
        await self._inner.aclose()


class AsyncClientDistributionTest(IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        self.registry = RegistryProcess()
        self.addCleanup(self.registry.stop)
        self.baseUrl = f"http://{self.registry.address}"

    async def test_aMultiChunkUploadIsStoredAndFetchedBack(self) -> None:
        payload = _payload(_CHUNK_SIZE * 3 + 123)
        digest = _digest(payload)
        async with RegistryClient(self.baseUrl, chunkSizeBytes=_CHUNK_SIZE) as client:
            self.assertFalse(await client.async_blobExists(repository="app", digest=digest))
            start = self.registry.markLog()
            await client.async_uploadBlob(repository="app", digest=digest, source=io.BytesIO(payload))
            end = self.registry.markLog()
            self.assertTrue(await client.async_blobExists(repository="app", digest=digest))
            self.assertEqual(await client.async_fetchBlob(repository="app", digest=digest), payload)

        log = self.registry.logText()[start:end]
        self.assertEqual(self.registry.uploadStarts("app", start, end), 1)
        self.assertEqual(log.count('"PATCH /v2/app/blobs/uploads/'), 3)
        self.assertEqual(log.count('"PUT /v2/app/blobs/uploads/'), 1)
        self.assertEqual(self.registry.blobDataPath(digest).read_bytes(), payload)

    async def _async_uploadThrough(self, transport: httpx.AsyncBaseTransport, repository: str, payload: bytes) -> None:
        async with RegistryClient(
            self.baseUrl, chunkSizeBytes=_CHUNK_SIZE, httpClient=httpx.AsyncClient(transport=transport)
        ) as client:
            await client.async_uploadBlob(repository=repository, digest=_digest(payload), source=payload)
            self.assertTrue(await client.async_blobExists(repository=repository, digest=_digest(payload)))
            self.assertEqual(await client.async_fetchBlob(repository=repository, digest=_digest(payload)), payload)
        self.assertEqual(self.registry.blobDataPath(_digest(payload)).read_bytes(), payload)

    async def test_aPatchCutOffMidBodyResumesFromTheReportedRange(self) -> None:
        """`distribution` keeps the bytes it received; the client sends only the rest."""
        payload = _payload(_CHUNK_SIZE * 3 + 99)
        transport = _CuttingTransport(cutMethod="PATCH", cutNumber=2, keepBytes=100000)

        await self._async_uploadThrough(transport, "cut-patch", payload)

        tailStart = _CHUNK_SIZE + 100000
        self.assertEqual(
            [entry for entry in transport.sent if entry[0] in ("PATCH", "GET", "PUT")][:5],
            [
                ("PATCH", f"0-{_CHUNK_SIZE - 1}"),
                ("PATCH", f"{_CHUNK_SIZE}-{_CHUNK_SIZE * 2 - 1}"),
                ("GET", ""),
                ("PATCH", f"{tailStart}-{_CHUNK_SIZE * 2 - 1}"),
                ("PATCH", f"{_CHUNK_SIZE * 2}-{_CHUNK_SIZE * 3 - 1}"),
            ],
        )

    async def test_aPatchCutOffBeforeAnyByteIsSentAgainWhole(self) -> None:
        """The state of a session holding nothing is `Range: 0-0`, which reads as offset 0."""
        payload = _payload(_CHUNK_SIZE * 2 + 5)
        transport = _CuttingTransport(cutMethod="PATCH", cutNumber=1, keepBytes=0)

        await self._async_uploadThrough(transport, "cut-empty", payload)

        self.assertEqual(
            [entry for entry in transport.sent if entry[0] in ("PATCH", "GET")][:3],
            [("PATCH", f"0-{_CHUNK_SIZE - 1}"), ("GET", ""), ("PATCH", f"0-{_CHUNK_SIZE - 1}")],
        )

    async def test_aFinalPutCutOffMidBodySendsOnlyTheTail(self) -> None:
        """A full PUT after a cut one fails on `distribution` (DIGEST_INVALID); the tail lands."""
        payload = _payload(_CHUNK_SIZE + 200000)
        transport = _CuttingTransport(cutMethod="PUT", cutNumber=1, keepBytes=50000)

        await self._async_uploadThrough(transport, "cut-put", payload)

        self.assertEqual(
            [method for method, _range in transport.sent],
            ["POST", "PATCH", "PUT", "HEAD", "GET", "PUT", "HEAD", "GET"],
        )
        self.assertEqual(transport.putLengths, [200000, 150000])

    async def test_anEmptyClosingPutCommitsAnUploadThatHoldsEveryByte(self) -> None:
        payload = _payload(_CHUNK_SIZE + 4000)
        transport = _UncommittedPutTransport()

        await self._async_uploadThrough(transport, "empty-put", payload)

        self.assertEqual(
            [entry for entry in transport.sent if entry[0] in ("PATCH", "PUT", "HEAD", "GET")][:5],
            [("PATCH", _CHUNK_SIZE), ("PUT", 4000), ("HEAD", 0), ("GET", 0), ("PUT", 0)],
        )

    async def test_aManifestIsFetchedByTagAndByDigest(self) -> None:
        config = b'{"architecture":"amd64","os":"linux"}'
        layer = _payload(1000)
        manifest = _manifest(config, layer)
        async with RegistryClient(self.baseUrl, chunkSizeBytes=_CHUNK_SIZE) as client:
            for blob in (config, layer):
                await client.async_uploadBlob(repository="app", digest=_digest(blob), source=blob)
            pushed = await client.async_pushManifest(
                repository="app", reference="v1", manifestBytes=manifest, mediaType=_MANIFEST_MEDIA_TYPE
            )
            byTag = await client.async_fetchManifest(repository="app", reference="v1")
            byDigest = await client.async_fetchManifest(repository="app", reference=pushed)

        self.assertEqual(pushed, _digest(manifest))
        self.assertEqual(byTag, (manifest, _MANIFEST_MEDIA_TYPE, pushed))
        self.assertEqual(byDigest, byTag)

    async def test_checkAccessPassesWithNoAuth(self) -> None:
        async with RegistryClient(self.baseUrl) as client:
            await client.async_checkAccess()


class HtpasswdDistributionTest(IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        self.registry = RegistryProcess(htpasswd=_HTPASSWD)
        self.addCleanup(self.registry.stop)
        self.baseUrl = f"http://{self.registry.address}"

    async def test_checkAccessPassesWithTheRightPassword(self) -> None:
        async with RegistryClient(self.baseUrl, username=_USERNAME, password=_PASSWORD) as client:
            await client.async_checkAccess()
            payload = _payload(_CHUNK_SIZE + 1)
            await client.async_uploadBlob(repository="app", digest=_digest(payload), source=payload)
            self.assertTrue(await client.async_blobExists(repository="app", digest=_digest(payload)))

    async def test_checkAccessRefusesAWrongPassword(self) -> None:
        for username, password in ((_USERNAME, "wrong"), (None, None)):
            with self.subTest(username=username):
                async with RegistryClient(self.baseUrl, username=username, password=password) as client:
                    with self.assertRaises(RegistryError) as caught:
                        await client.async_checkAccess()
                self.assertEqual(caught.exception.status, 401)
                self.assertIn("the registry refused the credentials", str(caught.exception))
                self.assertNotIn("wrong", str(caught.exception))


class SyncClientDistributionTest(unittest.TestCase):
    def setUp(self) -> None:
        self.registry = RegistryProcess()
        self.addCleanup(self.registry.stop)
        self.baseUrl = f"http://{self.registry.address}"

    def _roundTrip(self, client: SyncRegistryClient, repository: str) -> None:
        client.checkAccess()
        payload = _payload(_CHUNK_SIZE * 2 + 7)
        config = b'{"architecture":"amd64","os":"linux"}'
        for blob in (payload, config):
            self.assertFalse(client.blobExists(repository=repository, digest=_digest(blob)))
            client.uploadBlob(repository=repository, digest=_digest(blob), source=blob)
            self.assertTrue(client.blobExists(repository=repository, digest=_digest(blob)))
        self.assertEqual(client.fetchBlob(repository=repository, digest=_digest(payload)), payload)
        manifest = _manifest(config, payload)
        digest = client.pushManifest(
            repository=repository, reference="v1", manifestBytes=manifest, mediaType=_MANIFEST_MEDIA_TYPE
        )
        self.assertEqual(client.fetchManifest(repository=repository, reference="v1"), (manifest, _MANIFEST_MEDIA_TYPE, digest))
        self.assertEqual(client.fetchManifest(repository=repository, reference=digest)[2], digest)

    def test_theSyncClientDoesTheRoundTrip(self) -> None:
        with SyncRegistryClient(self.baseUrl, chunkSizeBytes=_CHUNK_SIZE) as client:
            self._roundTrip(client, "sync-app")

    def test_theSyncClientWorksInsideARunningEventLoop(self) -> None:
        async def _async_main() -> None:
            # Called from a coroutine, as a sync builder called from async code would be.
            asyncio.get_running_loop()
            with SyncRegistryClient(self.baseUrl, chunkSizeBytes=_CHUNK_SIZE) as client:
                self._roundTrip(client, "loop-app")

        asyncio.run(_async_main())

    def test_aClosedSyncClientRefusesWork(self) -> None:
        client = SyncRegistryClient(self.baseUrl)
        client.close()
        client.close()
        with self.assertRaises(RuntimeError):
            client.checkAccess()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    unittest.main()
