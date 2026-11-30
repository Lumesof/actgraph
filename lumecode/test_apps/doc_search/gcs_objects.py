"""The app's GCS objects over the GCS JSON API, through httpx (APP_DESIGN.md sections 2.3 and 7).

`GcsObjects` writes and reads whole objects in one bucket with a Google
credential the caller supplies: in an operator, the one
`lumesof.actgraph.googleCredentials` returns for its workload connection
(section 5). google-auth refreshes synchronously, so a refresh runs off the
event loop.

A write replaces the object, so writing the same name again is idempotent.
A write may carry a generation precondition (`ifGenerationMatch`, 0 for "no
such object yet"); GCS refuses it with HTTP 412 when the object's live
generation differs, which raises `GcsPreconditionFailed`.

Every request (each read's two GETs, each upload) is retried on HTTP 429, a
5xx or a transport error: at most `maxAttempts` (5) attempts, waiting
`initialBackoffSeconds` (1 s) doubling to at most `maxBackoffSeconds` (30 s)
between them. A retried upload that had landed meets its own generation
precondition (412) or rewrites the same bytes.
Object names are the app's own (`rawObjectName`, `chunksObjectName`); a
reference to an object on the wire is its `gs://<bucket>/<name>` URL.
"""

from __future__ import annotations

import asyncio
import json
import logging
import uuid
from dataclasses import dataclass, field
from typing import Any, Awaitable, Callable, Mapping, Optional
from urllib.parse import quote

import google.auth.credentials
import google.auth.transport.requests
import httpx

GCS_BASE_URL = "https://storage.googleapis.com"
LOG = logging.getLogger(__name__)

_GS_PREFIX = "gs://"
DEFAULT_MAX_ATTEMPTS = 5
DEFAULT_INITIAL_BACKOFF_SECONDS = 1.0
DEFAULT_MAX_BACKOFF_SECONDS = 30.0


def isRetryableStatus(status: int) -> bool:
    """HTTP 429 and every 5xx: GCS asks for a retry with backoff."""

    return status == 429 or 500 <= status <= 599


def rawObjectName(indexId: str, urlHash: str) -> str:
    """Where `fetch` stores a page's raw bytes."""

    return f"indexes/{indexId}/raw/{urlHash}"


def chunksObjectName(indexId: str, urlHash: str) -> str:
    """Where `extract` stores a page's chunks."""

    return f"indexes/{indexId}/chunks/{urlHash}.json"


def gsRef(bucket: str, name: str) -> str:
    """The `gs://` reference of an object."""

    return f"{_GS_PREFIX}{bucket}/{name}"


def parseGsRef(ref: str) -> tuple[str, str]:
    """The (bucket, object name) of a `gs://<bucket>/<name>` reference."""

    if not ref.startswith(_GS_PREFIX):
        raise ValueError(f"not a gs:// reference: {ref!r}")
    bucket, slash, name = ref[len(_GS_PREFIX) :].partition("/")
    if not bucket or not slash or not name:
        raise ValueError(f"a gs:// reference names a bucket and an object: {ref!r}")
    return bucket, name


class GcsError(Exception):
    """A GCS request failed. The handler raises it, so the delivery is retried."""

    def __init__(self, message: str, *, status: int) -> None:
        super().__init__(message)
        self.status = status


class GcsPreconditionFailed(GcsError):
    """A write's generation precondition did not hold: the object changed (or appeared) since it was read."""


@dataclass(frozen=True)
class GcsObject:
    data: bytes
    contentType: str
    # The object's custom metadata.
    metadata: Mapping[str, str] = field(default_factory=dict)
    # The generation that was read; 0 when unknown.
    generation: int = 0


class GcsObjects:
    """Whole-object writes and reads in one bucket."""

    def __init__(
        self,
        *,
        bucket: str,
        credentials: google.auth.credentials.Credentials,
        httpClient: httpx.AsyncClient,
        baseUrl: str = GCS_BASE_URL,
        maxAttempts: int = DEFAULT_MAX_ATTEMPTS,
        initialBackoffSeconds: float = DEFAULT_INITIAL_BACKOFF_SECONDS,
        maxBackoffSeconds: float = DEFAULT_MAX_BACKOFF_SECONDS,
        sleep: Callable[[float], Awaitable[Any]] = asyncio.sleep,
    ) -> None:
        """`sleep` waits between attempts; tests pass one that records the backoff instead of waiting."""

        if not bucket:
            raise ValueError("GcsObjects needs a bucket")
        if maxAttempts < 1:
            raise ValueError(f"maxAttempts must be at least 1, got {maxAttempts}")
        self.bucket = bucket
        self._credentials = credentials
        self._httpClient = httpClient
        self._baseUrl = baseUrl.rstrip("/")
        self._refreshLock = asyncio.Lock()
        self._maxAttempts = maxAttempts
        self._initialBackoffSeconds = initialBackoffSeconds
        self._maxBackoffSeconds = maxBackoffSeconds
        self._sleep = sleep

    async def async_write(
        self,
        name: str,
        data: bytes,
        *,
        contentType: str,
        metadata: Optional[Mapping[str, str]] = None,
        ifGenerationMatch: Optional[int] = None,
    ) -> str:
        """Write (or replace) object `name` in one multipart upload; return its `gs://` reference.

        With `ifGenerationMatch`, the write applies only while the object's live
        generation is that one (0: while the object does not exist); otherwise
        it raises `GcsPreconditionFailed` and changes nothing.
        """

        resource = {"name": name, "contentType": contentType, "metadata": dict(metadata or {})}
        boundary = uuid.uuid4().hex
        while boundary.encode("ascii") in data:
            boundary = uuid.uuid4().hex
        body = b"".join(
            [
                f"--{boundary}\r\nContent-Type: application/json; charset=UTF-8\r\n\r\n".encode("ascii"),
                json.dumps(resource).encode("utf-8"),
                f"\r\n--{boundary}\r\nContent-Type: {contentType}\r\n\r\n".encode("utf-8"),
                data,
                f"\r\n--{boundary}--\r\n".encode("ascii"),
            ]
        )
        response = await self._async_send(
            "POST",
            f"{self._baseUrl}/upload/storage/v1/b/{quote(self.bucket, safe='')}/o",
            params={
                "uploadType": "multipart",
                **({} if ifGenerationMatch is None else {"ifGenerationMatch": str(ifGenerationMatch)}),
            },
            content=body,
            headers={"Content-Type": f"multipart/related; boundary={boundary}"},
        )
        self._raiseForStatus(response, f"write gs://{self.bucket}/{name}")
        return gsRef(self.bucket, name)

    async def async_stat(self, name: str) -> Optional[GcsObject]:
        """Object `name`'s content type and metadata, with no data, or None when it does not exist."""

        response = await self._async_send("GET", self._objectUrl(name))
        if response.status_code == 404:
            return None
        self._raiseForStatus(response, f"read the metadata of gs://{self.bucket}/{name}")
        resource = response.json()
        return GcsObject(
            data=b"",
            contentType=resource.get("contentType", ""),
            metadata=dict(resource.get("metadata") or {}),
        )

    def objectRef(self, name: str) -> str:
        """The `gs://` reference object `name` has (or will have) in this bucket."""

        return gsRef(self.bucket, name)

    def _objectUrl(self, name: str) -> str:
        return f"{self._baseUrl}/storage/v1/b/{quote(self.bucket, safe='')}/o/{quote(name, safe='')}"

    async def async_read(self, name: str) -> GcsObject:
        """Read object `name`: its metadata, then that generation's bytes."""

        objectUrl = self._objectUrl(name)
        metaResponse = await self._async_send("GET", objectUrl)
        self._raiseForStatus(metaResponse, f"read the metadata of gs://{self.bucket}/{name}")
        resource = metaResponse.json()
        mediaResponse = await self._async_send(
            "GET",
            objectUrl,
            params={"alt": "media", "generation": str(resource["generation"])},
        )
        self._raiseForStatus(mediaResponse, f"read gs://{self.bucket}/{name}")
        return GcsObject(
            data=mediaResponse.content,
            contentType=resource.get("contentType", ""),
            metadata=dict(resource.get("metadata") or {}),
            generation=int(resource["generation"]),
        )

    async def _async_send(
        self,
        method: str,
        url: str,
        *,
        params: Optional[Mapping[str, str]] = None,
        content: Optional[bytes] = None,
        headers: Optional[Mapping[str, str]] = None,
    ) -> httpx.Response:
        """One request, retried with backoff on HTTP 429, a 5xx or a transport error; the last answer or error stands."""

        backoff = self._initialBackoffSeconds
        for attempt in range(1, self._maxAttempts + 1):
            last = attempt == self._maxAttempts
            try:
                response = await self._httpClient.request(
                    method,
                    url,
                    params=params,
                    content=content,
                    headers={**await self._async_authHeaders(), **(headers or {})},
                )
            except httpx.TransportError as error:
                if last:
                    raise
                LOG.info(f"GCS {method} {url} failed ({error!r}; attempt {attempt}); retrying in {backoff} s")
            else:
                if last or not isRetryableStatus(response.status_code):
                    return response
                LOG.info(
                    f"GCS {method} {url} answered HTTP {response.status_code} (attempt {attempt}); retrying in {backoff} s"
                )
            await self._sleep(backoff)
            backoff = min(backoff * 2, self._maxBackoffSeconds)
        raise AssertionError("unreachable")

    async def _async_authHeaders(self) -> dict[str, str]:
        if not self._credentials.valid:
            async with self._refreshLock:
                if not self._credentials.valid:
                    request = google.auth.transport.requests.Request()
                    await asyncio.to_thread(self._credentials.refresh, request)
        return {"Authorization": f"Bearer {self._credentials.token}"}

    @staticmethod
    def _raiseForStatus(response: httpx.Response, action: str) -> None:
        if response.is_success:
            return
        if response.status_code == 412:
            raise GcsPreconditionFailed(
                f"GCS refused to {action}: its generation precondition failed (HTTP 412)", status=412
            )
        raise GcsError(f"GCS refused to {action}: HTTP {response.status_code} {response.text[:500]}", status=response.status_code)
