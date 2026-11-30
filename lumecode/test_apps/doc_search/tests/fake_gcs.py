"""An in-memory GCS bucket behind `httpx.MockTransport`, speaking the slice of the JSON API `GcsObjects` uses.

It serves a multipart upload (`POST /upload/storage/v1/b/<bucket>/o?uploadType=multipart`),
an object's metadata (`GET /storage/v1/b/<bucket>/o/<name>`) and its bytes
(`?alt=media`, with `generation` checked when given), and answers 401 to a
request without the expected bearer token and 404 to an unknown bucket or
object. Each write bumps a bucket-wide generation, as GCS does per object. An
upload's `ifGenerationMatch` holds as GCS's does: 0 only while the object does
not exist, otherwise only while it is the object's live generation; a failed
precondition answers 412 and stores nothing.

`beforeUpload(name)`, when set, runs as an upload arrives, before its
precondition is checked, so a test can land a concurrent writer's object
first. `failUploads` maps an object name to the HTTP status its uploads answer
with, storing nothing; `failUploadsAfterStore` stores the upload and then
answers with the mapped status, as a write whose response is lost does (both
for every upload of that name). `failNext[(method, name)]` holds statuses the
next requests of that method on that object answer with, one each, before the
object is looked at: a transient failure.

`FakeCredentials` is a google-auth credential whose refresh issues the next
token in a fixed sequence and counts itself.
"""

from __future__ import annotations

import datetime
import json
import threading
from dataclasses import dataclass, field
from typing import Callable, Optional
from urllib.parse import unquote

import google.auth.credentials
import httpx


@dataclass
class StoredObject:
    data: bytes
    contentType: str
    metadata: dict[str, str]
    generation: int


@dataclass
class FakeGcs:
    bucket: str
    # The bearer token a request must carry.
    token: str
    objects: dict[str, StoredObject] = field(default_factory=dict)
    # (method, object name or "") of every authorized request, in order.
    requests: list[tuple[str, str]] = field(default_factory=list)
    beforeUpload: Optional[Callable[[str], None]] = None
    failUploads: dict[str, int] = field(default_factory=dict)
    failUploadsAfterStore: dict[str, int] = field(default_factory=dict)
    failNext: dict[tuple[str, str], list[int]] = field(default_factory=dict)
    _generation: int = 0

    def put(
        self,
        name: str,
        data: bytes,
        *,
        contentType: str = "application/json",
        metadata: Optional[dict[str, str]] = None,
    ) -> int:
        """Store `name` directly, as another writer would; return its generation."""

        self._generation += 1
        self.objects[name] = StoredObject(
            data=data, contentType=contentType, metadata=dict(metadata or {}), generation=self._generation
        )
        return self._generation

    def transport(self) -> httpx.MockTransport:
        return httpx.MockTransport(self._handle)

    def _handle(self, request: httpx.Request) -> httpx.Response:
        if request.headers.get("authorization") != f"Bearer {self.token}":
            return httpx.Response(401, json={"error": {"message": "bad token"}})
        rawPath = request.url.raw_path.decode("ascii").split("?", 1)[0]
        uploadPath = f"/upload/storage/v1/b/{self.bucket}/o"
        objectPrefix = f"/storage/v1/b/{self.bucket}/o/"
        if request.method == "POST" and rawPath == uploadPath:
            if request.url.params.get("uploadType") != "multipart":
                return httpx.Response(400, json={"error": {"message": "only multipart uploads"}})
            return self._upload(request)
        if request.method == "GET" and rawPath.startswith(objectPrefix):
            name = unquote(rawPath[len(objectPrefix) :])
            self.requests.append(("GET", name))
            transient = self._transient("GET", name)
            if transient is not None:
                return transient
            stored = self.objects.get(name)
            if stored is None:
                return httpx.Response(404, json={"error": {"message": f"no object {name}"}})
            if request.url.params.get("alt") == "media":
                generation = request.url.params.get("generation")
                if generation is not None and int(generation) != stored.generation:
                    return httpx.Response(404, json={"error": {"message": "no such generation"}})
                return httpx.Response(200, content=stored.data, headers={"content-type": stored.contentType})
            return httpx.Response(200, json=self._resource(name, stored))
        return httpx.Response(404, json={"error": {"message": f"unexpected {request.method} {rawPath}"}})

    def _upload(self, request: httpx.Request) -> httpx.Response:
        contentType = request.headers.get("content-type", "")
        mediaType, _, params = contentType.partition(";")
        if mediaType.strip() != "multipart/related" or "boundary=" not in params:
            return httpx.Response(400, json={"error": {"message": f"bad content type {contentType}"}})
        boundary = params.split("boundary=", 1)[1].strip().encode("ascii")
        body = request.content
        delimiter = b"--" + boundary
        if not body.startswith(delimiter + b"\r\n") or not body.endswith(b"\r\n" + delimiter + b"--\r\n"):
            return httpx.Response(400, json={"error": {"message": "malformed multipart body"}})
        inner = body[len(delimiter) + 2 : -(len(delimiter) + 6)]
        parts = inner.split(b"\r\n" + delimiter + b"\r\n")
        if len(parts) != 2:
            return httpx.Response(400, json={"error": {"message": f"expected 2 parts, got {len(parts)}"}})
        (metaHeaders, metaBody), (mediaHeaders, media) = (part.split(b"\r\n\r\n", 1) for part in parts)
        if b"application/json" not in metaHeaders.lower():
            return httpx.Response(400, json={"error": {"message": "the first part is not JSON"}})
        resource = json.loads(metaBody)
        mediaContentType = mediaHeaders.decode("utf-8").split(":", 1)[1].strip()
        name = resource["name"]
        transient = self._transient("POST", name)
        if transient is not None:
            self.requests.append(("POST", name))
            return transient
        if self.beforeUpload is not None:
            self.beforeUpload(name)
        if name in self.failUploads:
            self.requests.append(("POST", name))
            status = self.failUploads[name]
            return httpx.Response(status, json={"error": {"message": f"injected HTTP {status}"}})
        precondition = request.url.params.get("ifGenerationMatch")
        if precondition is not None:
            live = self.objects.get(name)
            liveGeneration = 0 if live is None else live.generation
            if int(precondition) != liveGeneration:
                self.requests.append(("POST", name))
                return httpx.Response(412, json={"error": {"message": "conditionNotMet"}})
        self._generation += 1
        stored = StoredObject(
            data=media,
            contentType=resource.get("contentType") or mediaContentType,
            metadata=dict(resource.get("metadata") or {}),
            generation=self._generation,
        )
        self.objects[name] = stored
        self.requests.append(("POST", name))
        if name in self.failUploadsAfterStore:
            status = self.failUploadsAfterStore[name]
            return httpx.Response(status, json={"error": {"message": f"injected HTTP {status} after the write"}})
        return httpx.Response(200, json=self._resource(name, stored))

    def _transient(self, method: str, name: str) -> Optional[httpx.Response]:
        statuses = self.failNext.get((method, name))
        if not statuses:
            return None
        status = statuses.pop(0)
        return httpx.Response(status, json={"error": {"message": f"injected transient HTTP {status}"}})

    def _resource(self, name: str, stored: StoredObject) -> dict:
        return {
            "bucket": self.bucket,
            "name": name,
            "generation": str(stored.generation),
            "contentType": stored.contentType,
            "size": str(len(stored.data)),
            "metadata": stored.metadata,
        }


class FakeCredentials(google.auth.credentials.Credentials):
    """Starts without a token; each refresh issues `tokens[n]` valid for an hour."""

    def __init__(self, tokens: list[str]) -> None:
        super().__init__()
        self._tokens = list(tokens)
        self.refreshCount = 0
        self.refreshThreads: list[int] = []
        self._lock = threading.Lock()

    def refresh(self, request) -> None:
        del request
        with self._lock:
            self.token = self._tokens[min(self.refreshCount, len(self._tokens) - 1)]
            self.refreshCount += 1
            self.refreshThreads.append(threading.get_ident())
            # google-auth compares expiry against a naive UTC now.
            self.expiry = datetime.datetime.now(datetime.timezone.utc).replace(tzinfo=None) + datetime.timedelta(hours=1)

    def expire(self, *, token: Optional[str] = None) -> None:
        """Make the current token stale, as an hour passing would."""

        self.expiry = datetime.datetime(2000, 1, 1)
        if token is not None:
            self.token = token
