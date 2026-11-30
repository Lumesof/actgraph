"""A fake `cluster-manager-api` image-pull route over a Unix socket, for tests.

The Security Controller acquires each registry pull entry with
`POST /api/v1/clusters/{cluster_id}/image-pull-credential` (Security Controller
design §8.3, "The registry entry"; Cluster Manager design §5.1). Cluster
Manager is an external service to the controller, so the tests fake it, and
they fake it at the socket: the real `httpx.AsyncClient` with httpx's real
`AsyncHTTPTransport(uds=...)` dials this server, so request encoding,
connection handling, deadlines and response parsing are all the production
code's. It speaks the gateway's real JSON: the body
`{"connection_id", "target_resource"}`, a `200` of
`{"kind", "format", "payload_base64", "expires_at"}` and a refusal of
`{"code", "detail"}` (`gateway_app.py`, `cm_client.py`). It is a plain asyncio
HTTP/1.1 responder, like `capability_jwks_server.py`, so no web framework
reaches a test lock.

Each request is recorded whole, then answered by the first of: the queued
answerers, the per-`connection_id` answerer, the default answerer. The default
issues a fresh `docker-registry-login.v1+json` login for the host of the
request's `target_resource`. A path other than the route is a `404`
`NOT_FOUND`. Two holds exist for the concurrency tests: `holdUntil` holds every
request until that many have arrived (or until `async_stop`), and `hang` holds
every request unanswered until `async_stop`.
"""

from __future__ import annotations

import asyncio
import base64
import datetime
import json
import logging
import os
import re
import uuid
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any

import httpx

__all__ = ["Answer", "FakeClusterManagerApiServer", "RecordedRequest"]

_LOG = logging.getLogger(__name__)

#: The route as the gateway serves it; the cluster id is any one segment.
ROUTE_PATTERN = re.compile(r"^/api/v1/clusters/([^/]+)/image-pull-credential$")
_SOCKET_NAME = "cluster-manager-api.sock"
_REASONS = {
    200: "OK",
    401: "Unauthorized",
    403: "Forbidden",
    404: "Not Found",
    409: "Conflict",
    422: "Unprocessable Entity",
    429: "Too Many Requests",
    500: "Internal Server Error",
    502: "Bad Gateway",
    503: "Service Unavailable",
}


@dataclass(frozen=True)
class RecordedRequest:
    """One request as it arrived on the socket."""

    method: str
    path: str
    headers: dict[str, str]
    body: bytes
    arrived_at: float

    def json(self) -> Any:
        return json.loads(self.body)


@dataclass
class Answer:
    """What the fake writes back.

    `declared_length` overrides the `Content-Length` header; `None` writes the
    true length. `omit_length` writes none and closes after the body, so the
    client reads to EOF. `endless` writes chunks with no length until the
    client goes away.
    """

    status: int
    body: bytes = b""
    declared_length: int | None = None
    omit_length: bool = False
    endless: bool = False
    headers: dict[str, str] = field(default_factory=dict)


Answerer = Callable[[RecordedRequest], Answer]


def statusAnswer(status: int, *, code: str = "") -> Answerer:
    """A gateway refusal: `{"code", "detail"}`."""
    body = json.dumps({"code": code, "detail": f"fixed detail for {status}"})
    return lambda request: Answer(status=status, body=body.encode())


class FakeClusterManagerApiServer:
    """Serves the image-pull route on `<socket_dir>/cluster-manager-api.sock`."""

    def __init__(
        self, *, socket_dir: str, clock: Callable[[], datetime.datetime]
    ) -> None:
        self.socket_path = os.path.join(socket_dir, _SOCKET_NAME)
        #: The base URL the client is configured with. The host is never
        #: resolved: the transport dials the socket.
        self.base_url = "http://cluster-manager-api.test"
        self._clock = clock
        self.requests: list[RecordedRequest] = []
        #: Every password a default login issued, in order.
        self.passwords: list[str] = []
        self.queue: list[Answerer] = []
        self.byConnection: dict[str, Answerer] = {}
        self.default: Answerer = self.login()
        #: When set, each request is held until this many have arrived.
        self.holdUntil: int | None = None
        #: When set, each request is held unanswered until `async_stop`.
        self.hang = False
        self._arrived = 0
        self._gate = asyncio.Event()
        self._release = asyncio.Event()
        self._server: asyncio.base_events.Server | None = None

    # ---------------------------------------------------------------- client

    def httpxClient(
        self, *, base_url: str | None = None, timeout: float = 30.0
    ) -> httpx.AsyncClient:
        """A real httpx client whose real transport dials this socket.

        `base_url` defaults to `self.base_url`; `HttpxClusterManagerApiClient`
        sends paths relative to it, as the client it builds itself does.
        """
        return httpx.AsyncClient(
            base_url=self.base_url if base_url is None else base_url,
            transport=httpx.AsyncHTTPTransport(uds=self.socket_path),
            timeout=timeout,
        )

    # --------------------------------------------------------------- answers

    def login(
        self,
        *,
        lifetime: int = 3600,
        registry_host: str | None = None,
        kind: str = "USERNAME_PASSWORD",
        format_: str = "docker-registry-login.v1+json",
        username: str = "oauth2accesstoken",
        payload: bytes | None = None,
        payload_base64: str | None = None,
        expires_at: Any = None,
    ) -> Answerer:
        """A `200` login. By default the password is fresh per answer and is
        recorded in `passwords`, and `registry_host` is the host of the
        request's `target_resource`."""

        def answer(request: RecordedRequest) -> Answer:
            if payload_base64 is not None:
                encoded = payload_base64
            else:
                raw = payload
                if raw is None:
                    password = f"registry-password-{len(self.passwords)}-{uuid.uuid4().hex}"
                    self.passwords.append(password)
                    host = registry_host
                    if host is None:
                        host = str(request.json()["target_resource"]).split("/", 1)[0]
                    raw = json.dumps(
                        {"username": username, "password": password, "registry_host": host}
                    ).encode()
                encoded = base64.b64encode(raw).decode()
            expiry = expires_at
            if expiry is None:
                expiry = (
                    self._clock() + datetime.timedelta(seconds=lifetime)
                ).strftime("%Y-%m-%dT%H:%M:%SZ")
            body = {
                "kind": kind,
                "format": format_,
                "payload_base64": encoded,
                "expires_at": expiry,
            }
            return Answer(status=200, body=json.dumps(body).encode())

        return answer

    # -------------------------------------------------------------- lifecycle

    async def async_start(self) -> None:
        self._server = await asyncio.start_unix_server(
            self._async_handle, path=self.socket_path
        )
        _LOG.info(f"fake cluster-manager-api listening on unix://{self.socket_path}")

    async def async_stop(self) -> None:
        if self._server is None:
            return
        self._release.set()
        self._gate.set()
        self._server.close()
        await self._server.wait_closed()
        self._server = None
        if os.path.exists(self.socket_path):
            os.unlink(self.socket_path)

    # -------------------------------------------------------------- internals

    async def _async_handle(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        try:
            requestLine = (await reader.readline()).decode("latin-1").strip()
            headers: dict[str, str] = {}
            while True:
                line = await reader.readline()
                if line in (b"\r\n", b"\n", b""):
                    break
                name, _, value = line.decode("latin-1").partition(":")
                headers[name.strip().lower()] = value.strip()
            length = int(headers.get("content-length", "0") or "0")
            body = await reader.readexactly(length) if length else b""
            parts = requestLine.split(" ")
            method, path = (parts[0], parts[1]) if len(parts) >= 2 else ("", "")
            request = RecordedRequest(
                method=method,
                path=path,
                headers=headers,
                body=body,
                arrived_at=asyncio.get_running_loop().time(),
            )
            self.requests.append(request)
            _LOG.info(f"fake cluster-manager-api received {method} {path} (#{len(self.requests)})")
            if self.holdUntil is not None:
                self._arrived += 1
                if self._arrived >= self.holdUntil:
                    _LOG.info(f"fake cluster-manager-api releasing {self._arrived} held requests")
                    self._gate.set()
                await self._gate.wait()
            if self.hang:
                await self._release.wait()
                return
            if method != "POST" or ROUTE_PATTERN.match(path) is None:
                answer = statusAnswer(404, code="NOT_FOUND")(request)
            elif self.queue:
                answer = self.queue.pop(0)(request)
            else:
                connectionId = str(request.json().get("connection_id", ""))
                answerer = self.byConnection.get(connectionId, self.default)
                answer = answerer(request)
            await self._async_write(writer, answer)
        except (ConnectionError, asyncio.IncompleteReadError):
            pass
        finally:
            writer.close()
            try:
                await writer.wait_closed()
            except ConnectionError:
                pass

    async def _async_write(self, writer: asyncio.StreamWriter, answer: Answer) -> None:
        head = [f"HTTP/1.1 {answer.status} {_REASONS.get(answer.status, 'Status')}"]
        head.append("Content-Type: application/json")
        for name, value in answer.headers.items():
            head.append(f"{name}: {value}")
        if not (answer.omit_length or answer.endless):
            declared = (
                len(answer.body)
                if answer.declared_length is None
                else answer.declared_length
            )
            head.append(f"Content-Length: {declared}")
        head.append("Connection: close")
        writer.write(("\r\n".join(head) + "\r\n\r\n").encode("latin-1") + answer.body)
        await writer.drain()
        if answer.endless:
            # Until the client hangs up, bounded so a broken client cannot
            # keep the test running.
            for _ in range(10_000):
                writer.write(b"x" * 1024)
                await writer.drain()
