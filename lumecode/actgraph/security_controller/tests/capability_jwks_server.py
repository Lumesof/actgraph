"""A minimal Capability Token Service JWKS endpoint over a Unix socket, for tests.

The Security Controller discovers capability keys through the CTS client
(Security Controller design §8.6, CTS design §9). A test that wants that path
real end to end -- `HttpxCtsApiClient` over `unix:///`, the real
`CapabilityKeyCache`, the real verifier -- needs something answering
`GET /v1/jwks` on a socket. This is that, and nothing more: a plain asyncio
HTTP/1.1 responder, so no web framework reaches the Security Controller's or
Flow Server's test locks. The body is `renderCapabilityJwks`, the same renderer
the CTS frontend serves from, and `503` carries the CTS design §10
`{"code", "message"}` body the frontend sends before its first fetch. With
`hung` set it reads a request and never answers, as a blackholed `cts.api`
would, until `async_stop`.
"""

from __future__ import annotations

from collections.abc import Sequence
from typing import Optional
import asyncio
import json
import logging
import os

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey

from lumecode.iam.capability_token_service.keys.jwks import (
    createCapabilityPublicJwk,
    renderCapabilityJwks,
)

__all__ = ["CapabilityJwksServer"]

_LOG = logging.getLogger(__name__)

_JWKS_PATH = "/v1/jwks"
_SOCKET_NAME = "cts.sock"
_REASONS = {200: "OK", 404: "Not Found", 503: "Service Unavailable"}


class CapabilityJwksServer:
    """Serves `GET /v1/jwks` on `<socket_dir>/cts.sock`."""

    def __init__(self, *, socket_dir: str) -> None:
        self.socket_path = os.path.join(socket_dir, _SOCKET_NAME)
        self.base_url = f"unix://{self.socket_path}"
        #: While set, `GET /v1/jwks` answers `503 UNAVAILABLE`.
        self.unavailable = False
        #: Every `GET /v1/jwks` received, whatever it was answered with.
        self.requestCount = 0
        #: While set, `GET /v1/jwks` is counted and never answered; the
        #: connection is held open until `async_stop`.
        self.hung = False
        self._release = asyncio.Event()
        self._keys: tuple[Ed25519PublicKey, ...] = ()
        self._server: Optional[asyncio.base_events.Server] = None

    def setKeys(self, keys: Sequence[Ed25519PublicKey]) -> None:
        """Replace the published set; the next fetch sees exactly these."""
        self._keys = tuple(keys)

    async def async_start(self) -> None:
        self._server = await asyncio.start_unix_server(
            self._async_handle, path=self.socket_path
        )
        _LOG.info(f"capability JWKS test server listening on {self.base_url}")

    async def async_stop(self) -> None:
        if self._server is None:
            return
        self._release.set()
        self._server.close()
        await self._server.wait_closed()
        self._server = None
        if os.path.exists(self.socket_path):
            os.unlink(self.socket_path)

    async def _async_handle(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        try:
            requestLine = (await reader.readline()).decode("latin-1").strip()
            # Headers, up to the blank line; a GET carries no body.
            while (await reader.readline()) not in (b"\r\n", b"\n", b""):
                pass
            parts = requestLine.split(" ")
            method, path = (parts[0], parts[1]) if len(parts) >= 2 else ("", "")
            if self.hung and method == "GET" and path == _JWKS_PATH:
                self.requestCount += 1
                _LOG.info("capability JWKS test server holding a request unanswered")
                await self._release.wait()
                return
            status, body = self._respond(method=method, path=path)
            payload = body.encode("utf-8")
            writer.write(
                (
                    f"HTTP/1.1 {status} {_REASONS[status]}\r\n"
                    f"Content-Type: application/json\r\n"
                    f"Content-Length: {len(payload)}\r\n"
                    f"Connection: close\r\n\r\n"
                ).encode("latin-1")
                + payload
            )
            await writer.drain()
        finally:
            writer.close()
            try:
                await writer.wait_closed()
            except ConnectionError:
                pass

    def _respond(self, *, method: str, path: str) -> tuple[int, str]:
        if method != "GET" or path != _JWKS_PATH:
            return 404, _errorBody("NOT_FOUND", f"no route for {method} {path}")
        self.requestCount += 1
        if self.unavailable:
            _LOG.info("capability JWKS test server answering 503")
            return 503, _errorBody(
                "UNAVAILABLE", "the Capability Token Service is unavailable"
            )
        _LOG.info(f"capability JWKS test server serving {len(self._keys)} keys")
        return 200, renderCapabilityJwks(
            [createCapabilityPublicJwk(key) for key in self._keys]
        )


def _errorBody(code: str, message: str) -> str:
    return json.dumps({"code": code, "message": message})
