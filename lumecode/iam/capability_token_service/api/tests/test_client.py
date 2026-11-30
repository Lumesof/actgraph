"""Tests for `HttpxCtsApiClient` against a real in-process CTS frontend.

The frontend is a FastAPI app serving the §8 routes from real keys: the JWKS
is rendered by `keys/jwks.py`, and a mint is signed by the real
`mintJobCapabilityToken`. It is reached through `httpx.ASGITransport`,
httpx's own transport seam, so the request is built and encoded by the real
client with no socket. One test binds a real Unix socket server to prove a
`unix:///` base URL reaches it.
"""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, Optional
from unittest import IsolatedAsyncioTestCase
import asyncio
import base64
import json
import logging
import os
import tempfile
import unittest
import uuid

from cryptography.hazmat.primitives.asymmetric.ed25519 import (
    Ed25519PrivateKey,
    Ed25519PublicKey,
)
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, Response
import httpx

from lumecode.iam.capability_token_service.api import client as client_module
from lumecode.iam.capability_token_service.api.client import HttpxCtsApiClient
from lumecode.iam.capability_token_service.api.contract import (
    JWKS_PATH,
    MINT_PATH,
    CtsApiRefusal,
    MintJobCapabilityTokenRequest,
    TransientCtsApiError,
)
from lumecode.iam.capability_token_service.keys.jwks import (
    createCapabilityPublicJwk,
    renderCapabilityJwks,
)
from lumecode.iam.http_token_transport.basic_token import (
    TokenAuthorizationError,
    extractBasicToken,
)
from lumecode.iam.job_capability_tokens.minter import mintJobCapabilityToken
from lumecode.iam.common.testing.token_env_fixture import TEST_ISSUER

_CLUSTER_ID = uuid.UUID("0d1f9a1c-3a24-4f4c-9a1b-5c7a2b4d6e8f")
_USER_ID = uuid.UUID("e7b43f3e-bb4d-4c9f-8965-72af781334ad")
_ORGANIZATION_ID = uuid.UUID("8ac4df1e-6977-40b8-8ff0-cc9e8f413b53")
_PRINCIPAL = f"service:default-wp@{_ORGANIZATION_ID}-workloads.lumesof.dev"
_SUBMISSION_HASH = "ab" * 32
_USER_TOKEN = "user-bearer-token-that-must-never-be-logged"
_NOW_UNIX = int(datetime(2026, 10, 8, 12, 0, tzinfo=timezone.utc).timestamp())
_BASE_URL = "http://localhost"


class _FakeCtsFrontend:
    """The §8 routes over real keys, with a refusal switch and a recorder."""

    def __init__(self) -> None:
        self.signingKey = Ed25519PrivateKey.generate()
        self.publishedKeys: list[Ed25519PublicKey] = [self.signingKey.public_key()]
        self.jwksOverride: Optional[str] = None
        # The raw text a mint `200` answers instead, when set.
        self.mintOverride: Optional[str] = None
        # `(status, body)` every route answers instead, when set.
        self.failure: Optional[tuple[int, Any]] = None
        self.requests: list[dict[str, Any]] = []
        self.mintedTokens: list[str] = []
        self.app = FastAPI()
        self.app.add_api_route(MINT_PATH, self._mint, methods=["POST"])
        self.app.add_api_route(JWKS_PATH, self._jwks, methods=["GET"])

    def jwksText(self) -> str:
        return renderCapabilityJwks(
            [createCapabilityPublicJwk(key) for key in self.publishedKeys]
        )

    async def _record(self, request: Request) -> None:
        body = await request.body()
        self.requests.append(
            {
                "method": request.method,
                "path": request.url.path,
                "headers": dict(request.headers),
                # Every `Authorization` value, in order: `dict` above keeps one.
                "authorization": request.headers.getlist("authorization"),
                "body": json.loads(body) if body else None,
            }
        )

    def _failureResponse(self) -> Optional[Response]:
        if self.failure is None:
            return None
        status, body = self.failure
        if isinstance(body, str):
            return Response(content=body, status_code=status)
        return JSONResponse(content=body, status_code=status)

    async def _mint(self, request: Request) -> Response:
        await self._record(request)
        failure = self._failureResponse()
        if failure is not None:
            return failure
        # auth-ctsapi's own reading of `_token` Basic (HTTP token transport
        # design §2), through the real shared parser, in strict mode.
        try:
            token = extractBasicToken(
                request.headers.getlist("authorization"), acceptAnyUsername=False
            )
        except TokenAuthorizationError:
            token = None
        if token != _USER_TOKEN:
            return JSONResponse(
                {"code": "UNAUTHORIZED", "message": "token refused"}, 401
            )
        if self.mintOverride is not None:
            return Response(content=self.mintOverride, media_type="application/json")
        body = await request.json()
        minted = mintJobCapabilityToken(
            signing_key=self.signingKey,
            user_id=_USER_ID,
            cluster_id=uuid.UUID(body["cluster_id"]),
            submission_hash=body["submission_hash"],
            service_principals=body["service_principals"],
            now_unix=_NOW_UNIX,
            issuer=TEST_ISSUER,
        )
        self.mintedTokens.append(minted.token)
        return JSONResponse(
            {
                "token": minted.token,
                "token_id": str(minted.token_id),
                "expires_at": datetime.fromtimestamp(
                    minted.expires_at_unix, tz=timezone.utc
                ).isoformat(),
            }
        )

    async def _jwks(self, request: Request) -> Response:
        await self._record(request)
        failure = self._failureResponse()
        if failure is not None:
            return failure
        text = self.jwksOverride if self.jwksOverride is not None else self.jwksText()
        return Response(content=text, media_type="application/json")


def _request() -> MintJobCapabilityTokenRequest:
    return MintJobCapabilityTokenRequest(
        cluster_id=_CLUSTER_ID,
        submission_hash=_SUBMISSION_HASH,
        service_principals=(_PRINCIPAL,),
    )


class HttpxCtsApiClientTest(IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.frontend = _FakeCtsFrontend()
        self.client = HttpxCtsApiClient(
            base_url=_BASE_URL,
            client=httpx.AsyncClient(
                transport=httpx.ASGITransport(app=self.frontend.app),
                base_url=_BASE_URL,
            ),
        )

    async def asyncTearDown(self) -> None:
        await self.client.async_close()

    async def test_mintSendsTokenBasicAndBodyAndParsesTheResponse(self) -> None:
        minted = await self.client.async_mintJobCapabilityToken(
            user_token=_USER_TOKEN, request=_request()
        )
        [received] = self.frontend.requests
        self.assertEqual(received["method"], "POST")
        self.assertEqual(received["path"], MINT_PATH)
        # Exactly one `Authorization`, the `_token` Basic value of design §2;
        # the frontend's real parser took the user token from it (the 200).
        self.assertEqual(
            received["authorization"],
            [
                "Basic "
                + base64.b64encode(f"_token:{_USER_TOKEN}".encode("utf-8")).decode(
                    "ascii"
                )
            ],
        )
        self.assertEqual(
            extractBasicToken(received["authorization"], acceptAnyUsername=False),
            _USER_TOKEN,
        )
        self.assertEqual(
            received["body"],
            {
                "cluster_id": str(_CLUSTER_ID),
                "submission_hash": _SUBMISSION_HASH,
                "service_principals": [_PRINCIPAL],
            },
        )
        self.assertEqual(minted.token, self.frontend.mintedTokens[0])
        self.assertIsInstance(minted.token_id, uuid.UUID)
        self.assertEqual(
            minted.expires_at,
            datetime.fromtimestamp(_NOW_UNIX + 15 * 60, tz=timezone.utc),
        )

    async def test_refusalsCarryTheBodyCode(self) -> None:
        cases = [
            (401, "UNAUTHORIZED"),
            (403, "FORBIDDEN"),
            (400, "BAD_REQUEST"),
            (404, "NOT_FOUND"),
            (409, "WORKLOAD_IDENTITY_DELETED"),
        ]
        for status, code in cases:
            with self.subTest(status=status):
                self.frontend.failure = (
                    status,
                    {"code": code, "message": f"detail for {status}"},
                )
                with self.assertRaises(CtsApiRefusal) as caught:
                    await self.client.async_mintJobCapabilityToken(
                        user_token=_USER_TOKEN, request=_request()
                    )
                self.assertNotIsInstance(caught.exception, TransientCtsApiError)
                self.assertEqual(caught.exception.status_code, status)
                self.assertEqual(caught.exception.code, code)
                self.assertEqual(caught.exception.message, f"detail for {status}")

    async def test_refusalWithoutACodeBodyIsUnparseable(self) -> None:
        self.frontend.failure = (404, "<html>not found</html>")
        with self.assertRaises(CtsApiRefusal) as caught:
            await self.client.async_mintJobCapabilityToken(
                user_token=_USER_TOKEN, request=_request()
            )
        self.assertNotIsInstance(caught.exception, TransientCtsApiError)
        self.assertEqual(caught.exception.code, "UNPARSEABLE")
        self.assertIn("404", caught.exception.message)

    async def test_errorBodyWithARepeatedMemberIsUnparseable(self) -> None:
        self.frontend.failure = (
            403,
            '{"code": "FORBIDDEN", "message": "no", "code": "OTHER"}',
        )
        with self.assertRaises(CtsApiRefusal) as caught:
            await self.client.async_mintJobCapabilityToken(
                user_token=_USER_TOKEN, request=_request()
            )
        self.assertEqual(caught.exception.status_code, 403)
        self.assertEqual(caught.exception.code, "UNPARSEABLE")

    async def test_5xx408And429AreTransientOnBothRoutes(self) -> None:
        cases = [
            (500, {"code": "INTERNAL", "message": "boom"}, "INTERNAL"),
            (502, "<html>bad gateway</html>", "UNPARSEABLE"),
            (503, {"code": "UNAVAILABLE", "message": "down"}, "UNAVAILABLE"),
            (504, "<html>gateway timeout</html>", "UNPARSEABLE"),
            (408, "request timeout", "UNPARSEABLE"),
            (429, {"code": "RESOURCE_EXHAUSTED", "message": "slow down"},
             "RESOURCE_EXHAUSTED"),
        ]
        for status, body, code in cases:
            self.frontend.failure = (status, body)
            with self.subTest(status=status, route=MINT_PATH):
                with self.assertRaises(TransientCtsApiError) as caught:
                    await self.client.async_mintJobCapabilityToken(
                        user_token=_USER_TOKEN, request=_request()
                    )
                self.assertEqual(caught.exception.status_code, status)
                self.assertEqual(caught.exception.code, code)
            with self.subTest(status=status, route=JWKS_PATH):
                with self.assertRaises(TransientCtsApiError) as caught:
                    await self.client.async_getVerificationKeys()
                self.assertEqual(caught.exception.status_code, status)
                self.assertEqual(caught.exception.code, code)

    async def test_mintBodyThatIsNotStrictJsonIsInvalidResponse(self) -> None:
        minted = await self.client.async_mintJobCapabilityToken(
            user_token=_USER_TOKEN, request=_request()
        )
        good = json.dumps(
            {
                "token": minted.token,
                "token_id": str(minted.token_id),
                "expires_at": minted.expires_at.isoformat(),
            }
        )
        cases = {
            "repeated member": good[:-1] + ', "token": "other.token.value"}',
            "NaN constant": good[:-1] + ', "extra": NaN}',
            "array": f"[{good}]",
            "string": '"header.payload.signature"',
            "not JSON": "<html>ok</html>",
        }
        for label, text in cases.items():
            self.frontend.mintOverride = text
            with self.subTest(case=label):
                with self.assertRaises(CtsApiRefusal) as caught:
                    await self.client.async_mintJobCapabilityToken(
                        user_token=_USER_TOKEN, request=_request()
                    )
                self.assertNotIsInstance(caught.exception, TransientCtsApiError)
                self.assertEqual(caught.exception.status_code, 200)
                self.assertEqual(caught.exception.code, "INVALID_RESPONSE")

    async def test_connectErrorIsTransient(self) -> None:
        def refuse(request: httpx.Request) -> httpx.Response:
            raise httpx.ConnectError("connection refused", request=request)

        client = HttpxCtsApiClient(
            base_url=_BASE_URL,
            client=httpx.AsyncClient(
                transport=httpx.MockTransport(refuse), base_url=_BASE_URL
            ),
        )
        try:
            with self.assertRaises(TransientCtsApiError) as caught:
                await client.async_mintJobCapabilityToken(
                    user_token=_USER_TOKEN, request=_request()
                )
            self.assertEqual(caught.exception.status_code, 0)
            self.assertEqual(caught.exception.code, "ConnectError")
            with self.assertRaises(TransientCtsApiError):
                await client.async_getVerificationKeys()
        finally:
            await client.async_close()

    async def test_everyTransportErrorIsTransient(self) -> None:
        # A read that fails partway is no answer, as a refused connection is.
        def dropMidRead(request: httpx.Request) -> httpx.Response:
            raise httpx.ReadError("connection reset by peer", request=request)

        client = HttpxCtsApiClient(
            base_url=_BASE_URL,
            client=httpx.AsyncClient(
                transport=httpx.MockTransport(dropMidRead), base_url=_BASE_URL
            ),
        )
        try:
            with self.assertRaises(TransientCtsApiError) as caught:
                await client.async_mintJobCapabilityToken(
                    user_token=_USER_TOKEN, request=_request()
                )
            self.assertEqual(caught.exception.status_code, 0)
            self.assertEqual(caught.exception.code, "ReadError")
            with self.assertRaises(TransientCtsApiError) as caught:
                await client.async_getVerificationKeys()
            self.assertEqual(caught.exception.code, "ReadError")
        finally:
            await client.async_close()

    async def test_jwksSendsNoAuthorizationAndReturnsTheKeys(self) -> None:
        second = Ed25519PrivateKey.generate()
        self.frontend.publishedKeys.append(second.public_key())
        keys = await self.client.async_getVerificationKeys()
        [received] = self.frontend.requests
        self.assertEqual(received["method"], "GET")
        self.assertEqual(received["path"], JWKS_PATH)
        self.assertNotIn("authorization", received["headers"])
        expected = {
            createCapabilityPublicJwk(key).keyId: key
            for key in self.frontend.publishedKeys
        }
        self.assertEqual(set(keys), set(expected))
        for kid, key in expected.items():
            self.assertEqual(keys[kid].public_bytes_raw(), key.public_bytes_raw())

    async def test_invalidJwksIsRefused(self) -> None:
        jwk = createCapabilityPublicJwk(self.frontend.signingKey.public_key())
        other = createCapabilityPublicJwk(Ed25519PrivateKey.generate().public_key())
        entry = jwk.toDictionary()
        entry["kid"] = other.keyId
        self.frontend.jwksOverride = json.dumps({"keys": [entry]})
        with self.assertRaises(CtsApiRefusal) as caught:
            await self.client.async_getVerificationKeys()
        self.assertEqual(caught.exception.status_code, 200)
        self.assertEqual(caught.exception.code, "INVALID_JWKS")

    async def test_noLogLineCarriesTheBearerOrTheToken(self) -> None:
        with self.assertLogs(client_module.logger, level=logging.INFO) as logs:
            minted = await self.client.async_mintJobCapabilityToken(
                user_token=_USER_TOKEN, request=_request()
            )
            self.frontend.failure = (403, {"code": "FORBIDDEN", "message": "no"})
            with self.assertRaises(CtsApiRefusal):
                await self.client.async_mintJobCapabilityToken(
                    user_token=_USER_TOKEN, request=_request()
                )
        self.assertTrue(logs.output)
        credential = base64.b64encode(f"_token:{_USER_TOKEN}".encode("utf-8")).decode(
            "ascii"
        )
        for line in logs.output:
            self.assertNotIn(_USER_TOKEN, line)
            self.assertNotIn(credential, line)
            self.assertNotIn(minted.token, line)
            for segment in minted.token.split("."):
                self.assertNotIn(segment, line)


class BaseUrlTest(IsolatedAsyncioTestCase):
    async def test_unixBaseUrlReachesAServerOnThatSocket(self) -> None:
        jwksText = renderCapabilityJwks(
            [createCapabilityPublicJwk(Ed25519PrivateKey.generate().public_key())]
        )
        received: list[bytes] = []

        async def respond(
            reader: asyncio.StreamReader, writer: asyncio.StreamWriter
        ) -> None:
            head = await reader.readuntil(b"\r\n\r\n")
            received.append(head)
            body = jwksText.encode("utf-8")
            writer.write(
                b"HTTP/1.1 200 OK\r\n"
                b"Content-Type: application/json\r\n"
                + f"Content-Length: {len(body)}\r\n".encode("ascii")
                + b"Connection: close\r\n\r\n"
                + body
            )
            await writer.drain()
            writer.close()

        with tempfile.TemporaryDirectory(dir="/tmp") as directory:
            socketPath = os.path.join(directory, "cts.sock")
            server = await asyncio.start_unix_server(respond, path=socketPath)
            client = HttpxCtsApiClient(base_url=f"unix://{socketPath}")
            try:
                keys = await client.async_getVerificationKeys()
            finally:
                await client.async_close()
                server.close()
                await server.wait_closed()
        self.assertEqual(len(keys), 1)
        [head] = received
        self.assertTrue(head.startswith(f"GET {JWKS_PATH} HTTP/1.1\r\n".encode()))

    def test_unsupportedSchemesAreRefused(self) -> None:
        for baseUrl in ("ftp://cts.example", "tcp://cts:443", "unix:/relative", ""):
            with self.subTest(base_url=baseUrl):
                with self.assertRaises(ValueError):
                    HttpxCtsApiClient(base_url=baseUrl)

    async def test_httpsBaseUrlIsAccepted(self) -> None:
        for baseUrl in ("https://cts.api.lumesof.dev", "https://cts.example/"):
            with self.subTest(base_url=baseUrl):
                client = HttpxCtsApiClient(base_url=baseUrl)
                await client.async_close()

    async def test_httpBaseUrlIsAcceptedForLoopbackHostsOnly(self) -> None:
        for baseUrl in (
            "http://localhost:1/",
            "http://127.0.0.1:1/",
            "http://[::1]:1/",
        ):
            with self.subTest(base_url=baseUrl):
                client = HttpxCtsApiClient(base_url=baseUrl)
                await client.async_close()
        for baseUrl in (
            "http://cts.example/",
            "http://cts.api.lumesof.dev",
            "http://10.0.0.7:8080/",
            "http://localhost.cts.example/",
        ):
            with self.subTest(base_url=baseUrl):
                with self.assertRaisesRegex(ValueError, "loopback"):
                    HttpxCtsApiClient(base_url=baseUrl)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    unittest.main()
