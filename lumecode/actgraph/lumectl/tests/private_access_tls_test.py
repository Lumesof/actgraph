from __future__ import annotations

import asyncio
import base64
from datetime import datetime, timedelta, timezone
import fcntl
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import ipaddress
import json
import logging
import os
from pathlib import Path
import ssl
import tempfile
import threading
import time
import unittest
from unittest import mock

from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from cryptography.x509.oid import ExtendedKeyUsageOID, NameOID

from lumecode.actgraph.lumectl.auth import login
from lumecode.actgraph.lumectl.auth.private_access_tls import (
    PRIVATE_ACCESS_IDENTITY_BUSY_ERROR,
    PRIVATE_ACCESS_IDENTITY_ERROR,
    privateAccessIdentityPaths,
    privateAccessSslContext,
)
from lumecode.actgraph.lumectl.auth.session_store import StoredSession
from lumecode.actgraph.lumectl.auth.user_token_source import UserTokenSource
from lumecode.actgraph.lumectl.connections.client import ConnectionGatewayClient
from lumecode.actgraph.lumectl.core import cluster_api_client
from lumecode.actgraph.lumectl.core.errors import LumeCliError
from lumecode.actgraph.lumectl.tests.local_state_isolation import runTests


def _pemPrivateKey(key) -> bytes:
    return key.private_bytes(
        serialization.Encoding.PEM,
        serialization.PrivateFormat.PKCS8,
        serialization.NoEncryption(),
    )


def _pemCertificate(certificate: x509.Certificate) -> bytes:
    return certificate.public_bytes(serialization.Encoding.PEM)


def _name(commonName: str) -> x509.Name:
    return x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, commonName)])


def _certificate(
    *,
    subject: x509.Name,
    publicKey,
    issuer: x509.Name,
    issuerKey,
    extendedUse: ExtendedKeyUsageOID | None = None,
    isCa: bool = False,
    serverNames: x509.SubjectAlternativeName | None = None,
) -> x509.Certificate:
    now = datetime.now(timezone.utc)
    builder = (
        x509.CertificateBuilder()
        .subject_name(subject)
        .issuer_name(issuer)
        .public_key(publicKey)
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - timedelta(days=1))
        .not_valid_after(now + timedelta(days=2))
        .add_extension(x509.BasicConstraints(ca=isCa, path_length=None), critical=True)
    )
    if extendedUse is not None:
        builder = builder.add_extension(x509.ExtendedKeyUsage([extendedUse]), critical=False)
    if serverNames is not None:
        builder = builder.add_extension(serverNames, critical=False)
    return builder.sign(issuerKey, hashes.SHA256())


class _TlsMaterial:
    def __init__(self, root: Path) -> None:
        caKey = rsa.generate_private_key(public_exponent=65537, key_size=2048)
        caName = _name("lumectl private-access test CA")
        self.ca = _certificate(
            subject=caName,
            publicKey=caKey.public_key(),
            issuer=caName,
            issuerKey=caKey,
            isCa=True,
        )
        serverKey = rsa.generate_private_key(public_exponent=65537, key_size=2048)
        self.server = _certificate(
            subject=_name("localhost"),
            publicKey=serverKey.public_key(),
            issuer=caName,
            issuerKey=caKey,
            extendedUse=ExtendedKeyUsageOID.SERVER_AUTH,
            serverNames=x509.SubjectAlternativeName(
                [x509.DNSName("localhost"), x509.IPAddress(ipaddress.ip_address("127.0.0.1"))]
            ),
        )
        self.clientKey = rsa.generate_private_key(public_exponent=65537, key_size=2048)
        self.client = _certificate(
            subject=_name("lumectl test client"),
            publicKey=self.clientKey.public_key(),
            issuer=caName,
            issuerKey=caKey,
            extendedUse=ExtendedKeyUsageOID.CLIENT_AUTH,
        )
        self.otherKey = rsa.generate_private_key(public_exponent=65537, key_size=2048)
        self.caPath = root / "ca.pem"
        self.serverChainPath = root / "server-chain.pem"
        self.serverKeyPath = root / "server-key.pem"
        self.caPath.write_bytes(_pemCertificate(self.ca))
        self.serverChainPath.write_bytes(_pemCertificate(self.server) + _pemCertificate(self.ca))
        self.serverKeyPath.write_bytes(_pemPrivateKey(serverKey))
        for path in (self.caPath, self.serverChainPath, self.serverKeyPath):
            path.chmod(0o600)

    @property
    def clientChain(self) -> bytes:
        return _pemCertificate(self.client) + _pemCertificate(self.ca)

    @property
    def clientPrivateKey(self) -> bytes:
        return _pemPrivateKey(self.clientKey)


class _RequiredClientCertificateServer:
    def __init__(self, material: _TlsMaterial) -> None:
        server = ThreadingHTTPServer(("127.0.0.1", 0), _PrivateAccessHandler)
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.load_cert_chain(material.serverChainPath, material.serverKeyPath)
        context.load_verify_locations(material.caPath)
        context.verify_mode = ssl.CERT_REQUIRED
        server.socket = context.wrap_socket(server.socket, server_side=True)
        self._server = server
        self._thread = threading.Thread(target=server.serve_forever, daemon=True)
        self.requests: list[str] = []
        server.requests = self.requests

    @property
    def origin(self) -> str:
        return f"https://127.0.0.1:{self._server.server_port}"

    def __enter__(self):
        self._thread.start()
        return self

    def __exit__(self, excType, exc, traceback) -> None:
        self._server.shutdown()
        self._server.server_close()
        self._thread.join(timeout=5)


class _PrivateAccessHandler(BaseHTTPRequestHandler):
    server_version = "lumectl-private-access-test"

    def log_message(self, format, *args) -> None:
        return

    def _answer(self, payload: object) -> None:
        raw = json.dumps(payload).encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def do_POST(self) -> None:
        self.server.requests.append(f"POST {self.path}")
        if self.path == "/cli/exchange":
            self._answer(
                {
                    "cookie_name": "lumesof_session",
                    "session_cookie": "test-cookie",
                    "display_email": "employee@example.com",
                    "expires_at_unix": 4_000_000_000,
                }
            )
            return
        if self.path == "/auth/user-token":
            claims = base64.urlsafe_b64encode(
                json.dumps({"sub": "account-1", "organization_id": "organization-1"}).encode()
            ).rstrip(b"=").decode()
            self._answer({"token": f"e30.{claims}.", "expires_at_unix": 4_000_000_000})
            return
        self.send_error(404)

    def do_GET(self) -> None:
        self.server.requests.append(f"GET {self.path}")
        if self.path == "/v1/podhealth":
            self._answer({"cluster_id": "cluster-1", "services": []})
            return
        if self.path.startswith("/api/v1/cloud-connections?"):
            self._answer([])
            return
        self.send_error(404)


class PrivateAccessTlsTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        self.material = _TlsMaterial(self.root)
        self.config = self.root / "config"
        self.environ = {
            "HOME": os.fspath(self.root / "home"),
            "XDG_CONFIG_HOME": os.fspath(self.config),
            "SSL_CERT_FILE": os.fspath(self.material.caPath),
            "NO_PROXY": "127.0.0.1,localhost",
        }
        self.paths = privateAccessIdentityPaths(environ=self.environ, platform="linux")
        assert self.paths is not None

    def _installPair(self, *, chain: bytes | None = None, key: bytes | None = None) -> None:
        self.paths.directory.mkdir(parents=True, mode=0o700, exist_ok=True)
        self.paths.directory.chmod(0o700)
        self.paths.certificateChain.write_bytes(self.material.clientChain if chain is None else chain)
        self.paths.privateKey.write_bytes(self.material.clientPrivateKey if key is None else key)
        self.paths.certificateChain.chmod(0o600)
        self.paths.privateKey.chmod(0o600)

    def _assertFixedError(self, operation) -> None:
        with self.assertRaises(LumeCliError) as raised:
            operation()
        self.assertEqual(raised.exception.message, PRIVATE_ACCESS_IDENTITY_ERROR)
        self.assertEqual(raised.exception.code, "config.error")
        self.assertIsNone(raised.exception.__context__)

    def test_pathVectorsMatchGoUserConfigDir(self) -> None:
        linuxXdg = privateAccessIdentityPaths(
            environ={"HOME": "/home/employee", "XDG_CONFIG_HOME": "/work/config"},
            platform="linux",
        )
        linuxHome = privateAccessIdentityPaths(environ={"HOME": "/home/employee"}, platform="linux")
        mac = privateAccessIdentityPaths(environ={"HOME": "/Users/employee"}, platform="darwin")
        self.assertEqual(linuxXdg.directory, Path("/work/config/lumesof-access/staging"))
        self.assertEqual(linuxHome.directory, Path("/home/employee/.config/lumesof-access/staging"))
        self.assertEqual(
            mac.directory,
            Path("/Users/employee/Library/Application Support/lumesof-access/staging"),
        )
        for paths in (linuxXdg, linuxHome, mac):
            self.assertEqual(paths.certificateChain.name, "lumectl-client-chain.pem")
            self.assertEqual(paths.privateKey.name, "lumectl-client-key.pem")
            self.assertEqual(paths.stateLock.name, "state.lock")
        self.assertIsNone(
            privateAccessIdentityPaths(
                environ={"HOME": "/home/employee", "XDG_CONFIG_HOME": "relative"},
                platform="linux",
            )
        )
        self.assertIsNone(privateAccessIdentityPaths(environ={}, platform="linux"))
        self.assertIsNone(privateAccessIdentityPaths(environ={"HOME": "/tmp"}, platform="win32"))

    def test_missingPairReturnsFactoryContextUnchanged(self) -> None:
        self.paths.directory.mkdir(parents=True, mode=0o755)
        expected = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
        self.assertIs(
            privateAccessSslContext(lambda: expected, environ=self.environ, platform="linux"),
            expected,
        )

    def test_partialPairFailsWithFixedOptOut(self) -> None:
        self.paths.directory.mkdir(parents=True, mode=0o700)
        self.paths.certificateChain.write_bytes(self.material.clientChain)
        self.paths.certificateChain.chmod(0o600)
        self._assertFixedError(
            lambda: privateAccessSslContext(ssl.create_default_context, environ=self.environ, platform="linux")
        )

    def test_unreadableWrongModePairFailsWithFixedOptOut(self) -> None:
        self._installPair()
        self.paths.privateKey.chmod(0)
        self._assertFixedError(
            lambda: privateAccessSslContext(ssl.create_default_context, environ=self.environ, platform="linux")
        )

    def test_nonRegularPairFailsWithFixedOptOut(self) -> None:
        self.paths.directory.mkdir(parents=True, mode=0o700)
        self.paths.certificateChain.mkdir(mode=0o700)
        self.paths.privateKey.write_bytes(self.material.clientPrivateKey)
        self.paths.privateKey.chmod(0o600)
        self._assertFixedError(
            lambda: privateAccessSslContext(ssl.create_default_context, environ=self.environ, platform="linux")
        )

    def test_malformedPairFailsWithoutOpenSslDetails(self) -> None:
        self._installPair(chain=b"not a certificate\n", key=b"not a private key\n")
        self._assertFixedError(
            lambda: privateAccessSslContext(ssl.create_default_context, environ=self.environ, platform="linux")
        )

    def test_mismatchedPairFailsWithoutOpenSslDetails(self) -> None:
        self._installPair(key=_pemPrivateKey(self.material.otherKey))
        self._assertFixedError(
            lambda: privateAccessSslContext(ssl.create_default_context, environ=self.environ, platform="linux")
        )

    async def test_loaderWaitsForProducerStateLock(self) -> None:
        self._installPair()
        self.paths.stateLock.touch(mode=0o600)
        self.paths.stateLock.chmod(0o600)
        lock = self.paths.stateLock.open("r+b")
        fcntl.flock(lock.fileno(), fcntl.LOCK_EX)
        started = threading.Event()

        def load() -> ssl.SSLContext:
            started.set()
            return privateAccessSslContext(
                ssl.create_default_context,
                environ=self.environ,
                platform="linux",
            )

        task = asyncio.create_task(asyncio.to_thread(load))
        await asyncio.to_thread(started.wait, 2)
        await asyncio.sleep(0.05)
        self.assertFalse(task.done())
        fcntl.flock(lock.fileno(), fcntl.LOCK_UN)
        lock.close()
        context = await asyncio.wait_for(task, timeout=2)
        self.assertIsInstance(context, ssl.SSLContext)

    async def test_loaderFailsPromptlyWhenProducerStateLockRemainsHeld(self) -> None:
        self._installPair()
        self.paths.stateLock.touch(mode=0o600)
        self.paths.stateLock.chmod(0o600)
        lock = self.paths.stateLock.open("r+b")
        fcntl.flock(lock.fileno(), fcntl.LOCK_EX)
        started = threading.Event()

        def load() -> ssl.SSLContext:
            started.set()
            return privateAccessSslContext(
                ssl.create_default_context,
                environ=self.environ,
                platform="linux",
                _lockTimeoutSeconds=0.05,
            )

        task = asyncio.create_task(asyncio.to_thread(load))
        try:
            await asyncio.to_thread(started.wait, 2)
            startedAt = time.monotonic()
            with self.assertRaises(LumeCliError) as raised:
                await asyncio.wait_for(task, timeout=1)
            elapsed = time.monotonic() - startedAt
            self.assertLess(elapsed, 0.75)
            self.assertEqual(raised.exception.code, "config.error")
            self.assertEqual(
                raised.exception.message,
                PRIVATE_ACCESS_IDENTITY_BUSY_ERROR,
            )
        finally:
            fcntl.flock(lock.fileno(), fcntl.LOCK_UN)
            lock.close()

    async def test_loginAndEveryClientPathPresentTheInstalledIdentity(self) -> None:
        self._installPair()
        session = StoredSession(
            authUrl="unused",
            cookieName="lumesof_session",
            sessionCookie="test-cookie",
            expiresAtUnix=4_000_000_000,
            displayEmail="employee@example.com",
        )
        with mock.patch.dict(os.environ, self.environ, clear=True), _RequiredClientCertificateServer(
            self.material
        ) as server:
            session = StoredSession(
                authUrl=server.origin,
                cookieName=session.cookieName,
                sessionCookie=session.sessionCookie,
                expiresAtUnix=session.expiresAtUnix,
                displayEmail=session.displayEmail,
            )
            io = login.LoginIo.fromProcess(userAgent="lumectl-private-access-test")
            exchanged = await asyncio.to_thread(
                login._exchange,
                authUrl=server.origin,
                code="A" * 20,
                verifier="B" * 43,
                io=io,
            )
            self.assertEqual(exchanged["display_email"], "employee@example.com")

            asyncSource = UserTokenSource(
                environ=self.environ,
                userAgent="lumectl-private-access-test",
                session=session,
                clock=lambda: 1_000_000_000,
            )
            token = await asyncSource.async_getUserToken(forceRefresh=True)
            self.assertEqual(token.subject, "account-1")

            syncSource = UserTokenSource(
                environ=self.environ,
                userAgent="lumectl-private-access-test",
                session=session,
                clock=lambda: 1_000_000_000,
            )
            gateway = ConnectionGatewayClient(gatewayOrigin=server.origin, tokenSource=syncSource)
            self.assertEqual(await asyncio.to_thread(gateway.listConnections), [])

            health = await cluster_api_client._async_runWithClient(
                cluster_api_client.ClusterApiEndpoint(baseUrl=server.origin),
                lambda client: client.async_getPodHealth(),
                None,
            )
            self.assertEqual(health, {"cluster_id": "cluster-1", "services": []})

        self.assertEqual(
            server.requests,
            [
                "POST /cli/exchange",
                "POST /auth/user-token",
                "POST /auth/user-token",
                "GET /api/v1/cloud-connections?customer_id=organization-1&include_disabled=true",
                "GET /v1/podhealth",
            ],
        )

    async def test_missingPairDoesNotPresentAClientCertificate(self) -> None:
        self.paths.directory.mkdir(parents=True, mode=0o700)
        with mock.patch.dict(os.environ, self.environ, clear=True), _RequiredClientCertificateServer(
            self.material
        ) as server:
            io = login.LoginIo.fromProcess(userAgent="lumectl-private-access-test")
            with self.assertRaises(LumeCliError) as raised:
                await asyncio.to_thread(
                    login._exchange,
                    authUrl=server.origin,
                    code="A" * 20,
                    verifier="B" * 43,
                    io=io,
                )
        self.assertEqual(raised.exception.code, "dependency.error")
        self.assertEqual(server.requests, [])


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    runTests()
