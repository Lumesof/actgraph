"""The public origin listener end to end: real uvicorn, real TLS, test CAs (design §7).

Each test parses real `cluster-api` flags, builds the binary's app and serves
it through `cluster_api_main.async_runServer`, the binary's own serving path:
the plain-HTTP `--bind` listener and the TLS `--origin-bind` listener, both on
UDS (uvicorn serves TLS over a Unix socket as it does over TCP). The origin
Secret is a directory written the way Kubernetes' atomic writer publishes a
Secret volume (timestamped directory, `..data` link swapped in one rename,
key links through it), except in the one test of plain files.

The certificates are generated here with `cryptography`: an origin CA and its
server leaf for `cluster-<uuid>.0.origins.test`, a server leaf for the wrong
name, and a throwaway client CA with a `clientAuth` leaf standing for the
retired edge Worker's certificate. The origin requests no client certificate
(design §7): the client is httpx with an SSL context that verifies the origin
against the origin CA and, unless a test says otherwise, presents nothing.

What stands in: nothing on the TLS path. Flow Server is not started; its
readiness check is removed from the app, as in `app_test`, because what is
under test is the listener and `/readyz` must answer 200 for its own reasons.
"""

from __future__ import annotations

import asyncio
import contextlib
from dataclasses import dataclass
import datetime
import json
import logging
import os
import shutil
import socket
import ssl
import tempfile
import time
import unittest
import uuid

from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.x509.oid import ExtendedKeyUsageOID, NameOID
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse
import httpx

from lumecode.actgraph.runtime.v1.cluster_api import cluster_api_main
from lumecode.actgraph.runtime.v1.cluster_api.app import createApp
from lumecode.actgraph.runtime.v1.cluster_api.origin_tls import (
    ORIGIN_CERT_CHAIN_KEY,
    ORIGIN_PRIVATE_KEY_KEY,
    OriginTlsMaterial,
)
from lumecode.actgraph.runtime.v1.cluster_api.request_context import ORIGIN_STATE

_CLUSTER_ID = uuid.uuid4()
_ORIGIN_HOST = f"cluster-{_CLUSTER_ID}.0.origins.test"
_RELOAD_SECONDS = 0.2
_ACCESS_LOGGER = "lumecode.actgraph.runtime.v1.cluster_api.request_context"
_WATCHER_LOGGER = "lumecode.actgraph.runtime.v1.cluster_api.origin_tls"
_CLIENT_LOGGERS = ("httpx", "httpcore")
_NOW = datetime.datetime.now(datetime.timezone.utc)
#: The third key the Security Controller still writes into the origin Secret
#: (`security_controller/origin_identity.py`); the gateway ignores it.
_CLIENT_CA_BUNDLE_KEY = "client-ca-bundle.crt"


def setUpModule() -> None:
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s"
    )


def _name(commonName: str) -> x509.Name:
    return x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, commonName)])


@dataclass(frozen=True)
class _Issued:
    key: ec.EllipticCurvePrivateKey
    cert: x509.Certificate

    def certPem(self) -> bytes:
        return self.cert.public_bytes(serialization.Encoding.PEM)

    def keyPem(self) -> bytes:
        return self.key.private_bytes(
            serialization.Encoding.PEM,
            serialization.PrivateFormat.PKCS8,
            serialization.NoEncryption(),
        )

    def serialHex(self) -> str:
        return f"{self.cert.serial_number:x}"


def _certificate(
    *,
    subject: str,
    issuer: _Issued | None,
    isCa: bool,
    usages: tuple = (),
    dnsName: str | None = None,
) -> _Issued:
    key = ec.generate_private_key(ec.SECP256R1())
    builder = (
        x509.CertificateBuilder()
        .subject_name(_name(subject))
        .issuer_name(issuer.cert.subject if issuer else _name(subject))
        .public_key(key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(_NOW - datetime.timedelta(hours=1))
        .not_valid_after(_NOW + datetime.timedelta(days=90))
        .add_extension(x509.BasicConstraints(ca=isCa, path_length=None), critical=True)
    )
    if usages:
        builder = builder.add_extension(x509.ExtendedKeyUsage(list(usages)), critical=False)
    if dnsName:
        builder = builder.add_extension(
            x509.SubjectAlternativeName([x509.DNSName(dnsName)]), critical=False
        )
    return _Issued(key=key, cert=builder.sign(issuer.key if issuer else key, hashes.SHA256()))


class _Pki:
    """Every certificate the tests use, generated once per test class."""

    def __init__(self) -> None:
        server = (ExtendedKeyUsageOID.SERVER_AUTH,)
        client = (ExtendedKeyUsageOID.CLIENT_AUTH,)
        self.originCa = _certificate(subject="test origin CA", issuer=None, isCa=True)
        self.originLeaf = self._originLeaf()
        self.originLeafRotated = self._originLeaf()
        self.wrongNameLeaf = _certificate(
            subject="elsewhere",
            issuer=self.originCa,
            isCa=False,
            usages=server,
            dnsName=f"cluster-{uuid.uuid4()}.0.origins.test",
        )
        # A client certificate from a CA the origin has never seen, as the
        # retired edge Worker presented one.
        self.clientCa = _certificate(subject="test client CA", issuer=None, isCa=True)
        self.worker = _certificate(
            subject="edge worker", issuer=self.clientCa, isCa=False, usages=client
        )

    def _originLeaf(self) -> _Issued:
        return _certificate(
            subject=_ORIGIN_HOST,
            issuer=self.originCa,
            isCa=False,
            usages=(ExtendedKeyUsageOID.SERVER_AUTH,),
            dnsName=_ORIGIN_HOST,
        )

    def secret(self, *, leaf: _Issued | None = None) -> dict[str, bytes]:
        """The origin Secret's two keys, as the gateway reads them."""
        leaf = leaf or self.originLeaf
        return {
            ORIGIN_CERT_CHAIN_KEY: leaf.certPem(),
            ORIGIN_PRIVATE_KEY_KEY: leaf.keyPem(),
        }


class _AtomicSecretVolume:
    """A Secret volume as the kubelet's atomic writer maintains one."""

    def __init__(self, directory: str) -> None:
        self.directory = directory
        self._generation = 0

    def write(self, files: dict[str, bytes], *, modes: dict[str, int] | None = None) -> None:
        """Publish `files`; `modes` sets a file's mode before the swap makes it visible."""
        self._generation += 1
        payload = os.path.join(self.directory, f"..2026_11_06_00_00_{self._generation:02d}")
        os.mkdir(payload)
        for key, content in files.items():
            with open(os.path.join(payload, key), "wb") as stream:
                stream.write(content)
        for key, mode in (modes or {}).items():
            os.chmod(os.path.join(payload, key), mode)
        dataLink = os.path.join(self.directory, "..data")
        previous = os.path.realpath(dataLink) if os.path.islink(dataLink) else None
        staging = os.path.join(self.directory, "..data_tmp")
        os.symlink(os.path.basename(payload), staging)
        os.rename(staging, dataLink)
        for key in (ORIGIN_CERT_CHAIN_KEY, ORIGIN_PRIVATE_KEY_KEY, _CLIENT_CA_BUNDLE_KEY):
            link = os.path.join(self.directory, key)
            if key in files and not os.path.lexists(link):
                os.symlink(os.path.join("..data", key), link)
            elif key not in files and os.path.lexists(link):
                os.unlink(link)
        if previous is not None:
            shutil.rmtree(previous)

    def clear(self) -> None:
        """What the Security Controller's clear leaves: the Secret with no data."""
        self.write({})


@dataclass(frozen=True)
class _RawExchange:
    """What a raw `ssl` client saw: the handshake, and whether its request was answered 200."""

    version: str | None
    sessionReused: bool
    session: ssl.SSLSession | None
    served: bool
    error: str | None


class _CapturingHandler(logging.Handler):
    def __init__(self) -> None:
        super().__init__(level=logging.DEBUG)
        self.records: list[logging.LogRecord] = []

    def emit(self, record: logging.LogRecord) -> None:
        if record.name.split(".")[0] not in _CLIENT_LOGGERS:
            self.records.append(record)


class _OriginGatewayTestCase(unittest.IsolatedAsyncioTestCase):
    pki: _Pki

    @classmethod
    def setUpClass(cls) -> None:
        cls.pki = _Pki()

    async def asyncSetUp(self) -> None:
        self.tempDir = tempfile.mkdtemp(prefix="cluster-api-origin-", dir="/tmp")
        self.internalSocket = os.path.join(self.tempDir, "internal.sock")
        self.originSocket = os.path.join(self.tempDir, "origin.sock")
        self.secretDir = os.path.join(self.tempDir, "origin-secret")
        os.mkdir(self.secretDir)
        self.volume = _AtomicSecretVolume(self.secretDir)
        self.originCaPath = os.path.join(self.tempDir, "origin-ca.crt")
        with open(self.originCaPath, "wb") as stream:
            stream.write(self.pki.originCa.certPem())
        self.logs = _CapturingHandler()
        logging.getLogger().addHandler(self.logs)
        self.release = asyncio.Event()
        self.entered = asyncio.Event()
        self.clients: list[httpx.AsyncClient] = []
        self.task: asyncio.Task | None = None
        self.shutdown = asyncio.Event()

    async def asyncTearDown(self) -> None:
        self.release.set()
        for client in self.clients:
            await client.aclose()
        self.shutdown.set()
        if self.task is not None:
            await asyncio.wait_for(self.task, timeout=30)
        logging.getLogger().removeHandler(self.logs)
        shutil.rmtree(self.tempDir, ignore_errors=True)

    async def startGateway(self) -> None:
        bindTarget, config = cluster_api_main.parseArguments(
            [
                "--bind",
                f"unix://{self.internalSocket}",
                "--cluster-id",
                str(_CLUSTER_ID),
                "--flow-server-target",
                "unix:///nonexistent/flow-server.sock",
                "--config-query-target",
                "unix:///nonexistent/config-query.sock",
                "--opnet-manager-target",
                "unix:///nonexistent/opnet-manager.sock",
                "--origin-bind",
                f"unix://{self.originSocket}",
                "--origin-secret-dir",
                self.secretDir,
                "--origin-reload-seconds",
                str(_RELOAD_SECONDS),
                "--service-identity-authority",
                "fake",
            ],
            environ={},
        )
        self.app = createApp(config)
        self.app.state.readiness_checks.clear()
        self._addRoutes(self.app)
        self.task = asyncio.create_task(
            cluster_api_main.async_runServer(self.app, bindTarget, shutdownEvent=self.shutdown)
        )
        self.internal = self.client(
            httpx.AsyncHTTPTransport(uds=self.internalSocket), "http://cluster-api.invalid"
        )
        await self.waitFor(lambda: self._async_answers(self.internal, "/livez"), "internal /livez")

    def _addRoutes(self, app: FastAPI) -> None:
        release = self.release
        entered = self.entered

        @app.get("/test/origin")
        async def async_origin(request: Request) -> JSONResponse:
            return JSONResponse({"origin": getattr(request.state, ORIGIN_STATE, False)})

        @app.get("/test/slow")
        async def async_slow() -> JSONResponse:
            entered.set()
            await release.wait()
            return JSONResponse({"released": True})

    def client(self, transport: httpx.AsyncHTTPTransport, baseUrl: str) -> httpx.AsyncClient:
        client = httpx.AsyncClient(transport=transport, base_url=baseUrl, timeout=60.0)
        self.clients.append(client)
        return client

    def clientContext(self, leaf: _Issued | None = None) -> ssl.SSLContext:
        """Verifies the origin for its hostname and presents `leaf`, if any."""
        context = ssl.create_default_context(cafile=self.originCaPath)
        if leaf is not None:
            certPath = os.path.join(self.tempDir, f"client-{leaf.serialHex()}.crt")
            keyPath = os.path.join(self.tempDir, f"client-{leaf.serialHex()}.key")
            with open(certPath, "wb") as stream:
                stream.write(leaf.certPem())
            with open(keyPath, "wb") as stream:
                stream.write(leaf.keyPem())
            context.load_cert_chain(certPath, keyPath)
        return context

    def originClient(self, leaf: _Issued | None = None) -> httpx.AsyncClient:
        """A client that verifies the origin for its hostname and presents `leaf`, if any."""
        return self.client(
            httpx.AsyncHTTPTransport(uds=self.originSocket, verify=self.clientContext(leaf)),
            f"https://{_ORIGIN_HOST}",
        )

    def rawOriginRequest(
        self, context: ssl.SSLContext, session: ssl.SSLSession | None = None
    ) -> _RawExchange:
        """One `GET /test/origin` over a fresh `ssl` connection, offering `session`.

        Blocking: run it with `asyncio.to_thread`, the gateway serves on this loop.
        """
        version, reused, saved, received = None, False, None, b""
        sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        sock.settimeout(60)
        try:
            sock.connect(self.originSocket)
            with context.wrap_socket(sock, server_hostname=_ORIGIN_HOST, session=session) as tls:
                version, reused = tls.version(), tls.session_reused
                tls.sendall(
                    f"GET /test/origin HTTP/1.1\r\nHost: {_ORIGIN_HOST}\r\n"
                    "Connection: close\r\n\r\n".encode()
                )
                while chunk := tls.recv(65536):
                    received += chunk
                saved = tls.session
            error = None
        except (ssl.SSLError, OSError) as exc:
            error = repr(exc)
        finally:
            sock.close()
        return _RawExchange(
            version=version,
            sessionReused=reused,
            session=saved,
            served=received.startswith(b"HTTP/1.1 200"),
            error=error,
        )

    async def _async_answers(self, client: httpx.AsyncClient, path: str) -> bool:
        with contextlib.suppress(httpx.TransportError):
            return (await client.get(path)).status_code == 200
        return False

    async def waitFor(self, predicate, what: str, *, timeout: float = 60.0) -> float:
        """Seconds until `predicate` (sync or async) is true; fails after `timeout`."""
        started = time.monotonic()
        while True:
            self.assertFalse(self.task is not None and self.task.done(), "cluster-api exited")
            result = predicate()
            if asyncio.iscoroutine(result):
                result = await result
            if result:
                return time.monotonic() - started
            if time.monotonic() - started > timeout:
                self.fail(f"timed out waiting for {what}")
            await asyncio.sleep(0.02)

    async def originAccepts(self, leaf: _Issued | None = None) -> bool:
        """Whether a fresh connection presenting `leaf`, if any, gets a 200 from `/readyz`."""
        client = self.originClient(leaf)
        try:
            response = await client.get("/readyz")
        except httpx.TransportError:
            return False
        if response.status_code != 200:
            return False
        sslObject = response.extensions["network_stream"].get_extra_info("ssl_object")
        self.assertEqual(sslObject.version(), "TLSv1.3")
        return True

    async def readyz(self) -> dict:
        response = await self.internal.get("/readyz")
        self.assertEqual(response.status_code, 200, response.text)
        return response.json()

    async def waitForOriginStatus(self, status: str) -> None:
        async def _async_is() -> bool:
            return (await self.readyz()).get("origin") == status

        await self.waitFor(_async_is, f"origin {status}")

    def accessRecords(self) -> list[logging.LogRecord]:
        return [r for r in self.logs.records if r.name == _ACCESS_LOGGER]

    def watcherRecords(self, level: int) -> list[logging.LogRecord]:
        return [r for r in self.logs.records if r.name == _WATCHER_LOGGER and r.levelno == level]

    def logText(self) -> str:
        parts = []
        for record in self.logs.records:
            parts.append(record.getMessage())
            parts.extend(str(value) for value in record.__dict__.values())
            if record.exc_info:
                parts.append(logging.Formatter().formatException(record.exc_info))
        return "\n".join(parts)

    @staticmethod
    def peerSerial(response: httpx.Response) -> str:
        sslObject = response.extensions["network_stream"].get_extra_info("ssl_object")
        return sslObject.getpeercert()["serialNumber"].lower().lstrip("0")


class OriginNoClientCertificateTest(_OriginGatewayTestCase):
    async def asyncSetUp(self) -> None:
        await super().asyncSetUp()
        self.volume.write(self.pki.secret())
        await self.startGateway()
        await self.waitForOriginStatus("serving")

    async def test_aClientWithNoCertificateIsServedAndMarkedAsOrigin(self) -> None:
        origin = self.originClient()
        response = await origin.get("/readyz")
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json(), {"status": "ready", "origin": "serving"})
        sslObject = response.extensions["network_stream"].get_extra_info("ssl_object")
        self.assertEqual(sslObject.version(), "TLSv1.3")
        info = await origin.get("/v1/info", headers={"ActGraph-SDK-Version": "1.0"})
        self.assertEqual(info.status_code, 200, info.text)
        self.assertEqual(info.json()["cluster_id"], str(_CLUSTER_ID))
        self.assertEqual((await origin.get("/test/origin")).json(), {"origin": True})
        self.assertEqual((await self.internal.get("/test/origin")).json(), {"origin": False})
        byRoute = {(r.route, r.listener) for r in self.accessRecords()}
        self.assertIn(("/readyz", "origin"), byRoute)
        self.assertIn(("/v1/info", "origin"), byRoute)
        self.assertIn(("/test/origin", "origin"), byRoute)
        self.assertIn(("/test/origin", "internal"), byRoute)

    async def test_aClientPresentingTheWorkersCertificateIsServedTheSame(self) -> None:
        # A certificate from a CA the origin never trusted: not requested, so
        # neither verified nor refused.
        origin = self.originClient(self.pki.worker)
        response = await origin.get("/test/origin")
        self.assertEqual(response.status_code, 200, response.text)
        self.assertEqual(response.json(), {"origin": True})
        # A raw handshake offering the certificate completes and is answered.
        exchange = await asyncio.to_thread(self.rawOriginRequest, self.clientContext(self.pki.worker))
        self.assertEqual((exchange.version, exchange.served, exchange.error), ("TLSv1.3", True, None))

    async def test_theOriginNeverServesPlainHttp(self) -> None:
        plain = self.client(httpx.AsyncHTTPTransport(uds=self.originSocket), f"http://{_ORIGIN_HOST}")
        with self.assertRaises(httpx.TransportError):
            await plain.get("/readyz")
        self.assertEqual([r for r in self.accessRecords() if r.listener == "origin"], [])


class OriginRotationTest(_OriginGatewayTestCase):
    async def asyncSetUp(self) -> None:
        await super().asyncSetUp()
        self.volume.write(self.pki.secret())
        await self.startGateway()
        await self.waitForOriginStatus("serving")

    async def waitForReloads(self, count: int) -> None:
        await self.waitFor(
            lambda: len(
                [r for r in self.watcherRecords(logging.INFO) if "reloaded" in r.getMessage()]
            )
            >= count,
            f"{count} reloads",
        )

    async def test_certificateRotationReachesNewHandshakesOnly(self) -> None:
        kept = self.originClient()
        first = await kept.get("/readyz")
        self.assertEqual(self.peerSerial(first), self.pki.originLeaf.serialHex())

        self.volume.write(self.pki.secret(leaf=self.pki.originLeafRotated))
        await self.waitForReloads(1)

        fresh = await self.originClient().get("/readyz")
        self.assertEqual(self.peerSerial(fresh), self.pki.originLeafRotated.serialHex())
        again = await kept.get("/readyz")
        self.assertEqual(again.status_code, 200)
        self.assertEqual(self.peerSerial(again), self.pki.originLeaf.serialHex())
        loaded = [
            r for r in self.watcherRecords(logging.INFO) if "reloaded" in r.getMessage()
        ]
        self.assertEqual(loaded[-1].origin_cert_serial, self.pki.originLeafRotated.serialHex())
        self.assertEqual(
            loaded[-1].origin_cert_not_after,
            self.pki.originLeafRotated.cert.not_valid_after_utc.isoformat(),
        )

    async def test_aRotatedCertificateIsWhatTheClientVerifies(self) -> None:
        # A leaf for another cluster's name: the client's hostname check
        # refuses it, so the swap is visible to a verifying client.
        self.volume.write(self.pki.secret(leaf=self.pki.wrongNameLeaf))
        await self.waitForReloads(1)
        with self.assertRaises(httpx.ConnectError) as raised:
            await self.originClient().get("/readyz")
        self.assertIn("hostname", str(raised.exception).lower())

    async def test_badMaterialAfterAGoodLoadKeepsTheLastGoodMaterial(self) -> None:
        good = self.pki.secret()
        cases = {
            "key and certificate mismatch": {
                **good,
                ORIGIN_PRIVATE_KEY_KEY: self.pki.originLeafRotated.keyPem(),
            },
            "truncated certificate PEM": {
                **good,
                ORIGIN_CERT_CHAIN_KEY: good[ORIGIN_CERT_CHAIN_KEY][:120],
            },
        }
        for index, (label, files) in enumerate(cases.items(), start=1):
            with self.subTest(material=label):
                self.volume.write(files)
                await self.waitFor(
                    lambda: len(self.watcherRecords(logging.ERROR)) >= index, f"ERROR for {label}"
                )
                self.assertIn("keeping the last good material", self.watcherRecords(logging.ERROR)[-1].getMessage())
                response = await self.originClient().get("/readyz")
                self.assertEqual(response.status_code, 200)
                self.assertEqual(self.peerSerial(response), self.pki.originLeaf.serialHex())
                self.assertEqual((await self.readyz())["origin"], "serving")

    async def test_onlyTls13IsServedAndASavedSessionNeverResumes(self) -> None:
        # TLS 1.3 only, with no session tickets: every connection takes a full
        # handshake against the current material.
        tls12 = self.clientContext()
        tls12.maximum_version = ssl.TLSVersion.TLSv1_2
        refused = await asyncio.to_thread(self.rawOriginRequest, tls12)
        logging.info(f"TLS 1.2 only: {refused}")
        self.assertFalse(refused.served, refused)

        context = self.clientContext()
        first = await asyncio.to_thread(self.rawOriginRequest, context)
        self.assertEqual((first.version, first.served), ("TLSv1.3", True), first)
        again = await asyncio.to_thread(self.rawOriginRequest, context, first.session)
        logging.info(f"offering the saved session gave {again}")
        self.assertEqual((again.version, again.sessionReused, again.served), ("TLSv1.3", False, True))

    async def test_aReadErrorIsRetriedOnTheNextPoll(self) -> None:
        if os.geteuid() == 0:
            self.skipTest("root reads a file whatever its mode")
        self.volume.write(
            self.pki.secret(leaf=self.pki.originLeafRotated), modes={ORIGIN_PRIVATE_KEY_KEY: 0}
        )
        await self.waitFor(
            lambda: [
                r
                for r in self.watcherRecords(logging.ERROR)
                if "checking the origin secret failed" in r.getMessage()
            ],
            "the read error",
        )
        # The listener is as it was: serving the last good material.
        response = await self.originClient().get("/readyz")
        self.assertEqual(response.status_code, 200)
        self.assertEqual(self.peerSerial(response), self.pki.originLeaf.serialHex())
        self.assertEqual((await self.readyz())["origin"], "serving")

        # Readable again; the Secret's signature has not changed.
        keyPath = os.path.realpath(os.path.join(self.secretDir, ORIGIN_PRIVATE_KEY_KEY))
        os.chmod(keyPath, 0o600)
        await self.waitForReloads(1)
        fresh = await self.originClient().get("/readyz")
        self.assertEqual(self.peerSerial(fresh), self.pki.originLeafRotated.serialHex())

    async def test_noLogRecordCarriesKeyMaterial(self) -> None:
        self.volume.write(self.pki.secret(leaf=self.pki.originLeafRotated))
        await self.waitForReloads(1)
        self.volume.write(
            {**self.pki.secret(), ORIGIN_PRIVATE_KEY_KEY: self.pki.originLeafRotated.keyPem()}
        )
        await self.waitFor(lambda: self.watcherRecords(logging.ERROR), "a bad reload")
        self.assertTrue(await self.originAccepts())
        text = self.logText()
        for leaf in (self.pki.originLeaf, self.pki.originLeafRotated):
            keyBody = b"".join(leaf.keyPem().splitlines()[1:-1]).decode()
            for start in range(0, len(keyBody) - 24, 24):
                self.assertNotIn(keyBody[start : start + 24], text)
        self.assertNotIn("PRIVATE KEY", text)


class OriginSecretLifecycleTest(_OriginGatewayTestCase):
    async def test_emptySecretLeavesTheOriginClosedUntilPopulatedAndClosesItAgainAfterDrain(
        self,
    ) -> None:
        # The Secret as rendered: no data.
        self.volume.clear()
        await self.startGateway()
        self.assertEqual(await self.readyz(), {"status": "ready", "origin": "no-certificate"})
        self.assertFalse(os.path.exists(self.originSocket))
        with self.assertRaises(httpx.ConnectError):
            await self.originClient().get("/readyz")
        self.assertEqual(self.watcherRecords(logging.ERROR), [])

        self.volume.write(self.pki.secret())
        await self.waitFor(lambda: self.originAccepts(), "the origin to open")
        self.assertEqual((await self.readyz())["origin"], "serving")

        # A request in flight when the Secret is cleared.
        inFlightClient = self.originClient()
        inFlight = asyncio.create_task(inFlightClient.get("/test/slow"))
        await asyncio.wait_for(self.entered.wait(), timeout=60)
        self.volume.clear()
        await self.waitForOriginStatus("no-certificate")
        # Closed to new connections while the request in flight drains.
        self.assertFalse(await self.originAccepts())
        self.assertFalse(inFlight.done())
        self.assertEqual((await self.readyz())["origin"], "no-certificate")
        self.release.set()
        response = await asyncio.wait_for(inFlight, timeout=60)
        self.assertEqual(response.json(), {"released": True})
        (slow,) = [r for r in self.accessRecords() if r.route == "/test/slow"]
        self.assertEqual((slow.status, slow.listener), (200, "origin"))

        # Reopened on the next valid material.
        self.volume.write(self.pki.secret(leaf=self.pki.originLeafRotated))
        await self.waitFor(lambda: self.originAccepts(), "the origin to reopen")
        self.assertEqual((await self.readyz())["origin"], "serving")

    async def test_zeroLengthFilesAreNoCertificateWithoutTheKubernetesLayout(self) -> None:
        for key in (ORIGIN_CERT_CHAIN_KEY, ORIGIN_PRIVATE_KEY_KEY, _CLIENT_CA_BUNDLE_KEY):
            open(os.path.join(self.secretDir, key), "wb").close()
        await self.startGateway()
        self.assertEqual((await self.readyz())["origin"], "no-certificate")
        await asyncio.sleep(_RELOAD_SECONDS * 3)
        self.assertFalse(await self.originAccepts())

        for key, content in self.pki.secret().items():
            with open(os.path.join(self.secretDir, key), "wb") as stream:
                stream.write(content)
        await self.waitFor(lambda: self.originAccepts(), "the origin to open")
        # An empty Secret is no certificate, not invalid material.
        self.assertEqual(self.watcherRecords(logging.ERROR), [])

    async def test_theCertificateAndKeyAloneOpenTheOrigin(self) -> None:
        self.volume.write(self.pki.secret())
        self.assertEqual(
            sorted(os.listdir(os.path.realpath(os.path.join(self.secretDir, "..data")))),
            sorted([ORIGIN_CERT_CHAIN_KEY, ORIGIN_PRIVATE_KEY_KEY]),
        )
        material = OriginTlsMaterial.readFrom(self.secretDir)
        self.assertIsNotNone(material)
        await self.startGateway()
        await self.waitForOriginStatus("serving")
        self.assertTrue(await self.originAccepts())
        self.assertEqual(self.watcherRecords(logging.ERROR), [])

    async def test_aClientCaBundleInTheSecretIsIgnored(self) -> None:
        # A Secret an earlier Security Controller image wrote keeps the retired
        # bundle key: present, empty or not a certificate at all, it changes
        # nothing.
        for label, bundle in (
            ("empty", b""),
            ("not a certificate", b"not a certificate\n"),
            ("a CA certificate", self.pki.clientCa.certPem()),
        ):
            with self.subTest(bundle=label):
                material = self._readWith(bundle)
                self.assertIsNotNone(material)
                material.buildServerContext()
        self.volume.write({**self.pki.secret(), _CLIENT_CA_BUNDLE_KEY: b"not a certificate\n"})
        await self.startGateway()
        await self.waitForOriginStatus("serving")
        self.assertTrue(await self.originAccepts())
        self.assertEqual(self.watcherRecords(logging.ERROR), [])

    def _readWith(self, bundle: bytes) -> OriginTlsMaterial | None:
        secretDir = tempfile.mkdtemp(dir=self.tempDir)
        for key, content in {**self.pki.secret(), _CLIENT_CA_BUNDLE_KEY: bundle}.items():
            with open(os.path.join(secretDir, key), "wb") as stream:
                stream.write(content)
        return OriginTlsMaterial.readFrom(secretDir)

    async def test_invalidMaterialAtStartIsNoCertificate(self) -> None:
        self.volume.write(
            {**self.pki.secret(), ORIGIN_PRIVATE_KEY_KEY: self.pki.originLeafRotated.keyPem()}
        )
        await self.startGateway()
        self.assertEqual((await self.readyz())["origin"], "no-certificate")
        (error,) = self.watcherRecords(logging.ERROR)
        self.assertIn("stays closed", error.getMessage())
        self.assertFalse(await self.originAccepts())

    async def test_shutdownDrainsTheOriginListenerToo(self) -> None:
        self.volume.write(self.pki.secret())
        await self.startGateway()
        await self.waitForOriginStatus("serving")
        inFlight = asyncio.create_task(self.originClient().get("/test/slow"))
        await asyncio.wait_for(self.entered.wait(), timeout=60)
        self.shutdown.set()
        await asyncio.sleep(0.3)
        self.assertFalse(self.task.done())
        self.assertFalse(await self.originAccepts())
        self.release.set()
        self.assertEqual((await asyncio.wait_for(inFlight, timeout=60)).status_code, 200)
        await asyncio.wait_for(self.task, timeout=30)


class OriginListenerClosedTest(_OriginGatewayTestCase):
    """A connection whose handshake completes after the close carries no request."""

    _CLOSED_ENVELOPE = {
        "error": {
            "code": "UNAVAILABLE",
            "message": "origin listener closed",
            "request_id": "",
            "retryable": True,
        }
    }
    _CLOSED_HEADERS = [
        (b"content-type", b"application/json; charset=utf-8"),
        (b"cache-control", b"no-store"),
        (b"connection", b"close"),
    ]

    async def test_aConnectionAcceptedAfterTheCloseIsRefused(self) -> None:
        called: list[dict] = []
        sent: list[dict] = []

        async def async_wrapped(scope: dict, receive, send) -> None:
            called.append(scope)

        async def async_receive() -> dict:
            return {"type": "http.request", "body": b"", "more_body": False}

        async def async_send(message: dict) -> None:
            sent.append(message)

        listenerApp = cluster_api_main._OriginListenerApp(async_wrapped)
        openScope = {"type": "http", "method": "GET", "path": "/readyz", "headers": []}
        await listenerApp(openScope, async_receive, async_send)
        self.assertEqual(called, [openScope])
        self.assertIs(openScope["state"][ORIGIN_STATE], True)
        self.assertEqual(sent, [])

        listenerApp.closed = True
        closedScope = {"type": "http", "method": "GET", "path": "/readyz", "headers": []}
        await listenerApp(closedScope, async_receive, async_send)
        self.assertEqual(called, [openScope], "the wrapped app was called after the close")
        self.assertEqual(len(sent), 2, sent)
        start, body = sent
        self.assertEqual(
            start,
            {"type": "http.response.start", "status": 503, "headers": self._CLOSED_HEADERS},
        )
        self.assertEqual(body["type"], "http.response.body")
        self.assertEqual(json.loads(body["body"]), self._CLOSED_ENVELOPE)

        sent.clear()
        webSocketScope = {"type": "websocket", "path": "/ws", "headers": []}
        await listenerApp(webSocketScope, async_receive, async_send)
        self.assertEqual(called, [openScope])
        self.assertEqual(sent, [{"type": "websocket.close"}])

        # Lifespan passes through even when closed.
        lifespanScope = {"type": "lifespan"}
        await listenerApp(lifespanScope, async_receive, async_send)
        self.assertEqual(called, [openScope, lifespanScope])
        self.assertNotIn("state", lifespanScope)

    async def test_aRequestOnTheListenerOnceClosedIsAnswered503AndTheServerClosesTheConnection(
        self,
    ) -> None:
        # The real listener over UDS TLS. The close flag is set while it still
        # accepts: what a connection finishing its handshake during
        # `async_close` meets, without racing the close.
        self.volume.write(self.pki.secret())
        material = OriginTlsMaterial.readFrom(self.secretDir)
        self.assertIsNotNone(material)
        app = FastAPI()
        self._addRoutes(app)
        listener = cluster_api_main._OriginListener(
            app, cluster_api_main.parseOriginBindTarget(f"unix://{self.originSocket}")
        )
        await listener.async_open(material.buildServerContext())
        try:
            context = self.clientContext()
            # Kept open: a window in which a close would show, which load
            # cannot turn into one.
            status, payload, serverClosed = await asyncio.to_thread(
                self._keepAliveRequest, context, 2.0
            )
            self.assertEqual((status, json.loads(payload)), (200, {"origin": True}))
            self.assertFalse(serverClosed, "an open listener closed a keep-alive connection")

            listener._app.closed = True
            # Closed: waited for as long as a loaded runner may take.
            status, payload, serverClosed = await asyncio.to_thread(
                self._keepAliveRequest, context, 60.0
            )
            self.assertEqual((status, json.loads(payload)), (503, self._CLOSED_ENVELOPE))
            self.assertTrue(serverClosed, "the server kept the connection open")
        finally:
            await listener.async_close()

    def _keepAliveRequest(
        self, context: ssl.SSLContext, closeWindowSeconds: float
    ) -> tuple[int, bytes, bool]:
        """`GET /test/origin` asking to keep the connection alive.

        Returns the status, the body, and whether the server closed the
        connection within `closeWindowSeconds` of answering (blocking: run it
        with `asyncio.to_thread`).
        """
        sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        sock.settimeout(60)
        try:
            sock.connect(self.originSocket)
            with context.wrap_socket(sock, server_hostname=_ORIGIN_HOST) as tls:
                tls.sendall(
                    f"GET /test/origin HTTP/1.1\r\nHost: {_ORIGIN_HOST}\r\n\r\n".encode()
                )
                received = b""
                while b"\r\n\r\n" not in received:
                    chunk = tls.recv(65536)
                    self.assertTrue(chunk, f"closed before the response head: {received!r}")
                    received += chunk
                head, _, rest = received.partition(b"\r\n\r\n")
                lines = head.decode().split("\r\n")
                status = int(lines[0].split(" ")[1])
                headers = {
                    name.strip().lower(): value.strip()
                    for name, _, value in (line.partition(":") for line in lines[1:])
                }
                serverClosed = False
                tls.settimeout(closeWindowSeconds)
                try:
                    while chunk := tls.recv(65536):
                        rest += chunk
                    serverClosed = True
                except (TimeoutError, socket.timeout):
                    serverClosed = False
                except (ssl.SSLError, OSError) as exc:
                    logging.info(f"reading after the response: {exc!r}")
                    serverClosed = True
        finally:
            sock.close()
        if headers.get("transfer-encoding") == "chunked":
            body, data = b"", rest
            while True:
                sizeLine, _, data = data.partition(b"\r\n")
                size = int(sizeLine, 16)
                if size == 0:
                    break
                body, data = body + data[:size], data[size + 2 :]
        elif "content-length" in headers:
            body = rest[: int(headers["content-length"])]
        else:
            # Delimited by the server's close.
            body = rest
        logging.info(f"origin answered {status} {headers}; server closed: {serverClosed}")
        return status, body, serverClosed


if __name__ == "__main__":
    unittest.main()
