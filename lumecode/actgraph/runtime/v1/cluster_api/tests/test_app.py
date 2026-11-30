"""The gateway served by real uvicorn over UDS (design §8, §9, §9.1, §15).

Each test adds whatever test-only routes it needs to the real app before the
server starts: `/v1/test/...` routes that raise `ApiError`, crash, validate a
JSON body, or swallow a request full of secrets. Everything else -- the
middleware, the handlers, the SDK check, uvicorn -- is the binary's own.
Spans are recorded by the real OpenTelemetry SDK with an in-memory exporter.
"""

from __future__ import annotations

import asyncio
import logging
import socket
import time
import unittest
import uuid

from fastapi import Request
from fastapi.responses import JSONResponse
import httpx
from opentelemetry import trace
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from pydantic import BaseModel

from lumecode.actgraph.runtime.v1.cluster_api.app import createApp, registerReadinessCheck
from lumecode.actgraph.runtime.v1.cluster_api.errors import ApiError
from lumecode.actgraph.runtime.v1.cluster_api.request_context import (
    ACCESS_LOG_FIELDS,
    UNMATCHED_ROUTE,
    CLIENT_DISCONNECTED,
    CLIENT_DISCONNECTED_STATUS,
)
from lumecode.actgraph.runtime.v1.cluster_api.tests.cluster_api_test_harness import (
    ClusterApiServer,
    buildConfig,
)

_SPANS = InMemorySpanExporter()
_ACCESS_LOGGER = "lumecode.actgraph.runtime.v1.cluster_api.request_context"
_STANDARD_RECORD_KEYS = set(logging.LogRecord(None, 0, "", 0, "", (), None).__dict__) | {
    "message",
    "asctime",
}
_SDK = "ActGraph-SDK-Version"


def setUpModule() -> None:
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s"
    )
    provider = TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(_SPANS))
    trace.set_tracer_provider(provider)


#: The test's own HTTP client logs every URL it requests, query string
#: included; it runs in this process but is the caller, not the gateway, which
#: never imports either library.
_CLIENT_LOGGERS = ("httpx", "httpcore")


class _CapturingHandler(logging.Handler):
    """Every record the gateway's process emits, minus the test client's own."""

    def __init__(self) -> None:
        super().__init__(level=logging.DEBUG)
        self.records: list[logging.LogRecord] = []

    def emit(self, record: logging.LogRecord) -> None:
        if record.name.split(".")[0] not in _CLIENT_LOGGERS:
            self.records.append(record)


class _Body(BaseModel):
    count: int


def _structuredAttrs(record: logging.LogRecord) -> dict:
    return {
        key: value
        for key, value in record.__dict__.items()
        if key not in _STANDARD_RECORD_KEYS and not key.startswith("_")
    }


class _GatewayTestCase(unittest.IsolatedAsyncioTestCase):
    """One gateway per test, with the class's configuration and the routes `addRoutes` adds."""

    minSdkVersion = "0"
    # A hang guard, not a behaviour under test: a healthy check answers at once,
    # and a loaded runner must not turn it into a 503.
    readinessCheckTimeoutSeconds = 30.0
    maxRequestBodyBytes = 4 * 1024 * 1024

    def addRoutes(self, app) -> None:
        pass

    async def asyncSetUp(self) -> None:
        self.clusterId = uuid.uuid4()
        config = buildConfig(
            clusterId=self.clusterId,
            minSdkVersion=self.minSdkVersion,
            readinessCheckTimeoutSeconds=self.readinessCheckTimeoutSeconds,
            maxRequestBodyBytes=self.maxRequestBodyBytes,
        )
        app = createApp(config)
        # These tests are about the readiness mechanism, not the Flow Server
        # check `createApp` registers; the configuration names no Flow Server
        # that answers. That check is covered in `flow_adapter_test` (down)
        # and `jobs_integration_test` (up).
        app.state.readiness_checks.clear()
        self.addRoutes(app)
        self.server = ClusterApiServer(config, app)
        self.http: httpx.AsyncClient = await self.server.async_start()
        self.logs = _CapturingHandler()
        # Uvicorn's loggers propagate to the root too (`log_config=None`).
        logging.getLogger().addHandler(self.logs)
        _SPANS.clear()

    async def asyncTearDown(self) -> None:
        logging.getLogger().removeHandler(self.logs)
        await self.server.async_stop()

    def assertEnvelope(
        self, response: httpx.Response, *, status: int, code: str, retryable: bool
    ) -> dict:
        self.assertEqual(response.status_code, status, response.text)
        body = response.json()
        self.assertEqual(set(body), {"error"})
        error = body["error"]
        self.assertEqual(set(error), {"code", "message", "request_id", "retryable"})
        self.assertEqual(error["code"], code)
        self.assertIs(error["retryable"], retryable)
        self.assertTrue(error["message"])
        self.assertTrue(error["request_id"])
        self.assertEqual(error["request_id"], response.headers["X-Request-Id"])
        uuid.UUID(error["request_id"])
        return error

    def accessRecords(self) -> list[logging.LogRecord]:
        return [r for r in self.logs.records if r.name == _ACCESS_LOGGER and r.levelno == logging.INFO]


class HealthTest(_GatewayTestCase):
    async def test_livezAnswersOk(self) -> None:
        response = await self.http.get("/livez")
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json(), {"status": "ok"})
        uuid.UUID(response.headers["X-Request-Id"])

    async def test_readyzIsReadyWithNoChecks(self) -> None:
        response = await self.http.get("/readyz")
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json(), {"status": "ready"})

    async def test_readyzIsReadyWhenEveryCheckPasses(self) -> None:
        async def async_passing() -> bool:
            return True

        registerReadinessCheck(self.server.app, async_passing)
        response = await self.http.get("/readyz")
        self.assertEqual(response.status_code, 200)

    async def test_readyzIsUnavailableWhenACheckFails(self) -> None:
        async def async_passing() -> bool:
            return True

        async def async_failing() -> bool:
            return False

        registerReadinessCheck(self.server.app, async_passing)
        registerReadinessCheck(self.server.app, async_failing)
        response = await self.http.get("/readyz")
        error = self.assertEnvelope(response, status=503, code="UNAVAILABLE", retryable=True)
        self.assertNotIn("failing", error["message"])
        # Liveness is unaffected.
        self.assertEqual((await self.http.get("/livez")).status_code, 200)

    async def test_readyzIsUnavailableWhenACheckRaises(self) -> None:
        async def async_raising() -> bool:
            raise ConnectionError("flow server down")

        registerReadinessCheck(self.server.app, async_raising)
        response = await self.http.get("/readyz")
        error = self.assertEnvelope(response, status=503, code="UNAVAILABLE", retryable=True)
        self.assertNotIn("flow server", error["message"])


class ReadinessDeadlineTest(_GatewayTestCase):
    # The check below never answers, so the bound is what ends the request,
    # however loaded the runner; the client waits well past it.
    readinessCheckTimeoutSeconds = 20.0

    async def test_readyzIsUnavailableWhenACheckOutlivesTheTimeout(self) -> None:
        async def async_hanging() -> bool:
            await asyncio.Event().wait()
            return True

        registerReadinessCheck(self.server.app, async_hanging)
        response = await self.http.get("/readyz", timeout=90.0)
        self.assertEnvelope(response, status=503, code="UNAVAILABLE", retryable=True)


class InfoTest(_GatewayTestCase):
    minSdkVersion = "1.0"

    async def test_infoReturnsTheConfiguredClusterAndMinimumSdkVersion(self) -> None:
        response = await self.http.get("/v1/info")
        self.assertEqual(response.status_code, 200)
        self.assertEqual(
            response.json(),
            {
                "api_version": "v1",
                "cluster_id": str(self.clusterId),
                "min_sdk_version": "1.0",
            },
        )
        uuid.UUID(response.headers["X-Request-Id"])

    async def test_noDocsRouteOrTrailingSlashAnswers(self) -> None:
        for path in ("/docs", "/openapi.json", "/redoc", "/v1/info/"):
            with self.subTest(path=path):
                self.assertEnvelope(
                    await self.http.get(path), status=404, code="NOT_FOUND", retryable=False
                )


class ErrorEnvelopeTest(_GatewayTestCase):
    def addRoutes(self, app) -> None:
        @app.get("/v1/test/precondition")
        async def async_precondition() -> None:
            raise ApiError(
                code="FAILED_PRECONDITION",
                message="job is not a running asynchronous job",
                http_status=409,
                retryable=False,
            )

        @app.get("/v1/test/unavailable")
        async def async_unavailable() -> None:
            raise ApiError(
                code="UNAVAILABLE", message="flow server unavailable", http_status=503, retryable=True
            )

        @app.get("/v1/test/crash")
        async def async_crash() -> None:
            raise RuntimeError("boom")

        @app.post("/v1/test/validate")
        async def async_validate(body: _Body) -> dict:
            return {"count": body.count}

    async def test_unknownPathIsNotFound(self) -> None:
        self.assertEnvelope(
            await self.http.get("/v1/nothing-here"), status=404, code="NOT_FOUND", retryable=False
        )

    async def test_wrongMethodIsMethodNotAllowed(self) -> None:
        response = await self.http.post("/v1/info")
        self.assertEnvelope(response, status=405, code="METHOD_NOT_ALLOWED", retryable=False)
        self.assertEqual(response.headers["Allow"], "GET")

    async def test_validationFailureIsInvalidArgumentWithoutTheBody(self) -> None:
        response = await self.http.post("/v1/test/validate", json={"count": "not-a-count-xyz"})
        error = self.assertEnvelope(response, status=400, code="INVALID_ARGUMENT", retryable=False)
        self.assertIn("count", error["message"])
        self.assertNotIn("not-a-count-xyz", response.text)
        # The route itself works.
        ok = await self.http.post("/v1/test/validate", json={"count": 3})
        self.assertEqual(ok.json(), {"count": 3})

    async def test_apiErrorKeepsItsCodeStatusAndRetryable(self) -> None:
        error = self.assertEnvelope(
            await self.http.get("/v1/test/precondition"),
            status=409,
            code="FAILED_PRECONDITION",
            retryable=False,
        )
        self.assertEqual(error["message"], "job is not a running asynchronous job")
        self.assertEnvelope(
            await self.http.get("/v1/test/unavailable"),
            status=503,
            code="UNAVAILABLE",
            retryable=True,
        )

    async def test_unhandledExceptionIsInternalAndLogged(self) -> None:
        response = await self.http.get("/v1/test/crash")
        error = self.assertEnvelope(response, status=500, code="INTERNAL", retryable=False)
        self.assertEqual(error["message"], "internal error")
        self.assertNotIn("boom", response.text)
        errors = [r for r in self.logs.records if r.levelno == logging.ERROR]
        self.assertEqual(len(errors), 1, [r.getMessage() for r in errors])
        self.assertIsNotNone(errors[0].exc_info)
        self.assertEqual(_structuredAttrs(errors[0]), {"request_id": error["request_id"]})
        (access,) = self.accessRecords()
        self.assertEqual(access.status, 500)
        self.assertEqual(access.error_code, "INTERNAL")
        self.assertEqual(access.route, "/v1/test/crash")

    async def test_requestIdIsFreshPerRequestAndNeverTheCallers(self) -> None:
        first = await self.http.get("/livez", headers={"X-Request-Id": "caller-chosen-id"})
        second = await self.http.get("/livez", headers={"X-Request-Id": "caller-chosen-id"})
        ids = {first.headers["X-Request-Id"], second.headers["X-Request-Id"]}
        self.assertEqual(len(ids), 2)
        self.assertNotIn("caller-chosen-id", ids)
        for record in self.logs.records:
            self.assertNotIn("caller-chosen-id", repr(record.__dict__))


class SdkVersionTest(_GatewayTestCase):
    minSdkVersion = "1.0"

    async def test_absentVersionIsServed(self) -> None:
        self.assertEqual((await self.http.get("/v1/info")).status_code, 200)

    async def test_supportedVersionIsServed(self) -> None:
        for sent in ("1.2.3", "1.0", "2.0.0rc1"):
            with self.subTest(sent=sent):
                response = await self.http.get("/v1/info", headers={_SDK: sent})
                self.assertEqual(response.status_code, 200, response.text)

    async def test_versionBelowTheMinimumIsRefused(self) -> None:
        response = await self.http.get("/v1/info", headers={_SDK: "0.9"})
        error = self.assertEnvelope(
            response, status=400, code="UNSUPPORTED_SDK_VERSION", retryable=False
        )
        self.assertIn("1.0", error["message"])
        (access,) = self.accessRecords()
        self.assertEqual(access.error_code, "UNSUPPORTED_SDK_VERSION")
        self.assertEqual(access.route, "/v1/info")

    async def test_unparseableVersionIsRefused(self) -> None:
        response = await self.http.get("/v1/info", headers={_SDK: "not-a-version"})
        error = self.assertEnvelope(
            response, status=400, code="UNSUPPORTED_SDK_VERSION", retryable=False
        )
        self.assertIn("1.0", error["message"])

    async def test_healthRoutesIgnoreTheVersion(self) -> None:
        for path in ("/livez", "/readyz"):
            for sent in ("0.9", "not-a-version"):
                with self.subTest(path=path, sent=sent):
                    response = await self.http.get(path, headers={_SDK: sent})
                    self.assertEqual(response.status_code, 200, response.text)


class RedactionTest(_GatewayTestCase):
    _SECRETS = (
        "secret-token-xyz",
        "secret-capability-xyz",
        "secret-cookie-xyz",
        "secret-query-xyz",
        "secret-body-xyz",
    )

    def addRoutes(self, app) -> None:
        @app.post("/v1/test/sink/{item}")
        async def async_sink(item: str, request: Request) -> JSONResponse:
            await request.body()
            return JSONResponse(status_code=200, content={})

        @app.post("/v1/test/validate")
        async def async_validate(body: _Body) -> dict:
            return {"count": body.count}

    async def _async_sendSecrets(self, path: str, body: dict) -> httpx.Response:
        return await self.http.post(
            f"{path}?token=secret-query-xyz",
            headers={
                "Authorization": "Bearer secret-token-xyz",
                "X-Lumesof-Capability-Token": "secret-capability-xyz",
            },
            cookies={"session": "secret-cookie-xyz"},
            json=body,
        )

    def assertNoSecretLogged(self) -> None:
        self.assertTrue(self.logs.records)
        for record in self.logs.records:
            rendered = [record.getMessage(), repr(record.__dict__)]
            for secret in self._SECRETS:
                for text in rendered:
                    self.assertNotIn(secret, text, f"{record.name}: {text}")

    def assertNoSecretInSpans(self) -> None:
        spans = _SPANS.get_finished_spans()
        self.assertTrue(spans)
        for span in spans:
            self.assertEqual(
                set(span.attributes),
                {"request_id", "cluster_id", "http.method", "http.route", "http.status_code"},
            )
            rendered = f"{span.name} {dict(span.attributes)}"
            for secret in self._SECRETS:
                self.assertNotIn(secret, rendered)

    async def test_secretsInARequestNeverReachTheLogs(self) -> None:
        response = await self._async_sendSecrets(
            "/v1/test/sink/secret-body-xyz", {"note": "secret-body-xyz"}
        )
        self.assertEqual(response.status_code, 200, response.text)
        self.assertNoSecretLogged()
        self.assertNoSecretInSpans()
        (access,) = self.accessRecords()
        self.assertEqual(
            _structuredAttrs(access),
            {
                "request_id": response.headers["X-Request-Id"],
                "cluster_id": str(self.clusterId),
                "method": "POST",
                "route": "/v1/test/sink/{item}",
                "status": 200,
                "duration_ms": access.duration_ms,
                "listener": "internal",
            },
        )
        self.assertIsInstance(access.duration_ms, float)
        self.assertEqual(access.getMessage(), "POST /v1/test/sink/{item} 200")
        (span,) = _SPANS.get_finished_spans()
        self.assertEqual(span.name, "/v1/test/sink/{item}")
        self.assertEqual(span.attributes["http.status_code"], 200)
        self.assertEqual(span.attributes["request_id"], response.headers["X-Request-Id"])
        self.assertEqual(span.attributes["cluster_id"], str(self.clusterId))

    async def test_secretsInARejectedRequestNeverReachTheLogsOrTheAnswer(self) -> None:
        response = await self._async_sendSecrets("/v1/test/validate", {"count": "secret-body-xyz"})
        error = self.assertEnvelope(response, status=400, code="INVALID_ARGUMENT", retryable=False)
        for secret in self._SECRETS:
            self.assertNotIn(secret, response.text)
        self.assertNoSecretLogged()
        self.assertNoSecretInSpans()
        (access,) = self.accessRecords()
        # No job route served it, so no `job_id` or `trace_id`.
        self.assertEqual(set(_structuredAttrs(access)), set(ACCESS_LOG_FIELDS) - {"job_id", "trace_id"})
        self.assertEqual(access.error_code, "INVALID_ARGUMENT")
        self.assertEqual(access.request_id, error["request_id"])
        self.assertEqual(access.cluster_id, str(self.clusterId))

    async def test_unmatchedPathIsLoggedAsUnmatched(self) -> None:
        response = await self.http.get("/v1/secret-query-xyz?token=secret-query-xyz")
        self.assertEnvelope(response, status=404, code="NOT_FOUND", retryable=False)
        (access,) = self.accessRecords()
        self.assertEqual(access.route, "<unmatched>")
        self.assertNoSecretLogged()
        (span,) = _SPANS.get_finished_spans()
        self.assertEqual(span.name, "<unmatched>")


class _RequestSeen:
    """A pure ASGI wrapper, transparent to the request and its body: sets
    `seen` once a request has reached the app."""

    def __init__(self, app, seen: asyncio.Event) -> None:
        self.app = app
        self.seen = seen

    async def __call__(self, scope, receive, send) -> None:
        if scope["type"] == "http":
            self.seen.set()
        await self.app(scope, receive, send)


class ClientDisconnectTest(_GatewayTestCase):
    def addRoutes(self, app) -> None:
        self.requestSeen = asyncio.Event()
        app.add_middleware(_RequestSeen, seen=self.requestSeen)

        @app.post("/v1/test/drain")
        async def async_drain(request: Request) -> JSONResponse:
            await request.body()
            return JSONResponse(status_code=200, content={})

        # FastAPI reads a typed body itself and turns the disconnect into a 400.
        @app.post("/v1/test/typed")
        async def async_typed(body: _Body) -> dict:
            return {"count": body.count}

    async def _async_sendHalfABodyAndHangUp(self, path: str, contentType: str) -> None:
        reader, writer = await asyncio.open_unix_connection(self.server.socketPath)
        writer.write(
            f"POST {path} HTTP/1.1\r\n"
            "Host: cluster-api.invalid\r\n"
            f"Content-Type: {contentType}\r\n"
            "Content-Length: 4096\r\n"
            "\r\n".encode()
            + b'{"count": 1, "padding": "only-part-of-it'
        )
        await writer.drain()
        # The peer goes away once the request has reached the app, mid-body.
        await asyncio.wait_for(self.requestSeen.wait(), timeout=60)
        writer.transport.get_extra_info("socket").shutdown(socket.SHUT_RDWR)
        writer.close()
        await writer.wait_closed()

    def _accessRecordsWithStatus(self) -> list[logging.LogRecord]:
        # The `client disconnected` line comes from the same logger.
        return [r for r in self.accessRecords() if hasattr(r, "status")]

    async def test_aClientThatHangsUpMidBodyIsNotAnError(self) -> None:
        await self._async_sendHalfABodyAndHangUp("/v1/test/drain", "application/octet-stream")
        await self._async_assertRecordedAsDisconnect("/v1/test/drain")

    async def test_aClientThatHangsUpMidTypedBodyIsNotAnError(self) -> None:
        await self._async_sendHalfABodyAndHangUp("/v1/test/typed", "application/json")
        await self._async_assertRecordedAsDisconnect("/v1/test/typed")

    async def _async_assertRecordedAsDisconnect(self, route: str) -> None:
        deadline = time.monotonic() + 60.0
        while not self._accessRecordsWithStatus() and time.monotonic() < deadline:
            await asyncio.sleep(0.02)
        (access,) = self._accessRecordsWithStatus()
        self.assertEqual(access.status, CLIENT_DISCONNECTED_STATUS)
        self.assertEqual(access.status, 499)
        self.assertEqual(access.error_code, CLIENT_DISCONNECTED)
        self.assertEqual(access.route, route)
        self.assertEqual(set(_structuredAttrs(access)), set(ACCESS_LOG_FIELDS) - {"job_id", "trace_id"})
        # Stopped, uvicorn has logged everything it would after the app returns.
        await self.server.async_stop()
        # What a mishandled hang-up looks like: a traceback, or an ERROR from any logger
        # (uvicorn's "Exception in ASGI application", asyncio's "Task was destroyed but it
        # is pending!"). Not WARNING: asyncio's debug slow-callback note measures load.
        crashes = [r for r in self.logs.records if r.exc_info or r.levelno >= logging.ERROR]
        self.assertEqual(crashes, [], [f"{r.name}: {r.getMessage()}" for r in crashes])
        (note,) = [r for r in self.logs.records if r.getMessage() == "client disconnected"]
        self.assertEqual(note.levelno, logging.INFO)
        self.assertFalse(note.exc_info)
        self.assertEqual(_structuredAttrs(note), {"request_id": access.request_id})


async def _async_chunks(total: int, *, chunkBytes: int = 256):
    """`total` bytes of a JSON body, sent chunked: no `Content-Length`."""
    body = b'{"count": 1, "padding": "' + b"p" * (total - 27) + b'"}'
    assert len(body) == total
    for start in range(0, total, chunkBytes):
        yield body[start : start + chunkBytes]


class RequestBodyCapTest(_GatewayTestCase):
    """`max_request_body_bytes` on routes that read their own body and typed ones."""

    maxRequestBodyBytes = 1024

    def addRoutes(self, app) -> None:
        self.ran: list[str] = []

        @app.post("/v1/test/drain")
        async def async_drain(request: Request) -> JSONResponse:
            body = await request.body()
            self.ran.append("drain")
            return JSONResponse(status_code=200, content={"bytes": len(body)})

        @app.post("/v1/test/typed")
        async def async_typed(body: _Body) -> dict:
            self.ran.append("typed")
            return {"count": body.count}

    def _assertRefused(self, response: httpx.Response, *, route: str) -> None:
        error = self.assertEnvelope(response, status=413, code="PAYLOAD_TOO_LARGE", retryable=False)
        self.assertEqual(error["message"], "the request body exceeds 1024 bytes")
        # The server closes the connection instead of reading the refused body.
        self.assertEqual(response.headers.get("connection"), "close")
        access = [r for r in self.accessRecords() if hasattr(r, "status")][-1]
        self.assertEqual(
            (access.status, access.error_code, access.route), (413, "PAYLOAD_TOO_LARGE", route)
        )
        self.assertEqual(self.ran, [])

    async def test_aDeclaredLengthOverTheCapIsRefusedBeforeAnyRouteRuns(self) -> None:
        padding = "p" * 2000
        for path in ("/v1/test/drain", "/v1/test/typed"):
            with self.subTest(path=path):
                response = await self.http.post(path, json={"count": 1, "padding": padding})
                self.assertGreater(int(response.request.headers["content-length"]), 1024)
                # Refused before routing: no route has matched yet.
                self._assertRefused(response, route=UNMATCHED_ROUTE)

    async def test_aChunkedBodyOverTheCapIsRefusedOnceItPassesTheCap(self) -> None:
        for path in ("/v1/test/drain", "/v1/test/typed"):
            with self.subTest(path=path):
                response = await self.http.post(
                    path,
                    content=_async_chunks(4096),
                    headers={"Content-Type": "application/json"},
                )
                self.assertNotIn("content-length", response.request.headers)
                self._assertRefused(response, route=path)

    async def test_aBodyJustUnderTheCapIsServed(self) -> None:
        declared = await self.http.post(
            "/v1/test/drain",
            content=b"x" * 1024,
            headers={"Content-Type": "application/octet-stream"},
        )
        self.assertEqual(declared.status_code, 200, declared.text)
        self.assertEqual(declared.json(), {"bytes": 1024})
        self.assertNotIn("connection", declared.headers)
        chunked = await self.http.post(
            "/v1/test/typed",
            content=_async_chunks(1024),
            headers={"Content-Type": "application/json"},
        )
        self.assertEqual(chunked.status_code, 200, chunked.text)
        self.assertEqual(self.ran, ["drain", "typed"])


if __name__ == "__main__":
    unittest.main()
