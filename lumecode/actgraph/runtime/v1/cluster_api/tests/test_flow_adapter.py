"""The Flow adapter's error table, and every job route with no Flow Server up.

`MapFlowErrorTest` drives `mapFlowError` with the exception classes
`FlowServerClient` really raises. The other cases run the real gateway under
uvicorn on a UDS whose Flow Server target is a socket nothing listens on, so:

- a route that reaches Flow Server answers `503 UNAVAILABLE`, retryable, and
  `/readyz` reports not ready;
- a request the gateway must refuse on its own (no capability token, a bad body, a job
  ID that is not a UUID) is answered 4xx -- and could not have reached Flow
  Server, which would have made it a 503;
- `/v1/jobs/{id}:cancel` is routed to cancel and never to get.

`FlowAdapterCloseTest` drives the adapter's real `FlowServerClient` against a
real grpclib server on a UDS that implements the six lifecycle RPCs, holding
each call until the test lets it answer, and records whether its handler was
cancelled: a stream the client resets cancels it, as it would Flow Server's.
`GatewayShutdownTest` puts the same server behind a real gateway and stops the
gateway with a `SubmitJob` still held, so the app's lifespan is what closes
the adapter. `CallerDeadlineTest` puts it behind a real gateway to show that
a lifecycle route's Flow Server call has `X-Lumesof-Timeout-Ms` for its
deadline, at most 90 s, and without it the request ceiling.

A real Flow Server behind the same routes is `jobs_integration_test`.
"""

from __future__ import annotations

import asyncio
import base64
import logging
import os
import socket
import tempfile
import unittest
import uuid

from grpclib.const import Cardinality, Handler
from grpclib.server import Server, Stream
import httpx
from starlette.requests import Request

from lumecode.actgraph.runtime.v1.cluster_api.app import createApp
from lumecode.actgraph.runtime.v1.cluster_api.errors import ApiError
from lumecode.actgraph.runtime.v1.cluster_api.flow_adapter import (
    FlowAdapter,
    mapFlowError,
)
from lumecode.actgraph.runtime.v1.cluster_api.jobs_routes import async_requireCapabilityToken
from lumecode.actgraph.runtime.v1.cluster_api.tests.cluster_api_test_harness import (
    ClusterApiServer,
    buildConfig,
)
from lumecode.actgraph.runtime.v1.flow_server import flow_server_pb2
from lumecode.actgraph.runtime.v1.flow_server.flow_server_client import (
    FlowServerClient,
    FlowServerClientConfigError,
    FlowServerClientRpcError,
    FlowServerClientTransportError,
)

_ACCESS_LOGGER = "lumecode.actgraph.runtime.v1.cluster_api.request_context"
_CLIENT_LOGGERS = ("httpx", "httpcore")
_TOKEN = "capability-token-secret-xyz"
#: Spelled out, not imported from `jobs_routes`: the test pins the wire name.
_CAPABILITY_HEADER = "X-Lumesof-Capability-Token"
_DAG_BYTES = b"dag-bytes-secret-xyz"


def setUpModule() -> None:
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s"
    )


def _requestWithHeaders(headers: list[tuple[bytes, bytes]]) -> Request:
    """A `POST /v1/jobs` request whose ASGI scope carries exactly `headers`."""
    return Request({"type": "http", "method": "POST", "path": "/v1/jobs", "headers": headers})


def _rpcError(status: str, message: str = "flow says no") -> FlowServerClientRpcError:
    return FlowServerClientRpcError(rpcName="SubmitJob", status=status, message=message)


class MapFlowErrorTest(unittest.TestCase):
    def assertMapped(
        self, error: BaseException, *, status: int, code: str, retryable: bool, message: str
    ) -> ApiError:
        mapped = mapFlowError(error)
        self.assertIsInstance(mapped, ApiError)
        self.assertEqual(
            (mapped.http_status, mapped.code, mapped.retryable, mapped.message),
            (status, code, retryable, message),
        )
        return mapped

    def test_invalidArgumentIs400WithFlowsMessage(self) -> None:
        self.assertMapped(
            _rpcError("Status.INVALID_ARGUMENT", "owner must be provided."),
            status=400,
            code="INVALID_ARGUMENT",
            retryable=False,
            message="owner must be provided.",
        )

    def test_unauthenticatedIs401WithFlowsMessage(self) -> None:
        self.assertMapped(
            _rpcError("Status.UNAUTHENTICATED"),
            status=401,
            code="UNAUTHENTICATED",
            retryable=False,
            message="flow says no",
        )

    def test_permissionDeniedIs403WithFlowsMessage(self) -> None:
        self.assertMapped(
            _rpcError("Status.PERMISSION_DENIED", "capability token was minted for a different submission"),
            status=403,
            code="PERMISSION_DENIED",
            retryable=False,
            message="capability token was minted for a different submission",
        )

    def test_notFoundIs404WithFlowsMessage(self) -> None:
        self.assertMapped(
            _rpcError("Status.NOT_FOUND", "job not found"),
            status=404,
            code="NOT_FOUND",
            retryable=False,
            message="job not found",
        )

    def test_conflictsAreOne409Precondition(self) -> None:
        for status in ("Status.FAILED_PRECONDITION", "Status.ALREADY_EXISTS", "Status.ABORTED"):
            with self.subTest(status=status):
                self.assertMapped(
                    _rpcError(status, "app id in use"),
                    status=409,
                    code="FAILED_PRECONDITION",
                    retryable=False,
                    message="app id in use",
                )

    def test_flowServersRetryRefusalsAre409Retryable(self) -> None:
        # Flow Server's convention: a FAILED_PRECONDITION ending "; retry" is
        # transient (flow_server.py's SubmitJob admission and app-id checks).
        for message in (
            f"a job is being admitted under capability token {uuid.uuid4()} "
            "and is not persisted yet; retry",
            "app id 'nightly' had a job that is not finished; retry",
            "could not look up the job already using app id 'nightly'; retry",
        ):
            with self.subTest(message=message):
                self.assertMapped(
                    _rpcError("Status.FAILED_PRECONDITION", message),
                    status=409,
                    code="FAILED_PRECONDITION",
                    retryable=True,
                    message=message,
                )

    def test_otherPreconditionRefusalsStayFinal(self) -> None:
        for status, message in (
            ("Status.FAILED_PRECONDITION", "job is not startable"),
            # "retry" alone, not the convention's suffix.
            ("Status.FAILED_PRECONDITION", "do not retry"),
            # The suffix on another status keeps that status's answer.
            ("Status.ALREADY_EXISTS", "app id in use; retry"),
        ):
            with self.subTest(status=status, message=message):
                self.assertMapped(
                    _rpcError(status, message),
                    status=409,
                    code="FAILED_PRECONDITION",
                    retryable=False,
                    message=message,
                )

    def test_resourceExhaustedIs429Retryable(self) -> None:
        self.assertMapped(
            _rpcError("Status.RESOURCE_EXHAUSTED", "too many jobs"),
            status=429,
            code="RESOURCE_EXHAUSTED",
            retryable=True,
            message="too many jobs",
        )

    def test_unavailableIs503RetryableWithAFixedMessage(self) -> None:
        self.assertMapped(
            _rpcError("Status.UNAVAILABLE", "security controller at unix:///secret.sock down"),
            status=503,
            code="UNAVAILABLE",
            retryable=True,
            message="flow server unavailable",
        )

    def test_transportErrorIs503RetryableAndNamesNoTarget(self) -> None:
        mapped = self.assertMapped(
            FlowServerClientTransportError(
                rpcName="List",
                target="unix:///var/run/secret-flow.sock",
                message="[Errno 111] Connection refused",
            ),
            status=503,
            code="UNAVAILABLE",
            retryable=True,
            message="flow server unavailable",
        )
        self.assertNotIn("secret-flow", mapped.message)

    def test_deadlineExceededIs504Retryable(self) -> None:
        self.assertMapped(
            _rpcError("Status.DEADLINE_EXCEEDED", "deadline"),
            status=504,
            code="DEADLINE_EXCEEDED",
            retryable=True,
            message="flow server deadline exceeded",
        )

    def test_anyOtherStatusIs500Internal(self) -> None:
        for status in ("Status.INTERNAL", "Status.UNKNOWN", "Status.UNIMPLEMENTED", "Status.DATA_LOSS"):
            with self.subTest(status=status):
                self.assertMapped(
                    _rpcError(status, "traceback with secrets"),
                    status=500,
                    code="INTERNAL",
                    retryable=False,
                    message="internal error",
                )

    def test_configErrorIs500InternalAndNamesNoTarget(self) -> None:
        self.assertMapped(
            FlowServerClientConfigError(target="bogus://secret-target", reason="bad scheme"),
            status=500,
            code="INTERNAL",
            retryable=False,
            message="internal error",
        )

    def test_aRefusalWithNoMessageGetsTheStatusPhrase(self) -> None:
        # `FlowServerClient` renders a GRPCError without a message as "None".
        self.assertMapped(
            _rpcError("Status.NOT_FOUND", "None"),
            status=404,
            code="NOT_FOUND",
            retryable=False,
            message="not found",
        )


class _CapturingHandler(logging.Handler):
    def __init__(self) -> None:
        super().__init__(level=logging.DEBUG)
        self.records: list[logging.LogRecord] = []

    def emit(self, record: logging.LogRecord) -> None:
        if record.name.split(".")[0] not in _CLIENT_LOGGERS:
            self.records.append(record)


class _NoFlowServerTestCase(unittest.IsolatedAsyncioTestCase):
    """The gateway, with its Flow Server target a socket that refuses connections."""

    async def asyncSetUp(self) -> None:
        self._tempDir = tempfile.TemporaryDirectory(prefix="dead-flow-", dir="/tmp")
        self.addCleanup(self._tempDir.cleanup)
        # Bound but never listening: a connect is refused, the way a Flow
        # Server whose process is gone leaves its socket.
        self.deadSocketPath = os.path.join(self._tempDir.name, "flow-server.sock")
        self._deadSocket = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self._deadSocket.bind(self.deadSocketPath)
        self.addCleanup(self._deadSocket.close)
        config = buildConfig(flowServerTarget=f"unix://{self.deadSocketPath}")
        self.server = ClusterApiServer(config, createApp(config))
        self.http: httpx.AsyncClient = await self.server.async_start()
        self.logs = _CapturingHandler()
        # Uvicorn's loggers propagate to the root (`log_config=None`).
        self._loggers = [logging.getLogger()]
        for logger in self._loggers:
            logger.addHandler(self.logs)

    async def asyncTearDown(self) -> None:
        for logger in self._loggers:
            logger.removeHandler(self.logs)
        await self.server.async_stop()

    def assertEnvelope(
        self, response: httpx.Response, *, status: int, code: str, retryable: bool
    ) -> dict:
        self.assertEqual(response.status_code, status, response.text)
        error = response.json()["error"]
        self.assertEqual(error["code"], code)
        self.assertIs(error["retryable"], retryable)
        self.assertEqual(error["request_id"], response.headers["X-Request-Id"])
        return error

    def accessRecord(self) -> logging.LogRecord:
        (record,) = [r for r in self.logs.records if r.name == _ACCESS_LOGGER]
        return record

    def assertNothingSecretLogged(self) -> None:
        secrets = (
            _TOKEN,
            self.deadSocketPath,
            base64.b64encode(_DAG_BYTES).decode("ascii"),
            _DAG_BYTES.decode("ascii"),
        )
        for record in self.logs.records:
            rendered = f"{record.getMessage()} {record.__dict__}"
            for secret in secrets:
                self.assertNotIn(secret, rendered, record.name)

    def submitBody(self, **overrides) -> dict:
        body = {
            "owner": "user:alice",
            "app_id": "adapter-app",
            "serialized_dag_base64": base64.b64encode(_DAG_BYTES).decode("ascii"),
        }
        body.update(overrides)
        return body

    async def async_submit(self, body: dict, *, token: str | None = _TOKEN) -> httpx.Response:
        headers = {} if token is None else {_CAPABILITY_HEADER: token}
        return await self.http.post("/v1/jobs", json=body, headers=headers)


class FlowServerDownTest(_NoFlowServerTestCase):
    async def test_listIsUnavailableAndRetryable(self) -> None:
        response = await self.http.get("/v1/jobs")
        error = self.assertEnvelope(response, status=503, code="UNAVAILABLE", retryable=True)
        self.assertEqual(error["message"], "flow server unavailable")
        self.assertNotIn(self.deadSocketPath, response.text)
        self.assertEqual(self.accessRecord().error_code, "UNAVAILABLE")
        self.assertNothingSecretLogged()

    async def test_getStartCancelAndDeleteAreUnavailableAndCarryTheJobId(self) -> None:
        jobId = str(uuid.uuid4())
        for method, path, route in (
            ("GET", f"/v1/jobs/{jobId}", "/v1/jobs/{job_id}"),
            ("POST", f"/v1/jobs/{jobId}:start", "/v1/jobs/{job_id}:start"),
            ("POST", f"/v1/jobs/{jobId}:cancel", "/v1/jobs/{job_id}:cancel"),
            ("POST", f"/v1/jobs/{jobId}:delete", "/v1/jobs/{job_id}:delete"),
        ):
            with self.subTest(route=route):
                self.logs.records.clear()
                response = await self.http.request(method, path)
                self.assertEnvelope(response, status=503, code="UNAVAILABLE", retryable=True)
                access = self.accessRecord()
                self.assertEqual(access.route, route)
                self.assertEqual(access.job_id, jobId)
        self.assertNothingSecretLogged()

    async def test_submitIsUnavailableAndLogsNoTokenOrDag(self) -> None:
        response = await self.async_submit(self.submitBody())
        self.assertEnvelope(response, status=503, code="UNAVAILABLE", retryable=True)
        self.assertNothingSecretLogged()

    async def test_readyzIsUnavailable(self) -> None:
        response = await self.http.get("/readyz")
        self.assertEnvelope(response, status=503, code="UNAVAILABLE", retryable=True)
        self.assertNothingSecretLogged()


class GatewayRefusalTest(_NoFlowServerTestCase):
    """Refused by the gateway itself: a call to Flow Server would have been a 503."""

    async def test_submitWithoutACapabilityTokenIsUnauthenticated(self) -> None:
        cases = {"absent": None, "empty": ""}
        for name, value in cases.items():
            with self.subTest(case=name):
                headers = {} if value is None else {_CAPABILITY_HEADER: value}
                response = await self.http.post("/v1/jobs", json=self.submitBody(), headers=headers)
                error = self.assertEnvelope(
                    response, status=401, code="UNAUTHENTICATED", retryable=False
                )
                self.assertIn(_CAPABILITY_HEADER, error["message"])
        self.assertNothingSecretLogged()

    async def test_aWhitespaceOnlyCapabilityTokenIsUnauthenticated(self) -> None:
        # Called directly: the HTTP parser strips header values, so no wire
        # request can carry " \t " as far as `.strip()`. The wire path for a
        # value with nothing in it is the "empty" case above.
        with self.assertRaises(ApiError) as caught:
            await async_requireCapabilityToken(
                _requestWithHeaders([(_CAPABILITY_HEADER.lower().encode("ascii"), b" \t ")])
            )
        self.assertEqual(caught.exception.code, "UNAUTHENTICATED")
        self.assertEqual(caught.exception.http_status, 401)
        self.assertFalse(caught.exception.retryable)
        self.assertIn(_CAPABILITY_HEADER, caught.exception.message)

    async def test_theCapabilityHeaderNameIsCaseInsensitive(self) -> None:
        # An ASGI server hands header names over lowercased; the route looks
        # the header up by its mixed-case wire name, so the match must not
        # depend on case.
        token = await async_requireCapabilityToken(
            _requestWithHeaders([(_CAPABILITY_HEADER.lower().encode("ascii"), b"tok")])
        )
        self.assertEqual(token, "tok")

    async def test_aTokenOnlyInAuthorizationIsRefused(self) -> None:
        # `Authorization` is the customer's (design §10.1); the gateway never
        # reads a capability token from it, in any form.
        for name, value in {"bearer": f"Bearer {_TOKEN}", "bare": _TOKEN}.items():
            with self.subTest(case=name):
                response = await self.http.post(
                    "/v1/jobs", json=self.submitBody(), headers={"Authorization": value}
                )
                error = self.assertEnvelope(
                    response, status=401, code="UNAUTHENTICATED", retryable=False
                )
                self.assertIn(_CAPABILITY_HEADER, error["message"])
        self.assertNothingSecretLogged()

    async def test_aMalformedSubmissionIsInvalidArgument(self) -> None:
        withoutOwner = self.submitBody()
        del withoutOwner["owner"]
        withoutDag = self.submitBody()
        del withoutDag["serialized_dag_base64"]
        cases = {
            "bad base64": self.submitBody(serialized_dag_base64="not base64!"),
            # Decodes to b"" if characters outside the alphabet are skipped.
            "non-alphabet base64": self.submitBody(serialized_dag_base64="@@@@"),
            "unknown field": self.submitBody(cluster_id=str(uuid.uuid4())),
            "missing owner": withoutOwner,
            "missing dag": withoutDag,
            "override not an object": self.submitBody(operator_init_args_overrides={"op": "x"}),
            "override not OperatorInitArgs": self.submitBody(
                operator_init_args_overrides={"op": {"nonsense": {}}}
            ),
            "bad startup policy": self.submitBody(startup_policy={"max_launch_attempts": "many"}),
        }
        for name, body in cases.items():
            with self.subTest(case=name):
                response = await self.async_submit(body)
                error = self.assertEnvelope(
                    response, status=400, code="INVALID_ARGUMENT", retryable=False
                )
                self.assertNotIn(_TOKEN, error["message"])
        self.assertNothingSecretLogged()

    async def test_aJobIdThatIsNotAUuidIsInvalidArgument(self) -> None:
        for method, path in (
            ("GET", "/v1/jobs/not-a-uuid"),
            ("POST", "/v1/jobs/not-a-uuid:start"),
            ("POST", "/v1/jobs/not-a-uuid:cancel"),
            ("POST", "/v1/jobs/not-a-uuid:delete"),
        ):
            with self.subTest(method=method):
                self.logs.records.clear()
                response = await self.http.request(method, path)
                error = self.assertEnvelope(
                    response, status=400, code="INVALID_ARGUMENT", retryable=False
                )
                self.assertEqual(error["message"], "job_id must be a UUID")
                self.assertFalse(hasattr(self.accessRecord(), "job_id"))

    async def test_theCancelSuffixRoutesToCancelNeverToGet(self) -> None:
        jobId = str(uuid.uuid4())
        # A GET of the cancel path matches no GET route: `{job_id}` stops at
        # `:`, so it is not the get route with `<id>:cancel` as its ID.
        response = await self.http.get(f"/v1/jobs/{jobId}:cancel")
        self.assertEnvelope(response, status=405, code="METHOD_NOT_ALLOWED", retryable=False)
        self.assertEqual(response.headers["allow"], "POST")
        self.assertEqual(self.accessRecord().route, "/v1/jobs/{job_id}:cancel")
        # And an unknown action is not a job ID either.
        self.logs.records.clear()
        response = await self.http.post(f"/v1/jobs/{jobId}:restart")
        self.assertEnvelope(response, status=404, code="NOT_FOUND", retryable=False)

    async def test_aCancelBodyWithAnUnknownFieldIsInvalidArgument(self) -> None:
        response = await self.http.post(
            f"/v1/jobs/{uuid.uuid4()}:cancel", json={"reason": "x", "delete": True}
        )
        self.assertEnvelope(response, status=400, code="INVALID_ARGUMENT", retryable=False)

    async def test_aMalformedStartBodyIsInvalidArgument(self) -> None:
        # Refused by the gateway: StartJob would have been a 503 here.
        cases = {
            "negative hold": {"debug_hold_seconds": -1},
            "hold as a string": {"debug_hold_seconds": "30"},
            "hold as a boolean": {"debug_hold_seconds": True},
            "fractional hold": {"debug_hold_seconds": 1.5},
            "unknown field": {"debug_hold_seconds": 30, "hold": "1h"},
            "enable_debug not a boolean": {"enable_debug": "yes"},
        }
        for name, body in cases.items():
            with self.subTest(case=name):
                response = await self.http.post(f"/v1/jobs/{uuid.uuid4()}:start", json=body)
                self.assertEnvelope(response, status=400, code="INVALID_ARGUMENT", retryable=False)

    async def test_aMalformedTimeoutHeaderIsInvalidArgumentOnEveryLifecycleRoute(self) -> None:
        jobId = str(uuid.uuid4())
        routes = (
            ("POST", "/v1/jobs", self.submitBody()),
            ("GET", "/v1/jobs", None),
            ("GET", f"/v1/jobs/{jobId}", None),
            ("POST", f"/v1/jobs/{jobId}:start", None),
            ("POST", f"/v1/jobs/{jobId}:cancel", None),
            ("POST", f"/v1/jobs/{jobId}:delete", None),
        )
        # Past 12 digits: refused before `int` or the division can overflow.
        tooLong = ("1" * 13, "9" * 400, "9" * 5000)
        # Past the 90 s request ceiling (design §9).
        pastTheCeiling = ("90001", "600000")
        for value in (
            "0", "-5", "1.5", "soon", "", "+5", "5_000", "\u0665", *tooLong, *pastTheCeiling
        ):
            for method, path, body in routes:
                with self.subTest(value=value, method=method, path=path):
                    response = await self.http.request(
                        method,
                        path,
                        json=body,
                        headers={
                            _CAPABILITY_HEADER: _TOKEN,
                            "X-Lumesof-Timeout-Ms": value.encode("utf-8"),
                        },
                    )
                    error = self.assertEnvelope(
                        response, status=400, code="INVALID_ARGUMENT", retryable=False
                    )
                    self.assertIn("X-Lumesof-Timeout-Ms", error["message"])


_FLOW_SERVICE = "/lumecode.lumeflow.runtime.v1.FlowServer"


class _HeldFlowServer:
    """A grpclib servicer of the six lifecycle RPCs, each answering once `release` is set.

    `entered`, `answered` and `cancelled` are per RPC name; a stream the
    client resets cancels the handler, as it would Flow Server's.
    """

    _RPCS = {
        "SubmitJob": (flow_server_pb2.SubmitJobRequest, flow_server_pb2.SubmitJobResponse),
        "StartJob": (flow_server_pb2.StartJobRequest, flow_server_pb2.StartJobResponse),
        "List": (flow_server_pb2.ListRequest, flow_server_pb2.ListResponse),
        "GetJobStatus": (
            flow_server_pb2.GetJobStatusRequest,
            flow_server_pb2.GetJobStatusResponse,
        ),
        "CancelJob": (flow_server_pb2.CancelJobRequest, flow_server_pb2.CancelJobResponse),
        "DeleteJob": (flow_server_pb2.DeleteJobRequest, flow_server_pb2.DeleteJobResponse),
    }

    def __init__(self) -> None:
        self.jobId = str(uuid.uuid4())
        self.release = asyncio.Event()
        self.entered = {name: asyncio.Event() for name in self._RPCS}
        self.answered = {name: asyncio.Event() for name in self._RPCS}
        self.cancelled = {name: asyncio.Event() for name in self._RPCS}
        self.requests: dict[str, list] = {name: [] for name in self._RPCS}

    def _response(self, name: str, request):
        _, responseType = self._RPCS[name]
        if name == "List":
            return responseType(jobs=[flow_server_pb2.ActiveJob(job_id=self.jobId)])
        if name == "GetJobStatus":
            return responseType(job_id=request.job_id, status=flow_server_pb2.JOB_STATUS_CREATED)
        if name == "SubmitJob":
            return responseType(job_id=self.jobId)
        return responseType(job_id=request.job_id)

    def _handler(self, name: str):
        async def async_handle(stream: Stream) -> None:
            request = await stream.recv_message()
            self.requests[name].append(request)
            self.entered[name].set()
            try:
                await self.release.wait()
            except asyncio.CancelledError:
                self.cancelled[name].set()
                raise
            await stream.send_message(self._response(name, request))
            self.answered[name].set()

        return async_handle

    def __mapping__(self) -> dict[str, Handler]:
        return {
            f"{_FLOW_SERVICE}/{name}": Handler(
                self._handler(name), Cardinality.UNARY_UNARY, requestType, responseType
            )
            for name, (requestType, responseType) in self._RPCS.items()
        }


class _HeldFlowServerTestCase(unittest.IsolatedAsyncioTestCase):
    """A real grpclib lifecycle server on a UDS that holds each call."""

    async def asyncSetUp(self) -> None:
        tempDir = tempfile.TemporaryDirectory(prefix="held-flow-", dir="/tmp")
        self.addCleanup(tempDir.cleanup)
        self.flowSocketPath = os.path.join(tempDir.name, "flow-server.sock")
        self.flow = _HeldFlowServer()
        self.server = Server([self.flow])
        await self.server.start(path=self.flowSocketPath)
        self.addAsyncCleanup(self._async_stopServer)

    async def _async_stopServer(self) -> None:
        self.flow.release.set()
        self.server.close()
        await self.server.wait_closed()


class FlowAdapterCloseTest(_HeldFlowServerTestCase):
    """A `SubmitJob` the caller's deadline gave up on, at the adapter's close."""

    async def asyncSetUp(self) -> None:
        await super().asyncSetUp()
        self.adapter = FlowAdapter(
            client=FlowServerClient(target=f"unix://{self.flowSocketPath}"),
            clusterId=uuid.uuid4(),
        )

    async def _async_submitPastTheDeadline(self) -> None:
        with self.assertRaises(ApiError) as caught:
            await self.adapter.async_submitJob(
                flow_server_pb2.SubmitJobRequest(
                    app_id="adapter-app", owner="user:alice", serialized_dag=_DAG_BYTES
                ),
                # The held server is the gate; the deadline only has to outlast reaching it.
                timeoutSeconds=20.0,
            )
        self.assertEqual(
            (caught.exception.http_status, caught.exception.code, caught.exception.retryable),
            (504, "DEADLINE_EXCEEDED", True),
        )
        self.assertIn("may still complete", caught.exception.message)
        self.assertTrue(self.flow.entered["SubmitJob"].is_set())

    async def test_aSubmitPastTheDeadlineIsNotCancelled(self) -> None:
        await self._async_submitPastTheDeadline()
        # The request has had its 504; the RPC it sent is still running.
        await asyncio.sleep(0.3)
        self.assertFalse(self.flow.cancelled["SubmitJob"].is_set())
        self.flow.release.set()
        await asyncio.wait_for(self.flow.answered["SubmitJob"].wait(), timeout=60)
        self.assertFalse(self.flow.cancelled["SubmitJob"].is_set())

    async def test_startSetsTheDebugHoldOnlyWhenGiven(self) -> None:
        self.flow.release.set()
        jobId = uuid.uuid4()
        for debugHoldSeconds, enableDebug in ((None, False), (30, False), (0, False), (None, True)):
            await self.adapter.async_startJob(
                jobId,
                debugHoldSeconds=debugHoldSeconds,
                enableDebug=enableDebug,
                timeoutSeconds=None,
            )
        sent = [
            (
                request.job_id,
                request.debug_hold_seconds if request.HasField("debug_hold_seconds") else None,
                request.enable_debug,
            )
            for request in self.flow.requests["StartJob"]
        ]
        self.assertEqual(
            sent,
            [
                (str(jobId), None, False),
                (str(jobId), 30, False),
                (str(jobId), 0, False),
                (str(jobId), None, True),
            ],
        )

    async def test_closeWaitsForACallInFlight(self) -> None:
        await self._async_submitPastTheDeadline()
        closing = asyncio.create_task(self.adapter.async_close(graceSeconds=30))
        await asyncio.sleep(0.3)
        self.assertFalse(closing.done())
        self.flow.release.set()
        await asyncio.wait_for(closing, timeout=60)
        self.assertTrue(self.flow.answered["SubmitJob"].is_set())
        self.assertFalse(self.flow.cancelled["SubmitJob"].is_set())

    async def test_closeCancelsACallStillInFlightAfterTheGrace(self) -> None:
        await self._async_submitPastTheDeadline()
        started = asyncio.get_running_loop().time()
        await self.adapter.async_close(graceSeconds=0.3)
        self.assertGreaterEqual(asyncio.get_running_loop().time() - started, 0.3)
        await asyncio.wait_for(self.flow.cancelled["SubmitJob"].wait(), timeout=60)
        self.assertFalse(self.flow.answered["SubmitJob"].is_set())

    async def test_closeWithNothingInFlightReturnsAtOnce(self) -> None:
        # A close that waited out its grace would outlast the guard.
        await asyncio.wait_for(self.adapter.async_close(graceSeconds=600), timeout=60)


def _submitBody() -> dict:
    return {
        "owner": "user:alice",
        "app_id": "adapter-app",
        "serialized_dag_base64": base64.b64encode(_DAG_BYTES).decode("ascii"),
    }


class GatewayShutdownTest(_HeldFlowServerTestCase):
    """The gateway's lifespan closes its Flow adapter when uvicorn stops.

    A real gateway (uvicorn and `createApp`, through the harness) whose Flow
    Server is the held server answers `POST /v1/jobs` 504 at the caller's
    deadline while the call is still held, and is then stopped the way the
    harness always stops it. Without the lifespan, uvicorn returns at once
    and the held call is left for `asyncio.run` to cancel.
    """

    async def _async_startGateway(self, *, flowCloseGraceSeconds: float) -> ClusterApiServer:
        config = buildConfig(flowServerTarget=f"unix://{self.flowSocketPath}")
        gateway = ClusterApiServer(
            config, createApp(config, flowCloseGraceSeconds=flowCloseGraceSeconds)
        )
        self.addAsyncCleanup(gateway.async_stop)
        http = await gateway.async_start()
        response = await http.post(
            "/v1/jobs",
            json=_submitBody(),
            # The held server is the gate; the deadline only has to outlast reaching it.
            headers={_CAPABILITY_HEADER: _TOKEN, "X-Lumesof-Timeout-Ms": "20000"},
            timeout=90.0,
        )
        self.assertEqual(response.status_code, 504, response.text)
        self.assertEqual(response.json()["error"]["code"], "DEADLINE_EXCEEDED")
        self.assertTrue(self.flow.entered["SubmitJob"].is_set())
        self.assertFalse(self.flow.answered["SubmitJob"].is_set())
        return gateway

    async def test_stopWaitsForASubmitStillInFlight(self) -> None:
        gateway = await self._async_startGateway(flowCloseGraceSeconds=30)
        stopping = asyncio.create_task(gateway.async_stop())
        await asyncio.sleep(0.5)
        self.assertFalse(stopping.done(), "the gateway stopped with a SubmitJob in flight")
        self.assertFalse(self.flow.cancelled["SubmitJob"].is_set())
        self.flow.release.set()
        await asyncio.wait_for(stopping, timeout=60)
        self.assertTrue(self.flow.answered["SubmitJob"].is_set())
        self.assertFalse(self.flow.cancelled["SubmitJob"].is_set())

    async def test_stopCancelsASubmitStillInFlightAfterTheGrace(self) -> None:
        gateway = await self._async_startGateway(flowCloseGraceSeconds=0.3)
        await asyncio.wait_for(gateway.async_stop(), timeout=60)
        # Cancelled by the lifespan's close, before the server is torn down.
        await asyncio.wait_for(self.flow.cancelled["SubmitJob"].wait(), timeout=60)
        self.assertFalse(self.flow.answered["SubmitJob"].is_set())


#: The request ceiling `CallerDeadlineTest` gives a gateway in place of 90 s.
#: The held server is the gate, so it only has to outlast reaching it.
_SHORT_CEILING_SECONDS = 20.0


class CallerDeadlineTest(_HeldFlowServerTestCase):
    """`X-Lumesof-Timeout-Ms` is a lifecycle route's only deadline (design §9).

    The held server never answers until released, so a route that answers
    before that answered at a deadline: the header's, or one the gateway
    imposed of its own.
    """

    async def asyncSetUp(self) -> None:
        await super().asyncSetUp()
        config = buildConfig(flowServerTarget=f"unix://{self.flowSocketPath}")
        # Short, so tear-down does not wait 30 s on calls the tests leave held.
        self.gateway = ClusterApiServer(config, createApp(config, flowCloseGraceSeconds=0.5))
        self.addAsyncCleanup(self.gateway.async_stop)
        self.http = await self.gateway.async_start()
        self.jobId = str(uuid.uuid4())

    def _routes(self) -> list[tuple[str, str, str, dict | None, bool]]:
        """(RPC, method, path, body, mutating) for every lifecycle route."""
        return [
            ("SubmitJob", "POST", "/v1/jobs", _submitBody(), True),
            ("List", "GET", "/v1/jobs", None, False),
            ("GetJobStatus", "GET", f"/v1/jobs/{self.jobId}", None, False),
            ("StartJob", "POST", f"/v1/jobs/{self.jobId}:start", None, True),
            ("CancelJob", "POST", f"/v1/jobs/{self.jobId}:cancel", None, True),
            ("DeleteJob", "POST", f"/v1/jobs/{self.jobId}:delete", None, True),
        ]

    async def _async_request(
        self, method: str, path: str, body: dict | None, *, timeoutMs: str | None
    ) -> httpx.Response:
        headers = {_CAPABILITY_HEADER: _TOKEN}
        if timeoutMs is not None:
            headers["X-Lumesof-Timeout-Ms"] = timeoutMs
        # No client-side timeout: the gateway's answer, whenever it comes, is the subject.
        return await self.http.request(method, path, json=body, headers=headers, timeout=None)

    async def test_theHeaderDeadlineEndsEachLifecycleRoute(self) -> None:
        # Every route at once, each held by the server: the deadline only has
        # to outlast reaching it, and nothing but the deadline answers.
        responses = await asyncio.gather(
            *(
                self._async_request(method, path, body, timeoutMs="20000")
                for _rpc, method, path, body, _mutating in self._routes()
            )
        )
        for (rpc, method, path, body, mutating), response in zip(self._routes(), responses):
            with self.subTest(rpc=rpc):
                self.assertEqual(response.status_code, 504, response.text)
                error = response.json()["error"]
                self.assertEqual((error["code"], error["retryable"]), ("DEADLINE_EXCEEDED", True))
                self.assertTrue(self.flow.entered[rpc].is_set())
                if mutating:
                    # Sent, and left to run: the caller cannot know its outcome.
                    self.assertIn("may still complete", error["message"])
                else:
                    self.assertEqual(error["message"], "flow server deadline exceeded")
        # A read the deadline ended is cancelled; a mutation sent is not.
        for rpc, *_rest, mutating in self._routes():
            if not mutating:
                await asyncio.wait_for(self.flow.cancelled[rpc].wait(), timeout=60)
        for rpc, *_rest, mutating in self._routes():
            if mutating:
                self.assertFalse(self.flow.cancelled[rpc].is_set(), rpc)

    async def test_withoutTheHeaderTheCeilingEndsEachLifecycleRoute(self) -> None:
        # A gateway whose ceiling is shorter than 90 s, so the test does not
        # wait it out. Every route at once with no header, each held by the
        # server: the ceiling ends each exactly as an expiring header does.
        config = buildConfig(flowServerTarget=f"unix://{self.flowSocketPath}")
        ceilinged = ClusterApiServer(
            config,
            createApp(
                config, flowCloseGraceSeconds=0.5, requestHoldSeconds=_SHORT_CEILING_SECONDS
            ),
        )
        self.addAsyncCleanup(ceilinged.async_stop)
        http = await ceilinged.async_start()
        responses = await asyncio.gather(
            *(
                http.request(
                    method,
                    path,
                    json=body,
                    headers={_CAPABILITY_HEADER: _TOKEN},
                    timeout=None,
                )
                for _rpc, method, path, body, _mutating in self._routes()
            )
        )
        for (rpc, _method, _path, _body, mutating), response in zip(self._routes(), responses):
            with self.subTest(rpc=rpc):
                self.assertEqual(response.status_code, 504, response.text)
                error = response.json()["error"]
                self.assertEqual((error["code"], error["retryable"]), ("DEADLINE_EXCEEDED", True))
                self.assertTrue(self.flow.entered[rpc].is_set())
                if mutating:
                    self.assertIn("may still complete", error["message"])
                else:
                    self.assertEqual(error["message"], "flow server deadline exceeded")

    async def test_aDeadlineLongerThanTheCallIsNotReached(self) -> None:
        self.flow.release.set()
        for rpc, method, path, body, _ in self._routes():
            with self.subTest(rpc=rpc):
                # Released: real calls, well inside a deadline a loaded runner
                # cannot reach; 90 000, the ceiling itself, is accepted.
                for timeoutMs in ("60000", "90000"):
                    response = await self._async_request(method, path, body, timeoutMs=timeoutMs)
                    self.assertEqual(response.status_code, 200, response.text)


if __name__ == "__main__":
    unittest.main()
