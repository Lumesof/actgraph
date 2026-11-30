"""The reusable cluster capability on the protected routes, `/v1/podhealth` and CORS.

Design §9 and §10.2, end to end through the binary's own serving path
(`cluster_api_main.async_runServer` under uvicorn on a UDS, the harness's):

- `lumesof` mode builds its own `HttpxCtsApiClient` from the configured
  `unix:///` CTS base URL, its own `CapabilityKeyCache` and
  `CachedClusterCapabilityVerifier`, and fetches `GET /v1/jwks` from the
  Security Controller's test JWKS server (`CapabilityJwksServer`, rendering
  with the CTS frontend's own renderer). Tokens are minted by
  `mintClusterCapabilityToken` (and `mintJobCapabilityToken` for a launch
  token) under real Ed25519 keys. Nothing on the verification path is stubbed.
- The lifecycle routes reach a real grpclib server on a UDS implementing Flow
  Server's lifecycle RPCs, through the gateway's real `FlowAdapter` and
  `FlowServerClient`, and record what reached it: a refused request never
  does. (A real Flow Server behind the routes is `jobs_integration_test`.)
- `GET /v1/podhealth` reads pods from a stand-in for the Kubernetes API server
  (external to the gateway) on a UDS, through the real `KubernetesPodReader`
  over httpx, which checks the bearer token and the namespace path. The CA
  rotation case serves the stand-in over TLS on its UDS, under a certificate
  from a real (test) cluster CA, and swaps the reader's `ca.crt` underneath it.
- `fake` mode drives the same routes with no header.
- CORS is Starlette's real `CORSMiddleware`, asserted on the wire.
"""

from __future__ import annotations

import asyncio
import datetime
import logging
import os
import ssl
import tempfile
import time
import unittest
import uuid

from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from cryptography.x509.oid import ExtendedKeyUsageOID, NameOID
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse
from grpclib.const import Cardinality, Handler
from grpclib.server import Server, Stream
import httpx
import uvicorn

from lumecode.iam.common.testing.token_env_fixture import TEST_CTS_ISSUER
from lumecode.iam.job_capability_tokens.contract import (
    CLUSTER_READ,
    JOBS_CANCEL,
    JOBS_READ,
    jobSubmissionHashHex,
)
from lumecode.iam.job_capability_tokens.minter import (
    mintClusterCapabilityToken,
    mintJobCapabilityToken,
)
from lumecode.actgraph.runtime.v1.cluster_api.app import createApp
from lumecode.actgraph.runtime.v1.cluster_api.pod_health import (
    KUBERNETES_TIMEOUT_SECONDS,
    KubernetesPodReader,
    PodHealthUnavailable,
    PodReaderHolder,
    async_readPodHealth,
)
from lumecode.actgraph.runtime.v1.cluster_api.errors import ApiError
from lumecode.actgraph.runtime.v1.cluster_api.tests.cluster_api_test_harness import (
    ClusterApiServer,
    buildConfig,
)
from lumecode.actgraph.runtime.v1.flow_server import flow_server_pb2
from lumecode.actgraph.security_controller.tests.capability_jwks_server import (
    CapabilityJwksServer,
)

#: Spelled out, not imported: the tests pin the wire names.
_CAPABILITY_HEADER = "X-Lumesof-Capability-Token"
_CONTROL_NAMESPACE = "lumeflow-control"
_SERVICE_ACCOUNT_TOKEN = "service-account-token-for-the-gateway"
_WEBSITE_ORIGIN = "https://app.lumesof-staging.dev"
_FLOW_SERVICE = "/lumecode.lumeflow.runtime.v1.FlowServer"
#: Generous: a loaded runner, never a tight deadline on real work.
_WAIT_SECONDS = 60.0
_LOG = logging.getLogger(__name__)
_USER_ID = uuid.UUID("e7b43f3e-bb4d-4c9f-8965-72af781334ad")
_ORGANIZATION_ID = uuid.UUID("8ac4df1e-6977-40b8-8ff0-cc9e8f413b53")

_PODS = {
    "kind": "PodList",
    "apiVersion": "v1",
    "items": [
        {
            "metadata": {"name": "flow-server-7c9f-abcde", "labels": {"app": "flow-server"}},
            "status": {
                "phase": "Running",
                "conditions": [{"type": "Ready", "status": "True"}],
                "containerStatuses": [{"name": "flow-server", "restartCount": 2}],
            },
        },
        {
            "metadata": {"name": "cluster-api-0", "labels": {"app": "cluster-api"}},
            "status": {
                "phase": "Running",
                "conditions": [
                    {"type": "PodScheduled", "status": "True"},
                    {"type": "Ready", "status": "True"},
                ],
                "containerStatuses": [{"name": "cluster-api", "restartCount": 0}],
            },
        },
        {
            "metadata": {"name": "flow-server-7c9f-zzzzz", "labels": {"app": "flow-server"}},
            "status": {
                "phase": "Pending",
                "conditions": [{"type": "Ready", "status": "False"}],
                "containerStatuses": [
                    {"name": "flow-server", "restartCount": 1},
                    {"name": "sidecar", "restartCount": 3},
                ],
            },
        },
    ],
}
_EXPECTED_SERVICES = [
    {
        "app": "cluster-api",
        "pods": [{"name": "cluster-api-0", "phase": "Running", "ready": True, "restart_count": 0}],
    },
    {
        "app": "flow-server",
        "pods": [
            {"name": "flow-server-7c9f-abcde", "phase": "Running", "ready": True, "restart_count": 2},
            {"name": "flow-server-7c9f-zzzzz", "phase": "Pending", "ready": False, "restart_count": 4},
        ],
    },
]


def setUpModule() -> None:
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s"
    )


class _RecordingFlowServer:
    """Flow Server's lifecycle RPCs on grpclib, answering at once and recording each call."""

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
        self.calls: list[str] = []

    def _response(self, name: str, request):
        _, responseType = self._RPCS[name]
        if name == "List":
            # A whole row, as Flow Server lists one, so an SDK client can read it.
            return responseType(
                jobs=[
                    flow_server_pb2.ActiveJob(
                        job_id=self.jobId,
                        status=flow_server_pb2.JOB_STATUS_CREATED,
                        owner="user:someone",
                        app_id="orders",
                        job_type="ASYNCHRONOUS",
                    )
                ]
            )
        if name == "GetJobStatus":
            return responseType(job_id=request.job_id, status=flow_server_pb2.JOB_STATUS_CREATED)
        if name == "SubmitJob":
            return responseType(job_id=self.jobId)
        return responseType(job_id=request.job_id)

    def _handler(self, name: str):
        async def async_handle(stream: Stream) -> None:
            request = await stream.recv_message()
            self.calls.append(name)
            await stream.send_message(self._response(name, request))

        return async_handle

    def __mapping__(self) -> dict[str, Handler]:
        return {
            f"{_FLOW_SERVICE}/{name}": Handler(
                self._handler(name), Cardinality.UNARY_UNARY, requestType, responseType
            )
            for name, (requestType, responseType) in self._RPCS.items()
        }


class _KubernetesApiStandIn:
    """`GET /api/v1/namespaces/{ns}/pods` on a UDS, as the API server answers it.

    It answers 401 to any bearer token but the gateway's ServiceAccount token
    and 403 for any namespace but the control namespace, as the Role would;
    while `failing` it answers 500.
    """

    def __init__(
        self, socketPath: str, *, certFile: str | None = None, keyFile: str | None = None
    ) -> None:
        """With `certFile` and `keyFile` it serves TLS on the socket, as the
        API server does."""
        self.socketPath = socketPath
        self.failing = False
        self.requests: list[tuple[str, str]] = []
        #: When set, each request is recorded, flags `arrived`, and waits for
        #: `hold` before it is answered: a request in flight a test can see.
        self.hold: asyncio.Event | None = None
        self.arrived = asyncio.Event()
        app = FastAPI()

        @app.get("/api/v1/namespaces/{namespace}/pods")
        async def async_listPods(namespace: str, request: Request) -> JSONResponse:
            authorization = request.headers.get("authorization", "")
            self.requests.append((namespace, authorization))
            if self.hold is not None:
                self.arrived.set()
                await self.hold.wait()
            if authorization != f"Bearer {_SERVICE_ACCOUNT_TOKEN}":
                return JSONResponse({"kind": "Status", "code": 401}, status_code=401)
            if namespace != _CONTROL_NAMESPACE:
                return JSONResponse({"kind": "Status", "code": 403}, status_code=403)
            if self.failing:
                return JSONResponse({"kind": "Status", "code": 500}, status_code=500)
            return JSONResponse(_PODS)

        self._server = uvicorn.Server(
            uvicorn.Config(
                app=app,
                uds=socketPath,
                log_level="info",
                access_log=False,
                log_config=None,
                ssl_certfile=certFile,
                ssl_keyfile=keyFile,
            )
        )
        self._task: asyncio.Task | None = None

    async def async_start(self) -> None:
        self._task = asyncio.create_task(self._server.serve())
        deadline = asyncio.get_running_loop().time() + _WAIT_SECONDS
        while not self._server.started:
            if self._task.done():
                self._task.result()
            if asyncio.get_running_loop().time() > deadline:
                raise TimeoutError("the Kubernetes API stand-in never started")
            await asyncio.sleep(0.02)

    async def async_stop(self) -> None:
        self._server.should_exit = True
        if self._task is not None:
            await asyncio.wait_for(self._task, timeout=_WAIT_SECONDS)


class _GatewayTestCase(unittest.IsolatedAsyncioTestCase):
    """A gateway in `authority` mode over a recording Flow Server, a JWKS server
    and a Kubernetes API stand-in, each on its own UDS."""

    authority = "lumesof"
    allowedOrigins: tuple[str, ...] = ()
    jwksAvailable = True

    async def asyncSetUp(self) -> None:
        tempDir = tempfile.TemporaryDirectory(prefix="cluster-api-cap-", dir="/tmp")
        self.addCleanup(tempDir.cleanup)
        self.clusterId = uuid.uuid4()
        self.signingKey = Ed25519PrivateKey.generate()

        self.jwks = CapabilityJwksServer(socket_dir=tempDir.name)
        self.jwks.setKeys([self.signingKey.public_key()])
        self.jwks.unavailable = not self.jwksAvailable
        await self.jwks.async_start()
        self.addAsyncCleanup(self.jwks.async_stop)

        self.flow = _RecordingFlowServer()
        flowSocket = os.path.join(tempDir.name, "flow-server.sock")
        self.flowServer = Server([self.flow])
        await self.flowServer.start(path=flowSocket)
        self.addAsyncCleanup(self._async_stopFlowServer)

        self.kubernetes = _KubernetesApiStandIn(os.path.join(tempDir.name, "kubernetes.sock"))
        await self.kubernetes.async_start()
        self.addAsyncCleanup(self.kubernetes.async_stop)
        tokenPath = os.path.join(tempDir.name, "token")
        with open(tokenPath, "w", encoding="utf-8") as handle:
            handle.write(f"{_SERVICE_ACCOUNT_TOKEN}\n")

        def _podReader() -> KubernetesPodReader:
            return KubernetesPodReader(
                client=httpx.AsyncClient(
                    transport=httpx.AsyncHTTPTransport(uds=self.kubernetes.socketPath),
                    base_url="http://kubernetes.invalid",
                    timeout=KUBERNETES_TIMEOUT_SECONDS,
                ),
                tokenPath=tokenPath,
                namespace=_CONTROL_NAMESPACE,
            )

        config = buildConfig(
            clusterId=self.clusterId,
            flowServerTarget=f"unix://{flowSocket}",
            serviceIdentityAuthority=self.authority,
            ctsBaseUrl=self.jwks.base_url if self.authority == "lumesof" else "",
            ctsIssuer=TEST_CTS_ISSUER if self.authority == "lumesof" else "",
            allowedOrigins=self.allowedOrigins,
            controlNamespace=_CONTROL_NAMESPACE,
        )
        self.gateway = ClusterApiServer(config, createApp(config, podReaderFactory=_podReader))
        self.addAsyncCleanup(self.gateway.async_stop)
        self.http = await self.gateway.async_start()
        if self.authority == "lumesof" and self.jwksAvailable:
            await self._async_waitForKeys()

    async def _async_stopFlowServer(self) -> None:
        self.flowServer.close()
        await self.flowServer.wait_closed()

    async def _async_waitForKeys(self) -> None:
        """Until the gate's first fetch, which runs in the lifespan's background task, has landed."""
        cache = self.gateway.app.state.capability_gate.keyCache
        deadline = asyncio.get_running_loop().time() + _WAIT_SECONDS
        while cache.isStale():
            if asyncio.get_running_loop().time() > deadline:
                raise TimeoutError("the gateway never loaded the capability keys")
            await asyncio.sleep(0.02)

    def _token(
        self,
        *actions: str,
        clusterId: uuid.UUID | None = None,
        key=None,
        serviceIdentityUuid: uuid.UUID | None = None,
        issuer: str = TEST_CTS_ISSUER,
    ) -> str:
        """A reusable token for `_USER_ID`, or for the WORKLOAD
        `serviceIdentityUuid` when given (unified design §4.2: any accessor)."""
        now = int(time.time())
        return mintClusterCapabilityToken(
            signing_key=key if key is not None else self.signingKey,
            user_id=None if serviceIdentityUuid is not None else _USER_ID,
            service_identity_uuid=serviceIdentityUuid,
            cluster_id=clusterId if clusterId is not None else self.clusterId,
            actions=actions,
            now_unix=now,
            not_after_unix=now + 3600,
            issuer=issuer,
        ).token

    def _protectedRoutes(self) -> list[tuple[str, str, str]]:
        """(name, method, path) of every route the reusable capability protects."""
        jobId = str(uuid.uuid4())
        return [
            ("list", "GET", "/v1/jobs"),
            ("get", "GET", f"/v1/jobs/{jobId}"),
            ("start", "POST", f"/v1/jobs/{jobId}:start"),
            ("cancel", "POST", f"/v1/jobs/{jobId}:cancel"),
            ("delete", "POST", f"/v1/jobs/{jobId}:delete"),
            ("podhealth", "GET", "/v1/podhealth"),
        ]

    async def _async_call(
        self, method: str, path: str, *, token: str | None = None, headers: dict | None = None
    ) -> httpx.Response:
        sent = dict(headers or {})
        if token is not None:
            sent[_CAPABILITY_HEADER] = token
        return await self.http.request(method, path, headers=sent)

    def assertRefused(self, response: httpx.Response, status: int, code: str) -> None:
        self.assertEqual(response.status_code, status, response.text)
        error = response.json()["error"]
        self.assertEqual(error["code"], code)
        self.assertFalse(error["retryable"])


class LumesofModeTest(_GatewayTestCase):
    async def test_noTokenIs401OnEveryProtectedRouteAndReachesNothing(self) -> None:
        for name, method, path in self._protectedRoutes():
            with self.subTest(route=name):
                self.assertRefused(await self._async_call(method, path), 401, "UNAUTHENTICATED")
                # Empty, and a token sent only in `Authorization`: neither is read.
                self.assertRefused(
                    await self._async_call(method, path, token=""), 401, "UNAUTHENTICATED"
                )
                self.assertRefused(
                    await self._async_call(
                        method,
                        path,
                        headers={"Authorization": f"Bearer {self._token(JOBS_READ, JOBS_CANCEL, CLUSTER_READ)}"},
                    ),
                    401,
                    "UNAUTHENTICATED",
                )
        self.assertEqual(self.flow.calls, [])
        self.assertEqual(self.kubernetes.requests, [])

    async def test_jobsReadListsAndGetsButCannotCancelStartOrDelete(self) -> None:
        token = self._token(JOBS_READ)
        listed = await self._async_call("GET", "/v1/jobs", token=token)
        self.assertEqual(listed.status_code, 200, listed.text)
        self.assertEqual([job["job_id"] for job in listed.json()["jobs"]], [self.flow.jobId])
        jobId = str(uuid.uuid4())
        got = await self._async_call("GET", f"/v1/jobs/{jobId}", token=token)
        self.assertEqual(got.status_code, 200, got.text)
        self.assertEqual(got.json()["status"], "CREATED")
        for verb in ("cancel", "start", "delete"):
            with self.subTest(verb=verb):
                self.assertRefused(
                    await self._async_call("POST", f"/v1/jobs/{jobId}:{verb}", token=token),
                    403,
                    "PERMISSION_DENIED",
                )
        self.assertRefused(
            await self._async_call("GET", "/v1/podhealth", token=token), 403, "PERMISSION_DENIED"
        )
        self.assertEqual(self.flow.calls, ["List", "GetJobStatus"])
        self.assertEqual(self.kubernetes.requests, [])

    async def test_jobsCancelReachesStartCancelAndDelete(self) -> None:
        token = self._token(JOBS_CANCEL)
        jobId = str(uuid.uuid4())
        for verb in ("start", "cancel", "delete"):
            with self.subTest(verb=verb):
                response = await self._async_call("POST", f"/v1/jobs/{jobId}:{verb}", token=token)
                self.assertEqual(response.status_code, 200, response.text)
                self.assertEqual(response.json(), {"job_id": jobId})
        self.assertRefused(
            await self._async_call("GET", "/v1/jobs", token=token), 403, "PERMISSION_DENIED"
        )
        self.assertEqual(self.flow.calls, ["StartJob", "CancelJob", "DeleteJob"])

    async def test_aWorkloadsTokenListsGetsAndCancelsAsAUsersDoes(self) -> None:
        # The SDK qualification run drives `jobs list/wait/cancel` as a
        # workload: a `service:<identity UUID>` subject passes the same gate.
        token = self._token(JOBS_READ, JOBS_CANCEL, serviceIdentityUuid=uuid.uuid4())
        listed = await self._async_call("GET", "/v1/jobs", token=token)
        self.assertEqual(listed.status_code, 200, listed.text)
        self.assertEqual([job["job_id"] for job in listed.json()["jobs"]], [self.flow.jobId])
        jobId = str(uuid.uuid4())
        got = await self._async_call("GET", f"/v1/jobs/{jobId}", token=token)
        self.assertEqual(got.status_code, 200, got.text)
        cancelled = await self._async_call("POST", f"/v1/jobs/{jobId}:cancel", token=token)
        self.assertEqual(cancelled.status_code, 200, cancelled.text)
        self.assertEqual(cancelled.json(), {"job_id": jobId})
        self.assertEqual(self.flow.calls, ["List", "GetJobStatus", "CancelJob"])

    async def test_aTokenFromAnotherIssuerIs401AndReachesNothing(self) -> None:
        # Signed by the published key, for this cluster, with the action: only
        # its `iss` is not the configured `LUMESOF_CTS_ISSUER` (unified design
        # §4.4, §4.5), so the gate refuses it.
        token = self._token(JOBS_READ, issuer="https://cts.api.lumesof.dev")
        self.assertRefused(
            await self._async_call("GET", "/v1/jobs", token=token), 401, "UNAUTHENTICATED"
        )
        self.assertEqual(self.flow.calls, [])

    async def test_unverifiableTokensAre401(self) -> None:
        launch = mintJobCapabilityToken(
            signing_key=self.signingKey,
            user_id=_USER_ID,
            cluster_id=self.clusterId,
            submission_hash=jobSubmissionHashHex(serialized_dag=b"dag"),
            service_principals=[f"service:default-wp@{_ORGANIZATION_ID}-workloads.lumesof.dev"],
            now_unix=int(time.time()),
            issuer=TEST_CTS_ISSUER,
        ).token
        everything = (JOBS_READ, JOBS_CANCEL, CLUSTER_READ)
        cases = {
            "another cluster's token": self._token(*everything, clusterId=uuid.uuid4()),
            "a key CTS never published": self._token(*everything, key=Ed25519PrivateKey.generate()),
            "a launch token": launch,
            "not a token": "not-a-token",
        }
        for label, token in cases.items():
            for name, method, path in self._protectedRoutes():
                with self.subTest(case=label, route=name):
                    self.assertRefused(
                        await self._async_call(method, path, token=token), 401, "UNAUTHENTICATED"
                    )
        self.assertEqual(self.flow.calls, [])
        self.assertEqual(self.kubernetes.requests, [])

    async def test_clusterReadServesPodHealthFromTheKubernetesApi(self) -> None:
        response = await self._async_call("GET", "/v1/podhealth", token=self._token(CLUSTER_READ))
        self.assertEqual(response.status_code, 200, response.text)
        self.assertEqual(
            response.json(), {"cluster_id": str(self.clusterId), "services": _EXPECTED_SERVICES}
        )
        self.assertEqual(
            self.kubernetes.requests, [(_CONTROL_NAMESPACE, f"Bearer {_SERVICE_ACCOUNT_TOKEN}")]
        )
        # `cluster.read` is not `jobs.read`: no action implies another.
        self.assertRefused(
            await self._async_call("GET", "/v1/jobs", token=self._token(CLUSTER_READ)),
            403,
            "PERMISSION_DENIED",
        )

    async def test_aKubernetesApiFailureIs503Retryable(self) -> None:
        self.kubernetes.failing = True
        response = await self._async_call("GET", "/v1/podhealth", token=self._token(CLUSTER_READ))
        self.assertEqual(response.status_code, 503, response.text)
        error = response.json()["error"]
        self.assertEqual((error["code"], error["retryable"]), ("UNAVAILABLE", True))

    async def test_submitKeepsOnlyItsPresenceCheck(self) -> None:
        body = {"owner": f"user:{_USER_ID}", "app_id": "orders", "serialized_dag_base64": "ZGFn"}
        missing = await self.http.post("/v1/jobs", json=body)
        self.assertRefused(missing, 401, "UNAUTHENTICATED")
        # Any token passes the gateway's presence check; the Security
        # Controller, not the gateway, verifies the launch token.
        present = await self.http.post(
            "/v1/jobs", json=body, headers={_CAPABILITY_HEADER: self._token(JOBS_READ)}
        )
        self.assertEqual(present.status_code, 200, present.text)
        self.assertEqual(self.flow.calls, ["SubmitJob"])


class JwksUnavailableTest(_GatewayTestCase):
    jwksAvailable = False

    async def test_keysUnavailableIs503AndNoTokenIsStill401(self) -> None:
        # The first fetch failed (the JWKS server answers 503); the loop waits
        # its retry interval, so the gate holds no keys for this test.
        deadline = asyncio.get_running_loop().time() + _WAIT_SECONDS
        while self.jwks.requestCount < 1:
            self.assertLess(asyncio.get_running_loop().time(), deadline, "no JWKS fetch was made")
            await asyncio.sleep(0.02)
        token = self._token(JOBS_READ, JOBS_CANCEL, CLUSTER_READ)
        for name, method, path in self._protectedRoutes():
            with self.subTest(route=name):
                response = await self._async_call(method, path, token=token)
                self.assertEqual(response.status_code, 503, response.text)
                error = response.json()["error"]
                self.assertEqual((error["code"], error["retryable"]), ("UNAVAILABLE", True))
                self.assertRefused(await self._async_call(method, path), 401, "UNAUTHENTICATED")
        self.assertEqual(self.flow.calls, [])


class FakeModeTest(_GatewayTestCase):
    authority = "fake"

    async def test_theProtectedRoutesAreOpenWithoutAHeader(self) -> None:
        self.assertFalse(self.gateway.app.state.capability_gate.enforcing)
        for name, method, path in self._protectedRoutes():
            with self.subTest(route=name):
                response = await self._async_call(method, path)
                self.assertEqual(response.status_code, 200, response.text)
        self.assertEqual(
            self.flow.calls, ["List", "GetJobStatus", "StartJob", "CancelJob", "DeleteJob"]
        )
        self.assertEqual(len(self.kubernetes.requests), 1)
        # No CTS client in `fake` mode: the JWKS server was never asked.
        self.assertEqual(self.jwks.requestCount, 0)


_API_SERVER_NAME = "kubernetes.default.svc"


def _caAndServerPem(tempDir: str, label: str) -> tuple[str, str, str]:
    """A self-signed cluster CA and an API-server certificate it signs for
    `kubernetes.default.svc`, written as `<label>-ca.crt`, `<label>-server.crt`
    and `<label>-server.key`; returns the three paths."""
    now = datetime.datetime.now(datetime.timezone.utc)

    def _name(commonName: str) -> x509.Name:
        return x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, commonName)])

    caKey = ec.generate_private_key(ec.SECP256R1())
    caCert = (
        x509.CertificateBuilder()
        .subject_name(_name(f"{label} cluster CA"))
        .issuer_name(_name(f"{label} cluster CA"))
        .public_key(caKey.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - datetime.timedelta(hours=1))
        .not_valid_after(now + datetime.timedelta(days=1))
        .add_extension(x509.BasicConstraints(ca=True, path_length=None), critical=True)
        .sign(caKey, hashes.SHA256())
    )
    serverKey = ec.generate_private_key(ec.SECP256R1())
    serverCert = (
        x509.CertificateBuilder()
        .subject_name(_name(_API_SERVER_NAME))
        .issuer_name(caCert.subject)
        .public_key(serverKey.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - datetime.timedelta(hours=1))
        .not_valid_after(now + datetime.timedelta(days=1))
        .add_extension(x509.BasicConstraints(ca=False, path_length=None), critical=True)
        .add_extension(x509.ExtendedKeyUsage([ExtendedKeyUsageOID.SERVER_AUTH]), critical=False)
        .add_extension(x509.SubjectAlternativeName([x509.DNSName(_API_SERVER_NAME)]), critical=False)
        .sign(caKey, hashes.SHA256())
    )
    paths = tuple(os.path.join(tempDir, f"{label}-{name}") for name in ("ca.crt", "server.crt", "server.key"))
    with open(paths[0], "wb") as handle:
        handle.write(caCert.public_bytes(serialization.Encoding.PEM))
    with open(paths[1], "wb") as handle:
        handle.write(serverCert.public_bytes(serialization.Encoding.PEM))
    with open(paths[2], "wb") as handle:
        handle.write(
            serverKey.private_bytes(
                serialization.Encoding.PEM,
                serialization.PrivateFormat.PKCS8,
                serialization.NoEncryption(),
            )
        )
    return paths


class PodHealthCaRotationTest(unittest.IsolatedAsyncioTestCase):
    """The cluster CA rotates and the kubelet rewrites `ca.crt` in place: the
    request that fails TLS verification drops the held reader, so the next one
    rebuilds it from the mount and succeeds, without a gateway restart."""

    async def asyncSetUp(self) -> None:
        tempDir = tempfile.TemporaryDirectory(prefix="cluster-api-ca-", dir="/tmp")
        self.addCleanup(tempDir.cleanup)
        oldCa, _, _ = _caAndServerPem(tempDir.name, "old")
        newCa, newCert, newKey = _caAndServerPem(tempDir.name, "new")
        self.newCaPem = open(newCa, "rb").read()
        # The API server already presents a certificate from the rotated CA;
        # the mount still holds the old bundle.
        self.kubernetes = _KubernetesApiStandIn(
            os.path.join(tempDir.name, "kubernetes.sock"), certFile=newCert, keyFile=newKey
        )
        await self.kubernetes.async_start()
        self.addAsyncCleanup(self.kubernetes.async_stop)
        self.caPath = os.path.join(tempDir.name, "ca.crt")
        with open(self.caPath, "wb") as handle:
            handle.write(open(oldCa, "rb").read())
        tokenPath = os.path.join(tempDir.name, "token")
        with open(tokenPath, "w", encoding="utf-8") as handle:
            handle.write(f"{_SERVICE_ACCOUNT_TOKEN}\n")
        self.builds = 0

        def _podReader() -> KubernetesPodReader:
            # As `KubernetesPodReader.inCluster` builds it: the CA bundle is
            # read from the mount when the reader is built, and never again.
            self.builds += 1
            return KubernetesPodReader(
                client=httpx.AsyncClient(
                    transport=httpx.AsyncHTTPTransport(
                        uds=self.kubernetes.socketPath,
                        verify=ssl.create_default_context(cafile=self.caPath),
                    ),
                    base_url=f"https://{_API_SERVER_NAME}",
                    timeout=KUBERNETES_TIMEOUT_SECONDS,
                ),
                tokenPath=tokenPath,
                namespace=_CONTROL_NAMESPACE,
            )

        config = buildConfig(
            clusterId=uuid.uuid4(),
            flowServerTarget=f"unix://{os.path.join(tempDir.name, 'flow-server.sock')}",
            serviceIdentityAuthority="fake",
            ctsBaseUrl="",
            controlNamespace=_CONTROL_NAMESPACE,
        )
        self.gateway = ClusterApiServer(config, createApp(config, podReaderFactory=_podReader))
        self.addAsyncCleanup(self.gateway.async_stop)
        self.http = await self.gateway.async_start()

    async def test_aRotatedClusterCaIsPickedUpOnTheNextRequest(self) -> None:
        stale = await self.http.get("/v1/podhealth")
        self.assertEqual(stale.status_code, 503, stale.text)
        self.assertEqual(self.kubernetes.requests, [])
        # The kubelet writes the rotated bundle into the mount.
        with open(self.caPath, "wb") as handle:
            handle.write(self.newCaPem)

        fresh = await self.http.get("/v1/podhealth")

        self.assertEqual(fresh.status_code, 200, fresh.text)
        self.assertEqual(fresh.json()["services"], _EXPECTED_SERVICES)
        self.assertEqual(self.builds, 2)
        self.assertEqual(
            self.kubernetes.requests, [(_CONTROL_NAMESPACE, f"Bearer {_SERVICE_ACCOUNT_TOKEN}")]
        )


class PodReaderDiscardTest(unittest.IsolatedAsyncioTestCase):
    """One request discards the held reader (as a TLS verification failure
    does) while another still holds it: the holder answers 503, retryable,
    never a 500, and the next request rebuilds the reader and answers 200.
    The real holder, reader and route body over the stand-in on a UDS."""

    async def asyncSetUp(self) -> None:
        tempDir = tempfile.TemporaryDirectory(prefix="cluster-api-discard-", dir="/tmp")
        self.addCleanup(tempDir.cleanup)
        self.kubernetes = _KubernetesApiStandIn(os.path.join(tempDir.name, "kubernetes.sock"))
        await self.kubernetes.async_start()
        self.addAsyncCleanup(self.kubernetes.async_stop)
        tokenPath = os.path.join(tempDir.name, "token")
        with open(tokenPath, "w", encoding="utf-8") as handle:
            handle.write(f"{_SERVICE_ACCOUNT_TOKEN}\n")
        self.builds = 0

        def _podReader() -> KubernetesPodReader:
            self.builds += 1
            return KubernetesPodReader(
                client=httpx.AsyncClient(
                    transport=httpx.AsyncHTTPTransport(uds=self.kubernetes.socketPath),
                    base_url="http://kubernetes.invalid",
                    timeout=KUBERNETES_TIMEOUT_SECONDS,
                ),
                tokenPath=tokenPath,
                namespace=_CONTROL_NAMESPACE,
            )

        self.holder = PodReaderHolder(_podReader)
        self.addAsyncCleanup(self.holder.async_close)
        self.clusterId = uuid.uuid4()

    async def test_aRequestInFlightAcrossADiscardIs503AndTheNextRebuilds(self) -> None:
        self.kubernetes.hold = asyncio.Event()
        inFlight = asyncio.create_task(async_readPodHealth(self.holder, self.clusterId))
        await asyncio.wait_for(self.kubernetes.arrived.wait(), timeout=_WAIT_SECONDS)
        # Another request drops the reader the first one is using.
        await self.holder.async_discard(await self.holder.async_get())
        self.kubernetes.hold.set()

        with self.assertRaises(ApiError) as raised:
            await asyncio.wait_for(inFlight, timeout=_WAIT_SECONDS)
        self.assertEqual(raised.exception.http_status, 503)
        self.assertTrue(raised.exception.retryable)

        self.kubernetes.hold = None
        body = await async_readPodHealth(self.holder, self.clusterId)
        self.assertEqual(body["services"], _EXPECTED_SERVICES)
        self.assertEqual(self.builds, 2)

    async def test_aRequestHoldingADiscardedReaderIs503NotA500(self) -> None:
        # The request took the reader, then another discarded it before this
        # one sent: httpx refuses the closed client with a bare RuntimeError.
        held = await self.holder.async_get()
        await self.holder.async_discard(held)

        with self.assertRaises(PodHealthUnavailable) as raised:
            await held.async_listPods()
        _LOG.info("stale reader refused as expected: %s", raised.exception)
        self.assertFalse(raised.exception.tlsVerificationFailed)
        self.assertEqual(self.kubernetes.requests, [])

        body = await async_readPodHealth(self.holder, self.clusterId)
        self.assertEqual(body["services"], _EXPECTED_SERVICES)
        self.assertEqual(self.builds, 2)


class CorsConfiguredTest(_GatewayTestCase):
    authority = "fake"
    allowedOrigins = (_WEBSITE_ORIGIN,)

    async def test_aPreflightFromTheConfiguredOriginIsAllowed(self) -> None:
        response = await self.http.options(
            "/v1/jobs",
            headers={
                "Origin": _WEBSITE_ORIGIN,
                "Access-Control-Request-Method": "GET",
                "Access-Control-Request-Headers": (
                    "x-lumesof-capability-token, content-type, x-lumesof-timeout-ms, "
                    "actgraph-sdk-version"
                ),
            },
        )
        self.assertEqual(response.status_code, 200, response.text)
        self.assertEqual(response.headers["access-control-allow-origin"], _WEBSITE_ORIGIN)
        allowedHeaders = {
            entry.strip().lower()
            for entry in response.headers["access-control-allow-headers"].split(",")
        }
        self.assertTrue(
            {
                "x-lumesof-capability-token",
                "content-type",
                "x-lumesof-timeout-ms",
                "actgraph-sdk-version",
            }
            <= allowedHeaders,
            allowedHeaders,
        )
        allowedMethods = {
            entry.strip() for entry in response.headers["access-control-allow-methods"].split(",")
        }
        self.assertEqual(allowedMethods, {"GET", "POST", "OPTIONS"})
        self.assertNotIn("access-control-allow-credentials", response.headers)
        self.assertEqual(self.flow.calls, [])

    async def test_aResponseToTheConfiguredOriginExposesTheRequestId(self) -> None:
        response = await self.http.get("/v1/jobs", headers={"Origin": _WEBSITE_ORIGIN})
        self.assertEqual(response.status_code, 200, response.text)
        self.assertEqual(response.headers["access-control-allow-origin"], _WEBSITE_ORIGIN)
        self.assertIn("x-request-id", response.headers["access-control-expose-headers"].lower())
        self.assertTrue(response.headers["x-request-id"])
        # An error answer carries them too: CORS is the outermost middleware.
        refused = await self.http.get("/v1/jobs/not-a-uuid", headers={"Origin": _WEBSITE_ORIGIN})
        self.assertEqual(refused.status_code, 400, refused.text)
        self.assertEqual(refused.headers["access-control-allow-origin"], _WEBSITE_ORIGIN)

    async def test_anUnconfiguredOriginGetsNoAllowHeaders(self) -> None:
        other = "https://evil.example.test"
        preflight = await self.http.options(
            "/v1/jobs",
            headers={"Origin": other, "Access-Control-Request-Method": "GET"},
        )
        self.assertNotIn("access-control-allow-origin", preflight.headers)
        response = await self.http.get("/v1/jobs", headers={"Origin": other})
        # Without `Access-Control-Allow-Origin` the browser withholds the
        # response; Starlette's static `Vary` and expose list do not grant it.
        self.assertNotIn("access-control-allow-origin", response.headers)


class CorsUnsetTest(_GatewayTestCase):
    authority = "fake"

    async def test_noCorsHeaderIsEverSent(self) -> None:
        preflight = await self.http.options(
            "/v1/jobs",
            headers={"Origin": _WEBSITE_ORIGIN, "Access-Control-Request-Method": "GET"},
        )
        self.assertFalse(
            [name for name in preflight.headers if name.lower().startswith("access-control-")],
            dict(preflight.headers),
        )
        response = await self.http.get("/v1/jobs", headers={"Origin": _WEBSITE_ORIGIN})
        self.assertEqual(response.status_code, 200, response.text)
        self.assertFalse(
            [name for name in response.headers if name.lower().startswith("access-control-")],
            dict(response.headers),
        )


if __name__ == "__main__":
    unittest.main()
