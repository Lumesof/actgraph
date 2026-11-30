"""The job routes against a real Flow Server and a real Security Controller.

Nothing on the request path is stubbed. The gateway is the binary's own app,
served by uvicorn on a UDS; its `FlowServerClient` dials a real
`FlowServerService` served by grpclib on another UDS; that Flow Server runs
over the flow schema's own in-memory PostgreSQL, with its create loop on, and
admits every submission at a real Security Controller (the
`SecurityControllerHarness`, over the security schema's own in-memory
PostgreSQL) through the real `SecurityControllerClient`, presenting Flow Server's
projected ServiceAccount token.

The fixtures are Flow Server's own (`FlowServerCreateFlowJobTests`): a real
`OpNetManagerService` and `ExecutorControlService`, over the in-memory
substrate and workload executor that suite uses because no operator runs
here, and `_StatefulOpNetManagerClient`, which reports the job's nodes as
running so a start reaches readiness. Capability tokens are minted by the real
minter under the harness's test signing key, which the Security Controller
discovers from a JWKS endpoint on a UDS: that key is the one fake, standing in
for the Capability Token Service. It is a JWT with a `jti`, not the `fake`
mode's fixed token, because only a token with a `jti` makes an identical retry
the same job; under the fixed token every submission is a new job.

Two collaborators are wrapped so a test can hold a call where a slow cluster
would: the executor control client's `Launch` (a slow operator launch inside
`StartJob`) and the Security Controller client's `async_admitJob`, held after
the real admission returns (a slow admission inside `SubmitJob`). Both pass
straight through unless a test closes their `_Gate`.

`InjectThroughTheGatewayTest` adds the inject route, keyed by app id, on the
same fixtures, with the gateway dialing their real OpNet Manager; its
docstring says what stands behind OpNet.

The gateway runs no lifecycle loop (design §9): a test submits, waits for
Flow Server's create loop to make the job `CREATED`, and starts it, as the SDK
and lumectl do.

`load_tests` keeps the inherited suites out of this target.
"""

from __future__ import annotations

import asyncio
import base64
import hashlib
import json
import logging
import os
import re
import shutil
import tempfile
import time
import unittest
import uuid

from grpclib.client import Channel
from grpclib.const import Status
from grpclib.events import RecvRequest, listen
from grpclib.exceptions import GRPCError
from grpclib.server import Server
import httpx
from sqlalchemy import func, select

from lumecode.crdb.schemas.flow.db_orm_models import TabFlowJobs
from lumecode.iam.job_capability_tokens.contract import jobSubmissionHashHex
from lumecode.actgraph.runtime.v1.cluster_api.app import createApp
from lumecode.actgraph.runtime.v1.cluster_api.deadlines import (
    REQUEST_HOLD_SECONDS,
    SHARED_READ_SECONDS,
    UNKEYED_TIMEOUT_REFUSAL,
)
from lumecode.actgraph.runtime.v1.cluster_api.idempotency import deriveMessageId, deriveTraceId
from lumecode.actgraph.runtime.v1.cluster_api.tests.cluster_api_test_harness import (
    ClusterApiServer,
    buildConfig,
)
from lumecode.actgraph.runtime.v1.flow_server.security_controller_client import (
    ProjectedServiceAccountToken,
    SecurityControllerClient,
)
from lumecode.actgraph.runtime.v1.flow_server.tests import (
    flow_server_test as flow_server_test_module,
)
from lumecode.actgraph.runtime.v1.flow_server.tests.operator_launch_integration_test import (
    _StatefulOpNetManagerClient,
)
from lumecode.actgraph.runtime.v1.flow_server.tests.security_controller_harness import (
    DEFAULT_OWNER,
    SecurityControllerHarness,
    _ScriptedJobArtifactFetcher,
)
from lumecode.actgraph.runtime.v1.opnet import opnet_types_pb2
from lumecode.actgraph.runtime.v1.opnet.braft_opnet.state_machine.proto import queue_common_pb2
from lumecode.actgraph.runtime.v1.opnet.braft_opnet.substrate.opnet_substrate_sync_client import (
    OpNetSubstrateSyncClient,
    SubstrateSyncClientConfig,
)
from lumecode.actgraph.security_controller.workload.job_artifact_fetch import (
    FetchOutcome,
    FetchResult,
)

logger = logging.getLogger(__name__)

_CLIENT_LOGGERS = ("httpx", "httpcore")
#: Every logger the gateway's own modules log under.
_GATEWAY_LOGGER_PREFIX = "lumecode.actgraph.runtime.v1.cluster_api."
_ACCESS_LOGGER = "lumecode.actgraph.runtime.v1.cluster_api.request_context"
#: Every status `POST /v1/jobs` may answer a job with once it has started it.
_STARTED_OR_LATER = {"STARTED", "CANCEL_PENDING", "FINISHED", "FAILED", "CANCELLED"}
#: The caller's deadline on a request a gate holds: it only has to outlast
#: reaching the gate, which a loaded runner can stretch to seconds.
_GATED_DEADLINE_MS = 30000
#: Every request's client timeout: well past `_GATED_DEADLINE_MS`.
_CLIENT_TIMEOUT_SECONDS = 120.0
#: A keyed inject's `timeout_ms` when a test names none: far enough that no
#: inject reaches it.
_KEYED_TIMEOUT_MS = 120_000
#: A payload past the 1 MiB caps the gateway used to set on invoke and inject.
_FIVE_MIB = 5 * 1024 * 1024
#: Longer than the 10 s OpNet bound the inject adapter used to impose.
_PAST_THE_OLD_OPNET_BOUND_SECONDS = 11.0
#: The request ceiling a ceiling test gives its gateway in place of 90 s. The
#: gate holds the OpNet call, so the ceiling only has to outlast reaching it.
_SHORT_CEILING_SECONDS = 20.0


class _Gate:
    """Open by default; a closed gate holds every caller until it opens."""

    def __init__(self) -> None:
        self.entered = asyncio.Event()
        self._open = asyncio.Event()
        self._open.set()

    def close(self) -> None:
        self._open.clear()

    def open(self) -> None:
        self._open.set()

    async def async_pass(self) -> None:
        self.entered.set()
        await self._open.wait()


class _GatedExecutorControlClient:
    """The real executor control stub, with `Launch` held at `gate`."""

    def __init__(self, realClient, gate: _Gate) -> None:
        self._realClient = realClient
        self._gate = gate

    def __getattr__(self, name: str):
        return getattr(self._realClient, name)

    async def Launch(self, request, *args, **kwargs):
        await self._gate.async_pass()
        return await self._realClient.Launch(request, *args, **kwargs)


class _GatedSecurityControllerClient:
    """The real Security Controller client, its admission's answer held at `gate`."""

    def __init__(self, realClient: SecurityControllerClient, gate: _Gate) -> None:
        self._realClient = realClient
        self._gate = gate

    def __getattr__(self, name: str):
        return getattr(self._realClient, name)

    async def async_admitJob(self, **kwargs):
        admission = await self._realClient.async_admitJob(**kwargs)
        await self._gate.async_pass()
        return admission


class _RecordingSubmit:
    """Flow Server's `_async_submitJob`, keeping a copy of each request it is given.

    The request is the one Flow Server parsed off the wire from the gateway's
    `SubmitJob`; the method runs unchanged.
    """

    def __init__(self, method) -> None:
        self._method = method
        self.requests: list = []

    async def __call__(self, request, *args, **kwargs):
        recorded = type(request)()
        recorded.CopyFrom(request)
        self.requests.append(recorded)
        return await self._method(request, *args, **kwargs)


def setUpModule() -> None:
    flow_server_test_module.setUpModule()


def tearDownModule() -> None:
    flow_server_test_module.tearDownModule()


class _CapturingHandler(logging.Handler):
    """Every record the process emits -- gateway and Flow Server -- but the test client's."""

    def __init__(self) -> None:
        super().__init__(level=logging.DEBUG)
        self.records: list[logging.LogRecord] = []

    def emit(self, record: logging.LogRecord) -> None:
        if record.name.split(".")[0] not in _CLIENT_LOGGERS:
            self.records.append(record)


class JobsThroughTheGatewayTest(flow_server_test_module.FlowServerCreateFlowJobTests):
    async def asyncSetUp(self) -> None:
        await super().asyncSetUp()
        self.logs = _CapturingHandler()
        # Uvicorn's loggers propagate to the root (`log_config=None`).
        self._loggers = [logging.getLogger()]
        for capturing in self._loggers:
            capturing.addHandler(self.logs)
        self.addCleanup(self._removeLogCapture)

        # LORe's side of `FetchJobArtifact` behind the real Security
        # Controller: a submission by reference is answered with what a test
        # scripts for its reference; one by value never reaches it.
        self.jobArtifactFetcher = _ScriptedJobArtifactFetcher()
        self.harness = SecurityControllerHarness(job_artifact_fetcher=self.jobArtifactFetcher)
        await self.harness.async_start()
        self.addAsyncCleanup(self.harness.async_close)
        self.defaultIdentity = self.harness.principal("default")

        tokenDir = tempfile.mkdtemp(prefix="cluster_api_flow_identity_")
        self.addCleanup(shutil.rmtree, tokenDir, True)
        bearer = ProjectedServiceAccountToken(
            token_path=self.harness.writeFlowServerProjectedToken(tokenDir)
        )
        self.admissionGate = _Gate()
        securityControllerClient = _GatedSecurityControllerClient(
            SecurityControllerClient(target=self.harness.target(), bearer=bearer),
            self.admissionGate,
        )
        self.launchGate = _Gate()

        self.flowServer = self._buildFlowServer(
            enableCreateLoop=True,
            createLoopIntervalSeconds=0.1,
            securityControllerClient=securityControllerClient,
            clusterDefaultWorkloadIdentity=self.defaultIdentity,
            opnet_manager_client=_StatefulOpNetManagerClient(self._opnet_manager_client),
            executor_control_client=_GatedExecutorControlClient(
                self._executor_control_client, self.launchGate
            ),
        )
        self._gateways: list[ClusterApiServer] = []

        flowDir = tempfile.mkdtemp(prefix="cluster_api_flow_", dir="/tmp")
        self.addCleanup(shutil.rmtree, flowDir, True)
        self.flowSocketPath = os.path.join(flowDir, "flow-server.sock")
        self.flowGrpcServer: Server | None = Server([self.flowServer])
        await self.flowGrpcServer.start(path=self.flowSocketPath)

        self.startCalls = _CountingCall(self.flowServer.async_startJob)
        self.flowServer.async_startJob = self.startCalls
        self.submitCalls = _RecordingSubmit(self.flowServer._async_submitJob)
        self.flowServer._async_submitJob = self.submitCalls
        self.gateway = await self._async_startGateway()
        self.http: httpx.AsyncClient = self.gateway.http

    async def asyncTearDown(self) -> None:
        """The gateway and Flow Server first, while everything they call is up.

        The base tear-down closes the OpNet and executor services, and
        `async_stopCreateLoop` waits for the iteration in flight: a create
        still retrying against a closed OpNet socket never finishes. Cleanups
        run after this, so the Security Controller harness outlives the Flow
        Server whose client (closed by `async_close`) calls it.
        """
        # A held call would hold the gateway's shutdown for its grace period.
        self.launchGate.open()
        self.admissionGate.open()
        for gateway in self._gateways:
            await gateway.async_stop()
        await self._async_stopFlowGrpcServer()
        await self.flowServer.async_close()
        await super().asyncTearDown()

    def _removeLogCapture(self) -> None:
        for capturing in self._loggers:
            capturing.removeHandler(self.logs)

    async def _async_stopFlowGrpcServer(self) -> None:
        server, self.flowGrpcServer = self.flowGrpcServer, None
        if server is not None:
            server.close()
            await server.wait_closed()

    async def _async_startGateway(self) -> ClusterApiServer:
        config = buildConfig(
            clusterId=self.cluster_id, flowServerTarget=f"unix://{self.flowSocketPath}"
        )
        gateway = ClusterApiServer(config, createApp(config))
        self._gateways.append(gateway)
        await gateway.async_start()
        return gateway

    # ------------------------------------------------------------- helpers

    def _dagBytes(self, *, linkName: str = "link-1") -> bytes:
        return base64.b64decode(self._buildSerializedDagWithLink(link_name=linkName))

    def _mintToken(self, dagBytes: bytes, *, tokenId: uuid.UUID) -> str:
        return self.harness.mintCapabilityToken(
            submission_hash=jobSubmissionHashHex(
                serialized_dag=dagBytes, operator_init_args_overrides=None
            ),
            service_principals=[self.defaultIdentity],
            owner=DEFAULT_OWNER,
            token_id=tokenId,
        )

    @staticmethod
    def _body(dagBytes: bytes, *, appId: str = "jobs-app") -> dict:
        """A submit body; a retry builds the same one, app id included."""
        return {
            "owner": DEFAULT_OWNER,
            "app_id": appId,
            "serialized_dag_base64": base64.b64encode(dagBytes).decode("ascii"),
        }

    @staticmethod
    def _jobArtifact(*, jobName: str = "orders") -> dict:
        """A reference body field, with a manifest digest of its own."""
        return {
            "lore_instance": "acme",
            "job_name": jobName,
            "manifest_digest": f"sha256:{hashlib.sha256(uuid.uuid4().bytes).hexdigest()}",
        }

    @staticmethod
    def _referenceBody(jobArtifact: dict, *, appId: str = "jobs-app") -> dict:
        """A submit body naming a job in LORe in place of its bytes."""
        return {"owner": DEFAULT_OWNER, "app_id": appId, "job_artifact": jobArtifact}

    def _scriptFetched(self, jobArtifact: dict, dagBytes: bytes) -> None:
        """LORe answers `jobArtifact` with `dagBytes`."""
        self.jobArtifactFetcher.scriptFetched(**jobArtifact, job_bytes=dagBytes)

    async def _async_submit(
        self,
        body: dict,
        *,
        token: str | None,
        http: httpx.AsyncClient | None = None,
        timeoutMs: int | None = None,
    ) -> httpx.Response:
        headers = {} if token is None else {"X-Lumesof-Capability-Token": token}
        if timeoutMs is not None:
            headers["X-Lumesof-Timeout-Ms"] = str(timeoutMs)
        # Well past every deadline a test gives the gateway: the gateway's
        # answer, not the client's own timeout, is what each test reads.
        return await (http or self.http).post(
            "/v1/jobs", json=body, headers=headers, timeout=_CLIENT_TIMEOUT_SECONDS
        )

    async def _async_waitForStatus(self, jobId: str, status: str) -> None:
        async def async_reached() -> bool:
            return await self._async_getStatus(uuid.UUID(jobId)) == status

        await self._async_waitFor(async_reached)

    async def _async_start(
        self, jobId: str, body: dict | None = None, *, http: httpx.AsyncClient | None = None
    ) -> httpx.Response:
        return await (http or self.http).post(f"/v1/jobs/{jobId}:start", json=body)

    async def _async_submitAndStart(self, body: dict, *, token: str) -> str:
        """What the SDK and lumectl do: submit, wait for `CREATED`, start, wait for `STARTED`."""
        submitted = await self._async_submit(body, token=token)
        self.assertEqual(submitted.status_code, 200, submitted.text)
        self.assertEqual(submitted.json()["state"], "SUBMITTED")
        jobId = submitted.json()["job_id"]
        await self._async_waitForStatus(jobId, "CREATED")
        started = await self._async_start(jobId)
        self.assertEqual(started.status_code, 200, started.text)
        self.assertEqual(started.json(), {"job_id": jobId})
        await self._async_waitForStatus(jobId, "STARTED")
        return jobId

    async def _async_debugColumns(self, jobId: str) -> tuple[bool, int | None]:
        async with self.Session() as session:
            return tuple(
                (
                    await session.execute(
                        select(TabFlowJobs.debug_enabled, TabFlowJobs.debug_hold_seconds).where(
                            TabFlowJobs.id == uuid.UUID(jobId)
                        )
                    )
                ).one()
            )

    async def _async_jobRowCount(self) -> int:
        """This test's cluster's job rows: the flow database outlives a test method."""
        async with self.Session() as session:
            return (
                await session.execute(
                    select(func.count())
                    .select_from(TabFlowJobs)
                    .where(TabFlowJobs.cluster_id == self.cluster_id)
                )
            ).scalar_one()

    async def _async_jobRowCountFor(self, jobId: str) -> int:
        async with self.Session() as session:
            return (
                await session.execute(
                    select(func.count())
                    .select_from(TabFlowJobs)
                    .where(TabFlowJobs.id == uuid.UUID(jobId))
                )
            ).scalar_one()

    async def _async_waitFor(self, condition, *, timeoutSeconds: float = 30.0) -> None:
        deadline = asyncio.get_running_loop().time() + timeoutSeconds
        while not await condition():
            if asyncio.get_running_loop().time() > deadline:
                self.fail(f"not reached within {timeoutSeconds:g}s")
            await asyncio.sleep(0.1)

    def lastAccessRecord(self) -> logging.LogRecord:
        return [r for r in self.logs.records if r.name == _ACCESS_LOGGER][-1]

    def assertEnvelope(
        self, response: httpx.Response, *, status: int, code: str, retryable: bool
    ) -> dict:
        self.assertEqual(response.status_code, status, response.text)
        error = response.json()["error"]
        self.assertEqual(error["code"], code)
        self.assertIs(error["retryable"], retryable)
        self.assertEqual(error["request_id"], response.headers["X-Request-Id"])
        return error

    def assertNotLogged(self, *secrets: str, loggerPrefix: str = "") -> None:
        """No record (under `loggerPrefix`, if given) carries any of `secrets`."""
        records = [r for r in self.logs.records if r.name.startswith(loggerPrefix)]
        self.assertTrue(records)
        for record in records:
            rendered = f"{record.getMessage()} {record.__dict__}"
            for secret in secrets:
                self.assertNotIn(secret, rendered, record.name)

    # --------------------------------------------------------------- tests

    async def test_submitReturnsSubmittedAndDoesNotStartTheJob(self) -> None:
        dagBytes = self._dagBytes()
        token = self._mintToken(dagBytes, tokenId=uuid.uuid4())

        first = await self._async_submit(self._body(dagBytes), token=token)

        self.assertEqual(first.status_code, 200, first.text)
        self.assertEqual(first.json(), {"job_id": first.json()["job_id"], "state": "SUBMITTED"})
        jobId = first.json()["job_id"]
        self.assertEqual(str(uuid.UUID(jobId)), jobId)
        access = [r for r in self.logs.records if r.name == _ACCESS_LOGGER][-1]
        self.assertEqual((access.route, access.status, access.job_id), ("/v1/jobs", 200, jobId))
        # The create loop makes it CREATED; nothing starts it.
        await self._async_waitForStatus(jobId, "CREATED")
        await asyncio.sleep(1.0)
        self.assertEqual(await self._async_getStatus(uuid.UUID(jobId)), "CREATED")
        self.assertEqual(self.startCalls.calls, 0)
        got = await self.http.get(f"/v1/jobs/{jobId}")
        self.assertEqual(got.json()["status"], "CREATED")

        # A lost response is recovered by sending the same request again.
        retry = await self._async_submit(self._body(dagBytes), token=token)
        self.assertEqual(retry.status_code, 200, retry.text)
        self.assertEqual(retry.json(), {"job_id": jobId, "state": "SUBMITTED"})
        self.assertEqual(await self._async_jobRowCount(), 1)
        self.assertEqual(self.startCalls.calls, 0)

        # Different DAG bytes under the same token: Flow Server refuses the
        # token as minted for another submission, before admission.
        changed = await self._async_submit(
            self._body(self._dagBytes(linkName="link-2")), token=token
        )
        error = self.assertEnvelope(
            changed, status=403, code="PERMISSION_DENIED", retryable=False
        )
        self.assertIn("different submission", error["message"])
        self.assertEqual(await self._async_jobRowCount(), 1)

        # Neither the token, any part of it, nor the DAG reached a log record:
        # the gateway's or Flow Server's.
        self.assertNotLogged(
            token,
            *token.split("."),
            base64.b64encode(dagBytes).decode("ascii"),
            base64.b64encode(self._dagBytes(linkName="link-2")).decode("ascii"),
        )

    async def test_listGetAndCancelServeTheJobAndCancelKeepsTheRow(self) -> None:
        dagBytes = self._dagBytes()
        jobId = await self._async_submitAndStart(
            self._body(dagBytes), token=self._mintToken(dagBytes, tokenId=uuid.uuid4())
        )

        listed = await self.http.get("/v1/jobs")
        self.assertEqual(listed.status_code, 200, listed.text)
        (job,) = [j for j in listed.json()["jobs"] if j["job_id"] == jobId]
        self.assertEqual(
            set(job),
            {"job_id", "status", "owner", "app_id", "job_type", "created_at", "updated_at"},
        )
        for internal in ("controller_id", "substrate", "injector_link_ref"):
            self.assertNotIn(internal, job)
        self.assertEqual(job["status"], "STARTED")
        self.assertEqual(job["owner"], DEFAULT_OWNER)
        self.assertTrue(job["created_at"].endswith("Z"), job["created_at"])

        got = await self.http.get(f"/v1/jobs/{jobId}")
        self.assertEqual(got.status_code, 200, got.text)
        self.assertEqual(set(got.json()), {"job_id", "status", "message", "updated_at"})
        self.assertEqual((got.json()["job_id"], got.json()["status"]), (jobId, "STARTED"))

        # Held still so the status the cancel leaves is the one observed:
        # with the loop running, Flow Server goes on to tear the job down.
        await self.flowServer.async_stopCreateLoop()
        self.logs.records.clear()
        cancelled = await self.http.post(
            f"/v1/jobs/{jobId}:cancel", json={"reason": "operator request"}
        )
        self.assertEqual(cancelled.status_code, 200, cancelled.text)
        self.assertEqual(cancelled.json(), {"job_id": jobId})
        (access,) = [r for r in self.logs.records if r.name == _ACCESS_LOGGER]
        self.assertEqual((access.route, access.job_id), ("/v1/jobs/{job_id}:cancel", jobId))
        self.assertEqual(await self._async_getStatus(uuid.UUID(jobId)), "CANCEL_PENDING")
        self.assertEqual(await self._async_jobRowCountFor(jobId), 1)

        got = await self.http.get(f"/v1/jobs/{jobId}")
        self.assertEqual(got.json()["status"], "CANCEL_PENDING")
        listed = await self.http.get("/v1/jobs", params={"include_terminal": "true"})
        self.assertIn(jobId, [j["job_id"] for j in listed.json()["jobs"]])

        # An absent body is a cancel with no reason.
        again = await self.http.post(f"/v1/jobs/{jobId}:cancel")
        self.assertEqual(again.status_code, 200, again.text)
        self.assertEqual(await self._async_jobRowCountFor(jobId), 1)

        unknown = uuid.uuid4()
        self.assertEnvelope(
            await self.http.get(f"/v1/jobs/{unknown}"), status=404, code="NOT_FOUND", retryable=False
        )
        self.assertEnvelope(
            await self.http.get("/v1/jobs/not-a-uuid"),
            status=400,
            code="INVALID_ARGUMENT",
            retryable=False,
        )

    async def test_refusedSubmissionsNeverReachFlowServer(self) -> None:
        dagBytes = self._dagBytes()
        token = self._mintToken(dagBytes, tokenId=uuid.uuid4())
        before = await self._async_jobRowCount()

        self.assertEnvelope(
            await self._async_submit(self._body(dagBytes), token=None),
            status=401,
            code="UNAUTHENTICATED",
            retryable=False,
        )
        withoutOwner = self._body(dagBytes)
        del withoutOwner["owner"]
        withoutAppId = self._body(dagBytes)
        del withoutAppId["app_id"]
        for name, body in {
            "bad base64": {**self._body(dagBytes), "serialized_dag_base64": "%%%"},
            "unknown field": {**self._body(dagBytes), "cluster_id": str(uuid.uuid4())},
            # A job names no node pool (cluster shapes design §9); the removed
            # field is refused as every unknown field is.
            "the removed node_pool": {**self._body(dagBytes), "node_pool": "team-a"},
            "missing owner": withoutOwner,
            "missing app id": withoutAppId,
            "empty app id": self._body(dagBytes, appId=""),
            "app id with a space": self._body(dagBytes, appId="has space"),
            "app id with a slash": self._body(dagBytes, appId="a/b"),
            "app id of 129 characters": self._body(dagBytes, appId="a" * 129),
        }.items():
            with self.subTest(case=name):
                self.assertEnvelope(
                    await self._async_submit(body, token=token),
                    status=400,
                    code="INVALID_ARGUMENT",
                    retryable=False,
                )
        self.assertEqual(await self._async_jobRowCount(), before)

        # The token was never spent: the same submission, well formed, is admitted.
        admitted = await self._async_submit(self._body(dagBytes), token=token)
        self.assertEqual(admitted.status_code, 200, admitted.text)

    async def test_aReferenceReachesFlowServerAsAJobArtifactAndIsSubmitted(self) -> None:
        """§9 "Submit by reference" through the gateway, Flow Server and the controller.

        The token is minted over the bytes LORe answers with, as a submitter
        mints it over the bytes it read from LORe. Flow Server is handed the
        reference's three fields and no bytes; the real Security Controller
        fetches through the scripted LORe side, and the job is stored.
        """
        dagBytes = self._dagBytes()
        jobArtifact = self._jobArtifact()
        self._scriptFetched(jobArtifact, dagBytes)
        token = self._mintToken(dagBytes, tokenId=uuid.uuid4())
        refKey = (
            jobArtifact["lore_instance"],
            jobArtifact["job_name"],
            jobArtifact["manifest_digest"],
        )

        # The capability header is required as it is by value, before Flow Server.
        self.assertEnvelope(
            await self._async_submit(self._referenceBody(jobArtifact), token=None),
            status=401,
            code="UNAUTHENTICATED",
            retryable=False,
        )
        self.assertEqual(self.submitCalls.requests, [])

        submitted = await self._async_submit(self._referenceBody(jobArtifact), token=token)

        self.assertEqual(submitted.status_code, 200, submitted.text)
        jobId = submitted.json()["job_id"]
        self.assertEqual(submitted.json(), {"job_id": jobId, "state": "SUBMITTED"})
        (request,) = self.submitCalls.requests
        self.assertTrue(request.HasField("job_artifact"))
        self.assertEqual(
            (
                request.job_artifact.lore_instance,
                request.job_artifact.job_name,
                request.job_artifact.manifest_digest,
            ),
            refKey,
        )
        self.assertEqual(request.serialized_dag, b"")
        self.assertEqual(request.capability_token, token)
        self.assertEqual(self.jobArtifactFetcher.calls, [refKey])
        self.assertEqual(await self._async_jobRowCountFor(jobId), 1)
        await self._async_waitForStatus(jobId, "CREATED")

    async def test_aSubmitWithBothOrNeitherJobIsRefusedAtTheGateway(self) -> None:
        dagBytes = self._dagBytes()
        jobArtifact = self._jobArtifact()
        self._scriptFetched(jobArtifact, dagBytes)
        token = self._mintToken(dagBytes, tokenId=uuid.uuid4())
        rowsBefore = await self._async_jobRowCount()
        neither = self._body(dagBytes)
        del neither["serialized_dag_base64"]
        exactlyOne = "exactly one of serialized_dag_base64 and job_artifact is required"
        withoutDigest = {k: v for k, v in jobArtifact.items() if k != "manifest_digest"}

        for name, body, message in (
            ("both", {**self._body(dagBytes), "job_artifact": jobArtifact}, exactlyOne),
            ("neither", neither, exactlyOne),
            ("an empty dag and no reference", {**neither, "serialized_dag_base64": ""}, exactlyOne),
            (
                "a whitespace dag and no reference",
                {**neither, "serialized_dag_base64": "  "},
                exactlyOne,
            ),
            (
                "both null",
                {**neither, "serialized_dag_base64": None, "job_artifact": None},
                exactlyOne,
            ),
            (
                "an unknown field in job_artifact",
                self._referenceBody({**jobArtifact, "tag": "latest"}),
                None,
            ),
            ("a job_artifact field missing", self._referenceBody(withoutDigest), None),
        ):
            with self.subTest(case=name):
                error = self.assertEnvelope(
                    await self._async_submit(body, token=token),
                    status=400,
                    code="INVALID_ARGUMENT",
                    retryable=False,
                )
                if message is not None:
                    self.assertEqual(error["message"], message)
                # The gateway's own refusal: Flow Server was not called.
                self.assertEqual(self.submitCalls.requests, [])
        self.assertEqual(self.jobArtifactFetcher.calls, [])
        self.assertEqual(await self._async_jobRowCount(), rowsBefore)

        # The token was never spent: the reference is admitted, with an empty
        # `serialized_dag_base64` beside it counted as absent, and Flow Server
        # is handed the reference, not bytes.
        admitted = await self._async_submit(
            {**self._referenceBody(jobArtifact), "serialized_dag_base64": ""}, token=token
        )
        self.assertEqual(admitted.status_code, 200, admitted.text)
        (request,) = self.submitCalls.requests
        self.assertTrue(request.HasField("job_artifact"))
        self.assertEqual(request.job_artifact.manifest_digest, jobArtifact["manifest_digest"])
        self.assertEqual(request.serialized_dag, b"")

    async def test_eachReferenceRefusalReachesTheCallerAsItsEnvelope(self) -> None:
        """Design §9's table of Flow Server's refusals of a reference, as the caller sees it.

        Each is Flow Server's answer through the unchanged `mapFlowError`: the
        LORe outcomes from the scripted fetcher behind the real controller, a
        token signed by a key the controller never learned, and the opaque
        fixed token of a `fake`-authority cluster.
        """
        dagBytes = self._dagBytes()
        rowsBefore = await self._async_jobRowCount()

        for index, (outcome, status, code, retryable) in enumerate(
            (
                (FetchOutcome.FORBIDDEN, 403, "PERMISSION_DENIED", False),
                (FetchOutcome.NOT_FOUND, 404, "NOT_FOUND", False),
                (FetchOutcome.INVALID_ARTIFACT, 400, "INVALID_ARGUMENT", False),
                (FetchOutcome.UNAVAILABLE, 503, "UNAVAILABLE", True),
            )
        ):
            with self.subTest(outcome=outcome.name):
                jobArtifact = self._jobArtifact(jobName=f"refused-{index}")
                self.jobArtifactFetcher.script(
                    **jobArtifact, result=FetchResult(outcome=outcome, message="scripted")
                )
                callsBefore = len(self.submitCalls.requests)

                error = self.assertEnvelope(
                    await self._async_submit(
                        self._referenceBody(jobArtifact),
                        token=self._mintToken(dagBytes, tokenId=uuid.uuid4()),
                    ),
                    status=status,
                    code=code,
                    retryable=retryable,
                )

                # Flow Server's answer after the fetch, not the gateway's own.
                self.assertGreater(len(self.submitCalls.requests), callsBefore)
                self.assertEqual(self.jobArtifactFetcher.calls[-1][1], f"refused-{index}")
                if status != 503:
                    self.assertIn(outcome.name, error["message"])

        # The controller verifies the token before it asks LORe.
        jobArtifact = self._jobArtifact(jobName="foreign-key")
        self._scriptFetched(jobArtifact, dagBytes)
        fetchesBefore = len(self.jobArtifactFetcher.calls)
        foreignToken = self.harness.mintCapabilityToken(
            submission_hash=jobSubmissionHashHex(
                serialized_dag=dagBytes, operator_init_args_overrides=None
            ),
            service_principals=[self.defaultIdentity],
            owner=DEFAULT_OWNER,
            signing_key=self.harness.foreignKey,
        )
        error = self.assertEnvelope(
            await self._async_submit(self._referenceBody(jobArtifact), token=foreignToken),
            status=403,
            code="PERMISSION_DENIED",
            retryable=False,
        )
        self.assertIn("REJECTED_TOKEN", error["message"])
        self.assertEqual(len(self.jobArtifactFetcher.calls), fetchesBefore)

        # A `fake`-authority cluster's fixed token is opaque: Flow Server
        # refuses the reference, naming submission by value, before any fetch.
        fixedToken = base64.urlsafe_b64encode(os.urandom(32)).rstrip(b"=").decode("ascii")
        callsBefore = len(self.submitCalls.requests)
        error = self.assertEnvelope(
            await self._async_submit(
                self._referenceBody(self._jobArtifact(jobName="fake-cluster")), token=fixedToken
            ),
            status=409,
            code="FAILED_PRECONDITION",
            retryable=False,
        )
        self.assertIn("submit by value", error["message"])
        self.assertEqual(len(self.submitCalls.requests), callsBefore + 1)
        self.assertEqual(len(self.jobArtifactFetcher.calls), fetchesBefore)

        self.assertEqual(await self._async_jobRowCount(), rowsBefore)

    async def test_startStartsACreatedJobWithTheDebugHoldItIsGiven(self) -> None:
        cases = (
            ("no body", None, (False, None)),
            ("a 30 s hold", {"debug_hold_seconds": 30}, (True, 30)),
            ("an indefinite hold", {"debug_hold_seconds": 0}, (True, 0)),
            # An older client's enable_debug alone: held indefinitely (§9.2).
            ("enable_debug alone", {"enable_debug": True}, (True, 0)),
            ("an explicit null hold", {"debug_hold_seconds": None}, (False, None)),
        )
        for index, (name, startBody, expectedColumns) in enumerate(cases):
            with self.subTest(case=name):
                dagBytes = self._dagBytes(linkName=f"link-start-{index}")
                submitted = await self._async_submit(
                    self._body(dagBytes, appId=f"start-{index}"),
                    token=self._mintToken(dagBytes, tokenId=uuid.uuid4()),
                )
                jobId = submitted.json()["job_id"]
                await self._async_waitForStatus(jobId, "CREATED")

                started = await self._async_start(jobId, startBody)

                self.assertEqual(started.status_code, 200, started.text)
                self.assertEqual(started.json(), {"job_id": jobId})
                access = self.lastAccessRecord()
                self.assertEqual(
                    (access.route, access.status, access.job_id),
                    ("/v1/jobs/{job_id}:start", 200, jobId),
                )
                await self._async_waitForStatus(jobId, "STARTED")
                self.assertEqual(await self._async_debugColumns(jobId), expectedColumns)

    async def test_aRefusedStartNeverReachesFlowServer(self) -> None:
        dagBytes = self._dagBytes()
        submitted = await self._async_submit(
            self._body(dagBytes), token=self._mintToken(dagBytes, tokenId=uuid.uuid4())
        )
        jobId = submitted.json()["job_id"]
        await self._async_waitForStatus(jobId, "CREATED")
        for body in ({"debug_hold_seconds": -1}, {"debug_hold_seconds": "30"}, {"hold": 30}):
            with self.subTest(body=body):
                self.assertEnvelope(
                    await self._async_start(jobId, body),
                    status=400,
                    code="INVALID_ARGUMENT",
                    retryable=False,
                )
        self.assertEqual(self.startCalls.calls, 0)
        self.assertEqual(await self._async_getStatus(uuid.UUID(jobId)), "CREATED")

        # Flow Server's own refusals pass through, its message unchanged: it
        # answers an unknown job and one already started alike, "not startable".
        self.assertEqual((await self._async_start(jobId)).status_code, 200)
        await self._async_waitForStatus(jobId, "STARTED")
        for target in (str(uuid.uuid4()), jobId):
            error = self.assertEnvelope(
                await self._async_start(target),
                status=409,
                code="FAILED_PRECONDITION",
                retryable=False,
            )
            self.assertIn("not startable", error["message"])

    async def test_deleteRefusesAnActiveJobAndRemovesACancelledOne(self) -> None:
        dagBytes = self._dagBytes()
        jobId = await self._async_submitAndStart(
            self._body(dagBytes), token=self._mintToken(dagBytes, tokenId=uuid.uuid4())
        )

        active = await self.http.post(f"/v1/jobs/{jobId}:delete")
        self.assertEnvelope(active, status=409, code="FAILED_PRECONDITION", retryable=False)
        self.assertEqual(await self._async_jobRowCountFor(jobId), 1)

        cancelled = await self.http.post(f"/v1/jobs/{jobId}:cancel")
        self.assertEqual(cancelled.status_code, 200, cancelled.text)
        await self._async_waitForStatus(jobId, "CANCELLED")
        self.logs.records.clear()

        deleted = await self.http.post(f"/v1/jobs/{jobId}:delete")

        self.assertEqual(deleted.status_code, 200, deleted.text)
        self.assertEqual(deleted.json(), {"job_id": jobId})
        (access,) = [r for r in self.logs.records if r.name == _ACCESS_LOGGER]
        self.assertEqual((access.route, access.job_id), ("/v1/jobs/{job_id}:delete", jobId))
        self.assertEqual(await self._async_jobRowCountFor(jobId), 0)
        self.assertEnvelope(
            await self.http.get(f"/v1/jobs/{jobId}"), status=404, code="NOT_FOUND", retryable=False
        )
        self.assertEnvelope(
            await self.http.post(f"/v1/jobs/{jobId}:delete"),
            status=404,
            code="NOT_FOUND",
            retryable=False,
        )

    async def test_aStartPastTheCallersDeadlineIsNotCancelled(self) -> None:
        # The operator launch inside StartJob is held past the caller's
        # deadline. Were the deadline to cancel the sent StartJob, Flow Server
        # would abandon the launch with its starter claim still held for the
        # 180 s start lease: the job would stay CREATED.
        dagBytes = self._dagBytes()
        submitted = await self._async_submit(
            self._body(dagBytes), token=self._mintToken(dagBytes, tokenId=uuid.uuid4())
        )
        jobId = submitted.json()["job_id"]
        await self._async_waitForStatus(jobId, "CREATED")
        self.launchGate.close()

        # The gate holds StartJob, so the deadline only has to outlast reaching it.
        timedOut = await self.http.post(
            f"/v1/jobs/{jobId}:start",
            headers={"X-Lumesof-Timeout-Ms": str(_GATED_DEADLINE_MS)},
            timeout=_CLIENT_TIMEOUT_SECONDS,
        )

        error = self.assertEnvelope(timedOut, status=504, code="DEADLINE_EXCEEDED", retryable=True)
        self.assertIn("may still complete", error["message"])
        # The deadline ran out inside StartJob.
        self.assertTrue(self.launchGate.entered.is_set())
        self.assertEqual(await self._async_getStatus(uuid.UUID(jobId)), "CREATED")

        # No further request: the StartJob the timed-out request sent finishes.
        self.launchGate.open()
        await self._async_waitForStatus(jobId, "STARTED")
        self.assertEqual(self.startCalls.calls, 1)

    async def test_aSubmitPastTheCallersDeadlineIsNotCancelled(self) -> None:
        # The Security Controller's answer to the admission is held past the
        # caller's deadline. Were the deadline to cancel the sent SubmitJob,
        # Flow Server would drop it between admission and insert: the token
        # burnt, no job row, and every retry refused "being admitted ... not
        # persisted yet".
        self.admissionGate.close()
        dagBytes = self._dagBytes()
        token = self._mintToken(dagBytes, tokenId=uuid.uuid4())

        # The gate holds the admission, so the deadline only has to outlast reaching it.
        timedOut = await self._async_submit(
            self._body(dagBytes), token=token, timeoutMs=_GATED_DEADLINE_MS
        )

        error = self.assertEnvelope(
            timedOut, status=504, code="DEADLINE_EXCEEDED", retryable=True
        )
        self.assertIn("may still complete", error["message"])
        self.assertTrue(self.admissionGate.entered.is_set())
        self.assertEqual(await self._async_jobRowCount(), 0)

        # No further request: the SubmitJob the timed-out request sent inserts the job.
        self.admissionGate.open()

        async def async_persisted() -> bool:
            return await self._async_jobRowCount() == 1

        await self._async_waitFor(async_persisted)
        retry = await self._async_submit(self._body(dagBytes), token=token)
        self.assertEqual(retry.status_code, 200, retry.text)
        self.assertEqual(retry.json()["state"], "SUBMITTED")
        self.assertEqual(await self._async_jobRowCount(), 1)

    async def test_readyzFollowsFlowServer(self) -> None:
        self.assertEqual((await self.http.get("/readyz")).status_code, 200)
        await self._async_stopFlowGrpcServer()
        self.assertEnvelope(
            await self.http.get("/readyz"), status=503, code="UNAVAILABLE", retryable=True
        )
        self.assertEnvelope(
            await self.http.get("/v1/jobs"), status=503, code="UNAVAILABLE", retryable=True
        )


_substratePb2 = flow_server_test_module.opnet_server_module.opnet_substrate_pb2
_substrateGrpc = flow_server_test_module.opnet_server_module.opnet_substrate_grpc


_BRAFT_UUID = re.compile(
    r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}"
)


def _isUuid(value: str) -> bool:
    """Whether braft's `isValidUuid` accepts `value`: exactly 36 characters,
    hyphens at offsets 8, 13, 18 and 23, ASCII hex digits (either case)
    everywhere else. A hyphenless, braced or `urn:uuid:` form, all of which
    `uuid.UUID` parses, is refused."""
    return _BRAFT_UUID.fullmatch(value) is not None


class _SubstrateNode(flow_server_test_module._FakeSubstrateNodeService):
    """Flow Server's fake substrate node, holding producer connections as braft does.

    The base fake accepts an enqueue to any connection. This one answers as
    braft does: `AddProducer` hands out a UUID connection id; an enqueue to a
    connection id that is not a UUID is `INVALID_ARGUMENT` "connection_id must
    be a valid UUID" (braft's node service validates it first), to a UUID it
    does not hold `NOT_FOUND` "connection_id does not exist" (braft's
    `deterministic_multi_queue`), and it is accepted only on a producer
    connection `AddProducer` issued and whose job has not been deleted;
    `DeleteJobId` with `cascade` (see `_SubstrateManager`) drops the job's
    connections, as it erases braft's bindings. Every accepted message is
    recorded with its connection, and its message id in `storedMessageIds`:
    what reached the job's injector link.

    An enqueue repeating a message id already accepted on its connection is
    answered `ALREADY_EXISTS` "message_id already exists: <id>" and recorded
    nothing: the sync client resends the same message id after an attempt whose
    outcome it lost. The fake dedupes per producer connection; braft's
    `DeterministicQueue` dedupes per queue, which is the same set here because
    each link these tests enqueue to has one producer connection. Tombstone eviction (braft's
    "message_id already tombstoned") is not modelled.
    """

    def __init__(self) -> None:
        super().__init__()
        #: Live producer connection ID -> the substrate job it belongs to.
        self.liveProducers: dict[str, str] = {}
        self.enqueued: list[tuple[str, opnet_types_pb2.OpNetMessage]] = []
        #: The message ID each entry of `enqueued` was stored under, in order.
        self.storedMessageIds: list[str] = []
        #: Connection ID -> the message IDs it has accepted.
        self.acceptedMessageIds: dict[str, set[str]] = {}

    async def AddProducer(self, stream) -> None:  # type: ignore[override]
        request = await stream.recv_message()
        key = (request.node_id, request.link_ref, request.port_name)
        handle = self._producerHandles.get(key)
        if handle is None:
            handle = str(uuid.uuid4())
            self._producerHandles[key] = handle
        self.liveProducers[handle] = request.job_id
        await stream.send_message(
            _substratePb2.OpNetSubstrateAddProducerResponse(
                result=self._buildResult(_substratePb2.OPNET_SUBSTRATE_RESULT_CODE_OK),
                producer_handle=handle,
            )
        )

    def forgetJob(self, jobId: str) -> None:
        for handle in [h for h, job in self.liveProducers.items() if job == jobId]:
            del self.liveProducers[handle]

    async def DataPlaneStream(self, stream) -> None:  # type: ignore[override]
        while True:
            request = await stream.recv_message()
            if request is None:
                break
            response = _substratePb2.OpNetSubstrateDataPlaneResponse(request_id=request.request_id)
            operation = request.WhichOneof("operation")
            if operation == "hello":
                response.hello.CopyFrom(_substratePb2.OpNetSubstrateDataPlaneHelloResponse())
            elif operation == "enqueue":
                connectionId = request.enqueue.connection_id
                if not _isUuid(connectionId):
                    response.result.CopyFrom(
                        self._buildResult(
                            _substratePb2.OPNET_SUBSTRATE_RESULT_CODE_INVALID_ARGUMENT,
                            "connection_id must be a valid UUID",
                        )
                    )
                elif (
                    connectionId in self.liveProducers
                    and request.enqueue.message.message_id
                    in self.acceptedMessageIds.get(connectionId, set())
                ):
                    response.result.CopyFrom(
                        self._buildResult(
                            _substratePb2.OPNET_SUBSTRATE_RESULT_CODE_ALREADY_EXISTS,
                            f"message_id already exists: {request.enqueue.message.message_id}",
                        )
                    )
                elif connectionId in self.liveProducers:
                    self.acceptedMessageIds.setdefault(connectionId, set()).add(
                        request.enqueue.message.message_id
                    )
                    self.storedMessageIds.append(request.enqueue.message.message_id)
                    self.enqueued.append(
                        (
                            connectionId,
                            opnet_types_pb2.OpNetMessage.FromString(
                                request.enqueue.message.payload
                            ),
                        )
                    )
                    response.result.CopyFrom(
                        self._buildResult(_substratePb2.OPNET_SUBSTRATE_RESULT_CODE_OK)
                    )
                else:
                    response.result.CopyFrom(
                        self._buildResult(
                            _substratePb2.OPNET_SUBSTRATE_RESULT_CODE_NOT_FOUND,
                            f"connection_id does not exist: {hashlib.sha256(connectionId.encode()).hexdigest()[:8]}",
                        )
                    )
            elif operation == "dequeue":
                response.result.CopyFrom(
                    self._buildResult(_substratePb2.OPNET_SUBSTRATE_RESULT_CODE_NOT_FOUND)
                )
            else:
                response.result.CopyFrom(
                    self._buildResult(_substratePb2.OPNET_SUBSTRATE_RESULT_CODE_OK)
                )
            await stream.send_message(response)


class _SubstrateManager(flow_server_test_module._FakeSubstrateManagerService):
    """Flow Server's fake substrate manager; a cascading `DeleteJobId` reaches `node`."""

    node: _SubstrateNode | None = None

    def _handleDeleteJobId(self, request):
        response = super()._handleDeleteJobId(request)
        if request.cascade and self.node is not None:
            self.node.forgetJob(request.job_id)
        return response


class _CountingCall:
    """A Flow Server servicer method, counted, optionally held at `gate`; its behaviour unchanged."""

    def __init__(self, method, gate: _Gate | None = None) -> None:
        self._method = method
        self._gate = gate
        self.calls = 0

    async def __call__(self, stream) -> None:
        self.calls += 1
        if self._gate is not None:
            await self._gate.async_pass()
        await self._method(stream)


class _GatedOpnetInject:
    """OpNet Manager's real inject step, counted, held at `gate` and optionally failed.

    grpclib binds each RPC handler when the fixtures build their `Server`, so
    the real `InjectMessageIntoLink` cannot be replaced afterwards; it calls
    `_async_injectMessageIntoLink` through the instance, and that is what this
    wraps. The real handler still receives and validates the request; with
    `raises` set, the error leaves it as its gRPC status, as any error that
    handler raises does. `messageIds` records, per call, the `message_id` the
    handler accepted from the request and passed on.
    """

    def __init__(self, method, gate: _Gate) -> None:
        self._method = method
        self._gate = gate
        self.calls = 0
        self.messageIds: list[str] = []
        self.raises: GRPCError | None = None

    async def __call__(self, **kwargs):
        self.calls += 1
        self.messageIds.append(kwargs["message_id"])
        await self._gate.async_pass()
        if self.raises is not None:
            raise self.raises
        return await self._method(**kwargs)


class _ManualClock:
    """The app resolution cache's clock, advanced only by the test."""

    def __init__(self) -> None:
        self.now = 1000.0

    def __call__(self) -> float:
        return self.now


class InjectThroughTheGatewayTest(JobsThroughTheGatewayTest):
    """`POST /v1/apps/{app_id}:inject` against a real Flow Server and a real OpNet Manager.

    Everything `JobsThroughTheGatewayTest` stands up, plus: the gateway under
    test dials the real `OpNetManagerService` the Flow Server fixtures serve
    on a UDS (`opnet_server_substrate`, over the flow schema's in-memory
    PostgreSQL), so `InjectMessageIntoLink` resolves the job's injector link
    in OpNet's own tables. Behind OpNet, the substrate is Flow Server's fake
    made to hold connections as braft does (`_SubstrateNode`): it is how a
    test sees the messages reach the link, and how teardown makes OpNet
    answer `Result(ok=False)`.

    Flow Server's `GetJobIngressLinkRefByAppId` (the app's resolution),
    `GetJobInjectionMetadata` and `InjectMessage` are counted where grpclib
    dispatches them, without changing what they do.
    """

    async def asyncSetUp(self) -> None:
        original = (
            flow_server_test_module._FakeSubstrateManagerService,
            flow_server_test_module._FakeSubstrateNodeService,
        )
        flow_server_test_module._FakeSubstrateManagerService = _SubstrateManager
        flow_server_test_module._FakeSubstrateNodeService = _SubstrateNode
        try:
            await super().asyncSetUp()
        finally:
            (
                flow_server_test_module._FakeSubstrateManagerService,
                flow_server_test_module._FakeSubstrateNodeService,
            ) = original
        self.substrateNode: _SubstrateNode = self._substrate_node_service
        self._substrate_manager_service.node = self.substrateNode

        self.resolveCalls = _CountingCall(self.flowServer.async_getJobIngressLinkRefByAppId)
        self.flowServer.async_getJobIngressLinkRefByAppId = self.resolveCalls
        self.metadataGate = _Gate()
        self.metadataCalls = _CountingCall(
            self.flowServer.async_getJobInjectionMetadata, self.metadataGate
        )
        self.flowServer.async_getJobInjectionMetadata = self.metadataCalls
        self.flowInjectCalls = _CountingCall(self.flowServer.async_injectMessage)
        self.flowServer.async_injectMessage = self.flowInjectCalls
        self.submitCalls = _CountingCall(self.flowServer.async_submitJob)
        self.flowServer.async_submitJob = self.submitCalls

        self.opnetGate = _Gate()
        self.opnetInject = _GatedOpnetInject(
            self._opnet_manager_service._async_injectMessageIntoLink, self.opnetGate
        )
        self._opnet_manager_service._async_injectMessageIntoLink = self.opnetInject

        self.injectGateway = await self._async_startInjectGateway()
        self.injectHttp = self.injectGateway.http

    async def asyncTearDown(self) -> None:
        self.metadataGate.open()
        self.opnetGate.open()
        await super().asyncTearDown()

    async def _async_startInjectGateway(
        self,
        *,
        opnetManagerTarget: str | None = None,
        appResolutionCacheEntries: int = 10000,
        appResolutionTtlSeconds: float = 30.0,
        appResolutionClock=time.monotonic,
        maxRequestBodyBytes: int = 64 * 1024 * 1024,
        opnetInjectTimeoutSeconds: float | None = None,
        appResolutionReadSeconds: float = SHARED_READ_SECONDS,
        clusterId: uuid.UUID | None = None,
        requestHoldSeconds: float = REQUEST_HOLD_SECONDS,
    ) -> ClusterApiServer:
        config = buildConfig(
            clusterId=clusterId if clusterId is not None else self.cluster_id,
            flowServerTarget=f"unix://{self.flowSocketPath}",
            opnetManagerTarget=(
                opnetManagerTarget
                if opnetManagerTarget is not None
                else f"unix://{self._opnet_uds_path}"
            ),
            appResolutionCacheEntries=appResolutionCacheEntries,
            appResolutionTtlSeconds=appResolutionTtlSeconds,
            maxRequestBodyBytes=maxRequestBodyBytes,
        )
        gateway = ClusterApiServer(
            config,
            createApp(
                config,
                opnetInjectTimeoutSeconds=opnetInjectTimeoutSeconds,
                appResolutionClock=appResolutionClock,
                appResolutionReadSeconds=appResolutionReadSeconds,
                requestHoldSeconds=requestHoldSeconds,
            ),
        )
        self._gateways.append(gateway)
        await gateway.async_start()
        return gateway

    # ------------------------------------------------------------- helpers

    async def _async_startedJob(
        self, dagBytes: bytes | None = None, *, appId: str = ""
    ) -> tuple[str, str]:
        """A started asynchronous job: its job id and the app id it holds."""
        dagBytes = dagBytes if dagBytes is not None else self._dagBytes()
        appId = appId or f"inject-{uuid.uuid4().hex[:8]}"
        jobId = await self._async_submitAndStart(
            self._body(dagBytes, appId=appId), token=self._mintToken(dagBytes, tokenId=uuid.uuid4())
        )
        return jobId, appId

    async def _async_cancelAndWait(self, jobId: str) -> None:
        """Cancel through the gateway; Flow Server's create loop finalizes it through teardown."""
        cancelled = await self.injectHttp.post(f"/v1/jobs/{jobId}:cancel")
        self.assertEqual(cancelled.status_code, 200, cancelled.text)
        await self._async_waitForStatus(jobId, "CANCELLED")

    async def _async_storedInjectorLinkRef(self, jobId: str) -> str:
        """The job's injector link ref, the handle an inject names (design §12)."""
        async with self.Session() as session:
            return (
                await session.execute(
                    select(TabFlowJobs.bridge_ingress_link_ref).where(
                        TabFlowJobs.id == uuid.UUID(jobId)
                    )
                )
            ).scalar_one()

    @staticmethod
    def _injectBody(payload: bytes, **overrides) -> dict:
        """An inject body; a keyed one carries a `timeout_ms` no inject reaches, unless given."""
        body = {
            "payload_base64": base64.b64encode(payload).decode("ascii"),
            "payload_type_url": "lumecode.test.Message",
        }
        if overrides.get("idempotency_key") is not None:
            body["timeout_ms"] = _KEYED_TIMEOUT_MS
        body.update(overrides)
        return body

    async def _async_inject(
        self, appId: str, body: dict, *, http: httpx.AsyncClient | None = None
    ) -> httpx.Response:
        return await (http or self.injectHttp).post(
            f"/v1/apps/{appId}:inject", json=body, timeout=_CLIENT_TIMEOUT_SECONDS
        )

    def _messagesOn(self, connectionId: str) -> list[opnet_types_pb2.OpNetMessage]:
        return [m for c, m in self.substrateNode.enqueued if c == connectionId]

    async def _async_enqueueOnTheNode(self, connectionId: str):
        """One enqueue sent straight to the fake substrate node; its result."""
        channel = Channel(path=self._substrate_node_uds_path)
        try:
            stub = _substrateGrpc.OpNetSubstrateNodeServiceStub(channel)
            async with stub.DataPlaneStream.open() as stream:
                await stream.send_message(
                    _substratePb2.OpNetSubstrateDataPlaneRequest(
                        request_id="direct",
                        enqueue=_substratePb2.OpNetSubstrateEnqueueRequest(
                            connection_id=connectionId
                        ),
                    )
                )
                response = await stream.recv_message()
                await stream.end()
            return response.result
        finally:
            channel.close()

    # --------------------------------------------------------------- tests

    async def test_injectsByAppIdReachTheLinkWithOneResolutionAndNoFlowInject(self) -> None:
        jobId, appId = await self._async_startedJob()
        payloads = [f"message-{i}-payload-zq8".encode() for i in range(6)]
        traceIds = []
        for payload in payloads:
            response = await self._async_inject(appId, self._injectBody(payload))
            self.assertEqual(response.status_code, 200, response.text)
            self.assertEqual(set(response.json()), {"accepted", "trace_id"})
            self.assertIs(response.json()["accepted"], True)
            generated = response.json()["trace_id"]
            self.assertEqual(str(uuid.UUID(generated)), generated)
            # The job id is internal: no data-plane answer names it.
            self.assertNotIn(jobId, response.text)
            traceIds.append(generated)
        self.assertEqual(len(set(traceIds)), len(traceIds))

        # Resolved once (within the TTL), and Flow Server's own inject unused.
        self.assertEqual(self.resolveCalls.calls, 1)
        self.assertEqual(self.metadataCalls.calls, 1)
        self.assertEqual(self.flowInjectCalls.calls, 0)
        # Every message, in order, on the one producer connection OpNet holds
        # for the job's injector link.
        (connectionId,) = {c for c, _ in self.substrateNode.enqueued}
        self.assertIn(connectionId, self.substrateNode.liveProducers)
        # The fake checks a connection id as braft does: the live handle
        # without its hyphens is not a UUID; upper-cased it is one braft
        # accepts, but not a connection it holds.
        hyphenless = await self._async_enqueueOnTheNode(connectionId.replace("-", ""))
        self.assertEqual(
            (hyphenless.code, hyphenless.message),
            (
                _substratePb2.OPNET_SUBSTRATE_RESULT_CODE_INVALID_ARGUMENT,
                "connection_id must be a valid UUID",
            ),
        )
        upperCased = await self._async_enqueueOnTheNode(connectionId.upper())
        self.assertEqual(upperCased.code, _substratePb2.OPNET_SUBSTRATE_RESULT_CODE_NOT_FOUND)
        delivered = self._messagesOn(connectionId)
        self.assertEqual([m.payload for m in delivered], payloads)
        self.assertEqual([m.message_context.trace_id for m in delivered], traceIds)
        # Each message is stored under the id the gateway chose for its
        # request: a canonical UUID, a fresh one per request.
        self.assertEqual(self.substrateNode.storedMessageIds, self.opnetInject.messageIds)
        for messageId in self.substrateNode.storedMessageIds:
            self.assertEqual(str(uuid.UUID(messageId)), messageId)
        self.assertEqual(len(set(self.substrateNode.storedMessageIds)), len(payloads))
        for message in delivered:
            self.assertEqual(message.payload_type.type_url, "lumecode.test.Message")
            self.assertEqual(
                message.payload_type.serialization_format, opnet_types_pb2.OpNetPayloadType.PROTO
            )
            self.assertEqual(list(message.message_context.bridge_link_refs), [])

        access = self.lastAccessRecord()
        self.assertEqual(
            (access.route, access.status, access.job_id, access.trace_id),
            ("/v1/apps/{app_id}:inject", 200, jobId, traceIds[-1]),
        )

    async def test_theJobRoutesNoLongerInject(self) -> None:
        jobId, _ = await self._async_startedJob()
        for verb in ("inject", "invoke"):
            with self.subTest(verb=verb):
                response = await self.injectHttp.post(
                    f"/v1/jobs/{jobId}:{verb}", json=self._injectBody(b"old")
                )
                self.assertEnvelope(response, status=404, code="NOT_FOUND", retryable=False)
        self.assertEqual(self.substrateNode.enqueued, [])

    async def test_concurrentFirstInjectsShareOneResolution(self) -> None:
        _, appId = await self._async_startedJob()
        self.metadataGate.close()
        requests = [
            asyncio.create_task(self._async_inject(appId, self._injectBody(f"c{i}".encode())))
            for i in range(5)
        ]
        await asyncio.wait_for(self.metadataGate.entered.wait(), timeout=30)
        # Every request is in the gateway, waiting on the resolution, before it answers.
        await asyncio.sleep(0.5)
        self.metadataGate.open()
        responses = await asyncio.gather(*requests)
        for response in responses:
            self.assertEqual(response.status_code, 200, response.text)
        self.assertEqual(self.resolveCalls.calls, 1)
        self.assertEqual(self.metadataCalls.calls, 1)
        self.assertEqual(len(self.substrateNode.enqueued), 5)

    async def test_afterCancelAndTeardownTheAppHasNoJob(self) -> None:
        jobId, appId = await self._async_startedJob()
        accepted = await self._async_inject(appId, self._injectBody(b"before-cancel"))
        self.assertEqual(accepted.status_code, 200, accepted.text)
        self.assertEqual(self.resolveCalls.calls, 1)

        await self._async_cancelAndWait(jobId)
        self.assertEqual(self.substrateNode.liveProducers, {})

        # The cached resolution still names the cancelled job: OpNet refuses
        # (`Result(ok=False)`), the entry is invalidated, and the fresh
        # resolution finds no active job for the app.
        refused = await self._async_inject(appId, self._injectBody(b"after-teardown"))
        self.assertEnvelope(refused, status=404, code="JOB_NOT_FOUND", retryable=False)
        self.assertEqual(self.opnetInject.calls, 2)
        self.assertEqual(self.resolveCalls.calls, 2)
        self.assertEqual(len(self.substrateNode.enqueued), 1)

        # Absence is not cached: the next inject resolves again.
        again = await self._async_inject(appId, self._injectBody(b"again"))
        self.assertEnvelope(again, status=404, code="JOB_NOT_FOUND", retryable=False)
        self.assertEqual(self.resolveCalls.calls, 3)
        self.assertEqual(self.opnetInject.calls, 2)
        self.assertEqual(self.flowInjectCalls.calls, 0)

    async def test_aNewJobOnTheAppIdIsReachedOnceTheCachedOneFails(self) -> None:
        oldJobId, appId = await self._async_startedJob()
        first = await self._async_inject(appId, self._injectBody(b"to-old-job"))
        self.assertEqual(first.status_code, 200, first.text)
        ((oldConnection, _),) = self.substrateNode.enqueued
        self.assertEqual(self.resolveCalls.calls, 1)

        # The old job ends and a new one takes its app id, within the TTL: the
        # gateway's cached resolution still names the old job.
        await self._async_cancelAndWait(oldJobId)
        newJobId, _ = await self._async_startedJob(
            self._dagBytes(linkName="link-new"), appId=appId
        )
        self.assertNotEqual(newJobId, oldJobId)

        second = await self._async_inject(appId, self._injectBody(b"to-new-job"))

        # The call with the cached entry failed (OpNet: the old link is gone),
        # invalidated it, and the one retry reached the new job.
        self.assertEqual(second.status_code, 200, second.text)
        self.assertEqual(self.resolveCalls.calls, 2)
        self.assertEqual(self.opnetInject.calls, 3)
        newConnection, delivered = self.substrateNode.enqueued[-1]
        self.assertEqual(delivered.payload, b"to-new-job")
        self.assertNotEqual(newConnection, oldConnection)
        self.assertIn(newConnection, self.substrateNode.liveProducers)
        self.assertEqual(self.lastAccessRecord().job_id, newJobId)

        # The fresh resolution is cached in turn.
        third = await self._async_inject(appId, self._injectBody(b"again"))
        self.assertEqual(third.status_code, 200, third.text)
        self.assertEqual(self.resolveCalls.calls, 2)

    async def test_aRetryOnAFreshResolutionResendsTheSameMessageId(self) -> None:
        oldJobId, appId = await self._async_startedJob()
        first = await self._async_inject(appId, self._injectBody(b"to-old-job"))
        self.assertEqual(first.status_code, 200, first.text)
        await self._async_cancelAndWait(oldJobId)
        await self._async_startedJob(self._dagBytes(linkName="link-new"), appId=appId)

        # One HTTP request: its cached resolution names the old job, OpNet
        # refuses (`Result(ok=False)`), and the retry reaches the new job.
        retried = await self._async_inject(appId, self._injectBody(b"to-new-job"))

        self.assertEqual(retried.status_code, 200, retried.text)
        self.assertEqual(self.resolveCalls.calls, 2)
        firstId, refusedId, retryId = self.opnetInject.messageIds
        # Both attempts of the one request name the same id, and the message
        # is stored under it; the earlier request had its own.
        self.assertEqual(refusedId, retryId)
        self.assertNotEqual(firstId, retryId)
        self.assertEqual(self.substrateNode.storedMessageIds, [firstId, retryId])
        self.assertEqual(self.substrateNode.enqueued[-1][1].payload, b"to-new-job")

    def _derivedId(self, jobId: str, key: str) -> str:
        return deriveMessageId(clusterId=str(self.cluster_id), jobId=jobId, idempotencyKey=key)

    async def test_aRepeatedIdempotencyKeyIsStoredOnceAndAnsweredOkEachTime(self) -> None:
        jobId, appId = await self._async_startedJob()

        first = await self._async_inject(
            appId, self._injectBody(b"first-write", idempotency_key="order-7")
        )
        # The same key again, with another payload: the first write wins.
        repeated = await self._async_inject(
            appId, self._injectBody(b"second-write", idempotency_key="order-7")
        )

        self.assertEqual(first.status_code, 200, first.text)
        self.assertEqual(repeated.status_code, 200, repeated.text)
        self.assertTrue(repeated.json()["accepted"])
        expectedId = self._derivedId(jobId, "order-7")
        # Both requests named the id derived from the key and the job; the
        # substrate stored it once, with the first payload.
        self.assertEqual(self.opnetInject.messageIds, [expectedId, expectedId])
        self.assertEqual(self.substrateNode.storedMessageIds, [expectedId])
        self.assertEqual([m.payload for _, m in self.substrateNode.enqueued], [b"first-write"])
        # Both 200s name the one stored message's trace, derived like its id.
        storedTraceIds = [m.message_context.trace_id for _, m in self.substrateNode.enqueued]
        self.assertEqual(
            storedTraceIds,
            [deriveTraceId(clusterId=str(self.cluster_id), jobId=jobId, idempotencyKey="order-7")],
        )
        self.assertEqual(first.json()["trace_id"], storedTraceIds[0])
        self.assertEqual(repeated.json()["trace_id"], storedTraceIds[0])

    async def test_differentIdempotencyKeysAreDifferentMessages(self) -> None:
        jobId, appId = await self._async_startedJob()

        traceIds = []
        for key, payload in (("order-1", b"one"), ("order-2", b"two")):
            response = await self._async_inject(
                appId, self._injectBody(payload, idempotency_key=key)
            )
            self.assertEqual(response.status_code, 200, response.text)
            traceIds.append(response.json()["trace_id"])

        self.assertNotEqual(traceIds[0], traceIds[1])
        self.assertEqual(
            [m.message_context.trace_id for _, m in self.substrateNode.enqueued], traceIds
        )

        self.assertEqual(
            self.substrateNode.storedMessageIds,
            [self._derivedId(jobId, "order-1"), self._derivedId(jobId, "order-2")],
        )
        self.assertEqual([m.payload for _, m in self.substrateNode.enqueued], [b"one", b"two"])

    async def test_theSameKeyOnANewJobOfTheAppIsANewMessage(self) -> None:
        oldJobId, appId = await self._async_startedJob()
        first = await self._async_inject(
            appId, self._injectBody(b"to-old-job", idempotency_key="order-9")
        )
        self.assertEqual(first.status_code, 200, first.text)
        await self._async_cancelAndWait(oldJobId)
        newJobId, _ = await self._async_startedJob(
            self._dagBytes(linkName="link-new"), appId=appId
        )

        # One request: its cached resolution names the old job, OpNet refuses,
        # and the retry on a fresh resolution reaches the new job.
        second = await self._async_inject(
            appId, self._injectBody(b"to-new-job", idempotency_key="order-9")
        )

        self.assertEqual(second.status_code, 200, second.text)
        oldId = self._derivedId(oldJobId, "order-9")
        newId = self._derivedId(newJobId, "order-9")
        self.assertNotEqual(oldId, newId)
        # The refused attempt was derived for the job it was sent to, the
        # retry for the job it reached.
        self.assertEqual(self.opnetInject.messageIds, [oldId, oldId, newId])
        self.assertEqual(self.substrateNode.storedMessageIds, [oldId, newId])
        self.assertEqual(
            [m.payload for _, m in self.substrateNode.enqueued], [b"to-old-job", b"to-new-job"]
        )

    async def test_withoutAKeyEveryInjectIsANewMessage(self) -> None:
        _, appId = await self._async_startedJob()

        traceIds = []
        for _ in range(2):
            response = await self._async_inject(appId, self._injectBody(b"same-payload"))
            self.assertEqual(response.status_code, 200, response.text)
            traceIds.append(response.json()["trace_id"])

        # Random traces, each the one its message was stored with.
        self.assertNotEqual(traceIds[0], traceIds[1])
        self.assertEqual(
            [m.message_context.trace_id for _, m in self.substrateNode.enqueued], traceIds
        )

        self.assertEqual(len(set(self.substrateNode.storedMessageIds)), 2)
        self.assertEqual(
            [m.payload for _, m in self.substrateNode.enqueued], [b"same-payload"] * 2
        )

    async def test_aKeyThatIsNotOneTo256BytesOfUtf8IsRefused(self) -> None:
        _, appId = await self._async_startedJob()
        badKeys = {
            "empty": "",
            "257 bytes": "k" * 257,
            # 129 characters, 258 bytes: the bound is on bytes, not characters.
            "258 bytes of two-byte characters": "é" * 129,
            "a number": 7,
            "an object": {"key": "k"},
        }
        for name, key in badKeys.items():
            with self.subTest(key=name):
                error = self.assertEnvelope(
                    await self._async_inject(
                        appId, self._injectBody(b"refused", idempotency_key=key)
                    ),
                    status=400,
                    code="INVALID_ARGUMENT",
                    retryable=False,
                )
                self.assertIn("idempotency_key", error["message"])
        # A lone surrogate, escaped in the JSON text, has no UTF-8 encoding.
        withSurrogate = json.dumps(self._injectBody(b"refused")).replace(
            "}", ', "idempotency_key": "\\ud800"}'
        )
        self.assertIn('"\\ud800"', withSurrogate)
        self.assertEnvelope(
            await self.injectHttp.post(
                f"/v1/apps/{appId}:inject",
                content=withSurrogate.encode("ascii"),
                headers={"content-type": "application/json"},
                timeout=_CLIENT_TIMEOUT_SECONDS,
            ),
            status=400,
            code="INVALID_ARGUMENT",
            retryable=False,
        )
        self.assertEqual(self.resolveCalls.calls, 0)
        self.assertEqual(self.opnetInject.calls, 0)

        # The bounds themselves are accepted: one byte, and 256 bytes in
        # 128 two-byte characters. An explicit null is no key.
        for key in ("k", "é" * 128, None):
            response = await self._async_inject(
                appId, self._injectBody(b"accepted", idempotency_key=key)
            )
            self.assertEqual(response.status_code, 200, response.text)
        self.assertEqual(len(self.substrateNode.enqueued), 3)

    async def test_anUnknownAppIsNotFoundAndTheAnswerIsNotCached(self) -> None:
        appId = f"later-{uuid.uuid4().hex[:8]}"
        missing = await self._async_inject(appId, self._injectBody(b"early"))
        error = self.assertEnvelope(missing, status=404, code="JOB_NOT_FOUND", retryable=False)
        self.assertEqual(error["message"], "no active job for this app")
        self.assertEqual(self.resolveCalls.calls, 1)
        self.assertEqual(self.metadataCalls.calls, 0)

        # A job submitted and started right after the 404 is found by the next call.
        jobId, _ = await self._async_startedJob(appId=appId)
        found = await self._async_inject(appId, self._injectBody(b"found"))
        self.assertEqual(found.status_code, 200, found.text)
        self.assertEqual(self.resolveCalls.calls, 2)
        self.assertEqual(self.lastAccessRecord().job_id, jobId)

    async def test_invalidAppIdsAreRefusedBeforeAnyRpc(self) -> None:
        await self._async_startedJob(appId="valid.app_id-1")
        resolvesBefore = self.resolveCalls.calls
        for name, segment in (
            ("a space", "has%20space"),
            ("129 characters", "a" * 129),
            ("a plus", "a+b"),
            ("a non-ASCII letter", "caf%C3%A9"),
            ("a tilde", "a~b"),
        ):
            for verb in ("inject", "invoke"):
                with self.subTest(case=name, verb=verb):
                    response = await self.injectHttp.post(
                        f"/v1/apps/{segment}:{verb}", json=self._injectBody(b"x")
                    )
                    error = self.assertEnvelope(
                        response, status=400, code="INVALID_ARGUMENT", retryable=False
                    )
                    self.assertIn("app_id", error["message"])
        self.assertEqual(self.resolveCalls.calls, resolvesBefore)
        self.assertEqual(self.opnetInject.calls, 0)
        # 128 characters of the pattern are an app id: looked up, not refused.
        longest = await self._async_inject("a" * 128, self._injectBody(b"x"))
        self.assertEnvelope(longest, status=404, code="JOB_NOT_FOUND", retryable=False)
        accepted = await self._async_inject("valid.app_id-1", self._injectBody(b"x"))
        self.assertEqual(accepted.status_code, 200, accepted.text)

    async def test_aSynchronousJobIsRefused(self) -> None:
        dagBytes = base64.b64decode(self._buildSerializedSynchronousDag())
        jobId, appId = await self._async_startedJob(dagBytes, appId="sync-app")
        self.assertTrue((await self._async_storedInjectorLinkRef(jobId) or "").strip())

        for expectedResolves in (1, 2):
            refused = await self._async_inject(appId, self._injectBody(b"sync"))
            error = self.assertEnvelope(
                refused, status=409, code="FAILED_PRECONDITION", retryable=False
            )
            self.assertEqual(error["message"], "job is not a running asynchronous job")
            # A refusal invalidates the entry it used: the app may have a new job.
            self.assertEqual(self.resolveCalls.calls, expectedResolves)
        self.assertEqual(self.substrateNode.enqueued, [])
        self.assertEqual(self.opnetInject.calls, 0)

    async def test_aJobNotYetStartedIsJobNotStartedRetryableAndNotCached(self) -> None:
        # With the create loop stopped the job stays SUBMITTED, so the start
        # cannot finish inside any bound.
        await self.flowServer.async_stopCreateLoop()
        dagBytes = self._dagBytes()
        token = self._mintToken(dagBytes, tokenId=uuid.uuid4())
        appId = "not-started-app"
        submitted = await self._async_submit(self._body(dagBytes, appId=appId), token=token)
        self.assertEqual(submitted.json()["state"], "SUBMITTED", submitted.text)
        jobId = submitted.json()["job_id"]

        for expectedResolves in (1, 2):
            refused = await self._async_inject(appId, self._injectBody(b"early"))
            error = self.assertEnvelope(refused, status=409, code="JOB_NOT_STARTED", retryable=True)
            self.assertEqual(error["message"], "the app's job is not started yet")
            self.assertNotIn(jobId, refused.text)
            self.assertEqual(self.resolveCalls.calls, expectedResolves)

        # CREATED is not started either.
        await self.flowServer.async_startCreateLoop()
        await self._async_waitForStatus(jobId, "CREATED")
        created = await self._async_inject(appId, self._injectBody(b"created"))
        self.assertEnvelope(created, status=409, code="JOB_NOT_STARTED", retryable=True)
        self.assertEqual(self.resolveCalls.calls, 3)

        # Once started, the same app accepts injects: nothing stale was kept.
        started = await self._async_start(jobId)
        self.assertEqual(started.status_code, 200, started.text)
        await self._async_waitForStatus(jobId, "STARTED")
        accepted = await self._async_inject(appId, self._injectBody(b"started"))
        self.assertEqual(accepted.status_code, 200, accepted.text)
        self.assertEqual(self.resolveCalls.calls, 4)
        self.assertEqual(self.opnetInject.calls, 1)

    async def test_theResolutionIsCachedForItsTtl(self) -> None:
        clock = _ManualClock()
        gateway = await self._async_startInjectGateway(
            appResolutionTtlSeconds=30.0, appResolutionClock=clock
        )
        _, appId = await self._async_startedJob()
        for name, advanceSeconds, expectedResolves in (
            ("first", 0.0, 1),
            ("within the TTL", 29.0, 1),
            ("at the TTL", 1.0, 2),
            ("within the new entry's TTL", 10.0, 2),
        ):
            with self.subTest(step=name):
                clock.now += advanceSeconds
                response = await self._async_inject(
                    appId, self._injectBody(b"ttl"), http=gateway.http
                )
                self.assertEqual(response.status_code, 200, response.text)
                self.assertEqual(self.resolveCalls.calls, expectedResolves)

    async def test_theCacheIsBoundedLeastRecentlyUsedFirstOut(self) -> None:
        small = await self._async_startInjectGateway(appResolutionCacheEntries=2)
        _, first = await self._async_startedJob()
        _, second = await self._async_startedJob(self._dagBytes(linkName="link-2"))
        _, third = await self._async_startedJob(self._dagBytes(linkName="link-3"))
        # Re-using `first` makes `second` the least recently used, though
        # `first` was cached before it: `third` evicts `second`, where a
        # first-in-first-out cache would evict `first`.
        for name, appId, expectedResolves in (
            ("first", first, 1),
            ("second", second, 2),
            ("first again", first, 2),
            ("third", third, 3),
            ("first, still cached", first, 3),
            ("second, resolved again", second, 4),
        ):
            response = await self._async_inject(appId, self._injectBody(b"x"), http=small.http)
            self.assertEqual(response.status_code, 200, response.text)
            self.assertEqual(self.resolveCalls.calls, expectedResolves, name)

    async def test_malformedInjectsAreRefusedBeforeFlowServer(self) -> None:
        small = self.injectGateway
        _, appId = await self._async_startedJob()
        withoutTypeUrl = self._injectBody(b"ok")
        del withoutTypeUrl["payload_type_url"]
        cases = {
            "bad base64": (self._injectBody(b"", payload_base64="%%%"), 400, "INVALID_ARGUMENT"),
            "missing type url": (withoutTypeUrl, 400, "INVALID_ARGUMENT"),
            "empty type url": (self._injectBody(b"ok", payload_type_url=""), 400, "INVALID_ARGUMENT"),
            "blank type url": (self._injectBody(b"ok", payload_type_url="  "), 400, "INVALID_ARGUMENT"),
            "long type url": (
                self._injectBody(b"ok", payload_type_url="t" * 513),
                400,
                "INVALID_ARGUMENT",
            ),
            "unknown format": (
                self._injectBody(b"ok", payload_serialization_format="XML"),
                400,
                "INVALID_ARGUMENT",
            ),
            "unknown field": (
                self._injectBody(b"ok", bridge_link_refs=["braft://g/x"]),
                400,
                "INVALID_ARGUMENT",
            ),
            # The body is invoke's: no trace field, even a well-formed one.
            "trace id": (self._injectBody(b"ok", trace_id="trace-1"), 400, "INVALID_ARGUMENT"),
            "message context": (
                self._injectBody(b"ok", message_context={"trace_id": "t"}),
                400,
                "INVALID_ARGUMENT",
            ),
            "zero timeout": (self._injectBody(b"ok", timeout_ms=0), 400, "INVALID_ARGUMENT"),
            "string timeout": (self._injectBody(b"ok", timeout_ms="200"), 400, "INVALID_ARGUMENT"),
            # No absolute deadline: it would depend on the caller's clock
            # (design §9), so it is refused like any unknown field.
            "absolute deadline": (
                self._injectBody(b"ok", deadline_unix_ms=int(time.time() * 1000) + 60000),
                400,
                "INVALID_ARGUMENT",
            ),
            # Bounded, so the deadline arithmetic cannot overflow into a 500.
            "huge timeout": (
                self._injectBody(b"ok", timeout_ms=int("9" * 400)),
                400,
                "INVALID_ARGUMENT",
            ),
        }
        for name, (body, status, code) in cases.items():
            with self.subTest(case=name):
                error = self.assertEnvelope(
                    await self._async_inject(appId, body, http=small.http),
                    status=status,
                    code=code,
                    retryable=False,
                )
                if name == "trace id":
                    self.assertIn("trace_id", error["message"])
                if name == "absolute deadline":
                    self.assertIn("deadline_unix_ms", error["message"])
        self.assertEqual(self.resolveCalls.calls, 0)
        self.assertEqual(self.metadataCalls.calls, 0)

        # A payload, empty, every format, and invoke's whole body are accepted.
        for body in (
            self._injectBody(b"y" * 16),
            self._injectBody(b""),
            self._injectBody(b"{}", payload_serialization_format="JSON"),
            self._injectBody(
                b"c",
                payload_serialization_format="CUSTOM",
                timeout_ms=30000,
            ),
        ):
            response = await self._async_inject(appId, body, http=small.http)
            self.assertEqual(response.status_code, 200, response.text)
        self.assertEqual(
            [m.payload_type.serialization_format for _, m in self.substrateNode.enqueued],
            [
                opnet_types_pb2.OpNetPayloadType.PROTO,
                opnet_types_pb2.OpNetPayloadType.PROTO,
                opnet_types_pb2.OpNetPayloadType.JSON,
                opnet_types_pb2.OpNetPayloadType.CUSTOM,
            ],
        )

    async def test_anUnreachableOpnetManagerIsRetryable(self) -> None:
        _, appId = await self._async_startedJob()
        unreachable = await self._async_startInjectGateway(
            opnetManagerTarget=f"unix://{self.flowSocketPath}.no-opnet"
        )
        response = await self._async_inject(appId, self._injectBody(b"z"), http=unreachable.http)
        error = self.assertEnvelope(response, status=503, code="UNAVAILABLE", retryable=True)
        self.assertEqual(error["message"], "opnet manager unavailable")
        self.assertNotIn(self.flowSocketPath, response.text)
        # Not retried on a fresh resolution: the connection may have been
        # lost after OpNet accepted the message.
        self.assertEqual(self.resolveCalls.calls, 1)
        # OpNet is not a readiness dependency.
        self.assertEqual((await unreachable.http.get("/readyz")).status_code, 200)

    async def test_payloadsAndTheProducerHandleAreNeverLogged(self) -> None:
        # Every logger at DEBUG, so what keeps this green is that the gateway's
        # own records carry no secret, not that other components' loggers sit
        # above DEBUG. OpNet Manager's DEBUG records do name the producer
        # handle (`InjectMessageIntoLink`, `LUMESOF_LINK_REF`): that is OpNet's
        # own logging inside the cluster, not something the gateway emits, so
        # only the gateway's loggers are asserted on.
        root = logging.getLogger()
        self.addCleanup(root.setLevel, root.level)
        root.setLevel(logging.DEBUG)
        jobId, appId = await self._async_startedJob()
        producerHandle = (await self._async_storedInjectorLinkRef(jobId)).strip()
        self.assertTrue(producerHandle)
        payload = b"secret-payload-bytes-7f3k"
        self.logs.records.clear()

        accepted = await self._async_inject(appId, self._injectBody(payload))
        self.assertEqual(accepted.status_code, 200, accepted.text)
        capped = await self._async_startInjectGateway(maxRequestBodyBytes=4096)
        oversize = await self._async_inject(
            appId, self._injectBody(payload * 1000), http=capped.http
        )
        self.assertEqual(oversize.status_code, 413, oversize.text)

        await self.flowServer.async_stopCreateLoop()
        cancelled = await self.injectHttp.post(f"/v1/jobs/{jobId}:cancel")
        self.assertEqual(cancelled.status_code, 200, cancelled.text)
        await self.flowServer.async_startCreateLoop()
        await self._async_waitForStatus(jobId, "CANCELLED")
        self.logs.records.clear()
        # OpNet refuses the cached job's inject, and the fresh resolution
        # finds no active job.
        refused = await self._async_inject(appId, self._injectBody(payload))
        self.assertEqual(refused.status_code, 404, refused.text)

        for response in (accepted, oversize, refused):
            self.assertNotIn(producerHandle, response.text)
        self.assertNotLogged(
            payload.decode(),
            base64.b64encode(payload).decode("ascii"),
            repr(payload),
            producerHandle,
            # OpNet's own refusal; it is never passed on.
            "link no longer exists",
            loggerPrefix=_GATEWAY_LOGGER_PREFIX,
        )
        access = self.lastAccessRecord()
        self.assertEqual((access.status, access.job_id), (404, jobId))
        self.assertEqual(access.error_code, "JOB_NOT_FOUND")

    async def test_aClusterMismatchIsRefusedWithoutReachingOpnet(self) -> None:
        _, appId = await self._async_startedJob()
        # A gateway configured with another `--cluster-id`: Flow Server still
        # answers its own cluster.
        misconfigured = await self._async_startInjectGateway(clusterId=uuid.uuid4())
        for expectedResolves in (1, 2, 3):
            refused = await self._async_inject(
                appId, self._injectBody(b"elsewhere"), http=misconfigured.http
            )
            error = self.assertEnvelope(
                refused, status=409, code="FAILED_PRECONDITION", retryable=False
            )
            self.assertEqual(error["message"], "job does not belong to this cluster")
            self.assertEqual(self.resolveCalls.calls, expectedResolves)
        self.assertEqual(self.opnetInject.calls, 0)
        self.assertEqual(self.substrateNode.enqueued, [])

    async def test_opnetFailuresMapToTheirEnvelopes(self) -> None:
        _, appId = await self._async_startedJob()
        # The gate below holds the held case; the bound only has to outlast reaching it.
        bounded = await self._async_startInjectGateway(opnetInjectTimeoutSeconds=20.0)
        # Fill the cache, so each case below is one OpNet call.
        accepted = await self._async_inject(appId, self._injectBody(b"first"), http=bounded.http)
        self.assertEqual(accepted.status_code, 200, accepted.text)

        cases = (
            (Status.UNAVAILABLE, 503, "UNAVAILABLE", True),
            (Status.INTERNAL, 500, "INTERNAL", False),
            # Sent: the message may have been accepted (design §9).
            (Status.DEADLINE_EXCEEDED, 504, "OUTCOME_UNKNOWN", False),
        )
        for status, httpStatus, code, retryable in cases:
            with self.subTest(status=status.name):
                self.opnetInject.raises = GRPCError(status, "opnet says no")
                response = await self._async_inject(
                    appId, self._injectBody(b"failed"), http=bounded.http
                )
                error = self.assertEnvelope(
                    response, status=httpStatus, code=code, retryable=retryable
                )
                self.assertNotIn("opnet says no", response.text)
                if code == "OUTCOME_UNKNOWN":
                    self.assertIn("may have been accepted", error["message"])
        self.opnetInject.raises = None

        # Held past the gateway's bound: the outcome is unknown, not retryable.
        self.opnetGate.close()
        held = await self._async_inject(appId, self._injectBody(b"held"), http=bounded.http)
        error = self.assertEnvelope(held, status=504, code="OUTCOME_UNKNOWN", retryable=False)
        self.assertIn("may have been accepted", error["message"])
        self.assertTrue(self.opnetGate.entered.is_set())
        self.opnetGate.open()

        # None of these says the app's job changed: the entry is kept, and
        # nothing was sent twice.
        self.assertEqual(self.resolveCalls.calls, 1)
        self.assertEqual(self.opnetInject.calls, 5)
        self.assertEqual([m.payload for _, m in self.substrateNode.enqueued], [b"first"])
        after = await self._async_inject(appId, self._injectBody(b"after"), http=bounded.http)
        self.assertEqual(after.status_code, 200, after.text)
        self.assertEqual(self.resolveCalls.calls, 1)

    async def test_theBodysDeadlineBoundsTheOpnetCall(self) -> None:
        _, appId = await self._async_startedJob()
        # Fill the cache, so each case below is one OpNet call.
        accepted = await self._async_inject(appId, self._injectBody(b"first"))
        self.assertEqual(accepted.status_code, 200, accepted.text)

        # The gate holds the OpNet call, so the deadline only has to outlast reaching it.
        self.opnetGate.close()
        # Bounded so an unbounded inject fails the test rather than hang it.
        held = await asyncio.wait_for(
            self._async_inject(appId, self._injectBody(b"held", timeout_ms=20000)), timeout=90.0
        )
        # The call was made, so the message may have been accepted:
        # unknown and not retryable, as an invoke's is (design §9).
        error = self.assertEnvelope(held, status=504, code="OUTCOME_UNKNOWN", retryable=False)
        self.assertIn("may have been accepted", error["message"])
        self.assertTrue(self.opnetGate.entered.is_set())
        self.assertEqual(self.opnetInject.calls, 2)
        self.opnetGate.open()

        # A deadline the call meets is not reached.
        within = await self._async_inject(appId, self._injectBody(b"within", timeout_ms=60000))
        self.assertEqual(within.status_code, 200, within.text)
        self.assertEqual(self.resolveCalls.calls, 1)

    async def test_anInjectWithoutATimeoutReachesOpnetBoundedByTheCeiling(self) -> None:
        # Without `timeout_ms` an inject has no deadline, keyed or not
        # (invoke's 60 s default is not inject's), but its request is held at
        # most 90 s: the gateway's OpNet call carries the ceiling. With one,
        # the call carries it.
        _, appId = await self._async_startedJob()
        deadlines: list = []

        async def async_recordDeadline(event: RecvRequest) -> None:
            if event.method_name.endswith("/InjectMessageIntoLink"):
                deadlines.append(event.deadline)

        listen(self._opnet_server, RecvRequest, async_recordDeadline)
        keyedWithoutTimeout = self._injectBody(b"keyed", idempotency_key="order-33")
        del keyedWithoutTimeout["timeout_ms"]
        for body in (
            self._injectBody(b"unkeyed"),
            keyedWithoutTimeout,
            self._injectBody(b"bounded", timeout_ms=20000),
        ):
            response = await self._async_inject(appId, body)
            self.assertEqual(response.status_code, 200, response.text)
        self.assertEqual(len(deadlines), 3)
        for unbounded in deadlines[:2]:
            self.assertIsNotNone(unbounded)
            self.assertLessEqual(unbounded.time_remaining(), REQUEST_HOLD_SECONDS)
            self.assertGreater(unbounded.time_remaining(), 20.0)
        self.assertIsNotNone(deadlines[2])
        self.assertLessEqual(deadlines[2].time_remaining(), 20.0)

    async def test_aKeyedInjectTakesItsTimeoutAndRefusesAnAbsoluteDeadline(self) -> None:
        jobId, appId = await self._async_startedJob()
        accepted = await self._async_inject(appId, self._injectBody(b"first"))
        self.assertEqual(accepted.status_code, 200, accepted.text)
        resolvesBefore = self.resolveCalls.calls
        injectsBefore = self.opnetInject.calls

        # A keyed inject carrying `deadline_unix_ms` is refused naming the
        # field, as any call's is (design §9), before anything is resolved or sent.
        error = self.assertEnvelope(
            await self._async_inject(
                appId,
                self._injectBody(
                    b"keyed",
                    idempotency_key="order-31",
                    deadline_unix_ms=int(time.time() * 1000) + 60000,
                ),
            ),
            status=400,
            code="INVALID_ARGUMENT",
            retryable=False,
        )
        self.assertIn("deadline_unix_ms", error["message"])
        self.assertEqual(self.resolveCalls.calls, resolvesBefore)
        self.assertEqual(self.opnetInject.calls, injectsBefore)

        # With `timeout_ms`, or without it (no deadline), the key's message
        # is sent under its derived id.
        withTimeout = self._injectBody(b"keyed", idempotency_key="order-31", timeout_ms=20000)
        withoutTimeout = self._injectBody(b"keyed", idempotency_key="order-31")
        del withoutTimeout["timeout_ms"]
        for name, body in (("timeout_ms", withTimeout), ("no timeout_ms", withoutTimeout)):
            with self.subTest(body=name):
                keyed = await self._async_inject(appId, body)
                self.assertEqual(keyed.status_code, 200, keyed.text)
                self.assertEqual(
                    self.opnetInject.messageIds[-1], self._derivedId(jobId, "order-31")
                )

    async def test_anInjectUnansweredAtTheCeilingIs503KeyedAnd504Unkeyed(self) -> None:
        jobId, appId = await self._async_startedJob()
        held = await self._async_startInjectGateway(requestHoldSeconds=_SHORT_CEILING_SECONDS)
        # Fill the cache, so each case below is one OpNet call.
        accepted = await self._async_inject(appId, self._injectBody(b"first"), http=held.http)
        self.assertEqual(accepted.status_code, 200, accepted.text)

        # The gate holds the OpNet call past the request's ceiling, before any
        # deadline: a keyed inject is stored once, so a resend is safe.
        self.opnetGate.close()
        keyed = await asyncio.wait_for(
            self._async_inject(
                appId, self._injectBody(b"keyed", idempotency_key="order-41"), http=held.http
            ),
            timeout=_CLIENT_TIMEOUT_SECONDS,
        )
        error = self.assertEnvelope(keyed, status=503, code="UNAVAILABLE", retryable=True)
        self.assertIn("same idempotency_key", error["message"])
        self.assertEqual(self.opnetInject.messageIds[-1], self._derivedId(jobId, "order-41"))
        # Unkeyed and without a deadline: the message may have been accepted.
        unkeyed = await asyncio.wait_for(
            self._async_inject(appId, self._injectBody(b"unkeyed"), http=held.http),
            timeout=_CLIENT_TIMEOUT_SECONDS,
        )
        error = self.assertEnvelope(unkeyed, status=504, code="OUTCOME_UNKNOWN", retryable=False)
        self.assertIn("may have been accepted", error["message"])
        self.assertEqual(self.opnetInject.calls, 3)
        self.opnetGate.open()

        # The keyed resend is stored once and answered 200.
        resent = await self._async_inject(
            appId, self._injectBody(b"keyed", idempotency_key="order-41"), http=held.http
        )
        self.assertEqual(resent.status_code, 200, resent.text)

        # Without a key, a timeout_ms above the ceiling is refused before the
        # app is resolved or anything sent; 90 s itself is accepted.
        resolvesBefore = self.resolveCalls.calls
        injectsBefore = self.opnetInject.calls
        refused = await self._async_inject(
            appId, self._injectBody(b"long", timeout_ms=90001), http=held.http
        )
        error = self.assertEnvelope(refused, status=400, code="INVALID_ARGUMENT", retryable=False)
        self.assertEqual(error["message"], UNKEYED_TIMEOUT_REFUSAL)
        self.assertEqual(
            (self.resolveCalls.calls, self.opnetInject.calls), (resolvesBefore, injectsBefore)
        )
        atTheCeiling = await self._async_inject(
            appId, self._injectBody(b"ninety", timeout_ms=90000), http=held.http
        )
        self.assertEqual(atTheCeiling.status_code, 200, atTheCeiling.text)

    async def test_aShortDeadlineEndsOnlyItsOwnWaitForTheSharedResolution(self) -> None:
        _, appId = await self._async_startedJob()
        self.metadataGate.close()
        # The short inject starts the resolution; it is not bound by its
        # deadline. The gate holds the resolution, so the deadline only has
        # to outlast reaching it.
        short = asyncio.create_task(
            self._async_inject(appId, self._injectBody(b"short", timeout_ms=20000))
        )
        await asyncio.wait_for(self.metadataGate.entered.wait(), timeout=30)
        patient = asyncio.create_task(
            self.injectHttp.post(
                f"/v1/apps/{appId}:inject", json=self._injectBody(b"patient"), timeout=None
            )
        )
        answered = await asyncio.wait_for(short, timeout=90.0)
        error = self.assertEnvelope(answered, status=504, code="DEADLINE_EXCEEDED", retryable=True)
        self.assertEqual(error["message"], "the deadline passed before the message was sent")
        # Well past the short deadline, the resolution is still held and the
        # patient inject still waits on it.
        await asyncio.sleep(0.5)
        self.assertFalse(patient.done())
        self.metadataGate.open()
        response = await asyncio.wait_for(patient, timeout=60.0)
        self.assertEqual(response.status_code, 200, response.text)
        self.assertEqual(self.resolveCalls.calls, 1)
        self.assertEqual(self.metadataCalls.calls, 1)
        self.assertEqual([m.payload for _, m in self.substrateNode.enqueued], [b"patient"])

    async def test_aResolutionPastTheGatewaysBoundFailsAndIsResolvedAgain(self) -> None:
        _, appId = await self._async_startedJob()
        # The gate holds the resolution, so the bound only has to outlast reaching it.
        bounded = await self._async_startInjectGateway(appResolutionReadSeconds=20.0)
        self.metadataGate.close()
        # No caller deadline: only the gateway's bound ends the resolution.
        hung = await asyncio.wait_for(
            self._async_inject(appId, self._injectBody(b"hung"), http=bounded.http),
            timeout=90.0,
        )
        self.assertEnvelope(hung, status=504, code="DEADLINE_EXCEEDED", retryable=True)
        self.assertEqual(self.metadataCalls.calls, 1)
        self.metadataGate.open()
        # Forgotten: the next inject resolves afresh instead of waiting on it.
        after = await self._async_inject(appId, self._injectBody(b"after"), http=bounded.http)
        self.assertEqual(after.status_code, 200, after.text)
        self.assertEqual(self.resolveCalls.calls, 2)
        self.assertEqual(self.metadataCalls.calls, 2)
        self.assertEqual([m.payload for _, m in self.substrateNode.enqueued], [b"after"])

    async def test_withoutDeadlineFieldsAnInjectWaitsForOpnet(self) -> None:
        _, appId = await self._async_startedJob()
        accepted = await self._async_inject(appId, self._injectBody(b"first"))
        self.assertEqual(accepted.status_code, 200, accepted.text)
        self.opnetGate.close()
        self.opnetGate.entered.clear()
        held = asyncio.create_task(
            self.injectHttp.post(
                f"/v1/apps/{appId}:inject", json=self._injectBody(b"held"), timeout=None
            )
        )
        await asyncio.wait_for(self.opnetGate.entered.wait(), timeout=30)
        await asyncio.sleep(_PAST_THE_OLD_OPNET_BOUND_SECONDS)
        self.assertFalse(held.done(), "answered while OpNet held the inject")
        self.opnetGate.open()
        response = await asyncio.wait_for(held, timeout=60.0)
        self.assertEqual(response.status_code, 200, response.text)
        self.assertEqual(
            [m.payload for _, m in self.substrateNode.enqueued], [b"first", b"held"]
        )

    async def test_aResentEnqueueIsRecordedOnceAndAnsweredAlreadyExists(self) -> None:
        # The substrate dedupes as braft does, so a resend after a lost answer
        # cannot record the message twice.
        _, appId = await self._async_startedJob()
        accepted = await self._async_inject(appId, self._injectBody(b"first"))
        self.assertEqual(accepted.status_code, 200, accepted.text)
        ((connectionId, _),) = self.substrateNode.enqueued

        client = OpNetSubstrateSyncClient(
            config=SubstrateSyncClientConfig(
                nodeTarget=f"unix://{self._substrate_node_uds_path}",
                producerHandle="",
                returnConsumerHandle="",
                returnQueueLinkRef="",
            ),
            requireHandles=False,
        )
        messageId = str(uuid.uuid4())
        resend = _substratePb2.OpNetSubstrateDataPlaneRequest(
            request_id=str(uuid.uuid4()),
            enqueue=_substratePb2.OpNetSubstrateEnqueueRequest(
                connection_id=connectionId,
                message=queue_common_pb2.QueueMessage(
                    message_id=messageId,
                    payload=opnet_types_pb2.OpNetMessage(payload=b"resent").SerializeToString(),
                ),
            ),
        )
        try:
            first = await client.async_callNodeDataPlaneWithRedirects(
                request=resend, operationName="enqueue"
            )
            second = await client.async_callNodeDataPlaneWithRedirects(
                request=resend, operationName="enqueue"
            )
        finally:
            await client.async_close()

        self.assertEqual(first.result.code, _substratePb2.OPNET_SUBSTRATE_RESULT_CODE_OK)
        self.assertEqual(
            (second.result.code, second.result.message),
            (
                _substratePb2.OPNET_SUBSTRATE_RESULT_CODE_ALREADY_EXISTS,
                f"message_id already exists: {messageId}",
            ),
        )
        self.assertEqual(
            [(c, m.payload) for c, m in self.substrateNode.enqueued],
            [(connectionId, b"first"), (connectionId, b"resent")],
        )

    async def test_aFiveMebibytePayloadPassesValidation(self) -> None:
        # Past the 1 MiB caps the gateway used to set: the 64 MiB body limit
        # is the only bound (design §9).
        _, appId = await self._async_startedJob()
        payload = bytes(range(256)) * (_FIVE_MIB // 256)
        self.assertEqual(len(payload), _FIVE_MIB)

        injected = await self._async_inject(appId, self._injectBody(payload))

        self.assertEqual(injected.status_code, 200, injected.text[:200])
        ((_, delivered),) = self.substrateNode.enqueued
        self.assertEqual(delivered.payload, payload)

        # The invoke route decodes it too, and answers about the app, not the size.
        invoked = await self.injectHttp.post(
            f"/v1/apps/no-such-app-{uuid.uuid4().hex[:8]}:invoke",
            json=self._injectBody(payload),
        )
        self.assertNotEqual(invoked.status_code, 413, invoked.text)
        self.assertEqual(invoked.json()["error"]["code"], "JOB_NOT_FOUND", invoked.text)

    async def test_anOversizeRequestBodyIsRefusedBeforeTheRouteRuns(self) -> None:
        _, appId = await self._async_startedJob()
        capped = await self._async_startInjectGateway(maxRequestBodyBytes=4096)
        submitsBefore = self.submitCalls.calls
        rowsBefore = await self._async_jobRowCount()
        resolvesBefore = self.resolveCalls.calls

        # A declared length over the cap, on the open inject route and on submit.
        declaredInject = await self._async_inject(
            appId, self._injectBody(b"d" * 6000), http=capped.http
        )
        self.assertGreater(int(declaredInject.request.headers["content-length"]), 4096)
        dagBytes = self._dagBytes(linkName="link-big")
        bigSubmission = {**self._body(dagBytes), "owner": "n" * 6000}
        declaredSubmit = await self._async_submit(
            bigSubmission, token=self._mintToken(dagBytes, tokenId=uuid.uuid4()), http=capped.http
        )
        # No `Content-Length`: counted as it arrives.
        encoded = json.dumps(self._injectBody(b"c" * 6000)).encode()

        async def async_chunks():
            for start in range(0, len(encoded), 512):
                yield encoded[start : start + 512]

        chunkedInject = await capped.http.post(
            f"/v1/apps/{appId}:inject",
            content=async_chunks(),
            headers={"Content-Type": "application/json"},
        )
        self.assertNotIn("content-length", chunkedInject.request.headers)

        for response in (declaredInject, declaredSubmit, chunkedInject):
            error = self.assertEnvelope(
                response, status=413, code="PAYLOAD_TOO_LARGE", retryable=False
            )
            self.assertEqual(error["message"], "the request body exceeds 4096 bytes")
        access = self.lastAccessRecord()
        self.assertEqual(
            (access.route, access.status, access.error_code),
            ("/v1/apps/{app_id}:inject", 413, "PAYLOAD_TOO_LARGE"),
        )
        # No route ran: no resolution, no OpNet call, no submission.
        self.assertEqual(self.resolveCalls.calls, resolvesBefore)
        self.assertEqual(self.metadataCalls.calls, 0)
        self.assertEqual(self.opnetInject.calls, 0)
        self.assertEqual(self.substrateNode.enqueued, [])
        self.assertEqual(self.submitCalls.calls, submitsBefore)
        self.assertEqual(await self._async_jobRowCount(), rowsBefore)

        # Just under the cap, the same route serves it.
        underBody = self._injectBody(b"u" * 2900)
        self.assertLess(len(json.dumps(underBody)), 4096)
        under = await self._async_inject(appId, underBody, http=capped.http)
        self.assertEqual(under.status_code, 200, under.text)
        self.assertEqual([m.payload for _, m in self.substrateNode.enqueued], [b"u" * 2900])


def load_tests(loader, tests, pattern):
    """Each class's own tests, not those it inherits.

    Filtered on where each method is defined, as `job_admission_integration_test`
    does, so a test added here is collected without being listed.
    """
    del tests, pattern
    suite = unittest.TestSuite()
    for testCase in (JobsThroughTheGatewayTest, InjectThroughTheGatewayTest):
        for test in loader.loadTestsFromTestCase(testCase):
            if test._testMethodName in vars(testCase):
                suite.addTest(test)
    return suite


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    unittest.main()
