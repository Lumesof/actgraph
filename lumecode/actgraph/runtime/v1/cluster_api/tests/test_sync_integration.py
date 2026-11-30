"""Sync invoke through the gateway against a real job (design §11, §19).

Each test runs one synchronous even-odd job under `StandaloneGraphTestDriver`:
the flow schema's in-memory PostgreSQL, a real `FlowServerService`, a real
braft substrate (`braft_substrate_main`, three replicas), a real sidecar per
operator (`sidecar_main`), and the two operator classes the images run --
`EvenOddSyncSorterOperator` (wrapped so a test can hold a number) and
`EvenOddSyncVerifierOperator` (wrapped so a test can make a number's reply
large) -- connected in this process to the sidecar
sockets the local executor rendered. `InProcessOperatorDockerApi` replaces the
container and nothing else; no image is pulled or run, so this runs in CI with
no Docker daemon and no minikube.

While the job is `STARTED` the test serves the same Flow Server on a second
UDS and a real `ClusterConfigService` exporting the substrate's data-plane
targets, and runs the gateway -- the binary's own app, under uvicorn on a UDS
-- against both. Its sessions are real `OpNetSubstrateSyncClient`s built by the
real factory; the tests count factory calls by wrapping it, never replacing it.

The one Flow Server change is a test subclass whose `GetJobIngressLinkRefByAppId`
can run a hook first, before the lookup a test names, to move the job's app id
between the gateway's reads (or put a newer job on it): the races the gateway's
ownership checks exist for, which no sequence of real calls produces
deterministically. The same subclass can delay `GetJobStatus`, so a test can
make the sweeper's status reads slower than its interval, and answers a copied
job row (`_Run.async_copyStartedJob`) with the connection IDs of the job it
copies: those live in Flow Server memory, per job, never in the row (boundary
design §11 "Handle source"), and a copy has no OpNet ingress of its own.

Where a test needs the substrate to stop answering a keyed call's step, it
wraps that session's data-plane transport (`_StepFailures`): the wrapper fails
the one kind of request it names, as a dropped stream does, and passes every
other request to the real transport unchanged.
"""

from __future__ import annotations

import asyncio
import base64
import contextlib
import dataclasses
import json
import logging
import os
import re
import shutil
import tempfile
import time
import unittest
import uuid
from collections.abc import Awaitable, Callable

from google.protobuf.message import Message
from grpclib.server import Server
import httpx
from sqlalchemy import select, update

from lumecode.crdb.schemas.flow.db_orm_models import TabFlowJobs
from lumecode.crdb.schemas.flow.inmemory_db import InmemoryDevClusterFlowDb
from lumecode.actgraph.runtime.v1.cluster_api import jobs_routes, sync_adapter
from lumecode.actgraph.runtime.v1.cluster_api.app import (
    buildFlowAdapter,
    buildSyncAdapter,
    createApp,
)
from lumecode.actgraph.runtime.v1.cluster_api.config import ClusterApiConfig
from lumecode.actgraph.runtime.v1.cluster_api.deadlines import (
    REQUEST_HOLD_SECONDS,
    UNKEYED_TIMEOUT_REFUSAL,
)
from lumecode.actgraph.runtime.v1.cluster_api.idempotency import (
    deriveJobPin,
    deriveMessageId,
    deriveTraceId,
)
from lumecode.actgraph.runtime.v1.cluster_api.tests.cluster_api_test_harness import (
    ORIGIN,
    ClusterApiServer,
    buildConfig,
)
from lumecode.actgraph.runtime.v1.config_query_server.config_query_server import (
    ClusterConfigService,
)
from lumecode.actgraph.runtime.v1.config_query_server.snapshot import (
    ConfigKeyMetadata,
    ConfigKeyRecord,
    ConfigListValue,
    ConfigSnapshot,
)
from lumecode.actgraph.runtime.v1.executor.local.tests.fake_docker_api import FakeDockerApi
from lumecode.actgraph.runtime.v1.flow_server import dag_pb2, flow_server_pb2
from lumecode.actgraph.runtime.v1.flow_server.flow_server import FlowServerService
from lumecode.actgraph.runtime.v1.operator.operator import Operator
from lumecode.actgraph.runtime.v1.operator.tests import even_odd_operator_pb2
from lumecode.actgraph.runtime.v1.operator.tests.even_odd_sync_sorter_operator import (
    EvenOddSyncSorterOperator,
)
from lumecode.actgraph.runtime.v1.operator.tests.even_odd_sync_verifier_operator import (
    EvenOddSyncVerifierOperator,
)
from lumecode.actgraph.runtime.v1.opnet import opnet_types_pb2
from lumecode.actgraph.runtime.v1.opnet.braft_opnet.substrate.opnet_substrate_sync_client import (
    OpNetSubstrateSyncClient,
)
from lumecode.actgraph.runtime.v1.test_utils.in_process_operator_docker_api import (
    InProcessOperatorDockerApi,
)
from lumecode.actgraph.runtime.v1.test_utils.standalone_graph_test_driver import (
    BasePublisher,
    FlowServerFactoryContext,
    StandaloneGraphRunContext,
    StandaloneGraphTestDriver,
    SyncGeneratorAndVerifier,
)

logger = logging.getLogger(__name__)

#: The images the graph names: the tags the operators' `oci_load` targets
#: give them. The fake registry serves exactly these two.
SORTER_IMAGE = "localhost/lumeflow-even-odd-sync-sorter:latest"
VERIFIER_IMAGE = "localhost/lumeflow-even-odd-sync-verifier:latest"
_NUMBER_TYPE_URL = f"type.googleapis.com/{even_odd_operator_pb2.NumberMessage.DESCRIPTOR.full_name}"
#: The timeout of an invoke a gate holds: it only has to outlast reaching the gate.
_HELD_TIMEOUT_MS = 20000
#: A sweep interval whose status reads are held: it only has to outlast starting them.
_HELD_SWEEP_INTERVAL_SECONDS = 20.0
#: A sweep that returns at its interval returns well inside this.
_SWEEP_GUARD_SECONDS = 60.0
#: The type URL the verifier's reply carries: its egress port's canonical type.
_VERDICT_TYPE_URL = (
    f"type.googleapis.com/{even_odd_operator_pb2.VerdictMessage.DESCRIPTOR.full_name}"
)
_GATEWAY_LOGGER_PREFIX = "lumecode.actgraph.runtime.v1.cluster_api"
_ACCESS_LOGGER = "lumecode.actgraph.runtime.v1.cluster_api.request_context"
_SYNC_CLIENT_LOGGER = (
    "lumecode.actgraph.runtime.v1.opnet.braft_opnet.substrate.opnet_substrate_sync_client"
)
_CLIENT_LOGGERS = ("httpx", "httpcore")
_PENDING_ACK_MAX_DURATION_MILLIS = 10_000
#: A keyed invoke's `timeout_ms` when a test names none: far enough that no
#: call reaches it.
_KEYED_TIMEOUT_MS = 120_000
#: A verdict this long makes the reply larger than the substrate's default
#: inline Promise outcome limit (4096 bytes): too large to retain for a key.
_LARGE_VERDICT_CHARACTERS = 8192
#: Bounds a wait that only a hang would exceed.
_HANG_GUARD_SECONDS = 120.0
#: The request ceiling a ceiling test gives its gateway in place of 90 s. The
#: gate holds the call at the sorter, so the ceiling only has to outlast
#: reaching it (the warm session's create and scatter).
_SHORT_CEILING_SECONDS = 15.0
#: How long a test holds a request's body after the request reached the
#: gateway: long enough to tell its arrival from the handler's time. Nothing
#: correct depends on it; only a gateway that measured from the handler would.
_BODY_HELD_SECONDS = 1.0

_TEST_DB: InmemoryDevClusterFlowDb | None = None


def setUpModule() -> None:
    global _TEST_DB
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
        force=True,
    )
    _TEST_DB = InmemoryDevClusterFlowDb()


def tearDownModule() -> None:
    global _TEST_DB
    if _TEST_DB is not None:
        _TEST_DB.tearDown()
        _TEST_DB = None


def buildEvenOddDag() -> dag_pb2.Dag:
    """The synchronous even-odd graph `flow_job_lifecycle_test` runs."""
    dag = dag_pb2.Dag()
    dag.name = "even-odd-sync-gateway-dag"
    dag.graph_type = dag_pb2.GraphType.SYNC
    numberPayload = opnet_types_pb2.OpNetPayloadType(
        serialization_format=opnet_types_pb2.OpNetPayloadType.PROTO,
        type_url=even_odd_operator_pb2.NumberMessage.DESCRIPTOR.full_name,
    )
    verdictPayload = opnet_types_pb2.OpNetPayloadType(
        serialization_format=opnet_types_pb2.OpNetPayloadType.PROTO,
        type_url=even_odd_operator_pb2.VerdictMessage.DESCRIPTOR.full_name,
    )

    def addPort(operator, name: str, direction: int, payload) -> None:
        port = operator.ports.add()
        port.name = name
        port.direction = direction
        port.payload_type.CopyFrom(payload)

    sorter = dag.operators.add()
    sorter.name = "even-odd-sync-sorter"
    sorter.image_url = SORTER_IMAGE
    addPort(sorter, "input", dag_pb2.Port.INGRESS, numberPayload)
    addPort(sorter, "even_out", dag_pb2.Port.EGRESS, numberPayload)
    addPort(sorter, "odd_out", dag_pb2.Port.EGRESS, numberPayload)

    verifier = dag.operators.add()
    verifier.name = "even-odd-sync-verifier"
    verifier.image_url = VERIFIER_IMAGE
    addPort(verifier, "even_in", dag_pb2.Port.INGRESS, numberPayload)
    addPort(verifier, "odd_in", dag_pb2.Port.INGRESS, numberPayload)
    addPort(verifier, "output", dag_pb2.Port.EGRESS, verdictPayload)

    def addLink(name: str, payload, *, egress: tuple[str, str] | None = None, **fields) -> None:
        link = dag.links.add()
        link.name = name
        if egress is not None:
            link.egress_endpoints.add(port={"operator": egress[0], "port": egress[1]})
        for key, value in fields.items():
            setattr(link, key, value)
        link.payload_type.CopyFrom(payload)

    addLink(
        "link-input",
        numberPayload,
        link_type=dag_pb2.Link.SYNC_INJECTOR,
        ingress_operator="even-odd-sync-sorter",
        ingress_port="input",
    )
    addLink(
        "link-even",
        numberPayload,
        egress=("even-odd-sync-sorter", "even_out"),
        ingress_operator="even-odd-sync-verifier",
        ingress_port="even_in",
    )
    addLink(
        "link-odd",
        numberPayload,
        egress=("even-odd-sync-sorter", "odd_out"),
        ingress_operator="even-odd-sync-verifier",
        ingress_port="odd_in",
    )
    addLink(
        "link-output",
        verdictPayload,
        link_type=dag_pb2.Link.SYNC_RETRIEVER,
        egress=("even-odd-sync-verifier", "output"),
    )
    dag.dag_ingress.operator = "even-odd-sync-sorter"
    dag.dag_ingress.port = "input"
    dag.dag_egress.operator = "even-odd-sync-verifier"
    dag.dag_egress.port = "output"
    return dag


class _NumberGates:
    """Every number the sorter is handed, and a hold on any number a test names."""

    def __init__(self) -> None:
        self.seen: list[int] = []
        #: Numbers whose verdict the verifier makes too large to retain.
        self.largeReplies: set[int] = set()
        self._held: dict[int, asyncio.Event] = {}
        self._entered: dict[int, asyncio.Event] = {}

    def hold(self, *numbers: int) -> None:
        for number in numbers:
            self._held[number] = asyncio.Event()
            self._entered[number] = asyncio.Event()

    def release(self, *numbers: int) -> None:
        for number in numbers:
            self._held.pop(number, asyncio.Event()).set()

    def releaseAll(self) -> None:
        self.release(*list(self._held))

    async def async_waitEntered(self, number: int, timeoutSeconds: float = 30.0) -> None:
        await asyncio.wait_for(self._entered[number].wait(), timeout=timeoutSeconds)

    async def async_pass(self, number: int) -> None:
        self.seen.append(number)
        held = self._held.get(number)
        if held is not None:
            self._entered[number].set()
            await held.wait()


class _GatedSorterOperator(EvenOddSyncSorterOperator):
    """The real sorter, after a hold on the numbers a test names."""

    def __init__(self, gates: _NumberGates) -> None:
        super().__init__()
        self._gates = gates

    @Operator.on_ingress("input")
    async def handleInput(self, *, input_port: str, message: Message) -> None:
        if isinstance(message, even_odd_operator_pb2.NumberMessage):
            await self._gates.async_pass(int(message.number))
        await super().handleInput(input_port=input_port, message=message)


class _SizedReplyVerifierOperator(EvenOddSyncVerifierOperator):
    """The real verifier; a number in `gates.largeReplies` gets a verdict too large to retain."""

    def __init__(self, gates: _NumberGates) -> None:
        super().__init__()
        self._gates = gates

    async def _async_emitVerdict(
        self, *, numberMessage: even_odd_operator_pb2.NumberMessage, expectedEven: bool
    ) -> None:
        if int(numberMessage.number) not in self._gates.largeReplies:
            await super()._async_emitVerdict(numberMessage=numberMessage, expectedEven=expectedEven)
            return
        await self.async_emit(
            output_port="output",
            message=even_odd_operator_pb2.VerdictMessage(
                number=numberMessage.number, verdict="x" * _LARGE_VERDICT_CHARACTERS
            ),
        )


class _StepFailures:
    """Fails one kind of a session's data-plane requests while armed, as a dropped stream does.

    Installed over the client's `_async_dataPlaneCallOnce`. While `armed`, a
    request of `operation` fails with `ConnectionResetError`: with
    `afterSend`, a request's first attempt first reaches the substrate (it
    commits) and its later attempts never do; without, no attempt is sent.
    Every other request goes through the real transport unchanged.
    """

    def __init__(self, client: OpNetSubstrateSyncClient, *, operation: str, afterSend: bool) -> None:
        self._realCallOnce = client._async_dataPlaneCallOnce
        self._operation = operation
        self._afterSend = afterSend
        self._sentRequestIds: set[str] = set()
        self.armed = False
        #: Attempts failed, and attempts that reached the substrate first.
        self.failed = 0
        self.sent = 0
        client._async_dataPlaneCallOnce = self._async_callOnce  # type: ignore[assignment]

    async def _async_callOnce(self, *, target: str, request, rpcTimeoutMs: int):  # type: ignore[no-untyped-def]
        if not self.armed or request.WhichOneof("operation") != self._operation:
            return await self._realCallOnce(target=target, request=request, rpcTimeoutMs=rpcTimeoutMs)
        if self._afterSend and request.request_id not in self._sentRequestIds:
            self._sentRequestIds.add(request.request_id)
            await self._realCallOnce(target=target, request=request, rpcTimeoutMs=rpcTimeoutMs)
            self.sent += 1
        self.failed += 1
        raise ConnectionResetError(f"test: the {self._operation} stream dropped")


class _HookedFlowServer(FlowServerService):
    """The real Flow Server; a test may run a hook before one `GetJobIngressLinkRefByAppId`,
    and may delay every `GetJobStatus`, or one job's."""

    def __init__(self, **kwargs) -> None:
        super().__init__(**kwargs)
        #: Lookups still to pass before the hook runs, and the hook.
        self._ingressHook: tuple[int, Callable[[], Awaitable[None]]] | None = None
        #: Jobs whose `GetJobStatus` waits until `releaseStatusReads`.
        self.statusReadsHeld: set[uuid.UUID] = set()
        self._statusReadRelease = asyncio.Event()
        #: Every `GetJobIngressLinkRefByAppId`, the gateway's and its sessions' factory's.
        self.ingressLookups = 0
        self.statusReadsEntered = 0
        #: The job id of every `GetJobStatus`, in the order they arrived.
        self.statusReadJobIds: list[uuid.UUID] = []
        #: A copied job's id -> the (job id, controller id) whose connection IDs it answers.
        self.connectionIdSources: dict[uuid.UUID, tuple[uuid.UUID, uuid.UUID]] = {}

    def armIngressHook(self, hook: Callable[[], Awaitable[None]], *, onLookup: int = 1) -> None:
        """Run `hook` before the `onLookup`-th `GetJobIngressLinkRefByAppId` from now, once.

        An invoke whose app is not cached and whose job has no session makes
        four: the gateway's resolution of the app, its check before the
        factory, the factory's own, and its check after it.
        """
        self._ingressHook = (onLookup, hook)

    async def GetJobIngressLinkRefByAppId(self, stream) -> None:  # noqa: N802 (grpc name)
        self.ingressLookups += 1
        if self._ingressHook is not None:
            remaining, hook = self._ingressHook
            if remaining <= 1:
                self._ingressHook = None
                await hook()
            else:
                self._ingressHook = (remaining - 1, hook)
        await super().GetJobIngressLinkRefByAppId(stream)

    async def _async_getJobIngressLinkRefByAppId(self, request):
        response = await super()._async_getJobIngressLinkRefByAppId(request)
        source = self.connectionIdSources.get(uuid.UUID(response.job_id))
        if source is not None:
            sourceJobId, sourceControllerId = source
            connectionIds = await self._async_syncConnectionIdsFor(
                job_id=sourceJobId, controller_id=sourceControllerId
            )
            response.producer_handle = connectionIds.producerHandle
            response.return_consumer_handle = connectionIds.returnConsumerHandle
        return response

    async def async_ingressFor(
        self, appId: str
    ) -> flow_server_pb2.GetJobIngressLinkRefByAppIdResponse:
        """What `GetJobIngressLinkRefByAppId` answers the gateway for `appId`, not counted."""
        return await self._async_getJobIngressLinkRefByAppId(
            flow_server_pb2.GetJobIngressLinkRefByAppIdRequest(app_id=appId)
        )

    async def GetJobStatus(self, stream) -> None:  # noqa: N802 (grpc name)
        self.statusReadsEntered += 1
        request = await stream.recv_message()
        jobId = uuid.UUID(request.job_id)
        self.statusReadJobIds.append(jobId)
        if jobId in self.statusReadsHeld:
            # Held until released: the sweep's own interval is what ends it.
            await self._statusReadRelease.wait()
        await super().GetJobStatus(_ReceivedStream(stream, request))

    def holdStatusReads(self, *jobIds: uuid.UUID) -> None:
        """Every status read of `jobIds` waits until `releaseStatusReads`."""
        self.releaseStatusReads()
        self._statusReadRelease = asyncio.Event()
        self.statusReadsHeld = set(jobIds)

    def releaseStatusReads(self) -> None:
        self._statusReadRelease.set()
        self.statusReadsHeld = set()


class _LookupCounter:
    """Counts `GetJobIngressLinkRefByAppId` calls the gateway makes from now, through the hook."""

    def __init__(self, flowServer: "_HookedFlowServer") -> None:
        self._flowServer = flowServer
        self._start = flowServer.ingressLookups

    @property
    def count(self) -> int:
        return self._flowServer.ingressLookups - self._start


class _ReceivedStream:
    """`stream` with its request already received: the real handler reads `request` from it."""

    def __init__(self, stream, request: Message) -> None:
        self._stream = stream
        self._request = request

    async def recv_message(self) -> Message:
        return self._request

    def __getattr__(self, name: str):
        return getattr(self._stream, name)


class _ManualClock:
    """The sync adapter's activity clock, moved only by the test."""

    def __init__(self) -> None:
        self._now = 0.0

    def now(self) -> float:
        return self._now

    def advance(self, seconds: float) -> None:
        self._now += seconds


class _CountingSessionFactory:
    """The real session factory, counted; every session it built, in order.

    With a `gate`, each call first waits for it to be set: a factory that
    never returns while the gate is clear, as one whose Flow Server or Config
    Query call hangs.
    """

    def __init__(self, *, gate: asyncio.Event | None = None) -> None:
        self.calls = 0
        self.clients: list[OpNetSubstrateSyncClient] = []
        self.gate = gate

    async def __call__(self, **kwargs) -> OpNetSubstrateSyncClient:
        self.calls += 1
        if self.gate is not None:
            await self.gate.wait()
        client = await OpNetSubstrateSyncClient.async_fromFlowServerAndConfigService(**kwargs)
        self.clients.append(client)
        return client


class _RecordingSessionFactory(_CountingSessionFactory):
    """The real session factory, counted; every `async_callForReply` its
    sessions' clients made, as the keyword arguments the adapter passed."""

    def __init__(self) -> None:
        super().__init__()
        self.callArgs: list[dict] = []

    async def __call__(self, **kwargs) -> OpNetSubstrateSyncClient:
        client = await super().__call__(**kwargs)
        real = client.async_callForReply

        async def async_recordingCallForReply(**callKwargs):
            self.callArgs.append(callKwargs)
            return await real(**callKwargs)

        client.async_callForReply = async_recordingCallForReply  # type: ignore[method-assign]
        return client


class _RequestReached:
    """Wraps the gateway's built ASGI stack: `event` is set when a request reaches it.

    The real stack runs every request; the request context middleware, inside
    it, records the arrival in the same step, before anything awaits.
    """

    def __init__(self, gateway: ClusterApiServer) -> None:
        self.event = asyncio.Event()
        self._inner = gateway.app.middleware_stack
        assert self._inner is not None, "the gateway has not served a request yet"
        gateway.app.middleware_stack = self

    async def __call__(self, scope, receive, send) -> None:
        if scope["type"] == "http":
            self.event.set()
        await self._inner(scope, receive, send)


class _NoopPublisher(BasePublisher):
    async def publish(self) -> None:
        return


class _ScenarioDriver(SyncGeneratorAndVerifier):
    """Runs a test's scenario once the driver's job is `STARTED`, then ends the run.

    The driver sends nothing itself: `generate` returns None after the scenario.
    """

    def __init__(self, scenario: Callable[[StandaloneGraphRunContext], Awaitable[None]]) -> None:
        self._scenario = scenario
        self._runContext: StandaloneGraphRunContext | None = None
        self._ran = False

    def setRunContext(self, runContext: StandaloneGraphRunContext) -> None:
        self._runContext = runContext

    async def generate(self):
        if not self._ran:
            self._ran = True
            assert self._runContext is not None
            await self._scenario(self._runContext)
        return None

    async def verify(self, message) -> bool:
        raise AssertionError("the driver sends no call of its own here")


class _CapturingHandler(logging.Handler):
    """Every record the process emits but the test HTTP client's."""

    def __init__(self) -> None:
        super().__init__(level=logging.DEBUG)
        self.records: list[logging.LogRecord] = []

    def emit(self, record: logging.LogRecord) -> None:
        if record.name.split(".")[0] not in _CLIENT_LOGGERS:
            self.records.append(record)


class _Run:
    """One started job, the Flow Server and Config Query a gateway dials, and its gateways."""

    def __init__(
        self,
        *,
        runContext: StandaloneGraphRunContext,
        appId: str,
        flowServer: _HookedFlowServer,
        flowServerTarget: str,
        configQueryTarget: str,
        substrateTargets: tuple[str, ...],
        gates: _NumberGates,
    ) -> None:
        self.runContext = runContext
        self.jobId = runContext.jobId
        self.appId = appId
        self.flowServer = flowServer
        self.flowServerTarget = flowServerTarget
        self.configQueryTarget = configQueryTarget
        self.substrateTargets = substrateTargets
        self.gates = gates
        self.gateways: list[ClusterApiServer] = []

    def gatewayConfig(self, **configOverrides) -> ClusterApiConfig:
        config = buildConfig(
            clusterId=self.runContext.clusterId, flowServerTarget=self.flowServerTarget
        )
        fields = {
            "config_query_target": self.configQueryTarget,
            **configOverrides,
        }
        return dataclasses.replace(config, **fields)

    async def async_startGateway(
        self,
        factory: _CountingSessionFactory,
        *,
        requestHoldSeconds: float = REQUEST_HOLD_SECONDS,
        **configOverrides,
    ) -> ClusterApiServer:
        config = self.gatewayConfig(**configOverrides)
        # The sweeper is driven by the tests through `async_sweepOnce`.
        gateway = ClusterApiServer(
            config,
            createApp(
                config,
                syncSweepIntervalSeconds=3600.0,
                syncSessionFactory=factory,
                requestHoldSeconds=requestHoldSeconds,
            ),
        )
        self.gateways.append(gateway)
        await gateway.async_start()
        return gateway

    async def async_stopGateways(self) -> None:
        for gateway in self.gateways:
            await gateway.async_stop()
        self.gateways = []

    async def async_jobRow(self) -> TabFlowJobs:
        async with self.runContext.sessionMaker() as session:
            return (
                await session.execute(
                    select(TabFlowJobs).where(TabFlowJobs.id == uuid.UUID(self.jobId))
                )
            ).scalar_one()

    async def async_updateJob(self, jobId: str | None = None, **values) -> None:
        async with self.runContext.sessionMaker.begin() as session:
            await session.execute(
                update(TabFlowJobs)
                .where(TabFlowJobs.id == uuid.UUID(jobId or self.jobId))
                .values(**values)
            )

    async def async_copyStartedJob(self) -> uuid.UUID:
        """A second `STARTED` synchronous row, under an app id of its own, on this job's handles.

        Flow Server answers it like any running job; a session built for it
        is a real client on the same substrate handles. Nothing is sent
        through one here. The row has no controller, so the hooked Flow
        Server answers it with this job's in-memory connection IDs.
        """
        row = await self.async_jobRow()
        values = {
            attr.key: getattr(row, attr.key) for attr in TabFlowJobs.__mapper__.column_attrs
        }
        copyId = uuid.uuid4()
        values.update(
            id=copyId,
            app_id=f"{self.appId}-copy-{copyId.hex[:8]}",
            controller_id=None,
            capability_token_id=None,
            mutation_lease_owner_id=None,
            mutation_lease_token=None,
            mutation_lease_expires_ts=None,
        )
        async with self.runContext.sessionMaker.begin() as session:
            session.add(TabFlowJobs(**values))
        self.flowServer.connectionIdSources[copyId] = (row.id, row.controller_id)
        return copyId


def _numberPayload(number: int) -> bytes:
    return even_odd_operator_pb2.NumberMessage(number=number).SerializeToString()


def _invokeBody(number: int, **overrides) -> dict:
    body = {
        "payload_base64": base64.b64encode(_numberPayload(number)).decode("ascii"),
        "payload_type_url": _NUMBER_TYPE_URL,
        "timeout_ms": 20000,
    }
    body.update(overrides)
    return body


def _keyedBody(number: int, key: str, **overrides) -> dict:
    """An invoke body with `key` and a `timeout_ms` no call reaches, unless given."""
    return _invokeBody(
        number, idempotency_key=key, **{"timeout_ms": _KEYED_TIMEOUT_MS, **overrides}
    )


def _verdictOf(response: httpx.Response) -> even_odd_operator_pb2.VerdictMessage:
    verdict = even_odd_operator_pb2.VerdictMessage()
    verdict.ParseFromString(base64.b64decode(response.json()["payload_base64"]))
    return verdict


class SyncInvokeThroughTheGatewayTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.logs = _CapturingHandler()
        logging.getLogger().addHandler(self.logs)
        self.addCleanup(logging.getLogger().removeHandler, self.logs)

    # ------------------------------------------------------------- harness

    async def _async_runScenario(
        self,
        scenario: Callable[[_Run], Awaitable[None]],
        *,
        substrateArgs: tuple[str, ...] = (),
    ) -> None:
        """Run `scenario` against a fresh started job; every gateway is stopped after it.

        `substrateArgs` are passed to every substrate replica.
        """
        assert _TEST_DB is not None
        gates = _NumberGates()
        dockerApi = InProcessOperatorDockerApi(
            FakeDockerApi(
                availableImages={SORTER_IMAGE, VERIFIER_IMAGE},
                locallyPresentImages={SORTER_IMAGE, VERIFIER_IMAGE},
            ),
            {
                SORTER_IMAGE: lambda: _GatedSorterOperator(gates),
                VERIFIER_IMAGE: lambda: _SizedReplyVerifierOperator(gates),
            },
        )
        captured: dict[str, object] = {}

        def flowServerFactory(context: FlowServerFactoryContext) -> FlowServerService:
            # The driver's own construction (`_buildDefaultFlowServer`), as the
            # hookable subclass.
            server = _HookedFlowServer(
                session_maker=context.sessionMaker,
                cluster_id=context.clusterId,
                opnet_manager_client=context.opnetManagerClient,
                executor_control_client=context.executorControlClient,
                enableCreateLoop=context.enableCreateLoop,
                opnetControllerTarget=context.opnetControllerTarget,
                sidecarBraftNodeControlTarget=context.sidecarBraftNodeControlTarget,
                sidecarBraftDataPlaneTarget=context.sidecarBraftDataPlaneTarget,
                sidecarBraftControlTarget=context.sidecarBraftControlTarget,
                launchSettings=context.launchSettings,
                operatorDeliveryLeaseMs=context.operatorDeliveryLeaseMs,
            )
            captured["context"] = context
            captured["server"] = server
            return server

        appId = f"sync-gateway-{uuid.uuid4().hex}"

        async def async_runWhileStarted(runContext: StandaloneGraphRunContext) -> None:
            context: FlowServerFactoryContext = captured["context"]  # type: ignore[assignment]
            flowServer: _HookedFlowServer = captured["server"]  # type: ignore[assignment]
            substrateTargets = tuple(
                target for target in context.sidecarBraftDataPlaneTarget.split(",") if target
            )
            socketDir = tempfile.mkdtemp(prefix="cluster-api-sync-", dir="/tmp")
            flowSocket = os.path.join(socketDir, "flow-server.sock")
            configSocket = os.path.join(socketDir, "config-query.sock")
            # The driver's Flow Server, served on a second socket the gateway dials.
            flowGrpcServer = Server([flowServer])
            await flowGrpcServer.start(path=flowSocket)
            configGrpcServer = Server(
                [ClusterConfigService(snapshot=_substrateSnapshot(substrateTargets))]
            )
            await configGrpcServer.start(path=configSocket)
            run = _Run(
                runContext=runContext,
                appId=appId,
                flowServer=flowServer,
                flowServerTarget=f"unix://{flowSocket}",
                configQueryTarget=f"unix://{configSocket}",
                substrateTargets=substrateTargets,
                gates=gates,
            )
            try:
                await scenario(run)
            finally:
                gates.releaseAll()
                await run.async_stopGateways()
                for server in (flowGrpcServer, configGrpcServer):
                    server.close()
                    await server.wait_closed()
                shutil.rmtree(socketDir, ignore_errors=True)

        driver = StandaloneGraphTestDriver(
            clusterAsyncPgConnFactory=_TEST_DB.async_getAsyncPgConn,
            clusterDialectUrl=_TEST_DB.getSqlAlchemyDialectUrl(),
            graphObject=buildEvenOddDag(),
            publisher=_NoopPublisher(),
            generatorAndVerifier=_ScenarioDriver(async_runWhileStarted),
            testClassName=type(self).__name__,
            appId=appId,
            flowServerFactory=flowServerFactory,
            enableCreateLoop=True,
            pendingAckMaxDurationMillis=_PENDING_ACK_MAX_DURATION_MILLIS,
            substrateArgs=substrateArgs,
            dockerApi=dockerApi,
        )
        await driver.async_run()
        # Both operators ran in this process. The local executor pulls before
        # every create (`LocalExecutor`, "Pulled before create"), so the pulls
        # happen; they reached the fake and named exactly the graph's images,
        # and no daemon or registry was contacted.
        self.assertEqual(sorted(dockerApi.startedImages), sorted([SORTER_IMAGE, VERIFIER_IMAGE]))
        pulled = [detail for operation, detail in dockerApi.delegate.calls if operation == "pull_image"]
        self.assertEqual(sorted(pulled), sorted([SORTER_IMAGE, VERIFIER_IMAGE]))

    async def _async_waitForStatus(self, run: _Run, status: str) -> None:
        deadline = asyncio.get_running_loop().time() + 30.0
        while (await run.async_jobRow()).status != status:
            if asyncio.get_running_loop().time() > deadline:
                self.fail(f"job never reached {status}")
            await asyncio.sleep(0.1)

    async def _async_waitFor(
        self, condition: Callable[[], bool], *, timeoutSeconds: float = 30.0
    ) -> None:
        deadline = asyncio.get_running_loop().time() + timeoutSeconds
        while not condition():
            if asyncio.get_running_loop().time() > deadline:
                self.fail(f"not reached within {timeoutSeconds:g}s")
            await asyncio.sleep(0.02)

    def assertEnvelope(
        self, response: httpx.Response, *, status: int, code: str, retryable: bool
    ) -> dict:
        self.assertEqual(response.status_code, status, response.text)
        error = response.json()["error"]
        self.assertEqual(error["code"], code)
        self.assertIs(error["retryable"], retryable)
        return error

    def _records(self, loggerName: str, pattern: str) -> list[logging.LogRecord]:
        return [
            r
            for r in self.logs.records
            if r.name == loggerName and re.search(pattern, r.getMessage())
        ]

    @staticmethod
    async def _async_invoke(
        http: httpx.AsyncClient, appId: str, body: dict
    ) -> httpx.Response:
        return await http.post(f"/v1/apps/{appId}:invoke", json=body, timeout=60.0)

    # --------------------------------------------------------------- tests

    async def test_twoSessionsOnOneReturnHandleStrandEachOthersCallers(self) -> None:
        """The two-consumer hazard (design §4): why the gateway runs one replica.

        Two `OpNetSubstrateSyncClient`s for one job read the same persisted
        return-consumer handle. Each one's gather worker acks every reply whose
        trace it does not hold as an orphan, so a reply the other one is
        waiting for can be taken and acked here, and that caller times out.
        With one session per job -- one gateway replica -- this cannot happen.
        """

        async def async_scenario(run: _Run) -> None:
            factoryArgs = {
                "appId": run.appId,
                "flowServerTarget": run.flowServerTarget,
                "configServiceTarget": run.configQueryTarget,
            }
            waiting = await OpNetSubstrateSyncClient.async_fromFlowServerAndConfigService(
                **factoryArgs
            )
            # A second consumer of the same return handle, as a second gateway
            # replica (or a second SDK process) would hold.
            competing = await OpNetSubstrateSyncClient.async_fromFlowServerAndConfigService(
                **factoryArgs
            )
            try:
                # One answered call starts the competing session's gather
                # worker, which then keeps polling the shared handle.
                warmUp = await competing.async_call(
                    payload=_numberPayload(2),
                    payloadTypeUrl=_NUMBER_TYPE_URL,
                    payloadSerializationFormat=opnet_types_pb2.OpNetPayloadType.PROTO,
                    timeoutMs=20000,
                )
                self.assertTrue(warmUp)
                # Long enough that only a stranded reply, never a slow one,
                # times a call out on a loaded runner.
                timeoutSeconds = 30.0
                stranded: tuple[str, float] | None = None
                for number in range(10, 50, 2):
                    calledAt = time.time()
                    try:
                        await waiting.async_call(
                            payload=_numberPayload(number),
                            payloadTypeUrl=_NUMBER_TYPE_URL,
                            payloadSerializationFormat=opnet_types_pb2.OpNetPayloadType.PROTO,
                            timeoutMs=int(timeoutSeconds * 1000),
                        )
                    except TimeoutError as exc:
                        traceId = re.search(r"trace_id=([0-9a-f-]+)", str(exc)).group(1)
                        stranded = (traceId, calledAt)
                        break
                self.assertIsNotNone(
                    stranded, "no call was stranded with two sessions on one return handle"
                )
                traceId, calledAt = stranded
                orphanAcks = self._records(
                    _SYNC_CLIENT_LOGGER, rf"unknown trace_id={traceId} .*acking orphaned delivery"
                )
                self.assertTrue(orphanAcks, f"no orphan ack for the stranded trace {traceId}")
                # Acked while its caller was still waiting for it: the waiting
                # session would have matched it, so the competing one took it.
                self.assertLess(orphanAcks[0].created, calledAt + timeoutSeconds - 0.1)
            finally:
                await waiting.async_close()
                await competing.async_close()

        await self._async_runScenario(async_scenario)

    async def test_concurrentInvokesShareOneSessionAndEachGetsItsOwnReply(self) -> None:
        async def async_scenario(run: _Run) -> None:
            factory = _CountingSessionFactory()
            gateway = await run.async_startGateway(factory)
            numbers = list(range(100, 124))
            responses = await asyncio.gather(
                *(
                    self._async_invoke(gateway.http, run.appId, _invokeBody(number))
                    for number in numbers
                )
            )
            for number, response in zip(numbers, responses):
                self.assertEqual(response.status_code, 200, response.text)
                self.assertEqual(
                    set(response.json()),
                    {"payload_base64", "payload_type_url", "payload_serialization_format"},
                )
                # The reply's own type URL and format, not the request's: what to
                # decode it as.
                self.assertEqual(response.json()["payload_type_url"], _VERDICT_TYPE_URL)
                self.assertEqual(response.json()["payload_serialization_format"], "PROTO")
                verdict = _verdictOf(response)
                self.assertEqual((verdict.number, verdict.verdict), (number, "pass"))
                self.assertNotIn(run.jobId, response.text)
            # One session for the job, created once for 24 concurrent first calls.
            self.assertEqual(factory.calls, 1)
            adapter = gateway.app.state.sync_adapter
            self.assertEqual(adapter.cachedJobIds(), [uuid.UUID(run.jobId)])
            self.assertEqual(adapter.inFlight(), 0)
            access = [r for r in self.logs.records if r.name == _ACCESS_LOGGER]
            invokes = [r for r in access if r.route == "/v1/apps/{app_id}:invoke"]
            self.assertEqual(len(invokes), len(numbers))
            self.assertTrue(all(r.job_id == run.jobId and r.status == 200 for r in invokes))

        await self._async_runScenario(async_scenario)

    async def test_anAbsoluteDeadlineIsRefusedAndNoTimeoutGivesTheSixtySecondDefault(
        self,
    ) -> None:
        async def async_scenario(run: _Run) -> None:
            factory = _RecordingSessionFactory()
            gateway = await run.async_startGateway(factory)

            # The public API takes no absolute deadline, which would depend on
            # the caller's clock (design §9): a body carrying one is refused
            # like any unknown field, with or without `timeout_ms` or a key,
            # and nothing is sent.
            deadlineMs = int(time.time() * 1000) + 600_000
            deadlineOnly = _invokeBody(251, deadline_unix_ms=deadlineMs)
            del deadlineOnly["timeout_ms"]
            bodies = {
                "deadline alone": deadlineOnly,
                "with timeout_ms": _invokeBody(251, deadline_unix_ms=deadlineMs),
                "keyed": _keyedBody(251, "order-251", deadline_unix_ms=deadlineMs),
            }
            for name, body in bodies.items():
                with self.subTest(body=name):
                    error = self.assertEnvelope(
                        await self._async_invoke(gateway.http, run.appId, body),
                        status=400,
                        code="INVALID_ARGUMENT",
                        retryable=False,
                    )
                    self.assertIn("deadline_unix_ms", error["message"])
            self.assertEqual(factory.callArgs, [])
            self.assertNotIn(251, run.gates.seen)

            # No `timeout_ms`: 60 s from when the request arrived.
            noTimeout = _invokeBody(253)
            del noTimeout["timeout_ms"]
            beforeMs = int(time.time() * 1000)
            response = await self._async_invoke(gateway.http, run.appId, noTimeout)
            afterMs = int(time.time() * 1000)
            self.assertEqual(response.status_code, 200, response.text)
            sentDeadlineMs = factory.callArgs[-1]["deadlineTsUnixMs"]
            self.assertGreaterEqual(sentDeadlineMs, beforeMs + 60_000)
            self.assertLessEqual(sentDeadlineMs, afterMs + 60_000)
            self.assertEqual(len(factory.callArgs), 1)

        await self._async_runScenario(async_scenario)

    async def test_aTimeoutIsAnUnknownOutcomeAndLimitsRefuseWithNothingSent(self) -> None:
        async def async_scenario(run: _Run) -> None:
            gates = run.gates
            factory = _CountingSessionFactory()
            # A small body limit, so an oversize body is cheap to send.
            perJob = await run.async_startGateway(
                factory, max_inflight_invokes_per_job=2, max_request_body_bytes=64 * 1024
            )

            # Held past its timeout: the scatter was sent, so the outcome is unknown.
            gates.hold(201)
            timedOut = await self._async_invoke(
                perJob.http, run.appId, _invokeBody(201, timeout_ms=_HELD_TIMEOUT_MS)
            )
            error = self.assertEnvelope(
                timedOut, status=504, code="OUTCOME_UNKNOWN", retryable=False
            )
            self.assertIn("may have run", error["message"])
            self.assertIn(201, gates.seen)
            gates.release(201)

            # Two in flight fill the job's cap; the third is refused unsent.
            gates.hold(211, 212)
            held = [
                asyncio.create_task(self._async_invoke(perJob.http, run.appId, _invokeBody(n)))
                for n in (211, 212)
            ]
            adapter = perJob.app.state.sync_adapter
            await self._async_waitFor(lambda: adapter.inFlight() == 2)
            refused = await self._async_invoke(perJob.http, run.appId, _invokeBody(213))
            self.assertEnvelope(refused, status=429, code="RESOURCE_EXHAUSTED", retryable=True)
            gates.release(211, 212)
            for response in await asyncio.gather(*held):
                self.assertEqual(response.status_code, 200, response.text)

            # A body over the request body limit is refused before anything
            # is sent.
            oversize = await self._async_invoke(
                perJob.http,
                run.appId,
                {**_invokeBody(217), "payload_base64": base64.b64encode(b"x" * (64 * 1024)).decode()},
            )
            error = self.assertEnvelope(
                oversize, status=413, code="PAYLOAD_TOO_LARGE", retryable=False
            )
            self.assertEqual(error["message"], f"the request body exceeds {64 * 1024} bytes")
            # The request ceiling (design §9): without a key, a timeout_ms
            # above 90 s is refused, nothing sent; 90 s itself is the call's.
            # A keyed call's timeout_ms is its deadline and replay window,
            # uncapped.
            pastTheCeiling = await self._async_invoke(
                perJob.http, run.appId, _invokeBody(225, timeout_ms=90001)
            )
            error = self.assertEnvelope(
                pastTheCeiling, status=400, code="INVALID_ARGUMENT", retryable=False
            )
            self.assertEqual(error["message"], UNKEYED_TIMEOUT_REFUSAL)
            self.assertNotIn(225, gates.seen)
            atTheCeiling = await self._async_invoke(
                perJob.http, run.appId, _invokeBody(219, timeout_ms=90000)
            )
            self.assertEqual(atTheCeiling.status_code, 200, atTheCeiling.text)
            self.assertIn(219, gates.seen)
            keyedLong = await self._async_invoke(
                perJob.http, run.appId, _keyedBody(227, "order-227", timeout_ms=300000)
            )
            self.assertEqual(keyedLong.status_code, 200, keyedLong.text)
            self.assertEqual(_verdictOf(keyedLong).number, 227)
            unknownField = await self._async_invoke(
                perJob.http, run.appId, _invokeBody(221, trace_id="t")
            )
            self.assertEnvelope(unknownField, status=400, code="INVALID_ARGUMENT", retryable=False)
            # Bounded, so the deadline arithmetic cannot overflow a float
            # into a 500: 400 digits are refused 400, nothing sent.
            huge = await self._async_invoke(
                perJob.http, run.appId, _invokeBody(223, timeout_ms=int("9" * 400))
            )
            self.assertEnvelope(huge, status=400, code="INVALID_ARGUMENT", retryable=False)
            await run.async_stopGateways()

            # The gateway-wide cap, on a gateway of its own.
            factory = _CountingSessionFactory()
            gatewayWide = await run.async_startGateway(factory, max_inflight_invokes=1)
            gates.hold(231)
            heldCall = asyncio.create_task(
                self._async_invoke(gatewayWide.http, run.appId, _invokeBody(231))
            )
            adapter = gatewayWide.app.state.sync_adapter
            await self._async_waitFor(lambda: adapter.inFlight() == 1)
            refused = await self._async_invoke(gatewayWide.http, run.appId, _invokeBody(233))
            self.assertEnvelope(refused, status=429, code="RESOURCE_EXHAUSTED", retryable=True)
            gates.release(231)
            self.assertEqual((await heldCall).status_code, 200)

            # Every number answered after the refusals has reached the sorter;
            # none of the refused ones ever did.
            settled = await self._async_invoke(gatewayWide.http, run.appId, _invokeBody(241))
            self.assertEqual(settled.status_code, 200, settled.text)
            for number in (213, 217, 221, 223, 233):
                self.assertNotIn(number, gates.seen)

        await self._async_runScenario(async_scenario)

    async def test_aClientThatDisconnectsMidCallLeavesTheCallToCompleteAndBeAcked(
        self,
    ) -> None:
        async def async_scenario(run: _Run) -> None:
            factory = _CountingSessionFactory()
            gateway = await run.async_startGateway(factory)
            adapter = gateway.app.state.sync_adapter
            # Warm the session so the one call below is the only scatter.
            warm = await self._async_invoke(gateway.http, run.appId, _invokeBody(300))
            self.assertEqual(warm.status_code, 200, warm.text)

            run.gates.hold(301)
            leaving = httpx.AsyncClient(
                transport=httpx.AsyncHTTPTransport(uds=gateway.socketPath), base_url=ORIGIN
            )
            request = asyncio.create_task(self._async_invoke(leaving, run.appId, _invokeBody(301)))
            await run.gates.async_waitEntered(301)
            scatterBegins = self._records(_SYNC_CLIENT_LOGGER, r"substrate sync scatter begin trace_id=")
            traceId = re.search(r"trace_id=([0-9a-f-]+)", scatterBegins[-1].getMessage()).group(1)
            # The client goes away mid-call: its request is cancelled and its
            # connection closed.
            request.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await request
            await leaving.aclose()
            await asyncio.sleep(0.5)
            self.assertEqual(adapter.inFlight(), 1)

            run.gates.release(301)
            await self._async_waitFor(lambda: adapter.inFlight() == 0)
            # This session consumed the reply as its own and acked it; nothing
            # was left on the return handle as an orphan.
            await self._async_waitFor(
                lambda: bool(
                    self._records(_SYNC_CLIENT_LOGGER, rf"gather matched trace_id={traceId}")
                )
            )
            self.assertEqual(
                self._records(_SYNC_CLIENT_LOGGER, r"acking orphaned delivery"), []
            )
            self.assertEqual(factory.calls, 1)
            after = await self._async_invoke(gateway.http, run.appId, _invokeBody(303))
            self.assertEqual(_verdictOf(after).number, 303)

        await self._async_runScenario(async_scenario)

    async def test_everyRequestWithAKeyGetsTheFirstCallsReplyAndTheJobRunsItOnce(
        self,
    ) -> None:
        async def async_scenario(run: _Run) -> None:
            factory = _CountingSessionFactory()
            gateway = await run.async_startGateway(factory)
            adapter = gateway.app.state.sync_adapter
            gates = run.gates
            # Warm the session, so every call below goes over it.
            warm = await self._async_invoke(gateway.http, run.appId, _invokeBody(500))
            self.assertEqual(warm.status_code, 200, warm.text)

            # A repeat while the first call is held at the sorter waits for it,
            # and both get the one reply: the job ran the call once.
            gates.hold(501)
            first = asyncio.create_task(
                self._async_invoke(
                    gateway.http,
                    run.appId,
                    _keyedBody(501, "order-501"),
                )
            )
            await gates.async_waitEntered(501)
            inFlightRepeat = asyncio.create_task(
                self._async_invoke(
                    gateway.http,
                    run.appId,
                    _keyedBody(501, "order-501"),
                )
            )
            # Both are in flight, the repeat counted against the caps like any call.
            await self._async_waitFor(lambda: adapter.inFlight() == 2)
            self.assertFalse(first.done() or inFlightRepeat.done())
            gates.release(501)
            answered = await first
            repeated = await inFlightRepeat
            self.assertEqual(answered.status_code, 200, answered.text)
            self.assertEqual(repeated.status_code, 200, repeated.text)
            self.assertEqual(_verdictOf(answered).number, 501)
            self.assertEqual(repeated.json(), answered.json())
            self.assertEqual(gates.seen.count(501), 1)
            await self._async_waitFor(lambda: adapter.inFlight() == 0)
            # The call went through the keyed entry under the trace derived
            # from the key: a repeat names the first call's trace.
            derivedTrace = deriveTraceId(
                clusterId=str(run.runContext.clusterId), jobId=run.jobId, idempotencyKey="order-501"
            )
            self.assertTrue(
                self._records(_SYNC_CLIENT_LOGGER, rf"keyed create trace_id={derivedTrace} ")
            )

            # The same key once the call has finished: the stored reply, and
            # the job does not run it again.
            afterwards = await self._async_invoke(
                gateway.http, run.appId, _keyedBody(501, "order-501")
            )
            self.assertEqual(afterwards.status_code, 200, afterwards.text)
            self.assertEqual(afterwards.json(), answered.json())
            self.assertEqual(gates.seen.count(501), 1)

            # A gateway restart: a new adapter and a new session replay it.
            await run.async_stopGateways()
            restarted = await run.async_startGateway(_CountingSessionFactory())
            replayed = await self._async_invoke(
                restarted.http, run.appId, _keyedBody(501, "order-501")
            )
            self.assertEqual(replayed.status_code, 200, replayed.text)
            self.assertEqual(replayed.json(), answered.json())
            self.assertEqual(gates.seen.count(501), 1)

            # Another key is another call; no key is a new call every time.
            other = await self._async_invoke(
                restarted.http, run.appId, _keyedBody(501, "order-501-b")
            )
            self.assertEqual(_verdictOf(other).number, 501)
            for _ in range(2):
                unkeyed = await self._async_invoke(restarted.http, run.appId, _invokeBody(503))
                self.assertEqual(_verdictOf(unkeyed).number, 503)
            self.assertEqual(gates.seen.count(501), 2)
            self.assertEqual(gates.seen.count(503), 2)

            # A key with no `timeout_ms` takes the 60 s default, as any call does.
            noTimeout = _keyedBody(505, "order-505")
            del noTimeout["timeout_ms"]
            defaulted = await self._async_invoke(restarted.http, run.appId, noTimeout)
            self.assertEqual(defaulted.status_code, 200, defaulted.text)
            self.assertEqual(_verdictOf(defaulted).number, 505)

            # A key that is not 1 to 256 bytes of UTF-8 is refused, nothing sent.
            badKeys = {
                "empty": "",
                "257 bytes": "k" * 257,
                "257 bytes of two-byte characters": "é" * 128 + "k",
                "a number": 507,
                "a list": ["k"],
            }
            for name, key in badKeys.items():
                with self.subTest(key=name):
                    refused = await self._async_invoke(
                        restarted.http, run.appId, _keyedBody(507, key)
                    )
                    error = self.assertEnvelope(
                        refused, status=400, code="INVALID_ARGUMENT", retryable=False
                    )
                    self.assertIn("idempotency_key", error["message"])
            self.assertNotIn(507, gates.seen)
            # 256 bytes, the most a key may be, are accepted.
            longest = await self._async_invoke(
                restarted.http, run.appId, _keyedBody(509, "é" * 128)
            )
            self.assertEqual(_verdictOf(longest).number, 509)

        await self._async_runScenario(async_scenario)

    async def test_aKeyedReplyTooLargeToRetainIsRefusedWithItsReasonToEveryRequest(
        self,
    ) -> None:
        async def async_scenario(run: _Run) -> None:
            # The default TTL: the warm invoke caches the app's resolution, so
            # both keyed requests below run on a cached one. Their refusal is
            # `FAILED_PRECONDITION`, a code the route retries on a fresh
            # resolution when nothing was sent; this call was sent and ran.
            gateway = await run.async_startGateway(_CountingSessionFactory())
            lookups = _LookupCounter(run.flowServer)
            warm = await self._async_invoke(gateway.http, run.appId, _invokeBody(600))
            self.assertEqual(warm.status_code, 200, warm.text)
            lookupsAfterWarm = lookups.count
            run.gates.largeReplies.update({601, 603})
            trace601 = deriveTraceId(
                clusterId=str(run.runContext.clusterId), jobId=run.jobId, idempotencyKey="order-601"
            )

            # The call runs; its reply is over the substrate's inline limit,
            # so the first request and every repeat get the same refusal.
            for attempt in range(1, 3):
                refused = await self._async_invoke(
                    gateway.http, run.appId, _keyedBody(601, "order-601")
                )
                # One keyed attempt per request, on the cached resolution:
                # the app was not resolved again and the call not resent.
                self.assertEqual(
                    len(self._records(_SYNC_CLIENT_LOGGER, rf"keyed create trace_id={trace601} ")),
                    attempt,
                )
                self.assertEqual(lookups.count, lookupsAfterWarm)
                error = self.assertEnvelope(
                    refused, status=400, code="FAILED_PRECONDITION", retryable=False
                )
                self.assertEqual(
                    error["message"],
                    "performed; its reply is too large to retain for an idempotent call",
                )
                self.assertEqual(error["reason"], "IDEMPOTENT_REPLY_TOO_LARGE")
            self.assertEqual(run.gates.seen.count(601), 1)

            # Without a key the same reply is answered: nothing is retained.
            unkeyed = await self._async_invoke(gateway.http, run.appId, _invokeBody(603))
            self.assertEqual(unkeyed.status_code, 200, unkeyed.text)
            self.assertEqual(len(_verdictOf(unkeyed).verdict), _LARGE_VERDICT_CHARACTERS)
            # Other errors carry no reason.
            refused = await self._async_invoke(
                gateway.http, run.appId, _keyedBody(605, "order-605", trace_id="t")
            )
            self.assertEnvelope(refused, status=400, code="INVALID_ARGUMENT", retryable=False)
            self.assertNotIn("reason", refused.json()["error"])

        await self._async_runScenario(async_scenario)

    async def test_aKeyWhoseWindowClosedIsAlreadyExistsAndAnUnansweredCallIsUnknown(
        self,
    ) -> None:
        async def async_scenario(run: _Run) -> None:
            gateway = await run.async_startGateway(_CountingSessionFactory())
            warm = await self._async_invoke(gateway.http, run.appId, _invokeBody(700))
            self.assertEqual(warm.status_code, 200, warm.text)

            # A short window: the call answers well inside it. The gateway
            # takes the deadline on arrival, after this.
            sentMs = int(time.time() * 1000)
            first = await self._async_invoke(
                gateway.http, run.appId, _keyedBody(701, "order-701", timeout_ms=15_000)
            )
            self.assertEqual(first.status_code, 200, first.text)
            await asyncio.sleep(max(sentMs + 15_000 - int(time.time() * 1000), 0) / 1000.0 + 0.5)

            # A repeat after the window: once the substrate's maintenance tick has
            # reclaimed the root at its deadline, the create answers obsolete.
            # Until then the settled root is still read and answers the reply.
            guard = asyncio.get_running_loop().time() + _HANG_GUARD_SECONDS
            while True:
                closed = await self._async_invoke(gateway.http, run.appId, _keyedBody(701, "order-701"))
                if closed.status_code != 200:
                    break
                self.assertEqual(closed.json(), first.json())
                if asyncio.get_running_loop().time() > guard:
                    self.fail("the key's root was never reclaimed")
                await asyncio.sleep(0.2)
            error = self.assertEnvelope(closed, status=409, code="ALREADY_EXISTS", retryable=False)
            self.assertEqual(
                error["message"],
                "this idempotency key was already used and its window has closed; "
                "its outcome is not retained",
            )
            self.assertEqual(run.gates.seen.count(701), 1)

            # A call held past its deadline: the reply never came in time.
            run.gates.hold(703)
            unanswered = await self._async_invoke(
                gateway.http,
                run.appId,
                _keyedBody(703, "order-703", timeout_ms=15_000),
            )
            error = self.assertEnvelope(
                unanswered, status=504, code="OUTCOME_UNKNOWN", retryable=False
            )
            self.assertIn("may have run", error["message"])
            self.assertIn(703, run.gates.seen)
            run.gates.release(703)

        await self._async_runScenario(async_scenario)

    async def test_aKeyedCallStillRunningAtTheCeilingIs202AndItsResendGetsTheReply(
        self,
    ) -> None:
        async def async_scenario(run: _Run) -> None:
            # The real adapter, client and substrate; only the ceiling is
            # shorter than 90 s, so the test does not wait it out.
            gateway = await run.async_startGateway(
                _CountingSessionFactory(), requestHoldSeconds=_SHORT_CEILING_SECONDS
            )
            adapter = gateway.app.state.sync_adapter
            gates = run.gates
            clusterId = str(run.runContext.clusterId)
            warm = await self._async_invoke(gateway.http, run.appId, _invokeBody(1100))
            self.assertEqual(warm.status_code, 200, warm.text)

            # The call is held at the sorter past the request's ceiling, well
            # before its own deadline: the request answers 202, retryable, and
            # leaves nothing in flight; the call goes on.
            gates.hold(1101)
            inProgress = await self._async_invoke(
                gateway.http, run.appId, _keyedBody(1101, "order-1101", timeout_ms=300000)
            )
            error = self.assertEnvelope(
                inProgress, status=202, code="CALL_IN_PROGRESS", retryable=True
            )
            self.assertEqual(
                error["message"], "the call is still running; resend with the same idempotency_key"
            )
            # The 202 carries the opaque pin of the job the call runs on, for
            # the resend to send back; never the job id.
            self.assertEqual(
                error["job_pin"], deriveJobPin(clusterId=clusterId, jobId=str(run.jobId))
            )
            self.assertNotIn("job_id", error)
            self.assertNotIn(str(run.jobId), inProgress.text)
            self.assertIn(1101, gates.seen)
            self.assertEqual(adapter.inFlight(), 0)

            # Released, a resend with the same key, pinned to that job, gets
            # the call's reply, and the gateway carried the call once: one
            # scatter under the key's master id. (The sorter can see 1101
            # twice: held past the substrate's pending-ack window, its input is
            # redelivered to it.)
            gates.release(1101)
            resent = await self._async_invoke(
                gateway.http,
                run.appId,
                _keyedBody(
                    1101, "order-1101", timeout_ms=300000, expected_job_pin=error["job_pin"]
                ),
            )
            self.assertEqual(resent.status_code, 200, resent.text)
            self.assertEqual(_verdictOf(resent).number, 1101)
            masterId = deriveMessageId(
                clusterId=clusterId, jobId=run.jobId, idempotencyKey="order-1101"
            )
            self.assertEqual(
                len(
                    self._records(
                        _SYNC_CLIENT_LOGGER,
                        rf"keyed scatter carried the call .*master_message_id={masterId}",
                    )
                ),
                1,
            )
            self.assertEqual(
                len(self._records(_SYNC_CLIENT_LOGGER, r"keyed await ended at its await bound")),
                1,
            )

        await self._async_runScenario(async_scenario)

    async def test_aKeyedResendPinnedToAJobNoLongerTheAppsIsOutcomeUnknownAndNothingIsSent(
        self,
    ) -> None:
        async def async_scenario(run: _Run) -> None:
            factory = _CountingSessionFactory()
            gateway = await run.async_startGateway(
                factory, requestHoldSeconds=_SHORT_CEILING_SECONDS
            )
            adapter = gateway.app.state.sync_adapter
            gates = run.gates
            clusterId = str(run.runContext.clusterId)
            oldPin = deriveJobPin(clusterId=clusterId, jobId=str(run.jobId))
            warm = await self._async_invoke(gateway.http, run.appId, _invokeBody(1200))
            self.assertEqual(warm.status_code, 200, warm.text)

            # `expected_job_pin` is a keyed resend's only, and 32 lowercase hex.
            for name, body in {
                "without a key": _invokeBody(1201, expected_job_pin=oldPin),
                "not hex": _keyedBody(1201, "order-1201", expected_job_pin="job-1"),
                "upper case": _keyedBody(1201, "order-1201", expected_job_pin=oldPin.upper()),
                "a job id": _keyedBody(1201, "order-1201", expected_job_pin=str(run.jobId)),
            }.items():
                with self.subTest(refused=name):
                    refused = await self._async_invoke(gateway.http, run.appId, body)
                    error = self.assertEnvelope(
                        refused, status=400, code="INVALID_ARGUMENT", retryable=False
                    )
                    self.assertIn("expected_job_pin", error["message"])
            self.assertNotIn(1201, gates.seen)

            # The call is held past the ceiling on the app's job: 202 with its pin.
            gates.hold(1202)
            inProgress = await self._async_invoke(
                gateway.http, run.appId, _keyedBody(1202, "order-1202", timeout_ms=300000)
            )
            error = self.assertEnvelope(
                inProgress, status=202, code="CALL_IN_PROGRESS", retryable=True
            )
            self.assertEqual(error["job_pin"], oldPin)
            self.assertEqual(adapter.inFlight(), 0)

            def pinnedResend() -> dict:
                return _keyedBody(
                    1202, "order-1202", timeout_ms=300000, expected_job_pin=error["job_pin"]
                )

            def assertJobChanged(response: httpx.Response) -> None:
                unknown = self.assertEnvelope(
                    response, status=504, code="OUTCOME_UNKNOWN", retryable=False
                )
                self.assertEqual(
                    unknown["message"],
                    "the app's job changed while this keyed call was running; its outcome on "
                    "the earlier job is not known and it was not sent again",
                )
                self.assertNotIn("job_pin", unknown)

            # The job ends and a new running synchronous job takes its app id
            # (a row on the same substrate handles: a call sent to it would be
            # answered by the same operators).
            row = await run.async_jobRow()
            newJobId = await run.async_copyStartedJob()
            newMasterId = deriveMessageId(
                clusterId=clusterId, jobId=str(newJobId), idempotencyKey="order-1202"
            )

            def assertNothingReachedTheNewJob(sessionsBefore: int) -> None:
                # No session was made for it and no keyed call carried the key
                # under its master id.
                self.assertEqual(factory.calls, sessionsBefore)
                self.assertNotIn(newJobId, adapter.cachedJobIds())
                self.assertEqual(
                    self._records(_SYNC_CLIENT_LOGGER, rf"master_message_id={newMasterId}"), []
                )

            try:
                await run.async_updateJob(app_id=f"{run.appId}-ended", status="FINISHED")
                await run.async_updateJob(str(newJobId), app_id=run.appId)
                await adapter.async_sweepOnce()
                await self._async_waitFor(lambda: adapter.cachedJobIds() == [])
                sessionsBefore = factory.calls

                # Replaced by a started job: the old job refuses with nothing
                # sent, the fresh resolution names the new job, and the pin
                # answers 504 OUTCOME_UNKNOWN without sending it there.
                assertJobChanged(await self._async_invoke(gateway.http, run.appId, pinnedResend()))
                assertNothingReachedTheNewJob(sessionsBefore)

                # The app's new job not started: the same 504.
                await run.async_updateJob(str(newJobId), status="CREATED")
                assertJobChanged(await self._async_invoke(gateway.http, run.appId, pinnedResend()))
                assertNothingReachedTheNewJob(sessionsBefore)

                # The app with no job at all (404 for an unpinned call): the same 504.
                await run.async_updateJob(
                    str(newJobId), app_id=f"{run.appId}-copy", status="CANCELLED"
                )
                assertJobChanged(await self._async_invoke(gateway.http, run.appId, pinnedResend()))
                unpinned = await self._async_invoke(
                    gateway.http, run.appId, _keyedBody(1203, "order-1203")
                )
                self.assertEnvelope(unpinned, status=404, code="JOB_NOT_FOUND", retryable=False)
                assertNothingReachedTheNewJob(sessionsBefore)
                self.assertNotIn(1203, gates.seen)
            finally:
                gates.release(1202)
                await run.async_updateJob(
                    str(newJobId), app_id=f"{run.appId}-copy", status="CANCELLED"
                )
                await run.async_updateJob(app_id=row.app_id, status="STARTED")

        await self._async_runScenario(async_scenario)

    async def test_aPinnedResendOnAStaleCachedResolutionReadsTheAppAgainAndReachesThePinnedJob(
        self,
    ) -> None:
        async def async_scenario(run: _Run) -> None:
            factory = _CountingSessionFactory()
            gateway = await run.async_startGateway(factory)
            adapter = gateway.app.state.sync_adapter
            clusterId = str(run.runContext.clusterId)
            lookups = _LookupCounter(run.flowServer)
            row = await run.async_jobRow()
            otherJobId = await run.async_copyStartedJob()
            try:
                # Another started job holds the app id for a while: an
                # unkeyed call caches the app's resolution as that job.
                await run.async_updateJob(app_id=f"{run.appId}-moved", status="FINISHED")
                await run.async_updateJob(str(otherJobId), app_id=run.appId)
                other = await self._async_invoke(gateway.http, run.appId, _invokeBody(1250))
                self.assertEqual(other.status_code, 200, other.text)
                self.assertEqual(adapter.cachedJobIds(), [otherJobId])

                # The app id goes back to the original job; the cached
                # resolution, within its TTL, still names the other one.
                await run.async_updateJob(
                    str(otherJobId), app_id=f"{run.appId}-copy", status="CANCELLED"
                )
                await run.async_updateJob(app_id=row.app_id, status="STARTED")
                # The other job's session shares this job's return handle: the
                # sweep closes it (its job ended), so it cannot take this job's
                # replies. The app's resolution stays cached.
                await adapter.async_sweepOnce()
                await self._async_waitFor(lambda: adapter.cachedJobIds() == [])
                lookupsBefore = lookups.count
                sessionsBefore = factory.calls

                # A keyed call pinned to the app's current job: the stale
                # cached entry does not match, so the app is read again once,
                # and the call reaches the current job.
                reached = await self._async_invoke(
                    gateway.http,
                    run.appId,
                    _keyedBody(
                        1251,
                        "order-1251",
                        expected_job_pin=deriveJobPin(clusterId=clusterId, jobId=str(run.jobId)),
                    ),
                )
                self.assertEqual(reached.status_code, 200, reached.text)
                self.assertEqual(_verdictOf(reached).number, 1251)
                # The fresh resolution, and the new session's three reads.
                self.assertEqual(lookups.count - lookupsBefore, 4)
                self.assertEqual(factory.calls, sessionsBefore + 1)
                self.assertIn(uuid.UUID(run.jobId), adapter.cachedJobIds())
                masterId = deriveMessageId(
                    clusterId=clusterId, jobId=str(run.jobId), idempotencyKey="order-1251"
                )
                self.assertEqual(
                    len(
                        self._records(
                            _SYNC_CLIENT_LOGGER,
                            rf"keyed scatter carried the call .*master_message_id={masterId}",
                        )
                    ),
                    1,
                )
            finally:
                await run.async_updateJob(
                    str(otherJobId), app_id=f"{run.appId}-copy", status="CANCELLED"
                )
                await run.async_updateJob(app_id=row.app_id, status="STARTED")

        await self._async_runScenario(async_scenario)

    async def test_theCeilingAndTheDeadlineAreMeasuredFromTheRequestsArrival(self) -> None:
        async def async_scenario(run: _Run) -> None:
            gateway = await run.async_startGateway(_CountingSessionFactory())
            adapter = gateway.app.state.sync_adapter
            warm = await self._async_invoke(gateway.http, run.appId, _invokeBody(1300))
            self.assertEqual(warm.status_code, 200, warm.text)

            # The real adapter, recording the bounds the route handed it.
            handed: list[tuple[int, int]] = []
            realInvoke = adapter.async_invoke

            async def async_recordingInvoke(jobId, invocation, **kwargs):
                handed.append((invocation.deadline_unix_ms, kwargs["holdUnixMs"]))
                return await realInvoke(jobId, invocation, **kwargs)

            adapter.async_invoke = async_recordingInvoke
            # Set once the request reaches the gateway's app, before the
            # request context middleware records its arrival in the same step.
            reached = _RequestReached(gateway)

            sentBeforeMs = int(time.time() * 1000)
            seenAt: dict[str, int] = {}

            async def async_heldBody():
                # The headers go first; the body only once the request has
                # reached the app and the wall clock has moved on by
                # `_BODY_HELD_SECONDS`.
                await asyncio.wait_for(reached.event.wait(), timeout=_HANG_GUARD_SECONDS)
                seenAt["ms"] = int(time.time() * 1000)
                while int(time.time() * 1000) < seenAt["ms"] + int(_BODY_HELD_SECONDS * 1000):
                    await asyncio.sleep(0.05)
                yield json.dumps(_invokeBody(1301, timeout_ms=20000)).encode()

            response = await gateway.http.post(
                f"/v1/apps/{run.appId}:invoke",
                content=async_heldBody(),
                headers={"Content-Type": "application/json"},
                timeout=60.0,
            )
            self.assertEqual(response.status_code, 200, response.text)
            self.assertEqual(_verdictOf(response).number, 1301)
            ((deadlineMs, holdMs),) = handed
            arrivalFromHold = holdMs - int(REQUEST_HOLD_SECONDS * 1000)
            arrivalFromDeadline = deadlineMs - 20000
            # Both from one arrival: before the body was received, not when
            # the handler ran a second later.
            self.assertEqual(arrivalFromHold, arrivalFromDeadline)
            self.assertGreaterEqual(arrivalFromHold, sentBeforeMs)
            self.assertLessEqual(arrivalFromHold, seenAt["ms"])

        await self._async_runScenario(async_scenario)

    async def test_keyedInvokesCountAgainstTheCapsAndTheIngressRootQuotaIs429(self) -> None:
        async def async_scenario(run: _Run) -> None:
            gateway = await run.async_startGateway(
                _CountingSessionFactory(), max_inflight_invokes_per_job=1
            )
            adapter = gateway.app.state.sync_adapter
            gates = run.gates

            # The per-job cap: a keyed call in flight fills it, and another
            # keyed call is refused before anything is sent.
            gates.hold(801)
            held = asyncio.create_task(
                self._async_invoke(gateway.http, run.appId, _keyedBody(801, "order-801"))
            )
            await gates.async_waitEntered(801)
            capped = await self._async_invoke(gateway.http, run.appId, _keyedBody(803, "order-803"))
            error = self.assertEnvelope(
                capped, status=429, code="RESOURCE_EXHAUSTED", retryable=True
            )
            self.assertEqual(error["message"], "too many invocations in flight for this job")
            gates.release(801)
            self.assertEqual((await held).status_code, 200)
            await self._async_waitFor(lambda: adapter.inFlight() == 0)

            # Two live roots fill the ingress namespace's quota; a third key's
            # create is refused, retryable, and nothing reaches the job.
            second = await self._async_invoke(gateway.http, run.appId, _keyedBody(803, "order-803"))
            self.assertEqual(second.status_code, 200, second.text)
            overQuota = await self._async_invoke(
                gateway.http, run.appId, _keyedBody(805, "order-805")
            )
            error = self.assertEnvelope(
                overQuota, status=429, code="RESOURCE_EXHAUSTED", retryable=True
            )
            self.assertEqual(error["message"], "too many idempotent invocations retained for this job")
            self.assertNotIn(805, gates.seen)
            # An unkeyed call takes no root.
            unkeyed = await self._async_invoke(gateway.http, run.appId, _invokeBody(807))
            self.assertEqual(unkeyed.status_code, 200, unkeyed.text)

        await self._async_runScenario(
            async_scenario,
            substrateArgs=("--braft_opnet_state_machine_promise_max_live_roots_per_namespace=2",),
        )

    async def test_aKeyedCallWhoseSubstrateStopsAnsweringIs503AndResendingItIsSafe(
        self,
    ) -> None:
        async def async_scenario(run: _Run) -> None:
            factory = _CountingSessionFactory()
            # The default TTL: the warm invoke caches the app's resolution, so
            # every keyed call below runs on a cached one, whose 503 the route
            # must not retry on a fresh resolution (the scatter may have committed).
            gateway = await run.async_startGateway(factory)
            lookups = _LookupCounter(run.flowServer)
            warm = await self._async_invoke(gateway.http, run.appId, _invokeBody(900))
            self.assertEqual(warm.status_code, 200, warm.text)
            lookupsAfterWarm = lookups.count
            (client,) = factory.clients
            gates = run.gates
            clusterId = str(run.runContext.clusterId)

            # The scatter reaches the substrate and commits; then its stream drops
            # on every attempt, so the scatter gets no answer.
            scatterFailures = _StepFailures(client, operation="scatter", afterSend=True)
            scatterFailures.armed = True
            dropped = await self._async_invoke(
                gateway.http, run.appId, _keyedBody(901, "order-901")
            )
            scatterFailures.armed = False
            error = self.assertEnvelope(dropped, status=503, code="UNAVAILABLE", retryable=True)
            self.assertIn(
                "resending the same idempotency key and deadline to the same job is safe",
                error["message"],
            )
            self.assertIn("a resend is a new call on the new job", error["message"])
            self.assertEqual(scatterFailures.sent, 1)
            self.assertGreater(scatterFailures.failed, 1)
            self.assertIn(901, gates.seen)
            # Exactly one keyed attempt, on the cached resolution: one create
            # and one scatter that got no answer, and the app was not resolved again.
            trace901 = deriveTraceId(clusterId=clusterId, jobId=run.jobId, idempotencyKey="order-901")
            self.assertEqual(
                len(self._records(_SYNC_CLIENT_LOGGER, rf"keyed create trace_id={trace901} ")), 1
            )
            self.assertEqual(len(self._records(_SYNC_CLIENT_LOGGER, r"keyed scatter got no answer")), 1)
            self.assertEqual(lookups.count, lookupsAfterWarm)
            # The scatter had committed: the job ran the call, and resending the
            # same key and deadline answers its reply without running it again.
            resent = await self._async_invoke(
                gateway.http, run.appId, _keyedBody(901, "order-901")
            )
            self.assertEqual(resent.status_code, 200, resent.text)
            self.assertEqual(_verdictOf(resent).number, 901)
            self.assertEqual(gates.seen.count(901), 1)

            # The scatter is answered; then the await's stream drops on every
            # attempt while the job still runs the call.
            awaitFailures = _StepFailures(client, operation="await_future", afterSend=False)
            gates.hold(903)
            awaitFailures.armed = True
            dropped = await self._async_invoke(
                gateway.http, run.appId, _keyedBody(903, "order-903")
            )
            awaitFailures.armed = False
            self.assertEnvelope(dropped, status=503, code="UNAVAILABLE", retryable=True)
            self.assertGreater(awaitFailures.failed, 0)
            self.assertIn(903, gates.seen)
            # One keyed attempt here too: one create, and one await without an answer.
            trace903 = deriveTraceId(clusterId=clusterId, jobId=run.jobId, idempotencyKey="order-903")
            self.assertEqual(
                len(self._records(_SYNC_CLIENT_LOGGER, rf"keyed create trace_id={trace903} ")), 1
            )
            self.assertEqual(
                len(self._records(_SYNC_CLIENT_LOGGER, r"keyed await_future got no answer")), 1
            )
            self.assertEqual(lookups.count, lookupsAfterWarm)
            gates.release(903)
            resent = await self._async_invoke(
                gateway.http, run.appId, _keyedBody(903, "order-903")
            )
            self.assertEqual(resent.status_code, 200, resent.text)
            self.assertEqual(_verdictOf(resent).number, 903)
            # The gateway sent the call once: one scatter under the key's master
            # id carried it. The resend either read the settled root or, the
            # root still pending, found its scatter already carried. (The
            # sorter can see 903 twice: held past the substrate's pending-ack
            # window while the await failed, its input was redelivered to it,
            # the operators' own at-least-once delivery.)
            masterId = deriveMessageId(clusterId=clusterId, jobId=run.jobId, idempotencyKey="order-903")
            self.assertEqual(
                len(self._records(_SYNC_CLIENT_LOGGER, rf"keyed scatter carried the call .*master_message_id={masterId}")),
                1,
            )

        await self._async_runScenario(async_scenario)

    async def test_anEndedJobIsRefusedAndAnIdleSessionIsClosed(self) -> None:
        async def async_scenario(run: _Run) -> None:
            factory = _CountingSessionFactory()
            gateway = await run.async_startGateway(factory, sync_session_idle_seconds=1.0)
            adapter = gateway.app.state.sync_adapter
            jobId = uuid.UUID(run.jobId)

            first = await self._async_invoke(gateway.http, run.appId, _invokeBody(401))
            self.assertEqual(first.status_code, 200, first.text)
            # Idle past the bound with nothing in flight: the sweep closes it.
            await asyncio.sleep(1.2)
            await adapter.async_sweepOnce()
            self.assertEqual(adapter.cachedJobIds(), [])
            with self.assertRaisesRegex(RuntimeError, "is closed"):
                await factory.clients[0].async_call(
                    payload=_numberPayload(402),
                    payloadTypeUrl=_NUMBER_TYPE_URL,
                    payloadSerializationFormat=opnet_types_pb2.OpNetPayloadType.PROTO,
                )
            # The next invoke builds a new one.
            second = await self._async_invoke(gateway.http, run.appId, _invokeBody(403))
            self.assertEqual(second.status_code, 200, second.text)
            self.assertEqual(factory.calls, 2)

            # A call in flight when the job ends.
            run.gates.hold(405)
            inFlight = asyncio.create_task(
                self._async_invoke(gateway.http, run.appId, _invokeBody(405, timeout_ms=30000))
            )
            await run.gates.async_waitEntered(405)
            await run.runContext.flowServerStub.CancelJob(
                flow_server_pb2.CancelJobRequest(job_id=run.jobId, reason="test")
            )
            await adapter.async_sweepOnce()
            # Still cached, its call still in flight, but admitting nothing.
            self.assertEqual(adapter.cachedJobIds(), [jobId])
            # The cached resolution names the job, whose session refuses: the
            # entry is invalidated and the app resolved again, which finds the
            # job cancelling (still the app's, not running) or, once its
            # teardown finished, no active job at all.
            refused = await self._async_invoke(gateway.http, run.appId, _invokeBody(407))
            self.assertIn(refused.status_code, (409, 404), refused.text)
            if refused.status_code == 409:
                error = self.assertEnvelope(
                    refused, status=409, code="FAILED_PRECONDITION", retryable=False
                )
                self.assertEqual(error["message"], "job is not running")
            else:
                self.assertEnvelope(refused, status=404, code="JOB_NOT_FOUND", retryable=False)
            self.assertNotIn(407, run.gates.seen)
            run.gates.release(405)
            # Answered or unknown, depending on whether the teardown got to the
            # operators first; never a refusal.
            self.assertIn((await inFlight).status_code, (200, 504))
            # Drained: closed and dropped.
            await self._async_waitFor(lambda: adapter.cachedJobIds() == [])
            await self._async_waitForStatus(run, "CANCELLED")
            # The app has no active job any more.
            again = await self._async_invoke(gateway.http, run.appId, _invokeBody(409))
            self.assertEnvelope(again, status=404, code="JOB_NOT_FOUND", retryable=False)
            self.assertEqual(factory.calls, 2)

        await self._async_runScenario(async_scenario)

    async def test_shutdownDrainsCallsInFlightAndEndsTheRestUnknown(self) -> None:
        async def async_scenario(run: _Run) -> None:
            # Answered within the drain window.
            # Wide enough for the steps below on a loaded runner.
            gateway = await run.async_startGateway(_CountingSessionFactory(), sync_drain_seconds=30.0)
            adapter = gateway.app.state.sync_adapter
            caller = httpx.AsyncClient(
                transport=httpx.AsyncHTTPTransport(uds=gateway.socketPath), base_url=ORIGIN
            )
            run.gates.hold(501)
            drained = asyncio.create_task(self._async_invoke(caller, run.appId, _invokeBody(501)))
            await run.gates.async_waitEntered(501)
            stopping = asyncio.create_task(gateway.async_stop())
            await self._async_waitFor(lambda: adapter.isShuttingDown())
            # Admission is closed while it drains: a new invoke is refused, retryable.
            late = httpx.AsyncClient(
                transport=httpx.AsyncHTTPTransport(uds=gateway.socketPath), base_url=ORIGIN
            )
            refused = await self._async_invoke(late, run.appId, _invokeBody(503))
            self.assertEnvelope(refused, status=503, code="UNAVAILABLE", retryable=True)
            await late.aclose()
            run.gates.release(501)
            answered = await drained
            self.assertEqual(answered.status_code, 200, answered.text)
            self.assertEqual(_verdictOf(answered).number, 501)
            await stopping
            await caller.aclose()
            self.assertNotIn(503, run.gates.seen)

            # Still held when the drain window closes: the session is closed
            # under it and the caller is told the outcome is unknown.
            gateway = await run.async_startGateway(_CountingSessionFactory(), sync_drain_seconds=1.0)
            caller = httpx.AsyncClient(
                transport=httpx.AsyncHTTPTransport(uds=gateway.socketPath), base_url=ORIGIN
            )
            run.gates.hold(511)
            abandoned = asyncio.create_task(
                self._async_invoke(caller, run.appId, _invokeBody(511, timeout_ms=60000))
            )
            await run.gates.async_waitEntered(511)
            # Ended by the drain, not by the call's own 60 s timeout, which
            # would outlast this guard.
            await asyncio.wait_for(gateway.async_stop(), timeout=45.0)
            unknown = await asyncio.wait_for(abandoned, timeout=45.0)
            self.assertEnvelope(unknown, status=504, code="OUTCOME_UNKNOWN", retryable=False)
            await caller.aclose()
            run.gates.release(511)
            run.gateways = []

        await self._async_runScenario(async_scenario)

    async def test_appsWhoseJobCannotBeInvokedAreRefused(self) -> None:
        async def async_scenario(run: _Run) -> None:
            factory = _CountingSessionFactory()
            gateway = await run.async_startGateway(factory)
            http = gateway.http
            lookups = _LookupCounter(run.flowServer)

            # No active job for the app; an app id the pattern refuses, before
            # any Flow Server call.
            unknown = await self._async_invoke(http, f"{run.appId}-none", _invokeBody(601))
            self.assertEnvelope(unknown, status=404, code="JOB_NOT_FOUND", retryable=False)
            self.assertEqual(lookups.count, 1)
            for segment in ("has%20space", "a" * 129, "a~b"):
                with self.subTest(appId=segment):
                    invalid = await self._async_invoke(http, segment, _invokeBody(601))
                    self.assertEnvelope(
                        invalid, status=400, code="INVALID_ARGUMENT", retryable=False
                    )
            self.assertEqual(lookups.count, 1)

            # An asynchronous job: the job's own row, as Flow Server reads it.
            row = await run.async_jobRow()
            await run.async_updateJob(job_type="ASYNCHRONOUS")
            try:
                refused = await self._async_invoke(http, run.appId, _invokeBody(603))
            finally:
                await run.async_updateJob(job_type=row.job_type)
            error = self.assertEnvelope(
                refused, status=409, code="FAILED_PRECONDITION", retryable=False
            )
            self.assertEqual(error["message"], "job is not a running synchronous job")

            # A job not started yet: retryable, and not cached. (`CREATED`
            # only: Flow Server's create loop would act on a `SUBMITTED` row.)
            await run.async_updateJob(status="CREATED")
            try:
                before = lookups.count
                notStarted = await self._async_invoke(http, run.appId, _invokeBody(603))
                again = await self._async_invoke(http, run.appId, _invokeBody(603))
            finally:
                await run.async_updateJob(status="STARTED")
            for response in (notStarted, again):
                error = self.assertEnvelope(
                    response, status=409, code="JOB_NOT_STARTED", retryable=True
                )
                self.assertNotIn(run.jobId, response.text)
            self.assertEqual(lookups.count - before, 2)

            # Config Query unreachable: the session cannot be set up, retryable.
            noConfig = await run.async_startGateway(
                _CountingSessionFactory(),
                config_query_target=f"{run.configQueryTarget}.absent",
            )
            unreachable = await self._async_invoke(noConfig.http, run.appId, _invokeBody(605))
            error = self.assertEnvelope(
                unreachable, status=503, code="UNAVAILABLE", retryable=True
            )
            self.assertNotIn(run.configQueryTarget, unreachable.text)

            # The app id moves to a newer job between the gateway's resolution
            # and its ownership check before the factory (the second lookup).
            movedAppId = f"{run.appId}-moved"
            newerJob: dict[str, str] = {}

            async def async_moveAppIdToANewerJob() -> None:
                await run.async_updateJob(app_id=movedAppId)
                submitted = await run.runContext.flowServerStub.SubmitJob(
                    flow_server_pb2.SubmitJobRequest(
                        owner="owner@example.com",
                        cluster_id=str(run.runContext.clusterId),
                        serialized_dag=buildEvenOddDag().SerializeToString(),
                        app_id=run.appId,
                    )
                )
                newerJob["job_id"] = submitted.job_id

            run.flowServer.armIngressHook(async_moveAppIdToANewerJob, onLookup=2)
            moved = await self._async_invoke(http, run.appId, _invokeBody(607))
            error = self.assertEnvelope(moved, status=409, code="FAILED_PRECONDITION", retryable=False)
            self.assertEqual(error["message"], "the job's app id now belongs to another job")
            self.assertTrue(newerJob)
            self.assertNotEqual(newerJob["job_id"], run.jobId)

            # None of the refusals built or kept a session, and none sent anything.
            self.assertEqual(factory.calls, 0)
            self.assertEqual(gateway.app.state.sync_adapter.cachedJobIds(), [])
            self.assertEqual(run.gates.seen, [])

            # The job loses its app id between the gateway's check and the
            # factory's own lookup (the third): the factory's NOT_FOUND is
            # the same 409 the check before it answers, not a 404.
            async def async_dropTheAppId() -> None:
                await run.async_updateJob(app_id=f"{run.appId}-gone")

            run.flowServer.armIngressHook(async_dropTheAppId, onLookup=3)
            try:
                gone = await self._async_invoke(http, movedAppId, _invokeBody(611))
            finally:
                await run.async_updateJob(app_id=movedAppId)
            error = self.assertEnvelope(gone, status=409, code="FAILED_PRECONDITION", retryable=False)
            self.assertEqual(error["message"], "job is not a running synchronous job")
            self.assertEqual(factory.calls, 1)
            self.assertEqual(factory.clients, [])

            # The app id moves to a newer job after the factory's lookup (the
            # fourth): the session the factory built is refused and closed.
            secondMovedAppId = f"{run.appId}-moved-again"

            async def async_moveAppIdAgain() -> None:
                await run.async_updateJob(app_id=secondMovedAppId)
                await run.runContext.flowServerStub.SubmitJob(
                    flow_server_pb2.SubmitJobRequest(
                        owner="owner@example.com",
                        cluster_id=str(run.runContext.clusterId),
                        serialized_dag=buildEvenOddDag().SerializeToString(),
                        app_id=movedAppId,
                    )
                )

            run.flowServer.armIngressHook(async_moveAppIdAgain, onLookup=4)
            movedAfter = await self._async_invoke(http, movedAppId, _invokeBody(613))
            error = self.assertEnvelope(
                movedAfter, status=409, code="FAILED_PRECONDITION", retryable=False
            )
            self.assertEqual(error["message"], "the job's app id now belongs to another job")
            self.assertEqual(factory.calls, 2)
            self.assertEqual(len(factory.clients), 1)
            self.assertEqual(gateway.app.state.sync_adapter.cachedJobIds(), [])
            with self.assertRaisesRegex(RuntimeError, "is closed"):
                await factory.clients[0].async_call(
                    payload=_numberPayload(615),
                    payloadTypeUrl=_NUMBER_TYPE_URL,
                    payloadSerializationFormat=opnet_types_pb2.OpNetPayloadType.PROTO,
                )
            self.assertEqual(run.gates.seen, [])

            # The job, under the app id it now holds, still answers.
            answered = await self._async_invoke(http, secondMovedAppId, _invokeBody(609))
            self.assertEqual(answered.status_code, 200, answered.text)
            self.assertEqual(_verdictOf(answered).number, 609)
            self.assertEqual(factory.calls, 3)

        await self._async_runScenario(async_scenario)

    async def test_anAppsNewJobIsReachedOnceTheCachedOnesSessionRefuses(self) -> None:
        async def async_scenario(run: _Run) -> None:
            factory = _CountingSessionFactory()
            gateway = await run.async_startGateway(factory)
            adapter = gateway.app.state.sync_adapter
            lookups = _LookupCounter(run.flowServer)
            first = await self._async_invoke(gateway.http, run.appId, _invokeBody(901))
            self.assertEqual(first.status_code, 200, first.text)
            # The resolution, and the session's three (check, factory, check).
            self.assertEqual(lookups.count, 4)
            # Within the TTL the app is not resolved again.
            second = await self._async_invoke(gateway.http, run.appId, _invokeBody(903))
            self.assertEqual(second.status_code, 200, second.text)
            self.assertEqual(lookups.count, 4)

            # The job ends and a new running synchronous job takes its app id
            # (a row on the same substrate handles, so its calls are answered
            # by the same operators); the gateway's resolution still names the
            # old job, whose session the sweep stops.
            row = await run.async_jobRow()
            newJobId = await run.async_copyStartedJob()
            try:
                await run.async_updateJob(app_id=f"{run.appId}-ended", status="FINISHED")
                await run.async_updateJob(str(newJobId), app_id=run.appId)
                await adapter.async_sweepOnce()
                await self._async_waitFor(lambda: adapter.cachedJobIds() == [])

                reached = await self._async_invoke(gateway.http, run.appId, _invokeBody(905))
                # The call on the cached entry failed with nothing sent, the
                # entry was invalidated, and the one retry reached the new job.
                self.assertEqual(reached.status_code, 200, reached.text)
                self.assertEqual(_verdictOf(reached).number, 905)
                self.assertEqual(adapter.cachedJobIds(), [newJobId])
                self.assertEqual(factory.calls, 2)
                invokes = [
                    r
                    for r in self.logs.records
                    if r.name == _ACCESS_LOGGER and r.route == "/v1/apps/{app_id}:invoke"
                ]
                self.assertEqual(invokes[-1].job_id, str(newJobId))
                self.assertNotIn(str(newJobId), reached.text)
            finally:
                await run.async_updateJob(str(newJobId), app_id=f"{run.appId}-copy", status="CANCELLED")
                await run.async_updateJob(app_id=row.app_id, status="STARTED")

        await self._async_runScenario(async_scenario)

    async def test_theInvokesDeadlineBoundsSessionCreationAndNothingIsSent(self) -> None:
        async def async_scenario(run: _Run) -> None:
            factory = _CountingSessionFactory()
            gateway = await run.async_startGateway(factory)
            adapter = gateway.app.state.sync_adapter
            entered = asyncio.Event()
            released = asyncio.Event()

            async def async_holdTheRead() -> None:
                entered.set()
                await released.wait()

            # Flow Server holds the creation's ownership read before the
            # factory: the second lookup, after the app's resolution.
            run.flowServer.armIngressHook(async_holdTheRead, onLookup=2)
            # Bounded so a creation the deadline does not cover fails the test
            # rather than hang it. The hook holds the read, so the deadline
            # only has to outlast reaching it.
            unkeyed = asyncio.create_task(
                self._async_invoke(
                    gateway.http, run.appId, _invokeBody(801, timeout_ms=_HELD_TIMEOUT_MS)
                )
            )
            await asyncio.wait_for(entered.wait(), timeout=90.0)
            # A keyed call waiting on the same held creation, sent once the
            # read is held so both deadlines end well inside the creation's
            # own shared bound.
            keyed = asyncio.create_task(
                self._async_invoke(
                    gateway.http, run.appId, _keyedBody(805, "order-805", timeout_ms=_HELD_TIMEOUT_MS)
                )
            )
            timedOut, timedOutKeyed = await asyncio.wait_for(
                asyncio.gather(unkeyed, keyed), timeout=90.0
            )
            error = self.assertEnvelope(
                timedOut, status=504, code="DEADLINE_EXCEEDED", retryable=True
            )
            self.assertEqual(error["message"], "the deadline passed before the invocation was sent")
            self.assertNotIn(801, run.gates.seen)
            # The keyed call's too, but not retryable: its client's window for
            # the key has closed (design §9).
            self.assertEnvelope(
                timedOutKeyed, status=504, code="DEADLINE_EXCEEDED", retryable=False
            )
            self.assertNotIn(805, run.gates.seen)
            self.assertEqual(adapter.inFlight(), 0)
            # Only the request's wait ended: the shared creation runs on.
            self.assertEqual(list(adapter._creations), [uuid.UUID(run.jobId)])

            released.set()
            await self._async_waitFor(lambda: adapter.cachedJobIds() == [uuid.UUID(run.jobId)])
            answered = await self._async_invoke(gateway.http, run.appId, _invokeBody(803))
            self.assertEqual(answered.status_code, 200, answered.text)
            self.assertEqual(factory.calls, 1)
            self.assertNotIn(801, run.gates.seen)

        await self._async_runScenario(async_scenario)

    async def test_sessionCreationAndTheStatusSweepAreBounded(self) -> None:
        async def async_scenario(run: _Run) -> None:
            # A factory that never returns: the invoke is refused retryable
            # within the creation bound, which the test sets through the module
            # attribute the adapter reads per creation. The factory is the
            # gate, so the bound only has to outlast reaching it.
            original = sync_adapter._SESSION_CREATE_SECONDS
            sync_adapter._SESSION_CREATE_SECONDS = 20.0
            try:
                gate = asyncio.Event()
                factory = _CountingSessionFactory(gate=gate)
                gateway = await run.async_startGateway(factory)
                adapter = gateway.app.state.sync_adapter
                hung = await asyncio.wait_for(
                    # Its own deadline past the creation bound, which is what is tested.
                    self._async_invoke(gateway.http, run.appId, _invokeBody(701, timeout_ms=60000)),
                    timeout=90.0,
                )
                error = self.assertEnvelope(hung, status=503, code="UNAVAILABLE", retryable=True)
                self.assertEqual(
                    error["message"], "the job's substrate is unavailable; nothing was sent"
                )
                self.assertEqual(adapter._creations, {})
                self.assertEqual(adapter.inFlight(), 0)
                self.assertEqual(adapter.cachedJobIds(), [])
                # The next invoke starts a creation of its own.
                gate.set()
                answered = await self._async_invoke(gateway.http, run.appId, _invokeBody(703))
                self.assertEqual(answered.status_code, 200, answered.text)
                self.assertEqual(factory.calls, 2)
            finally:
                sync_adapter._SESSION_CREATE_SECONDS = original
            await run.async_stopGateways()

            # Status reads that never answer: the sweep returns at its interval,
            # having started the reads concurrently and evicted the idle one
            # first. The reads are held, so the interval only has to outlast
            # reaching them. The adapter is the app's own,
            # built without its background sweeper so the test drives it, on
            # a clock the test moves: the idle bound keeps its default, and
            # only the clock -- never how long setup took -- makes a session
            # idle.
            copies = [await run.async_copyStartedJob() for _ in range(3)]
            config = run.gatewayConfig()
            idleSeconds = config.sync_session_idle_seconds
            flowAdapter = buildFlowAdapter(config)
            factory = _CountingSessionFactory()
            clock = _ManualClock()
            adapter = buildSyncAdapter(
                config,
                flowAdapter,
                sweepIntervalSeconds=_HELD_SWEEP_INTERVAL_SECONDS,
                sessionFactory=factory,
                clock=clock.now,
            )
            rotating: sync_adapter.SyncAdapter | None = None
            originalConcurrency = sync_adapter._SWEEP_STATUS_CONCURRENCY
            try:
                jobId = uuid.UUID(run.jobId)
                await self._async_openSessionSendingNothing(adapter, jobId)
                # The job's session has now been idle for the whole bound;
                # the copies' are opened at this instant and are not idle.
                clock.advance(idleSeconds)
                for copyId in copies:
                    await self._async_openSessionSendingNothing(adapter, copyId)
                self.assertEqual(sorted(adapter.cachedJobIds()), sorted([jobId, *copies]))
                run.flowServer.holdStatusReads(jobId, *copies)
                readsBefore = run.flowServer.statusReadsEntered
                # Returned at all: a sweep that waited for its reads never would.
                await asyncio.wait_for(adapter.async_sweepOnce(), timeout=_SWEEP_GUARD_SECONDS)
                self.assertGreaterEqual(run.flowServer.statusReadsEntered - readsBefore, 3)
                # The idle session was evicted and closed; the unread ones
                # are left admitting for the next sweep.
                self.assertEqual(sorted(adapter.cachedJobIds()), sorted(copies))
                with self.assertRaisesRegex(RuntimeError, "is closed"):
                    await factory.clients[0].async_call(
                        payload=_numberPayload(705),
                        payloadTypeUrl=_NUMBER_TYPE_URL,
                        payloadSerializationFormat=opnet_types_pb2.OpNetPayloadType.PROTO,
                    )
                run.flowServer.releaseStatusReads()
                await adapter.async_drainAndClose()

                # A Flow Server that answers one status read per sweep: one
                # read at a time (the module's sweep concurrency, which each
                # sweep reads, set to 1), each sweep's first read answered and
                # the rest held past its interval. Each sweep starts at the
                # first session the last one did not read, so three sweeps
                # read the three jobs in turn rather than the first one three
                # times.
                sync_adapter._SWEEP_STATUS_CONCURRENCY = 1
                rotating = buildSyncAdapter(
                    config,
                    flowAdapter,
                    sweepIntervalSeconds=_HELD_SWEEP_INTERVAL_SECONDS,
                    sessionFactory=factory,
                    clock=clock.now,
                )
                for copyId in copies:
                    await self._async_openSessionSendingNothing(rotating, copyId)
                ordered = sorted(copies)
                firstReads = []
                for answered in ordered:
                    run.flowServer.holdStatusReads(*(copyId for copyId in ordered if copyId != answered))
                    readsBefore = len(run.flowServer.statusReadJobIds)
                    await asyncio.wait_for(rotating.async_sweepOnce(), timeout=_SWEEP_GUARD_SECONDS)
                    firstReads.append(run.flowServer.statusReadJobIds[readsBefore])
                run.flowServer.releaseStatusReads()
                self.assertEqual(firstReads, ordered)
                self.assertEqual(sorted(rotating.cachedJobIds()), sorted(copies))
                await rotating.async_drainAndClose()

                # Two reads at a time, the first in order held past the
                # interval while the other two complete: the next sweep
                # starts at that first, unread job -- not past the count of
                # reads that completed, which would be the third.
                sync_adapter._SWEEP_STATUS_CONCURRENCY = 2
                rotating = buildSyncAdapter(
                    config,
                    flowAdapter,
                    sweepIntervalSeconds=_HELD_SWEEP_INTERVAL_SECONDS,
                    sessionFactory=factory,
                    clock=clock.now,
                )
                for copyId in copies:
                    await self._async_openSessionSendingNothing(rotating, copyId)
                run.flowServer.holdStatusReads(ordered[0])
                readsBefore = len(run.flowServer.statusReadJobIds)
                await asyncio.wait_for(rotating.async_sweepOnce(), timeout=_SWEEP_GUARD_SECONDS)
                self.assertEqual(sorted(run.flowServer.statusReadJobIds[readsBefore:]), ordered)
                # The next sweep, one read at a time so its first is its start.
                run.flowServer.releaseStatusReads()
                sync_adapter._SWEEP_STATUS_CONCURRENCY = 1
                readsBefore = len(run.flowServer.statusReadJobIds)
                await asyncio.wait_for(rotating.async_sweepOnce(), timeout=_SWEEP_GUARD_SECONDS)
                self.assertEqual(run.flowServer.statusReadJobIds[readsBefore], ordered[0])
                self.assertEqual(sorted(rotating.cachedJobIds()), ordered)
            finally:
                sync_adapter._SWEEP_STATUS_CONCURRENCY = originalConcurrency
                run.flowServer.releaseStatusReads()
                await adapter.async_drainAndClose()
                if rotating is not None:
                    await rotating.async_drainAndClose()
                await flowAdapter.async_close()
                for copyId in copies:
                    await run.async_updateJob(str(copyId), status="CANCELLED")

            # A creation the drain cancels: its waiter is refused as shutting
            # down, through the envelope, not left to a bare cancellation.
            factory = _CountingSessionFactory(gate=asyncio.Event())
            gateway = await run.async_startGateway(factory)
            adapter = gateway.app.state.sync_adapter
            waiting = asyncio.create_task(
                self._async_invoke(gateway.http, run.appId, _invokeBody(707))
            )
            await self._async_waitFor(lambda: factory.calls == 1)
            await adapter.async_drainAndClose()
            refused = await asyncio.wait_for(waiting, timeout=60.0)
            error = self.assertEnvelope(refused, status=503, code="UNAVAILABLE", retryable=True)
            self.assertEqual(error["message"], "the cluster API is shutting down")
            self.assertEqual(adapter.inFlight(), 0)
            self.assertEqual(run.gates.seen, [703])

        await self._async_runScenario(async_scenario)

    async def _async_openSessionSendingNothing(
        self, adapter: sync_adapter.SyncAdapter, jobId: uuid.UUID
    ) -> None:
        """Create `jobId`'s session as an invoke's first step does; nothing is sent.

        An invoke whose deadline has already passed is refused before the
        session is looked up, so the session is opened directly.
        """
        await adapter._async_sessionFor(jobId)
        self.assertIn(jobId, adapter.cachedJobIds())

    async def test_payloadsHandlesAndTargetsAreNeverLogged(self) -> None:
        async def async_scenario(run: _Run) -> None:
            # Every logger at DEBUG, so what keeps this green is that the
            # gateway's own records carry nothing, not that they sit above
            # DEBUG. The sync client's own INFO records do name the handles:
            # that is the relocated client's logging, not the gateway's, so
            # only the gateway's loggers are asserted on.
            root = logging.getLogger()
            previousLevel = root.level
            root.setLevel(logging.DEBUG)
            try:
                # The connection IDs are in Flow Server memory, not the row.
                ingress = await run.flowServer.async_ingressFor(run.appId)
                secrets = [
                    ingress.producer_handle.strip(),
                    ingress.return_consumer_handle.strip(),
                    ingress.return_queue_link_ref.strip(),
                    *run.substrateTargets,
                    run.configQueryTarget,
                ]
                self.assertTrue(all(secrets))
                # The body limit set small, so the oversize body below is refused by it.
                gateway = await run.async_startGateway(
                    _CountingSessionFactory(), max_request_body_bytes=256 * 1024
                )
                number = 987654321
                payloadBase64 = base64.b64encode(_numberPayload(number)).decode("ascii")
                self.logs.records.clear()

                answered = await self._async_invoke(gateway.http, run.appId, _invokeBody(number))
                self.assertEqual(answered.status_code, 200, answered.text)
                answeredBase64 = answered.json()["payload_base64"]
                marker = "secret-invoke-payload-7f3k"
                oversize = await self._async_invoke(
                    gateway.http,
                    run.appId,
                    {
                        **_invokeBody(1),
                        "payload_base64": base64.b64encode(marker.encode() * 70000).decode(),
                    },
                )
                self.assertEqual(oversize.status_code, 413, oversize.text)
                run.gates.hold(number + 2)
                timedOut = await self._async_invoke(
                    gateway.http, run.appId, _invokeBody(number + 2, timeout_ms=_HELD_TIMEOUT_MS)
                )
                self.assertEqual(timedOut.status_code, 504, timedOut.text)
                run.gates.release(number + 2)
            finally:
                root.setLevel(previousLevel)

            for response in (answered, oversize, timedOut):
                for secret in secrets:
                    self.assertNotIn(secret, response.text)
            gatewayRecords = [
                r for r in self.logs.records if r.name.startswith(_GATEWAY_LOGGER_PREFIX)
            ]
            self.assertTrue(gatewayRecords)
            for record in gatewayRecords:
                rendered = f"{record.getMessage()} {record.__dict__}"
                for secret in (
                    payloadBase64,
                    answeredBase64,
                    marker,
                    base64.b64encode(marker.encode() * 3).decode()[:40],
                    *secrets,
                ):
                    self.assertNotIn(secret, rendered, record.name)
            # A body whose declared length is over the cap is refused before
            # routing: its access record's route is `<unmatched>`, and the
            # cap's own record before it carries no route at all.
            accessRecords = [
                r
                for r in gatewayRecords
                if r.name == _ACCESS_LOGGER
                and getattr(r, "route", None) in ("/v1/apps/{app_id}:invoke", "<unmatched>")
            ]
            self.assertEqual(
                [(r.route, r.status) for r in accessRecords],
                [
                    ("/v1/apps/{app_id}:invoke", 200),
                    ("<unmatched>", 413),
                    ("/v1/apps/{app_id}:invoke", 504),
                ],
            )
            invokes = [r for r in accessRecords if r.route == "/v1/apps/{app_id}:invoke"]
            self.assertTrue(all(r.job_id == run.jobId for r in invokes))
            # The session's creation is a debug event carrying only the job id.
            created = [r for r in gatewayRecords if r.getMessage() == "created a sync session"]
            self.assertEqual([r.job_id for r in created], [run.jobId])

        await self._async_runScenario(async_scenario)


def _substrateSnapshot(substrateTargets: tuple[str, ...]) -> ConfigSnapshot:
    """What `BraftOpnetSubstrateComponent.buildConfigExports` exports, for these replicas."""

    def record(key: str, value, valueType: str) -> ConfigKeyRecord:
        return ConfigKeyRecord(
            key=key,
            value=value,
            metadata=ConfigKeyMetadata(
                key=key,
                description="Braft sidecar data-plane endpoint target.",
                owner_component="opnet-substrate",
                value_type=valueType,
                visibility="public",
            ),
        )

    return ConfigSnapshot.fromRecords(
        [
            record("opnet.substrate.data_plane_target", substrateTargets[0], "string"),
            record(
                "opnet.substrate.data_plane_targets",
                ConfigListValue(items=tuple(substrateTargets)),
                "list",
            ),
        ]
    )


class SerializationFormatNameTest(unittest.TestCase):
    """The invoke answer names the result's serialization format. Proto3 enums
    are open: an operator built against a newer `opnet_types.proto` can return
    a value this gateway does not know, which must be answered unspecified
    rather than failing the invoke after the job ran."""

    def test_knownFormatIsAnsweredByName(self) -> None:
        self.assertEqual(
            jobs_routes._serializationFormatName(opnet_types_pb2.OpNetPayloadType.PROTO),
            "PROTO",
        )

    def test_unknownFormatIsAnsweredUnspecified(self) -> None:
        self.assertEqual(
            jobs_routes._serializationFormatName(99),
            "SERIALIZATION_FORMAT_UNSPECIFIED",
        )


if __name__ == "__main__":
    unittest.main()
