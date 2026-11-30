"""Flow Server admitting jobs and launching them under identity ServiceAccounts.

The whole path, with every component real. A real Flow Server over the flow
schema's own in-memory PostgreSQL; a real Security Controller on a UNIX socket
over the *security* schema's own in-memory PostgreSQL, with real enrollment,
real Flow Server certification, the real token exchange, the real admitter and
the real workload store behind it; real Ed25519 keys and real capability tokens
from the real minter; the real Kubernetes deployment builder and the real
`KubernetesExecutor` rendering the launches Flow Server produces into
`FakeKubernetesApi`. The only fakes are `FakeSimApi` and `FakeKubernetesApi`,
the two this stack fixes, plus the recording executor-control client that
already exists in `flow_server_test` to capture `LaunchRequest`s.

There is no `unittest.mock` in this file. Where a failure has to be injected it
is injected through a real seam: `FakeKubernetesApi.queueApiError` for a
Kubernetes fault, and a subclass of the real `SecurityControllerClient` for the
one test that needs `ReleaseJob` to fail.

What each test pins, in the order a job meets them:

1. a submission with a valid token is admitted, and the launch it produces
   carries the identity's namespace, ServiceAccount and hash -- asserted
   against the Deployment `FakeKubernetesApi` ends up holding, not against the
   request Flow Server sent;
2. a graph naming an identity the token does not grant is refused before any
   launch and leaves no job row;
3. the server hashes the DAG bytes it *received*, never a re-serialization of
   the message it parsed -- proved once deterministically, with a non-canonical
   field order, and once the way it happens in production, with a token minted
   in a separate interpreter over a graph full of protobuf map entries and
   submitted across a real gRPC connection;
4. everything else the token covers: init-args overrides and owner are both
   inside the binding, and a request that differs in any of them is
   refused before the `jti` is burnt;
5. a retry is answered with the job the token produced -- including after the
   token has expired, because the id would otherwise be unreachable;
6. `ResolveServiceAccount` refusing with `FAILED_PRECONDITION` is retried and
   succeeds once the Security Controller finishes creating the objects;
7. cancelling releases the identity reference, observed in the Security
   Controller's own store;
8. a Flow Server whose release path fails leaves the reference behind, and the
   next `ReportLiveJobs` drops it;
9. a release issued while a launch is in flight waits for it, and no launch for
   that job starts afterwards;
10. a launch attempted after a release asks the Security Controller nothing;
11. a job submitted by LORe reference is fetched through the real Security
    Controller, hashed over the fetched bytes and admitted, every fetch refusal
    reaches the submitter as its own status, and everything that can refuse a
    reference without its bytes does so before the fetch. LORe itself is the
    scripted fetcher behind the real `FlowServerApi`
    (`security_controller_harness._ScriptedJobArtifactFetcher`).
"""

from __future__ import annotations

import argparse
import asyncio
import base64
import contextlib
import datetime
import hashlib
import json
import logging
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time
import unittest
import uuid

from cryptography.hazmat.primitives import serialization
from grpclib import GRPCError
from grpclib.client import Channel
from grpclib.const import Status
from grpclib.server import Server
from sqlalchemy import func, select
from sqlalchemy.exc import DBAPIError, IntegrityError, OperationalError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from lumecode.crdb.schemas.flow.db_orm_models import TabFlowJobs
from lumecode.iam.job_capability_tokens.contract import (
    jobSubmissionHash,
    jobSubmissionHashHex,
)
from lumecode.actgraph.runtime.v1.executor import executor_control_service_pb2
from lumecode.actgraph.runtime.v1.executor.kubernetes.deployment_builder import (
    KubernetesDeploymentBuilder,
)
from lumecode.actgraph.runtime.v1.executor.kubernetes.kubernetes_executor import (
    KubernetesExecutor,
)
from lumecode.actgraph.runtime.v1.executor.kubernetes.tests.fake_kubernetes_api import (
    OPERATION_CREATE_NETWORK_POLICY,
    RecordedReconcileRow,
    RecordingReconcileStateWriter,
)
from lumecode.actgraph.runtime.v1.executor.workload_lifecycle import (
    ReconcileSnapshot,
    WorkloadIdentity,
)
from lumecode.actgraph.runtime.v1.flow_server import (
    dag_pb2,
    flow_server as flow_server_module,
    flow_server_grpc,
    flow_server_pb2,
)
from lumecode.actgraph.runtime.v1.flow_server.flow_server import (
    _overridesForHashing,
)
from lumecode.actgraph.runtime.v1.flow_server.identity_resolution import (
    identityKeyForNamespace,
)
from lumecode.actgraph.runtime.v1.flow_server.owner_subject import (
    OWNER_USER_ID_NAMESPACE,
    ownerUserId,
)
from lumecode.actgraph.runtime.v1.flow_server.security_controller_client import (
    ProjectedServiceAccountToken,
    SecurityControllerClient,
)
from lumecode.actgraph.runtime.v1.flow_server.tests import (
    flow_server_test as flow_server_test_module,
)
from lumecode.actgraph.runtime.v1.flow_server.tests.operator_launch_integration_test import (
    _PlannedNodeStatus,
    _StatefulOpNetManagerClient,
)
from lumecode.actgraph.runtime.v1.flow_server.capability_token_source import (
    resolveCapabilityToken,
)
# The `fake`-mode deploy path's own two halves: the function that generates the
# cluster's fixed capability token and the module that stores it where a
# submit reads it. Imported rather than copied, so this test cannot agree with
# a spelling `lumectl` does not use.
from lumecode.actgraph.cluster import fake_authority_bootstrap as fakeAuthorityBootstrap
from lumecode.actgraph.local_state import local_state
from lumecode.actgraph.runtime.v1.opnet import opnet_types_pb2
from lumecode.actgraph.runtime.v1.flow_server.tests.security_controller_harness import (
    CONTROL_NAMESPACE,
    DEFAULT_OWNER,
    IDENTITY_SERVICE_ACCOUNT_NAME,
    SecurityControllerHarness,
    _ScriptedJobArtifactFetcher,
    _UnknownOutcomeApiService,
)
from lumecode.actgraph.security_controller.workload.job_artifact_fetch import (
    FetchOutcome,
    FetchResult,
)

logger = logging.getLogger(__name__)

# The executor's configured operator namespace. Deliberately not any identity's
# namespace: a builder or a Flow Server that fell back to configuration would
# put the Deployment here, and every placement assertion below would fail.
_CONFIGURED_OPERATOR_NAMESPACE = "lumeflow-operators"

# How long the release is given to run to completion while a launch is in
# flight. Real seconds, because the thing being ruled out is a real
# interleaving: the cancel path with no serialization finishes in well under
# this, so a lock that is not held shows up as a release that completed.
_RELEASE_RACE_WINDOW_SECONDS = 5.0

# How long a submission held open at a real seam is given to reach that seam,
# and to finish once it is let go. Real seconds against a real database, so it
# is generous: the failure it bounds is a test that would otherwise hang.
_SUBMISSION_WINDOW_SECONDS = 30.0


def _nonCanonicalFieldOrder(dag: dag_pb2.Dag) -> bytes:
    """The same graph, encoded with its fields out of field-number order.

    protobuf accepts fields in any order and merges repeats, but
    `SerializeToString()` always emits them sorted by field number. Encoding
    the operators (field 2) after everything else therefore produces bytes that
    parse to exactly this message and that no re-serialization will reproduce.
    """
    withoutOperators = dag_pb2.Dag()
    withoutOperators.CopyFrom(dag)
    del withoutOperators.operators[:]
    operatorsOnly = dag_pb2.Dag()
    operatorsOnly.operators.extend(dag.operators)
    return withoutOperators.SerializeToString() + operatorsOnly.SerializeToString()


def setUpModule() -> None:
    flow_server_test_module.setUpModule()


def tearDownModule() -> None:
    flow_server_test_module.tearDownModule()


class _RecordingExecutorControlClient:
    """Records `LaunchRequest`s and answers them, delegating everything else.

    Not a mock: `Create` and `Destroy` go to the real executor control service,
    and only `Launch` is intercepted -- because the launch payload is what this
    file is about and the real Kubernetes backend is driven from the recorded
    request explicitly, further down, rather than implicitly here.
    """

    def __init__(self, realClient) -> None:
        self._realClient = realClient
        self.launchRequests: list[executor_control_service_pb2.LaunchRequest] = []

    def __getattr__(self, name: str):
        return getattr(self._realClient, name)

    async def Launch(self, request):
        recorded = executor_control_service_pb2.LaunchRequest()
        recorded.CopyFrom(request)
        self.launchRequests.append(recorded)
        return executor_control_service_pb2.LaunchResponse(
            job_id=request.executor_id,
            status=executor_control_service_pb2.LAUNCH_STATUS_RUNNING,
        )


class _OutageAfterFirstLaunchExecutorControlClient(_RecordingExecutorControlClient):
    """Records `Destroy` too, and stops the Security Controller after a launch.

    The outage is injected through the only seam that can place it *after* an
    operator is really running: the real `Launch` for the first operator has
    already been answered when `async_onFirstLaunch` runs, so the second
    operator meets a Security Controller that is genuinely stopped -- the real
    process, taken down by the harness, not an exception substituted for one.
    """

    def __init__(self, realClient, *, async_onFirstLaunch) -> None:
        super().__init__(realClient)
        self._async_onFirstLaunch = async_onFirstLaunch
        self.destroyedExecutorIds: list[str] = []

    async def Launch(self, request):
        response = await super().Launch(request)
        if len(self.launchRequests) == 1:
            await self._async_onFirstLaunch()
        return response

    async def Destroy(self, request):
        self.destroyedExecutorIds.append(request.executor_id)
        return await self._realClient.Destroy(request)


class _GatedDestroyExecutorControlClient(_RecordingExecutorControlClient):
    """Holds `Destroy` open until the test lets it go.

    The only way to place a cancellation *inside* a replacement rather than
    near one. `_async_replaceLogicalInstance` persists `DELETING` with the old
    ids and then destroys them; parking the real `Destroy` on an event puts the
    test exactly in that window, with the row already inconsistent, and lets it
    cancel from there. The real executor control service still does the destroy
    once released -- the gate delays the call, it does not replace it.
    """

    def __init__(self, realClient) -> None:
        super().__init__(realClient)
        self.destroyEntered = asyncio.Event()
        self.destroyReleased = asyncio.Event()
        self.destroyedExecutorIds: list[str] = []

    async def Destroy(self, request):
        self.destroyedExecutorIds.append(request.executor_id)
        self.destroyEntered.set()
        await self.destroyReleased.wait()
        return await self._realClient.Destroy(request)


class _GatedDeleteNodesOpNetManagerClient(_StatefulOpNetManagerClient):
    """Holds `DeleteNodes` open until the test lets it go.

    A spin-down runs the executor `Destroy` and the node `DeleteNodes`
    together. Deleting the node row cascades to the slot's
    `tab_operator_instances` row, so a test that reads the slot while only
    `Destroy` is held races the node delete: on a busy host the row is already
    gone (CI run 46125015937). Holding both keeps the slot in its `DELETING`
    window until the test has read it. The real manager still deletes the node
    once released.
    """

    def __init__(self, realClient) -> None:
        super().__init__(realClient)
        self.deleteEntered = asyncio.Event()
        self.deleteReleased = asyncio.Event()

    async def DeleteNodes(self, request):
        self.deleteEntered.set()
        await self.deleteReleased.wait()
        return await super().DeleteNodes(request)


class _UnmountableProjectedToken(ProjectedServiceAccountToken):
    """The real bearer, whose token file a test can make vanish mid-run.

    Nothing about the outcome is substituted: the file is really removed from
    disk, and it is the real read that fails and the real
    `CredentialsUnavailable` that results -- the state of a Pod whose projected
    volume is mid-swap. The file is removed before the read of the call the
    test names, so submission and creation run against the genuine token and
    the outage begins exactly where the test says it does.
    """

    def __init__(self, *, token_path: str) -> None:
        super().__init__(token_path=token_path)
        self.tokenPath = token_path
        #: Reads up to and including this number find the file; at the next
        #: one it is removed. Lets a test place the outage *after* a known
        #: point -- the readiness probe -- rather than from the start.
        self.unmountAfterReads: int | None = None
        self.reads = 0

    def unmount(self) -> None:
        if os.path.exists(self.tokenPath):
            os.unlink(self.tokenPath)

    async def async_accessToken(self) -> str:
        self.reads += 1
        if self.unmountAfterReads is not None and self.reads > self.unmountAfterReads:
            self.unmount()
        return await super().async_accessToken()


class _ReleaseFailingSecurityControllerClient(SecurityControllerClient):
    """The real client with `ReleaseJob` broken, and nothing else changed.

    A subclass rather than a substitute: `AdmitJob`, `ResolveServiceAccount` and
    `ReportLiveJobs` still go over the wire to the real Security Controller, so
    the reconciliation test is a real reconciliation of a reference that was
    really admitted and really not released.
    """

    def __init__(self, *args, **kwargs) -> None:
        super().__init__(*args, **kwargs)
        self.releaseAttempts = 0

    async def async_releaseJob(self, *, capability_token_id: uuid.UUID) -> None:
        self.releaseAttempts += 1
        raise ConnectionResetError("the Security Controller went away mid-release")


class _ProbeFailingSecurityControllerClient(SecurityControllerClient):
    """The real client with `ResolveServiceAccount` raising an untyped error.

    A subclass rather than a substitute, for the same reason the release-failing
    one is: `AdmitJob` still goes over the wire to the real Security Controller,
    so the job under test is really admitted before the failure is injected.

    `ConnectionResetError` is deliberately *not* one of the client's typed
    failures. The pre-fan-out probe is a whole method, and the claim it holds
    has to be given back whatever comes out of it -- a transport error the
    client failed to wrap here, or a `DBAPIError` from the capability token id
    the probe reads off the job row.
    """

    def __init__(self, *args, **kwargs) -> None:
        super().__init__(*args, **kwargs)
        self.resolveAttempts = 0

    async def async_resolveServiceAccount(self, **kwargs):
        self.resolveAttempts += 1
        raise ConnectionResetError("the socket went away mid-probe")


class _FlowServerLogEventHandler(logging.Handler):
    """A real log handler that sets an `asyncio.Event` on a matching line.

    Some orderings a test needs are only ever stated by Flow Server itself. The
    fan-out's cancellation lands inside a cleanup coroutine, and no fake sees
    anything until that cleanup makes its next call -- so "the cancellation has
    arrived" is observable from outside the process only as the line Flow
    Server logs when it defers one. Waiting on that line is what keeps such a
    test event-driven instead of timed.
    """

    def __init__(self, substring: str) -> None:
        super().__init__(level=logging.NOTSET)
        self._substring = substring
        self.matched = asyncio.Event()

    def emit(self, record: logging.LogRecord) -> None:
        if self._substring in record.getMessage():
            self.matched.set()


@contextlib.contextmanager
def _flowServerLogEvent(substring: str):
    """Attach a `_FlowServerLogEventHandler` to the real Flow Server logger."""
    flowLogger = logging.getLogger(flow_server_module.__name__)
    handler = _FlowServerLogEventHandler(substring)
    originalLevel = flowLogger.level
    flowLogger.addHandler(handler)
    flowLogger.setLevel(logging.INFO)
    try:
        yield handler
    finally:
        flowLogger.removeHandler(handler)
        flowLogger.setLevel(originalLevel)


class _BlockingLaunchExecutorControlClient:
    """The recording client with `Launch` held open on a real event.

    `Create` and `Destroy` still go to the real executor control service and
    `Launch` still answers RUNNING; the only difference is that it stops in the
    middle, which is the window the release has to wait for. This is a stand-in
    for the *executor*, an out-of-process dependency, and it implements the
    same call the real control client does.
    """

    def __init__(self, realClient) -> None:
        self._realClient = realClient
        self.launchRequests: list[executor_control_service_pb2.LaunchRequest] = []
        self.launchEntered = asyncio.Event()
        self.finishLaunches = asyncio.Event()

    def __getattr__(self, name: str):
        return getattr(self._realClient, name)

    async def Launch(self, request):
        recorded = executor_control_service_pb2.LaunchRequest()
        recorded.CopyFrom(request)
        self.launchRequests.append(recorded)
        self.launchEntered.set()
        await self.finishLaunches.wait()
        return executor_control_service_pb2.LaunchResponse(
            job_id=request.executor_id,
            status=executor_control_service_pb2.LAUNCH_STATUS_RUNNING,
        )


class _OrderRecordingBlockingLaunchClient(_BlockingLaunchExecutorControlClient):
    """`_BlockingLaunchExecutorControlClient` that also records call order.

    `calls` is the sequence of executor-control calls this job's teardown and
    launches made, in the order the executor saw them. It is the only place the
    ordering between "the in-flight launch returned" and "the teardown's first
    Destroy went out" is observable from outside Flow Server -- the database
    records the end state of both and says nothing about which happened first.

    `Create` and `Destroy` still reach the real executor control service.
    """

    def __init__(self, realClient) -> None:
        super().__init__(realClient)
        self.calls: list[str] = []
        self.createdExecutorIds: list[str] = []
        self.destroyedExecutorIds: list[str] = []

    async def Create(self, request):
        response = await self._realClient.Create(request)
        self.calls.append(f"create:{request.executor_name}")
        self.createdExecutorIds.append(str(response.executor_id))
        return response

    async def Launch(self, request):
        self.calls.append(f"launch-entered:{request.executor_id}")
        response = await super().Launch(request)
        self.calls.append(f"launch-returned:{request.executor_id}")
        return response

    async def Destroy(self, request):
        self.calls.append(f"destroy:{request.executor_id}")
        self.destroyedExecutorIds.append(str(request.executor_id))
        return await self._realClient.Destroy(request)


class _CommitAppliesThenFailsSession(AsyncSession):
    """A real session whose COMMIT lands and *then* reports a failure.

    This is the shape of a connection-class fault at COMMIT: the database
    applied the transaction and the client never learned that it did. It is the
    class `isRetryableSerializationError` exists for, and it is the only way to
    reach the branch under test, because from inside Flow Server a persist that
    raises is indistinguishable from one that did nothing.

    A real `AsyncSession` over the real in-memory PostgreSQL, not a stand-in:
    the row this session writes is genuinely committed, which is the entire
    point -- a stub session that raised without writing would let the code
    under test destroy the executor and the test would still pass.

    `failuresRemaining` is a countdown rather than a flag so a test can choose
    how many commits fail: one fails only the persist, two fails the guard's
    own re-read as well.
    """

    failuresRemaining = 0
    failedCommits = 0

    @classmethod
    def arm(cls, count: int) -> None:
        cls.failuresRemaining = count
        cls.failedCommits = 0

    async def commit(self) -> None:
        await super().commit()
        sessionClass = type(self)
        if sessionClass.failuresRemaining > 0:
            sessionClass.failuresRemaining -= 1
            sessionClass.failedCommits += 1
            raise OperationalError(
                "COMMIT",
                None,
                ConnectionResetError("connection reset by peer during COMMIT"),
            )


class _ReleasingOnNodeCreateOpNetClient(_StatefulOpNetManagerClient):
    """The stateful OpNet stand-in, releasing the job at one node creation.

    The replacement instance is created by `CreateNodes` for
    `<operator>-0-attempt-2`, and the next thing the retry loop does is launch
    it. Hooking the node creation is how this test gets the release to land in
    exactly that window -- between the replacement existing and the launch of
    it being attempted -- without reaching into Flow Server's own scheduling.
    """

    def __init__(
        self, realClient, *, releaseOn: str, release, statusPlanByPhysicalName
    ) -> None:
        super().__init__(
            realClient, statusPlanByPhysicalName=statusPlanByPhysicalName
        )
        self._releaseOn = releaseOn
        self._release = release
        self.releaseFired = False

    async def CreateNodes(self, request):
        response = await super().CreateNodes(request)
        if not self.releaseFired and any(
            node.name == self._releaseOn for node in request.nodes
        ):
            self.releaseFired = True
            await self._release()
        return response


class _SlowSpinDownExecutorControlClient(_OrderRecordingBlockingLaunchClient):
    """Records executor names, and holds one named executor's `Destroy` open.

    The window this test needs is "a sibling launch fails while *this* spin-down
    is in flight", and the only place a spin-down can be interrupted is inside
    the `Destroy` it is waiting on. So the `Destroy` of one chosen executor --
    the replacement whose spin-down must survive -- announces that it has
    started and then waits on `releaseHeldDestroy` before it does anything,
    which is what lets the other operator get all the way to its own refusal
    and cancel this one from the fan-out.

    The hold is an event rather than a sleep so that no wall-clock guess
    decides how long the window is: the test opens the window, observes the
    interleaving it wanted, and closes it. Everything still reaches the real
    executor control service -- the wait delays the call, it does not replace
    it. The recording happens *after* the wait on purpose -- a cancellation
    that reaches this coroutine must leave no trace of a `Destroy`, because the
    leak the test is about is precisely a `Destroy` that never went out.
    """

    def __init__(
        self,
        realClient,
        *,
        holdDestroyOfExecutorNamed: str,
        releaseHeldDestroy: asyncio.Event,
    ) -> None:
        super().__init__(realClient)
        self._holdDestroyOfExecutorNamed = holdDestroyOfExecutorNamed
        self._releaseHeldDestroy = releaseHeldDestroy
        self.executorIdByName: dict[str, str] = {}
        self.heldDestroyEntered = asyncio.Event()

    async def Create(self, request):
        response = await super().Create(request)
        self.executorIdByName[request.executor_name] = str(response.executor_id)
        return response

    async def Destroy(self, request):
        heldId = self.executorIdByName.get(self._holdDestroyOfExecutorNamed)
        if heldId is not None and str(request.executor_id) == heldId:
            self.heldDestroyEntered.set()
            await self._releaseHeldDestroy.wait()
        return await super().Destroy(request)


class _SiblingGatedOpNetClient(_ReleasingOnNodeCreateOpNetClient):
    """Releases the job at one node creation, and gates a second node's status.

    Two jobs in one client because the test needs two things ordered against
    each other and both are OpNet's to say. `releaseOn` is the existing hook:
    the release lands between the first operator's replacement existing and the
    launch of it being attempted. `holdFailureOf` is the new one: the *second*
    operator's first attempt reports `NOT_STARTED` with a fresh heartbeat --
    which Flow Server classifies `PENDING`, so the readiness poll keeps waiting
    -- until `failureGate` is set, and only then reports the `LAUNCH_FAILED`
    its status plan asks for.

    That gate is what makes the race deterministic. Set from inside the first
    operator's held `Destroy`, it means the second operator cannot begin the
    chain that ends in its own refusal until the first operator is already
    inside the spin-down being interrupted. Without it the two operators are
    only ordered by the scheduler, and the test would pass or fail on timing.
    """

    def __init__(self, realClient, *, holdFailureOf: str, failureGate: asyncio.Event, **kwargs) -> None:
        super().__init__(realClient, **kwargs)
        self._holdFailureOf = holdFailureOf
        self._failureGate = failureGate

    async def GetNodeStatuses(self, request):
        response = await super().GetNodeStatuses(request)
        if self._failureGate.is_set():
            return response
        for entry in response.entries:
            if self.nodeNameById.get(entry.node_id) == self._holdFailureOf:
                entry.status = opnet_types_pb2.NOT_STARTED
                entry.has_heartbeat = True
        return response


class _ResolveCountingSecurityControllerClient(SecurityControllerClient):
    """The real client, counting how many `ResolveServiceAccount`s went out.

    A launch that is refused because the job was released must not ask the
    Security Controller anything at all -- the answer would be about an
    admission that no longer exists -- and the count is the only way to see
    that from outside the process.
    """

    def __init__(self, *args, **kwargs) -> None:
        super().__init__(*args, **kwargs)
        self.resolveAttempts = 0

    async def async_resolveServiceAccount(self, **kwargs):
        self.resolveAttempts += 1
        return await super().async_resolveServiceAccount(**kwargs)


class _ReleaseCountingSecurityControllerClient(SecurityControllerClient):
    """The real client, recording which tokens `ReleaseJob` was called for.

    A subclass rather than a substitute: the release still goes over the wire
    and really deletes the rows, so the recorded ids are the ids the Security
    Controller acted on.
    """

    def __init__(self, *args, **kwargs) -> None:
        super().__init__(*args, **kwargs)
        self.releasedTokenIds: list[uuid.UUID] = []

    async def async_releaseJob(self, *, capability_token_id: uuid.UUID) -> None:
        self.releasedTokenIds.append(capability_token_id)
        return await super().async_releaseJob(
            capability_token_id=capability_token_id
        )


class _AdmitCountingSecurityControllerClient(SecurityControllerClient):
    """The real client, counting how many times `AdmitJob` went over the wire.

    A subclass rather than a substitute, for the same reason as above: the call
    still reaches the real Security Controller and still burns a real `jti`.
    The count is how a test proves a submission was refused *before* admission,
    which is the difference between refusing a mismatched graph and refusing it
    after the token has already been spent.
    """

    def __init__(self, *args, **kwargs) -> None:
        super().__init__(*args, **kwargs)
        self.admitAttempts = 0

    async def async_admitJob(self, **kwargs):
        self.admitAttempts += 1
        return await super().async_admitJob(**kwargs)


class _ReAdmittingSecurityControllerClient(SecurityControllerClient):
    """The real client, with the burnt-`jti` retention window already elapsed.

    The Security Controller forgets an admitted `jti` once it is expired by
    more than the verifier's clock skew, so a submission that arrives after
    that is admitted a *second* time and comes back `ADMITTED` with the same
    token id. This subclass reproduces exactly that answer: the first call goes
    over the wire to the real Security Controller and the second replays the
    admission it produced, which is what the real service would return once the
    row was purged.

    It is here because that is the only way to reach Flow Server's
    insert-conflict branch. Through a Security Controller that still remembers
    the `jti`, the loser gets `ALREADY_ADMITTED` and never reaches the insert.
    """

    def __init__(self, *args, **kwargs) -> None:
        super().__init__(*args, **kwargs)
        self.admission = None

    async def async_admitJob(self, **kwargs):
        if self.admission is None:
            self.admission = await super().async_admitJob(**kwargs)
        return self.admission


class _ReAdmittingReleaseCountingClient(_ReAdmittingSecurityControllerClient):
    """Re-admitting and release-recording at once.

    The replay-against-a-persisted-job path needs both halves: the second
    submission has to be told ADMITTED for a token that already owns a row,
    which only the re-admitting client produces, and the test has to see
    whether that job's references were handed back, which only the recording
    does. Still the real client underneath, so a release that did go out really
    deletes the rows.
    """

    def __init__(self, *args, **kwargs) -> None:
        super().__init__(*args, **kwargs)
        self.releasedTokenIds: list[uuid.UUID] = []

    async def async_releaseJob(self, *, capability_token_id: uuid.UUID) -> None:
        self.releasedTokenIds.append(capability_token_id)
        return await super().async_releaseJob(
            capability_token_id=capability_token_id
        )


# Runs in a child interpreter. It builds a graph whose operator carries a
# five-entry `init_args` map, serializes it once, mints a token over those
# bytes, and writes both out. The point is the *separate process*: protobuf map
# fields serialize in an order derived from a per-process random seed, so bytes
# produced here and bytes produced by re-serializing the parsed message in the
# parent are different with overwhelming probability.
_MINTING_CHILD_PROGRAM = """
import json
import sys
import uuid

from cryptography.hazmat.primitives import serialization

from lumecode.iam.job_capability_tokens.contract import jobSubmissionHashHex
from lumecode.iam.job_capability_tokens.minter import mintJobCapabilityToken
from lumecode.actgraph.runtime.v1.flow_server import dag_pb2
from lumecode.actgraph.runtime.v1.flow_server.owner_subject import ownerUserId

(
    keyPath,
    templatePath,
    dagOutPath,
    tokenOutPath,
    clusterId,
    principal,
    owner,
    tokenId,
    nowUnix,
    overridesJson,
    issuer,
) = sys.argv[1:12]

dag = dag_pb2.Dag()
with open(templatePath, "rb") as handle:
    dag.ParseFromString(handle.read())
for operator in dag.operators:
    operator.init_args.update(
        {f"arg{index}": f"value{index}" for index in range(5)}
    )

dagBytes = dag.SerializeToString()
with open(keyPath, "rb") as handle:
    signingKey = serialization.load_pem_private_key(handle.read(), password=None)

token = mintJobCapabilityToken(
    signing_key=signingKey,
    user_id=ownerUserId(owner),
    cluster_id=uuid.UUID(clusterId),
    submission_hash=jobSubmissionHashHex(
        serialized_dag=dagBytes,
        operator_init_args_overrides=json.loads(overridesJson) or None,
    ),
    service_principals=[principal],
    now_unix=int(nowUnix),
    token_id=uuid.UUID(tokenId),
    issuer=issuer,
).token

with open(dagOutPath, "wb") as handle:
    handle.write(dagBytes)
with open(tokenOutPath, "w", encoding="ascii") as handle:
    handle.write(token)
"""


class _BlockingSessionMaker:
    """The suite's real session maker, with one session held open on an event.

    Not a stand-in for the database: every session it hands out is a real
    session from the real maker over the flow schema's own in-memory
    PostgreSQL, and every statement runs. The only difference is that once
    `arm()` has been called, the *next* session opened stops in `__aenter__`
    until the test lets it go -- which is exactly the window `SubmitJob` sits
    in between the Security Controller admitting the job and the job row
    committing.

    Armed for one session rather than for all of them, because the same maker
    serves the reconciliation pass the test runs while the submission is held.
    """

    def __init__(self, realMaker) -> None:
        self._realMaker = realMaker
        self._armed = False
        self.entered = asyncio.Event()
        self.mayProceed = asyncio.Event()

    def arm(self) -> None:
        self._armed = True

    def __call__(self, *args, **kwargs):
        session = self._realMaker(*args, **kwargs)
        if not self._armed:
            return session
        self._armed = False
        return _BlockedSession(self, session)


class _BlockedSession:
    """One real session whose `__aenter__` waits for the test."""

    def __init__(self, maker: _BlockingSessionMaker, session) -> None:
        self._maker = maker
        self._session = session

    async def __aenter__(self):
        self._maker.entered.set()
        await self._maker.mayProceed.wait()
        return await self._session.__aenter__()

    async def __aexit__(self, *exc):
        return await self._session.__aexit__(*exc)


class _InsertFailingSessionMaker:
    """The real session maker with the job insert failing, once.

    The failure is a real SQLAlchemy exception -- by default `DBAPIError`, the
    class SQLAlchemy raises when the driver fails mid-statement -- so
    `SubmitJob` takes the branch it takes in production rather than one
    invented for the test. `errorClass` selects which branch: `IntegrityError`
    is the constraint-violation arm. Everything else about the session is
    real, and every other session this maker hands out works, which is what
    lets the resubmission lookup that follows the `IntegrityError` run against
    the real database. `lookupErrorClass`, when set, fails that lookup too: the
    session handed out immediately after the armed insert raises it, which is
    the dropped connection or exhausted pool a resubmission lookup can meet.
    """

    def __init__(
        self, realMaker, *, errorClass=DBAPIError, lookupErrorClass=None
    ) -> None:
        self._realMaker = realMaker
        self._errorClass = errorClass
        self._lookupErrorClass = lookupErrorClass
        self._armed = False
        self._lookupArmed = False

    def arm(self) -> None:
        self._armed = True

    def __call__(self, *args, **kwargs):
        session = self._realMaker(*args, **kwargs)
        if self._lookupArmed:
            self._lookupArmed = False
            return _InsertFailingSession(session, self._lookupErrorClass)
        if not self._armed:
            return session
        self._armed = False
        self._lookupArmed = self._lookupErrorClass is not None
        return _InsertFailingSession(session, self._errorClass)


class _InsertFailingSession:
    """One real session that refuses to execute anything."""

    def __init__(self, session, errorClass=DBAPIError) -> None:
        self._session = session
        self._errorClass = errorClass

    async def __aenter__(self):
        await self._session.__aenter__()
        return self

    async def __aexit__(self, *exc):
        return await self._session.__aexit__(*exc)

    async def execute(self, *args, **kwargs):
        raise self._errorClass(
            "INSERT INTO tab_flow_jobs ...",
            {},
            ConnectionResetError("the flow database went away mid-insert"),
        )

    def __getattr__(self, name):
        return getattr(self._session, name)


class JobAdmissionIntegrationTests(flow_server_test_module.FlowServerCreateFlowJobTests):
    async def asyncSetUp(self) -> None:
        await super().asyncSetUp()
        # The Security Controller is started lazily, by `async_useHarness`.
        # This class inherits `FlowServerCreateFlowJobTests` for its fixtures --
        # the flow database, the real OpNet and executor services -- and
        # inheriting a `TestCase` inherits its tests too. `load_tests` at the
        # bottom of this file drops the inherited ones: they have their own
        # target, and re-running the whole base suite here with no Security
        # Controller wired would cost minutes and prove what that target
        # already proves.
        self.harness: SecurityControllerHarness | None = None
        self.client: SecurityControllerClient | None = None

    async def async_useHarness(
        self,
        *,
        fixed_capability_token: bytes | None = None,
        reconciliationGraceSeconds: float | None = None,
        jobArtifactFetcher: _ScriptedJobArtifactFetcher | None = None,
    ) -> SecurityControllerHarness:
        """Start the real Security Controller and point Flow Server at it.

        `fixed_capability_token` starts it in the `fake` mode of Security
        Controller design §8.7: no `--cts-base-url`, so no capability keys are
        discovered (§8.6), and the fixed cluster token mounted, which is
        exactly what the framework renders when there is no Capability Token
        Service.

        `reconciliationGraceSeconds` is the real `FlowServerApi` knob. The
        window it names is measured between two database clocks, so a test that
        wants to see a reference actually released has to shorten it rather
        than move a clock; a test about what reconciliation *spares* leaves it
        at the deployed default or sets it to zero to prove the sparing came
        from somewhere else.

        `jobArtifactFetcher` answers for LORe behind the real
        `FetchJobArtifact`; without one the controller answers every fetch
        `NOT_CONFIGURED`, as the binary does with no `--lore-registry-host`.
        """
        if self.harness is not None:
            return self.harness
        self.harness = SecurityControllerHarness(
            fixed_capability_token=fixed_capability_token,
            job_artifact_fetcher=jobArtifactFetcher,
            **(
                {}
                if reconciliationGraceSeconds is None
                else {"reconciliation_grace_seconds": reconciliationGraceSeconds}
            ),
        )
        await self.harness.async_start()
        self.addAsyncCleanup(self.harness.async_close)
        self.defaultIdentity = self.harness.principal("default")
        self.otherIdentity = self.harness.principal("ledger")
        self.client = self._buildSecurityControllerClient()
        self.addAsyncCleanup(self.client.async_close)
        return self.harness

    def _buildSecurityControllerClient(
        self,
        clientClass=SecurityControllerClient,
        bearerClass=ProjectedServiceAccountToken,
        token_service_account: str = "",
    ) -> SecurityControllerClient:
        """A client authenticated the way the deployed Flow Server is.

        The bearer is not handed over: the client reads the projected
        ServiceAccount token the fake API server issued for the control
        namespace's `flow-server` account from its file on every call, and the
        real Security Controller has the fake API server review it.
        """
        tokenPath = self.harness.writeFlowServerProjectedToken(
            self._substrateTempDir(), service_account=token_service_account
        )
        bearer = bearerClass(token_path=tokenPath)
        self.bearer = bearer
        self.flowServerTokenPath = tokenPath
        return clientClass(target=self.harness.target(), bearer=bearer)

    def _substrateTempDir(self) -> str:
        import tempfile

        directory = tempfile.mkdtemp(prefix="flow_server_identity_")
        self.addCleanup(__import__("shutil").rmtree, directory, True)
        return directory

    # ------------------------------------------------------------- fixtures

    def _buildAdmissibleDag(self, *, operatorIdentities=None) -> dag_pb2.Dag:
        """The two-operator graph the base fixture builds, optionally annotated."""
        dag = dag_pb2.Dag()
        dag.ParseFromString(
            base64.b64decode(self._buildSerializedDagWithLink().encode("ascii"))
        )
        for operator in dag.operators:
            annotation = (operatorIdentities or {}).get(operator.name)
            if annotation is not None:
                operator.workload_identity = annotation
        return dag

    def _buildFlowServerWithAdmission(self, **overrides):
        kwargs = dict(
            enableCreateLoop=False,
            securityControllerClient=self.client,
            clusterDefaultWorkloadIdentity=self.defaultIdentity,
        )
        kwargs.update(overrides)
        return self._buildFlowServer(**kwargs)

    def _buildSubmitRequest(
        self,
        *,
        serialized_dag: bytes,
        capability_token: str,
        overrides: dict[str, dict[str, str]] | None = None,
        owner: str = DEFAULT_OWNER,
        startup_policy: flow_server_pb2.StartupPolicy | None = None,
        app_id: str | None = None,
    ) -> flow_server_pb2.SubmitJobRequest:
        """Exactly the message the CLI builds, from bytes serialized once.

        The DAG travels as bytes and is never re-serialized here, because that
        is the property the token binding depends on: `Operator.init_args` is a
        protobuf map, and map fields serialize in a per-process random order.

        Every job carries an app id; without one given, each request gets a
        fresh one, so jobs coexist in the cluster as parallel copies do.
        """
        request = flow_server_pb2.SubmitJobRequest(
            owner=owner,
            cluster_id=str(self.cluster_id),
            serialized_dag=serialized_dag,
            capability_token=capability_token,
            app_id=app_id if app_id is not None else f"app-{uuid.uuid4().hex[:8]}",
        )
        for operatorName, values in (overrides or {}).items():
            request.operator_init_args_overrides[operatorName].values.update(values)
        if startup_policy is not None:
            request.startup_policy.CopyFrom(startup_policy)
        return request

    async def _async_submit(
        self,
        *,
        server,
        dag: dag_pb2.Dag | None = None,
        capability_token: str,
        serialized_dag: bytes | None = None,
        overrides: dict[str, dict[str, str]] | None = None,
        owner: str = DEFAULT_OWNER,
        startup_policy: flow_server_pb2.StartupPolicy | None = None,
        app_id: str | None = None,
    ) -> str:
        """Submit and return the job id the flow database generated.

        The request carries no id: there is no field for one. That is what
        makes every assertion below about a *returned* id an assertion that the
        database chose it.
        """
        return await server._async_submitJob(
            self._buildSubmitRequest(
                serialized_dag=(
                    dag.SerializeToString() if serialized_dag is None else serialized_dag
                ),
                capability_token=capability_token,
                overrides=overrides,
                owner=owner,
                startup_policy=startup_policy,
                app_id=app_id,
            )
        )

    def _mintTokenFor(
        self,
        dag: dag_pb2.Dag | None = None,
        *,
        token_id: uuid.UUID | None = None,
        service_principals: list[str] | None = None,
        signing_key=None,
        overrides: dict[str, dict[str, str]] | None = None,
        serialized_dag: bytes | None = None,
        owner: str = DEFAULT_OWNER,
    ) -> str:
        """A real token bound to the exact submission the request will carry."""
        return self.harness.mintCapabilityToken(
            submission_hash=jobSubmissionHashHex(
                serialized_dag=(
                    dag.SerializeToString() if serialized_dag is None else serialized_dag
                ),
                operator_init_args_overrides=overrides,
            ),
            service_principals=(
                [self.defaultIdentity]
                if service_principals is None
                else service_principals
            ),
            owner=owner,
            token_id=token_id,
            signing_key=signing_key,
        )

    def _buildAdmitCountingClient(self) -> "_AdmitCountingSecurityControllerClient":
        """The real client over the real socket, counting `AdmitJob` calls.

        The count is how a test proves a submission was refused *before*
        admission, which is the difference between refusing a mismatched
        submission and refusing it after the token has already been spent.
        """
        client = _AdmitCountingSecurityControllerClient(
            target=self.harness.target(), bearer=self.client._bearer
        )
        self.addAsyncCleanup(client.async_close)
        return client

    def _mintInAChildProcess(
        self,
        *,
        template: dag_pb2.Dag,
        token_id: uuid.UUID,
        overrides: dict[str, dict[str, str]] | None = None,
    ) -> tuple[bytes, str]:
        """Mint a token in a separate interpreter and bring back its bytes.

        The child holds the real signing key -- written out as a PEM, the way
        the Capability Token Service will hold its own -- and the real minter. Nothing about the encoding it chooses is communicated to
        this process except through the bytes it wrote.
        """
        directory = tempfile.mkdtemp(prefix="capability_mint_")
        self.addCleanup(__import__("shutil").rmtree, directory, True)
        keyPath = os.path.join(directory, "signing-key.pem")
        with open(keyPath, "wb") as handle:
            handle.write(
                self.harness.signingKey.private_bytes(
                    encoding=serialization.Encoding.PEM,
                    format=serialization.PrivateFormat.PKCS8,
                    encryption_algorithm=serialization.NoEncryption(),
                )
            )
        templatePath = os.path.join(directory, "template.pb")
        with open(templatePath, "wb") as handle:
            handle.write(template.SerializeToString())
        dagOutPath = os.path.join(directory, "dag.pb")
        tokenOutPath = os.path.join(directory, "token")

        environment = dict(os.environ)
        # The child is a bare interpreter and does not inherit the runfiles
        # path this test was launched with, so it is handed this process's own.
        environment["PYTHONPATH"] = os.pathsep.join(
            path for path in sys.path if path
        )
        completed = subprocess.run(
            [
                sys.executable,
                "-c",
                _MINTING_CHILD_PROGRAM,
                keyPath,
                templatePath,
                dagOutPath,
                tokenOutPath,
                str(self.harness.clusterId),
                self.defaultIdentity,
                DEFAULT_OWNER,
                str(token_id),
                str(int(self.harness.clock().timestamp())),
                json.dumps(overrides or {}),
                # The Capability Token Service's issuer, the one the Security
                # Controller admits (`LUMESOF_CTS_ISSUER`, unified design §4.5).
                self.harness.capabilityIssuer,
            ],
            capture_output=True,
            text=True,
            env=environment,
            check=False,
        )
        logger.info("minting child stdout: %s", completed.stdout)
        logger.info("minting child stderr: %s", completed.stderr)
        self.assertEqual(
            completed.returncode,
            0,
            f"the minting child failed: {completed.stderr}",
        )
        with open(dagOutPath, "rb") as handle:
            dagBytes = handle.read()
        with open(tokenOutPath, "r", encoding="ascii") as handle:
            token = handle.read().strip()
        return dagBytes, token

    async def _async_submitOverGrpc(
        self, *, server, request: flow_server_pb2.SubmitJobRequest
    ) -> flow_server_pb2.SubmitJobResponse:
        """Submit through a real grpclib server on a UNIX socket.

        The bytes have to survive a real encode and decode for this test to
        mean anything: a direct call would hand the server the very `bytes`
        object the child's file produced, which proves nothing about the wire.
        """
        directory = tempfile.mkdtemp(prefix="flow_server_grpc_")
        self.addCleanup(__import__("shutil").rmtree, directory, True)
        socketPath = os.path.join(directory, "flow.sock")
        grpcServer = Server([server])
        await grpcServer.start(path=socketPath)
        try:
            channel = Channel(path=socketPath)
            try:
                return await flow_server_grpc.FlowServerStub(channel).SubmitJob(
                    request
                )
            finally:
                channel.close()
        finally:
            grpcServer.close()
            await grpcServer.wait_closed()

    async def _async_jobRowCount(self, job_id: uuid.UUID) -> int:
        async with self.Session() as session:
            return (
                await session.execute(
                    select(func.count())
                    .select_from(TabFlowJobs)
                    .where(TabFlowJobs.id == job_id)
                )
            ).scalar_one()

    async def _async_totalJobRowCount(self) -> int:
        async with self.Session() as session:
            return (
                await session.execute(select(func.count()).select_from(TabFlowJobs))
            ).scalar_one()

    async def _async_jobRowCountForToken(self, token_id: uuid.UUID) -> int:
        async with self.Session() as session:
            return (
                await session.execute(
                    select(func.count())
                    .select_from(TabFlowJobs)
                    .where(TabFlowJobs.capability_token_id == token_id)
                )
            ).scalar_one()

    async def _async_storedSerializedDag(self, job_id: uuid.UUID) -> str:
        async with self.Session() as session:
            return (
                await session.execute(
                    select(TabFlowJobs.serialized_dag).where(
                        TabFlowJobs.id == job_id
                    )
                )
            ).scalar_one()

    async def _async_jobRow(self, job_id: uuid.UUID):
        async with self.Session() as session:
            return (
                await session.execute(
                    select(
                        TabFlowJobs.capability_token_id, TabFlowJobs.graph_hash
                    ).where(TabFlowJobs.id == job_id)
                )
            ).one()

    # --------------------------------------------------------------- the path

    async def test_submitAdmitsAndTheLaunchLandsInTheIdentityNamespace(
        self,
    ) -> None:
        """Admission, then a Deployment in the admitted identity's namespace.

        Asserted against the object `FakeKubernetesApi` holds after the real
        deployment builder and the real `KubernetesExecutor` have run on the
        `LaunchRequest` Flow Server produced -- not against the request. A Flow
        Server that filled the fields with plausible strings would pass a
        request-shaped assertion and fail this one, because the namespace it
        named has to be the namespace the Security Controller created.
        """
        await self.async_useHarness()
        tokenId = uuid.uuid4()
        dag = self._buildAdmissibleDag()
        executorClient = _RecordingExecutorControlClient(
            self._executor_control_client
        )
        server = self._buildFlowServerWithAdmission(
            executor_control_client=executorClient,
            opnet_manager_client=_StatefulOpNetManagerClient(
                self._opnet_manager_client
            ),
        )

        submitted = await self._async_submit(
            server=server,
            dag=dag,
            capability_token=self._mintTokenFor(dag, token_id=tokenId),
        )
        # The database generated it. The request had no field to name one, so
        # this is also the only value it could be.
        jobId = uuid.UUID(submitted)
        storedTokenId, storedSubmissionHash = await self._async_jobRow(jobId)
        self.assertEqual(storedTokenId, tokenId)
        # The column is still spelled `graph_hash`; what it holds is the
        # submission hash. Renaming the column is a schema change and travels
        # on its own (Security Controller design §11).
        self.assertEqual(
            bytes(storedSubmissionHash),
            jobSubmissionHash(serialized_dag=dag.SerializeToString()),
        )
        self.assertEqual(
            await server.async_createFlowJob(jobId),
            flow_server_pb2.JOB_STATUS_CREATED,
        )
        await self._async_callStartJob(server=server, jobId=jobId)

        self.assertTrue(executorClient.launchRequests)
        expectedNamespace = await self.harness.async_namespaceFor(self.defaultIdentity)
        expectedKey = identityKeyForNamespace(expectedNamespace)
        # The label Flow Server put on the Pod is the suffix of the namespace the
        # Security Controller drew, and the namespace came from the row the real
        # admission wrote. Neither side computes the key from the principal any
        # more, which is what makes this a check rather than the same
        # arithmetic run twice.
        self.assertEqual(
            expectedNamespace, f"{CONTROL_NAMESPACE}-id-{expectedKey}"
        )
        self.assertRegex(expectedKey, r"^[a-z2-7]{20}$")

        for request in executorClient.launchRequests:
            placement = request.workload.kubernetes_placement
            self.assertEqual(placement.identity_namespace, expectedNamespace)
            self.assertEqual(
                placement.identity_service_account_name,
                IDENTITY_SERVICE_ACCOUNT_NAME,
            )
            self.assertEqual(placement.identity_hash, expectedKey)

        # And the real backend puts the Deployment there.
        deployment = await self._async_launchThroughTheRealBackend(
            executorClient.launchRequests[0]
        )
        self.assertEqual(deployment.metadata.namespace, expectedNamespace)
        self.assertNotEqual(expectedNamespace, _CONFIGURED_OPERATOR_NAMESPACE)
        self.assertEqual(
            deployment.spec.template.spec.service_account_name,
            IDENTITY_SERVICE_ACCOUNT_NAME,
        )
        self.assertEqual(
            deployment.spec.template.metadata.labels["lumeflow-identity"],
            expectedKey,
        )

    async def _async_launchThroughTheRealBackend(self, launchRequest):
        """Render one recorded LaunchRequest with the real Kubernetes backend."""
        executor = KubernetesExecutor(
            "executor-node",
            namespace=_CONFIGURED_OPERATOR_NAMESPACE,
            api=self.harness.kubernetes,
            builder=KubernetesDeploymentBuilder(
                namespace=_CONFIGURED_OPERATOR_NAMESPACE
            ),
        )
        outcome = await executor.async_launchWorkload(
            workload=launchRequest.workload,
            snapshot=ReconcileSnapshot(),
            stateWriter=RecordingReconcileStateWriter(
                api=self.harness.kubernetes, row=RecordedReconcileRow()
            ),
        )
        return self.harness.kubernetes.deployments[
            (outcome.namespace, outcome.deploymentName)
        ]

    async def test_theFixedClusterTokenSubmitsAdmitsAndLaunches(self) -> None:
        """The whole `fake`-mode submission path, end to end (design §8.7).

        The token is 32 opaque bytes, so `readUnverifiedSubmissionBinding`
        cannot read it and Flow Server has nothing to compare -- it defers the
        submission-hash and owner checks to the Security Controller, which is
        the only thing that verifies a capability token at all. Restoring the
        refusal Flow Server used to raise there fails this test at the very
        first submit with "not a readable job capability token".

        Three properties in one test because they are one path: the submission
        is admitted and its operators launch into the namespace the *real*
        admission drew; a second identical submission is a **second** job,
        since the fixed token is never burnt and there is no `jti` for a
        resubmission to match on; and a bearer that is not the fixed token is
        refused, because in `fake` mode there is no verifier and no capability
        key to verify it with (design §8.6).
        """
        fixedToken = base64.urlsafe_b64encode(os.urandom(32)).rstrip(b"=").decode(
            "ascii"
        )
        await self.async_useHarness(
            fixed_capability_token=fixedToken.encode("ascii")
        )
        dag = self._buildAdmissibleDag()
        executorClient = _RecordingExecutorControlClient(
            self._executor_control_client
        )
        server = self._buildFlowServerWithAdmission(
            executor_control_client=executorClient,
            opnet_manager_client=_StatefulOpNetManagerClient(
                self._opnet_manager_client
            ),
        )

        submitted = await self._async_submit(
            server=server, dag=dag, capability_token=fixedToken
        )

        jobId = uuid.UUID(submitted)
        storedTokenId, _storedSubmissionHash = await self._async_jobRow(jobId)
        # The id on the row is the controller's own draw: an opaque token
        # carries no `jti` for either side to take one from.
        self.assertIsNotNone(storedTokenId)
        self.assertTrue(
            await self.harness.async_hasReference(
                capability_token_id=storedTokenId, principal=self.defaultIdentity
            )
        )
        self.assertEqual(
            await server.async_createFlowJob(jobId),
            flow_server_pb2.JOB_STATUS_CREATED,
        )
        await self._async_callStartJob(server=server, jobId=jobId)

        self.assertTrue(executorClient.launchRequests)
        expectedNamespace = await self.harness.async_namespaceFor(
            self.defaultIdentity
        )
        for request in executorClient.launchRequests:
            self.assertEqual(
                request.workload.kubernetes_placement.identity_namespace,
                expectedNamespace,
            )

        # No replay protection, and therefore no resubmission match: the same
        # graph under the same token is a new job with a new token id.
        resubmitted = await self._async_submit(
            server=server, dag=dag, capability_token=fixedToken
        )
        self.assertNotEqual(resubmitted, submitted)
        secondTokenId, _ = await self._async_jobRow(uuid.UUID(resubmitted))
        self.assertNotEqual(secondTokenId, storedTokenId)
        self.assertTrue(
            await self.harness.async_hasReference(
                capability_token_id=secondTokenId, principal=self.defaultIdentity
            )
        )

        # And an opaque bearer that is not the fixed token buys nothing: the
        # refusal is the controller's, and no third job was launched.
        launchesBefore = len(executorClient.launchRequests)
        with self.assertRaises(GRPCError) as caught:
            await self._async_submit(
                server=server, dag=dag, capability_token=f"{fixedToken}x"
            )
        self.assertEqual(caught.exception.status, Status.PERMISSION_DENIED)
        self.assertIn("REJECTED_TOKEN", str(caught.exception.message))
        self.assertEqual(len(executorClient.launchRequests), launchesBefore)

    async def test_theTokenLumectlStoresAtDeployIsTheOneAdmissionAccepts(
        self,
    ) -> None:
        """`lumectl`'s two halves meet here, with no copy of either (§8.7).

        The token is produced by the function a `fake`-mode deploy calls, put
        in the developer's local state database the way the deploy records it,
        and pulled back out by `resolveCapabilityToken` -- the real submit
        path, given the real `argparse.Namespace` its parser produces. The
        Security Controller is started with the same string the deploy would
        have put in the `fake-capability-token` Secret.

        This is what neither side can prove alone: the deploy test shows the
        Secret and the stored token agree, the CLI test shows the request carries
        the stored token, and only here does that string actually admit a job
        and create the identity objects its operators run under. A single
        spelling difference between what is stored and what is compared -- a
        stripped newline, a base64 variant -- passes both of those and fails
        this one.
        """
        token = fakeAuthorityBootstrap.generateFixedCapabilityToken()
        with tempfile.TemporaryDirectory(prefix="lumectl_state_") as configDir:
            previous = os.environ.get(local_state.CONFIG_DIR_ENV_VAR)
            os.environ[local_state.CONFIG_DIR_ENV_VAR] = configDir
            try:
                # What a `fake`-mode deploy records: the cluster's row, then
                # its fixed token under it.
                with local_state.LocalStateStore.open(Path(configDir)) as store:
                    store.upsertClusterForDeploy(
                        clusterUuid=str(self.cluster_id),
                        clusterName="admission-test-cluster",
                        provider="local",
                        kubeContext=None,
                        namespace=None,
                        clusterApiUrl=None,
                        serviceIdentityAuthority="fake",
                        provisionInputs={},
                        deployInputs={},
                        now=0,
                    )
                    store.writeFixedCapabilityToken(str(self.cluster_id), token)
                await self.async_useHarness(
                    fixed_capability_token=token.encode("ascii")
                )
                dag = self._buildAdmissibleDag()
                dagBytes = dag.SerializeToString()
                # The namespace `lumectl`'s parser produces for a submit with
                # no token file: the fields `addCapabilityTokenArguments`
                # declares, at their declared defaults.
                submittedToken = resolveCapabilityToken(
                    argparse.Namespace(
                        capability_token_file="",
                        service_identity_authority="fake",
                        cluster_default_workload_identity=str(
                            self.defaultIdentity
                        ),
                    ),
                    dag_bytes=dagBytes,
                    cluster_id=self.cluster_id,
                    authority_mode="fake",
                )
            finally:
                if previous is None:
                    os.environ.pop(local_state.CONFIG_DIR_ENV_VAR, None)
                else:
                    os.environ[local_state.CONFIG_DIR_ENV_VAR] = previous

        executorClient = _RecordingExecutorControlClient(
            self._executor_control_client
        )
        server = self._buildFlowServerWithAdmission(
            executor_control_client=executorClient,
            opnet_manager_client=_StatefulOpNetManagerClient(
                self._opnet_manager_client
            ),
        )

        submitted = await self._async_submit(
            server=server,
            serialized_dag=dagBytes,
            capability_token=submittedToken,
        )

        jobId = uuid.UUID(submitted)
        storedTokenId, _storedSubmissionHash = await self._async_jobRow(jobId)
        self.assertIsNotNone(storedTokenId)
        # The identity objects for the DAG's principals exist, drawn by the
        # real admission rather than asserted from the request.
        self.assertTrue(
            await self.harness.async_hasReference(
                capability_token_id=storedTokenId, principal=self.defaultIdentity
            )
        )
        self.assertEqual(
            await server.async_createFlowJob(jobId),
            flow_server_pb2.JOB_STATUS_CREATED,
        )
        await self._async_callStartJob(server=server, jobId=jobId)
        self.assertTrue(executorClient.launchRequests)
        expectedNamespace = await self.harness.async_namespaceFor(
            self.defaultIdentity
        )
        for request in executorClient.launchRequests:
            self.assertEqual(
                request.workload.kubernetes_placement.identity_namespace,
                expectedNamespace,
            )

    async def test_flowServersProjectedTokenAdmitsTheIdentitiesItsGraphNames(
        self,
    ) -> None:
        """Flow Server's projected token, end to end, through admission.

        Flow Server's bearer is its pod's projected ServiceAccount token, read
        from the mounted file, and the Security Controller authenticates it by
        a TokenReview requiring the control namespace's `flow-server`
        ServiceAccount; no Lumesof access token is minted or sent. The
        submission then runs through admission as before, admitting what the
        capability token grants and refusing what it does not.
        """
        await self.async_useHarness()
        with open(self.flowServerTokenPath, "r", encoding="ascii") as handle:
            projectedToken = handle.read().strip()
        # A token the fake API server issued, not one a test minted.
        self.assertIn(projectedToken, self.harness.kubernetes.projectedTokens)

        dag = self._buildAdmissibleDag(
            operatorIdentities={"consumer": self.otherIdentity}
        )
        server = self._buildFlowServerWithAdmission(
            executor_control_client=_RecordingExecutorControlClient(
                self._executor_control_client
            ),
            opnet_manager_client=_StatefulOpNetManagerClient(
                self._opnet_manager_client
            ),
        )

        refusedTokenId = uuid.uuid4()
        with self.assertRaises(GRPCError) as caught:
            await self._async_submit(
                server=server,
                dag=dag,
                capability_token=self._mintTokenFor(dag, token_id=refusedTokenId),
            )
        self.assertEqual(caught.exception.status, Status.PERMISSION_DENIED)
        self.assertIn(self.otherIdentity, str(caught.exception.message))

        tokenId = uuid.uuid4()
        submitted = await self._async_submit(
            server=server,
            dag=dag,
            capability_token=self._mintTokenFor(
                dag,
                token_id=tokenId,
                service_principals=[self.defaultIdentity, self.otherIdentity],
            ),
        )
        storedTokenId, _ = await self._async_jobRow(uuid.UUID(submitted))
        self.assertEqual(storedTokenId, tokenId)
        for principal in (self.defaultIdentity, self.otherIdentity):
            with self.subTest(principal=principal):
                self.assertTrue(
                    await self.harness.async_hasReference(
                        capability_token_id=tokenId, principal=principal
                    )
                )

    async def test_anIdentityOutsideTheTokenIsRefusedBeforeAnyLaunch(self) -> None:
        """`PERMISSION_DENIED`, no job row, no launch.

        The refusal has to happen at submission, because after a row exists the
        create loop picks it up and never re-checks admission.
        """
        await self.async_useHarness()
        tokenId = uuid.uuid4()
        dag = self._buildAdmissibleDag(
            operatorIdentities={"consumer": self.otherIdentity}
        )
        executorClient = _RecordingExecutorControlClient(
            self._executor_control_client
        )
        server = self._buildFlowServerWithAdmission(
            executor_control_client=executorClient,
            opnet_manager_client=_StatefulOpNetManagerClient(
                self._opnet_manager_client
            ),
        )

        with self.assertRaises(GRPCError) as caught:
            await self._async_submit(
                server=server,
                dag=dag,
                # Grants only the default; the graph asks for `ledger` too.
                capability_token=self._mintTokenFor(dag, token_id=tokenId),
            )

        self.assertEqual(caught.exception.status, Status.PERMISSION_DENIED)
        self.assertIn("REJECTED_IDENTITY_NOT_GRANTED", str(caught.exception.message))
        self.assertIn(self.otherIdentity, str(caught.exception.message))
        self.assertEqual(await self._async_jobRowCountForToken(tokenId), 0)
        self.assertEqual(executorClient.launchRequests, [])
        # Nothing was pinned either: a refused job holds no identity.
        self.assertFalse(
            await self.harness.async_hasReference(
                capability_token_id=tokenId, principal=self.defaultIdentity
            )
        )

    async def test_anIdenticalResubmissionReturnsTheSameJobAndMakesNoSecondRow(
        self,
    ) -> None:
        """A lost SubmitJob response must be recoverable, and this is how.

        The capability token cannot be re-minted and the `jti` is already burnt,
        so a submitter who never saw the first response has exactly one move:
        send the same request again. It has to come back with the job that
        exists rather than a refusal -- and with no second row, because the
        partial unique index on the token id is what makes one token one job.
        """
        await self.async_useHarness()
        tokenId = uuid.uuid4()
        dag = self._buildAdmissibleDag()
        server = self._buildFlowServerWithAdmission()
        token = self._mintTokenFor(dag, token_id=tokenId)

        first = await self._async_submit(
            server=server, dag=dag, capability_token=token
        )
        second = await self._async_submit(
            server=server, dag=dag, capability_token=token
        )

        self.assertEqual(second, first)
        self.assertEqual(await self._async_jobRowCountForToken(tokenId), 1)

    async def test_aRetryReachingASecondFlowServerReturnsTheSameJobId(
        self,
    ) -> None:
        """A retry that lands on a restarted Flow Server is still a retry.

        Two real `FlowServerService` objects over the same flow database and
        the same Security Controller: the first admits the submission and
        writes the row, the second sees `ALREADY_ADMITTED` and has to decide
        retry-or-replay from what is stored. It must answer with the job that
        exists.

        The fixture is the case that made the old comparison wrong. The stored
        `serialized_dag` is a re-serialization of the *merged* graph, and the
        merge writes override keys into `Operator.init_args` in the order the
        override map arrived on the wire (`_applyOperatorInitArgsOverrides`
        iterates `override.values.items()`). A protobuf map has no canonical
        encoding, so a client re-encoding the same override map for its retry
        can lay the entries down in a different order -- while the submission
        hash is unchanged, because `canonicalOperatorInitArgsOverrides` sorts.
        Same token, same authorized submission, different merged bytes: a Flow
        Server that compared those bytes called the retry a replay and refused
        a submitter who has no second token to present.

        The graph itself is minted in a separate interpreter and carries the
        five-entry `init_args` maps, so the bytes under the token are a real
        client's encoding and not this process's.
        """
        await self.async_useHarness()
        tokenId = uuid.uuid4()
        template = self._buildAdmissibleDag()
        overrides = {
            "consumer": {f"extra{index}": f"value{index}" for index in range(5)}
        }
        dagBytes, token = self._mintInAChildProcess(
            template=template, token_id=tokenId, overrides=overrides
        )
        # The retry re-encodes the same override map in another order. Nothing
        # about the authorized submission changed: same DAG bytes, same token,
        # same key/value pairs.
        retriedOverrides = {
            operatorName: dict(reversed(list(values.items())))
            for operatorName, values in overrides.items()
        }

        first = self._buildFlowServerWithAdmission()
        firstResponse = await self._async_submitOverGrpc(
            server=first,
            request=self._buildSubmitRequest(
                serialized_dag=dagBytes,
                capability_token=token,
                overrides=overrides,
            ),
        )
        jobId = uuid.UUID(firstResponse.job_id)

        # The stored column is a *re-serialization*, and it already disagrees
        # with the bytes the token was minted over -- the child laid the same
        # map down in its own order. That is the whole hazard in one assertion:
        # `serialized_dag` in the row is this process's encoding of the merged
        # graph and nothing more, so no other process can be expected to
        # reproduce it.
        self.assertNotEqual(
            await self._async_storedSerializedDag(jobId),
            base64.b64encode(dagBytes).decode("ascii"),
        )

        retriedRequest = self._buildSubmitRequest(
            serialized_dag=dagBytes,
            capability_token=token,
            overrides=retriedOverrides,
        )
        # The retry binds to the very same submission, which is what makes it a
        # retry and not a replay: `canonicalOperatorInitArgsOverrides` sorts, so
        # re-encoding the override map cannot change the digest.
        self.assertEqual(
            jobSubmissionHash(
                serialized_dag=dagBytes,
                operator_init_args_overrides=_overridesForHashing(retriedRequest),
            ),
            jobSubmissionHash(
                serialized_dag=dagBytes,
                operator_init_args_overrides=overrides,
            ),
        )

        restarted = self._buildFlowServerWithAdmission()
        secondResponse = await self._async_submitOverGrpc(
            server=restarted, request=retriedRequest
        )

        self.assertEqual(secondResponse.job_id, firstResponse.job_id)
        self.assertEqual(await self._async_jobRowCountForToken(tokenId), 1)
        self.assertEqual(await self._async_jobRowCount(jobId), 1)

        # And the decision is made from the stored hash and pool alone. The
        # call takes no graph, because there is no graph a restarted process
        # could be asked to reproduce.
        _, storedSubmissionHash = await self._async_jobRow(jobId)
        storedRow = await restarted._async_existingJobForToken(tokenId)
        self.assertIsNotNone(storedRow)
        self.assertEqual(
            restarted._resubmissionJobIdFromRow(
                storedRow,
                capability_token_id=tokenId,
                submission_hash=bytes(storedSubmissionHash),
            ),
            firstResponse.job_id,
        )

    async def test_replayingATokenForDifferentWorkIsRefusedAndLeavesTheJob(
        self,
    ) -> None:
        """One byte of difference is a different job, and it is refused.

        This is the replay the retry path must not swallow. It is now caught by
        the submission hash rather than by the comparison against the stored
        row, because the hash covers the overrides as well as the graph -- so
        the refusal arrives before `AdmitJob` and the job that already exists is
        untouched. That ordering is the improvement: when only the graph was
        bound, this request reached the Security Controller and was told apart
        from a retry only by the row.
        """
        await self.async_useHarness()
        tokenId = uuid.uuid4()
        dag = self._buildAdmissibleDag()
        server = self._buildFlowServerWithAdmission()
        token = self._mintTokenFor(dag, token_id=tokenId)

        first = await self._async_submit(
            server=server, dag=dag, capability_token=token
        )

        # Same graph, different init-args overrides: different work, so not
        # the submission that already landed.
        with self.assertRaises(GRPCError) as caught:
            await self._async_submit(
                server=server,
                dag=dag,
                capability_token=token,
                overrides={"consumer": {"threshold": "0"}},
            )

        self.assertEqual(caught.exception.status, Status.PERMISSION_DENIED)
        self.assertIn(
            "minted for a different submission", str(caught.exception.message)
        )
        self.assertEqual(await self._async_jobRowCountForToken(tokenId), 1)
        self.assertEqual(await self._async_jobRowCount(uuid.UUID(first)), 1)

    async def test_theStoredRowIsStillCheckedWhenAnAdmittedTokenComesBack(
        self,
    ) -> None:
        """The second line of defence, against the row the first admission wrote.

        The submission hash now catches a replay before `AdmitJob`, so this
        branch is no longer the only thing between a reused token and a second
        job -- but it is still what decides, once a token is known to have
        admitted already, whether this is the same submission returning or a
        different one. It is exercised against the real row the real first
        submission wrote.
        """
        await self.async_useHarness()
        tokenId = uuid.uuid4()
        dag = self._buildAdmissibleDag()
        server = self._buildFlowServerWithAdmission()
        token = self._mintTokenFor(dag, token_id=tokenId)

        first = await self._async_submit(
            server=server, dag=dag, capability_token=token
        )
        storedTokenId, storedSubmissionHash = await self._async_jobRow(
            uuid.UUID(first)
        )
        self.assertEqual(storedTokenId, tokenId)

        storedRow = await server._async_existingJobForToken(tokenId)
        self.assertIsNotNone(storedRow)

        # The same submission: the honest answer is the id that exists.
        self.assertEqual(
            server._resubmissionJobIdFromRow(
                storedRow,
                capability_token_id=tokenId,
                submission_hash=bytes(storedSubmissionHash),
            ),
            first,
        )

        # A different one, under the same admitted token: a replay.
        with self.assertRaises(GRPCError) as caught:
            server._resubmissionJobIdFromRow(
                storedRow,
                capability_token_id=tokenId,
                submission_hash=jobSubmissionHash(serialized_dag=b"another graph"),
            )

        self.assertEqual(caught.exception.status, Status.PERMISSION_DENIED)
        self.assertIn("already been used", str(caught.exception.message))
        self.assertEqual(await self._async_jobRowCountForToken(tokenId), 1)

    async def test_aTokenMintedForAnotherGraphIsRefusedBeforeAdmission(
        self,
    ) -> None:
        """The graph binding, and that it costs the submitter nothing.

        Refused before `AdmitJob` goes over the wire, which the admit count is
        there to prove: admitting first would burn a `jti` the submitter cannot
        get back, over a request that was never going to be accepted. The token
        here is perfectly valid and grants the right identity -- it was simply
        minted for a different DAG.
        """
        await self.async_useHarness()
        dag = self._buildAdmissibleDag()
        otherDag = self._buildAdmissibleDag(
            operatorIdentities={"consumer": self.defaultIdentity}
        )
        self.assertNotEqual(
            dag.SerializeToString(),
            otherDag.SerializeToString(),
            "the two graphs must actually differ or this test proves nothing",
        )
        tokenId = uuid.uuid4()
        countingClient = _AdmitCountingSecurityControllerClient(
            target=self.harness.target(), bearer=self.client._bearer
        )
        self.addAsyncCleanup(countingClient.async_close)
        server = self._buildFlowServerWithAdmission(
            securityControllerClient=countingClient
        )

        with self.assertRaises(GRPCError) as caught:
            await self._async_submit(
                server=server,
                dag=dag,
                capability_token=self._mintTokenFor(otherDag, token_id=tokenId),
            )

        self.assertEqual(caught.exception.status, Status.PERMISSION_DENIED)
        self.assertIn(
            "minted for a different submission", str(caught.exception.message)
        )
        self.assertEqual(
            countingClient.admitAttempts,
            0,
            "the mismatch must be caught before the jti is burnt",
        )
        self.assertEqual(await self._async_jobRowCountForToken(tokenId), 0)

    async def test_theServerHashesTheBytesItReceivedNotItsOwnReserialization(
        self,
    ) -> None:
        """The whole reason the DAG travels as bytes.

        The request carries a wire encoding of the graph that protobuf accepts
        and that `SerializeToString()` will never reproduce: the fields are laid
        down out of field-number order, and re-serializing the parsed message
        sorts them. The parsed graph is identical either way, so a Flow Server
        that hashed a re-serialization would compute a different digest from the
        submitter's and refuse a submission it did receive.

        This is the deterministic form of the scatter-ordering bug. `Operator`'s
        `init_args` is a protobuf map, and map fields serialize in a per-process
        random order, so the real failure appears only across processes and only
        sometimes; a non-canonical field order fails the same way every run.
        """
        await self.async_useHarness()
        tokenId = uuid.uuid4()
        dag = self._buildAdmissibleDag()
        wireBytes = _nonCanonicalFieldOrder(dag)
        self.assertNotEqual(
            wireBytes,
            dag.SerializeToString(),
            "the fixture must actually be a non-canonical encoding",
        )
        roundTripped = dag_pb2.Dag()
        roundTripped.ParseFromString(wireBytes)
        self.assertEqual(
            roundTripped, dag, "and it must still parse to the same graph"
        )
        server = self._buildFlowServerWithAdmission()

        jobId = uuid.UUID(
            await self._async_submit(
                server=server,
                serialized_dag=wireBytes,
                capability_token=self._mintTokenFor(
                    serialized_dag=wireBytes, token_id=tokenId
                ),
            )
        )

        storedTokenId, storedSubmissionHash = await self._async_jobRow(jobId)
        self.assertEqual(storedTokenId, tokenId)
        # And the digest that was stored is the one over the received bytes,
        # not over the server's own encoding of the parsed graph.
        self.assertEqual(
            bytes(storedSubmissionHash),
            jobSubmissionHash(serialized_dag=wireBytes),
        )
        self.assertNotEqual(
            bytes(storedSubmissionHash),
            jobSubmissionHash(serialized_dag=dag.SerializeToString()),
        )

    async def test_aTokenMintedInAnotherProcessOverAMapHeavyGraphIsAdmitted(
        self,
    ) -> None:
        """The reported bug, reproduced the way it happens in production.

        The token is minted in a *separate interpreter*, over a graph whose
        operators each carry a five-entry `init_args` map, and both the token
        and the bytes it was minted over come back through files -- exactly the
        shape of `lumectl` minting and Flow Server receiving. The submission
        then crosses a real gRPC connection to a real `FlowServerService`, which
        admits it against the real Security Controller.

        Nothing here is arranged to agree: the child chose its own map ordering
        from its own random seed, and the parent never re-encodes the graph.
        """
        await self.async_useHarness()
        tokenId = uuid.uuid4()
        template = self._buildAdmissibleDag()
        dagBytes, token = self._mintInAChildProcess(
            template=template, token_id=tokenId
        )

        parsed = dag_pb2.Dag()
        parsed.ParseFromString(dagBytes)
        self.assertTrue(
            all(len(operator.init_args) == 5 for operator in parsed.operators),
            "the child must have produced the map-heavy graph",
        )
        # The parent's own encoding of the same graph. When these differ -- and
        # with five map entries they nearly always do -- a server that hashed
        # its re-serialization would refuse the submission below.
        logger.info(
            "child bytes differ from the parent's re-serialization: %s",
            dagBytes != parsed.SerializeToString(),
        )

        server = self._buildFlowServerWithAdmission()
        response = await self._async_submitOverGrpc(
            server=server,
            request=self._buildSubmitRequest(
                serialized_dag=dagBytes, capability_token=token
            ),
        )

        jobId = uuid.UUID(response.job_id)
        storedTokenId, storedSubmissionHash = await self._async_jobRow(jobId)
        self.assertEqual(storedTokenId, tokenId)
        self.assertEqual(
            bytes(storedSubmissionHash), jobSubmissionHash(serialized_dag=dagBytes)
        )
        self.assertTrue(
            await self.harness.async_hasReference(
                capability_token_id=tokenId, principal=self.defaultIdentity
            )
        )

    # ------------------------------------- what else the token has to cover

    async def test_initArgsOverridesOutsideTheTokenAreRefusedBeforeAdmission(
        self,
    ) -> None:
        """A token for graph G must not authorize G with other init args.

        Overrides replace what an operator runs with, so a token bound to the
        graph alone would let a holder run the same image with a different
        model, a different endpoint, a different secret name. Refused before
        `AdmitJob`, which the admit count proves.
        """
        await self.async_useHarness()
        tokenId = uuid.uuid4()
        dag = self._buildAdmissibleDag()
        countingClient = self._buildAdmitCountingClient()
        server = self._buildFlowServerWithAdmission(
            securityControllerClient=countingClient
        )

        with self.assertRaises(GRPCError) as caught:
            await self._async_submit(
                server=server,
                dag=dag,
                # Minted with no overrides; submitted with one.
                capability_token=self._mintTokenFor(dag, token_id=tokenId),
                overrides={"consumer": {"threshold": "0"}},
            )

        self.assertEqual(caught.exception.status, Status.PERMISSION_DENIED)
        self.assertIn(
            "minted for a different submission", str(caught.exception.message)
        )
        self.assertEqual(countingClient.admitAttempts, 0)
        self.assertEqual(await self._async_jobRowCountForToken(tokenId), 0)

    async def test_aMissingOrMalformedAppIdIsRefusedBeforeAdmission(self) -> None:
        """An app id is required, and checking it must not burn the token.

        AdmitJob burns the `jti`, so a refusal after it would cost the
        submitter a token they cannot present again. The same token, with a
        valid app id, is then admitted: the refusals consumed nothing.
        """
        await self.async_useHarness()
        tokenId = uuid.uuid4()
        dag = self._buildAdmissibleDag()
        countingClient = self._buildAdmitCountingClient()
        server = self._buildFlowServerWithAdmission(
            securityControllerClient=countingClient
        )
        token = self._mintTokenFor(dag, token_id=tokenId)

        for appId, expected in (
            ("", "app_id is required"),
            ("  ", "app_id is required"),
            ("bad app", "app_id must be"),
            ("a" * 129, "app_id must be"),
        ):
            with self.subTest(appId=appId):
                with self.assertRaises(GRPCError) as caught:
                    await self._async_submit(
                        server=server, dag=dag, capability_token=token, app_id=appId
                    )
                self.assertEqual(caught.exception.status, Status.INVALID_ARGUMENT)
                self.assertIn(expected, caught.exception.message)
        self.assertEqual(countingClient.admitAttempts, 0)
        self.assertEqual(await self._async_jobRowCountForToken(tokenId), 0)

        jobId = await self._async_submit(
            server=server, dag=dag, capability_token=token, app_id="orders"
        )
        self.assertTrue(jobId)
        self.assertEqual(countingClient.admitAttempts, 1)
        self.assertEqual(await self._async_jobRowCountForToken(tokenId), 1)

    async def test_aTokenMintedForAnotherOwnerIsRefusedBeforeAdmission(self) -> None:
        """One user's token must not submit a job owned by another.

        The owner is what the job row records and what every later
        authorization on that job reads, so a token whose `sub` is a different
        user has to be refused -- and refused before the `jti` is burnt.
        """
        await self.async_useHarness()
        tokenId = uuid.uuid4()
        dag = self._buildAdmissibleDag()
        countingClient = self._buildAdmitCountingClient()
        server = self._buildFlowServerWithAdmission(
            securityControllerClient=countingClient
        )

        with self.assertRaises(GRPCError) as caught:
            await self._async_submit(
                server=server,
                dag=dag,
                capability_token=self._mintTokenFor(
                    dag, token_id=tokenId, owner="someone-else@example.com"
                ),
            )

        self.assertEqual(caught.exception.status, Status.PERMISSION_DENIED)
        self.assertIn(
            "minted for a different user", str(caught.exception.message)
        )
        self.assertEqual(countingClient.admitAttempts, 0)
        self.assertEqual(await self._async_jobRowCountForToken(tokenId), 0)

    async def test_aTokenWhoseSubjectIsTheUsersOwnUuidIsAdmitted(self) -> None:
        """The subject CTS will actually mint, admitted end to end.

        CTS sets `sub` to `user:` followed by the canonical lowercase UUID it
        authenticated -- the form `USER_SUBJECT_RE` requires, never a bare
        UUID; it does not import `owner_subject.py` and cannot compute a
        `uuid5` under a namespace it has never heard of. So a token whose `sub`
        names the user's own UUID, sent with `owner = "user:<that uuid>"`, has
        to be admitted -- otherwise the only tokens Flow Server accepts are
        ones minted by something that imported this repository, and a CTS built
        to the handoff would be refused on its first request.

        The subject here carries the user's own UUID and nothing derived: the
        assertion above the submission is what says so, and it would fail if
        `ownerUserId` fell back to the uuid5 mapping for this form.
        """
        await self.async_useHarness()
        userId = uuid.uuid4()
        owner = f"user:{userId}"
        self.assertEqual(ownerUserId(owner), userId)
        self.assertNotEqual(
            ownerUserId(owner),
            uuid.uuid5(OWNER_USER_ID_NAMESPACE, f"lumesof:owner:{owner}"),
        )
        # A `user:` owner whose payload is not a UUID is a name, not a user id,
        # so it takes the fallback rather than raising.
        self.assertEqual(
            ownerUserId("user:not-a-uuid"),
            uuid.uuid5(OWNER_USER_ID_NAMESPACE, "lumesof:owner:user:not-a-uuid"),
        )
        tokenId = uuid.uuid4()
        dag = self._buildAdmissibleDag()
        server = self._buildFlowServerWithAdmission()

        jobId = uuid.UUID(
            await self._async_submit(
                server=server,
                dag=dag,
                capability_token=self._mintTokenFor(
                    dag, token_id=tokenId, owner=owner
                ),
                owner=owner,
            )
        )

        storedTokenId, _ = await self._async_jobRow(jobId)
        self.assertEqual(storedTokenId, tokenId)
        self.assertTrue(
            await self.harness.async_hasReference(
                capability_token_id=tokenId, principal=self.defaultIdentity
            )
        )

    async def test_aTokenForOneUserUuidCannotSubmitAsAnother(self) -> None:
        """And the check still bites in the `user:<uuid>` form.

        Accepting the CTS subject must not turn the owner check into a
        formality: a token minted for one user UUID submitted as another is the
        exact impersonation the check exists to stop, and it is refused before
        the `jti` is burnt.
        """
        await self.async_useHarness()
        tokenId = uuid.uuid4()
        dag = self._buildAdmissibleDag()
        countingClient = self._buildAdmitCountingClient()
        server = self._buildFlowServerWithAdmission(
            securityControllerClient=countingClient
        )

        with self.assertRaises(GRPCError) as caught:
            await self._async_submit(
                server=server,
                dag=dag,
                capability_token=self._mintTokenFor(
                    dag, token_id=tokenId, owner=f"user:{uuid.uuid4()}"
                ),
                owner=f"user:{uuid.uuid4()}",
            )

        self.assertEqual(caught.exception.status, Status.PERMISSION_DENIED)
        self.assertIn(
            "minted for a different user", str(caught.exception.message)
        )
        self.assertEqual(countingClient.admitAttempts, 0)
        self.assertEqual(await self._async_jobRowCountForToken(tokenId), 0)

    async def test_aWorkloadsTokenIsAdmittedForItsOwnSubjectOnly(self) -> None:
        """A WORKLOAD accessor's capability token (unified design §4.2), end to
        end: CTS mints `sub = service:<identity UUID>`, lumectl sends that
        subject as the owner, and the real Security Controller admits the job.
        The same token sent as another workload's job is refused before its
        `jti` is burnt."""
        await self.async_useHarness()
        owner = f"service:{uuid.uuid4()}"
        dag = self._buildAdmissibleDag()
        tokenId = uuid.uuid4()
        jobId = uuid.UUID(
            await self._async_submit(
                server=self._buildFlowServerWithAdmission(),
                dag=dag,
                capability_token=self._mintTokenFor(dag, token_id=tokenId, owner=owner),
                owner=owner,
            )
        )
        storedTokenId, _ = await self._async_jobRow(jobId)
        self.assertEqual(storedTokenId, tokenId)

        otherTokenId = uuid.uuid4()
        countingClient = self._buildAdmitCountingClient()
        with self.assertRaises(GRPCError) as caught:
            await self._async_submit(
                server=self._buildFlowServerWithAdmission(securityControllerClient=countingClient),
                dag=dag,
                capability_token=self._mintTokenFor(dag, token_id=otherTokenId, owner=owner),
                owner=f"service:{uuid.uuid4()}",
            )
        self.assertEqual(caught.exception.status, Status.PERMISSION_DENIED)
        self.assertEqual(countingClient.admitAttempts, 0)
        self.assertEqual(await self._async_jobRowCountForToken(otherTokenId), 0)

    # --------------------------------------------- retry after the token ages

    async def test_aRetryAfterTheTokenExpiredStillReturnsTheJob(self) -> None:
        """`SubmitJobResponse.job_id`'s "safe to ask again" outlives the token.

        A submitter whose response was lost cannot re-mint the token and cannot
        wait for it to become valid again. If an expired token came back
        `REJECTED_TOKEN`, the job would exist and its id would be unreachable.
        So the Security Controller consults the burnt `jti` before the lifetime
        check and answers `ALREADY_ADMITTED`, for as long as it retains the row.
        """
        await self.async_useHarness()
        tokenId = uuid.uuid4()
        dag = self._buildAdmissibleDag()
        server = self._buildFlowServerWithAdmission()
        token = self._mintTokenFor(dag, token_id=tokenId)

        first = await self._async_submit(
            server=server, dag=dag, capability_token=token
        )

        # Well past `exp` and past the verifier's clock skew: this token no
        # longer verifies at all.
        self.harness.clock.advance(datetime.timedelta(hours=2))

        second = await self._async_submit(
            server=server, dag=dag, capability_token=token
        )

        self.assertEqual(second, first)
        self.assertEqual(await self._async_jobRowCountForToken(tokenId), 1)

    async def test_aSecondAdmissionOfOneTokenStillProducesOneJob(self) -> None:
        """The insert-conflict branch, which is reachable and not dead code.

        Once the Security Controller has purged an expired `jti`, a submission
        carrying that token is admitted a second time and both admissions reach
        the insert. The partial unique index on the token id -- not the ordering
        of the two admissions -- is what keeps that from becoming a second job,
        and the second caller is answered with the job that exists.
        """
        await self.async_useHarness()
        tokenId = uuid.uuid4()
        dag = self._buildAdmissibleDag()
        readmittingClient = self._buildSecurityControllerClient(
            clientClass=_ReAdmittingSecurityControllerClient
        )
        self.addAsyncCleanup(readmittingClient.async_close)
        server = self._buildFlowServerWithAdmission(
            securityControllerClient=readmittingClient
        )
        token = self._mintTokenFor(dag, token_id=tokenId)

        first = await self._async_submit(
            server=server, dag=dag, capability_token=token
        )
        second = await self._async_submit(
            server=server, dag=dag, capability_token=token
        )

        self.assertEqual(
            readmittingClient.admission.capability_token_id,
            tokenId,
            "both submissions must have been told ADMITTED for this token",
        )
        self.assertEqual(second, first)
        self.assertEqual(await self._async_jobRowCountForToken(tokenId), 1)

    async def test_aReplayThroughASecondAdmissionReleasesNothing(self) -> None:
        """A refused replay must not tear down the job it was refused for.

        Once the burnt `jti` has been purged, a token presented again is
        admitted a second time and reaches the insert, which conflicts with the
        row the first submission wrote. If the second submission asks for
        *different* work it is refused -- and that refusal is still a statement
        about a job that exists and is running, so the admission belongs to
        that job and nothing may be released. The ownership flag is cleared the
        moment the row is found, before the refusal can be raised.
        """
        harness = await self.async_useHarness()
        tokenId = uuid.uuid4()
        dag = self._buildAdmissibleDag()
        readmittingClient = self._buildSecurityControllerClient(
            clientClass=_ReAdmittingReleaseCountingClient
        )
        self.addAsyncCleanup(readmittingClient.async_close)
        server = self._buildFlowServerWithAdmission(
            securityControllerClient=readmittingClient
        )

        first = await self._async_submit(
            server=server,
            dag=dag,
            capability_token=self._mintTokenFor(dag, token_id=tokenId),
        )
        # The same `jti`, presented over different work: a second token bound
        # to other init-args overrides, which is what makes the stored
        # submission hash disagree once the insert has conflicted.
        with self.assertRaises(GRPCError) as caught:
            await self._async_submit(
                server=server,
                dag=dag,
                overrides={"consumer": {"threshold": "0"}},
                capability_token=self._mintTokenFor(
                    dag,
                    token_id=tokenId,
                    overrides={"consumer": {"threshold": "0"}},
                ),
            )

        self.assertEqual(caught.exception.status, Status.PERMISSION_DENIED)
        self.assertEqual(readmittingClient.releasedTokenIds, [])
        # The Security Controller's own store, not the count: the first job's
        # identity has to still be resolvable after the refusal.
        self.assertTrue(
            await harness.async_hasReference(
                capability_token_id=tokenId, principal=self.defaultIdentity
            )
        )
        self.assertEqual(await self._async_jobRowCountForToken(tokenId), 1)
        self.assertIsNotNone(first)
        self.assertEqual(server._inFlightAdmissions, set())

    async def test_twoConcurrentSubmissionsOfOneTokenProduceOneJob(self) -> None:
        """The race the partial unique index exists for.

        Both submissions carry the same token and run at once, so both may be
        admitted -- the loser of the `jti` insert gets ALREADY_ADMITTED, and the
        loser of the row insert gets an integrity error. Whichever way it falls,
        one token is one job: the two callers either agree on an id or one of
        them is told to retry, and the database holds exactly one row.
        """
        await self.async_useHarness()
        tokenId = uuid.uuid4()
        dag = self._buildAdmissibleDag()
        server = self._buildFlowServerWithAdmission()
        token = self._mintTokenFor(dag, token_id=tokenId)

        results = await asyncio.gather(
            self._async_submit(server=server, dag=dag, capability_token=token),
            self._async_submit(server=server, dag=dag, capability_token=token),
            return_exceptions=True,
        )

        self.assertEqual(await self._async_jobRowCountForToken(tokenId), 1)
        jobIds = {result for result in results if isinstance(result, str)}
        self.assertEqual(
            len(jobIds), 1, f"the two submissions disagreed on the job id: {results}"
        )
        for result in results:
            if isinstance(result, str):
                continue
            # The only acceptable failure is the retryable one: the winner had
            # not committed its row yet when the loser looked.
            self.assertIsInstance(result, GRPCError)
            self.assertEqual(result.status, Status.FAILED_PRECONDITION)
            self.assertIn("retry", str(result.message))

    async def test_bypassModeSubmitsWithoutACapabilityToken(self) -> None:
        """The §8.3 transitional bypass still submits, and the database still
        owns the id.

        With `securityControllerClient=None` there is no admission and no
        capability token, so the submission binding cannot be checked -- half a
        check would only refuse submissions the other half never examines. The
        id question this test used to ask no longer exists here: this PR made
        every job id database-generated, so bypass mode gets one the same way
        identity mode does. What is left to pin is that a bypass submit with an
        empty token succeeds and persists exactly one row under the id it
        returned; a server that returned an id it did not persist would pass a
        test that only parsed the string.
        """
        await self.async_useHarness()
        server = self._buildFlowServerWithAdmission(securityControllerClient=None)
        dag = self._buildAdmissibleDag()

        returnedJobId = await self._async_submit(
            server=server, dag=dag, capability_token=""
        )

        self.assertEqual(
            await self._async_jobRowCount(uuid.UUID(returnedJobId)), 1
        )

    async def test_launchWaitsForTheIdentityObjectsAndThenSucceeds(self) -> None:
        """`FAILED_PRECONDITION` is a wait, not a failure.

        A 403 on the NetworkPolicy leaves the identity's namespace incomplete,
        so `ResolveServiceAccount` refuses retryably. Flow Server must keep
        asking; the Security Controller's background pass completes the objects
        and the launch proceeds. A Flow Server that treated the refusal as
        permanent would fail every job that started while an identity was cold.
        """
        await self.async_useHarness()
        tokenId = uuid.uuid4()
        dag = self._buildAdmissibleDag()
        executorClient = _RecordingExecutorControlClient(
            self._executor_control_client
        )
        self.harness.kubernetes.queueApiError(
            OPERATION_CREATE_NETWORK_POLICY, status=403, reason="Forbidden"
        )

        completions: list[int] = []

        async def _async_completeObjectsOnTheSecondWait(seconds: float) -> None:
            del seconds
            completions.append(
                await self.harness.objectManager.async_retryPendingObjects()
            )

        server = self._buildFlowServerWithAdmission(
            executor_control_client=executorClient,
            opnet_manager_client=_StatefulOpNetManagerClient(
                self._opnet_manager_client
            ),
            identityReadyPollIntervalSeconds=0.0,
            async_sleep=_async_completeObjectsOnTheSecondWait,
        )

        jobId = uuid.UUID(
            await self._async_submit(
                server=server,
                dag=dag,
                capability_token=self._mintTokenFor(dag, token_id=tokenId),
            )
        )
        self.assertEqual(
            await server.async_createFlowJob(jobId),
            flow_server_pb2.JOB_STATUS_CREATED,
        )
        await self._async_callStartJob(server=server, jobId=jobId)

        # It really did wait: the retry loop ran at least once and the objects
        # were completed inside it.
        self.assertTrue(completions)
        self.assertEqual(completions[0], 1)
        self.assertEqual(await self._async_getStatus(jobId), "STARTED")
        self.assertTrue(executorClient.launchRequests)
        self.assertEqual(
            executorClient.launchRequests[0].workload.kubernetes_placement.identity_namespace,
            await self.harness.async_namespaceFor(self.defaultIdentity),
        )

    # ----------------------------------------------------- release and reclaim

    async def test_cancellingAJobReleasesTheIdentityReference(self) -> None:
        """Observed in the Security Controller's own store, not in a call log."""
        await self.async_useHarness()
        tokenId = uuid.uuid4()
        dag = self._buildAdmissibleDag()
        executorClient = _RecordingExecutorControlClient(
            self._executor_control_client
        )
        server = self._buildFlowServerWithAdmission(
            executor_control_client=executorClient,
            opnet_manager_client=_StatefulOpNetManagerClient(
                self._opnet_manager_client
            ),
        )

        jobId = uuid.UUID(
            await self._async_submit(
                server=server,
                dag=dag,
                capability_token=self._mintTokenFor(dag, token_id=tokenId),
            )
        )
        self.assertTrue(
            await self.harness.async_hasReference(
                capability_token_id=tokenId, principal=self.defaultIdentity
            )
        )
        self.assertEqual(
            await server.async_createFlowJob(jobId),
            flow_server_pb2.JOB_STATUS_CREATED,
        )
        await self._async_callStartJob(server=server, jobId=jobId)

        await server._async_markCancelRequested(job_id=jobId, reason="test cancel")
        await server._async_finalizeCancelledJob(jobId)

        self.assertEqual(await self._async_getStatus(jobId), "CANCELLED")
        self.assertFalse(
            await self.harness.async_hasReference(
                capability_token_id=tokenId, principal=self.defaultIdentity
            )
        )

    async def test_releaseWaitsForAnInFlightLaunchAndThenBarsFurtherOnes(
        self,
    ) -> None:
        """The interleave `ResolveServiceAccount` cannot rule out on its own.

        A launch that has already resolved its ServiceAccount is held open in
        `Launch`; the job is cancelled while it is held. The release must not
        get to `ReleaseJob` in that window -- the Pod is being created right
        then -- so the reference is still there while the launch is blocked, and
        gone once it completes. Afterwards no launch for that job may start at
        all: the second attempt asks the Security Controller nothing and sends
        no `Launch`.
        """
        await self.async_useHarness()
        tokenId = uuid.uuid4()
        dag = self._buildAdmissibleDag()
        executorClient = _BlockingLaunchExecutorControlClient(
            self._executor_control_client
        )
        countingClient = self._buildSecurityControllerClient(
            clientClass=_ResolveCountingSecurityControllerClient
        )
        self.addAsyncCleanup(countingClient.async_close)
        server = self._buildFlowServerWithAdmission(
            executor_control_client=executorClient,
            opnet_manager_client=_StatefulOpNetManagerClient(
                self._opnet_manager_client
            ),
            securityControllerClient=countingClient,
        )

        jobId = uuid.UUID(
            await self._async_submit(
                server=server,
                dag=dag,
                capability_token=self._mintTokenFor(dag, token_id=tokenId),
            )
        )
        self.assertEqual(
            await server.async_createFlowJob(jobId),
            flow_server_pb2.JOB_STATUS_CREATED,
        )
        startTask = asyncio.create_task(
            self._async_callStartJob(server=server, jobId=jobId)
        )
        self.addAsyncCleanup(self._async_drainTask, startTask)
        await asyncio.wait_for(executorClient.launchEntered.wait(), timeout=120.0)
        self.assertGreaterEqual(countingClient.resolveAttempts, 1)

        await server._async_markCancelRequested(job_id=jobId, reason="test cancel")
        releaseTask = asyncio.create_task(server._async_finalizeCancelledJob(jobId))
        self.addAsyncCleanup(self._async_drainTask, releaseTask)

        # Real time, not event-loop turns: without the serialization the whole
        # cancel path -- teardown included -- runs to completion well inside
        # this window, which is exactly what the assertion below must catch.
        try:
            await asyncio.wait_for(asyncio.shield(releaseTask), timeout=_RELEASE_RACE_WINDOW_SECONDS)
        except asyncio.TimeoutError:
            pass
        self.assertFalse(
            releaseTask.done(),
            "the release must wait for the launch that is still in flight",
        )
        self.assertTrue(
            await self.harness.async_hasReference(
                capability_token_id=tokenId, principal=self.defaultIdentity
            ),
            "the identity must still be referenced while a Pod is being created",
        )

        executorClient.finishLaunches.set()
        await asyncio.wait_for(releaseTask, timeout=120.0)
        await asyncio.gather(startTask, return_exceptions=True)

        self.assertFalse(
            await self.harness.async_hasReference(
                capability_token_id=tokenId, principal=self.defaultIdentity
            )
        )

        launchesBefore = len(executorClient.launchRequests)
        resolvesBefore = countingClient.resolveAttempts
        with self.assertRaises(flow_server_module._JobReleasedError):
            await self._async_attemptOneLaunch(server=server, jobId=jobId, dag=dag)
        self.assertEqual(len(executorClient.launchRequests), launchesBefore)
        self.assertEqual(countingClient.resolveAttempts, resolvesBefore)

    async def test_aLaunchStartedAfterAReleaseNeverReachesTheSecurityController(
        self,
    ) -> None:
        """Release first, launch second: refused locally, before any RPC.

        The job's references are gone, so `ResolveServiceAccount` could only
        answer `PERMISSION_DENIED` -- and Flow Server treats that as a job that
        was never admitted and fails it. Asking at all is therefore both useless
        and misleading; the marker is what stops the question being asked.

        The refusal must also cost nothing to remember. `_jobLaunchGates` is
        popped in one place only -- `_async_holdingJobRelease`'s `finally` --
        and for this job that has already run, so a gate stored on the refusal
        path is an entry nothing can ever remove. `_jobLaunchGates` is therefore
        asserted empty afterwards: a Flow Server whose jobs race release against
        launch must not accumulate one gate per such job for the life of the
        process.
        """
        await self.async_useHarness()
        tokenId = uuid.uuid4()
        dag = self._buildAdmissibleDag()
        executorClient = _RecordingExecutorControlClient(
            self._executor_control_client
        )
        countingClient = self._buildSecurityControllerClient(
            clientClass=_ResolveCountingSecurityControllerClient
        )
        self.addAsyncCleanup(countingClient.async_close)
        server = self._buildFlowServerWithAdmission(
            executor_control_client=executorClient,
            opnet_manager_client=_StatefulOpNetManagerClient(
                self._opnet_manager_client
            ),
            securityControllerClient=countingClient,
        )

        jobId = uuid.UUID(
            await self._async_submit(
                server=server,
                dag=dag,
                capability_token=self._mintTokenFor(dag, token_id=tokenId),
            )
        )
        await server._async_markJobFailed(jobId, reason="test failure")
        self.assertFalse(
            await self.harness.async_hasReference(
                capability_token_id=tokenId, principal=self.defaultIdentity
            )
        )
        self.assertEqual(countingClient.resolveAttempts, 0)

        with flow_server_test_module._captureFlowServerLogs() as captureHandler:
            with self.assertRaises(flow_server_module._JobReleasedError):
                await self._async_attemptOneLaunch(
                    server=server, jobId=jobId, dag=dag
                )

        self.assertEqual(
            countingClient.resolveAttempts,
            0,
            "a released job must not be resolved against the Security Controller",
        )
        self.assertEqual(executorClient.launchRequests, [])
        self.assertTrue(
            any(
                "launch skipped because the job was released"
                in record.getMessage()
                for record in captureHandler.records
            ),
            "the refusal must be visible in the log: "
            f"{[record.getMessage() for record in captureHandler.records]}",
        )
        self.assertEqual(
            server._jobLaunchGates,
            {},
            "a refused launch must not leave a gate nothing can pop",
        )

    async def test_aCancelledReleaseLeavesTheGateUsableForTheNextOne(
        self,
    ) -> None:
        """The gate must survive a release that never finished.

        `async_beginRelease` takes the gate's lock, marks the job released, and
        then waits for the launches already inside it -- a wait that lasts as
        long as the slowest launch. Both callers that reach it are cancellable:
        the CreateLoop cancels the task a teardown runs on when it stops, and
        grpclib cancels a `CancelJob` handler when its caller goes away.

        Cancelled there without an undo, the gate was left holding its lock
        with `released` already set. Every later launch of that job then
        blocked forever instead of being refused, and -- the failure this test
        watches for -- every later release of it blocked forever too, inside
        the `TaskGroup` a teardown runs in. So: cancel a release while a launch
        is genuinely in flight, then require that a real release afterwards
        completes and really drops the reference in the Security Controller.
        """
        await self.async_useHarness()
        tokenId = uuid.uuid4()
        dag = self._buildAdmissibleDag()
        executorClient = _BlockingLaunchExecutorControlClient(
            self._executor_control_client
        )
        server = self._buildFlowServerWithAdmission(
            executor_control_client=executorClient,
            opnet_manager_client=_StatefulOpNetManagerClient(
                self._opnet_manager_client
            ),
        )

        jobId = uuid.UUID(
            await self._async_submit(
                server=server,
                dag=dag,
                capability_token=self._mintTokenFor(dag, token_id=tokenId),
            )
        )
        self.assertEqual(
            await server.async_createFlowJob(jobId),
            flow_server_pb2.JOB_STATUS_CREATED,
        )
        startTask = asyncio.create_task(
            self._async_callStartJob(server=server, jobId=jobId)
        )
        self.addAsyncCleanup(self._async_drainTask, startTask)
        await asyncio.wait_for(executorClient.launchEntered.wait(), timeout=120.0)

        await server._async_markCancelRequested(job_id=jobId, reason="test cancel")
        releaseTask = asyncio.create_task(server._async_finalizeCancelledJob(jobId))
        self.addAsyncCleanup(self._async_drainTask, releaseTask)
        # Wait until the release is demonstrably inside the gate rather than
        # after a fixed delay: `released` is set immediately after the lock is
        # taken and immediately before the wait this test cancels into.
        await self._async_waitUntil(
            lambda: (server._jobLaunchGates.get(jobId) is not None)
            and server._jobLaunchGates[jobId].released
        )
        releaseTask.cancel()
        await asyncio.gather(releaseTask, return_exceptions=True)

        # The cancellation landed before `ReleaseJob`, so the reference is
        # untouched -- which is what makes the next release meaningful.
        self.assertTrue(
            await self.harness.async_hasReference(
                capability_token_id=tokenId, principal=self.defaultIdentity
            )
        )

        executorClient.finishLaunches.set()
        await asyncio.gather(startTask, return_exceptions=True)

        # The real assertion: a second release completes. With the gate left
        # locked this never returns and the wait below times out.
        await asyncio.wait_for(
            server._async_releaseJobIdentities(jobId), timeout=60.0
        )
        self.assertFalse(
            await self.harness.async_hasReference(
                capability_token_id=tokenId, principal=self.defaultIdentity
            )
        )
        # And the gate is not held: a launch after a completed release is
        # refused rather than blocked.
        with self.assertRaises(flow_server_module._JobReleasedError):
            await asyncio.wait_for(
                self._async_attemptOneLaunch(server=server, jobId=jobId, dag=dag),
                timeout=60.0,
            )

    async def test_theTeardownDestroysNothingUntilTheInFlightLaunchReturns(
        self,
    ) -> None:
        """Closing the gate late let a Pod outlive the teardown that made it.

        The gate used to be taken around `ReleaseJob` alone, at the very end of
        the teardown -- after the executors were destroyed and the terminal
        status written. A launch already inside the gate therefore finished
        *after* the Destroy fan-out had enumerated and destroyed every executor
        it knew about, so the Deployment that launch created was left running
        in an identity namespace whose job was over.

        Taking the release side of the gate before the first Destroy is what
        fixes it, and the order the executor saw the calls in is the only place
        that is observable: the database records the end state of both and
        nothing about which came first.
        """
        await self.async_useHarness()
        tokenId = uuid.uuid4()
        dag = self._buildAdmissibleDag()
        executorClient = _OrderRecordingBlockingLaunchClient(
            self._executor_control_client
        )
        server = self._buildFlowServerWithAdmission(
            executor_control_client=executorClient,
            opnet_manager_client=_StatefulOpNetManagerClient(
                self._opnet_manager_client
            ),
        )

        jobId = uuid.UUID(
            await self._async_submit(
                server=server,
                dag=dag,
                capability_token=self._mintTokenFor(dag, token_id=tokenId),
                startup_policy=flow_server_pb2.StartupPolicy(
                    max_concurrent_launches=1
                ),
            )
        )
        self.assertEqual(
            await server.async_createFlowJob(jobId),
            flow_server_pb2.JOB_STATUS_CREATED,
        )
        startTask = asyncio.create_task(
            self._async_callStartJob(server=server, jobId=jobId)
        )
        self.addAsyncCleanup(self._async_drainTask, startTask)
        await asyncio.wait_for(executorClient.launchEntered.wait(), timeout=120.0)

        await server._async_markCancelRequested(job_id=jobId, reason="test cancel")
        releaseTask = asyncio.create_task(server._async_finalizeCancelledJob(jobId))
        self.addAsyncCleanup(self._async_drainTask, releaseTask)
        try:
            await asyncio.wait_for(
                asyncio.shield(releaseTask),
                timeout=_RELEASE_RACE_WINDOW_SECONDS,
            )
        except asyncio.TimeoutError:
            pass

        # Real seconds, and nothing has been destroyed in them.
        self.assertEqual(
            [call for call in executorClient.calls if call.startswith("destroy:")],
            [],
            f"a Destroy went out while a launch was still in flight: "
            f"{executorClient.calls}",
        )

        executorClient.finishLaunches.set()
        await asyncio.wait_for(releaseTask, timeout=120.0)
        await asyncio.gather(startTask, return_exceptions=True)

        destroyIndexes = [
            index
            for index, call in enumerate(executorClient.calls)
            if call.startswith("destroy:")
        ]
        returnedIndexes = [
            index
            for index, call in enumerate(executorClient.calls)
            if call.startswith("launch-returned:")
        ]
        self.assertTrue(destroyIndexes, f"nothing was destroyed: {executorClient.calls}")
        self.assertTrue(returnedIndexes, f"no launch returned: {executorClient.calls}")
        self.assertLess(
            max(returnedIndexes),
            min(destroyIndexes),
            f"every launch must return before the first Destroy: "
            f"{executorClient.calls}",
        )

    async def test_theFanOutAbandonsTheStartWhenTheJobIsReleasedMidLaunch(
        self,
    ) -> None:
        """The `_JobReleasedError` branch of the fan-out, reached for real.

        Two operators and `max_concurrent_launches=1`, so the second launch
        cannot start until the first has finished. The job is cancelled while
        the first is held open in `Launch`: the teardown takes the gate, waits
        the first launch out, releases the references, and the second launch is
        then refused before it asks the Security Controller anything.

        Two things have to be true of what `StartJob` does with that refusal.
        It is `FAILED_PRECONDITION` -- the job really is gone, and the starter
        must not read it as a launch that could be retried. And the job stays
        `CANCELLED`: the fan-out must skip its failure teardown, which would
        otherwise rewrite the status of a job that was deliberately cancelled
        as `FAILED` and destroy its resources a second time.
        """
        await self.async_useHarness()
        tokenId = uuid.uuid4()
        dag = self._buildAdmissibleDag()
        self.assertEqual(len(dag.operators), 2)
        executorClient = _BlockingLaunchExecutorControlClient(
            self._executor_control_client
        )
        countingClient = self._buildSecurityControllerClient(
            clientClass=_ResolveCountingSecurityControllerClient
        )
        self.addAsyncCleanup(countingClient.async_close)
        server = self._buildFlowServerWithAdmission(
            executor_control_client=executorClient,
            opnet_manager_client=_StatefulOpNetManagerClient(
                self._opnet_manager_client
            ),
            securityControllerClient=countingClient,
        )

        jobId = uuid.UUID(
            await self._async_submit(
                server=server,
                dag=dag,
                capability_token=self._mintTokenFor(dag, token_id=tokenId),
                startup_policy=flow_server_pb2.StartupPolicy(
                    max_concurrent_launches=1
                ),
            )
        )
        self.assertEqual(
            await server.async_createFlowJob(jobId),
            flow_server_pb2.JOB_STATUS_CREATED,
        )
        startTask = asyncio.create_task(
            self._async_callStartJob(server=server, jobId=jobId)
        )
        self.addAsyncCleanup(self._async_drainTask, startTask)
        await asyncio.wait_for(executorClient.launchEntered.wait(), timeout=120.0)
        self.assertEqual(len(executorClient.launchRequests), 1)
        resolvesForTheFirstLaunch = countingClient.resolveAttempts

        await server._async_markCancelRequested(job_id=jobId, reason="test cancel")
        releaseTask = asyncio.create_task(server._async_finalizeCancelledJob(jobId))
        self.addAsyncCleanup(self._async_drainTask, releaseTask)
        await self._async_waitUntil(
            lambda: (server._jobLaunchGates.get(jobId) is not None)
            and server._jobLaunchGates[jobId].released
        )

        executorClient.finishLaunches.set()
        await asyncio.wait_for(releaseTask, timeout=120.0)

        with self.assertRaises(GRPCError) as caught:
            await asyncio.wait_for(startTask, timeout=120.0)

        self.assertEqual(caught.exception.status, Status.FAILED_PRECONDITION)
        self.assertEqual(await self._async_getStatus(jobId), "CANCELLED")
        # The second operator never got as far as a Launch, and never asked
        # about an admission that no longer exists.
        self.assertEqual(len(executorClient.launchRequests), 1)
        self.assertEqual(countingClient.resolveAttempts, resolvesForTheFirstLaunch)
        self.assertFalse(
            await self.harness.async_hasReference(
                capability_token_id=tokenId, principal=self.defaultIdentity
            )
        )

    async def test_aReplacementMadeBeforeAReleaseIsSpunDownNotLeaked(
        self,
    ) -> None:
        """The one instance a released job's teardown cannot know about.

        The fan-out abandons a start on `_JobReleasedError` without running its
        failure teardown, because the job's own teardown has already destroyed
        everything. That holds for the instance the launch began with -- the
        teardown found it in the operator-instance rows -- but not for a
        replacement made afterwards: its node and executor were created *after*
        the teardown enumerated them, so nothing else will ever destroy them.

        Built the way it happens: the first attempt launches, OpNet reports
        `LAUNCH_FAILED`, the retry loop replaces the instance, and the release
        lands in the window between the replacement existing and the launch of
        it being attempted. The replacement's executor must be destroyed before
        the error leaves the retry loop.
        """
        await self.async_useHarness()
        tokenId = uuid.uuid4()
        dag = self._buildAdmissibleDag()
        executorClient = _OrderRecordingBlockingLaunchClient(
            self._executor_control_client
        )
        # Nothing blocks in this test: the window is made by the replacement,
        # not by holding a launch open.
        executorClient.finishLaunches.set()
        server = self._buildFlowServerWithAdmission(
            executor_control_client=executorClient,
        )

        async def _async_release() -> None:
            await server._async_releaseJobIdentities(jobId)

        opnetClient = _ReleasingOnNodeCreateOpNetClient(
            self._opnet_manager_client,
            releaseOn=f"{dag.operators[0].name}-0-attempt-2",
            release=_async_release,
            statusPlanByPhysicalName={
                f"{dag.operators[0].name}-0-attempt-1": [
                    _PlannedNodeStatus(status=opnet_types_pb2.LAUNCH_FAILED)
                ]
            },
        )
        server._opnet_manager_client = opnetClient

        jobId = uuid.UUID(
            await self._async_submit(
                server=server,
                dag=dag,
                capability_token=self._mintTokenFor(dag, token_id=tokenId),
                startup_policy=flow_server_pb2.StartupPolicy(
                    max_concurrent_launches=1,
                    max_launch_attempts=2,
                    replacement_backoff_ms=0,
                ),
            )
        )
        self.assertEqual(
            await server.async_createFlowJob(jobId),
            flow_server_pb2.JOB_STATUS_CREATED,
        )

        with self.assertRaises(GRPCError) as caught:
            await self._async_callStartJob(server=server, jobId=jobId)

        self.assertEqual(caught.exception.status, Status.FAILED_PRECONDITION)
        self.assertTrue(opnetClient.releaseFired, "the replacement never happened")
        # The last executor created is the replacement -- the release fired at
        # its node creation, so nothing was created after it.
        replacementExecutorId = executorClient.createdExecutorIds[-1]
        self.assertIn(
            replacementExecutorId,
            executorClient.destroyedExecutorIds,
            f"the replacement executor was leaked: created="
            f"{executorClient.createdExecutorIds} destroyed="
            f"{executorClient.destroyedExecutorIds}",
        )

    async def test_aReplacementIsSpunDownWhenTheReleaseCameFromARealTeardown(
        self,
    ) -> None:
        """The same leak, on the path a release actually arrives by.

        The test above releases the identities directly. In production a
        release only ever happens inside `_async_teardownJobResources`, which
        first destroys the job's resources and deletes its `tab_dag_operators`
        rows -- and the operator-instance rows hang off those. So the released
        path cannot write a `DELETING` row for the replacement: the insert
        fails on the foreign key, and a spin-down that persists before it
        destroys never sends a single Destroy. The replacement's executor and
        node are exactly the two resources nothing else will ever clean up, so
        that is a permanent leak of a running executor and a live OpNet node.

        Driven through `_async_finalizeCancelledJob`, which is the production
        entry point for a cancellation, so the rows really are gone by the time
        the retry loop discovers the release. On that path the retry loop never
        reaches the gate: the replacement's own instance row is inserted first
        and that insert is what hits the foreign key, so `StartJob` ends
        `UNAVAILABLE` (a database error) rather than `FAILED_PRECONDITION`. The
        status is asserted as observed and is not the point -- the job is
        already `CANCELLED`, so a starter that retries is refused. What must
        hold either way is that neither the executor nor the node created for
        the replacement outlives the attempt.
        """
        await self.async_useHarness()
        tokenId = uuid.uuid4()
        dag = self._buildAdmissibleDag()
        executorClient = _OrderRecordingBlockingLaunchClient(
            self._executor_control_client
        )
        # Nothing blocks: the window is made by the replacement, not by holding
        # a launch open.
        executorClient.finishLaunches.set()
        server = self._buildFlowServerWithAdmission(
            executor_control_client=executorClient,
        )

        async def _async_release() -> None:
            await server._async_markCancelRequested(
                job_id=jobId, reason="test cancel"
            )
            await server._async_finalizeCancelledJob(jobId)

        replacementNodeName = f"{dag.operators[0].name}-0-attempt-2"
        opnetClient = _ReleasingOnNodeCreateOpNetClient(
            self._opnet_manager_client,
            releaseOn=replacementNodeName,
            release=_async_release,
            statusPlanByPhysicalName={
                f"{dag.operators[0].name}-0-attempt-1": [
                    _PlannedNodeStatus(status=opnet_types_pb2.LAUNCH_FAILED)
                ]
            },
        )
        server._opnet_manager_client = opnetClient

        jobId = uuid.UUID(
            await self._async_submit(
                server=server,
                dag=dag,
                capability_token=self._mintTokenFor(dag, token_id=tokenId),
                startup_policy=flow_server_pb2.StartupPolicy(
                    max_concurrent_launches=1,
                    max_launch_attempts=2,
                    replacement_backoff_ms=0,
                ),
            )
        )
        self.assertEqual(
            await server.async_createFlowJob(jobId),
            flow_server_pb2.JOB_STATUS_CREATED,
        )

        with self.assertRaises(GRPCError) as caught:
            await self._async_callStartJob(server=server, jobId=jobId)

        self.assertEqual(caught.exception.status, Status.UNAVAILABLE)
        self.assertTrue(opnetClient.releaseFired, "the replacement never happened")
        self.assertEqual(await self._async_getStatus(jobId), "CANCELLED")
        # The last executor created is the replacement: the release fired at
        # its node creation, so nothing was created after it.
        replacementExecutorId = executorClient.createdExecutorIds[-1]
        self.assertIn(
            replacementExecutorId,
            executorClient.destroyedExecutorIds,
            f"the replacement executor was leaked: created="
            f"{executorClient.createdExecutorIds} destroyed="
            f"{executorClient.destroyedExecutorIds}",
        )
        replacementNodeId = opnetClient.nodeIdByName[replacementNodeName]
        deletedNodeIds = {
            nodeId
            for request in opnetClient.deleteNodeRequests
            for nodeId in request.node_ids
        }
        self.assertIn(
            replacementNodeId,
            deletedNodeIds,
            f"the replacement node was leaked: node_id={replacementNodeId} "
            f"deleted={sorted(deletedNodeIds)}",
        )

    async def test_aReplacementIsSpunDownWhenTheReleaseLandsAfterItsRowExists(
        self,
    ) -> None:
        """The window the persist-first spin-down could not survive.

        Here the replacement's own instance row is written *before* the release
        lands, so the retry loop gets all the way to the launch and is refused
        by the gate -- the `_JobReleasedError` path whose job it is to destroy
        the replacement. But the release ran a real teardown, which deleted the
        job's operator and node rows, so a spin-down that writes a `DELETING`
        row before it destroys anything fails on that write and sends no
        Destroy at all: the replacement's executor and node are leaked with
        nothing left to find them.

        The release is fired from a wrapper around the server's own
        `_async_persistMaterializedLogicalInstance` -- the real method still
        runs, and the wrapper only decides *when* the cancellation happens.
        Nothing else about the server is replaced: it is the real gate, the
        real teardown, the real Security Controller and the real database.
        """
        await self.async_useHarness()
        tokenId = uuid.uuid4()
        dag = self._buildAdmissibleDag()
        executorClient = _OrderRecordingBlockingLaunchClient(
            self._executor_control_client
        )
        executorClient.finishLaunches.set()
        server = self._buildFlowServerWithAdmission(
            executor_control_client=executorClient,
        )
        replacementNodeName = f"{dag.operators[0].name}-0-attempt-2"
        opnetClient = _StatefulOpNetManagerClient(
            self._opnet_manager_client,
            statusPlanByPhysicalName={
                f"{dag.operators[0].name}-0-attempt-1": [
                    _PlannedNodeStatus(status=opnet_types_pb2.LAUNCH_FAILED)
                ]
            },
        )
        server._opnet_manager_client = opnetClient

        realPersist = server._async_persistMaterializedLogicalInstance
        releaseFired: list[bool] = []

        async def _async_persistThenReleaseTheJob(materializedInstance) -> None:
            await realPersist(materializedInstance)
            if (
                not releaseFired
                and materializedInstance.physicalName == replacementNodeName
                and materializedInstance.state == "READY_TO_LAUNCH"
            ):
                releaseFired.append(True)
                await server._async_markCancelRequested(
                    job_id=jobId, reason="test cancel"
                )
                await server._async_finalizeCancelledJob(jobId)

        server._async_persistMaterializedLogicalInstance = (
            _async_persistThenReleaseTheJob
        )

        jobId = uuid.UUID(
            await self._async_submit(
                server=server,
                dag=dag,
                capability_token=self._mintTokenFor(dag, token_id=tokenId),
                startup_policy=flow_server_pb2.StartupPolicy(
                    max_concurrent_launches=1,
                    max_launch_attempts=2,
                    replacement_backoff_ms=0,
                ),
            )
        )
        self.assertEqual(
            await server.async_createFlowJob(jobId),
            flow_server_pb2.JOB_STATUS_CREATED,
        )

        with self.assertRaises(GRPCError) as caught:
            await self._async_callStartJob(server=server, jobId=jobId)

        self.assertEqual(caught.exception.status, Status.FAILED_PRECONDITION)
        self.assertTrue(releaseFired, "the replacement was never persisted")
        self.assertEqual(await self._async_getStatus(jobId), "CANCELLED")
        replacementExecutorId = executorClient.createdExecutorIds[-1]
        self.assertIn(
            replacementExecutorId,
            executorClient.destroyedExecutorIds,
            f"the replacement executor was leaked: created="
            f"{executorClient.createdExecutorIds} destroyed="
            f"{executorClient.destroyedExecutorIds}",
        )
        replacementNodeId = opnetClient.nodeIdByName[replacementNodeName]
        deletedNodeIds = {
            nodeId
            for request in opnetClient.deleteNodeRequests
            for nodeId in request.node_ids
        }
        self.assertIn(
            replacementNodeId,
            deletedNodeIds,
            f"the replacement node was leaked: node_id={replacementNodeId} "
            f"deleted={sorted(deletedNodeIds)}",
        )

    async def test_aSiblingsFailureDoesNotCancelAReplacementSpinDownMidFlight(
        self,
    ) -> None:
        """The leak the spin-down could not survive: being cancelled halfway.

        The fan-out cancels every remaining launch task the moment one of them
        raises. Two operators refused by the same release is the ordinary way
        that happens, and it is exactly the case the spin-down cannot afford:
        the second operator's `_JobReleasedError` cancels the first while it is
        inside `_async_spinDownReleasedReplacement`, and the two resources that
        cleanup exists to destroy are the two nothing else in the cluster can
        find. The job's teardown enumerated its instances before the
        replacement was created, and the replacement's row is not something any
        sweep reads. So a cancellation there leaks a running executor and a
        live OpNet node, permanently, with no row naming either.

        Everything here is real -- the real gate, the real release, the real
        executor control service, the real OpNet controller, the real database.
        The two things the fixtures decide are *when*: the first operator's
        replacement `Destroy` announces that it has started and then holds,
        and the second operator's first attempt is kept `PENDING` until it
        does. That ordering is what makes the cancellation land inside the
        spin-down rather than near it, on every run rather than on some.
        """
        await self.async_useHarness()
        tokenId = uuid.uuid4()
        dag = self._buildAdmissibleDag()
        self.assertEqual(len(dag.operators), 2, "this test needs two operators")
        interruptedOperator = dag.operators[0].name
        siblingOperator = dag.operators[1].name
        replacementNodeName = f"{interruptedOperator}-0-attempt-2"

        releaseHeldDestroy = asyncio.Event()
        executorClient = _SlowSpinDownExecutorControlClient(
            self._executor_control_client,
            holdDestroyOfExecutorNamed=replacementNodeName,
            releaseHeldDestroy=releaseHeldDestroy,
        )
        executorClient.finishLaunches.set()
        server = self._buildFlowServerWithAdmission(
            executor_control_client=executorClient,
            # The sibling's failure has to arrive while the held `Destroy` is
            # still waiting, and it arrives on the next readiness poll.
            startJobOperatorReadyPollIntervalSeconds=0.1,
        )

        async def _async_release() -> None:
            await server._async_releaseJobIdentities(jobId)

        opnetClient = _SiblingGatedOpNetClient(
            self._opnet_manager_client,
            releaseOn=replacementNodeName,
            release=_async_release,
            holdFailureOf=f"{siblingOperator}-0-attempt-1",
            failureGate=executorClient.heldDestroyEntered,
            statusPlanByPhysicalName={
                f"{interruptedOperator}-0-attempt-1": [
                    _PlannedNodeStatus(status=opnet_types_pb2.LAUNCH_FAILED)
                ],
                f"{siblingOperator}-0-attempt-1": [
                    _PlannedNodeStatus(status=opnet_types_pb2.LAUNCH_FAILED)
                ],
            },
        )
        server._opnet_manager_client = opnetClient

        jobId = uuid.UUID(
            await self._async_submit(
                server=server,
                dag=dag,
                capability_token=self._mintTokenFor(dag, token_id=tokenId),
                startup_policy=flow_server_pb2.StartupPolicy(
                    # Both operators must be in flight at once -- the whole
                    # point is one cancelling the other -- and neither the
                    # destroys nor the replacements may serialize behind the
                    # held `Destroy`, which would remove the race instead of
                    # resolving it.
                    max_concurrent_launches=2,
                    max_concurrent_replacements=2,
                    max_concurrent_executor_destroys=2,
                    max_concurrent_node_deletes=2,
                    max_launch_attempts=2,
                    replacement_backoff_ms=0,
                ),
            )
        )
        self.assertEqual(
            await server.async_createFlowJob(jobId),
            flow_server_pb2.JOB_STATUS_CREATED,
        )

        with _flowServerLogEvent(
            f"cancellation deferred until cleanup finished spin-down of a "
            f"released job's replacement instance "
            f"operator_name={interruptedOperator}"
        ) as spinDownCancelled:
            startJobCall = asyncio.ensure_future(
                self._async_callStartJob(server=server, jobId=jobId)
            )
            # The hold is released only once the cancellation has actually been
            # delivered into the spin-down under test -- which is the whole
            # premise of the test, and is the one instant no fake can see: the
            # fan-out cancels inside Flow Server and the fakes learn nothing
            # until the cleanup that survived it makes its next call. Releasing
            # any earlier lets this operator finish first and cancel the
            # sibling instead, reversing the case under test.
            await asyncio.wait_for(spinDownCancelled.matched.wait(), 30)
            releaseHeldDestroy.set()
            with self.assertRaises(GRPCError) as caught:
                await startJobCall

        self.assertEqual(caught.exception.status, Status.FAILED_PRECONDITION)
        self.assertTrue(opnetClient.releaseFired, "the replacement never happened")
        self.assertTrue(
            executorClient.heldDestroyEntered.is_set(),
            "the interrupted operator never reached its spin-down",
        )

        replacementExecutorId = executorClient.executorIdByName[replacementNodeName]
        siblingReplacementExecutorId = executorClient.executorIdByName[
            f"{siblingOperator}-0-attempt-2"
        ]
        # The sibling finished its own spin-down first, which is what cancelled
        # this one. Asserting the order is what stops the test passing because
        # the two never actually overlapped.
        destroyOrder = [
            call.split(":", 1)[1]
            for call in executorClient.calls
            if call.startswith("destroy:")
        ]
        self.assertIn(siblingReplacementExecutorId, destroyOrder)
        self.assertIn(
            replacementExecutorId,
            destroyOrder,
            f"the interrupted operator's replacement executor was leaked: "
            f"created={executorClient.createdExecutorIds} "
            f"destroyed={executorClient.destroyedExecutorIds}",
        )
        self.assertLess(
            destroyOrder.index(siblingReplacementExecutorId),
            destroyOrder.index(replacementExecutorId),
            f"the sibling did not finish first, so nothing cancelled the "
            f"spin-down under test: {destroyOrder}",
        )

        # And the node, which is the half a `Destroy`-only assertion misses.
        replacementNodeId = opnetClient.nodeIdByName[replacementNodeName]
        deletedNodeIds = {
            nodeId
            for request in opnetClient.deleteNodeRequests
            for nodeId in request.node_ids
        }
        self.assertIn(
            replacementNodeId,
            deletedNodeIds,
            f"the interrupted operator's replacement node was leaked: "
            f"node_id={replacementNodeId} deleted={sorted(deletedNodeIds)}",
        )

    async def test_aHungCleanupDoesNotHoldACancelledStartJobForever(self) -> None:
        """The other half of the deferral: it has to end.

        The same interleaving as the test above -- one operator's spin-down
        cancelled by its sibling's refusal -- except that the peer the
        spin-down is talking to never answers. Nothing under the cleanup
        carries a deadline: `_async_retryCleanupOperation` bounds attempts and
        the destroy and node-delete semaphores bound concurrency, and neither
        of those ever ends a call that simply does not return. So without a
        bound on the deferral itself, `StartJob` stays inside a shielded wait
        for exactly as long as the executor control peer hangs, holding the
        caller, its start lease and its gRPC stream open with it.

        `cleanupCancellationDeferralSeconds` is that bound, and the assertions
        are the two things it has to get right: the handler comes back, and
        the cleanup is not thrown away when it does. The `Destroy` had not gone
        out at the moment the caller was released -- proving the wait really
        did end early rather than the peer having answered -- and it still goes
        out once the peer finally does, from the task that outlived the wait --
        a task the server retains until it lands, so `async_close` has
        something to wait on. `async_close` is then run twice against that
        retained task, once while the destroy is still held and once after it
        has landed, because that call is what `flow_server_main` makes at
        shutdown and its bounded wait is the last thing standing between a
        hung peer and a closed channel.
        """
        await self.async_useHarness()
        tokenId = uuid.uuid4()
        dag = self._buildAdmissibleDag()
        self.assertEqual(len(dag.operators), 2, "this test needs two operators")
        interruptedOperator = dag.operators[0].name
        siblingOperator = dag.operators[1].name
        replacementNodeName = f"{interruptedOperator}-0-attempt-2"

        # Never set before the handler has been asserted to have returned: this
        # is the hung peer, and the whole question is what the caller does
        # while it stays hung.
        releaseHeldDestroy = asyncio.Event()
        executorClient = _SlowSpinDownExecutorControlClient(
            self._executor_control_client,
            holdDestroyOfExecutorNamed=replacementNodeName,
            releaseHeldDestroy=releaseHeldDestroy,
        )
        executorClient.finishLaunches.set()
        server = self._buildFlowServerWithAdmission(
            executor_control_client=executorClient,
            startJobOperatorReadyPollIntervalSeconds=0.1,
            # Short enough that the assertion below is about the bound and not
            # about how long the suite is willing to wait.
            cleanupCancellationDeferralSeconds=0.2,
        )

        async def _async_release() -> None:
            await server._async_releaseJobIdentities(jobId)

        opnetClient = _SiblingGatedOpNetClient(
            self._opnet_manager_client,
            releaseOn=replacementNodeName,
            release=_async_release,
            holdFailureOf=f"{siblingOperator}-0-attempt-1",
            failureGate=executorClient.heldDestroyEntered,
            statusPlanByPhysicalName={
                f"{interruptedOperator}-0-attempt-1": [
                    _PlannedNodeStatus(status=opnet_types_pb2.LAUNCH_FAILED)
                ],
                f"{siblingOperator}-0-attempt-1": [
                    _PlannedNodeStatus(status=opnet_types_pb2.LAUNCH_FAILED)
                ],
            },
        )
        server._opnet_manager_client = opnetClient

        jobId = uuid.UUID(
            await self._async_submit(
                server=server,
                dag=dag,
                capability_token=self._mintTokenFor(dag, token_id=tokenId),
                startup_policy=flow_server_pb2.StartupPolicy(
                    max_concurrent_launches=2,
                    max_concurrent_replacements=2,
                    max_concurrent_executor_destroys=2,
                    max_concurrent_node_deletes=2,
                    max_launch_attempts=2,
                    replacement_backoff_ms=0,
                ),
            )
        )
        self.assertEqual(
            await server.async_createFlowJob(jobId),
            flow_server_pb2.JOB_STATUS_CREATED,
        )

        with flow_server_test_module._captureFlowServerLogs() as captureHandler:
            with self.assertRaises(GRPCError) as caught:
                # The same 120s deadline every other test in this file uses,
                # against a 0.2s deferral: an unbounded wait would sit here
                # until the held `Destroy` is released, which this test never
                # does before this point.
                await asyncio.wait_for(
                    self._async_callStartJob(server=server, jobId=jobId), 120.0
                )

        self.assertEqual(caught.exception.status, Status.FAILED_PRECONDITION)
        self.assertTrue(
            executorClient.heldDestroyEntered.is_set(),
            "the interrupted operator never reached its spin-down",
        )
        deferralExpiredMessages = [
            record.getMessage()
            for record in captureHandler.records
            if record.levelno == logging.WARNING
            and "letting the cancellation through" in record.getMessage()
        ]
        self.assertEqual(
            len(deferralExpiredMessages),
            1,
            f"expected exactly one deferral-expiry warning, got "
            f"{deferralExpiredMessages}",
        )
        self.assertIn(
            f"operator_name={interruptedOperator}", deferralExpiredMessages[0]
        )

        replacementExecutorId = executorClient.executorIdByName[replacementNodeName]
        self.assertNotIn(
            replacementExecutorId,
            executorClient.destroyedExecutorIds,
            f"the held Destroy answered, so the caller was never released "
            f"early: destroyed={executorClient.destroyedExecutorIds}",
        )

        # The detached cleanup is held by the server, not by the event loop
        # alone: `async_close` has something to wait on, and the task cannot be
        # collected mid-destroy.
        self.assertEqual(
            len(server._detachedCleanups),
            1,
            f"the detached cleanup was not retained: {server._detachedCleanups}",
        )

        # ... and `async_close` -- the call `flow_server_main` makes on the way
        # down, before it closes the channels this destroy is still using --
        # waits on it. The peer is still hung here, so the wait has to end on
        # the deferral bound rather than on the destroy, and say what it left
        # running: a shutdown that silently walked away from an in-flight
        # destroy is the leak this whole path exists to make visible.
        with flow_server_test_module._captureFlowServerLogs() as closeHandler:
            await asyncio.wait_for(server.async_close(), 30)
        drainWarnings = [
            record.getMessage()
            for record in closeHandler.records
            if record.levelno == logging.WARNING
            and "detached cleanup(s) still running" in record.getMessage()
        ]
        self.assertEqual(
            drainWarnings,
            ["closing with 1 detached cleanup(s) still running"],
            f"expected the drain to report the cleanup it left running, got "
            f"{drainWarnings}",
        )

        # The cleanup was left running, not abandoned: once the peer answers,
        # the destroy this spin-down exists to issue still goes out.
        releaseHeldDestroy.set()
        await asyncio.wait_for(
            self._async_waitForDestroy(executorClient, replacementExecutorId), 30
        )
        # ... and it takes itself out of the retained set when it lands, so the
        # set tracks what is still running rather than growing per cleanup.
        await asyncio.wait_for(
            self._async_waitForDetachedCleanupsToDrain(server), 30
        )

        # The other side of the drain: with the destroy already released and
        # the cleanup finished, closing again waits on nothing and reports
        # nothing. Without this phase the warning above would still pass
        # against a drain that warns unconditionally.
        with flow_server_test_module._captureFlowServerLogs() as quietCloseHandler:
            await asyncio.wait_for(server.async_close(), 30)
        self.assertEqual(
            [
                record.getMessage()
                for record in quietCloseHandler.records
                if record.levelno == logging.WARNING
                and "detached cleanup(s) still running" in record.getMessage()
            ],
            [],
        )

    async def _async_waitForDetachedCleanupsToDrain(self, server) -> None:
        while server._detachedCleanups:
            await asyncio.sleep(0.01)

    async def _async_waitForDestroy(self, executorClient, executorId: str) -> None:
        """Poll the fake until the detached spin-down's `Destroy` has landed.

        A poll rather than an event because the recording is the fake's own,
        and the interval decides nothing: the bound is the `wait_for` around
        the call, and the assertion is that the destroy arrives at all.
        """
        while executorId not in executorClient.destroyedExecutorIds:
            await asyncio.sleep(0.01)

    async def test_aPersistThatCommittedIsNotReadAsAnOrphanedExecutor(self) -> None:
        """A COMMIT that lands and then fails must not destroy a referenced executor.

        `_async_createExecutorForMaterializedLogicalInstance` creates executor E
        and then writes the row that names it. If that write raises, the old
        code destroyed E on the reasoning that no row would ever name it. That
        reasoning does not survive a connection-class fault at COMMIT: the
        database applied the transaction, the row *does* name E, and destroying
        it is unrecoverable -- the retry sees a materialized row, skips the
        backfill that would have made a replacement, and the fan-out launches an
        executor that no longer exists.

        Everything here is real: the real flow database, the real create path,
        the real executor control service behind the recording client. The only
        thing injected is the failure itself, at the one place it happens --
        `AsyncSession.commit`, after the real commit returned.

        Two phases, because there are two ways not to destroy:

        1. one failing commit -- the guard re-reads the row, finds E, and skips;
        2. two failing commits -- the guard's own re-read fails, so whether the
           row names E is unknown and E is left alone. Leaking an executor is
           recoverable by the orphan sweep; destroying a referenced one is not.
        """
        await self.async_useHarness()
        executorClient = _OrderRecordingBlockingLaunchClient(
            self._executor_control_client
        )
        executorClient.finishLaunches.set()
        server = self._buildFlowServerWithAdmission(
            executor_control_client=executorClient,
        )
        dag = self._buildAdmissibleDag()
        jobId = uuid.UUID(
            await self._async_submit(
                server=server, dag=dag, capability_token=self._mintTokenFor(dag)
            )
        )
        self.assertEqual(
            await server.async_createFlowJob(jobId),
            flow_server_pb2.JOB_STATUS_CREATED,
        )
        instances = await server._async_loadMaterializedInstancesForJob(jobId)
        self.assertTrue(instances, "the create loop materialized no instances")
        slotKey, instance = sorted(
            instances.items(), key=lambda item: item[0].operatorName
        )[0]

        failingSessionMaker = async_sessionmaker(
            self.engine,
            expire_on_commit=False,
            class_=_CommitAppliesThenFailsSession,
        )
        realSessionMaker = server._session_maker

        for failingCommits, why in ((1, "the row names it"), (2, "the re-read failed")):
            with self.subTest(failing_commits=failingCommits):
                createdBefore = len(executorClient.createdExecutorIds)
                server._session_maker = failingSessionMaker
                _CommitAppliesThenFailsSession.arm(failingCommits)
                try:
                    with self.assertRaises(OperationalError):
                        await server._async_createExecutorForMaterializedLogicalInstance(
                            jobId=jobId,
                            loggingAppId="job-admission-integration-test",
                            materializedInstance=instance,
                        )
                finally:
                    server._session_maker = realSessionMaker
                self.assertEqual(
                    _CommitAppliesThenFailsSession.failedCommits,
                    failingCommits,
                    "the injected failure did not fire the expected number of times",
                )

                self.assertGreater(
                    len(executorClient.createdExecutorIds),
                    createdBefore,
                    "no executor was created, so there is nothing to orphan",
                )
                createdExecutorId = executorClient.createdExecutorIds[-1]
                self.assertNotIn(
                    createdExecutorId,
                    executorClient.destroyedExecutorIds,
                    f"executor {createdExecutorId} was destroyed although "
                    f"{why}: destroyed={executorClient.destroyedExecutorIds}",
                )

                # Read back through a healthy session: the committed row is what
                # the retry will see, and it names the executor just created.
                reloaded = (
                    await server._async_loadMaterializedInstancesForJob(jobId)
                )[slotKey]
                self.assertEqual(str(reloaded.executorId), createdExecutorId)

    async def _async_waitUntil(self, predicate, *, timeout: float = 60.0) -> None:
        """Poll `predicate` until it holds, or fail the test.

        Used where the condition is a state Flow Server passes through rather
        than something it announces. A fixed sleep would either be flaky or be
        long enough to hide the very interleaving under test.
        """
        deadline = time.monotonic() + timeout
        while not predicate():
            if time.monotonic() >= deadline:
                self.fail(f"condition was not reached within {timeout}s")
            await asyncio.sleep(0.01)

    async def _async_attemptOneLaunch(self, *, server, jobId: uuid.UUID, dag) -> None:
        """One operator launch, with the arguments `StartJob` passes.

        Called directly because the point is a launch attempt made *after* the
        job ended, which `StartJob` will not make on its own: the arguments are
        the ones the fan-out builds -- the operator out of the stored graph, the
        `braft` substrate, the job's own startup policy, and fresh node and
        executor ids as `str`, which is what `_async_launchSingleOperator` is
        given for every real launch.
        """
        await server._async_launchSingleOperator(
            jobId=jobId,
            sidecarJobId=uuid.uuid4(),
            starterId=uuid.uuid4(),
            operatorName=dag.operators[0].name,
            nodeId=str(uuid.uuid4()),
            executorId=str(uuid.uuid4()),
            operator=dag.operators[0],
            dag=dag,
            substrate="braft",
            enableDebug=False,
            startupPolicy=await server._async_resolveStartupPolicy(jobId),
        )

    async def _async_drainTask(self, task: asyncio.Task) -> None:
        """Never leave a task behind, however the test ended."""
        if not task.done():
            task.cancel()
        await asyncio.gather(task, return_exceptions=True)

    async def test_aFailedReleaseIsReclaimedByTheNextReportLiveJobs(self) -> None:
        """The reconciliation path, with the release genuinely broken.

        `ReleaseJob` is made to raise on a subclass of the real client; every
        other RPC still goes over the wire. So the reference is really admitted,
        really orphaned by the failed release, and really dropped by a
        `ReportLiveJobs` that a restarted Flow Server would make -- with the
        job now terminal and therefore absent from the live set.

        The reconciliation grace window is set to zero because it is not what
        this test is about: at the deployed 300 seconds the orphan is spared
        for five real minutes, and the only thing a test could do about that is
        sleep. The window has its own test, on the Security Controller side.
        """
        await self.async_useHarness(reconciliationGraceSeconds=0)
        tokenId = uuid.uuid4()
        dag = self._buildAdmissibleDag()
        failingClient = self._buildSecurityControllerClient(
            clientClass=_ReleaseFailingSecurityControllerClient
        )
        self.addAsyncCleanup(failingClient.async_close)
        server = self._buildFlowServerWithAdmission(
            securityControllerClient=failingClient
        )

        jobId = uuid.UUID(
            await self._async_submit(
                server=server,
                dag=dag,
                capability_token=self._mintTokenFor(dag, token_id=tokenId),
            )
        )
        await server._async_markJobFailed(jobId, reason="test failure")

        # The release was attempted and it failed, so the reference survives.
        self.assertGreaterEqual(failingClient.releaseAttempts, 1)
        self.assertEqual(await self._async_getStatus(jobId), "FAILED")
        self.assertTrue(
            await self.harness.async_hasReference(
                capability_token_id=tokenId, principal=self.defaultIdentity
            )
        )

        # A restart: a healthy Flow Server reports its live set, which no longer
        # contains this job, and the Security Controller reclaims it.
        restarted = self._buildFlowServerWithAdmission()
        released = await restarted.async_reportLiveJobsOnce()

        self.assertIn(tokenId, released)
        self.assertFalse(
            await self.harness.async_hasReference(
                capability_token_id=tokenId, principal=self.defaultIdentity
            )
        )

    async def test_reportLiveJobsKeepsARunningJobsReference(self) -> None:
        """The other half: reconciliation must not release a live job."""
        await self.async_useHarness()
        tokenId = uuid.uuid4()
        dag = self._buildAdmissibleDag()
        server = self._buildFlowServerWithAdmission()

        await self._async_submit(
            server=server,
            dag=dag,
            capability_token=self._mintTokenFor(dag, token_id=tokenId),
        )

        released = await server.async_reportLiveJobsOnce()

        self.assertNotIn(tokenId, released)
        self.assertTrue(
            await self.harness.async_hasReference(
                capability_token_id=tokenId, principal=self.defaultIdentity
            )
        )

    # -------------------------------------------------- outages and bad input

    async def test_anEmptyCapabilityTokenIsRefusedInIdentityMode(self) -> None:
        """No token at all, against a cluster that admits jobs.

        Reachable without any client cooperation: the token is a field on the
        wire, so an empty one is a submission that can arrive whatever `lumectl`
        does locally. That makes the server the only thing standing between an
        unauthenticated submission and an admitted job, and this is where that
        is checked -- against the real admitter, which is what decides it. No
        claim is made here about what any client sends; a client-side refusal is
        a convenience, and this is the check that has to hold without one.

        `PERMISSION_DENIED` and no job row: a refused submission must not leave
        one behind for a retry to find and start.
        """
        await self.async_useHarness()
        server = self._buildFlowServerWithAdmission()
        # Before and after, not an absolute count: an empty token carries no
        # `jti` to count by and the job id is the database's, so there is no
        # key on either side to look a row up with. What must hold is that the
        # refusal added nothing for a retry to find and start.
        rowsBefore = await self._async_totalJobRowCount()

        with self.assertRaises(GRPCError) as caught:
            await self._async_submit(
                server=server,
                dag=self._buildAdmissibleDag(),
                capability_token="",
            )
        self.assertEqual(caught.exception.status, Status.PERMISSION_DENIED)
        self.assertEqual(await self._async_totalJobRowCount(), rowsBefore)

    async def test_aSecurityControllerOutageDefersStartJobInsteadOfFailingIt(
        self,
    ) -> None:
        """The controller goes away between submission and StartJob.

        The failure this pins is a job killed by somebody else's rolling
        restart. Identity placement is resolved inside the launch fan-out, and
        every error out of that fan-out used to be terminal: a Security
        Controller that was down for the seconds a `StartJob` took marked the
        job FAILED and tore its resources down, permanently, over an outage
        that said nothing about the job.

        What must happen instead is what the launch-settings gate already does
        for an unreachable config service -- `UNAVAILABLE` to the caller and the
        job left exactly as it was, so the `CreateLoop` or the submitter starts
        it when the controller comes back. All of it is asserted, because the
        status alone would also be produced by a path that failed the job and
        then reported the outage.
        """
        await self.async_useHarness()
        tokenId = uuid.uuid4()
        dag = self._buildAdmissibleDag()
        executorClient = _RecordingExecutorControlClient(
            self._executor_control_client
        )
        server = self._buildFlowServerWithAdmission(
            executor_control_client=executorClient,
            opnet_manager_client=_StatefulOpNetManagerClient(
                self._opnet_manager_client
            ),
        )

        jobId = uuid.UUID(
            await self._async_submit(
                server=server,
                dag=dag,
                capability_token=self._mintTokenFor(dag, token_id=tokenId),
            )
        )
        self.assertEqual(
            await server.async_createFlowJob(jobId),
            flow_server_pb2.JOB_STATUS_CREATED,
        )
        statusBefore = await self._async_jobStatus(jobId)
        self.assertEqual(statusBefore, "CREATED")

        await self.harness.async_stopServer()
        with self.assertRaises(GRPCError) as caught:
            await self._async_callStartJob(server=server, jobId=jobId)
        self.assertEqual(caught.exception.status, Status.UNAVAILABLE)

        # Unchanged, and not torn down: same status, no launch attempted, and
        # the identity reference the job still holds is still there.
        self.assertEqual(await self._async_jobStatus(jobId), statusBefore)
        self.assertEqual(executorClient.launchRequests, [])
        self.assertTrue(
            await self.harness.async_hasReference(
                capability_token_id=tokenId, principal=self.defaultIdentity
            )
        )

        # And the job starts once the Security Controller is back, on the same
        # admission, with no resubmission.
        await self.harness.async_startServer()
        await self._async_callStartJob(server=server, jobId=jobId)
        self.assertTrue(executorClient.launchRequests)
        expectedNamespace = await self.harness.async_namespaceFor(
            self.defaultIdentity
        )
        for request in executorClient.launchRequests:
            self.assertEqual(
                request.workload.kubernetes_placement.identity_namespace,
                expectedNamespace,
            )

    async def test_aFailedTerminalWriteKeepsTheJobsIdentityReference(
        self,
    ) -> None:
        """A live row must keep its admission.

        `_async_markJobFailed` released the job's identities whether or not the
        FAILED write landed. A write that did not land leaves a row that is
        still live -- something retries it, or reconciliation finds it running
        -- and releasing its references drops the identity out from under a job
        that is not over: the namespace can be torn down and the next launch
        lands nowhere, or worse, `ResolveServiceAccount` refuses an operator of
        a job that was never failed.

        The write is broken through the fixture's own session seam with a real
        `DBAPIError`, which is the exception the production code catches.
        """
        await self.async_useHarness()
        tokenId = uuid.uuid4()
        dag = self._buildAdmissibleDag()
        server = self._buildFlowServerWithAdmission()

        jobId = uuid.UUID(
            await self._async_submit(
                server=server,
                dag=dag,
                capability_token=self._mintTokenFor(dag, token_id=tokenId),
            )
        )
        self.assertTrue(
            await self.harness.async_hasReference(
                capability_token_id=tokenId, principal=self.defaultIdentity
            )
        )
        statusBefore = await self._async_jobStatus(jobId)

        def _should_raise(statement) -> bool:
            return statement.__visit_name__ == "update" and (
                self._statementTargetsFlowJobs(statement)
            )

        with self._patchAsyncSessionExecute(_should_raise):
            await server._async_markJobFailed(jobId, reason="write fails")

        # The write did not land, so the job is where submission left it ...
        self.assertEqual(await self._async_jobStatus(jobId), statusBefore)
        # ... and it still holds its identity.
        self.assertTrue(
            await self.harness.async_hasReference(
                capability_token_id=tokenId, principal=self.defaultIdentity
            )
        )

        # The same call with a working database does release it, so the test
        # above is about the failed write and not about a release that never
        # happens.
        await server._async_markJobFailed(jobId, reason="write succeeds")
        self.assertEqual(await self._async_jobStatus(jobId), "FAILED")
        self.assertFalse(
            await self.harness.async_hasReference(
                capability_token_id=tokenId, principal=self.defaultIdentity
            )
        )

    def _statementTargetsFlowJobs(self, statement) -> bool:
        return "tab_flow_jobs" in str(statement)

    async def _async_jobStatus(self, job_id: uuid.UUID) -> str:
        async with self.Session() as session:
            return (
                await session.execute(
                    select(TabFlowJobs.status).where(TabFlowJobs.id == job_id)
                )
            ).scalar_one()

    async def test_aMidFanOutOutageLeavesLaunchedOperatorsAndResumesOnRetry(
        self,
    ) -> None:
        """The controller goes away with one operator already launched.

        The gate before the fan-out only covers an outage that has already
        started. An outage that begins *during* the fan-out reaches the launch
        path, and what that path must do with the operators it has already
        launched is the whole question here.

        It leaves them running. They are healthy -- what failed is identity
        resolution for the operators still to come -- and their node and
        executor ids are on the instance rows, so `_async_loadStartJobLaunchPlan`
        hands the retry the same slots back rather than materializing new ones.
        The retry then re-issues `Launch` for *every* slot, the placed one
        included; that is not wasted work, because the executor answers a
        `Launch` on a slot it has already reconciled by adopting the existing
        object at `RECONCILE_OBSERVED` instead of creating a second one.
        Adoption itself is the Kubernetes executor's own contract and is
        covered there, by
        `kubernetes_executor_test.LaunchTests.test_launchAtObservedAdoptsAMatchingObject`;
        what is asserted here is that the retry re-launches the placed slot
        against the same executor id, which is the input adoption needs.

        Tearing them down instead was tried and withdrawn: a spin-down that
        fails or is cancelled leaves a job that can never start, it creates
        nodes and executors outside the launch gate, and it charges every
        slot's launch-attempt budget on each outage.

        So the five things asserted are the five a wrong branch gets wrong: the
        launched operator's executor is *not* destroyed, the job is still
        `CREATED` with its claim given back and its identity reference intact,
        the retry finds the same executor id and the same attempt number in that
        slot rather than a replacement, the retry's `Launch` for that slot
        carries that same executor id, and the job really starts once the
        controller is back.

        `max_concurrent_launches=1` is what makes "already launched" true rather
        than likely: the second operator does not begin until the first has
        launched and gone ready, which is after the outage has been injected.
        """
        harness = await self.async_useHarness()
        tokenId = uuid.uuid4()
        dag = self._buildAdmissibleDag()
        executorClient = _OutageAfterFirstLaunchExecutorControlClient(
            self._executor_control_client,
            async_onFirstLaunch=harness.async_stopServer,
        )
        opnetClient = _StatefulOpNetManagerClient(self._opnet_manager_client)
        server = self._buildFlowServerWithAdmission(
            executor_control_client=executorClient,
            opnet_manager_client=opnetClient,
            # The second operator's resolve meets a stopped controller; with no
            # readiness budget left the very first failure is the outage, so the
            # test does not wait one out.
            identityReadyTimeoutSeconds=0.0,
            identityReadyPollIntervalSeconds=0.0,
        )

        jobId = uuid.UUID(
            await self._async_submit(
                server=server,
                dag=dag,
                capability_token=self._mintTokenFor(dag, token_id=tokenId),
                startup_policy=flow_server_pb2.StartupPolicy(
                    max_concurrent_launches=1
                ),
            )
        )
        self.assertEqual(
            await server.async_createFlowJob(jobId),
            flow_server_pb2.JOB_STATUS_CREATED,
        )

        with self.assertRaises(GRPCError) as caught:
            await self._async_callStartJob(server=server, jobId=jobId)
        self.assertEqual(caught.exception.status, Status.UNAVAILABLE)

        # Exactly one operator launched, and it is still running: nothing this
        # attempt started was torn down.
        self.assertEqual(len(executorClient.launchRequests), 1)
        launchedExecutorId = executorClient.launchRequests[0].executor_id
        self.assertEqual(executorClient.destroyedExecutorIds, [])

        # The slot that launched is unchanged in the database -- same executor,
        # same node, same attempt -- which is what makes the retry a resumption
        # and not a second launch of the same logical instance.
        instancesAfterOutage = await server._async_loadMaterializedInstancesForJob(
            jobId
        )
        launchedSlot = next(
            slotKey
            for slotKey, instance in instancesAfterOutage.items()
            if str(instance.executorId) == launchedExecutorId
        )
        placedInstance = instancesAfterOutage[launchedSlot]

        # The job is untouched apart from the claim, which is back: still
        # `CREATED`, still admitted, and startable by the next attempt without
        # waiting the lease out.
        self.assertEqual(await self._async_jobStatus(jobId), "CREATED")
        self.assertIsNone(await self._async_jobStarterId(jobId))
        self.assertTrue(
            await harness.async_hasReference(
                capability_token_id=tokenId, principal=self.defaultIdentity
            )
        )

        # And it starts on the same admission once the controller is back.
        await harness.async_startServer()
        await self._async_callStartJob(server=server, jobId=jobId)
        self.assertEqual(await self._async_jobStatus(jobId), "STARTED")

        instancesAfterRetry = await server._async_loadMaterializedInstancesForJob(
            jobId
        )
        resumedInstance = instancesAfterRetry[launchedSlot]
        self.assertEqual(resumedInstance.executorId, placedInstance.executorId)
        self.assertEqual(resumedInstance.nodeId, placedInstance.nodeId)
        self.assertEqual(resumedInstance.attempt, placedInstance.attempt)
        # One instance per operator, so the retry materialized nothing new.
        self.assertEqual(len(instancesAfterRetry), len(dag.operators))
        # And the retry really did re-issue `Launch` for the placed slot,
        # against the id it was already running under. That is the input
        # adoption needs: same executor, same Deployment identity, so the
        # executor observes and adopts rather than creating a second object.
        retryLaunchRequests = executorClient.launchRequests[1:]
        self.assertEqual(
            [request.executor_id for request in retryLaunchRequests].count(
                launchedExecutorId
            ),
            1,
        )
        self.assertEqual(
            {str(instance.executorId) for instance in instancesAfterRetry.values()}
            & {launchedExecutorId},
            {launchedExecutorId},
        )

    async def _async_loadSlot(self, *, server, jobId: uuid.UUID, slotKey):
        """The slot's row, or `None` while it does not exist.

        `None` is a real state, not an error: `tab_operator_instances` cascades
        from `tab_executors` and `tab_nodes`, so a slot has no row at all
        between the moment its teardown deletes the old executor and the moment
        its replacement is inserted.
        """
        instances = await server._async_loadMaterializedInstancesForJob(jobId)
        return instances.get(slotKey)

    async def _async_awaitSlotState(
        self, *, server, jobId: uuid.UUID, slotKey, state: str, timeoutSeconds: float
    ):
        """Poll the slot row until it reaches `state`, or fail with what it holds."""
        deadline = asyncio.get_running_loop().time() + timeoutSeconds
        instance = await self._async_loadSlot(server=server, jobId=jobId, slotKey=slotKey)
        while instance is None or instance.state != state:
            if asyncio.get_running_loop().time() >= deadline:
                self.fail(
                    f"slot {slotKey.operatorName}[{slotKey.slotIndex}] never reached "
                    f"{state}: {instance}"
                )
            await asyncio.sleep(0.05)
            instance = await self._async_loadSlot(
                server=server, jobId=jobId, slotKey=slotKey
            )
        return instance

    async def test_aCancelledReplacementStillLeavesAConsistentSlot(self) -> None:
        """Cancellation must not stop a replacement half-way.

        The launch fan-out cancels its sibling tasks the moment one of them
        fails, and `StartJob` is a handler whose task dies with the RPC, so a
        cancellation landing between "persist `DELETING` with the old ids" and
        "spin the replacement up" is an ordinary event rather than a rare one.
        The row it leaves behind names a destroyed executor.

        `asyncio.shield` around the persist-destroy-spin-up unit is what closes
        that window. The cancellation still reaches the caller -- asserted
        below, because a shield that swallowed it would leave the fan-out
        waiting on work it had given up on -- while the unit itself runs to
        completion.

        The cancellation is placed inside the unit rather than near it: the
        real `Destroy` is held open on an event, the row is read *while it is
        inconsistent* to prove the test is really in that window, and only then
        is the task cancelled. `DeleteNodes` is held as well: it runs beside
        `Destroy`, and the node row it deletes takes the slot row with it.
        """
        await self.async_useHarness()
        dag = self._buildAdmissibleDag()
        executorClient = _GatedDestroyExecutorControlClient(
            self._executor_control_client
        )
        opnetClient = _GatedDeleteNodesOpNetManagerClient(self._opnet_manager_client)
        # A failed assertion must not leave teardown waiting on a held call.
        self.addCleanup(executorClient.destroyReleased.set)
        self.addCleanup(opnetClient.deleteReleased.set)
        server = self._buildFlowServerWithAdmission(
            executor_control_client=executorClient,
            opnet_manager_client=opnetClient,
        )

        jobId = uuid.UUID(
            await self._async_submit(
                server=server,
                dag=dag,
                capability_token=self._mintTokenFor(dag),
            )
        )
        self.assertEqual(
            await server.async_createFlowJob(jobId),
            flow_server_pb2.JOB_STATUS_CREATED,
        )

        instancesBefore = await server._async_loadMaterializedInstancesForJob(jobId)
        slotKey = sorted(
            instancesBefore, key=lambda key: (key.operatorName, key.slotIndex)
        )[0]
        replacedInstance = instancesBefore[slotKey]
        desiredSpec = await server._async_buildDesiredSpecForMaterializedInstance(
            materializedInstance=replacedInstance,
            kvStores=(),
            nextAttempt=replacedInstance.attempt + 1,
        )

        replacement = asyncio.create_task(
            server._async_replaceLogicalInstance(
                jobId=jobId,
                loggingAppId=str(jobId),
                desiredInstance=desiredSpec,
                materializedInstance=replacedInstance,
            )
        )
        await asyncio.wait_for(executorClient.destroyEntered.wait(), timeout=30.0)
        await asyncio.wait_for(opnetClient.deleteEntered.wait(), timeout=30.0)

        # In the window: the row already says `DELETING` and still names the
        # executor that is being destroyed.
        midFlight = await self._async_loadSlot(
            server=server, jobId=jobId, slotKey=slotKey
        )
        self.assertEqual(midFlight.state, "DELETING")
        self.assertEqual(midFlight.executorId, replacedInstance.executorId)

        replacement.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await replacement
        executorClient.destroyReleased.set()
        opnetClient.deleteReleased.set()

        rebuilt = await self._async_awaitSlotState(
            server=server,
            jobId=jobId,
            slotKey=slotKey,
            state="READY_TO_LAUNCH",
            timeoutSeconds=30.0,
        )
        self.assertNotEqual(rebuilt.executorId, replacedInstance.executorId)
        self.assertNotEqual(rebuilt.nodeId, replacedInstance.nodeId)
        self.assertEqual(rebuilt.attempt, replacedInstance.attempt + 1)
        # The destroy really happened, once, for the old executor.
        self.assertEqual(
            executorClient.destroyedExecutorIds, [str(replacedInstance.executorId)]
        )

    async def test_anUntypedProbeFailureGivesTheClaimBackAndIsINTERNAL(
        self,
    ) -> None:
        """The probe raises something untyped; the claim must not be held.

        The claim release used to hang off `except GRPCError`, which is only
        the probe's own typed refusal. Anything else -- a transport error the
        client did not wrap, and later a `DBAPIError` from the row the probe
        reads -- escaped untyped: the lease stayed held for its full duration,
        so the next `StartJob` could not claim the job for minutes, and the
        submitter saw `UNKNOWN` rather than a status it can act on.

        Nothing was launched, so this is the same "made no progress" case the
        typed branch covers, and it is asserted the same way: claim back, job
        still `CREATED` and still admitted, no launch.
        """
        harness = await self.async_useHarness()
        failingClient = self._buildSecurityControllerClient(
            clientClass=_ProbeFailingSecurityControllerClient
        )
        self.addAsyncCleanup(failingClient.async_close)
        tokenId = uuid.uuid4()
        dag = self._buildAdmissibleDag()
        executorClient = _RecordingExecutorControlClient(
            self._executor_control_client
        )
        server = self._buildFlowServerWithAdmission()
        # A second Flow Server over the same database, wired to the failing
        # client. Submission goes through the working one, so the job really is
        # admitted and the failure below is the probe's alone.
        startingServer = self._buildFlowServerWithAdmission(
            securityControllerClient=failingClient,
            executor_control_client=executorClient,
        )

        jobId = uuid.UUID(
            await self._async_submit(
                server=server,
                dag=dag,
                capability_token=self._mintTokenFor(dag, token_id=tokenId),
            )
        )
        self.assertEqual(
            await server.async_createFlowJob(jobId),
            flow_server_pb2.JOB_STATUS_CREATED,
        )

        with self.assertRaises(GRPCError) as caught:
            await self._async_callStartJob(server=startingServer, jobId=jobId)
        self.assertEqual(caught.exception.status, Status.INTERNAL)
        self.assertEqual(failingClient.resolveAttempts, 1)

        self.assertEqual(executorClient.launchRequests, [])
        self.assertEqual(await self._async_jobStatus(jobId), "CREATED")
        self.assertIsNone(await self._async_jobStarterId(jobId))
        self.assertTrue(
            await harness.async_hasReference(
                capability_token_id=tokenId, principal=self.defaultIdentity
            )
        )

    async def test_reconciliationSparesASubmissionWhoseInsertIsStillInFlight(
        self,
    ) -> None:
        """The window between `AdmitJob` and the job row committing.

        `SubmitJob` admits before it inserts, so there is an interval in which
        the Security Controller holds references for a job the flow database
        cannot show. A reconciliation whose listing runs inside that interval
        used to report the admission as dead: the references were released, the
        insert then succeeded, and the job's first launch could not resolve its
        identity.

        Held open at the real seam -- one real session from the real maker,
        stopped in `__aenter__` -- so the reconciliation below runs at exactly
        the moment the row does not exist. The grace window is set to zero, so
        nothing here is spared by it: what keeps the references is the in-flight
        set alone, which is what this test is for.
        """
        harness = await self.async_useHarness(reconciliationGraceSeconds=0)
        tokenId = uuid.uuid4()
        dag = self._buildAdmissibleDag()
        executorClient = _RecordingExecutorControlClient(
            self._executor_control_client
        )
        sessions = _BlockingSessionMaker(self.Session)
        server = self._buildFlowServerWithAdmission(
            executor_control_client=executorClient,
            opnet_manager_client=_StatefulOpNetManagerClient(
                self._opnet_manager_client
            ),
            session_maker=sessions,
        )

        sessions.arm()
        submission = asyncio.create_task(
            self._async_submit(
                server=server,
                dag=dag,
                capability_token=self._mintTokenFor(dag, token_id=tokenId),
            )
        )
        self.addAsyncCleanup(self._async_drainTask, submission)
        await asyncio.wait_for(
            sessions.entered.wait(), timeout=_SUBMISSION_WINDOW_SECONDS
        )

        # The admission has happened and the row has not: this is the state the
        # bug was about, asserted rather than assumed.
        self.assertEqual(await self._async_jobRowCountForToken(tokenId), 0)
        self.assertTrue(
            await harness.async_hasReference(
                capability_token_id=tokenId, principal=self.defaultIdentity
            )
        )

        released = await server.async_reportLiveJobsOnce()

        self.assertNotIn(tokenId, released)
        self.assertTrue(
            await harness.async_hasReference(
                capability_token_id=tokenId, principal=self.defaultIdentity
            )
        )

        # And the submission it was racing goes on to produce a job that
        # launches: the references are not merely present, they still answer
        # `ResolveServiceAccount` for the identity the launch needs.
        sessions.mayProceed.set()
        jobId = uuid.UUID(
            await asyncio.wait_for(submission, timeout=_SUBMISSION_WINDOW_SECONDS)
        )
        self.assertEqual(
            await server.async_createFlowJob(jobId),
            flow_server_pb2.JOB_STATUS_CREATED,
        )
        await self._async_callStartJob(server=server, jobId=jobId)

        self.assertTrue(executorClient.launchRequests)
        expectedNamespace = await harness.async_namespaceFor(self.defaultIdentity)
        for request in executorClient.launchRequests:
            self.assertEqual(
                request.workload.kubernetes_placement.identity_namespace,
                expectedNamespace,
            )
        self.assertEqual(server._inFlightAdmissions, set())

    async def test_anInsertThatFailsAfterAdmissionReleasesTheAdmission(self) -> None:
        """Admitted, then no row: the admission is handed back at once.

        Reconciliation would eventually reclaim it, but only after the grace
        window, and until then the identity's namespace is pinned alive for a
        job that does not exist. So `SubmitJob` releases it on the way out --
        once, for the token it was just admitted under -- and the submitter
        still gets the database error as the reason.
        """
        harness = await self.async_useHarness()
        tokenId = uuid.uuid4()
        dag = self._buildAdmissibleDag()
        releaseCounting = self._buildSecurityControllerClient(
            clientClass=_ReleaseCountingSecurityControllerClient
        )
        self.addAsyncCleanup(releaseCounting.async_close)
        sessions = _InsertFailingSessionMaker(self.Session)
        server = self._buildFlowServerWithAdmission(
            securityControllerClient=releaseCounting, session_maker=sessions
        )

        sessions.arm()
        with self.assertRaises(GRPCError) as caught:
            await self._async_submit(
                server=server,
                dag=dag,
                capability_token=self._mintTokenFor(dag, token_id=tokenId),
            )

        self.assertEqual(caught.exception.status, Status.INTERNAL)
        self.assertEqual(releaseCounting.releasedTokenIds, [tokenId])
        # The Security Controller's own store, not the count: the references
        # are what the release exists to remove.
        self.assertFalse(
            await harness.async_hasReference(
                capability_token_id=tokenId, principal=self.defaultIdentity
            )
        )
        self.assertEqual(await self._async_jobRowCountForToken(tokenId), 0)
        # Nothing is left behind to be reported as live forever.
        self.assertEqual(server._inFlightAdmissions, set())

    async def test_aCancelledInsertLeavesTheAdmissionToReconciliation(self) -> None:
        """A cancelled insert releases nothing, on purpose.

        The in-flight entry is dropped when the insert leaves, whichever way it
        left, and cancellation is one of those ways: the submitter hung up, or
        the server is closing. What is *not* done for a cancellation is the
        release the failure path does, because a cancellation landing anywhere
        near the commit leaves the row's existence unknown, and releasing an
        admission whose row did commit would tear down the identity of a job
        that is about to run. So cancellation is reconciliation's case: a
        committed row is in the next listing, and an uncommitted one is
        returned once the grace window has passed. This test holds the
        cancellation at the real seam -- one real session stopped in
        `__aenter__` -- and pins that nothing is released for it, and that the
        reconciliation running immediately afterwards, at the deployed grace,
        leaves the references alone.
        """
        harness = await self.async_useHarness()
        tokenId = uuid.uuid4()
        dag = self._buildAdmissibleDag()
        releaseCounting = self._buildSecurityControllerClient(
            clientClass=_ReleaseCountingSecurityControllerClient
        )
        self.addAsyncCleanup(releaseCounting.async_close)
        sessions = _BlockingSessionMaker(self.Session)
        server = self._buildFlowServerWithAdmission(
            securityControllerClient=releaseCounting, session_maker=sessions
        )

        sessions.arm()
        submission = asyncio.create_task(
            self._async_submit(
                server=server,
                dag=dag,
                capability_token=self._mintTokenFor(dag, token_id=tokenId),
            )
        )
        self.addAsyncCleanup(self._async_drainTask, submission)
        await asyncio.wait_for(
            sessions.entered.wait(), timeout=_SUBMISSION_WINDOW_SECONDS
        )

        # Admitted, and the row not written: the state the cancellation has to
        # be taken in, asserted rather than assumed.
        self.assertEqual(await self._async_jobRowCountForToken(tokenId), 0)
        self.assertIn(tokenId, server._inFlightAdmissions)

        submission.cancel()
        done, _ = await asyncio.wait(
            [submission], timeout=_SUBMISSION_WINDOW_SECONDS
        )
        self.assertEqual(done, {submission}, "the cancelled submission never ended")
        self.assertTrue(submission.cancelled())

        # The entry is gone -- nothing is reported live forever -- and no
        # `ReleaseJob` was made for it.
        self.assertEqual(server._inFlightAdmissions, set())
        self.assertEqual(releaseCounting.releasedTokenIds, [])
        # The Security Controller's own store, not the count: the references
        # are what a release would have removed.
        self.assertTrue(
            await harness.async_hasReference(
                capability_token_id=tokenId, principal=self.defaultIdentity
            )
        )

        # And reconciliation at the deployed grace, running right after, keeps
        # them: this admission is inside its window.
        released = await server.async_reportLiveJobsOnce()

        self.assertNotIn(tokenId, released)
        self.assertTrue(
            await harness.async_hasReference(
                capability_token_id=tokenId, principal=self.defaultIdentity
            )
        )

    async def test_anIntegrityErrorWithNoRowStillReleasesTheAdmission(self) -> None:
        """The constraint arm when the lookup finds nothing.

        An `IntegrityError` on the insert is read as "a row for this token
        already exists", and the resubmission lookup answers with that row's
        id. It is not always so: a violation of some other constraint takes the
        same arm, the lookup finds no row, and the submitter is told
        `FAILED_PRECONDITION`. That case is an admission with no job and it has
        to be handed back -- so the admission is disowned before the lookup and
        taken back only when the database answers that there is no row; a lookup
        that cannot answer releases nothing.

        The `IntegrityError` is raised by a real session from the real maker,
        armed once, so the lookup that follows it runs against the real
        database and really finds nothing.
        """
        harness = await self.async_useHarness()
        tokenId = uuid.uuid4()
        dag = self._buildAdmissibleDag()
        releaseCounting = self._buildSecurityControllerClient(
            clientClass=_ReleaseCountingSecurityControllerClient
        )
        self.addAsyncCleanup(releaseCounting.async_close)
        sessions = _InsertFailingSessionMaker(
            self.Session, errorClass=IntegrityError
        )
        server = self._buildFlowServerWithAdmission(
            securityControllerClient=releaseCounting, session_maker=sessions
        )

        sessions.arm()
        with self.assertRaises(GRPCError) as caught:
            await self._async_submit(
                server=server,
                dag=dag,
                capability_token=self._mintTokenFor(dag, token_id=tokenId),
            )

        self.assertEqual(caught.exception.status, Status.FAILED_PRECONDITION)
        self.assertEqual(await self._async_jobRowCountForToken(tokenId), 0)
        self.assertEqual(releaseCounting.releasedTokenIds, [tokenId])
        self.assertFalse(
            await harness.async_hasReference(
                capability_token_id=tokenId, principal=self.defaultIdentity
            )
        )
        self.assertEqual(server._inFlightAdmissions, set())

    async def test_aSecondJobUnderAnAppIdInUseIsRefusedNamingNoJob(self) -> None:
        """The app id index refuses a second unfinished job without naming the first.

        The real database raises the violation. The refused submission's
        admission is released, since it has no row, and once the first job is
        cancelled the same app id submits again.
        """
        harness = await self.async_useHarness()
        dag = flow_server_test_module.FlowServerSubmitJobTests._buildSynchronousDag(
            self
        )
        appId = "smoke-test-even-odd"
        releaseCounting = self._buildSecurityControllerClient(
            clientClass=_ReleaseCountingSecurityControllerClient
        )
        self.addAsyncCleanup(releaseCounting.async_close)
        server = self._buildFlowServerWithAdmission(
            securityControllerClient=releaseCounting
        )

        firstJobId = await self._async_submit(
            server=server,
            dag=dag,
            capability_token=self._mintTokenFor(dag),
            app_id=appId,
        )

        refusedTokenId = uuid.uuid4()
        with self.assertRaises(GRPCError) as caught:
            await self._async_submit(
                server=server,
                dag=dag,
                capability_token=self._mintTokenFor(dag, token_id=refusedTokenId),
                app_id=appId,
            )
        self.assertEqual(caught.exception.status, Status.FAILED_PRECONDITION)
        # The refusal names no job (design §9): list, under its capability,
        # is where the holder is shown.
        self.assertEqual(
            caught.exception.message,
            f"app id {appId!r} already has an active job in this cluster",
        )
        self.assertNotIn(firstJobId, caught.exception.message)
        self.assertEqual(await self._async_jobRowCountForToken(refusedTokenId), 0)
        self.assertEqual(releaseCounting.releasedTokenIds, [refusedTokenId])
        self.assertFalse(
            await harness.async_hasReference(
                capability_token_id=refusedTokenId, principal=self.defaultIdentity
            )
        )

        cancelStream = flow_server_test_module._UnaryStream(
            flow_server_pb2.CancelJobRequest(job_id=firstJobId)
        )
        await server.async_cancelJob(cancelStream)
        await server._async_finalizeCancelledJob(uuid.UUID(firstJobId))
        self.assertEqual(
            await self._async_getStatus(uuid.UUID(firstJobId)), "CANCELLED"
        )

        thirdJobId = await self._async_submit(
            server=server,
            dag=dag,
            capability_token=self._mintTokenFor(dag),
            app_id=appId,
        )
        self.assertNotEqual(thirdJobId, firstJobId)
        self.assertEqual(
            await self._async_getStatus(uuid.UUID(thirdJobId)), "SUBMITTED"
        )

    async def test_aReAdmittedTokenWhoseJobHoldsTheAppIdReturnsThatJob(
        self,
    ) -> None:
        """A re-admitted token gets its own job back, not an app id refusal.

        The app id index is older than the token index, so the real database
        reports the app id violation first when both match. The running job
        holds this token, so the answer is that job and nothing is released.
        """
        harness = await self.async_useHarness()
        tokenId = uuid.uuid4()
        dag = flow_server_test_module.FlowServerSubmitJobTests._buildSynchronousDag(
            self
        )
        appId = "smoke-test-even-odd"
        readmittingClient = self._buildSecurityControllerClient(
            clientClass=_ReAdmittingReleaseCountingClient
        )
        self.addAsyncCleanup(readmittingClient.async_close)
        server = self._buildFlowServerWithAdmission(
            securityControllerClient=readmittingClient
        )
        token = self._mintTokenFor(dag, token_id=tokenId)

        first = await self._async_submit(
            server=server, dag=dag, capability_token=token, app_id=appId
        )
        second = await self._async_submit(
            server=server, dag=dag, capability_token=token, app_id=appId
        )

        self.assertEqual(second, first)
        self.assertEqual(readmittingClient.releasedTokenIds, [])
        self.assertEqual(await self._async_jobRowCountForToken(tokenId), 1)
        self.assertTrue(
            await harness.async_hasReference(
                capability_token_id=tokenId, principal=self.defaultIdentity
            )
        )

    async def test_aReAdmittedTokenWhoseAppIdAnotherJobHoldsReturnsItsOwnJob(
        self,
    ) -> None:
        """A re-admitted token gets its own job back even under a busy app id.

        Token T runs a job under app id A. Another token runs a job under app
        id B. T is re-admitted and submitted under B, so the insert conflicts
        on both indexes, and the real database reports the app id index first.
        T already has a job, so the answer is that job and T is not released.
        """
        harness = await self.async_useHarness()
        tokenId = uuid.uuid4()
        dag = flow_server_test_module.FlowServerSubmitJobTests._buildSynchronousDag(
            self
        )
        readmittingClient = self._buildSecurityControllerClient(
            clientClass=_ReAdmittingReleaseCountingClient
        )
        self.addAsyncCleanup(readmittingClient.async_close)
        server = self._buildFlowServerWithAdmission(
            securityControllerClient=readmittingClient
        )
        # The other token goes through a server with the plain client, since
        # the re-admitting client answers every call with T's admission.
        otherServer = self._buildFlowServerWithAdmission()
        token = self._mintTokenFor(dag, token_id=tokenId)

        first = await self._async_submit(
            server=server, dag=dag, capability_token=token, app_id="app-a"
        )
        otherTokenId = uuid.uuid4()
        other = await self._async_submit(
            server=otherServer,
            dag=dag,
            capability_token=self._mintTokenFor(dag, token_id=otherTokenId),
            app_id="app-b",
        )
        second = await self._async_submit(
            server=server, dag=dag, capability_token=token, app_id="app-b"
        )

        self.assertEqual(second, first)
        self.assertNotEqual(other, first)
        self.assertEqual(readmittingClient.releasedTokenIds, [])
        self.assertEqual(await self._async_jobRowCountForToken(tokenId), 1)
        self.assertTrue(
            await harness.async_hasReference(
                capability_token_id=tokenId, principal=self.defaultIdentity
            )
        )

    async def test_aLookupThatCannotAnswerLeavesTheAdmissionToReconciliation(
        self,
    ) -> None:
        """The conflict arm when the lookup itself fails.

        The resubmission lookup is an `await` against the same database that
        just refused the insert, so it can fail for the reason the insert did:
        a dropped connection, an exhausted pool. A failed lookup means "could
        not tell whether this token already has a job", and a job that may
        exist must not have its identity references released -- so the arm
        disowns the admission before it looks, releases nothing when the lookup
        raises, and tells the submitter `UNAVAILABLE`. Reconciliation, with its
        grace window, is what decides the admission's fate from there.

        Both failures are real SQLAlchemy exceptions raised by real sessions
        from the real maker: the insert takes the `IntegrityError` arm, and the
        session the lookup then opens raises `OperationalError`.
        """
        harness = await self.async_useHarness()
        tokenId = uuid.uuid4()
        dag = self._buildAdmissibleDag()
        releaseCounting = self._buildSecurityControllerClient(
            clientClass=_ReleaseCountingSecurityControllerClient
        )
        self.addAsyncCleanup(releaseCounting.async_close)
        sessions = _InsertFailingSessionMaker(
            self.Session,
            errorClass=IntegrityError,
            lookupErrorClass=OperationalError,
        )
        server = self._buildFlowServerWithAdmission(
            securityControllerClient=releaseCounting, session_maker=sessions
        )

        sessions.arm()
        with self.assertRaises(GRPCError) as caught:
            await self._async_submit(
                server=server,
                dag=dag,
                capability_token=self._mintTokenFor(dag, token_id=tokenId),
            )

        self.assertEqual(caught.exception.status, Status.UNAVAILABLE)
        self.assertEqual(releaseCounting.releasedTokenIds, [])
        # The Security Controller's own store, not the count: the references a
        # release would have removed are still there.
        self.assertTrue(
            await harness.async_hasReference(
                capability_token_id=tokenId, principal=self.defaultIdentity
            )
        )
        self.assertEqual(await self._async_jobRowCountForToken(tokenId), 0)
        self.assertEqual(server._inFlightAdmissions, set())

    async def _async_jobStarterId(self, job_id: uuid.UUID):
        async with self.Session() as session:
            return (
                await session.execute(
                    select(TabFlowJobs.job_starter_id).where(
                        TabFlowJobs.id == job_id
                    )
                )
            ).scalar_one()

    # ----------------------------------------- the bearer this Pod cannot get

    def _buildColdIdentityClient(self):
        """A real client whose projected token file can be made to vanish.

        The bearer is read from the file on every call, so removing it is the
        outage, placed at a chosen point; writing a freshly issued token back
        is the recovery.
        """
        client = self._buildSecurityControllerClient(
            bearerClass=_UnmountableProjectedToken
        )
        self.addAsyncCleanup(client.async_close)
        return client

    def _remountFlowServerToken(self, bearer: "_UnmountableProjectedToken") -> None:
        bearer.unmountAfterReads = None
        self.harness.rotateFlowServerProjectedToken(bearer.tokenPath)

    async def test_aBearerThatCannotBeReadDefersStartJobInsteadOfFailingIt(
        self,
    ) -> None:
        """The Pod cannot get a bearer, which is the outage one hop down.

        A projected token file that cannot be read -- mid-swap, or not mounted
        yet -- is `CredentialsUnavailable`, and that is not
        `SecurityControllerUnavailable`: a readiness probe that caught only the
        latter would fail `StartJob` with an unhandled type instead of
        deferring it. The two mean the same thing to a caller, so they must
        produce the same answer.

        Asserted as the outage test above does, and for the same reason: the
        status alone would also be produced by a path that failed the job first.
        """
        harness = await self.async_useHarness()
        client = self._buildColdIdentityClient()
        bearer = self.bearer
        dag = self._buildAdmissibleDag()
        tokenId = uuid.uuid4()
        executorClient = _RecordingExecutorControlClient(
            self._executor_control_client
        )
        server = self._buildFlowServerWithAdmission(
            securityControllerClient=client,
            executor_control_client=executorClient,
            opnet_manager_client=_StatefulOpNetManagerClient(
                self._opnet_manager_client
            ),
        )

        jobId = uuid.UUID(
            await self._async_submit(
                server=server,
                dag=dag,
                capability_token=self._mintTokenFor(dag, token_id=tokenId),
            )
        )
        self.assertEqual(
            await server.async_createFlowJob(jobId),
            flow_server_pb2.JOB_STATUS_CREATED,
        )

        # Everything above ran with the genuine token. From here the file is
        # gone.
        bearer.unmount()
        with self.assertRaises(GRPCError) as caught:
            await self._async_callStartJob(server=server, jobId=jobId)
        self.assertEqual(caught.exception.status, Status.UNAVAILABLE)

        self.assertEqual(await self._async_jobStatus(jobId), "CREATED")
        self.assertIsNone(await self._async_jobStarterId(jobId))
        self.assertEqual(executorClient.launchRequests, [])
        self.assertTrue(
            await harness.async_hasReference(
                capability_token_id=tokenId, principal=self.defaultIdentity
            )
        )

        # And it starts on the same admission once the token is mounted again.
        self._remountFlowServerToken(bearer)
        await self._async_callStartJob(server=server, jobId=jobId)
        self.assertTrue(executorClient.launchRequests)

    async def test_aBearerLostAfterTheProbeLeavesTheJobStartable(self) -> None:
        """The same outage, one layer in: past the probe, inside the fan-out.

        `_async_resolveIdentityPlacement` retries until a deadline and then has
        to decide what the failure means. For an unreachable Security Controller
        it raises `SecurityControllerUnavailable`, which the fan-out reads as
        "startable later"; a `CredentialsUnavailable` at the same deadline used
        to fall through to `FAILED_PRECONDITION`, which fails the job and tears
        it down. A bearer this Pod cannot obtain yet is the same outage seen one
        layer down, so it must be classified with it.

        The outage is placed *after* the probe's read, so the probe passes and
        the deadline in the fan-out is genuinely what decides. The message is
        asserted for that reason: it names the operator, which only the
        fan-out's path does, so the test cannot silently pass on the probe's.
        """
        harness = await self.async_useHarness()
        client = self._buildColdIdentityClient()
        bearer = self.bearer
        dag = self._buildAdmissibleDag()
        tokenId = uuid.uuid4()
        executorClient = _RecordingExecutorControlClient(
            self._executor_control_client
        )
        server = self._buildFlowServerWithAdmission(
            securityControllerClient=client,
            executor_control_client=executorClient,
            opnet_manager_client=_StatefulOpNetManagerClient(
                self._opnet_manager_client
            ),
            # No readiness budget: the first refusal is already at the deadline,
            # which is the branch under test.
            identityReadyTimeoutSeconds=0.0,
            identityReadyPollIntervalSeconds=0.0,
        )

        jobId = uuid.UUID(
            await self._async_submit(
                server=server,
                dag=dag,
                capability_token=self._mintTokenFor(dag, token_id=tokenId),
                startup_policy=flow_server_pb2.StartupPolicy(
                    max_concurrent_launches=1
                ),
            )
        )
        self.assertEqual(
            await server.async_createFlowJob(jobId),
            flow_server_pb2.JOB_STATUS_CREATED,
        )

        # One more read succeeds -- the probe's -- and the file is gone at the
        # next, so the outage begins inside the fan-out.
        bearer.unmountAfterReads = bearer.reads + 1

        with self.assertRaises(GRPCError) as caught:
            await self._async_callStartJob(server=server, jobId=jobId)
        self.assertEqual(caught.exception.status, Status.UNAVAILABLE)
        self.assertIn("could not be placed", caught.exception.message)

        self.assertEqual(await self._async_jobStatus(jobId), "CREATED")
        self.assertIsNone(await self._async_jobStarterId(jobId))
        self.assertEqual(executorClient.launchRequests, [])
        self.assertTrue(
            await harness.async_hasReference(
                capability_token_id=tokenId, principal=self.defaultIdentity
            )
        )

        self._remountFlowServerToken(bearer)
        await self._async_callStartJob(server=server, jobId=jobId)
        self.assertTrue(executorClient.launchRequests)

    async def test_aFlowServerServiceAccountTheSecurityControllerRefusesIsPermissionDenied(
        self,
    ) -> None:
        """Flow Server's *own* identity is refused, and `StartJob` says so.

        `CredentialsRejected` is the permanent refusal of Flow Server's bearer:
        this Pod's ServiceAccount is not the control namespace's `flow-server`,
        or its projected token is not one the API server vouches for. Retrying
        cannot change either.

        It is not a `GRPCError`, and the readiness probe caught only the
        retryable types, so it escaped `StartJob` untranslated: grpclib reported
        `UNKNOWN`, and -- worse than the status -- the starter's claim was never
        released, because the caller releases it for a `GRPCError` and nothing
        else. The `PERMISSION_DENIED` naming the misconfiguration was defined in
        the fan-out below and was unreachable, because the probe runs first.

        The refusal is real, not injected: the projected token is genuinely
        issued by the fake API server for a ServiceAccount that is not Flow
        Server's, and the real admission API answers it.
        """
        harness = await self.async_useHarness()
        dag = self._buildAdmissibleDag()
        tokenId = uuid.uuid4()
        executorClient = _RecordingExecutorControlClient(
            self._executor_control_client
        )

        # Submitted and created with the Flow Server identity the cluster really
        # has, so the job reaching `StartJob` is a properly admitted one.
        server = self._buildFlowServerWithAdmission(
            executor_control_client=executorClient,
            opnet_manager_client=_StatefulOpNetManagerClient(
                self._opnet_manager_client
            ),
        )
        jobId = uuid.UUID(
            await self._async_submit(
                server=server,
                dag=dag,
                capability_token=self._mintTokenFor(dag, token_id=tokenId),
            )
        )
        self.assertEqual(
            await server.async_createFlowJob(jobId),
            flow_server_pb2.JOB_STATUS_CREATED,
        )

        # And then the Pod's ServiceAccount is one the exchange knows nothing
        # about -- a Flow Server deployed under the wrong account.
        strangerClient = self._buildSecurityControllerClient(
            token_service_account="not-the-flow-server"
        )
        self.addAsyncCleanup(strangerClient.async_close)
        strangerServer = self._buildFlowServerWithAdmission(
            securityControllerClient=strangerClient,
            executor_control_client=executorClient,
            opnet_manager_client=_StatefulOpNetManagerClient(
                self._opnet_manager_client
            ),
        )

        with self.assertRaises(GRPCError) as caught:
            await self._async_callStartJob(server=strangerServer, jobId=jobId)
        self.assertEqual(caught.exception.status, Status.PERMISSION_DENIED)
        self.assertIn("ServiceAccount", caught.exception.message)

        # The claim is back and the job is untouched: a misconfiguration that
        # an operator fixes must not also cost the job its lease.
        self.assertEqual(await self._async_jobStatus(jobId), "CREATED")
        self.assertIsNone(await self._async_jobStarterId(jobId))
        self.assertEqual(executorClient.launchRequests, [])
        self.assertTrue(
            await harness.async_hasReference(
                capability_token_id=tokenId, principal=self.defaultIdentity
            )
        )

    # ------------------------------------------------------------------- logs

    # ------------------------------------------- the released-job id boundary

    async def test_theReleasedJobIdSetIsBoundedAndKeepsTheNewestIds(self) -> None:
        """The marker set cannot grow for the life of the process.

        Flow Server runs for weeks and every job that ends adds one entry, so
        an unbounded set is a slow leak in the one component that holds the
        cluster's job state. It cannot be emptied on the terminal transition
        instead -- that is the very call that fills it -- so it is an LRU, and
        what has to survive eviction is the *newest* ids, because those are the
        only ones a launch can still be racing.
        """
        await self.async_useHarness()
        # The deployed default is ten thousand; the eviction rule is the same
        # rule at any capacity, and driving ten thousand real releases through
        # a real database to observe it would add minutes to this suite for no
        # extra coverage. The default itself is pinned below.
        capacity = 4
        server = self._buildFlowServerWithAdmission(
            releasedJobIdCapacity=capacity
        )
        ids = [uuid.uuid4() for _ in range(capacity + 2)]
        for jobId in ids:
            await server._async_releaseJobIdentities(jobId)

        self.assertEqual(len(server._releasedJobIds), capacity)
        self.assertEqual(flow_server_module.RELEASED_JOB_ID_CAPACITY, 10_000)
        # The two oldest were evicted; the newest are still there.
        self.assertNotIn(ids[0], server._releasedJobIds)
        self.assertNotIn(ids[1], server._releasedJobIds)
        self.assertIn(ids[2], server._releasedJobIds)
        self.assertIn(ids[-1], server._releasedJobIds)
        # And the marker still does its job: a launch for the newest released
        # id builds a gate that is already closed.
        gate = server._jobLaunchGate(ids[-1])
        self.assertFalse(await gate.async_beginLaunch())

    # -------------------------------------- Flow Server's own identity refused

    def _buildRefusedCredentialsClient(self) -> SecurityControllerClient:
        """A client whose projected token the API server does not vouch for.

        A token this fake never issued, which is what an expired, revoked or
        wrong-audience projected token looks like at `TokenReview`. The real
        admission API answers `UNAUTHENTICATED`, the real client turns that
        into `CredentialsRejected`, and nothing is stubbed on the way.
        """
        directory = self._substrateTempDir()
        path = os.path.join(directory, "token")
        with open(path, "w", encoding="ascii") as handle:
            handle.write("projected-token-the-api-server-never-issued")
        client = SecurityControllerClient(
            target=self.harness.target(),
            bearer=ProjectedServiceAccountToken(token_path=path),
        )
        self.addAsyncCleanup(client.async_close)
        return client

    async def test_aRefusedFlowServerIdentityIsPermissionDeniedAtSubmit(
        self,
    ) -> None:
        """The cluster is misconfigured, and the submitter is told so.

        `CredentialsRejected` is permanent -- this Flow Server's ServiceAccount
        maps to no principal, or its projected token is not one the API server
        vouches for. Reported as `INTERNAL` it looks like a Flow Server bug;
        reported as `UNAVAILABLE` it invites a client to retry forever against
        a cluster that will keep refusing. It is `PERMISSION_DENIED`, and the
        message names the ServiceAccount.
        """
        await self.async_useHarness()
        dag = self._buildAdmissibleDag()
        server = self._buildFlowServerWithAdmission(
            securityControllerClient=self._buildRefusedCredentialsClient()
        )
        rowsBefore = await self._async_totalJobRowCount()

        with self.assertRaises(GRPCError) as caught:
            await self._async_submit(
                server=server,
                dag=dag,
                capability_token=self._mintTokenFor(dag),
            )
        self.assertEqual(caught.exception.status, Status.PERMISSION_DENIED)
        self.assertIn("Flow Server ServiceAccount", caught.exception.message)
        # And nothing was written: admission runs before the job row exists, so
        # a refusal here must leave the flow database exactly as it was.
        self.assertEqual(await self._async_totalJobRowCount(), rowsBefore)

    async def test_aRefusedFlowServerIdentityIsPermissionDeniedAtPlacement(
        self,
    ) -> None:
        """The same refusal on the launch path, and it does not wait it out.

        `_async_resolveIdentityPlacement` retries `IdentityNotReady` and
        `CredentialsUnavailable` until its readiness deadline. A rejected
        credential is neither: it is permanent, so a Flow Server that let it
        fall into that loop would burn the whole identity-ready timeout on a
        misconfiguration and then report `FAILED_PRECONDITION`, which reads as
        "the identity is still cold".
        """
        await self.async_useHarness()
        dag = self._buildAdmissibleDag()
        admittingServer = self._buildFlowServerWithAdmission()
        jobId = uuid.UUID(
            await self._async_submit(
                server=admittingServer,
                dag=dag,
                capability_token=self._mintTokenFor(dag),
            )
        )
        # A second Flow Server over the same flow database, holding a
        # credential the exchange refuses. The job row -- and its
        # `capability_token_id` -- is the one the first server admitted.
        placingServer = self._buildFlowServerWithAdmission(
            securityControllerClient=self._buildRefusedCredentialsClient(),
            identityReadyTimeoutSeconds=600.0,
        )
        with self.assertRaises(GRPCError) as caught:
            await placingServer._async_resolveIdentityPlacement(
                jobId=jobId,
                operatorName=dag.operators[0].name,
                dag=dag,
                controlNamespace=CONTROL_NAMESPACE,
            )
        self.assertEqual(caught.exception.status, Status.PERMISSION_DENIED)
        self.assertIn("Flow Server ServiceAccount", caught.exception.message)
        self.assertIn(dag.operators[0].name, caught.exception.message)

    async def test_noCapabilityOrProjectedTokenReachesAFlowServerLogRecord(
        self,
    ) -> None:
        await self.async_useHarness()
        tokenId = uuid.uuid4()
        dag = self._buildAdmissibleDag()
        capabilityToken = self._mintTokenFor(dag, token_id=tokenId)
        refusedToken = self._mintTokenFor(
            dag, signing_key=self.harness.foreignKey
        )
        server = self._buildFlowServerWithAdmission()

        with flow_server_test_module._captureFlowServerLogs() as captureHandler:
            await self._async_submit(
                server=server,
                dag=dag,
                capability_token=capabilityToken,
            )
            with self.assertRaises(GRPCError):
                await self._async_submit(
                    server=server,
                    dag=dag,
                    capability_token=refusedToken,
                )

        projectedToken = await self.client._bearer.async_accessToken()
        haystack = "\n".join(
            f"{record.getMessage()} {record.__dict__}"
            for record in captureHandler.records
        )
        for secret in (
            capabilityToken,
            refusedToken,
            projectedToken,
            *capabilityToken.split("."),
            *refusedToken.split("."),
            *projectedToken.split("."),
        ):
            self.assertNotIn(secret, haystack)

    # ------------------------------------------------ submission by reference

    def _jobArtifactRef(
        self, *, job_name: str = "orders", manifest_digest: str | None = None
    ) -> flow_server_pb2.JobArtifactRef:
        """A reference with a digest of its own, unless one is given."""
        return flow_server_pb2.JobArtifactRef(
            lore_instance="acme",
            job_name=job_name,
            manifest_digest=(
                f"sha256:{hashlib.sha256(uuid.uuid4().bytes).hexdigest()}"
                if manifest_digest is None
                else manifest_digest
            ),
        )

    def _scriptFetched(
        self,
        fetcher: _ScriptedJobArtifactFetcher,
        ref: flow_server_pb2.JobArtifactRef,
        job_bytes: bytes,
    ) -> None:
        fetcher.scriptFetched(
            lore_instance=ref.lore_instance,
            job_name=ref.job_name,
            manifest_digest=ref.manifest_digest,
            job_bytes=job_bytes,
        )

    def _buildReferenceRequest(
        self,
        *,
        ref: flow_server_pb2.JobArtifactRef,
        capability_token: str,
        owner: str = DEFAULT_OWNER,
        app_id: str | None = None,
        serialized_dag: bytes = b"",
    ) -> flow_server_pb2.SubmitJobRequest:
        """The by-reference request: the by-value one with the reference set.

        `serialized_dag` stays empty unless a test sends both on purpose.
        """
        request = self._buildSubmitRequest(
            serialized_dag=serialized_dag,
            capability_token=capability_token,
            owner=owner,
            app_id=app_id,
        )
        request.job_artifact.CopyFrom(ref)
        return request

    async def test_aReferenceIsFetchedHashedOverTheFetchedBytesAndAdmitted(
        self,
    ) -> None:
        """The whole by-reference path, and a retry after a lost response.

        The token is minted over the bytes the fetcher answers with, exactly as
        a submitter mints it over the bytes it read from LORe. The stored hash
        is over those bytes and the stored graph parses to the DAG they encode.
        Sending the same reference and token again -- a submitter that lost the
        first response -- returns the same job, without a second row: the
        second admission is `ALREADY_ADMITTED`, resolved against the row the
        first one wrote.
        """
        fetcher = _ScriptedJobArtifactFetcher()
        await self.async_useHarness(jobArtifactFetcher=fetcher)
        tokenId = uuid.uuid4()
        dag = self._buildAdmissibleDag()
        dagBytes = dag.SerializeToString()
        ref = self._jobArtifactRef()
        self._scriptFetched(fetcher, ref, dagBytes)
        countingClient = self._buildAdmitCountingClient()
        server = self._buildFlowServerWithAdmission(
            securityControllerClient=countingClient
        )
        request = self._buildReferenceRequest(
            ref=ref,
            capability_token=self._mintTokenFor(
                serialized_dag=dagBytes, token_id=tokenId
            ),
            app_id="orders",
        )

        jobId = await server._async_submitJob(request)

        self.assertEqual(countingClient.admitAttempts, 1)
        self.assertEqual(
            fetcher.calls, [(ref.lore_instance, ref.job_name, ref.manifest_digest)]
        )
        storedTokenId, storedSubmissionHash = await self._async_jobRow(
            uuid.UUID(jobId)
        )
        self.assertEqual(storedTokenId, tokenId)
        self.assertEqual(
            bytes(storedSubmissionHash), jobSubmissionHash(serialized_dag=dagBytes)
        )
        storedDag = dag_pb2.Dag()
        storedDag.ParseFromString(
            base64.b64decode(await self._async_storedSerializedDag(uuid.UUID(jobId)))
        )
        self.assertEqual(storedDag, dag)

        retried = await server._async_submitJob(request)

        self.assertEqual(retried, jobId)
        self.assertEqual(await self._async_jobRowCountForToken(tokenId), 1)
        self.assertEqual(len(fetcher.calls), 2)
        # The retry reached AdmitJob once more and was answered
        # ALREADY_ADMITTED; no second job came of it.
        self.assertEqual(countingClient.admitAttempts, 2)

    async def test_fetchedBytesOtherThanTheTokensAreRefusedAndBurnNothing(
        self,
    ) -> None:
        """Bytes the token was not minted for are a mismatch before admission.

        The reference resolves to a different graph than the one the token
        names. Refused as a submission mismatch, with AdmitJob never called, so
        the `jti` is not burnt: the same token then submits the right graph by
        value and is admitted.
        """
        fetcher = _ScriptedJobArtifactFetcher()
        await self.async_useHarness(jobArtifactFetcher=fetcher)
        tokenId = uuid.uuid4()
        dag = self._buildAdmissibleDag()
        otherDag = self._buildAdmissibleDag(
            operatorIdentities={"consumer": self.defaultIdentity}
        )
        self.assertNotEqual(dag.SerializeToString(), otherDag.SerializeToString())
        ref = self._jobArtifactRef()
        self._scriptFetched(fetcher, ref, otherDag.SerializeToString())
        countingClient = self._buildAdmitCountingClient()
        server = self._buildFlowServerWithAdmission(
            securityControllerClient=countingClient
        )
        token = self._mintTokenFor(dag, token_id=tokenId)

        with self.assertRaises(GRPCError) as caught:
            await server._async_submitJob(
                self._buildReferenceRequest(ref=ref, capability_token=token)
            )

        self.assertEqual(caught.exception.status, Status.PERMISSION_DENIED)
        self.assertIn("minted for a different submission", caught.exception.message)
        self.assertEqual(len(fetcher.calls), 1)
        self.assertEqual(countingClient.admitAttempts, 0)
        self.assertEqual(await self._async_jobRowCountForToken(tokenId), 0)

        jobId = await self._async_submit(
            server=server, dag=dag, capability_token=token
        )
        self.assertEqual(countingClient.admitAttempts, 1)
        self.assertEqual(await self._async_jobRowCount(uuid.UUID(jobId)), 1)

    async def _async_submitByReferenceOnce(self, fetcher):
        """One admitted reference submission: server, request, job id, token id."""
        tokenId = uuid.uuid4()
        dag = self._buildAdmissibleDag()
        dagBytes = dag.SerializeToString()
        ref = self._jobArtifactRef()
        self._scriptFetched(fetcher, ref, dagBytes)
        countingClient = self._buildAdmitCountingClient()
        server = self._buildFlowServerWithAdmission(
            securityControllerClient=countingClient
        )
        request = self._buildReferenceRequest(
            ref=ref,
            capability_token=self._mintTokenFor(
                serialized_dag=dagBytes, token_id=tokenId
            ),
        )
        jobId = await server._async_submitJob(request)
        self.assertEqual(countingClient.admitAttempts, 1)
        return server, countingClient, request, ref, dagBytes, jobId, tokenId

    async def test_aReferenceRetryWithLoreUnavailableIsRetryableAndMakesNoJob(
        self,
    ) -> None:
        """A reference retry re-fetches, so LORe down is `UNAVAILABLE`.

        The first submission was admitted and its response lost. The retry
        cannot reach `ALREADY_ADMITTED` without the bytes, so it answers the
        fetch's `UNAVAILABLE` -- retryable -- and nothing new is admitted or
        written: still one job for the token.
        """
        fetcher = _ScriptedJobArtifactFetcher()
        await self.async_useHarness(jobArtifactFetcher=fetcher)
        server, countingClient, request, ref, _, _, tokenId = (
            await self._async_submitByReferenceOnce(fetcher)
        )
        fetcher.script(
            lore_instance=ref.lore_instance,
            job_name=ref.job_name,
            manifest_digest=ref.manifest_digest,
            result=FetchResult(
                outcome=FetchOutcome.UNAVAILABLE, message="manifest: HTTP 503"
            ),
        )

        with self.assertRaises(GRPCError) as caught:
            await server._async_submitJob(request)

        self.assertEqual(caught.exception.status, Status.UNAVAILABLE)
        self.assertEqual(countingClient.admitAttempts, 1)
        self.assertEqual(await self._async_jobRowCountForToken(tokenId), 1)

    async def test_aReferenceRetryAfterTheArtifactWasDeletedIsNotFound(
        self,
    ) -> None:
        """The artifact deleted after admission: the retry is `NOT_FOUND`.

        The job exists and is found by its app id; the retry cannot prove it is
        the same submission without the bytes, so it does not answer with it.
        """
        fetcher = _ScriptedJobArtifactFetcher()
        await self.async_useHarness(jobArtifactFetcher=fetcher)
        server, countingClient, request, ref, _, jobId, tokenId = (
            await self._async_submitByReferenceOnce(fetcher)
        )
        fetcher.script(
            lore_instance=ref.lore_instance,
            job_name=ref.job_name,
            manifest_digest=ref.manifest_digest,
            result=FetchResult(
                outcome=FetchOutcome.NOT_FOUND, message="manifest: HTTP 404"
            ),
        )

        with self.assertRaises(GRPCError) as caught:
            await server._async_submitJob(request)

        self.assertEqual(caught.exception.status, Status.NOT_FOUND)
        self.assertEqual(countingClient.admitAttempts, 1)
        self.assertEqual(await self._async_jobRowCountForToken(tokenId), 1)
        # And the submitter finds it the way the refusal says: by its app id,
        # through the lookup Flow Server's own app-id checks use, with the
        # `uuid.UUID` cluster id `_async_submitJob` passes it.
        running = await server._async_runningJobForAppId(
            uuid.UUID(request.cluster_id), request.app_id
        )
        self.assertIsNotNone(running)
        self.assertEqual(str(running.id), jobId)

    async def test_aReferenceRetryAfterTheTokenExpiredReturnsTheSameJob(
        self,
    ) -> None:
        """Past `exp`, the retry still fetches and reaches `ALREADY_ADMITTED`.

        The real controller's non-consuming verification tolerates an expired
        token only because its `jti` is already admitted, so the fetch runs, the
        bytes hash to the stored submission, and `AdmitJob` answers with the job
        the token produced.
        """
        fetcher = _ScriptedJobArtifactFetcher()
        await self.async_useHarness(jobArtifactFetcher=fetcher)
        server, countingClient, request, _, _, jobId, tokenId = (
            await self._async_submitByReferenceOnce(fetcher)
        )

        # Well past `exp` and the verifier's clock skew.
        self.harness.clock.advance(datetime.timedelta(hours=2))
        retried = await server._async_submitJob(request)

        self.assertEqual(retried, jobId)
        self.assertEqual(len(fetcher.calls), 2)
        self.assertEqual(countingClient.admitAttempts, 2)
        self.assertEqual(await self._async_jobRowCountForToken(tokenId), 1)

    async def test_eachFetchRefusalReachesTheSubmitterAsItsOwnStatus(self) -> None:
        """The outcome table of managed cluster API boundary design §9.

        Four outcomes come from the fetcher, the LORe side. `REJECTED_TOKEN`
        comes from the real controller's verifier, over a token signed by a key
        it never learned, and that one asks LORe nothing. None of them reaches
        AdmitJob or writes a row.
        """
        fetcher = _ScriptedJobArtifactFetcher()
        await self.async_useHarness(jobArtifactFetcher=fetcher)
        dag = self._buildAdmissibleDag()
        countingClient = self._buildAdmitCountingClient()
        server = self._buildFlowServerWithAdmission(
            securityControllerClient=countingClient
        )
        rowsBefore = await self._async_totalJobRowCount()

        for outcome, expected in (
            (FetchOutcome.NOT_FOUND, Status.NOT_FOUND),
            (FetchOutcome.FORBIDDEN, Status.PERMISSION_DENIED),
            (FetchOutcome.INVALID_ARTIFACT, Status.INVALID_ARGUMENT),
            (FetchOutcome.UNAVAILABLE, Status.UNAVAILABLE),
        ):
            with self.subTest(outcome=outcome):
                ref = self._jobArtifactRef()
                fetcher.script(
                    lore_instance=ref.lore_instance,
                    job_name=ref.job_name,
                    manifest_digest=ref.manifest_digest,
                    result=FetchResult(
                        outcome=outcome, message=f"manifest: {outcome.name} here"
                    ),
                )
                with self.assertRaises(GRPCError) as caught:
                    await server._async_submitJob(
                        self._buildReferenceRequest(
                            ref=ref, capability_token=self._mintTokenFor(dag)
                        )
                    )
                self.assertEqual(caught.exception.status, expected)
                self.assertEqual(
                    caught.exception.message,
                    f"job artifact acme/jobs/{ref.job_name}@{ref.manifest_digest}: "
                    f"{outcome.name}: manifest: {outcome.name} here",
                )

        callsBefore = len(fetcher.calls)
        ref = self._jobArtifactRef()
        self._scriptFetched(fetcher, ref, dag.SerializeToString())
        with self.assertRaises(GRPCError) as caught:
            await server._async_submitJob(
                self._buildReferenceRequest(
                    ref=ref,
                    capability_token=self._mintTokenFor(
                        dag, signing_key=self.harness.foreignKey
                    ),
                )
            )
        self.assertEqual(caught.exception.status, Status.PERMISSION_DENIED)
        self.assertIn("REJECTED_TOKEN", caught.exception.message)
        self.assertEqual(len(fetcher.calls), callsBefore, "a rejected token fetches nothing")

        self.assertEqual(countingClient.admitAttempts, 0)
        self.assertEqual(await self._async_totalJobRowCount(), rowsBefore)

    async def test_aFetchOutcomeThisFlowServerCannotNameIsUnavailable(
        self,
    ) -> None:
        """A newer controller's outcome number reaches the submitter retryable.

        The controller answers outcome 99 over a real socket; the client names
        it `UNKNOWN_99` and Flow Server, which recognises no such outcome,
        answers `UNAVAILABLE` rather than an internal error.
        """
        await self.async_useHarness()
        socketDir = tempfile.TemporaryDirectory(prefix="sc_unknown_")
        self.addCleanup(socketDir.cleanup)
        socketPath = os.path.join(socketDir.name, "unknown.sock")
        unknownServer = Server([_UnknownOutcomeApiService(api=self.harness.api)])
        await unknownServer.start(path=socketPath)

        async def _async_stopServer() -> None:
            unknownServer.close()
            await unknownServer.wait_closed()

        self.addAsyncCleanup(_async_stopServer)
        client = SecurityControllerClient(
            target=f"unix://{socketPath}", bearer=self.client._bearer
        )
        self.addAsyncCleanup(client.async_close)
        server = self._buildFlowServerWithAdmission(securityControllerClient=client)
        dag = self._buildAdmissibleDag()
        rowsBefore = await self._async_totalJobRowCount()

        with self.assertRaises(GRPCError) as caught:
            await server._async_submitJob(
                self._buildReferenceRequest(
                    ref=self._jobArtifactRef(),
                    capability_token=self._mintTokenFor(dag),
                )
            )

        self.assertEqual(caught.exception.status, Status.UNAVAILABLE)
        self.assertIn("UNKNOWN_99: a newer refusal", caught.exception.message)
        self.assertEqual(await self._async_totalJobRowCount(), rowsBefore)

    async def test_aControllerWithNoLoreIsFailedPrecondition(self) -> None:
        """`NOT_CONFIGURED`: the controller has nothing to fetch with."""
        await self.async_useHarness()
        dag = self._buildAdmissibleDag()
        countingClient = self._buildAdmitCountingClient()
        server = self._buildFlowServerWithAdmission(
            securityControllerClient=countingClient
        )
        rowsBefore = await self._async_totalJobRowCount()

        with self.assertRaises(GRPCError) as caught:
            await server._async_submitJob(
                self._buildReferenceRequest(
                    ref=self._jobArtifactRef(),
                    capability_token=self._mintTokenFor(dag),
                )
            )

        self.assertEqual(caught.exception.status, Status.FAILED_PRECONDITION)
        self.assertIn("NOT_CONFIGURED", caught.exception.message)
        self.assertEqual(countingClient.admitAttempts, 0)
        self.assertEqual(await self._async_totalJobRowCount(), rowsBefore)

    async def test_whatCanRefuseAReferenceWithoutItsBytesRefusesBeforeTheFetch(
        self,
    ) -> None:
        """No LORe request for a submission that was never going to be accepted.

        Each reference is scripted to fetch successfully, so a server that
        fetched first would show it in the fetcher's calls even where the
        status it then answered was the right one.
        """
        fetcher = _ScriptedJobArtifactFetcher()
        await self.async_useHarness(jobArtifactFetcher=fetcher)
        dag = self._buildAdmissibleDag()
        dagBytes = dag.SerializeToString()
        countingClient = self._buildAdmitCountingClient()
        server = self._buildFlowServerWithAdmission(
            securityControllerClient=countingClient
        )
        token = self._mintTokenFor(dag)
        ref = self._jobArtifactRef()
        self._scriptFetched(fetcher, ref, dagBytes)
        tagged = self._jobArtifactRef(manifest_digest="v1")
        self._scriptFetched(fetcher, tagged, dagBytes)

        neither = self._buildSubmitRequest(serialized_dag=b"", capability_token=token)
        for name, request, status, message in (
            (
                "both",
                self._buildReferenceRequest(
                    ref=ref, capability_token=token, serialized_dag=dagBytes
                ),
                Status.INVALID_ARGUMENT,
                "exactly one of serialized_dag and job_artifact is required",
            ),
            (
                "neither",
                neither,
                Status.INVALID_ARGUMENT,
                "exactly one of serialized_dag and job_artifact is required",
            ),
            (
                "tag",
                self._buildReferenceRequest(ref=tagged, capability_token=token),
                Status.INVALID_ARGUMENT,
                "job_artifact.manifest_digest must be a sha256 digest",
            ),
            (
                "empty digest",
                self._buildReferenceRequest(
                    ref=flow_server_pb2.JobArtifactRef(
                        lore_instance="acme", job_name="orders"
                    ),
                    capability_token=token,
                ),
                Status.INVALID_ARGUMENT,
                "job_artifact.manifest_digest must be a sha256 digest",
            ),
            (
                "wrong owner",
                self._buildReferenceRequest(
                    ref=ref,
                    capability_token=self._mintTokenFor(
                        serialized_dag=dagBytes, owner="someone-else@example.com"
                    ),
                ),
                Status.PERMISSION_DENIED,
                "capability token was minted for a different user",
            ),
            (
                "bad app id",
                self._buildReferenceRequest(
                    ref=ref, capability_token=token, app_id="bad app"
                ),
                Status.INVALID_ARGUMENT,
                "app_id must be",
            ),
        ):
            with self.subTest(case=name):
                with self.assertRaises(GRPCError) as caught:
                    await server._async_submitJob(request)
                self.assertEqual(caught.exception.status, status)
                self.assertIn(message, caught.exception.message)
                self.assertEqual(fetcher.calls, [], "the fetcher must not be called")

        self.assertEqual(countingClient.admitAttempts, 0)

    async def test_aFakeAuthorityClusterRefusesAReferenceBeforeFetching(
        self,
    ) -> None:
        """The fixed cluster token is opaque, and LORe does not trust `fake`.

        Flow Server cannot read the token's subject, and the controller has no
        verifier to check it before a fetch, so the reference is refused here,
        naming the way that does work: by value.
        """
        fixedToken = base64.urlsafe_b64encode(os.urandom(32)).rstrip(b"=").decode(
            "ascii"
        )
        fetcher = _ScriptedJobArtifactFetcher()
        await self.async_useHarness(
            fixed_capability_token=fixedToken.encode("ascii"),
            jobArtifactFetcher=fetcher,
        )
        ref = self._jobArtifactRef()
        self._scriptFetched(fetcher, ref, self._buildAdmissibleDag().SerializeToString())
        server = self._buildFlowServerWithAdmission()

        with flow_server_test_module._captureFlowServerLogs() as captureHandler:
            with self.assertRaises(GRPCError) as caught:
                await server._async_submitJob(
                    self._buildReferenceRequest(ref=ref, capability_token=fixedToken)
                )

        self.assertEqual(caught.exception.status, Status.FAILED_PRECONDITION)
        self.assertIn("submit by value", caught.exception.message)
        self.assertEqual(fetcher.calls, [])
        # Refused, not deferred: the by-value path's "deferring authorization"
        # line would claim a deferral that never happens.
        self.assertEqual(
            [
                record.getMessage()
                for record in captureHandler.records
                if "deferring authorization" in record.getMessage()
            ],
            [],
        )

    async def test_aBypassModeFlowServerRefusesAReference(self) -> None:
        """No Security Controller, so nothing that could fetch the job."""
        fetcher = _ScriptedJobArtifactFetcher()
        await self.async_useHarness(jobArtifactFetcher=fetcher)
        dag = self._buildAdmissibleDag()
        ref = self._jobArtifactRef()
        self._scriptFetched(fetcher, ref, dag.SerializeToString())
        server = self._buildFlowServerWithAdmission(securityControllerClient=None)

        with self.assertRaises(GRPCError) as caught:
            await server._async_submitJob(
                self._buildReferenceRequest(
                    ref=ref, capability_token=self._mintTokenFor(dag)
                )
            )

        self.assertEqual(caught.exception.status, Status.FAILED_PRECONDITION)
        self.assertIn("no Security Controller", caught.exception.message)
        self.assertEqual(fetcher.calls, [])

    async def test_aStoppedSecurityControllerIsUnavailableForAReference(
        self,
    ) -> None:
        """The controller gone, the way a deleted Pod is: retryable, nothing kept."""
        fetcher = _ScriptedJobArtifactFetcher()
        await self.async_useHarness(jobArtifactFetcher=fetcher)
        tokenId = uuid.uuid4()
        dag = self._buildAdmissibleDag()
        ref = self._jobArtifactRef()
        self._scriptFetched(fetcher, ref, dag.SerializeToString())
        server = self._buildFlowServerWithAdmission()
        await self.harness.async_stopServer()

        with self.assertRaises(GRPCError) as caught:
            await server._async_submitJob(
                self._buildReferenceRequest(
                    ref=ref, capability_token=self._mintTokenFor(dag, token_id=tokenId)
                )
            )

        self.assertEqual(caught.exception.status, Status.UNAVAILABLE)
        self.assertIn(
            "the Security Controller could not be reached", caught.exception.message
        )
        self.assertEqual(fetcher.calls, [])
        self.assertEqual(await self._async_jobRowCountForToken(tokenId), 0)


def load_tests(loader, tests, pattern):
    """Only this module's own tests.

    `JobAdmissionIntegrationTests` inherits `FlowServerCreateFlowJobTests` for
    its fixtures, and inheriting a `TestCase` inherits its tests too. Running
    the base suite a second time here -- with `securityControllerClient=None`,
    which is what those tests build -- adds minutes to a target that already
    stands two PostgreSQL instances up, and proves what the base target proves.

    The filter is on where the method is *defined*, not on a list of names: a
    hardcoded list silently stops collecting the moment someone adds a test to
    this file, and a test that is never collected reports success. This is the
    same rule `legacy_operator_placement_test` applies, for the same reason.
    """
    del tests, pattern
    suite = unittest.TestSuite()
    for test in loader.loadTestsFromTestCase(JobAdmissionIntegrationTests):
        if test._testMethodName in vars(JobAdmissionIntegrationTests):
            suite.addTest(test)
    return suite


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    unittest.main()
