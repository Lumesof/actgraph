"""gRPC surface area for the Lumeflow flow server."""

from __future__ import annotations

import asyncio
import base64
from collections import defaultdict, deque
import contextlib
import contextvars
from dataclasses import dataclass, field
from datetime import timezone
from enum import Enum
import errno
from functools import wraps
import json
import logging
import re
import time
from typing import NoReturn, Optional
import uuid
from contextlib import asynccontextmanager

from google.protobuf import timestamp_pb2
from grpclib import GRPCError
from grpclib.client import Channel
from grpclib.exceptions import StreamTerminatedError
from grpclib.const import Status
from grpclib.server import Stream
from sqlalchemy import Row, and_, case, delete, func, insert, select, text, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from sqlalchemy.exc import DBAPIError, IntegrityError, SQLAlchemyError

from lumecode.base.python.logging import lumesof_logging
from lumecode.base.python.net.grpc_tls import buildChannelForTarget
from lumecode.actgraph.runtime.v1.flow_server import dag_pb2, flow_server_pb2
from lumecode.actgraph.runtime.v1.flow_server import flow_server_grpc
from lumecode.actgraph.runtime.v1.flow_server.dag_kv_stores import validateDagKvStores
from lumecode.actgraph.runtime.v1.graph.flow_graph import FlowGraph
from lumecode.actgraph.runtime.v1.operator.init_args import validateInitArgs
from lumecode.actgraph.runtime.v1.opnet import opnet_controller_pb2
from lumecode.actgraph.runtime.v1.opnet import opnet_types_pb2
from lumecode.actgraph.runtime.v1.executor import executor_control_service_pb2
from lumecode.actgraph.runtime.v1.flow_server import identity_resolution
from lumecode.actgraph.runtime.v1.flow_server import kubernetes_launch
from lumecode.iam.job_capability_tokens.contract import (
    InvalidCapabilityTokenError,
    UnverifiedSubmissionBinding,
    jobSubmissionHash,
    readUnverifiedSubmissionBinding,
)
from lumecode.actgraph.runtime.v1.flow_server.owner_subject import ownerSubject
from lumecode.actgraph.runtime.v1.flow_server.security_controller_client import (
    Admission,
    AdmissionRefused,
    AlreadyAdmitted,
    CredentialsRejected,
    CredentialsUnavailable,
    IdentityNotAdmitted,
    IdentityNotReady,
    JobArtifactRefused,
    SecurityControllerClient,
    SecurityControllerUnavailable,
)
from lumecode.base.python.net.retry_until_ready import RetryDeadlineExceededError, RetryUntilReady
from lumecode.actgraph.runtime.v1.config_query_server import (
    config_query_server_grpc,
    config_query_server_pb2,
)
from lumecode.base.python.sqldb import crdb_async_utils as sqldb_utils

from lumecode.crdb.schemas.flow.db_orm_models import (
    TabDagLinkEgressEndpoints,
    TabDagLinkGroups,
    TabDagLinkGroupSublinks,
    TabDagLinks,
    TabDagScatterGatherGroupBindings,
    TabDagOperators,
    TabFlowJobs,
    TabNodes,
    TabOperatorInstances,
    TabPorts,
    t_join_port_link_bindings,
)

DEFAULT_BIND_ADDRESS = "127.0.0.1:50070"
DEFAULT_SIDECAR_OPERATOR_CONNECT_MAX_ATTEMPTS = 60
DEFAULT_SIDECAR_OPERATOR_CONNECT_BACKOFF_MS = 500
# The substrate's default redelivery lease (`--pending-ack-max-duration-millis`
# of the OpNet server). A cluster renders its own through the runtime ConfigMap.
DEFAULT_OPERATOR_DELIVERY_LEASE_MS = 10_000
DEFAULT_START_JOB_LAUNCH_MAX_PARALLELISM = 8
DEFAULT_START_JOB_OPERATOR_READY_TIMEOUT_SECONDS = 900.0
DEFAULT_START_JOB_OPERATOR_LAUNCH_TIMEOUT_SECONDS = 600.0
DEFAULT_START_JOB_OPERATOR_NONRESPONSIVE_TIMEOUT_SECONDS = 30.0
DEFAULT_START_JOB_OPERATOR_READY_POLL_INTERVAL_SECONDS = 1.0
DEFAULT_START_JOB_OPERATOR_READY_HEARTBEAT_RECENCY_SECONDS = 0.0
DEFAULT_MUTATION_LEASE_SECONDS = 180.0

#: Security Controller design §8.3: Flow Server reports its full live set on a
#: timer as well as releasing each job as it ends, so a Flow Server that died
#: between a job ending and its `ReleaseJob` does not pin an identity forever.
DEFAULT_REPORT_LIVE_JOBS_INTERVAL_SECONDS = 300.0

#: Boundary design 9.2: how often the debug-hold GC looks for preserved jobs
#: whose finite hold has run out, and how many it releases per pass.
DEFAULT_DEBUG_HOLD_GC_INTERVAL_SECONDS = 60.0
DEBUG_HOLD_GC_BATCH_LIMIT = 50

#: The longest hold given a release time: 10^11 s (about 3,170 years), a bound
#: chosen to stay far inside what PostgreSQL's timestamptz can date (about
#: 9.2e12 s from now), so `now() + hold` can never fail the status update that
#: preserves the job. It is not the database's limit. A longer hold is never
#: dated and so is kept as indefinite, which no one could tell apart anyway.
_MAX_DATED_DEBUG_HOLD_SECONDS = 10**11



def _debugHoldUntilOnFailureExpr():
    """`debug_hold_until` for an UPDATE that writes `status='FAILED'`.

    Boundary design 9.2: a finite hold gets its release time when the job
    stops, in the same statement as the FAILED write, computed in SQL from the
    row's own `debug_hold_seconds` and database time. A row with no hold, an
    indefinite one (0) or one past `_MAX_DATED_DEBUG_HOLD_SECONDS` gets NULL,
    so the schema's "a release time needs a finite hold" CHECK holds and no
    FAILED write can leave a finite hold without its release time.
    """
    return case(
        (
            and_(
                TabFlowJobs.debug_hold_seconds > 0,
                TabFlowJobs.debug_hold_seconds <= _MAX_DATED_DEBUG_HOLD_SECONDS,
            ),
            func.now()
            + func.make_interval(0, 0, 0, 0, 0, 0, TabFlowJobs.debug_hold_seconds),
        ),
        else_=None,
    )


#: The statuses a job never leaves. Named once so the release hook and the live
#: set cannot disagree about which jobs are over.
_TERMINAL_JOB_STATUSES = ("FINISHED", "FAILED", "CANCELLED")

#: The partial unique index that allows one unfinished job per app id in a
#: cluster. See `lumecode/crdb/schemas/flow/flow_jobs.hcl`.
_APP_ID_NON_TERMINAL_INDEX = "tab_flow_jobs_cluster_id_app_id_non_terminal_uk"

#: What a submitted app id may be (managed cluster API boundary design §9): the
#: job's human-readable handle, also a cluster API path segment.
_APP_ID_PATTERN = re.compile(r"[A-Za-z0-9._-]{1,128}")

#: A job artifact reference names its manifest by digest only (identity design
#: §8, "Submission by reference"): a tag moves, and a submission must not.
_MANIFEST_DIGEST_PATTERN = re.compile(r"sha256:[a-f0-9]{64}")

#: `SubmitJob`'s answer to each `FetchJobArtifact` refusal (managed cluster API
#: boundary design §9, "Submit by reference"). An outcome this table does not
#: name comes from a Security Controller newer than this Flow Server, and is
#: answered as retryable.
_JOB_ARTIFACT_REFUSAL_STATUS = {
    "REJECTED_TOKEN": Status.PERMISSION_DENIED,
    "FORBIDDEN": Status.PERMISSION_DENIED,
    "NOT_FOUND": Status.NOT_FOUND,
    "INVALID_ARTIFACT": Status.INVALID_ARGUMENT,
    "UNAVAILABLE": Status.UNAVAILABLE,
    "NOT_CONFIGURED": Status.FAILED_PRECONDITION,
}


def _isAppIdConflict(exc: IntegrityError) -> bool:
    """Whether this insert failed on the one-unfinished-job-per-app-id index.

    `exc.orig` is SQLAlchemy's asyncpg adapter exception. Its `__cause__` is
    asyncpg's `UniqueViolationError`, which carries `constraint_name`. When
    that is missing, the text of `exc.orig` is checked, since PostgreSQL names
    the index there. `str(exc)` is never read: it includes the bound
    parameters, so a submitter could put the index name in the app id.
    """
    cause = getattr(exc.orig, "__cause__", None)
    if getattr(cause, "constraint_name", "") == _APP_ID_NON_TERMINAL_INDEX:
        return True
    return _APP_ID_NON_TERMINAL_INDEX in str(exc.orig)


#: How long `ResolveServiceAccount` may keep answering `FAILED_PRECONDITION`
#: before the launch gives up. The refusal means the Security Controller is
#: still creating the identity's namespace and ServiceAccount, which is a small
#: number of API calls; a minute is generous for that and short enough that a
#: genuinely stuck identity fails the job with a clear message instead of
#: holding a start open until the start lease expires with no explanation.
IDENTITY_READY_TIMEOUT_SECONDS = 60.0

#: How many released job ids one process remembers. Constructor-overridable so
#: the eviction rule can be exercised without ten thousand round trips. The set exists to abort a
#: launch that starts after its job's release, a window measured in seconds, so
#: this is far more history than is ever consulted; it is a bound on an
#: otherwise unbounded set in a process that runs for weeks, not a tuning knob.
RELEASED_JOB_ID_CAPACITY = 10_000
IDENTITY_READY_POLL_INTERVAL_SECONDS = 1.0
DEFAULT_CREATE_EXECUTORS_MAX_PARALLELISM = 40
DEFAULT_CANCEL_JOB_DESTROY_MAX_PARALLELISM = 8
DEFAULT_START_JOB_MAX_LAUNCH_ATTEMPTS = 3
DEFAULT_START_JOB_REPLACEMENT_BACKOFF_MS = 2000
DEFAULT_START_JOB_CLEANUP_MAX_ATTEMPTS = 3
DEFAULT_START_JOB_CLEANUP_BACKOFF_MS = 100

#: How long a cancelled `StartJob` waits for an in-flight cleanup before it
#: lets the cancellation through. The cleanup is not abandoned when the wait
#: expires -- it keeps running detached, and its outcome is logged when it
#: finishes -- so this bounds the *caller*, not the cleanup. It exists because
#: the destroy and node-delete stubs the cleanup calls carry no deadline of
#: their own, so a hung executor-control or OpNet peer would otherwise make the
#: handler uncancellable for as long as that peer hangs.
DEFAULT_CLEANUP_CANCELLATION_DEFERRAL_SECONDS = 30.0

_START_JOB_OPERATOR_READY_TIMEOUT_CONFIG_KEY = "flow.start_job_operator_ready_timeout_s"
_START_JOB_OPERATOR_LAUNCH_TIMEOUT_CONFIG_KEY = "flow.start_job_operator_launch_timeout_s"
_START_JOB_OPERATOR_NONRESPONSIVE_TIMEOUT_CONFIG_KEY = "flow.start_job_operator_nonresponsive_timeout_s"
_START_JOB_OPERATOR_READY_POLL_INTERVAL_CONFIG_KEY = "flow.start_job_operator_ready_poll_interval_s"
_START_JOB_OPERATOR_READY_HEARTBEAT_RECENCY_CONFIG_KEY = "flow.start_job_operator_ready_heartbeat_recency_s"

logger = logging.getLogger(__name__)
structuredLogger = lumesof_logging.getLogger(__name__)

_RETRYABLE_DEPENDENCY_GRPC_STATUSES: set[Status] = {
    Status.CANCELLED,
    Status.DEADLINE_EXCEEDED,
    Status.RESOURCE_EXHAUSTED,
    Status.ABORTED,
    Status.UNAVAILABLE,
}
_RETRYABLE_CLEANUP_GRPC_STATUSES: set[Status] = {
    Status.DEADLINE_EXCEEDED,
    Status.RESOURCE_EXHAUSTED,
    Status.ABORTED,
    Status.UNAVAILABLE,
}

_NODE_EVALUATION_READY = "READY"
_NODE_EVALUATION_PENDING = "PENDING"
_NODE_EVALUATION_TERMINAL_FAILURE = "TERMINAL_FAILURE"
_NODE_EVALUATION_INVALID_STATUS = "INVALID_STATUS"
_STARTUP_POLICY_INT_FIELDS = {
    "max_launch_attempts",
    "launch_timeout_seconds",
    "readiness_timeout_seconds",
    "nonresponsive_timeout_seconds",
    "max_concurrent_launches",
    "max_concurrent_replacements",
    "max_concurrent_executor_destroys",
    "max_concurrent_node_deletes",
    "replacement_backoff_ms",
}
_STARTUP_POLICY_POSITIVE_INT_FIELDS = {
    "max_launch_attempts",
    "launch_timeout_seconds",
    "readiness_timeout_seconds",
    "max_concurrent_launches",
    "max_concurrent_replacements",
    "max_concurrent_executor_destroys",
    "max_concurrent_node_deletes",
}
_STARTUP_POLICY_NONNEGATIVE_INT_FIELDS = {
    "nonresponsive_timeout_seconds",
    "replacement_backoff_ms",
}
JoinPortLinkBindings = t_join_port_link_bindings


@dataclass(frozen=True)
class _OperatorNodeIdentity:
    operatorName: str
    slotIndex: int
    attempt: int
    nodeId: str
    executorId: str


@dataclass(frozen=True)
class _OperatorNodeEvaluation:
    nodeInfo: _OperatorNodeIdentity
    classification: str
    summary: str = ""
    source: str = ""
    statusName: str = ""


@dataclass(frozen=True)
class _StartupPolicy:
    maxLaunchAttempts: int
    launchTimeoutSeconds: float
    readinessTimeoutSeconds: float
    nonresponsiveTimeoutSeconds: float
    maxConcurrentLaunches: int
    maxConcurrentReplacements: int
    maxConcurrentExecutorDestroys: int
    maxConcurrentNodeDeletes: int
    replacementBackoffMs: int


@dataclass(frozen=True)
class _LogicalOperatorSlotKey:
    operatorId: uuid.UUID
    operatorName: str
    slotIndex: int


@dataclass(frozen=True)
class _DesiredLogicalInstanceSpec:
    slotKey: _LogicalOperatorSlotKey
    controllerId: uuid.UUID
    attempt: int
    portSpecs: tuple[opnet_controller_pb2.OpNetPortCreateSpec, ...]
    # Dataflow model §6.1: copied from `Operator.kv_stores` into every node of
    # the operator (`OpNetNodeCreateSpec.kv_stores`).
    kvStores: tuple[str, ...]


@dataclass(frozen=True)
class _MaterializedLogicalInstance:
    slotKey: _LogicalOperatorSlotKey
    attempt: int
    state: str
    nodeId: uuid.UUID
    executorId: uuid.UUID | None
    physicalName: str
    # The node's OpNet bind token, when this process holds it: the one
    # `CreateNodes` returned for a node created here. Memory only -- no column
    # is written from it -- and empty for an instance read back from the Flow DB,
    # whose launch asks the OpNet manager's `GetNodeBindToken` instead
    # (substrate design §16). Out of `repr` and equality, because a secret must
    # not reach a log line through a dataclass printed into one.
    nodeBindToken: str = field(default="", repr=False, compare=False)


@dataclass(frozen=True)
class _LogicalInstanceTeardownResult:
    instance: _MaterializedLogicalInstance
    executorDestroyed: bool
    nodeDeleted: bool
    cleanupWarnings: tuple[str, ...] = ()


@dataclass(frozen=True)
class _LogicalInstanceReplacementResult:
    oldInstance: _MaterializedLogicalInstance
    newInstance: _MaterializedLogicalInstance


@dataclass(frozen=True)
class _StartJobLaunchPlan:
    dag: dag_pb2.Dag
    operatorsByName: dict[str, dag_pb2.Operator]
    instancesByName: dict[str, list[_MaterializedLogicalInstance]]
    substrate: str
    sidecarJobId: uuid.UUID
    loggingAppId: str


@dataclass(frozen=True)
class _StartupFailureDecision:
    retryable: bool
    reasonCode: str
    detailMessage: str


class _CreateFlowOutcome(Enum):
    CREATED = "CREATED"
    FAILED = "FAILED"
    RETRYABLE_ERROR = "RETRYABLE_ERROR"
    CLAIM_LOST = "CLAIM_LOST"
    NOOP = "NOOP"


@dataclass(frozen=True)
class _CreateFlowResult:
    outcome: _CreateFlowOutcome
    jobStatus: int


class _StartupReadinessFailure(Exception):
    def __init__(self, evaluation: _OperatorNodeEvaluation) -> None:
        super().__init__(evaluation.summary)
        self.evaluation = evaluation


class _MutationLeaseLostError(Exception):
    pass


class _JobLaunchGate:
    """Serializes a job's operator launches against that job's release.

    Launches share the gate and a release takes it alone, because the two
    orderings this has to keep are different orderings. `ResolveServiceAccount`
    is a snapshot, so an operator launch has to be able to finish -- resolve,
    build, `Launch` -- without a `ReleaseJob` cutting across it; but two
    operators of the same job racing each other is not a problem and is the
    behaviour `max_concurrent_launches` exists to tune, so making the launches
    exclusive of one another would serialize every fan-out on the cluster.

    A release therefore closes the gate, waits for the launches already through
    it, and only then calls the Security Controller. Anything that arrives after
    that is refused: it would be resolving an admission that no longer exists.

    **The gate is per process, and that is sufficient because Flow Server is
    single-writer.** Three things in the cluster component say so together, and
    `replicas: 1` alone is not enough: the Deployment's update strategy is
    `Recreate`, so the old pod exits before the new one starts -- the default
    `RollingUpdate` adds a surge replica, and for that window two Flow Servers
    would hold two independent gates over the same jobs, neither one's release
    stopping the other's launches -- and the HorizontalPodAutoscaler for
    `flow-server` is capped at `max_replicas=1`, so nothing scales the
    Deployment out from under that. The job claim and mutation leases in the
    flow database exist so a *restarted* process cannot collide with the work
    of the one it replaced, not so two processes can run at once.

    If Flow Server ever became multi-replica -- which means changing all three
    -- this ordering would have to move into the database or into the Security
    Controller, because an in-process lock orders nothing across processes.
    Security Controller design section 8.3 states the same assumption.
    """

    def __init__(self, *, released: bool = False) -> None:
        self._releasing = asyncio.Lock()
        self._inFlightLaunches = 0
        self._noLaunchesInFlight = asyncio.Event()
        self._noLaunchesInFlight.set()
        self.released = released

    async def async_beginLaunch(self) -> bool:
        """Admit one launch, or refuse it because the job has been released.

        Waits while a release holds the gate, so a launch that asks during a
        release is answered after it -- with a refusal, which is the whole
        point: by then the references are gone.
        """
        async with self._releasing:
            if self.released:
                return False
            self._inFlightLaunches += 1
            self._noLaunchesInFlight.clear()
            return True

    def endLaunch(self) -> None:
        self._inFlightLaunches -= 1
        if self._inFlightLaunches == 0:
            self._noLaunchesInFlight.set()

    async def async_beginRelease(self) -> None:
        """Close the gate and wait for every launch already through it.

        Cancellation-safe, and it has to be: the wait below can be arbitrarily
        long -- it lasts as long as the slowest launch already inside the gate
        -- and the two callers that reach it are both cancellable. A CreateLoop
        stop cancels the task a teardown is running on, and a peer-cancelled
        `CancelJob` handler is cancelled by grpclib when the caller goes away.

        Cancelled here without this handler, the gate was left holding the lock
        with `released` already set: every later launch of that job blocked
        forever instead of being refused, and every later release of it blocked
        forever inside its `TaskGroup`. So the marker is put back and the lock
        is released before the cancellation propagates, which leaves the gate
        exactly as it was found. `asyncio.Lock.acquire` is itself
        cancellation-safe -- it does not leave the lock held -- so a
        cancellation before the acquire returns needs no undo.
        """
        await self._releasing.acquire()
        wasReleased = self.released
        self.released = True
        try:
            await self._noLaunchesInFlight.wait()
        except BaseException:
            self.released = wasReleased
            self._releasing.release()
            raise

    def endRelease(self) -> None:
        self._releasing.release()


class _JobReleasedError(Exception):
    """The job's identity references were released before this launch started.

    Raised under the job's launch lock, so it means the release has already
    happened (or is committed to happening) and no Pod may be created for this
    job any more. It is not a launch failure: the job is already terminal by
    every path that releases, so the fan-out aborts on it without running the
    failure teardown that would otherwise rewrite a CANCELLED job as FAILED.
    """


_activeMutationLeaseToken: contextvars.ContextVar[uuid.UUID | None] = contextvars.ContextVar(
    "active_mutation_lease_token",
    default=None,
)


def _iterExceptionChain(exc: BaseException):
    current: BaseException | None = exc
    seen: set[int] = set()
    while current is not None and id(current) not in seen:
        seen.add(id(current))
        yield current
        if current.__cause__ is not None:
            current = current.__cause__
            continue
        current = current.__context__


def _isRetryableDependencyError(exc: BaseException) -> bool:
    for chained in _iterExceptionChain(exc):
        if isinstance(chained, RetryDeadlineExceededError):
            return True
        if isinstance(chained, (ConnectionRefusedError, ConnectionResetError, FileNotFoundError)):
            return True
        if isinstance(chained, GRPCError) and chained.status in _RETRYABLE_DEPENDENCY_GRPC_STATUSES:
            return True
        if isinstance(chained, OSError):
            if chained.errno in (
                errno.ECONNREFUSED,
                errno.ECONNRESET,
                errno.EHOSTUNREACH,
                errno.ENETUNREACH,
                errno.ENOENT,
                errno.ETIMEDOUT,
            ):
                return True
            if "connection refused" in str(chained).lower():
                return True
    return False


def _isRetryableCleanupError(exc: BaseException) -> bool:
    for chained in _iterExceptionChain(exc):
        if isinstance(chained, FileNotFoundError):
            return False
        if isinstance(chained, GRPCError):
            if chained.status == Status.NOT_FOUND:
                return False
            if chained.status in _RETRYABLE_CLEANUP_GRPC_STATUSES:
                return True
            return False
        if isinstance(chained, (ConnectionRefusedError, ConnectionResetError, BrokenPipeError, TimeoutError)):
            return True
        if isinstance(chained, OSError):
            if chained.errno == errno.ENOENT:
                return False
            if chained.errno in (
                errno.ECONNREFUSED,
                errno.ECONNRESET,
                errno.EHOSTUNREACH,
                errno.ENETUNREACH,
                errno.EPIPE,
                errno.ETIMEDOUT,
            ):
                return True
            lowered = str(chained).lower()
            if "connection refused" in lowered or "connection reset" in lowered:
                return True
            return False
    return False


def _rpcExceptionTrap(rpcName: str):
    def _decorator(rpcMethod):
        @wraps(rpcMethod)
        async def _wrapped(self, *args, **kwargs):
            try:
                return await rpcMethod(self, *args, **kwargs)
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception(
                    "FlowServerService rpc exception trap service=%s rpc=%s",
                    self.__class__.__name__,
                    rpcName,
                )
                raise

        return _wrapped

    return _decorator


_FLOW_LOG_ATTR_ALIASES = {
    "app_id": lumesof_logging.LUMESOF_APP_ID,
    "cluster_id": lumesof_logging.LUMESOF_CLUSTER_ID,
    "controller_id": lumesof_logging.LUMESOF_CONTROLLER_ID,
    "exception": lumesof_logging.EXCEPTION,
    "executor_id": lumesof_logging.LUMESOF_EXECUTOR_ID,
    "job_id": lumesof_logging.LUMESOF_JOB_ID,
    "job_status": lumesof_logging.LUMESOF_JOB_STATUS,
    "link_ref": lumesof_logging.LUMESOF_LINK_REF,
    "node_id": lumesof_logging.LUMESOF_NODE_ID,
    "operator_name": lumesof_logging.LUMESOF_OPERATOR_NAME,
    "owner": lumesof_logging.LUMESOF_OWNER,
    "payload_type": lumesof_logging.LUMESOF_PAYLOAD_TYPE,
    "stage": lumesof_logging.LUMESOF_STAGE,
    "trace_id": lumesof_logging.TRACE_ID,
}
_FLOW_LOG_ALLOWED_ATTRS = {
    lumesof_logging.EVENT_OUTCOME,
    lumesof_logging.EXCEPTION,
    lumesof_logging.RPC_METHOD,
    lumesof_logging.TRACE_ID,
    lumesof_logging.LUMESOF_APP_ID,
    lumesof_logging.LUMESOF_CLUSTER_ID,
    lumesof_logging.LUMESOF_CONTROLLER_ID,
    lumesof_logging.LUMESOF_EXECUTOR_ID,
    lumesof_logging.LUMESOF_JOB_ID,
    lumesof_logging.LUMESOF_JOB_STATUS,
    lumesof_logging.LUMESOF_LINK_REF,
    lumesof_logging.LUMESOF_NODE_ID,
    lumesof_logging.LUMESOF_OPERATOR_NAME,
    lumesof_logging.LUMESOF_OWNER,
    lumesof_logging.LUMESOF_PAYLOAD_TYPE,
    lumesof_logging.LUMESOF_STAGE,
}


async def _async_completeThroughCancellation(
    coroutine,
    *,
    description: str,
    deferralSeconds: float,
    retain: set[asyncio.Task],
) -> None:
    """Run `coroutine` to completion even when the awaiting task is cancelled.

    The launch fan-out cancels its sibling tasks the moment one of them fails,
    and a cleanup that is *only* reachable from the frame being cancelled has
    no second chance: `_async_spinDownReleasedReplacement` and
    `_async_destroyOrphanedExecutor` are both destroying a resource no row
    names, so nothing else will ever find it. A cancellation landing in the
    middle of either one leaks a running executor and a live OpNet node with
    nothing left in the cluster that mentions them.

    `asyncio.shield` keeps the work running, but shield alone is not enough
    here: the awaiting frame gets the `CancelledError` immediately and the
    fan-out's `gather` moves on, so the cleanup would be racing a teardown that
    no longer waits for it. So the shielded task is awaited to completion
    before the cancellation is re-raised.

    There are no per-call deadlines on the destroy and delete stubs, so the
    wait is bounded here, by `deferralSeconds`; past it the cleanup is left
    running detached and the cancellation proceeds. `_async_retryCleanupOperation`
    bounds attempts, not time, and the destroy/delete semaphores bound
    concurrency, not time -- neither of them would ever end this wait, so a
    hung peer would hold a cancelled `StartJob` open for as long as it hangs.
    The detached task's outcome is logged when it finishes, so the work that
    outlived the wait is still observable.

    A detached task is held in `retain` until it finishes. The event loop is
    the only other thing referencing it, so without a strong reference nothing
    at shutdown knows it exists -- the server would close while a destroy was
    still in flight, and the task could be garbage collected mid-flight.
    `FlowServerService.async_close` drains `retain`, and `flow_server_main`
    calls it at shutdown before it closes the OpNet and executor channels,
    bounded by the deferral; a `SIGTERM` handler is a follow-up (see the PR
    description), so today that shutdown path runs only on a clean stop.

    The cancellation is re-raised afterwards, unchanged: this makes the cleanup
    uncancellable, not the caller.
    """
    def _logDetachedOutcome(detachedTask: asyncio.Task) -> None:
        retain.discard(detachedTask)
        if detachedTask.cancelled():
            logger.warning(f"detached cleanup was cancelled {description}")
            return
        detachedError = detachedTask.exception()
        if detachedError is not None:
            logger.warning(
                f"detached cleanup failed {description}", exc_info=detachedError
            )
            return
        logger.info(f"detached cleanup finished {description}")

    loop = asyncio.get_running_loop()
    task = asyncio.ensure_future(coroutine)
    cancellation: asyncio.CancelledError | None = None
    deadline: float | None = None
    while True:
        remaining = None if deadline is None else max(deadline - loop.time(), 0.0)
        try:
            await asyncio.wait_for(asyncio.shield(task), timeout=remaining)
        except asyncio.CancelledError as exc:
            if task.done():
                # The cleanup itself ended in cancellation rather than the
                # waiter being cancelled; there is nothing left to wait for.
                raise
            if cancellation is None:
                logger.info(
                    f"cancellation deferred until cleanup finished {description}"
                )
                deadline = loop.time() + deferralSeconds
            cancellation = exc
            continue
        except (asyncio.TimeoutError, TimeoutError):
            if not task.done():
                # The deferral expired. `wait_for` cancelled the shield, not
                # the shielded task, so the cleanup carries on without a
                # waiter; its outcome is logged when it lands.
                logger.warning(
                    f"cleanup still running after {deferralSeconds}s; letting "
                    f"the cancellation through {description}"
                )
                retain.add(task)
                task.add_done_callback(_logDetachedOutcome)
                assert cancellation is not None
                raise cancellation
            # `TimeoutError` is `asyncio.TimeoutError` on 3.11+, so a cleanup
            # that timed out against its own peer lands here too; that is a
            # cleanup failure, handled below like any other.
            logger.warning(
                f"cleanup raised while completing through cancellation "
                f"{description}",
                exc_info=True,
            )
        except Exception:
            # Both callers are best effort and log their own failures; a
            # cleanup that raised has already said so, and turning that into
            # the caller's exception would replace the reason the caller is
            # unwinding with the reason the cleanup failed.
            logger.warning(
                f"cleanup raised while completing through cancellation "
                f"{description}",
                exc_info=True,
            )
        break
    if cancellation is not None:
        raise cancellation


def _flowLogAttrs(**attrs: object) -> dict[str, object]:
    normalizedAttrs: dict[str, object] = {}
    for key, value in attrs.items():
        normalizedKey = _FLOW_LOG_ATTR_ALIASES.get(key, key)
        if normalizedKey not in _FLOW_LOG_ALLOWED_ATTRS:
            continue
        if value is None:
            continue
        if isinstance(value, uuid.UUID):
            normalizedAttrs[normalizedKey] = str(value)
        else:
            normalizedAttrs[normalizedKey] = value
    return normalizedAttrs


def _flowEventAttrs(*, outcome: str, **attrs: object) -> dict[str, object]:
    return _flowLogAttrs(**{lumesof_logging.EVENT_OUTCOME: outcome, **attrs})


def _overridesForHashing(
    request: flow_server_pb2.SubmitJobRequest,
) -> dict[str, dict[str, str]]:
    """`operator_init_args_overrides` as the plain mapping the hash takes.

    The IAM contract that defines the `submission_hash` claim declares no PyPI
    requirements and so cannot import protobuf; this is the one place the
    request's map field is turned into `{operator: {key: value}}`. The
    conversion is total -- every operator and every key -- so nothing an
    override can carry escapes the digest.
    """
    return {
        operatorName: dict(override.values)
        for operatorName, override in request.operator_init_args_overrides.items()
    }


def _jobLoggingContext(*, jobId: uuid.UUID | str):
    return lumesof_logging.loggingContext(
        **{
            lumesof_logging.LUMESOF_JOB_ID: str(jobId),
        }
    )


_LINK_TYPE_REGULAR = "REGULAR"
_LINK_TYPE_GATHERER_SUBLINK = "GATHERER_SUBLINK"
_LINK_TYPE_SYNC_INJECTOR = "SYNC_INJECTOR"
_LINK_TYPE_ASYNC_INJECTOR = "ASYNC_INJECTOR"
_LINK_TYPE_SYNC_RETRIEVER = "SYNC_RETRIEVER"
# Dataflow model §7.1: a call edge, CALL ports to one SERVICE port.
_LINK_TYPE_CALL = "CALL"
_PORT_KIND_CALL = "CALL"
_PORT_KIND_SERVICE = "SERVICE"
_PORT_KIND_SCATTER = "SCATTER"
_PORT_KIND_GATHER = "GATHER"
_SYNC_SCATTER_GATHER_SUBPORT_NAME = "sync"
_SCATTER_GATHER_SYNTHETIC_PORT_TYPE_URL = "type.googleapis.com/lumecode.lumeflow.runtime.v1.ScatterGatherPort"
_JOB_TYPE_SYNCHRONOUS = "SYNCHRONOUS"
_JOB_TYPE_ASYNCHRONOUS = "ASYNCHRONOUS"
_LUMESOF_OTEL_SERVICE_NAME_ENV = lumesof_logging.LUMESOF_OTEL_SERVICE_NAME_ENV
_LUMESOF_LOG_LEVEL_ENV = lumesof_logging.LOG_LEVEL_ENV
_SYNC_RPC_MODE_SUBSTRATE_ONLY = "substrate_only"

#: Boundary design §11 "Handle source": the bound on one cache miss's
#: `GetOrCreateSyncScatterGatherHandles`. Every concurrent caller for the job
#: waits on that one call, so a hung OpNet Manager must end it rather than hold
#: the job's entry forever; the next call after it fails starts a new one.
_SYNC_CONNECTION_ID_FETCH_TIMEOUT_SECONDS = 10.0
#: The bound on one `GetOrCreateSyncScatterGatherHandles` attempt of a job's
#: create (`_async_persistInjectorLinkRefForJob`); the dependency retry tries
#: again after it, within its own deadline.
DEFAULT_SYNC_HANDLE_ATTEMPT_TIMEOUT_SECONDS = 10.0


@dataclass(frozen=True)
class _SyncConnectionIds:
    """A synchronous job's connection IDs, held in Flow Server memory only.

    Both are capabilities (boundary design §11, substrate design §16): never
    persisted, never logged. `repr` is suppressed so a stray log of the object
    cannot print them.
    """

    producerHandle: str
    returnConsumerHandle: str

    def __repr__(self) -> str:
        return "_SyncConnectionIds(<redacted>)"


def _egressOperatorAndPort(endpoint: dag_pb2.EndpointRef) -> tuple[str, str]:
    """Return the operator and port of one producer endpoint, or ("", "").

    A subport producer's port is `<port>/<subport>`.
    """

    endpointKind = endpoint.WhichOneof("endpoint")
    if endpointKind == "port":
        return (endpoint.port.operator, endpoint.port.port)
    if endpointKind == "subport":
        return (endpoint.subport.operator, f"{endpoint.subport.port}/{endpoint.subport.subport}")
    return ("", "")


def _egressOperatorsAndPorts(link: dag_pb2.Link) -> list[tuple[str, str]]:
    """Return the operator and port of every producer of the link, in DAG order (dataflow model §2)."""

    return [_egressOperatorAndPort(endpoint) for endpoint in link.egress_endpoints]


def _singleEgressOperatorAndPort(link: dag_pb2.Link) -> tuple[str, str]:
    """Return the operator and port of the link's only producer, or ("", "").

    For the links that have exactly one producer (dataflow model §2): a
    scatter or gather branch link and the sync retriever. A link with no
    producer, or with more than one, answers ("", "").
    """

    if len(link.egress_endpoints) != 1:
        return ("", "")
    return _egressOperatorAndPort(link.egress_endpoints[0])


def _resolveScatterGatherPortPayloadType(
    *,
    subports: list[dag_pb2.ScatterSubport] | list[dag_pb2.GatherSubport],
) -> opnet_types_pb2.OpNetPayloadType:
    """Derive a stable payload type for logical scatter/gather ports.

    Logical scatter/gather ports can fan out/fan in heterogeneous payload types per subport.
    OpNet node-port contracts require a single payload type per logical port binding, so we:
    1) use the common subport payload when all subports agree, or
    2) fall back to a synthetic payload descriptor when they differ.
    """
    if not subports:
        return opnet_types_pb2.OpNetPayloadType(
            serialization_format=opnet_types_pb2.OpNetPayloadType.PROTO,
            type_url=_SCATTER_GATHER_SYNTHETIC_PORT_TYPE_URL,
        )

    first_payload = opnet_types_pb2.OpNetPayloadType()
    first_payload.CopyFrom(subports[0].payload_type)
    first_serialized = first_payload.SerializeToString()
    if first_payload.type_url:
        all_match = True
        for subport in subports[1:]:
            if subport.payload_type.SerializeToString() != first_serialized:
                all_match = False
                break
        if all_match:
            return first_payload

    return opnet_types_pb2.OpNetPayloadType(
        serialization_format=opnet_types_pb2.OpNetPayloadType.PROTO,
        type_url=_SCATTER_GATHER_SYNTHETIC_PORT_TYPE_URL,
    )


@asynccontextmanager
async def _async_transaction(session: AsyncSession):
    async with sqldb_utils.async_transactionContext(existing_session=session) as tx_ctx:
        yield tx_ctx.session


class FlowServerService(flow_server_grpc.FlowServerBase):
    """Async grpclib servicer that fronts the flow server RPCs."""

    def __init__(
        self,
        *,
        session_maker: async_sessionmaker[AsyncSession],
        cluster_id: uuid.UUID,
        opnet_manager_client: object | None = None,
        executor_control_client: object | None = None,
        enableCreateLoop: bool = True,
        createLoopIntervalSeconds: float = 1.0,
        createLoopBatchSize: int = 50,
        mutationLeaseSeconds: float = DEFAULT_MUTATION_LEASE_SECONDS,
        syncHandleAttemptTimeoutSeconds: float = DEFAULT_SYNC_HANDLE_ATTEMPT_TIMEOUT_SECONDS,
        opnetControllerTarget: str | None = None,
        sidecarGrpcOpnetTarget: str | None = None,
        sidecarBraftSubstrateTarget: str | None = None,
        sidecarBraftNodeControlTarget: str | None = None,
        sidecarBraftDataPlaneTarget: str | None = None,
        sidecarBraftControlTarget: str | None = None,
        sidecarLogLevel: str | None = None,
        sidecarOperatorConnectMaxAttempts: int = DEFAULT_SIDECAR_OPERATOR_CONNECT_MAX_ATTEMPTS,
        sidecarOperatorConnectBackoffMs: int = DEFAULT_SIDECAR_OPERATOR_CONNECT_BACKOFF_MS,
        operatorDeliveryLeaseMs: int = DEFAULT_OPERATOR_DELIVERY_LEASE_MS,
        startJobLeaseSeconds: float = 180.0,
        startJobLaunchMaxParallelism: int = DEFAULT_START_JOB_LAUNCH_MAX_PARALLELISM,
        startJobOperatorReadyTimeoutSeconds: float = DEFAULT_START_JOB_OPERATOR_READY_TIMEOUT_SECONDS,
        startJobOperatorLaunchTimeoutSeconds: float = DEFAULT_START_JOB_OPERATOR_LAUNCH_TIMEOUT_SECONDS,
        startJobOperatorNonresponsiveTimeoutSeconds: float = DEFAULT_START_JOB_OPERATOR_NONRESPONSIVE_TIMEOUT_SECONDS,
        startJobOperatorReadyPollIntervalSeconds: float = DEFAULT_START_JOB_OPERATOR_READY_POLL_INTERVAL_SECONDS,
        startJobOperatorReadyHeartbeatRecencySeconds: float = DEFAULT_START_JOB_OPERATOR_READY_HEARTBEAT_RECENCY_SECONDS,
        startJobCleanupMaxAttempts: int = DEFAULT_START_JOB_CLEANUP_MAX_ATTEMPTS,
        startJobCleanupBackoffMs: int = DEFAULT_START_JOB_CLEANUP_BACKOFF_MS,
        cleanupCancellationDeferralSeconds: float = (
            DEFAULT_CLEANUP_CANCELLATION_DEFERRAL_SECONDS
        ),
        createExecutorsMaxParallelism: int = DEFAULT_CREATE_EXECUTORS_MAX_PARALLELISM,
        cancelJobDestroyMaxParallelism: int = DEFAULT_CANCEL_JOB_DESTROY_MAX_PARALLELISM,
        configServiceTarget: str = "",
        launchSettings: kubernetes_launch.KubernetesLaunchSettings | None = None,
        tlsCaCertPath: str = "",
        securityControllerClient: SecurityControllerClient | None = None,
        clusterDefaultWorkloadIdentity: str = "",
        reportLiveJobsIntervalSeconds: float = (
            DEFAULT_REPORT_LIVE_JOBS_INTERVAL_SECONDS
        ),
        debugHoldGcIntervalSeconds: float = DEFAULT_DEBUG_HOLD_GC_INTERVAL_SECONDS,
        identityReadyTimeoutSeconds: float = IDENTITY_READY_TIMEOUT_SECONDS,
        identityReadyPollIntervalSeconds: float = (
            IDENTITY_READY_POLL_INTERVAL_SECONDS
        ),
        releasedJobIdCapacity: int = RELEASED_JOB_ID_CAPACITY,
        monotonic=time.monotonic,
        async_sleep=None,
    ) -> None:
        if opnet_manager_client is None or executor_control_client is None:
            logger.fatal(
                "FlowServerService requires opnet_manager_client and executor_control_client."
            )
            raise RuntimeError("FlowServerService missing required clients.")
        self._session_maker = session_maker
        self._cluster_id = cluster_id
        self._opnet_manager_client = opnet_manager_client
        self._executor_control_client = executor_control_client
        if mutationLeaseSeconds <= 0:
            raise ValueError(
                f"mutationLeaseSeconds must be > 0, got {mutationLeaseSeconds}"
            )
        if startJobLeaseSeconds <= 0:
            raise ValueError(f"startJobLeaseSeconds must be > 0, got {startJobLeaseSeconds}")
        if startJobLaunchMaxParallelism < 1:
            raise ValueError(
                f"startJobLaunchMaxParallelism must be >= 1, got {startJobLaunchMaxParallelism}"
            )
        if startJobOperatorReadyTimeoutSeconds <= 0:
            raise ValueError(
                "startJobOperatorReadyTimeoutSeconds must be > 0, "
                f"got {startJobOperatorReadyTimeoutSeconds}"
            )
        if startJobOperatorLaunchTimeoutSeconds <= 0:
            raise ValueError(
                "startJobOperatorLaunchTimeoutSeconds must be > 0, "
                f"got {startJobOperatorLaunchTimeoutSeconds}"
            )
        if startJobOperatorNonresponsiveTimeoutSeconds < 0:
            raise ValueError(
                "startJobOperatorNonresponsiveTimeoutSeconds must be >= 0, "
                f"got {startJobOperatorNonresponsiveTimeoutSeconds}"
            )
        if startJobOperatorReadyPollIntervalSeconds <= 0:
            raise ValueError(
                "startJobOperatorReadyPollIntervalSeconds must be > 0, "
                f"got {startJobOperatorReadyPollIntervalSeconds}"
            )
        if startJobOperatorReadyHeartbeatRecencySeconds < 0:
            raise ValueError(
                "startJobOperatorReadyHeartbeatRecencySeconds must be >= 0, "
                f"got {startJobOperatorReadyHeartbeatRecencySeconds}"
            )
        if startJobCleanupMaxAttempts < 1:
            raise ValueError(
                f"startJobCleanupMaxAttempts must be >= 1, got {startJobCleanupMaxAttempts}"
            )
        if startJobCleanupBackoffMs < 0:
            raise ValueError(
                f"startJobCleanupBackoffMs must be >= 0, got {startJobCleanupBackoffMs}"
            )
        if cleanupCancellationDeferralSeconds <= 0:
            raise ValueError(
                "cleanupCancellationDeferralSeconds must be > 0, "
                f"got {cleanupCancellationDeferralSeconds}"
            )
        if createExecutorsMaxParallelism < 1:
            raise ValueError(
                f"createExecutorsMaxParallelism must be >= 1, got {createExecutorsMaxParallelism}"
            )
        if cancelJobDestroyMaxParallelism < 1:
            raise ValueError(
                "cancelJobDestroyMaxParallelism must be >= 1, "
                f"got {cancelJobDestroyMaxParallelism}"
            )
        self._enableCreateLoop = enableCreateLoop
        self._createLoopIntervalSeconds = createLoopIntervalSeconds
        self._createLoopBatchSize = createLoopBatchSize
        self._mutationLeaseSeconds = mutationLeaseSeconds
        self._mutationLeaseOwnerId = uuid.uuid4()
        self._createLoopStopEvent = asyncio.Event()
        self._createLoopTask: asyncio.Task[None] | None = None
        # Each claimed job's processing, by job id, while it runs. The create
        # loop does not wait for them: one job whose create is stuck must not
        # hold back the others, or the next pass (new submissions, retries of
        # jobs that hit a serialization conflict). A job still in here is not
        # started again.
        self._createLoopJobTasks: dict[uuid.UUID, asyncio.Task[None]] = {}
        self._opnetControllerTarget = opnetControllerTarget or ""
        self._sidecarGrpcOpnetTarget = sidecarGrpcOpnetTarget or self._opnetControllerTarget
        sidecarBraftSubstrateTargetResolved = sidecarBraftSubstrateTarget or ""
        self._sidecarBraftNodeControlTarget = (
            sidecarBraftNodeControlTarget or sidecarBraftSubstrateTargetResolved
        )
        self._sidecarBraftDataPlaneTarget = (
            sidecarBraftDataPlaneTarget or sidecarBraftSubstrateTargetResolved
        )
        self._sidecarBraftControlTarget = (
            sidecarBraftControlTarget or self._opnetControllerTarget
        )
        self._sidecarLogLevel = (sidecarLogLevel or "").strip().upper()
        if sidecarOperatorConnectMaxAttempts < 1:
            raise ValueError(
                f"sidecarOperatorConnectMaxAttempts must be >= 1, got {sidecarOperatorConnectMaxAttempts}"
            )
        if sidecarOperatorConnectBackoffMs < 0:
            raise ValueError(
                f"sidecarOperatorConnectBackoffMs must be >= 0, got {sidecarOperatorConnectBackoffMs}"
            )
        self._sidecarOperatorConnectMaxAttempts = sidecarOperatorConnectMaxAttempts
        self._sidecarOperatorConnectBackoffMs = sidecarOperatorConnectBackoffMs
        if operatorDeliveryLeaseMs <= 0:
            raise ValueError(f"operatorDeliveryLeaseMs must be > 0, got {operatorDeliveryLeaseMs}")
        self._operatorDeliveryLeaseMs = int(operatorDeliveryLeaseMs)
        # Supplied directly, or resolved from cluster configuration on first use.
        #
        # The direct form exists because `_async_getRequiredConfigString`
        # short-circuits to "" when no config service is configured, which makes
        # *every* required key look absent rather than unreadable -- so an
        # embedded Flow Server with no config service (the standalone test
        # driver) would fail every Kubernetes-shaped launch with
        # FAILED_PRECONDITION naming the first key it happened to check. Passing
        # the settings in is the honest answer for a caller that already knows
        # them: it skips a lookup that has no source, rather than teaching the
        # lookup to invent defaults for a real cluster.
        self._kubernetesLaunchSettings: (
            kubernetes_launch.KubernetesLaunchSettings | None
        ) = launchSettings
        self._kubernetesLaunchSettingsLock = asyncio.Lock()
        self._kubernetesLaunchMetrics = kubernetes_launch.KubernetesLaunchMetrics()
        self._startJobLeaseSeconds = startJobLeaseSeconds
        self._startJobLaunchMaxParallelism = startJobLaunchMaxParallelism
        self._startJobOperatorReadyTimeoutSeconds = startJobOperatorReadyTimeoutSeconds
        self._startJobOperatorLaunchTimeoutSeconds = startJobOperatorLaunchTimeoutSeconds
        self._startJobOperatorNonresponsiveTimeoutSeconds = startJobOperatorNonresponsiveTimeoutSeconds
        self._startJobOperatorReadyPollIntervalSeconds = startJobOperatorReadyPollIntervalSeconds
        self._startJobOperatorReadyHeartbeatRecencySeconds = startJobOperatorReadyHeartbeatRecencySeconds
        self._startJobCleanupMaxAttempts = startJobCleanupMaxAttempts
        self._startJobCleanupBackoffMs = startJobCleanupBackoffMs
        self._cleanupCancellationDeferralSeconds = cleanupCancellationDeferralSeconds
        self._startJobOperatorReadyTimeoutSecondsResolved: float | None = None
        self._startJobOperatorLaunchTimeoutSecondsResolved: float | None = None
        self._startJobOperatorNonresponsiveTimeoutSecondsResolved: float | None = None
        self._startJobOperatorReadyPollIntervalSecondsResolved: float | None = None
        self._startJobOperatorReadyHeartbeatRecencySecondsResolved: float | None = None
        self._startJobOperatorReadyConfigLock = asyncio.Lock()
        self._createExecutorsMaxParallelism = createExecutorsMaxParallelism
        self._cancelJobDestroyMaxParallelism = cancelJobDestroyMaxParallelism
        self._configServiceTarget = configServiceTarget.strip()
        self._tlsCaCertPath = tlsCaCertPath.strip()
        self._dependencyRetry = RetryUntilReady(
            isRetryableError=_isRetryableDependencyError,
        )
        if syncHandleAttemptTimeoutSeconds <= 0:
            raise ValueError(
                "syncHandleAttemptTimeoutSeconds must be > 0, "
                f"got {syncHandleAttemptTimeoutSeconds}"
            )
        self._syncHandleAttemptTimeoutSeconds = float(syncHandleAttemptTimeoutSeconds)
        # `None` is the transitional bypass of design §8.3: no capability token
        # is required, nothing is admitted or released, and every operator Pod
        # is placed in the legacy operator namespace. Nothing here refuses it,
        # and nothing in `flow_server_main` does either -- it is the posture
        # every cluster is in until a Security Controller is deployed, and
        # `_buildSecurityControllerClient` logs one warning for it at startup.
        # This class in particular cannot judge it: it does not know which
        # executor backend it is driving, so it cannot tell a laptop from a
        # cluster that has not been given a controller yet.
        self._securityControllerClient = securityControllerClient
        self._clusterDefaultWorkloadIdentity = (
            clusterDefaultWorkloadIdentity or ""
        ).strip()
        if self._securityControllerClient is not None:
            if not self._clusterDefaultWorkloadIdentity:
                raise ValueError(
                    "clusterDefaultWorkloadIdentity is required when a Security "
                    "Controller client is configured: every operator that names "
                    "no identity resolves to it, so a job with an unannotated "
                    "operator could not be admitted without one."
                )
            # Parsed once, at construction, rather than per submission. A
            # cluster configured with a default that is not a service principal
            # is broken for every job that ever omits an annotation, and that
            # must surface where the value was set.
            identity_resolution.parseIdentityAnnotation(
                self._clusterDefaultWorkloadIdentity,
                subject="cluster default workload identity",
            )
        if reportLiveJobsIntervalSeconds <= 0:
            raise ValueError(
                "reportLiveJobsIntervalSeconds must be > 0, "
                f"got {reportLiveJobsIntervalSeconds}"
            )
        self._reportLiveJobsIntervalSeconds = reportLiveJobsIntervalSeconds
        if debugHoldGcIntervalSeconds <= 0:
            raise ValueError(
                "debugHoldGcIntervalSeconds must be > 0, "
                f"got {debugHoldGcIntervalSeconds}"
            )
        self._debugHoldGcIntervalSeconds = debugHoldGcIntervalSeconds
        self._debugHoldGcStopEvent = asyncio.Event()
        self._debugHoldGcTask: asyncio.Task[None] | None = None
        self._identityReadyTimeoutSeconds = identityReadyTimeoutSeconds
        self._identityReadyPollIntervalSeconds = identityReadyPollIntervalSeconds
        self._monotonic = monotonic
        self._async_sleep = async_sleep if async_sleep is not None else asyncio.sleep
        self._reportLiveJobsStopEvent = asyncio.Event()
        self._reportLiveJobsTask: asyncio.Task[None] | None = None
        # Capability token ids that have been admitted but whose job row has
        # not committed yet.
        #
        # `SubmitJob` admits *before* it inserts, by design: a refused job must
        # leave no row behind. That opens a window in which the Security
        # Controller holds references for a job the flow database cannot show,
        # and reconciliation reads the flow database. Without this set a
        # `ReportLiveJobs` whose listing ran inside that window would report the
        # admission as dead, the Security Controller would drop its references,
        # and the insert would then succeed into a job whose first launch
        # cannot resolve its identity. Flow Server is the single writer of
        # those rows, so the window is entirely inside this process and an
        # in-memory set closes it.
        #
        # An entry is dropped when the insert leaves, committed, failed or
        # cancelled. A cancelled insert may or may not have committed, so
        # nothing is released for it: a committed row is in the next listing,
        # and an uncommitted one is returned by reconciliation once
        # `RECONCILIATION_GRACE_SECONDS` has passed.
        self._inFlightAdmissions: set[uuid.UUID] = set()
        # Serializes each operator launch of a job against that job's release.
        # `ResolveServiceAccount` is a point-in-time answer, so a launch that
        # resolved before a concurrent `ReleaseJob` would otherwise create a Pod
        # in a namespace the Security Controller is already tearing down. Flow
        # Server is the only caller of both, so the ordering is its to keep.
        # Gates are created on demand and dropped once the job is released, so
        # the map is bounded by the jobs currently launching.
        self._jobLaunchGates: dict[uuid.UUID, _JobLaunchGate] = {}
        # The jobs this process has released. Kept after the gate is dropped:
        # it is what makes a launch that starts *after* a release abort instead
        # of resolving an admission that no longer exists.
        #
        # Bounded rather than dropped on the terminal transition, because the
        # terminal transition is where the marker is *added*: every caller of
        # `_async_releaseJobIdentities` is already on a FINISHED, FAILED or
        # CANCELLED path, so dropping it there would delete it in the same call
        # that wrote it and the gate it guards would never close. An LRU of
        # `RELEASED_JOB_ID_CAPACITY` is the bound instead: a launch can only
        # race a release it is concurrent with, so the entries that matter are
        # always the newest, and the oldest 10,000-jobs-ago entry cannot be one
        # of them. Insertion-ordered `dict` keys are the LRU; nothing re-reads
        # an entry, so insertion order *is* recency here.
        self._releasedJobIds: dict[uuid.UUID, None] = {}
        if releasedJobIdCapacity < 1:
            raise ValueError("releasedJobIdCapacity must be at least 1")
        self._releasedJobIdCapacity = releasedJobIdCapacity
        # Cleanups that outlived their cancellation deferral and are still
        # running detached. The loop holds the only other reference to such a
        # task, so this set is what keeps it alive and what `async_close` waits
        # on; entries remove themselves when the task finishes.
        self._detachedCleanups: set[asyncio.Task] = set()
        # Boundary design §11 "Handle source": each running synchronous job's
        # connection IDs (its controller node's scatterer producer and gatherer
        # consumer), fetched from OpNet Manager on the first
        # `GetJobIngressLinkRefByAppId` that misses and kept only here, never
        # in the Flow DB. One task per job: concurrent misses await the same
        # call (single flight), and a completed task is the cached entry. An
        # entry is dropped when its job ends (`_dropSyncConnectionIds`), so the
        # map is bounded by the active synchronous jobs; a failed fetch is
        # dropped too, so the next call fetches again. A restarted Flow Server
        # starts empty and refetches.
        self._syncConnectionIds: dict[uuid.UUID, asyncio.Future[_SyncConnectionIds]] = {}
        self._startCreateLoopIfEnabled()

    def _startCreateLoopIfEnabled(self) -> None:
        if not self._enableCreateLoop:
            return
        try:
            asyncio.get_running_loop()
        except RuntimeError:
            logger.warning("CreateLoop not started: no running event loop in constructor context")
            return
        self._createLoopTask = asyncio.create_task(self._async_createLoop())

    @property
    def cleanupCancellationDeferralSeconds(self) -> float:
        """The bound this service puts on any wait it cannot let hang.

        Read by `flow_server_main` to bound its `async_close` on the shutdown
        path, so the binary uses the same deferral the drain inside that close
        already uses rather than a second, independently drifting constant.
        """
        return self._cleanupCancellationDeferralSeconds

    async def async_close(self) -> None:
        # In-flight connection-ID fetches would otherwise outlive the OpNet
        # channel and session maker their owner closes next.
        connectionIdEntries = list(self._syncConnectionIds.values())
        self._syncConnectionIds.clear()
        for entry in connectionIdEntries:
            if not entry.done():
                entry.cancel()
        await asyncio.gather(*connectionIdEntries, return_exceptions=True)
        await self.async_stopCreateLoop()
        await self.async_stopReportLiveJobsLoop()
        await self.async_stopDebugHoldGcLoop()
        await self._async_drainDetachedCleanups()
        if self._securityControllerClient is not None:
            await self._securityControllerClient.async_close()

    async def _async_drainDetachedCleanups(self) -> None:
        """Give the cleanups that outlived their deferral a chance to finish.

        Reached from `async_close`, which `flow_server_main` calls on the
        shutdown path after the gRPC server is closed and before it closes the
        OpNet and executor channels these cleanups are still calling on. That
        call is itself bounded by the deferral, so a peer that hangs earlier in
        `async_close` cannot starve this drain of its whole budget. Nothing
        installs a `SIGTERM` handler yet, so on a pod roll this path does not
        run at all; that handler is a follow-up (see the PR description).

        Each one is destroying an executor or an OpNet node that no row names,
        so closing out from under it leaks exactly what the cleanup exists to
        reclaim. The wait is bounded by the same deferral the cancellation used
        -- this is a close path, not a place to hang -- and whatever is still
        running is logged rather than cancelled: the loop shutting down will
        end it, and the count is the signal that it did.
        """
        pending = set(self._detachedCleanups)
        if not pending:
            return
        _, stillRunning = await asyncio.wait(
            pending, timeout=self._cleanupCancellationDeferralSeconds
        )
        if stillRunning:
            logger.warning(
                f"closing with {len(stillRunning)} detached cleanup(s) still "
                f"running"
            )

    # ------------------------------------------------- identity reconciliation

    async def async_startReportLiveJobsLoop(self) -> None:
        """Report the live set now, then every interval. Design §8.3.

        Started explicitly by `flow_server_main` rather than from the
        constructor: the first report happens immediately, and a report is a
        call that can release identity references, which is not something a
        half-constructed test double should trigger by existing.
        """
        if self._securityControllerClient is None:
            return
        if (
            self._reportLiveJobsTask is not None
            and not self._reportLiveJobsTask.done()
        ):
            return
        self._reportLiveJobsStopEvent.clear()
        # At startup, before the timer: a Flow Server that crashed between a job
        # ending and its `ReleaseJob` left a reference behind, and the restart is
        # the first moment anything can notice.
        await self.async_reportLiveJobsOnce()
        self._reportLiveJobsTask = asyncio.create_task(
            self._async_reportLiveJobsLoop()
        )

    async def async_stopReportLiveJobsLoop(self) -> None:
        task = self._reportLiveJobsTask
        if task is None:
            return
        self._reportLiveJobsStopEvent.set()
        try:
            await task
        finally:
            self._reportLiveJobsTask = None

    async def _async_reportLiveJobsLoop(self) -> None:
        while not self._reportLiveJobsStopEvent.is_set():
            try:
                await asyncio.wait_for(
                    self._reportLiveJobsStopEvent.wait(),
                    timeout=self._reportLiveJobsIntervalSeconds,
                )
                return
            except asyncio.TimeoutError:
                pass
            await self.async_reportLiveJobsOnce()

    # ------------------------------------------------------ debug-hold release

    async def async_startDebugHoldGcLoop(self) -> None:
        """Release preserved jobs whose finite hold has run out. Design 9.2.

        Started explicitly by `flow_server_main`, like the ReportLiveJobs loop,
        so a test double does not start deleting jobs by being constructed. Due
        rows are read from the database, so a hold that ran out while no Flow
        Server was up is released on the next process's first pass.
        """
        if self._debugHoldGcTask is not None and not self._debugHoldGcTask.done():
            return
        self._debugHoldGcStopEvent.clear()
        self._debugHoldGcTask = asyncio.create_task(self._async_debugHoldGcLoop())

    async def async_stopDebugHoldGcLoop(self) -> None:
        task = self._debugHoldGcTask
        if task is None:
            return
        self._debugHoldGcStopEvent.set()
        try:
            await task
        finally:
            self._debugHoldGcTask = None

    async def _async_debugHoldGcLoop(self) -> None:
        while not self._debugHoldGcStopEvent.is_set():
            try:
                await self.async_releaseDueDebugHoldsOnce()
            except Exception:
                # A pass that fails is retried on the next one; the loop is the
                # only thing that ever releases a finite hold, so it must not die.
                logger.warning("Debug-hold GC pass failed; retrying next tick", exc_info=True)
            try:
                await asyncio.wait_for(
                    self._debugHoldGcStopEvent.wait(),
                    timeout=self._debugHoldGcIntervalSeconds,
                )
                return
            except asyncio.TimeoutError:
                pass

    async def async_releaseDueDebugHoldsOnce(self) -> list[uuid.UUID]:
        """One GC pass: DeleteJob every job whose debug hold is due.

        Returns the ids released. Each goes through `_async_deleteTerminalJob`,
        the DeleteJob path itself, so a released job ends exactly as a
        `:delete` would: executors and OpNet resources destroyed, row deleted. A
        job that fails to delete keeps its row, still due, for the next pass.
        """
        async with self._session_maker() as session:
            dueJobIds = list(
                (
                    await session.execute(
                        select(TabFlowJobs.id)
                        .where(
                            TabFlowJobs.debug_hold_until.is_not(None)
                            & (TabFlowJobs.debug_hold_until <= func.now())
                        )
                        .order_by(TabFlowJobs.debug_hold_until)
                        .limit(DEBUG_HOLD_GC_BATCH_LIMIT)
                    )
                ).scalars()
            )
        released: list[uuid.UUID] = []
        for jobId in dueJobIds:
            # A pass is up to a batch of Destroy fan-outs; stopping between
            # jobs keeps `async_close` from being cut off before it drains the
            # detached cleanups. The rest stay due for the next process.
            if self._debugHoldGcStopEvent.is_set():
                break
            with _jobLoggingContext(jobId=jobId):
                try:
                    await self._async_deleteTerminalJob(jobId)
                except Exception as exc:
                    if isinstance(exc, GRPCError) and exc.status == Status.NOT_FOUND:
                        logger.info(
                            "Debug-hold GC found the job already deleted",
                            extra=_flowLogAttrs(),
                        )
                        continue
                    logger.warning(
                        f"Debug-hold GC failed to release job_id={jobId}; "
                        "retrying next tick",
                        exc_info=True,
                        extra=_flowLogAttrs(),
                    )
                    continue
                released.append(jobId)
                structuredLogger.info(
                    "Debug hold expired; released the preserved job",
                    event="lumeflow.flow.debug_hold.released",
                    attrs=_flowEventAttrs(
                        outcome="success",
                        cluster_id=str(self._cluster_id),
                        job_id=str(jobId),
                    ),
                )
        return released

    async def async_reportLiveJobsOnce(self) -> list[uuid.UUID]:
        """One reconciliation pass. Returns what the Security Controller released.

        `as_of` is read from the database *before* anything is listed, and that
        ordering is the whole safety argument: the Security Controller spares
        any job admitted after the stamp, so a job admitted while this listing
        was in flight -- which could not have appeared in it -- keeps its
        references. Taking the stamp afterwards, or from this process's own
        clock, is exactly the value that would tear down a starting job.

        The live set is the union of the table's live token ids and the
        admissions still in flight, and the in-flight snapshot is taken
        *between* the stamp and the listing. That order is what makes the union
        complete: an admission made before `as_of` either commits before the
        listing, and the listing sees it, or it is still in flight when the
        snapshot is taken, because its entry is only dropped once the insert
        has left. Snapshotting after the listing instead would lose an
        admission that committed in between.

        An admission the Security Controller committed before `as_of` whose
        `AdmitJob` response has not reached this process yet is in neither set;
        the grace window is what spares it, and it is the reason the window is
        not zero in production.
        """
        if self._securityControllerClient is None:
            return []
        try:
            async with self._session_maker() as session:
                asOf = (await session.execute(select(func.now()))).scalar_one()
                inFlightTokenIds = list(self._inFlightAdmissions)
                # Token ids, not job ids: the Security Controller keys every
                # admission on the `jti` and has never seen a job id. Rows with
                # no token id are jobs admitted by no one -- local-development
                # submissions -- and reporting a NULL would be reporting
                # nothing, so they are left out of the live set entirely
                # rather than sent as an id the other side cannot match.
                liveTokenIds = list(
                    (
                        await session.execute(
                            select(TabFlowJobs.capability_token_id).where(
                                TabFlowJobs.status.not_in(_TERMINAL_JOB_STATUSES),
                                TabFlowJobs.capability_token_id.is_not(None),
                            )
                        )
                    )
                    .scalars()
                    .all()
                )
        except SQLAlchemyError:
            logger.warning(
                "ReportLiveJobs skipped: the live set could not be read",
                exc_info=True,
            )
            return []
        if asOf.tzinfo is None:
            asOf = asOf.replace(tzinfo=timezone.utc)
        # Deduplicated rather than concatenated: an admission can be in both,
        # and reporting an id twice is a request that says the same thing at
        # twice the size.
        liveTokenIds = list(dict.fromkeys([*liveTokenIds, *inFlightTokenIds]))
        try:
            released = await self._securityControllerClient.async_reportLiveJobs(
                live_capability_token_ids=liveTokenIds, as_of=asOf
            )
        except Exception:
            logger.warning("ReportLiveJobs failed; retrying next tick", exc_info=True)
            return []
        if released:
            logger.info(
                "ReportLiveJobs released stale identity references count=%d "
                "capability_token_ids=%s",
                len(released),
                ",".join(str(tokenId) for tokenId in released),
            )
        return released

    async def async_startCreateLoop(self) -> None:
        if not self._enableCreateLoop:
            return
        if self._createLoopTask is not None and not self._createLoopTask.done():
            return
        self._createLoopStopEvent.clear()
        self._createLoopTask = asyncio.create_task(self._async_createLoop())

    async def async_stopCreateLoop(self) -> None:
        task = self._createLoopTask
        if task is not None:
            self._createLoopStopEvent.set()
            try:
                await task
            finally:
                self._createLoopTask = None
        # Jobs still being processed stop with the loop; a stopped job keeps
        # its mutation lease until it expires, and the next claim resumes it.
        jobTasks = list(self._createLoopJobTasks.values())
        for jobTask in jobTasks:
            jobTask.cancel()
        if jobTasks:
            await asyncio.gather(*jobTasks, return_exceptions=True)

    async def _async_awaitCreateLoopJobs(self) -> None:
        """Waits until every job the create loop started has finished."""

        while self._createLoopJobTasks:
            await asyncio.gather(
                *list(self._createLoopJobTasks.values()), return_exceptions=True
            )

    def _buildCreateLoopStaleInterval(self):
        return text("INTERVAL '60 seconds'")

    def _buildMutationLeaseInterval(self):
        leaseSeconds = max(1, int(self._mutationLeaseSeconds))
        return text(f"INTERVAL '{leaseSeconds} seconds'")

    def _buildMutationLeaseAvailabilityPredicate(self):
        return (
            (TabFlowJobs.mutation_lease_owner_id.is_(None))
            | (TabFlowJobs.mutation_lease_token.is_(None))
            | (TabFlowJobs.mutation_lease_expires_ts.is_(None))
            | (TabFlowJobs.mutation_lease_expires_ts <= func.now())
        )

    def _buildCreateLoopClaimEligibilityPredicate(self):
        leaseMissing = (
            (TabFlowJobs.mutation_lease_owner_id.is_(None))
            | (TabFlowJobs.mutation_lease_token.is_(None))
            | (TabFlowJobs.mutation_lease_expires_ts.is_(None))
        )
        leaseExpired = TabFlowJobs.mutation_lease_expires_ts <= func.now()
        staleUnleased = leaseMissing & (
            TabFlowJobs.last_action_ts <= (func.now() - self._buildCreateLoopStaleInterval())
        )
        return leaseExpired | staleUnleased

    async def _async_retryCleanupOperation(
        self,
        *,
        invocation,
        operationName: str,
        maxAttempts: int | None = None,
        backoffMs: int | None = None,
    ):
        resolvedMaxAttempts = (
            self._startJobCleanupMaxAttempts if maxAttempts is None else maxAttempts
        )
        resolvedBackoffMs = self._startJobCleanupBackoffMs if backoffMs is None else backoffMs
        attempt = 0
        while True:
            attempt += 1
            try:
                return await invocation()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                shouldRetry = _isRetryableCleanupError(exc) and attempt < resolvedMaxAttempts
                if not shouldRetry:
                    raise
                logger.info(
                    "Cleanup retry waiting operation=%s attempt=%s max_attempts=%s error=%s: %s",
                    operationName,
                    attempt,
                    resolvedMaxAttempts,
                    type(exc).__name__,
                    exc,
                )
                sleepSeconds = resolvedBackoffMs / 1000.0
                if sleepSeconds > 0:
                    await asyncio.sleep(sleepSeconds)
                else:
                    await asyncio.sleep(0)

    async def _async_createLoop(self) -> None:
        logger.info("CreateLoop started")
        try:
            while not self._createLoopStopEvent.is_set():
                try:
                    await self._async_createLoopOnce()
                except Exception as error:
                    if self._isRetryableCreateLoopError(error):
                        logger.warning("CreateLoop iteration hit retryable error; continuing loop", exc_info=True)
                    else:
                        logger.exception("CreateLoop iteration failed unexpectedly; stopping loop")
                        return
                try:
                    await asyncio.wait_for(
                        self._createLoopStopEvent.wait(),
                        timeout=self._createLoopIntervalSeconds,
                    )
                except asyncio.TimeoutError:
                    continue
        finally:
            logger.info("CreateLoop stopped")

    async def _async_tryClaimMutationLease(
        self,
        *,
        jobId: uuid.UUID,
        expectedLastActionTs: object | None = None,
    ) -> uuid.UUID | None:
        normalizedLastActionTs = expectedLastActionTs
        if (
            normalizedLastActionTs is not None
            and hasattr(normalizedLastActionTs, "tzinfo")
            and normalizedLastActionTs.tzinfo is not None
        ):
            normalizedLastActionTs = normalizedLastActionTs.astimezone(timezone.utc).replace(
                tzinfo=None
            )
        mutationLeaseToken = uuid.uuid4()
        async with self._session_maker() as session:
            try:
                async with _async_transaction(session):
                    updateStmt = (
                        update(TabFlowJobs)
                        .where(
                            (TabFlowJobs.id == jobId)
                            & (TabFlowJobs.status == "SUBMITTED")
                            & self._buildMutationLeaseAvailabilityPredicate()
                            & self._buildCreateLoopClaimEligibilityPredicate()
                        )
                        .values(
                            mutation_lease_owner_id=self._mutationLeaseOwnerId,
                            mutation_lease_token=mutationLeaseToken,
                            mutation_lease_expires_ts=func.now() + self._buildMutationLeaseInterval(),
                            last_action_ts=func.now(),
                        )
                    )
                    if normalizedLastActionTs is not None:
                        updateStmt = updateStmt.where(
                            TabFlowJobs.last_action_ts == normalizedLastActionTs
                        )
                    result = await session.execute(updateStmt)
            except DBAPIError:
                logger.warning("CreateLoop claim failed", exc_info=True)
                return None
        if result.rowcount != 1:
            return None
        return mutationLeaseToken

    async def _async_runLeaseUpdate(self, statement, *, what: str) -> bool:
        # PostgreSQL can abort the update with a serialization conflict while
        # another transaction touches the job row. Retry it so a conflict is
        # not mistaken for a lost lease.
        async def _async_attempt() -> bool:
            async with self._session_maker() as session:
                async with _async_transaction(session):
                    result = await session.execute(statement)
            return result.rowcount == 1

        try:
            return await sqldb_utils.async_runWithSerializationRetries(_async_attempt, max_attempts=5)
        except DBAPIError:
            logger.warning(f"Mutation lease {what} failed", exc_info=True)
            return False

    async def _async_renewMutationLease(
        self,
        *,
        jobId: uuid.UUID,
        mutationLeaseToken: uuid.UUID,
    ) -> bool:
        stmt = (
            update(TabFlowJobs)
            .where(
                (TabFlowJobs.id == jobId)
                & (TabFlowJobs.status == "SUBMITTED")
                & (TabFlowJobs.mutation_lease_owner_id == self._mutationLeaseOwnerId)
                & (TabFlowJobs.mutation_lease_token == mutationLeaseToken)
            )
            .values(
                mutation_lease_expires_ts=func.now() + self._buildMutationLeaseInterval(),
                last_action_ts=func.now(),
            )
        )
        return await self._async_runLeaseUpdate(stmt, what="renew")

    async def _async_releaseMutationLease(
        self,
        *,
        jobId: uuid.UUID,
        mutationLeaseToken: uuid.UUID,
        rewindForRetry: bool,
    ) -> bool:
        lastActionValue = func.now()
        if rewindForRetry:
            lastActionValue = func.now() - text("INTERVAL '120 seconds'")
        stmt = (
            update(TabFlowJobs)
            .where(
                (TabFlowJobs.id == jobId)
                & (TabFlowJobs.status == "SUBMITTED")
                & (TabFlowJobs.mutation_lease_owner_id == self._mutationLeaseOwnerId)
                & (TabFlowJobs.mutation_lease_token == mutationLeaseToken)
            )
            .values(
                mutation_lease_owner_id=None,
                mutation_lease_token=None,
                mutation_lease_expires_ts=None,
                last_action_ts=lastActionValue,
            )
        )
        return await self._async_runLeaseUpdate(stmt, what="release")

    async def _async_clearMutationLeaseOnTerminalTransition(
        self,
        *,
        jobId: uuid.UUID,
        mutationLeaseToken: uuid.UUID,
        terminalStatus: str,
        reason: str | None = None,
    ) -> bool:
        updateValues: dict[str, object] = {
            "status": terminalStatus,
            "last_action_ts": func.now(),
            "mutation_lease_owner_id": None,
            "mutation_lease_token": None,
            "mutation_lease_expires_ts": None,
        }
        if reason is not None:
            updateValues["job_termination_reason"] = reason or None
        if terminalStatus == "FAILED":
            updateValues["debug_hold_until"] = _debugHoldUntilOnFailureExpr()
        stmt = (
            update(TabFlowJobs)
            .where(
                (TabFlowJobs.id == jobId)
                & (TabFlowJobs.status == "SUBMITTED")
                & (TabFlowJobs.mutation_lease_owner_id == self._mutationLeaseOwnerId)
                & (TabFlowJobs.mutation_lease_token == mutationLeaseToken)
            )
            .values(**updateValues)
        )
        return await self._async_runLeaseUpdate(stmt, what="terminal clear")

    async def _async_requireMutationLease(
        self,
        *,
        jobId: uuid.UUID,
        mutationLeaseToken: uuid.UUID,
    ) -> None:
        renewed = await self._async_renewMutationLease(
            jobId=jobId,
            mutationLeaseToken=mutationLeaseToken,
        )
        if renewed:
            return
        raise _MutationLeaseLostError(
            f"CreateFlowJob lost mutation lease job_id={jobId} mutation_lease_token={mutationLeaseToken}"
        )

    async def _async_refreshActiveMutationLease(self, *, jobId: uuid.UUID) -> None:
        mutationLeaseToken = _activeMutationLeaseToken.get()
        if mutationLeaseToken is None:
            return
        await self._async_requireMutationLease(
            jobId=jobId,
            mutationLeaseToken=mutationLeaseToken,
        )

    async def _async_createLoopOnce(self) -> int:
        # At most one batch of creates runs at once (what the pass used to
        # wait for): while earlier ones are stuck, later passes would
        # otherwise keep starting more, each with its own DB sessions and
        # OpNet calls.
        if len(self._createLoopJobTasks) >= self._createLoopBatchSize:
            return 0
        async with self._session_maker() as session:
            try:
                rows = (
                    await session.execute(
                        select(
                            TabFlowJobs.id,
                            TabFlowJobs.status,
                            TabFlowJobs.last_action_ts,
                        )
                        .where(TabFlowJobs.cluster_id == self._cluster_id)
                        .where(
                            (
                                (TabFlowJobs.status == "SUBMITTED")
                                & self._buildCreateLoopClaimEligibilityPredicate()
                            )
                            | (TabFlowJobs.status == "CANCEL_PENDING")
                        )
                        .order_by(TabFlowJobs.last_action_ts.asc())
                        .limit(self._createLoopBatchSize)
                    )
                ).all()
            except (SQLAlchemyError, OSError):
                logger.warning("CreateLoop failed reading submitted jobs; will retry", exc_info=True)
                return 0

        if not rows:
            return 0

        async def _async_processClaimedJob(
            job_id: uuid.UUID,
            status: str,
            last_action_ts: object | None,
        ) -> None:
            with _jobLoggingContext(jobId=job_id):
                try:
                    if status == "SUBMITTED":
                        mutationLeaseToken = await self._async_tryClaimMutationLease(
                            jobId=job_id,
                            expectedLastActionTs=last_action_ts,
                        )
                        if mutationLeaseToken is None:
                            return
                        createResult = await self._async_runClaimedCreateFlowJob(
                            job_id=job_id,
                            mutationLeaseToken=mutationLeaseToken,
                        )
                        if createResult.outcome == _CreateFlowOutcome.RETRYABLE_ERROR:
                            await self._async_makeCreateJobRetryable(
                                job_id,
                                mutationLeaseToken=mutationLeaseToken,
                            )
                        return
                    if status == "CANCEL_PENDING":
                        await self._async_finalizeCancelledJob(job_id)
                        return
                    logger.debug(
                        "CreateLoop skipping unsupported status=%s",
                        status,
                        extra=_flowLogAttrs(job_status=status),
                    )
                except Exception:
                    logger.exception(
                        "CreateLoop failed while processing claimed job status=%s",
                        status,
                        extra=_flowLogAttrs(job_status=status),
                    )
                    if status == "SUBMITTED":
                        await self._async_markJobFailed(job_id)

        # Each job runs on its own: this pass does not wait for them, so a job
        # whose create is stuck holds back neither the others nor the next
        # pass. A job still running from an earlier pass is left to it, and a
        # row past the in-flight bound is left for a later pass.
        started = 0
        for job_id, status, last_action_ts in rows:
            if job_id in self._createLoopJobTasks:
                continue
            if len(self._createLoopJobTasks) >= self._createLoopBatchSize:
                break
            jobTask = asyncio.create_task(
                _async_processClaimedJob(job_id, status, last_action_ts)
            )
            self._createLoopJobTasks[job_id] = jobTask
            jobTask.add_done_callback(
                lambda _done, job_id=job_id: self._createLoopJobTasks.pop(job_id, None)
            )
            started += 1
        return started

    async def _async_makeCreateJobRetryable(
        self,
        job_id: uuid.UUID,
        *,
        mutationLeaseToken: uuid.UUID | None = None,
    ) -> None:
        if mutationLeaseToken is not None:
            released = await self._async_releaseMutationLease(
                jobId=job_id,
                mutationLeaseToken=mutationLeaseToken,
                rewindForRetry=True,
            )
            if not released:
                logger.warning("CreateLoop failed to release mutation lease for retry")
            return
        try:
            async with self._session_maker() as session:
                async with _async_transaction(session):
                    await session.execute(
                        update(TabFlowJobs)
                        .where((TabFlowJobs.id == job_id) & (TabFlowJobs.status == "SUBMITTED"))
                        .values(last_action_ts=func.now() - text("INTERVAL '120 seconds'"))
                    )
        except DBAPIError:
            logger.warning("CreateLoop failed to make submitted job retryable", exc_info=True)

    def _isRetryableCreateLoopError(self, error: Exception) -> bool:
        return isinstance(error, (SQLAlchemyError, OSError))

    @_rpcExceptionTrap("SubmitJob")
    async def SubmitJob(
        self,
        stream: Stream[
            flow_server_pb2.SubmitJobRequest,
            flow_server_pb2.SubmitJobResponse,
        ],
    ) -> None:
        await self.async_submitJob(stream)

    async def async_submitJob(
        self,
        stream: Stream[
            flow_server_pb2.SubmitJobRequest,
            flow_server_pb2.SubmitJobResponse,
        ],
    ) -> None:
        request = await self._async_recvRequest(stream, "SubmitJob")
        contextAttrs = {
            lumesof_logging.RPC_METHOD: "SubmitJob",
            lumesof_logging.LUMESOF_CLUSTER_ID: request.cluster_id.strip(),
            lumesof_logging.LUMESOF_OWNER: request.owner,
        }
        requestAppId = request.app_id.strip() if request.app_id else ""
        if requestAppId:
            contextAttrs[lumesof_logging.LUMESOF_APP_ID] = requestAppId
        with lumesof_logging.loggingContext(**contextAttrs):
            structuredLogger.info(
                "SubmitJob received",
                event="lumeflow.flow.submit_job.received",
                attrs=_flowEventAttrs(outcome="start"),
            )
            job_id = await self._async_submitJob(request)
            structuredLogger.info(
                "SubmitJob completed",
                event="lumeflow.flow.submit_job.completed",
                attrs=_flowEventAttrs(outcome="success", job_id=job_id),
            )
            await self._async_sendMessage(stream, flow_server_pb2.SubmitJobResponse(job_id=job_id))

    @_rpcExceptionTrap("GetJobIngressLinkRefByAppId")
    async def GetJobIngressLinkRefByAppId(
        self,
        stream: Stream[
            flow_server_pb2.GetJobIngressLinkRefByAppIdRequest,
            flow_server_pb2.GetJobIngressLinkRefByAppIdResponse,
        ],
    ) -> None:
        await self.async_getJobIngressLinkRefByAppId(stream)

    async def async_getJobIngressLinkRefByAppId(
        self,
        stream: Stream[
            flow_server_pb2.GetJobIngressLinkRefByAppIdRequest,
            flow_server_pb2.GetJobIngressLinkRefByAppIdResponse,
        ],
    ) -> None:
        request = await self._async_recvRequest(stream, "GetJobIngressLinkRefByAppId")
        response = await self._async_getJobIngressLinkRefByAppId(request)
        await self._async_sendMessage(stream, response)

    async def _async_getJobIngressLinkRefByAppId(
        self,
        request: flow_server_pb2.GetJobIngressLinkRefByAppIdRequest,
    ) -> flow_server_pb2.GetJobIngressLinkRefByAppIdResponse:
        """The newest non-terminal job holding `app_id`, with its ingress.

        Boundary design §11 "Handle source": a synchronous job's connection
        IDs are not in the Flow DB. Once the job's OpNet ingress exists
        (`return_queue_link_ref` is written by `_async_persistInjectorLinkRefForJob`
        at creation) they come from this process's per-job cache, filled on a
        miss by one `GetOrCreateSyncScatterGatherHandles`; before that they are
        empty, as they were before the ingress existed. Every other job answers
        its injector link ref (`bridge_ingress_link_ref`) as `producer_handle`,
        which is what was stored there for it, and no return consumer.
        """
        app_id = request.app_id.strip()
        if not app_id:
            raise GRPCError(Status.INVALID_ARGUMENT, "app_id must be provided.")

        async with self._session_maker() as session:
            row = (
                await session.execute(
                    select(
                        TabFlowJobs.id,
                        TabFlowJobs.app_id,
                        TabFlowJobs.job_type,
                        TabFlowJobs.bridge_ingress_link_ref,
                        TabFlowJobs.return_queue_link_ref,
                        TabFlowJobs.controller_id,
                    )
                    .where(TabFlowJobs.cluster_id == self._cluster_id)
                    .where(TabFlowJobs.app_id == app_id)
                    .where(~TabFlowJobs.status.in_(_TERMINAL_JOB_STATUSES))
                    .order_by(TabFlowJobs.created_at.desc())
                    .limit(1)
                )
            ).first()

        if row is None:
            raise GRPCError(
                Status.NOT_FOUND,
                f"active job ingress metadata not found for app_id='{app_id}'",
            )

        bridge_ingress_link_ref = row.bridge_ingress_link_ref or ""
        return_queue_link_ref = (row.return_queue_link_ref or "").strip()
        producer_handle = bridge_ingress_link_ref
        return_consumer_handle = ""
        if (
            (row.job_type or "").strip().upper() == _JOB_TYPE_SYNCHRONOUS
            and return_queue_link_ref
            and row.controller_id is not None
        ):
            connectionIds = await self._async_syncConnectionIdsFor(
                job_id=row.id,
                controller_id=row.controller_id,
            )
            producer_handle = connectionIds.producerHandle
            return_consumer_handle = connectionIds.returnConsumerHandle

        return flow_server_pb2.GetJobIngressLinkRefByAppIdResponse(
            app_id=row.app_id or "",
            job_id=str(row.id),
            bridge_ingress_link_ref=bridge_ingress_link_ref,
            producer_handle=producer_handle,
            return_queue_link_ref=return_queue_link_ref,
            return_consumer_handle=return_consumer_handle,
            controller_id=str(row.controller_id) if row.controller_id else "",
        )

    async def _async_syncConnectionIdsFor(
        self,
        *,
        job_id: uuid.UUID,
        controller_id: uuid.UUID,
    ) -> _SyncConnectionIds:
        """The job's cached connection IDs, fetched once on a miss (single flight).

        The fetch runs as a task of its own and is awaited shielded, so one
        caller's cancellation does not cancel it for the others. A fetch that
        fails is forgotten, so the next call starts a new one.
        """
        task = self._syncConnectionIds.get(job_id)
        if task is None:
            task = asyncio.create_task(
                self._async_fetchSyncConnectionIds(job_id=job_id, controller_id=controller_id),
                name=f"sync-connection-ids-{job_id}",
            )
            self._syncConnectionIds[job_id] = task
            task.add_done_callback(
                lambda done, key=job_id: self._forgetFailedSyncConnectionIds(key, done)
            )
        return await asyncio.shield(task)

    def _forgetFailedSyncConnectionIds(
        self,
        job_id: uuid.UUID,
        task: asyncio.Future[_SyncConnectionIds],
    ) -> None:
        if not task.cancelled() and task.exception() is None:
            return
        if self._syncConnectionIds.get(job_id) is task:
            del self._syncConnectionIds[job_id]

    async def _async_seedSyncConnectionIds(
        self,
        *,
        job_id: uuid.UUID,
        connectionIds: _SyncConnectionIds,
    ) -> None:
        """Cache the IDs job creation already fetched, so the first lookup needs no call.

        Called after the row write. The newest answer replaces any entry (an
        earlier creation attempt's seed). Like a fetch, the seed then re-reads
        the job: a job cancelled and torn down while creation waited on OpNet
        Manager has already had its drops, so nothing else would remove it.
        """
        future: asyncio.Future[_SyncConnectionIds] = asyncio.get_running_loop().create_future()
        future.set_result(connectionIds)
        self._syncConnectionIds[job_id] = future
        await self._async_forgetIfJobEnded(
            job_id=job_id, entry=future, caller="CreateFlowJob seed"
        )

    def _dropSyncConnectionIds(self, job_id: uuid.UUID) -> None:
        """Forget a job's connection IDs: the job has ended or is being torn down.

        A fetch still in flight is forgotten too: its callers get its answer,
        and nothing is kept for a job that is over.
        """
        self._syncConnectionIds.pop(job_id, None)

    async def _async_fetchSyncConnectionIds(
        self,
        *,
        job_id: uuid.UUID,
        controller_id: uuid.UUID,
    ) -> _SyncConnectionIds:
        """One `GetOrCreateSyncScatterGatherHandles` for the job.

        The request is the one `_async_persistInjectorLinkRefForJob` made when
        it created the job's sync ingress; OpNet Manager answers it
        idempotently. Neither ID is logged.
        """
        async with self._session_maker() as session:
            try:
                link_rows = (
                    await session.execute(
                        select(TabDagLinks.link_type, TabDagLinks.link_id)
                        .where(TabDagLinks.flow_job_id == job_id)
                        .where(
                            TabDagLinks.link_type.in_(
                                [_LINK_TYPE_SYNC_INJECTOR, _LINK_TYPE_SYNC_RETRIEVER]
                            )
                        )
                    )
                ).all()
            except DBAPIError as exc:
                logger.exception("GetJobIngressLinkRefByAppId failed reading sync links")
                raise GRPCError(
                    Status.INTERNAL, "Database error while loading job ingress."
                ) from exc
        injector_link_ids = [
            link_id for link_type, link_id in link_rows if link_type == _LINK_TYPE_SYNC_INJECTOR
        ]
        retriever_link_ids = [
            link_id for link_type, link_id in link_rows if link_type == _LINK_TYPE_SYNC_RETRIEVER
        ]
        if len(injector_link_ids) != 1 or len(retriever_link_ids) != 1:
            raise GRPCError(
                Status.FAILED_PRECONDITION,
                "synchronous job must have exactly one injector and one retriever link.",
            )
        request = opnet_controller_pb2.OpNetGetOrCreateSyncScatterGatherHandlesRequest(
            cluster_id=str(self._cluster_id),
            usecase="OPERATORS",
            controller_id=str(controller_id),
            injector_link_id=str(injector_link_ids[0]),
            retriever_link_id=str(retriever_link_ids[0]),
            subport_name=_SYNC_SCATTER_GATHER_SUBPORT_NAME,
            max_concurrency=1,
        )
        if self._opnet_manager_client is None:
            raise GRPCError(
                Status.FAILED_PRECONDITION,
                "Flow Server has no OpNet Manager client to fetch sync connection IDs.",
            )
        try:
            response = await asyncio.wait_for(
                self._opnet_manager_client.GetOrCreateSyncScatterGatherHandles(request),
                timeout=_SYNC_CONNECTION_ID_FETCH_TIMEOUT_SECONDS,
            )
        except Exception as exc:
            with _jobLoggingContext(jobId=job_id):
                logger.warning(
                    "GetJobIngressLinkRefByAppId could not fetch sync connection IDs "
                    f"from OpNet Manager error_type={type(exc).__name__}"
                    + (f" status={exc.status.name}" if isinstance(exc, GRPCError) else "")
                )
            # Only an outage is retryable: the transport failed, the manager
            # was unavailable or slow, or the bound ran out (a `TimeoutError`,
            # itself an `OSError`). Any other manager status, such as a link no
            # longer belonging to the controller, passes through unchanged.
            if isinstance(exc, GRPCError):
                if exc.status not in (Status.UNAVAILABLE, Status.DEADLINE_EXCEEDED):
                    raise
            elif not isinstance(exc, (OSError, StreamTerminatedError)):
                raise
            raise GRPCError(
                Status.UNAVAILABLE,
                "OpNet Manager did not answer the job's sync connection IDs.",
            ) from exc
        connectionIds = _SyncConnectionIds(
            producerHandle=response.scatterer_connection_id.strip(),
            returnConsumerHandle=response.gatherer_consumer_handle.strip(),
        )
        if not connectionIds.producerHandle or not connectionIds.returnConsumerHandle:
            raise GRPCError(
                Status.INTERNAL,
                "OpNet Manager answered the job's sync connection IDs with missing fields.",
            )
        await self._async_forgetIfJobEnded(
            job_id=job_id, entry=asyncio.current_task(), caller="GetJobIngressLinkRefByAppId"
        )
        return connectionIds

    async def _async_forgetIfJobEnded(
        self,
        *,
        job_id: uuid.UUID,
        entry: asyncio.Future | None,
        caller: str,
    ) -> None:
        """Keep no entry for a job that ended (or went) while its IDs were being fetched.

        The caller read the job as running; a job end whose drops ran before
        `entry` was registered (in this process, or in another Flow Server
        process) would otherwise leave an entry no job end will ever drop.
        Only `entry` itself is removed, never a newer one.
        """
        try:
            async with self._session_maker() as session:
                status = (
                    await session.execute(
                        select(TabFlowJobs.status).where(TabFlowJobs.id == job_id)
                    )
                ).scalar_one_or_none()
        except DBAPIError:
            logger.warning(
                f"{caller} could not re-read the job's status; "
                "dropping its sync connection IDs",
                exc_info=True,
            )
            status = None
        if status is None or status in _TERMINAL_JOB_STATUSES:
            if self._syncConnectionIds.get(job_id) is entry:
                del self._syncConnectionIds[job_id]

    @_rpcExceptionTrap("GetSyncClientWiring")
    async def GetSyncClientWiring(
        self,
        stream: Stream[
            flow_server_pb2.GetSyncClientWiringRequest,
            flow_server_pb2.GetSyncClientWiringResponse,
        ],
    ) -> None:
        await self.async_getSyncClientWiring(stream)

    async def async_getSyncClientWiring(
        self,
        stream: Stream[
            flow_server_pb2.GetSyncClientWiringRequest,
            flow_server_pb2.GetSyncClientWiringResponse,
        ],
    ) -> None:
        _ = await self._async_recvRequest(stream, "GetSyncClientWiring")
        await self._async_sendMessage(
            stream,
            flow_server_pb2.GetSyncClientWiringResponse(
                sync_rpc_mode=_SYNC_RPC_MODE_SUBSTRATE_ONLY,
                compat_bridge_enabled=False,
            ),
        )

    async def _async_submitJob(self, request: flow_server_pb2.SubmitJobRequest) -> str:
        if not request.owner:
            raise GRPCError(Status.INVALID_ARGUMENT, "owner must be provided.")

        if not request.cluster_id:
            raise GRPCError(Status.INVALID_ARGUMENT, "cluster_id must be provided.")

        try:
            cluster_id = uuid.UUID(request.cluster_id)
        except ValueError as exc:
            structuredLogger.warning(
                "SubmitJob invalid cluster_id",
                event="lumeflow.flow.submit_job.invalid_cluster_id",
                attrs=_flowEventAttrs(outcome="failure", cluster_id=request.cluster_id),
                exc_info=True,
            )
            raise GRPCError(Status.INVALID_ARGUMENT, "cluster_id must be a valid UUID string.") from exc

        # Exactly one of the two ways to name the job (identity design §8,
        # "Submission by reference"). Not a oneof on the wire, so it is
        # enforced here, before any work is done for either.
        hasBytes = bool(request.serialized_dag)
        hasRef = request.HasField("job_artifact")
        if hasBytes == hasRef:
            raise GRPCError(
                Status.INVALID_ARGUMENT,
                "exactly one of serialized_dag and job_artifact is required",
            )

        if hasRef:
            # Everything that can refuse the request without the bytes runs
            # before the fetch: the reference's shape, the app id, and the
            # token's subject against the owner. A fetch is a LORe request made
            # with the cluster's credential, and is not made for a submission
            # that was never going to be accepted.
            self._assertJobArtifactRefIsWellFormed(request.job_artifact)
            app_id = self._validatedAppId(request)
            binding = self._assertReferenceTokenSubjectIsOwner(
                capability_token=request.capability_token, owner=request.owner
            )
            serializedDag = await self._async_fetchJobArtifact(
                ref=request.job_artifact,
                capability_token=request.capability_token,
            )
            # The same hash as by value, over the bytes the cluster fetched:
            # the submitter took the token's `submission_hash` over the bytes
            # it read from LORe, so different bytes are a mismatch here, before
            # AdmitJob, and burn no `jti`.
            submissionHash = jobSubmissionHash(
                serialized_dag=serializedDag,
                operator_init_args_overrides=_overridesForHashing(request),
            )
            self._assertTokenHashMatches(
                binding=binding, submission_hash=submissionHash
            )
        else:
            serializedDag = request.serialized_dag
            # Before anything else touches the request. The capability token is
            # bound to the exact bytes the submitter serialized together with
            # the overrides it sent, so the hash is taken over
            # `request.serialized_dag` **as it arrived** -- never over a
            # re-serialization of the parsed message below.
            # `Operator.init_args` is a protobuf map, and map fields serialize
            # in a per-process random order, so re-encoding here would disagree
            # with the client's digest as soon as one operator carries two init
            # args.
            #
            # It also has to happen before AdmitJob: an admission burns the
            # `jti`, and burning it over a submission the token was not minted
            # for would cost the submitter a token they cannot present again.
            submissionHash = jobSubmissionHash(
                serialized_dag=serializedDag,
                operator_init_args_overrides=_overridesForHashing(request),
            )
            binding = self._readSubmissionBinding(request.capability_token)
            self._assertTokenHashMatches(
                binding=binding, submission_hash=submissionHash
            )
            self._assertBindingSubjectIsOwner(binding=binding, owner=request.owner)

            # Required on every job and checked before AdmitJob, which burns
            # the token's `jti`: a refusal here leaves the token presentable
            # again.
            app_id = self._validatedAppId(request)

        # Parsed only after the hash was taken over the bytes, so the digest can
        # never be computed from anything but what the client sent.
        submittedDag = dag_pb2.Dag()
        try:
            submittedDag.ParseFromString(serializedDag)
        except Exception as exc:
            raise GRPCError(
                Status.INVALID_ARGUMENT,
                "serialized_dag is not a parseable Dag.",
            ) from exc

        try:
            # Dataflow model section 6.1: a KV store name every sidecar can attach.
            validateDagKvStores(dag=submittedDag)
            loaded_flow = FlowGraph(dag=submittedDag)
            containsLoops = loaded_flow.validate(allowLoop=loaded_flow.getAllowLoops())
            job_type = self._inferAndValidateJobType(loaded_flow=loaded_flow)
            startupPolicy = self._parseStartupPolicy(
                request.startup_policy if request.HasField("startup_policy") else None
            )
        except ValueError as exc:
            raise GRPCError(Status.INVALID_ARGUMENT, str(exc)) from exc
        except Exception as exc:
            structuredLogger.warning(
                "SubmitJob failed DAG validation",
                event="lumeflow.flow.submit_job.dag_validation_failed",
                attrs=_flowEventAttrs(
                    outcome="failure",
                    owner=request.owner,
                    cluster_id=request.cluster_id,
                    app_id=app_id,
                    exception=str(exc),
                ),
                exc_info=True,
            )
            raise GRPCError(Status.INVALID_ARGUMENT, "serialized_dag is invalid.") from exc

        try:
            merged_dag = self._applyOperatorInitArgsOverrides(
                dag=submittedDag,
                overrides=request.operator_init_args_overrides,
            )
        except ValueError as exc:
            raise GRPCError(Status.INVALID_ARGUMENT, str(exc)) from exc

        dag_bytes = merged_dag.SerializeToString()
        serialized_dag = base64.b64encode(dag_bytes).decode("ascii")

        # Admission before persistence, and no row written on refusal. The
        # capability token authorizes the job to exist at all, so a refused job
        # must leave nothing behind: a SUBMITTED row for an unadmitted job would
        # be picked up by the create loop, which does not re-check admission.
        try:
            admission = await self._async_admitJob(
                dag=merged_dag,
                capability_token=request.capability_token,
            )
        except AlreadyAdmitted as exc:
            # This token already produced a job. Whether that is this same
            # submission arriving twice or a replay is decided against the row.
            # No admission is owned here -- this attempt was refused before one
            # was made -- so the fetch and the decision are just two steps.
            existingRow = await self._async_existingJobForToken(exc.capability_token_id)
            if existingRow is None:
                raise GRPCError(
                    Status.FAILED_PRECONDITION,
                    f"a job is being admitted under capability token "
                    f"{exc.capability_token_id} and is not persisted yet; retry",
                ) from exc
            return self._resubmissionJobIdFromRow(
                existingRow,
                capability_token_id=exc.capability_token_id,
                submission_hash=submissionHash,
            )
        capabilityTokenId = None if admission is None else admission.capability_token_id

        # The admission is now real on the Security Controller and is invisible
        # to every reader of the flow database until the insert below commits.
        # `_inFlightAdmissions` is what a concurrent `ReportLiveJobs` reports it
        # by in the meantime; `admissionOwned` is what decides, on the way out,
        # whether this attempt is the one that has to hand the admission back.
        if capabilityTokenId is not None:
            self._inFlightAdmissions.add(capabilityTokenId)
        admissionOwned = capabilityTokenId is not None
        try:
            async with self._session_maker() as session:
                try:
                    async with _async_transaction(session):
                        row = (
                            await session.execute(
                                insert(TabFlowJobs)
                                .values(
                                    serialized_dag=serialized_dag,
                                    owner=request.owner,
                                    cluster_id=cluster_id,
                                    status="SUBMITTED",
                                    last_action_ts=text("to_timestamp(0)"),
                                    app_id=app_id,
                                    job_type=job_type,
                                    contains_loops=containsLoops,
                                    startup_policy=self._serializeStartupPolicy(startupPolicy),
                                    capability_token_id=capabilityTokenId,
                                    # The column is still called `graph_hash`;
                                    # what it stores is the submission hash,
                                    # which covers the DAG bytes and the
                                    # overrides. Renaming the column is
                                    # a schema change and travels on its own
                                    # (design §11).
                                    graph_hash=submissionHash,
                                )
                                .returning(TabFlowJobs.id)
                            )
                        ).one()
                except IntegrityError as exc:
                    structuredLogger.warning(
                        "SubmitJob failed integrity error",
                        event="lumeflow.flow.submit_job.integrity_error",
                        attrs=_flowEventAttrs(
                            outcome="failure",
                            owner=request.owner,
                            cluster_id=request.cluster_id,
                            app_id=app_id,
                            exception=str(exc),
                        ),
                        exc_info=True,
                    )
                    # One job per admitted capability token, enforced by a partial
                    # unique index. Reaching this branch means two submissions were
                    # both ADMITTED under one `jti`, which the Security Controller's
                    # own primary key on the token id should already prevent -- the
                    # loser there gets ALREADY_ADMITTED and never reaches the
                    # insert. It is kept because the index, not that ordering, is
                    # what actually guarantees one token is one job: if the two
                    # ever disagree the answer is still the row that exists, not a
                    # 500 on a submission that produced a job.
                    #
                    # It is reachable, and this is when: the Security Controller
                    # forgets a burnt `jti` once it is expired by more than the
                    # verifier's clock skew, so a submission arriving after that
                    # retention window is admitted a second time and both
                    # admissions reach this insert. The index is what keeps that
                    # from becoming a second job.
                    if capabilityTokenId is not None:
                        # The token row is checked before the app-id index, so
                        # a token that already has a job is never released, no
                        # matter which index the database reported.
                        #
                        # Disowned before looking, not after: an `IntegrityError`
                        # usually means the token already has a job, and a lookup
                        # that cannot answer must leave that job alone. Ownership
                        # comes back only when the database says there is no row.
                        admissionOwned = False
                        try:
                            existingRow = await self._async_existingJobForToken(
                                capabilityTokenId
                            )
                        except Exception as lookupExc:
                            structuredLogger.exception(
                                "SubmitJob resubmission lookup failed",
                                event="lumeflow.flow.submit_job.resubmission_lookup_failed",
                                attrs=_flowEventAttrs(
                                    outcome="failure",
                                    owner=request.owner,
                                    cluster_id=request.cluster_id,
                                    app_id=app_id,
                                    exception=str(lookupExc),
                                ),
                            )
                            # The admission is not owned at this point, so the
                            # arm below releases nothing. A lookup that cannot
                            # answer means "could not tell", and a job that may
                            # exist is left to reconciliation rather than torn
                            # down here.
                            raise GRPCError(
                                Status.UNAVAILABLE,
                                f"could not determine whether capability token "
                                f"{capabilityTokenId} already produced a job; retry",
                            ) from lookupExc
                        if existingRow is not None:
                            # A refusal for different work is still a refusal
                            # about a job that exists: the admission belongs to
                            # that job, and was never this attempt's to hand back.
                            return self._resubmissionJobIdFromRow(
                                existingRow,
                                capability_token_id=capabilityTokenId,
                                submission_hash=submissionHash,
                            )
                        # No row for the token: an admission with no job, so
                        # every exit below releases it.
                        admissionOwned = True
                        if _isAppIdConflict(exc):
                            await self._async_checkAppIdConflict(
                                cluster_id=cluster_id, app_id=app_id, exc=exc
                            )
                        raise GRPCError(
                            Status.FAILED_PRECONDITION,
                            f"a job is being admitted under capability token "
                            f"{capabilityTokenId} and is not persisted yet; retry",
                        ) from exc
                    if _isAppIdConflict(exc):
                        await self._async_checkAppIdConflict(
                            cluster_id=cluster_id, app_id=app_id, exc=exc
                        )
                    raise GRPCError(Status.FAILED_PRECONDITION, "Failed to submit job.") from exc
                except DBAPIError as exc:
                    structuredLogger.exception(
                        "SubmitJob failed database error",
                        event="lumeflow.flow.submit_job.database_error",
                        attrs=_flowEventAttrs(
                            outcome="failure",
                            owner=request.owner,
                            cluster_id=request.cluster_id,
                            app_id=app_id,
                            exception=str(exc),
                        ),
                    )
                    raise GRPCError(Status.INTERNAL, "Database error while submitting job.") from exc
        except Exception:
            # Admitted, but no row: the Security Controller is holding
            # references for a job that will never exist. Handing them back
            # here rather than leaving them to reconciliation is the difference
            # between a namespace released now and one pinned alive for the
            # whole grace window of design section 8.3.
            #
            # `Exception` and not `BaseException` on purpose. A cancelled
            # insert -- the submitter hung up, or the server is closing --
            # may or may not have committed, and releasing an admission whose
            # row did commit would tear down the identity of a live job. So
            # cancellation releases nothing and is reconciliation's case: a
            # committed row is in the next listing, and an uncommitted one is
            # returned after `RECONCILIATION_GRACE_SECONDS`.
            if admissionOwned:
                await self._async_releaseUnpersistedAdmission(capabilityTokenId)
            raise
        finally:
            # The entry is dropped when the insert leaves, whichever way it
            # left: committed, failed, or cancelled. Until then it is the sole
            # live-set evidence of the admission.
            if capabilityTokenId is not None:
                self._inFlightAdmissions.discard(capabilityTokenId)

        # The database generated the id, so this is where it is learned. It is
        # unpacked rather than ignored for a second reason too: `.one()` is what
        # makes a silent zero-row insert impossible.
        (job_id,) = row
        structuredLogger.debug(
            "SubmitJob persisted",
            event="lumeflow.flow.submit_job.persisted",
            attrs=_flowEventAttrs(
                outcome="success",
                job_id=str(job_id),
                owner=request.owner,
                cluster_id=request.cluster_id,
                app_id=app_id,
            ),
        )
        return str(job_id)

    def _validatedAppId(self, request: flow_server_pb2.SubmitJobRequest) -> str:
        """The request's app id, stripped, or `INVALID_ARGUMENT`.

        Required on every job and checked before AdmitJob, which burns the
        token's `jti`, and before a reference is fetched.
        """
        app_id = request.app_id.strip()
        if not app_id:
            raise GRPCError(Status.INVALID_ARGUMENT, "app_id is required")
        if _APP_ID_PATTERN.fullmatch(app_id) is None:
            raise GRPCError(
                Status.INVALID_ARGUMENT,
                "app_id must be 1 to 128 characters from A-Z, a-z, 0-9, '.', '_' and '-'",
            )
        return app_id

    def _readSubmissionBinding(
        self, capability_token: str, *, logOpaque: bool = True
    ) -> Optional[UnverifiedSubmissionBinding]:
        """The token's unverified binding, which the submission is refused on.

        Two comparisons, both read out of the token without verifying its
        signature, which is sound only because both can only *refuse*. The
        Security Controller verifies the signature over these same claims, so a
        token whose claims an attacker chose never admits; what this adds is the
        other half -- that the submission about to be stored is the submission
        the token names, and that the row's owner is the user it was minted for.

        The hash covers the DAG bytes and the init-args overrides together.
        Binding the graph alone was not enough: overrides replace what an
        operator runs with, so a token for graph G would have authorized G with
        arbitrary init args.

        The owner check closes the third of the same hole. `sub` is the user the
        Capability Token Service minted for; `owner` is what the job row
        records and what every later authorization on that job reads. Without
        this, one user's token would submit a job owned by another.

        Skipped when no Security Controller is wired: that is the local
        development backend, where nothing verifies the token at all and
        refusing on half a check would only fail submissions the other half
        never examines.

        Skipped, too, when the token is not a readable JWT at all. That is the
        fixed cluster capability token of Security Controller design §8.7,
        which is 32 opaque bytes and carries no claims to compare. Deferring
        rather than refusing loses nothing: both comparisons here can only
        *refuse*, never admit, and the Security Controller is what decides. An
        attacker's opaque token is compared against the fixed token there and
        refused; an attacker's JWT is still read here, and its signature is
        still verified there. Refusing instead would make the fixed token
        unusable while adding no check the controller does not already make.

        `None` in both skipped cases, and `_assertTokenHashMatches` and
        `_assertBindingSubjectIsOwner` then check nothing. `logOpaque=False` is
        for a caller that refuses an opaque token rather than deferring it, so
        no line claims a deferral that does not happen.
        """
        if self._securityControllerClient is None:
            return None
        try:
            return readUnverifiedSubmissionBinding(capability_token)
        except InvalidCapabilityTokenError:
            if not logOpaque:
                return None
            structuredLogger.info(
                "capability token is not a JWT; deferring authorization to the "
                "Security Controller",
                event="lumeflow.flow.submit_job.opaque_capability_token",
                attrs=_flowLogAttrs(),
            )
            return None

    def _assertTokenSubjectIsOwner(
        self, *, capability_token: str, owner: str
    ) -> Optional[UnverifiedSubmissionBinding]:
        """Refuse a token minted for another user, and return its binding.

        `None` when there is nothing to compare: no Security Controller, or an
        opaque token (`_readSubmissionBinding`).
        """
        binding = self._readSubmissionBinding(capability_token)
        self._assertBindingSubjectIsOwner(binding=binding, owner=owner)
        return binding

    def _assertTokenHashMatches(
        self,
        *,
        binding: Optional[UnverifiedSubmissionBinding],
        submission_hash: bytes,
    ) -> None:
        """Refuse a token minted for a different submission."""
        if binding is None:
            return
        if binding.submission_hash != submission_hash.hex():
            structuredLogger.warning(
                "SubmitJob refused a capability token minted for another submission",
                event="lumeflow.flow.submit_job.submission_hash_mismatch",
                attrs=_flowEventAttrs(outcome="failure"),
            )
            raise GRPCError(
                Status.PERMISSION_DENIED,
                "capability token was minted for a different submission",
            )

    def _assertBindingSubjectIsOwner(
        self, *, binding: Optional[UnverifiedSubmissionBinding], owner: str
    ) -> None:
        """Refuse a binding whose subject is not the row's owner."""
        if binding is None:
            return
        if binding.subject != ownerSubject(owner):
            structuredLogger.warning(
                "SubmitJob refused a capability token minted for another user",
                event="lumeflow.flow.submit_job.owner_mismatch",
                attrs=_flowEventAttrs(outcome="failure", owner=owner),
            )
            raise GRPCError(
                Status.PERMISSION_DENIED,
                "capability token was minted for a different user",
            )

    @staticmethod
    def _assertJobArtifactRefIsWellFormed(ref: flow_server_pb2.JobArtifactRef) -> None:
        """The reference's shape, before anything is fetched for it.

        The Security Controller checks the repository path grammar again; this
        is what Flow Server can refuse without asking it.
        """
        if not ref.lore_instance:
            raise GRPCError(
                Status.INVALID_ARGUMENT, "job_artifact.lore_instance is required"
            )
        if not ref.job_name:
            raise GRPCError(
                Status.INVALID_ARGUMENT, "job_artifact.job_name is required"
            )
        if _MANIFEST_DIGEST_PATTERN.fullmatch(ref.manifest_digest) is None:
            raise GRPCError(
                Status.INVALID_ARGUMENT,
                "job_artifact.manifest_digest must be a sha256 digest",
            )

    def _assertReferenceTokenSubjectIsOwner(
        self, *, capability_token: str, owner: str
    ) -> UnverifiedSubmissionBinding:
        """The owner check for a reference, which cannot be skipped.

        By value, both skipped cases defer to whatever admits the job. A
        reference has nothing to defer to: with no Security Controller there is
        nothing to fetch it, and an opaque token is the `fake` authority's
        fixed token, whose cluster LORe does not trust and whose controller has
        no capability verifier to check a token before a fetch (identity design
        §8, "Submission by reference"). The Security Controller answers
        `NOT_CONFIGURED` in that mode too; this is the Flow Server half, which
        refuses without asking.
        """
        if self._securityControllerClient is None:
            raise GRPCError(
                Status.FAILED_PRECONDITION,
                "a job artifact reference cannot be submitted to this Flow "
                "Server: no Security Controller is configured to fetch it",
            )
        # Not `_assertTokenSubjectIsOwner`: an opaque token is refused here,
        # not deferred, so the by-value path's "deferring" line is not logged.
        binding = self._readSubmissionBinding(capability_token, logOpaque=False)
        self._assertBindingSubjectIsOwner(binding=binding, owner=owner)
        if binding is None:
            raise GRPCError(
                Status.FAILED_PRECONDITION,
                "a job artifact reference needs a capability token this Flow "
                "Server can read; fake-authority clusters submit by value",
            )
        return binding

    async def _async_fetchJobArtifact(
        self, *, ref: flow_server_pb2.JobArtifactRef, capability_token: str
    ) -> bytes:
        """The referenced job's bytes, fetched by the Security Controller.

        Each refusal becomes the `SubmitJob` status of managed cluster API
        boundary design §9; an unreachable or slow controller is `UNAVAILABLE`,
        and a refusal of Flow Server's own identity is named as the
        misconfiguration it is, as in `_async_admitJob`. One INFO line per
        fetch, naming the reference and the outcome and never the token.
        """
        refName = f"{ref.lore_instance}/jobs/{ref.job_name}@{ref.manifest_digest}"
        try:
            fetched = await self._securityControllerClient.async_fetchJobArtifact(
                lore_instance=ref.lore_instance,
                job_name=ref.job_name,
                manifest_digest=ref.manifest_digest,
                capability_token=capability_token,
            )
        except JobArtifactRefused as exc:
            structuredLogger.info(
                f"SubmitJob did not fetch job artifact {refName}: {exc.outcome}",
                event="lumeflow.flow.submit_job.job_artifact_refused",
                attrs=_flowEventAttrs(
                    outcome="failure",
                    job_artifact=refName,
                    fetch_outcome=exc.outcome,
                ),
            )
            raise GRPCError(
                _JOB_ARTIFACT_REFUSAL_STATUS.get(exc.outcome, Status.UNAVAILABLE),
                f"job artifact {refName}: {exc.outcome}: {exc.message}",
            ) from None
        except CredentialsRejected as exc:
            raise GRPCError(
                Status.PERMISSION_DENIED,
                f"the Security Controller refused this Flow Server's own "
                f"identity, so no job artifact can be fetched on this cluster; "
                f"the Flow Server ServiceAccount is misconfigured: {exc}",
            ) from exc
        except SecurityControllerUnavailable as exc:
            # One status, three different things a person reads: the
            # controller's own deadline on the fetch expired, the controller
            # answered `UNAVAILABLE`, or it could not be reached at all.
            if exc.reason == SecurityControllerUnavailable.DEADLINE:
                cause = (
                    "the Security Controller did not answer the fetch within "
                    "its deadline"
                )
            elif exc.reason == SecurityControllerUnavailable.ANSWERED_UNAVAILABLE:
                cause = "the Security Controller answered unavailable"
            else:
                cause = "the Security Controller could not be reached"
            structuredLogger.info(
                f"SubmitJob did not fetch job artifact {refName}: {cause}",
                event="lumeflow.flow.submit_job.job_artifact_unavailable",
                attrs=_flowEventAttrs(
                    outcome="failure",
                    job_artifact=refName,
                    unavailable_reason=exc.reason,
                ),
            )
            raise GRPCError(
                Status.UNAVAILABLE,
                f"job artifact {refName}: {cause}: {exc}",
            ) from exc
        except CredentialsUnavailable as exc:
            # The step before the call: Flow Server could not read its own
            # projected ServiceAccount token. Retryable, and not an outage of
            # the controller.
            structuredLogger.info(
                f"SubmitJob did not fetch job artifact {refName}: this Flow "
                f"Server's ServiceAccount token is unavailable",
                event="lumeflow.flow.submit_job.job_artifact_unavailable",
                attrs=_flowEventAttrs(
                    outcome="failure",
                    job_artifact=refName,
                    unavailable_reason="credentials_unavailable",
                ),
            )
            raise GRPCError(
                Status.UNAVAILABLE,
                f"job artifact {refName}: this Flow Server could not read its "
                f"own ServiceAccount token to fetch it: {exc}",
            ) from exc
        structuredLogger.info(
            f"SubmitJob fetched job artifact {refName}",
            event="lumeflow.flow.submit_job.job_artifact_fetched",
            attrs=_flowEventAttrs(
                outcome="success",
                job_artifact=refName,
                fetch_outcome="FETCHED",
                size_bytes=fetched.size_bytes,
            ),
        )
        return fetched.job_bytes

    async def _async_runningJobForAppId(
        self, cluster_id: uuid.UUID, app_id: str
    ) -> Row | None:
        """The job under this app id that is not finished, or `None`."""
        async with self._session_maker() as session:
            return (
                await session.execute(
                    select(TabFlowJobs.id, TabFlowJobs.status).where(
                        (TabFlowJobs.cluster_id == cluster_id)
                        & (TabFlowJobs.app_id == app_id)
                        & TabFlowJobs.status.not_in(_TERMINAL_JOB_STATUSES)
                    )
                )
            ).one_or_none()

    async def _async_checkAppIdConflict(
        self,
        *,
        cluster_id: uuid.UUID,
        app_id: str,
        exc: IntegrityError,
    ) -> NoReturn:
        """Refuse a submission whose app id already has a job that is not finished.

        The message names no job (design §9): list, under its capability, shows
        which job holds the app id. The lookup decides only whether the other
        job finished in the meantime, which makes the refusal retryable.
        """
        try:
            runningRow = await self._async_runningJobForAppId(cluster_id, app_id)
        except Exception as lookupExc:
            structuredLogger.exception(
                "SubmitJob app id lookup failed",
                event="lumeflow.flow.submit_job.app_id_lookup_failed",
                attrs=_flowEventAttrs(
                    outcome="failure",
                    cluster_id=str(cluster_id),
                    app_id=app_id,
                    exception=str(lookupExc),
                ),
            )
            raise GRPCError(
                Status.UNAVAILABLE,
                f"could not look up the job already using app id {app_id!r}; retry",
            ) from lookupExc
        if runningRow is None:
            # The other job finished between the insert and the lookup.
            raise GRPCError(
                Status.FAILED_PRECONDITION,
                f"app id {app_id!r} had a job that is not finished; retry",
            ) from exc
        raise GRPCError(
            Status.FAILED_PRECONDITION,
            f"app id {app_id!r} already has an active job in this cluster",
        ) from exc

    async def _async_existingJobForToken(
        self, capability_token_id: uuid.UUID
    ) -> Row | None:
        """The persisted job row for this capability token, or `None`.

        The fetch alone, with no judgement attached, because the caller in the
        insert-conflict arm has to know that a row *exists* before the decision
        below runs: finding a row is what proves the admission belongs to a job
        that is persisted, and that is true whether the decision then returns
        that job's id or refuses the request as a replay.
        """
        async with self._session_maker() as session:
            return (
                await session.execute(
                    select(
                        TabFlowJobs.id,
                        TabFlowJobs.graph_hash,
                    ).where(TabFlowJobs.capability_token_id == capability_token_id)
                )
            ).one_or_none()

    def _resubmissionJobIdFromRow(
        self,
        row: Row,
        *,
        capability_token_id: uuid.UUID,
        submission_hash: bytes,
    ) -> str:
        """The job this capability token already produced, if this is a retry.

        One `jti` admits one job, so a second submission carrying it is one of
        three things and they must not be collapsed:

        - **the same submission again**, after its response was lost. The
          stored submission hash equals this request's, so the honest answer is
          the id that already exists. Anything else would make a dropped
          response an unrecoverable failure for a token that cannot be
          re-presented.
        - **a replay**, reusing a token to schedule *different* work. A
          differing hash says so, and it is `PERMISSION_DENIED`.
        - **a race still in flight**: the winner was admitted but has not
          committed its row yet, or it crashed between the two. There is no
          answer to give yet, so it is `FAILED_PRECONDITION`, which is
          retryable, rather than a refusal that would be wrong the moment the
          winner commits. That case has no row, so it is the caller's to
          raise -- this function is only reached once one has been found.

        The comparison is the stored `graph_hash`, and deliberately **not**
        the stored `serialized_dag`. That column holds a re-serialization of
        the merged DAG, and `Operator.init_args` is a protobuf map whose
        encoding order is randomized per process: two Flow Server processes, or
        one process either side of a restart, encode the same merged graph to
        different bytes. Comparing them refused a
        legitimate retry as a replay for any DAG with a multi-entry
        `init_args`. The hash loses nothing by dropping it -- it is taken over
        `request.serialized_dag` exactly as it arrived, plus the overrides, so
        it already binds every input the DAG column could
        witness, and it binds them as the *submitter* encoded them rather than
        as this process re-encoded them.

        Synchronous on purpose: it touches no session. The caller has already
        disowned the admission before it looked the row up and re-takes
        ownership only when there is no row, so nothing this function raises
        can lead to a release.
        """
        existingJobId, existingSubmissionHash = row
        matches = (
            existingSubmissionHash is not None
            and bytes(existingSubmissionHash) == submission_hash
        )
        if not matches:
            structuredLogger.warning(
                "SubmitJob refused a replayed capability token",
                event="lumeflow.flow.submit_job.capability_token_replay",
                attrs=_flowEventAttrs(
                    outcome="failure", job_id=str(existingJobId)
                ),
            )
            raise GRPCError(
                Status.PERMISSION_DENIED,
                f"capability token {capability_token_id} has already been used to "
                f"submit a different job",
            )
        structuredLogger.info(
            "SubmitJob returned the job this capability token already created",
            event="lumeflow.flow.submit_job.resubmitted",
            attrs=_flowEventAttrs(outcome="success", job_id=str(existingJobId)),
        )
        return str(existingJobId)

    def _resolveOperatorIdentities(self, dag: dag_pb2.Dag) -> dict[str, object]:
        """Every operator's service principal, by PR 15's precedence.

        Re-derived from the DAG wherever it is needed rather than persisted
        alongside the job. It is a pure function of the stored graph and the
        cluster default, so the mapping computed at launch is the mapping that
        was admitted; a persisted copy would be a cache with a way to disagree
        and nothing to gain, and it would need a schema change to hold.

        Only reached with a Security Controller configured, which is also the
        only state in which a cluster default is required -- so there is no
        fallback here. Without one nothing admits a job and nothing reads an
        operator's identity, and inventing a principal to resolve to would be a
        value no component honours.
        """
        return identity_resolution.resolveOperatorIdentities(
            dag,
            cluster_default=self._clusterDefaultWorkloadIdentity,
        )

    async def _async_admitJob(
        self,
        *,
        dag: dag_pb2.Dag,
        capability_token: str,
    ) -> Optional[Admission]:
        """Have the Security Controller admit the job, or refuse the submission.

        The identity set sent is what the graph *resolves to*, not what the
        token grants: a token may grant more than a job uses, and the Security
        Controller records one reference per identity the job actually runs as
        so an unused grant does not pin a namespace alive.

        A refusal is `PERMISSION_DENIED` carrying the outcome and the server's
        reason. Both are safe to surface -- the Security Controller's contract
        is that the reason names principals and outcomes and never token or key
        material -- and a user who cannot see which identity was not granted
        cannot fix their graph.

        `None` when no Security Controller is wired -- the local development
        backend -- which is also the only way the job row ends up with no
        capability token id.

        `AlreadyAdmitted` is deliberately allowed to escape: it is not a
        refusal, and the caller resolves it against the row the first admission
        produced.
        """
        if self._securityControllerClient is None:
            return None
        resolution = self._resolveOperatorIdentities(dag)
        principals = sorted(
            str(principal)
            for principal in identity_resolution.resolvedIdentitySet(resolution)
        )
        try:
            admission = await self._securityControllerClient.async_admitJob(
                service_principals=principals,
                capability_token=capability_token,
            )
        except AdmissionRefused as exc:
            structuredLogger.warning(
                "SubmitJob refused by the Security Controller",
                event="lumeflow.flow.submit_job.admission_refused",
                attrs=_flowEventAttrs(
                    outcome="failure",
                    admission_outcome=exc.outcome,
                    service_principals=",".join(principals),
                ),
            )
            raise GRPCError(
                Status.PERMISSION_DENIED,
                f"the job was not admitted ({exc.outcome}): {exc.reason}",
            ) from None
        except CredentialsRejected as exc:
            # Not the submitter's fault and not retryable: the Security
            # Controller refused *Flow Server's own* projected ServiceAccount
            # token -- the API server's TokenReview did not accept it, or it is
            # not the control namespace's `flow-server` ServiceAccount.
            # `UNAVAILABLE` would tell the submitter to keep trying against a
            # cluster that stays broken until an operator fixes it, so the
            # misconfiguration is named instead.
            raise GRPCError(
                Status.PERMISSION_DENIED,
                f"the Security Controller refused this Flow Server's own "
                f"identity, so no job can be admitted on this cluster; the "
                f"Flow Server ServiceAccount is misconfigured: {exc}",
            ) from exc
        except (SecurityControllerUnavailable, CredentialsUnavailable) as exc:
            # `CredentialsUnavailable` is the same condition one hop earlier:
            # Flow Server could not read its own projected ServiceAccount
            # token from the mounted file. Both mean "ask again", so both are
            # one `UNAVAILABLE` to the submitter.
            raise GRPCError(
                Status.UNAVAILABLE,
                f"the Security Controller could not be reached to admit the job: "
                f"{exc}",
            ) from exc
        structuredLogger.info(
            "SubmitJob admitted",
            event="lumeflow.flow.submit_job.admitted",
            attrs=_flowEventAttrs(
                outcome="success",
                service_principals=",".join(
                    identity.principal for identity in admission.identities
                ),
            ),
        )
        return admission

    async def _async_resolveIdentityPlacement(
        self,
        *,
        jobId: uuid.UUID,
        operatorName: str,
        dag: dag_pb2.Dag,
        controlNamespace: str,
    ) -> tuple[str, str, str]:
        """Where this operator's Pod runs: namespace, ServiceAccount, hash.

        Called immediately before each `Launch`, which is the point of it: the
        Security Controller creates an identity's namespace and ServiceAccount
        in the background, and asking here is what keeps a Pod from being
        created in a namespace that does not exist yet. `FAILED_PRECONDITION`
        means exactly that and is retried; `PERMISSION_DENIED` means the job was
        never admitted for this identity and is permanent, so it fails the job
        rather than spinning.

        A Security Controller that cannot be reached is neither. It raises
        `SecurityControllerUnavailable` out of this method rather than a
        `GRPCError`, because the caller in the launch fan-out has to tell an
        outage apart from a decision: a decision fails the job and tears it
        down, an outage leaves it startable for the next `StartJob`. Within the
        ready deadline it is retried alongside `FAILED_PRECONDITION`, since the
        two are indistinguishable while a controller is restarting.

        The third value is the `lumeflow-identity` label, which is the
        namespace's own suffix by design §8.1 and is read off the namespace this
        call just resolved. It used to be computed from the principal -- both
        sides ran `sha256(principal)[:16]` -- which is exactly the arrangement
        that let a label and the namespace it sat in disagree with nothing to
        notice. The name is a random draw now, held only on the Security
        Controller's row, so there is nothing left to recompute it from.

        With no Security Controller configured this is the transitional bypass
        of design §8.3: nothing admitted this job, no identity was minted for
        it, and there is no namespace for one to live in, so the answer is
        whatever `buildLegacyIdentityPlacement` makes of the control namespace
        -- the legacy operator namespace where there is one, and no placement at
        all on the deployments that export no control namespace, which is every
        deployment with no Kubernetes under it. The graph is not consulted
        either way. Resolving an identity here would invent a decision that
        nothing downstream honours, and would fail a launch -- an operator
        absent from the graph -- on a rule that only exists because an identity
        has to be admitted.
        """
        if self._securityControllerClient is None:
            return kubernetes_launch.buildLegacyIdentityPlacement(controlNamespace)
        resolution = self._resolveOperatorIdentities(dag)
        principal = resolution.get(operatorName)
        if principal is None:
            raise GRPCError(
                Status.FAILED_PRECONDITION,
                f"operator {operatorName} is not in the job's graph, so it has "
                f"no workload identity.",
            )
        principalText = str(principal)
        # The Security Controller identifies this job by the capability token it
        # was admitted under, so the row is where the key comes from. A job with
        # none was never admitted and can never resolve a placement.
        capabilityTokenId = await self._async_capabilityTokenIdFor(job_id=jobId)
        if capabilityTokenId is None:
            raise GRPCError(
                Status.FAILED_PRECONDITION,
                f"job {jobId} carries no capability token id, so it was never "
                f"admitted; operator {operatorName} cannot be launched.",
            )
        deadline = self._monotonic() + self._identityReadyTimeoutSeconds
        attempt = 0
        while True:
            attempt += 1
            try:
                resolved = await (
                    self._securityControllerClient.async_resolveServiceAccount(
                        capability_token_id=capabilityTokenId,
                        service_principal=principalText,
                    )
                )
                break
            except IdentityNotAdmitted as exc:
                raise GRPCError(
                    Status.FAILED_PRECONDITION,
                    f"job {jobId} was not admitted to run operator "
                    f"{operatorName} as {principalText}: {exc}",
                ) from None
            except CredentialsRejected as exc:
                # As at admission: this is Flow Server's own identity being
                # refused, not the job's. Waiting out the readiness timeout
                # would turn a permanent ServiceAccount misconfiguration into a
                # slow one, so it is refused at once and by name.
                raise GRPCError(
                    Status.PERMISSION_DENIED,
                    f"the Security Controller refused this Flow Server's own "
                    f"identity, so operator {operatorName} of job {jobId} "
                    f"cannot be placed; the Flow Server ServiceAccount is "
                    f"misconfigured: {exc}",
                ) from exc
            except (
                IdentityNotReady,
                SecurityControllerUnavailable,
                CredentialsUnavailable,
            ) as exc:
                if self._monotonic() >= deadline:
                    if isinstance(
                        exc,
                        (SecurityControllerUnavailable, CredentialsUnavailable),
                    ):
                        # Deliberately not a `GRPCError`. An outage that
                        # outlasts the deadline says nothing about this job:
                        # the fan-out reads this type to mean "startable
                        # later" and leaves the job alone, where a
                        # `FAILED_PRECONDITION` would fail it and tear down
                        # every operator already launched. A bearer this Pod
                        # cannot obtain yet is the same outage seen one layer
                        # down, so it is classified with it.
                        raise SecurityControllerUnavailable(
                            f"the Security Controller could not be reached for "
                            f"{self._identityReadyTimeoutSeconds:.0f}s over "
                            f"{attempt} attempts, so operator {operatorName} of "
                            f"job {jobId} could not be placed: {exc}"
                        ) from exc
                    raise GRPCError(
                        Status.FAILED_PRECONDITION,
                        f"the namespace and ServiceAccount for {principalText} "
                        f"were still not ready after "
                        f"{self._identityReadyTimeoutSeconds:.0f}s and "
                        f"{attempt} attempts; operator {operatorName} of job "
                        f"{jobId} cannot be launched: {exc}",
                    ) from None
                logger.info(
                    "StartJob waiting for identity objects operator_name=%s "
                    "principal=%s attempt=%d",
                    operatorName,
                    principalText,
                    attempt,
                    extra=_flowLogAttrs(
                        **{lumesof_logging.LUMESOF_OPERATOR_NAME: operatorName},
                    ),
                )
                await self._async_sleep(self._identityReadyPollIntervalSeconds)
        return (
            resolved.namespace,
            resolved.service_account_name,
            # Read off the namespace the Security Controller just returned. The
            # key is a random draw held on its identity row, so there is nothing
            # here to recompute it from.
            identity_resolution.identityKeyForNamespace(resolved.namespace),
        )

    async def _async_probeIdentityResolution(
        self, *, jobId: uuid.UUID, dag: dag_pb2.Dag
    ) -> None:
        """Reach the Security Controller once before any operator is launched.

        The mirror of the launch-settings gate above it, and it exists for the
        same failure. Identity placement is resolved *inside* the launch
        fan-out, once per operator; a Security Controller that is down when the
        fan-out starts therefore failed the job and tore it down, permanently,
        over an outage that says nothing about the job. Jobs do not survive a
        Security Controller restart if the only place that outage can be
        noticed is a path whose every error is terminal.

        So reachability is established here, where a failure is still a
        retryable `UNAVAILABLE` to the caller and the job is still `CREATED`
        with nothing launched and nothing to tear down. The submitter is what
        retries it, and the only thing that does: the `CreateLoop` selects
        `SUBMITTED` and `CANCEL_PENDING` jobs, so a `CREATED` job is outside
        it. Both submitters -- `lumectl jobs submit` and
        `flow_submit_job_cli` -- retry `StartJob` on `UNAVAILABLE` under the
        same bounded backoff they already use for a not-yet-startable job, so
        the job starts when the controller is back.

        This is a reachability gate and not a decision: it resolves the job's
        identities exactly once each and swallows both of the server's typed
        refusals. `IdentityNotReady` is the normal state of a freshly admitted
        job -- the objects are still being created and the fan-out's own retry
        loop is what waits for them -- and `IdentityNotAdmitted` is a permanent
        refusal that the fan-out already reports against the operator it
        belongs to, with the operator's name in the message. Deciding either
        one twice, in two places, is how the two places drift apart.
        """
        if self._securityControllerClient is None:
            return
        # Keyed by the capability token the job was admitted under, exactly as
        # `_async_resolveIdentityPlacement` is: a job with no token id was
        # never admitted, and that is the fan-out's refusal to report, not this
        # gate's -- it names the operator, and this gate has no operator.
        capabilityTokenId = await self._async_capabilityTokenIdFor(job_id=jobId)
        if capabilityTokenId is None:
            return
        resolution = self._resolveOperatorIdentities(dag)
        for principal in sorted(
            {str(principal) for principal in resolution.values()}
        ):
            try:
                await self._securityControllerClient.async_resolveServiceAccount(
                    capability_token_id=capabilityTokenId,
                    service_principal=principal,
                )
            except CredentialsRejected as exc:
                # As at admission and as in the fan-out: Flow Server's *own*
                # identity is being refused, not the job's. It is not a
                # `GRPCError`, so before this handler it escaped `StartJob`
                # untranslated -- grpclib reported `UNKNOWN`, the claim this
                # starter holds was never released, and the `PERMISSION_DENIED`
                # naming the misconfigured ServiceAccount was unreachable from
                # `StartJob` even though the fan-out below defines it. The
                # caller of this probe releases the claim for every `GRPCError`
                # it raises, which is why this has to be one.
                raise GRPCError(
                    Status.PERMISSION_DENIED,
                    f"the Security Controller refused this Flow Server's own "
                    f"identity, so job {jobId} cannot be placed; the Flow "
                    f"Server ServiceAccount is misconfigured: {exc}",
                ) from exc
            except (SecurityControllerUnavailable, CredentialsUnavailable) as exc:
                logger.warning(
                    "StartJob deferred: the Security Controller is unreachable "
                    "principal=%s",
                    principal,
                    exc_info=True,
                )
                raise GRPCError(
                    Status.UNAVAILABLE,
                    f"the Security Controller could not be reached to place "
                    f"job {jobId}; the job is unchanged and StartJob can be "
                    f"retried: {exc}",
                ) from exc
            except (IdentityNotAdmitted, IdentityNotReady):
                continue

    async def _async_capabilityTokenIdFor(
        self, *, job_id: uuid.UUID
    ) -> Optional[uuid.UUID]:
        """The `jti` this job was admitted under, or `None` if it has none.

        Read from the row every time rather than cached: it is written once at
        submission and never changes, and a cache keyed on job id would be a
        second copy of the one fact that decides which admission a launch or a
        release refers to.
        """
        async with self._session_maker() as session:
            return (
                await session.execute(
                    select(TabFlowJobs.capability_token_id).where(
                        TabFlowJobs.id == job_id
                    )
                )
            ).scalar_one_or_none()

    async def _async_releaseJobIdentities(self, job_id: uuid.UUID) -> None:
        """Drop the job's identity references. Never raises.

        Called on every path a job ends by. A failure here is logged and left to
        `ReportLiveJobs`: the alternative is failing a teardown that has already
        succeeded in every other respect, and reconciliation exists precisely so
        that a missed release costs a few minutes of a namespace staying warm
        rather than a stuck job.

        The release is keyed on the row's capability token id, which is the
        only name the Security Controller knows this job by. A row without one
        was never admitted, so there is nothing to release.

        Taken through the job's launch gate, which closes it and then waits for
        the launches already inside it, all before the RPC: an operator launch
        that has already resolved its ServiceAccount finishes first and its Pod
        is torn down by the normal teardown, and any launch that has not started
        yet is refused. Without both halves, `ResolveServiceAccount` and
        `ReleaseJob` could interleave so that a Pod is created under an
        identity whose references have just been dropped.

        Reached directly only from the paths that end a job *without* tearing
        its resources down (`_async_markJobFailed`). Every teardown holds the
        gate from before its first `Destroy` -- see
        `_async_teardownJobResources` -- and reaches the release through
        `_async_releaseJobIdentitiesGated` instead, because the gate's lock is
        not reentrant.
        """
        if self._securityControllerClient is None:
            return
        async with self._async_holdingJobRelease(job_id):
            await self._async_releaseJobIdentitiesGated(job_id)

    @contextlib.asynccontextmanager
    async def _async_holdingJobRelease(self, job_id: uuid.UUID):
        """Hold the release side of a job's launch gate for the whole block.

        Closes the gate, waits out the launches already inside it, and keeps it
        closed until the block ends. Taking it around a *whole* teardown rather
        than around the `ReleaseJob` call at the end of one is the point: the
        teardown destroys executors and writes the terminal status first, so a
        launch that got through the gate a moment earlier used to finish after
        `Destroy` had already run for every executor the teardown knew about,
        leaving its Pod behind. Holding from the start means the in-flight
        launch completes before the first `Destroy`, and its Pod is one of the
        ones that teardown destroys.

        The acquire is inside the `try` and `gate` is bound only once it has
        succeeded, so a cancellation during the wait -- which
        `async_beginRelease` undoes for itself -- cannot reach an `endRelease`
        on a lock this frame never held.
        """
        gate = None
        try:
            if self._securityControllerClient is not None:
                candidate = self._jobLaunchGate(job_id)
                await candidate.async_beginRelease()
                gate = candidate
                self._releasedJobIds[job_id] = None
                while len(self._releasedJobIds) > self._releasedJobIdCapacity:
                    self._releasedJobIds.pop(next(iter(self._releasedJobIds)))
            yield
        finally:
            if gate is not None:
                # The launch window is over for this job: any later launch
                # builds a gate that is already closed, from the released set.
                self._jobLaunchGates.pop(job_id, None)
                gate.endRelease()

    async def _async_releaseJobIdentitiesGated(self, job_id: uuid.UUID) -> None:
        """The release itself, with the job's launch gate already closed."""
        try:
            capabilityTokenId = await self._async_capabilityTokenIdFor(job_id=job_id)
        except SQLAlchemyError:
            logger.warning(
                "ReleaseJob skipped for job %s: its capability token id could "
                "not be read; leaving the reference to ReportLiveJobs",
                job_id,
                exc_info=True,
            )
            return
        if capabilityTokenId is None:
            return
        try:
            await self._securityControllerClient.async_releaseJob(
                capability_token_id=capabilityTokenId
            )
        except Exception:
            # The job id is not restated in `extra`: `_async_markJobFailed` and
            # the teardown paths both run inside `_jobLoggingContext`, which has
            # already bound it, and the logging module refuses to overwrite a
            # bound key rather than quietly preferring one of the two.
            logger.warning(
                "ReleaseJob failed for job %s; leaving the reference to "
                "ReportLiveJobs",
                job_id,
                exc_info=True,
            )

    async def _async_releaseUnpersistedAdmission(
        self, capability_token_id: uuid.UUID
    ) -> None:
        """Give back an admission whose job row never committed. Never raises.

        Not `_async_releaseJobIdentities`: that one is keyed on a job id and
        reads the token id off the row, and the whole point here is that there
        is no row. The token id is the one this submission was just admitted
        under, so it is passed straight through.

        A failure is logged and left to `ReportLiveJobs`, which is the same
        answer every other release path gives: the reconciliation of design
        section 8.3 releases an admission with no live job once it is older
        than the grace window, so the cost of this call failing is bounded
        rather than permanent. It must not turn into the error the submitter
        sees -- the submission has already failed, and replacing its cause with
        a teardown failure would hide why.
        """
        if self._securityControllerClient is None:
            return
        try:
            await self._securityControllerClient.async_releaseJob(
                capability_token_id=capability_token_id
            )
        except Exception:
            logger.warning(
                "ReleaseJob failed for capability token %s admitted for a job "
                "that was never persisted; leaving the reference to "
                "ReportLiveJobs",
                capability_token_id,
                exc_info=True,
            )

    def _applyOperatorInitArgsOverrides(
        self,
        *,
        dag: dag_pb2.Dag,
        overrides,
    ) -> dag_pb2.Dag:
        """Return a copy of dag with per-job init_args overrides merged in.

        Overrides merge per key: a named key replaces the authored value, and
        authored keys the override does not name are preserved. This lets a job
        run change one init arg without restating the operator's whole map.

        Args:
            dag: Submitted DAG, left unmodified.
            overrides: Map of operator name to OperatorInitArgs from the request.

        Returns:
            The merged DAG, or dag itself when there are no overrides.

        Raises:
            ValueError: If an override names an operator absent from the DAG, or
                carries an unusable init_args key.
        """
        if not overrides:
            return dag

        operatorNames = {operator.name for operator in dag.operators}
        unknownNames = sorted(set(overrides.keys()) - operatorNames)
        if unknownNames:
            known = ", ".join(sorted(operatorNames))
            raise ValueError(
                f"operator_init_args_overrides names operators not in job_dag: "
                f"{', '.join(unknownNames)} (known operators: {known})"
            )

        for operatorName, override in overrides.items():
            validateInitArgs(dict(override.values), operatorName=operatorName)

        mergedDag = dag_pb2.Dag()
        mergedDag.CopyFrom(dag)
        for operator in mergedDag.operators:
            override = overrides.get(operator.name)
            if override is None or not override.values:
                continue
            for key, value in override.values.items():
                operator.init_args[key] = value
        return mergedDag

    def _parseStartupPolicy(
        self,
        startupPolicy: flow_server_pb2.StartupPolicy | None,
    ) -> dict[str, int]:
        if startupPolicy is None:
            return {}
        parsedPolicy: dict[str, int] = {}
        for fieldName in sorted(_STARTUP_POLICY_INT_FIELDS):
            if not startupPolicy.HasField(fieldName):
                continue
            parsedPolicy[fieldName] = getattr(startupPolicy, fieldName)
        return self._normalizeStartupPolicy(parsedPolicy)

    def _normalizeStartupPolicy(self, startupPolicy: dict[str, object]) -> dict[str, int]:
        normalizedPolicy: dict[str, int] = {}
        for fieldName, value in startupPolicy.items():
            if fieldName not in _STARTUP_POLICY_INT_FIELDS:
                raise ValueError(f"startup_policy.{fieldName} is not supported.")
            if isinstance(value, bool) or not isinstance(value, int):
                raise ValueError(f"startup_policy.{fieldName} must be an integer.")
            if fieldName in _STARTUP_POLICY_POSITIVE_INT_FIELDS and value <= 0:
                raise ValueError(f"startup_policy.{fieldName} must be > 0.")
            if fieldName in _STARTUP_POLICY_NONNEGATIVE_INT_FIELDS and value < 0:
                raise ValueError(f"startup_policy.{fieldName} must be >= 0.")
            normalizedPolicy[fieldName] = value
        return normalizedPolicy

    def _serializeStartupPolicy(self, startupPolicy: dict[str, int]) -> dict[str, int]:
        return dict(startupPolicy)

    def _deserializeStartupPolicy(self, startupPolicy: object) -> dict[str, int]:
        if startupPolicy is None:
            return {}
        loadedPolicy = startupPolicy
        if isinstance(startupPolicy, str):
            try:
                loadedPolicy = json.loads(startupPolicy)
            except json.JSONDecodeError as exc:
                raise ValueError("Stored startup_policy is not valid JSON.") from exc
        if not isinstance(loadedPolicy, dict):
            raise ValueError("Stored startup_policy must be a JSON object.")
        return self._normalizeStartupPolicy(loadedPolicy)

    async def _async_resolveStartupPolicy(self, jobId: uuid.UUID) -> _StartupPolicy:
        async with self._session_maker() as session:
            row = (
                await session.execute(
                    select(TabFlowJobs.startup_policy).where(TabFlowJobs.id == jobId)
                )
            ).one_or_none()
        if row is None:
            raise GRPCError(Status.NOT_FOUND, f"Job {jobId} was not found.")

        persistedPolicy = self._deserializeStartupPolicy(row[0])
        return _StartupPolicy(
            maxLaunchAttempts=int(
                persistedPolicy.get(
                    "max_launch_attempts",
                    await self._async_getDefaultStartJobMaxLaunchAttempts(),
                )
            ),
            launchTimeoutSeconds=float(
                persistedPolicy.get(
                    "launch_timeout_seconds",
                    await self._async_getDefaultStartJobLaunchTimeoutSeconds(),
                )
            ),
            readinessTimeoutSeconds=float(
                persistedPolicy.get(
                    "readiness_timeout_seconds",
                    await self._async_getDefaultStartJobReadinessTimeoutSeconds(),
                )
            ),
            nonresponsiveTimeoutSeconds=float(
                persistedPolicy.get(
                    "nonresponsive_timeout_seconds",
                    await self._async_getDefaultStartJobNonresponsiveTimeoutSeconds(),
                )
            ),
            maxConcurrentLaunches=int(
                persistedPolicy.get(
                    "max_concurrent_launches",
                    await self._async_getDefaultStartJobMaxConcurrentLaunches(),
                )
            ),
            maxConcurrentReplacements=int(
                persistedPolicy.get(
                    "max_concurrent_replacements",
                    await self._async_getDefaultStartJobMaxConcurrentReplacements(),
                )
            ),
            maxConcurrentExecutorDestroys=int(
                persistedPolicy.get(
                    "max_concurrent_executor_destroys",
                    await self._async_getDefaultStartJobMaxConcurrentExecutorDestroys(),
                )
            ),
            maxConcurrentNodeDeletes=int(
                persistedPolicy.get(
                    "max_concurrent_node_deletes",
                    await self._async_getDefaultStartJobMaxConcurrentNodeDeletes(),
                )
            ),
            replacementBackoffMs=int(
                persistedPolicy.get(
                    "replacement_backoff_ms",
                    await self._async_getDefaultStartJobReplacementBackoffMs(),
                )
            ),
        )

    def _inferAndValidateJobType(self, *, loaded_flow: FlowGraph) -> str:
        """The job type the DAG's links make it; the app id plays no part.

        Exactly one SYNC_INJECTOR and one SYNC_RETRIEVER with no ASYNC_INJECTOR
        is synchronous; no SYNC_INJECTOR and no SYNC_RETRIEVER, with any number
        of ASYNC_INJECTORs including none, is asynchronous. Every other link
        combination is refused. A DAG mixing SYNC_INJECTOR and ASYNC_INJECTOR
        links never reaches here at submit: FlowGraph.validate, which runs
        first, refuses any DAG without exactly one injector.
        """
        syncInjectorCount = 0
        asyncInjectorCount = 0
        syncRetrieverCount = 0
        for spec in loaded_flow.iterLinkSpecs():
            if spec.linkType == _LINK_TYPE_SYNC_INJECTOR:
                syncInjectorCount += 1
            elif spec.linkType == _LINK_TYPE_ASYNC_INJECTOR:
                asyncInjectorCount += 1
            elif spec.linkType == _LINK_TYPE_SYNC_RETRIEVER:
                syncRetrieverCount += 1

        # Graph validation already refuses mixed injectors; the asyncInjectorCount
        # clause keeps this rule self-contained.
        if syncInjectorCount == 1 and syncRetrieverCount == 1 and asyncInjectorCount == 0:
            return _JOB_TYPE_SYNCHRONOUS
        if syncInjectorCount == 0 and syncRetrieverCount == 0:
            return _JOB_TYPE_ASYNCHRONOUS
        raise ValueError(
            f"the DAG's links make no job type: it has {syncInjectorCount} SYNC_INJECTOR, "
            f"{asyncInjectorCount} ASYNC_INJECTOR and {syncRetrieverCount} SYNC_RETRIEVER "
            f"links; a synchronous job has exactly one SYNC_INJECTOR, one SYNC_RETRIEVER "
            f"and no ASYNC_INJECTOR, an asynchronous job has no SYNC_INJECTOR and no "
            f"SYNC_RETRIEVER"
        )

    async def async_startJob(
        self,
        stream: Stream[
            flow_server_pb2.StartJobRequest,
            flow_server_pb2.StartJobResponse,
        ],
    ) -> None:
        request_job_id = ""
        try:
            request = await self._async_recvRequest(stream, "StartJob")
            request_job_id = request.job_id
            with lumesof_logging.loggingContext(
                **{
                    lumesof_logging.RPC_METHOD: "StartJob",
                    lumesof_logging.LUMESOF_CLUSTER_ID: str(self._cluster_id),
                    lumesof_logging.LUMESOF_JOB_ID: request.job_id.strip(),
                    "enable_debug": request.enable_debug,
                    "debug_hold_seconds": (
                        request.debug_hold_seconds
                        if request.HasField("debug_hold_seconds")
                        else None
                    ),
                }
            ):
                job_id = self._parseUuid(request.job_id, "job_id")
                debugHoldSeconds = self._resolveDebugHoldSeconds(request)
                await self._async_startJob(
                    job_id,
                    debugHoldSeconds=debugHoldSeconds,
                )
                structuredLogger.info(
                    "StartJob completed",
                    event="lumeflow.flow.start_job.completed",
                    attrs=_flowEventAttrs(outcome="success"),
                )
                await self._async_sendMessage(
                    stream,
                    flow_server_pb2.StartJobResponse(job_id=str(job_id)),
                )
        except Exception:
            structuredLogger.exception(
                "StartJob failed",
                event="lumeflow.flow.start_job.failed",
                attrs=_flowEventAttrs(
                    outcome="failure",
                    cluster_id=str(self._cluster_id),
                    job_id=request_job_id or "<missing>",
                ),
            )
            raise

    @_rpcExceptionTrap("StartJob")
    async def StartJob(
        self,
        stream: Stream[
            flow_server_pb2.StartJobRequest,
            flow_server_pb2.StartJobResponse,
        ],
    ) -> None:
        await self.async_startJob(stream)

    async def async_cancelJob(
        self,
        stream: Stream[
            flow_server_pb2.CancelJobRequest,
            flow_server_pb2.CancelJobResponse,
        ],
    ) -> None:
        request = await self._async_recvRequest(stream, "CancelJob")
        with lumesof_logging.loggingContext(
            **{
                lumesof_logging.RPC_METHOD: "CancelJob",
                lumesof_logging.LUMESOF_CLUSTER_ID: str(self._cluster_id),
                lumesof_logging.LUMESOF_JOB_ID: request.job_id.strip(),
            }
        ):
            job_id = self._parseUuid(request.job_id, "job_id")
            response_job_id = await self._async_markCancelRequested(
                job_id=job_id,
                reason=request.reason or "",
            )
            structuredLogger.info(
                "CancelJob completed",
                event="lumeflow.flow.cancel_job.completed",
                attrs=_flowEventAttrs(outcome="success"),
            )
            await self._async_sendMessage(
                stream,
                flow_server_pb2.CancelJobResponse(job_id=response_job_id),
            )

    @_rpcExceptionTrap("CancelJob")
    async def CancelJob(
        self,
        stream: Stream[
            flow_server_pb2.CancelJobRequest,
            flow_server_pb2.CancelJobResponse,
        ],
    ) -> None:
        await self.async_cancelJob(stream)

    async def async_deleteJob(
        self,
        stream: Stream[
            flow_server_pb2.DeleteJobRequest,
            flow_server_pb2.DeleteJobResponse,
        ],
    ) -> None:
        request = await self._async_recvRequest(stream, "DeleteJob")
        with lumesof_logging.loggingContext(
            **{
                lumesof_logging.RPC_METHOD: "DeleteJob",
                lumesof_logging.LUMESOF_CLUSTER_ID: str(self._cluster_id),
                lumesof_logging.LUMESOF_JOB_ID: request.job_id.strip(),
            }
        ):
            job_id = self._parseUuid(request.job_id, "job_id")
            response_job_id = await self._async_deleteTerminalJob(job_id)
            structuredLogger.info(
                "DeleteJob completed",
                event="lumeflow.flow.delete_job.completed",
                attrs=_flowEventAttrs(outcome="success"),
            )
            await self._async_sendMessage(
                stream,
                flow_server_pb2.DeleteJobResponse(job_id=response_job_id),
            )

    @_rpcExceptionTrap("DeleteJob")
    async def DeleteJob(
        self,
        stream: Stream[
            flow_server_pb2.DeleteJobRequest,
            flow_server_pb2.DeleteJobResponse,
        ],
    ) -> None:
        await self.async_deleteJob(stream)

    async def async_getJobStatus(
        self,
        stream: Stream[
            flow_server_pb2.GetJobStatusRequest,
            flow_server_pb2.GetJobStatusResponse,
        ],
    ) -> None:
        request = await self._async_recvRequest(stream, "GetJobStatus")
        with lumesof_logging.loggingContext(
            **{
                lumesof_logging.RPC_METHOD: "GetJobStatus",
                lumesof_logging.LUMESOF_CLUSTER_ID: str(self._cluster_id),
                lumesof_logging.LUMESOF_JOB_ID: request.job_id.strip(),
            }
        ):
            job_id = self._parseUuid(request.job_id, "job_id")
            status, message, updated_at = await self._async_getJobStatus(job_id)
            structuredLogger.debug(
                "GetJobStatus completed",
                event="lumeflow.flow.get_job_status.completed",
                attrs=_flowEventAttrs(outcome="success", job_status=status),
            )
            await self._async_sendMessage(
                stream,
                flow_server_pb2.GetJobStatusResponse(
                    job_id=str(job_id),
                    status=status,
                    message=message,
                    updated_at=updated_at,
                )
            )

    @_rpcExceptionTrap("GetJobStatus")
    async def GetJobStatus(
        self,
        stream: Stream[
            flow_server_pb2.GetJobStatusRequest,
            flow_server_pb2.GetJobStatusResponse,
        ],
    ) -> None:
        await self.async_getJobStatus(stream)

    async def async_listJobs(
        self,
        stream: Stream[
            flow_server_pb2.ListRequest,
            flow_server_pb2.ListResponse,
        ],
    ) -> None:
        request = await self._async_recvRequest(stream, "List")
        includeTerminal = bool(getattr(request, "include_terminal", False))
        response = await self._async_listJobsInternal(includeTerminal=includeTerminal)
        await self._async_sendMessage(stream, response)

    @_rpcExceptionTrap("List")
    async def List(
        self,
        stream: Stream[
            flow_server_pb2.ListRequest,
            flow_server_pb2.ListResponse,
        ],
    ) -> None:
        await self.async_listJobs(stream)

    async def async_injectMessage(
        self,
        stream: Stream[
            flow_server_pb2.InjectMessageRequest,
            flow_server_pb2.InjectMessageResponse,
        ],
    ) -> None:
        request = await self._async_recvRequest(stream, "InjectMessage")
        requestTraceId = (
            request.message.message_context.trace_id
            if request.HasField("message")
            and request.message.HasField("message_context")
            and request.message.message_context.trace_id
            else ""
        )
        contextAttrs = {
            lumesof_logging.RPC_METHOD: "InjectMessage",
            lumesof_logging.LUMESOF_CLUSTER_ID: str(self._cluster_id),
            lumesof_logging.LUMESOF_JOB_ID: request.job_id.strip(),
        }
        if requestTraceId:
            contextAttrs[lumesof_logging.TRACE_ID] = requestTraceId
        with lumesof_logging.loggingContext(**contextAttrs):
            response = await self._async_injectMessage(request)
            structuredLogger.debug(
                "InjectMessage completed",
                event="lumeflow.flow.inject_message.completed",
                attrs=_flowEventAttrs(outcome="success"),
            )
            await self._async_sendMessage(stream, response)

    @_rpcExceptionTrap("InjectMessage")
    async def InjectMessage(
        self,
        stream: Stream[
            flow_server_pb2.InjectMessageRequest,
            flow_server_pb2.InjectMessageResponse,
        ],
    ) -> None:
        await self.async_injectMessage(stream)

    async def async_getJobInjectionMetadata(
        self,
        stream: Stream[
            flow_server_pb2.GetJobInjectionMetadataRequest,
            flow_server_pb2.GetJobInjectionMetadataResponse,
        ],
    ) -> None:
        request = await self._async_recvRequest(stream, "GetJobInjectionMetadata")
        with lumesof_logging.loggingContext(
            **{
                lumesof_logging.RPC_METHOD: "GetJobInjectionMetadata",
                lumesof_logging.LUMESOF_CLUSTER_ID: str(self._cluster_id),
                lumesof_logging.LUMESOF_JOB_ID: request.job_id.strip(),
            }
        ):
            response = await self._async_getJobInjectionMetadata(request)
            await self._async_sendMessage(stream, response)

    @_rpcExceptionTrap("GetJobInjectionMetadata")
    async def GetJobInjectionMetadata(
        self,
        stream: Stream[
            flow_server_pb2.GetJobInjectionMetadataRequest,
            flow_server_pb2.GetJobInjectionMetadataResponse,
        ],
    ) -> None:
        await self.async_getJobInjectionMetadata(stream)

    async def async_maintain(
        self,
        stream: Stream[
            flow_server_pb2.MaintainRequest,
            flow_server_pb2.MaintainResponse,
        ],
    ) -> None:
        request = await self._async_recvRequest(stream, "Maintain")
        logger.debug("Maintain received")
        if not request.reconcile:
            await self._async_sendMessage(
                stream,
                flow_server_pb2.MaintainResponse(
                    accepted=False,
                    details="reconcile=false is not supported",
                ),
            )
            return

        reconciledJobs, failedJobs = await self._async_reconcileStartedJobs()
        await self._async_sendMessage(
            stream,
            flow_server_pb2.MaintainResponse(
                accepted=True,
                details=f"reconciled_jobs={reconciledJobs} failed_jobs={failedJobs}",
            ),
        )

    @_rpcExceptionTrap("Maintain")
    async def Maintain(
        self,
        stream: Stream[
            flow_server_pb2.MaintainRequest,
            flow_server_pb2.MaintainResponse,
        ],
    ) -> None:
        await self.async_maintain(stream)

    async def _async_reconcileStartedJobs(self) -> tuple[int, int]:
        async with self._session_maker() as session:
            try:
                rows = (
                    await session.execute(
                        select(TabFlowJobs.id)
                        .where(TabFlowJobs.cluster_id == self._cluster_id)
                        .where(TabFlowJobs.status == "STARTED")
                        .order_by(TabFlowJobs.last_action_ts.asc())
                    )
                ).all()
            except DBAPIError as exc:
                logger.warning("Maintain failed reading started jobs", exc_info=True)
                raise GRPCError(Status.INTERNAL, "Database error while reconciling started jobs.") from exc

        reconciledJobs = 0
        failedJobs = 0
        for (jobId,) in rows:
            outcome = await self._async_reconcileStartedJob(job_id=jobId)
            reconciledJobs += 1
            if outcome == "FAILED":
                failedJobs += 1
        return reconciledJobs, failedJobs

    async def _async_reconcileStartedJob(self, *, job_id: uuid.UUID) -> str:
        with _jobLoggingContext(jobId=job_id):
            async with self._session_maker() as session:
                try:
                    jobRow = (
                        await session.execute(
                            select(TabFlowJobs.status, TabFlowJobs.controller_id)
                            .where(TabFlowJobs.id == job_id)
                        )
                    ).one_or_none()
                except DBAPIError as exc:
                    logger.warning("Maintain failed reading started job", exc_info=True)
                    raise GRPCError(Status.INTERNAL, "Database error while reconciling job state.") from exc

            if jobRow is None:
                logger.info("Maintain skipping missing job row")
                return "SKIPPED"

            jobStatus, controllerId = jobRow
            if jobStatus != "STARTED":
                logger.info(
                    "Maintain skipping non-started job status=%s",
                    jobStatus,
                    extra=_flowLogAttrs(job_status=jobStatus),
                )
                return "SKIPPED"

            if controllerId is None:
                reason = "started job is missing controller_id"
                await self._async_teardownJobResources(
                    job_id=job_id,
                    expectedStatus="STARTED",
                    finalStatus="FAILED",
                    terminationReason=reason,
                    honorDebugPreservation=True,
                )
                return "FAILED"

            try:
                materializedInstances = await self._async_loadMaterializedInstancesForJob(job_id)
            except DBAPIError as exc:
                logger.warning(
                    "Maintain failed reading operator instances",
                    exc_info=True,
                )
                raise GRPCError(
                    Status.INTERNAL,
                    "Database error while reconciling operator instances.",
                ) from exc

            instancesByName: dict[str, list[_MaterializedLogicalInstance]] = {}
            for materializedInstance in materializedInstances.values():
                if not materializedInstance.nodeId or not materializedInstance.executorId:
                    continue
                instancesByName.setdefault(
                    materializedInstance.slotKey.operatorName,
                    [],
                ).append(materializedInstance)
            nodeInfoByNode = self._buildOperatorNodeInfoByNode(
                instancesByName=instancesByName
            )
            if not nodeInfoByNode:
                reason = "started job has no operator instances to reconcile"
                await self._async_teardownJobResources(
                    job_id=job_id,
                    expectedStatus="STARTED",
                    finalStatus="FAILED",
                    terminationReason=reason,
                    honorDebugPreservation=True,
                )
                return "FAILED"

            heartbeatRecencySeconds = (
                await self._async_getStartJobOperatorReadyHeartbeatRecencySeconds()
            )
            entriesByNode = await self._async_getNodeStatuses(
                nodeIds=sorted(nodeInfoByNode)
            )
            evaluations = await self._async_collectOperatorNodeEvaluations(
                nodeInfoByNode=nodeInfoByNode,
                entriesByNode=entriesByNode,
                heartbeatRecencySeconds=heartbeatRecencySeconds,
            )
            failedEvaluations = [
                evaluation
                for evaluation in evaluations
                if evaluation.classification
                in (_NODE_EVALUATION_TERMINAL_FAILURE, _NODE_EVALUATION_INVALID_STATUS)
            ]
            if not failedEvaluations:
                return "HEALTHY"

            terminationReason = "; ".join(
                evaluation.summary for evaluation in failedEvaluations
            )
            await self._async_teardownJobResources(
                job_id=job_id,
                expectedStatus="STARTED",
                finalStatus="FAILED",
                terminationReason=terminationReason,
                honorDebugPreservation=True,
            )
            return "FAILED"

    async def _async_recvRequest(
        self,
        stream: Stream[object, object],
        rpc_name: str,
    ) -> object:
        recv_message = getattr(stream, "async_recvMessage", None) or stream.recv_message
        request = await recv_message()
        if request is None:
            raise GRPCError(Status.INVALID_ARGUMENT, f"{rpc_name} request missing payload.")
        return request

    async def _async_sendMessage(self, stream: Stream[object, object], response: object) -> None:
        send_message = getattr(stream, "async_sendMessage", None) or stream.send_message
        await send_message(response)

    def _parseUuid(self, raw_value: str, field_name: str) -> uuid.UUID:
        if not raw_value:
            raise GRPCError(Status.INVALID_ARGUMENT, f"{field_name} must be provided.")
        try:
            return uuid.UUID(raw_value)
        except ValueError as exc:
            logger.warning(
                f"Invalid UUID field field_name={field_name} raw_value={raw_value}",
                exc_info=True,
            )
            raise GRPCError(Status.INVALID_ARGUMENT, f"{field_name} must be a valid UUID string.") from exc

    def _toJobStatusEnum(self, status: str) -> int:
        return {
            "SUBMITTED": flow_server_pb2.JOB_STATUS_SUBMITTED,
            "CREATED": flow_server_pb2.JOB_STATUS_CREATED,
            "READY": flow_server_pb2.JOB_STATUS_CREATED,
            "STARTED": flow_server_pb2.JOB_STATUS_STARTED,
            "FINISHED": flow_server_pb2.JOB_STATUS_FINISHED,
            "FAILED": flow_server_pb2.JOB_STATUS_FAILED,
            "CANCEL_PENDING": flow_server_pb2.JOB_STATUS_CANCEL_PENDING,
            "CANCELLED": flow_server_pb2.JOB_STATUS_CANCELLED,
        }.get(status, flow_server_pb2.JOB_STATUS_UNKNOWN)

    def _timestampFromDatetime(self, value: object) -> timestamp_pb2.Timestamp:
        timestamp = timestamp_pb2.Timestamp()
        if value is None:
            return timestamp
        if not hasattr(value, "tzinfo"):
            return timestamp
        dt_value = value
        if dt_value.tzinfo is None:
            dt_value = dt_value.replace(tzinfo=timezone.utc)
        else:
            dt_value = dt_value.astimezone(timezone.utc)
        timestamp.FromDatetime(dt_value)
        return timestamp

    async def _async_listJobsInternal(self, *, includeTerminal: bool) -> flow_server_pb2.ListResponse:
        terminal_statuses = ("FINISHED", "FAILED", "CANCELLED")
        where_clauses = [TabFlowJobs.cluster_id == self._cluster_id]
        if not includeTerminal:
            where_clauses.append(~TabFlowJobs.status.in_(terminal_statuses))
        async with self._session_maker() as session:
            try:
                rows = (
                    await session.execute(
                        select(
                            TabFlowJobs.id,
                            TabFlowJobs.status,
                            TabFlowJobs.owner,
                            TabFlowJobs.app_id,
                            TabFlowJobs.job_type,
                            TabFlowJobs.controller_id,
                            TabFlowJobs.substrate,
                            TabFlowJobs.bridge_ingress_link_ref,
                            TabFlowJobs.created_at,
                            TabFlowJobs.last_action_ts,
                        )
                        .where(*where_clauses)
                        .order_by(TabFlowJobs.created_at.desc())
                    )
                ).all()
            except DBAPIError as exc:
                logger.exception("List failed reading active jobs.")
                raise GRPCError(Status.INTERNAL, "Database error while listing jobs.") from exc

        response = flow_server_pb2.ListResponse()
        for row in rows:
            job = response.jobs.add(
                job_id=str(row.id),
                status=self._toJobStatusEnum(row.status),
                owner=row.owner or "",
                app_id=row.app_id or "",
                job_type=row.job_type or "",
                controller_id=str(row.controller_id) if row.controller_id else "",
                substrate=row.substrate or "",
                injector_link_ref=row.bridge_ingress_link_ref or "",
            )
            job.created_at.CopyFrom(self._timestampFromDatetime(row.created_at))
            job.updated_at.CopyFrom(self._timestampFromDatetime(row.last_action_ts))
        return response

    async def _async_listActiveJobs(self) -> flow_server_pb2.ListResponse:
        return await self._async_listJobsInternal(includeTerminal=False)

    async def _async_loadJobInjectionRow(
        self,
        job_id: uuid.UUID,
        *,
        rpcName: str,
    ) -> tuple[str, str | None, str | None, str | None]:
        """Load the injection fields of one of this cluster's jobs.

        The one query both `InjectMessage` and `GetJobInjectionMetadata` read,
        so the gateway's checks see exactly what the inject path checks.
        Returns `(status, job_type, injector_link_ref, app_id)` as stored. The
        injector link ref (`bridge_ingress_link_ref`) is the handle an inject
        names: OpNet Manager resolves it, and it is not a capability (boundary
        design §12).
        Raises `NOT_FOUND` when this cluster has no such job and `INTERNAL` on
        a database error.
        """
        async with self._session_maker() as session:
            try:
                row = (
                    await session.execute(
                        select(
                            TabFlowJobs.status,
                            TabFlowJobs.job_type,
                            TabFlowJobs.bridge_ingress_link_ref,
                            TabFlowJobs.app_id,
                        )
                        .where(TabFlowJobs.id == job_id)
                        .where(TabFlowJobs.cluster_id == self._cluster_id)
                        .limit(1)
                    )
                ).one_or_none()
            except DBAPIError as exc:
                logger.exception(f"{rpcName} failed reading job row")
                raise GRPCError(Status.INTERNAL, "Database error while loading job metadata.") from exc

        if row is None:
            raise GRPCError(Status.NOT_FOUND, "job_id is not found.")
        status, job_type, injector_link_ref, app_id = row
        return status, job_type, injector_link_ref, app_id

    async def _async_getJobInjectionMetadata(
        self,
        request: flow_server_pb2.GetJobInjectionMetadataRequest,
    ) -> flow_server_pb2.GetJobInjectionMetadataResponse:
        job_id = self._parseUuid(request.job_id, "job_id")
        structuredLogger.debug(
            "GetJobInjectionMetadata request",
            event="lumeflow.flow.get_job_injection_metadata.request",
            attrs=_flowEventAttrs(outcome="start", job_id=str(job_id)),
        )
        # Returned as stored, not checked: the caller caches this per job and
        # lets OpNet reject an inject after teardown (design section 12).
        status, job_type, injector_link_ref, app_id = await self._async_loadJobInjectionRow(
            job_id, rpcName="GetJobInjectionMetadata"
        )
        return flow_server_pb2.GetJobInjectionMetadataResponse(
            job_id=str(job_id),
            job_type=job_type or "",
            cluster_id=str(self._cluster_id),
            producer_handle=injector_link_ref or "",
            status=status,
            app_id=app_id or "",
        )

    async def _async_injectMessage(
        self,
        request: flow_server_pb2.InjectMessageRequest,
    ) -> flow_server_pb2.InjectMessageResponse:
        job_id = self._parseUuid(request.job_id, "job_id")
        if not request.HasField("message"):
            raise GRPCError(Status.INVALID_ARGUMENT, "message must be provided.")
        if not request.message.payload_type.SerializeToString():
            raise GRPCError(Status.INVALID_ARGUMENT, "message.payload_type must be provided.")
        trace_id = (
            request.message.message_context.trace_id
            if request.message.HasField("message_context")
            and request.message.message_context.trace_id
            else "<none>"
        )
        structuredLogger.debug(
            "InjectMessage request",
            event="lumeflow.flow.inject_message.request",
            attrs=_flowEventAttrs(
                outcome="start",
                job_id=str(job_id),
                trace_id=trace_id,
                payload_type=request.message.payload_type.type_url or "<none>",
            ),
        )

        status, job_type, injector_link_ref, _app_id = await self._async_loadJobInjectionRow(
            job_id, rpcName="InjectMessage"
        )
        if status != "STARTED":
            raise GRPCError(
                Status.FAILED_PRECONDITION,
                f"InjectMessage is allowed only for STARTED jobs. Current status={status}.",
            )
        if job_type != _JOB_TYPE_ASYNCHRONOUS:
            raise GRPCError(
                Status.FAILED_PRECONDITION,
                "InjectMessage is allowed only for ASYNCHRONOUS jobs.",
            )
        producer_handle = (injector_link_ref or "").strip()
        if not producer_handle:
            raise GRPCError(
                Status.FAILED_PRECONDITION,
                "InjectMessage requires a persisted injector link ref.",
            )
        structuredLogger.debug(
            "InjectMessage resolved injector link",
            event="lumeflow.flow.inject_message.link_resolved",
            attrs=_flowEventAttrs(
                outcome="success",
                job_id=str(job_id),
                link_ref=producer_handle,
                job_status=status,
            ),
        )

        opnet_request = opnet_controller_pb2.OpNetInjectMessageIntoLinkRequest(
            cluster_id=str(self._cluster_id),
            usecase="OPERATORS",
            producer_handle=producer_handle,
            # One id per InjectMessage RPC; the dependency retry below resends
            # this same request. OpNet Manager answers an id the substrate
            # already stored OK, so a retry whose first attempt committed
            # succeeds without storing the message twice.
            message_id=str(uuid.uuid4()),
        )
        opnet_request.message.CopyFrom(request.message)
        structuredLogger.debug(
            "InjectMessage invoking opnet manager",
            event="lumeflow.flow.inject_message.dispatch",
            attrs=_flowEventAttrs(
                outcome="start",
                job_id=str(job_id),
                link_ref=producer_handle,
                trace_id=trace_id,
            ),
        )
        try:
            inject_response = await self._dependencyRetry.async_retryUntilReady(
                operationName="FlowServer InjectMessage InjectMessageIntoLink",
                invocation=lambda: self._opnet_manager_client.InjectMessageIntoLink(opnet_request),
            )
        except RetryDeadlineExceededError as exc:
            raise GRPCError(Status.UNAVAILABLE, "OpNet manager is not ready.") from exc

        if not inject_response.result.ok:
            structuredLogger.debug(
                "InjectMessage rejected by opnet manager",
                event="lumeflow.flow.inject_message.rejected",
                attrs=_flowEventAttrs(
                    outcome="failure",
                    job_id=str(job_id),
                    link_ref=producer_handle,
                    trace_id=trace_id,
                    exception=inject_response.result.message or "<none>",
                ),
            )
            raise GRPCError(
                Status.FAILED_PRECONDITION,
                inject_response.result.message or "InjectMessageIntoLink failed.",
            )
        structuredLogger.debug(
            "InjectMessage accepted by opnet manager",
            event="lumeflow.flow.inject_message.accepted",
            attrs=_flowEventAttrs(
                outcome="success",
                job_id=str(job_id),
                link_ref=producer_handle,
                trace_id=trace_id,
            ),
        )
        return flow_server_pb2.InjectMessageResponse(
            accepted=True,
            details=inject_response.result.message or "",
        )

    @staticmethod
    def _resolveDebugHoldSeconds(
        request: flow_server_pb2.StartJobRequest,
    ) -> int | None:
        """Resolve a StartJob request's debug hold. Boundary design 9.2.

        Returns None for no hold (no debug), 0 for an indefinite hold and N for
        N seconds after the job stops. The field set always means debug; unset,
        `enable_debug` is an older client asking for an indefinite hold.
        """
        if request.HasField("debug_hold_seconds"):
            if request.debug_hold_seconds < 0:
                raise GRPCError(
                    Status.INVALID_ARGUMENT,
                    f"debug_hold_seconds must be >= 0 (0 holds indefinitely), "
                    f"got {request.debug_hold_seconds}",
                )
            return int(request.debug_hold_seconds)
        if request.enable_debug:
            return 0
        return None

    async def _async_startJob(
        self,
        job_id: uuid.UUID,
        *,
        debugHoldSeconds: int | None = None,
    ) -> None:
        # Debug mode is the hold being set; the launch paths still take the
        # plain bool.
        enableDebug = debugHoldSeconds is not None
        starter_id = uuid.uuid4()
        claimed = await self._async_tryClaimStartJob(
            job_id=job_id,
            starterId=starter_id,
            debugHoldSeconds=debugHoldSeconds,
        )
        if not claimed:
            logger.warning(
                "StartJob claim precondition failed",
                extra=_flowLogAttrs(starter_id=starter_id),
            )
            raise GRPCError(Status.FAILED_PRECONDITION, self._buildStartJobPreconditionMessage())

        launchPlan = await self._async_loadStartJobLaunchPlan(job_id=job_id, starterId=starter_id)
        dag = launchPlan.dag
        operator_by_name = launchPlan.operatorsByName
        substrate = launchPlan.substrate
        sidecar_job_id = launchPlan.sidecarJobId
        startupPolicy = await self._async_resolveStartupPolicy(job_id)
        launchSemaphore = asyncio.Semaphore(startupPolicy.maxConcurrentLaunches)
        replacementSemaphore = asyncio.Semaphore(startupPolicy.maxConcurrentReplacements)
        executorDestroySemaphore = asyncio.Semaphore(startupPolicy.maxConcurrentExecutorDestroys)
        nodeDeleteSemaphore = asyncio.Semaphore(startupPolicy.maxConcurrentNodeDeletes)
        # Resolved once per StartJob: the sidecar image and resource settings
        # are cluster-level, so a missing setting must fail the job before any
        # instance is launched rather than partway through the fan-out.
        try:
            await self._async_getKubernetesLaunchSettings()
        except GRPCError as exc:
            logger.warning(
                "StartJob failed resolving kubernetes launch settings "
                f"starter_id={starter_id} status={exc.status} message={exc.message}",
                extra=_flowLogAttrs(starter_id=starter_id, status=exc.status),
            )
            # Only a missing setting fails the job. UNAVAILABLE means the config
            # service was unreachable, which says nothing about whether the
            # cluster is configured, so the job is left startable and the caller
            # can retry.
            if exc.status == Status.FAILED_PRECONDITION:
                await self._async_markJobFailed(job_id)
            raise

        # Before the fan-out, for the same reason the settings gate is: an
        # outage that is only discovered per operator is an outage that fails
        # the job. Raises `UNAVAILABLE` and leaves the job `CREATED`.
        try:
            await self._async_probeIdentityResolution(jobId=job_id, dag=dag)
        except Exception as exc:
            # Nothing has been launched, so this starter made no progress and
            # must not keep the job to itself: the claim is a lease held
            # against a starter that crashed, and waiting it out would make an
            # outage of a few seconds a job that cannot be started for minutes.
            # Given back explicitly so the very next StartJob can claim it.
            #
            # The guard is on `Exception` and not on `GRPCError`, because the
            # probe is a whole method and not one typed call. Anything it
            # raises -- a transport failure the client did not wrap, a
            # `DBAPIError` from a row it reads -- is exactly as much "this
            # starter made no progress" as an unreachable controller is, and
            # catching only the typed refusal left the claim held for the full
            # lease and reached the client as `UNKNOWN`. So the claim goes back
            # for any failure, and the failure is then re-raised typed, mapped
            # the way the sibling read below maps its own database errors.
            await self._async_releaseStartJobClaim(
                job_id=job_id, starterId=starter_id
            )
            if isinstance(exc, GRPCError):
                raise
            logger.warning(
                "StartJob failed in the identity resolution probe "
                f"starter_id={starter_id}",
                exc_info=True,
                extra=_flowLogAttrs(starter_id=starter_id),
            )
            raise GRPCError(
                Status.INTERNAL,
                "Database error while preparing StartJob."
                if isinstance(exc, DBAPIError)
                else "Internal error while preparing StartJob.",
            ) from exc

        # Substrate design §15.1: every node of the job exists (the launch
        # plan holds one for every operator), so the call links are registered
        # now, before any operator launches. A job without call edges skips it.
        await self._async_registerCallLinksBeforeLaunch(
            job_id=job_id,
            starterId=starter_id,
            dag=dag,
            controllerId=sidecar_job_id,
            enableDebug=enableDebug,
        )

        async def _async_launchMaterializedInstance(
            materializedInstance: _MaterializedLogicalInstance,
        ) -> _MaterializedLogicalInstance:
            async with launchSemaphore:
                operator = operator_by_name[materializedInstance.slotKey.operatorName]
                return await self._async_launchLogicalInstanceWithRetry(
                    jobId=job_id,
                    starterId=starter_id,
                    operator=operator,
                    dag=dag,
                    substrate=substrate,
                    sidecarJobId=sidecar_job_id,
                    enableDebug=enableDebug,
                    loggingAppId=launchPlan.loggingAppId,
                    startupPolicy=startupPolicy,
                    materializedInstance=materializedInstance,
                    replacementSemaphore=replacementSemaphore,
                    executorDestroySemaphore=executorDestroySemaphore,
                    nodeDeleteSemaphore=nodeDeleteSemaphore,
                )

        launchTasks = [
            asyncio.create_task(_async_launchMaterializedInstance(materializedInstance))
            for instances in launchPlan.instancesByName.values()
            for materializedInstance in instances
        ]
        try:
            pending = set(launchTasks)
            while pending:
                done, pending = await asyncio.wait(
                    pending,
                    return_when=asyncio.FIRST_EXCEPTION,
                )
                for task in done:
                    exc = task.exception()
                    if exc is None:
                        continue
                    for pendingTask in pending:
                        pendingTask.cancel()
                    await asyncio.gather(*pending, return_exceptions=True)
                    if isinstance(exc, _JobReleasedError):
                        # The job ended while it was starting: its references
                        # are gone and its teardown has already run. Failing it
                        # again here would rewrite a CANCELLED job as FAILED and
                        # tear down resources a second time, so the start is
                        # abandoned and the caller is told the precondition is
                        # no longer true.
                        logger.warning(
                            "StartJob abandoned because the job was released "
                            "starter_id=%s",
                            starter_id,
                            extra=_flowEventAttrs(
                                outcome="job_released",
                                starter_id=starter_id,
                            ),
                        )
                        raise GRPCError(Status.FAILED_PRECONDITION, str(exc)) from exc
                    reason = self._formatStartJobFailureReason(exc)
                    if isinstance(exc, SecurityControllerUnavailable):
                        # A startup failure, not a job failure. The Security
                        # Controller went away after the probe above let this
                        # StartJob through, and failing the job here would make
                        # a rolling restart of the Security Controller a job
                        # killer. So the job is left `CREATED`, keeps the
                        # admission it was granted, and the claim is given back
                        # so the next `StartJob` can take it immediately.
                        #
                        # The operators this attempt *did* launch are left
                        # running, deliberately. They are healthy: what failed
                        # is identity resolution for the operators still to
                        # come, which says nothing about the Pods already up.
                        # And leaving them is what makes the retry cheap and
                        # duplicate-free: their node and executor ids are on
                        # the instance rows, `_async_loadStartJobLaunchPlan`
                        # reuses placed instances rather than materializing new
                        # ones. The next attempt re-issues `Launch` for *every*
                        # slot, including the ones already up; the executor
                        # answers a `Launch` on a slot it already reconciled by
                        # adopting the existing object at `RECONCILE_OBSERVED`
                        # rather than creating a second one, so the re-issue
                        # costs a round trip and changes nothing.
                        #
                        # Tearing them down instead was tried and withdrawn: a
                        # failed or cancelled spin-down leaves a job that can
                        # never start, it creates nodes and executors outside
                        # the launch gate, and it charges every operator's
                        # launch-attempt budget on each outage.
                        logger.warning(
                            "StartJob aborted: the Security Controller became "
                            "unreachable during the launch fan-out; the "
                            "operators already launched are left in place and "
                            "the retry re-launches every slot, adopting them "
                            f"starter_id={starter_id}",
                            extra=_flowLogAttrs(starter_id=starter_id),
                        )
                        await self._async_releaseStartJobClaim(
                            job_id=job_id, starterId=starter_id
                        )
                        raise GRPCError(Status.UNAVAILABLE, reason) from exc
                    await self._async_handleStartJobFailure(
                        job_id=job_id,
                        starterId=starter_id,
                        reason=reason,
                        enableDebug=enableDebug,
                    )
                    if isinstance(exc, GRPCError):
                        raise exc
                    raise GRPCError(Status.UNAVAILABLE, reason) from exc
            await asyncio.gather(*launchTasks)
        finally:
            for task in launchTasks:
                if task.done():
                    continue
                task.cancel()
            await asyncio.gather(*launchTasks, return_exceptions=True)

        marked_started = await self._async_markJobStarted(job_id=job_id, starterId=starter_id)
        if not marked_started:
            logger.warning(
                "StartJob mark-started precondition failed",
                extra=_flowLogAttrs(starter_id=starter_id),
            )
            raise GRPCError(Status.FAILED_PRECONDITION, self._buildStartJobPreconditionMessage())

    async def _async_registerCallLinksBeforeLaunch(
        self,
        *,
        job_id: uuid.UUID,
        starterId: uuid.UUID,
        dag: dag_pb2.Dag,
        controllerId: uuid.UUID,
        enableDebug: bool,
    ) -> None:
        """Call the OpNet manager's RegisterCallLinks once, for a job with call edges.

        A transient failure leaves the job `CREATED` and gives the claim back,
        as the identity probe does: nothing has launched. Any other refusal
        means the job cannot run its calls, so it fails.
        """
        callLinks = [link for link in dag.links if link.link_type == dag_pb2.Link.CALL]
        if not callLinks:
            return
        # From the DAG, not from the nodes: a retried StartJob sends the same
        # request whichever nodes are alive.
        request = opnet_controller_pb2.OpNetRegisterCallLinksRequest(
            cluster_id=str(self._cluster_id),
            usecase="OPERATORS",
            controller_id=str(controllerId),
            call_links=[
                opnet_controller_pb2.OpNetCallLinkRegistration(
                    link_name=link.name,
                    callee_operator=link.ingress_operator,
                    service_port=link.ingress_port,
                    caller_operators=sorted({operatorName for operatorName, _ in _egressOperatorsAndPorts(link)}),
                )
                for link in callLinks
            ],
        )
        try:
            await self._dependencyRetry.async_retryUntilReady(
                operationName="FlowServer StartJob RegisterCallLinks",
                invocation=lambda: self._opnet_manager_client.RegisterCallLinks(request),
            )
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            transient = isinstance(exc, RetryDeadlineExceededError) or _isRetryableDependencyError(exc)
            logger.warning(
                f"StartJob RegisterCallLinks failed starter_id={starterId} transient={transient}",
                exc_info=True,
                extra=_flowLogAttrs(starter_id=starterId),
            )
            if transient:
                await self._async_releaseStartJobClaim(job_id=job_id, starterId=starterId)
                raise GRPCError(Status.UNAVAILABLE, "OpNet manager unavailable registering call links.") from exc
            detail = f"{exc.status.name}: {exc.message}" if isinstance(exc, GRPCError) else str(exc)
            reason = f"call link registration failed: {detail}"
            await self._async_handleStartJobFailure(
                job_id=job_id,
                starterId=starterId,
                reason=reason,
                enableDebug=enableDebug,
            )
            raise GRPCError(Status.FAILED_PRECONDITION, reason) from exc
        logger.info(
            "StartJob registered the job's call links",
            extra=_flowEventAttrs(outcome="call_links_registered", starter_id=starterId),
        )

    async def _async_launchSingleOperator(
        self,
        *,
        jobId: uuid.UUID,
        sidecarJobId: uuid.UUID,
        starterId: uuid.UUID,
        operatorName: str,
        nodeId: str,
        executorId: str,
        operator: dag_pb2.Operator,
        dag: dag_pb2.Dag,
        substrate: str,
        enableDebug: bool,
        startupPolicy: _StartupPolicy,
        loggingAppId: str = "",
        nodeBindToken: str = "",
    ) -> None:
        """Launch one operator, serialized against this job's release.

        `nodeBindToken` is the node's bind token when this process already holds
        it -- a node it created in this launch. Empty, the launch asks the OpNet
        manager for it (`_async_getNodeBindToken`), inside the gate and
        immediately before the workload is built.

        The gate is held across resolve -> build workload -> `Launch`, which is
        exactly the window `ResolveServiceAccount`'s answer has to stay true
        for: the Security Controller answers from a snapshot and cannot hold a
        lease without inventing a second lifecycle, so the caller of both calls
        keeps the order. It is shared with this job's other operator launches
        and exclusive only against its release, so a fan-out still runs
        `max_concurrent_launches` wide. A job already released is refused before
        anything is resolved -- that launch would ask about an admission that no
        longer exists, and on a slow release would create a Pod in a namespace
        being torn down.

        Without a Security Controller there is no gate at all: nothing is
        admitted, so nothing is ever released, and
        `_async_holdingJobRelease` -- the only code that pops an
        entry -- never runs. Creating one here would leave a live
        `_JobLaunchGate` per job in `_jobLaunchGates` for the lifetime of the
        process, with no release to serialize against.

        The single writer this serialization assumes is real because the Flow
        Server Deployment is `replicas: 1` with `strategy: Recreate`
        (`//lumecode/actgraph/cluster/components.py`); under the default
        rolling update two Flow Servers would overlap during a rollout and one
        process's gate would say nothing about the other's launches.
        """
        gate = (
            self._jobLaunchGate(jobId)
            if self._securityControllerClient is not None
            else None
        )
        if gate is not None and not await gate.async_beginLaunch():
            logger.info(
                "StartJob launch skipped because the job was released "
                "starter_id=%s operator_name=%s executor_id=%s",
                starterId,
                operatorName,
                executorId,
                extra=_flowEventAttrs(
                    outcome="job_released",
                    starter_id=starterId,
                    **{
                        lumesof_logging.LUMESOF_EXECUTOR_ID: executorId,
                        lumesof_logging.LUMESOF_NODE_ID: nodeId,
                        lumesof_logging.LUMESOF_OPERATOR_NAME: operatorName,
                    },
                ),
            )
            raise _JobReleasedError(
                f"job {jobId} was released before operator {operatorName} "
                f"could be launched"
            )
        try:
            await self._async_launchSingleOperatorGated(
                jobId=jobId,
                sidecarJobId=sidecarJobId,
                starterId=starterId,
                operatorName=operatorName,
                nodeId=nodeId,
                nodeBindToken=nodeBindToken,
                executorId=executorId,
                operator=operator,
                dag=dag,
                substrate=substrate,
                enableDebug=enableDebug,
                startupPolicy=startupPolicy,
                loggingAppId=loggingAppId,
            )
        finally:
            if gate is not None:
                gate.endLaunch()

    async def _async_getNodeBindToken(self, *, nodeId: str, operatorName: str) -> str:
        """The node's bind token from the OpNet manager (substrate design §16).

        For a node this process did not create in the current launch: a job
        started by a later `StartJob` than the `CreateFlowJob` that created its
        nodes, or one started again after a restart. The Flow DB holds no token,
        so the manager is the only source; the answer is used for the one
        Launch it was fetched for and dropped.

        Never logged, and never put in an error: a failure names the node.
        """
        request = opnet_controller_pb2.OpNetGetNodeBindTokenRequest(
            cluster_id=str(self._cluster_id),
            usecase="OPERATORS",
            node_id=nodeId,
        )
        try:
            response = await self._dependencyRetry.async_retryUntilReady(
                operationName="FlowServer StartJob GetNodeBindToken",
                invocation=lambda: self._opnet_manager_client.GetNodeBindToken(request),
            )
        except RetryDeadlineExceededError as exc:
            logger.warning(
                "StartJob node bind token retry deadline exceeded "
                f"operator_name={operatorName} node_id={nodeId}",
                extra=_flowLogAttrs(
                    **{
                        lumesof_logging.LUMESOF_NODE_ID: nodeId,
                        lumesof_logging.LUMESOF_OPERATOR_NAME: operatorName,
                    },
                ),
            )
            raise GRPCError(
                Status.UNAVAILABLE,
                f"OpNet manager is not ready to issue the bind token for operator {operatorName}.",
            ) from exc
        except GRPCError as exc:
            # Passed through with its status (NOT_FOUND, UNIMPLEMENTED, ...);
            # logged here only so the line names the node.
            logger.warning(
                "StartJob OpNet manager refused the node bind token "
                f"operator_name={operatorName} node_id={nodeId} status={exc.status.name}",
                extra=_flowLogAttrs(
                    **{
                        lumesof_logging.LUMESOF_NODE_ID: nodeId,
                        lumesof_logging.LUMESOF_OPERATOR_NAME: operatorName,
                    },
                ),
            )
            raise
        if not response.node_bind_token:
            logger.warning(
                "StartJob OpNet manager returned no node bind token "
                f"operator_name={operatorName} node_id={nodeId}",
                extra=_flowLogAttrs(
                    **{
                        lumesof_logging.LUMESOF_NODE_ID: nodeId,
                        lumesof_logging.LUMESOF_OPERATOR_NAME: operatorName,
                    },
                ),
            )
            raise GRPCError(
                Status.FAILED_PRECONDITION,
                f"OpNet manager returned no bind token for operator {operatorName}.",
            )
        return response.node_bind_token

    def _jobLaunchGate(self, jobId: uuid.UUID) -> _JobLaunchGate:
        """This job's launch/release gate, created on first use.

        A launch that arrives after its job's release gets a closed gate, which
        is what keeps the refusal true after the released job's own gate has
        been dropped. That gate is *not* stored. `_async_holdingJobRelease`'s
        `finally` is the only code that pops the map, and for a job already in
        `_releasedJobIds` it has already run: storing here would add an entry
        that nothing can ever remove, so a Flow Server whose jobs raced release
        against launch would leak one gate per such job for the life of the
        process. The gate is closed and immutable, so a caller that gets its own
        copy behaves identically to one that shares it.
        """
        gate = self._jobLaunchGates.get(jobId)
        if gate is not None:
            return gate
        if jobId in self._releasedJobIds:
            return _JobLaunchGate(released=True)
        gate = _JobLaunchGate(released=False)
        self._jobLaunchGates[jobId] = gate
        return gate

    async def _async_launchSingleOperatorGated(
        self,
        *,
        jobId: uuid.UUID,
        sidecarJobId: uuid.UUID,
        starterId: uuid.UUID,
        operatorName: str,
        nodeId: str,
        executorId: str,
        operator: dag_pb2.Operator,
        dag: dag_pb2.Dag,
        substrate: str,
        enableDebug: bool,
        startupPolicy: _StartupPolicy,
        loggingAppId: str = "",
        nodeBindToken: str = "",
    ) -> None:
        launchStartedAt = time.monotonic()
        request = await self._async_buildKubernetesLaunchRequest(
            jobId=jobId,
            sidecarJobId=sidecarJobId,
            executorId=executorId,
            nodeId=nodeId,
            nodeBindToken=(
                nodeBindToken
                or await self._async_getNodeBindToken(
                    nodeId=nodeId,
                    operatorName=operatorName,
                )
            ),
            operator=operator,
            dag=dag,
            substrate=substrate,
            loggingAppId=loggingAppId,
        )
        logger.info(
            "StartJob launch RPC begin (kubernetes workload) starter_id=%s "
            "operator_name=%s executor_id=%s node_id=%s operator_image=%s "
            "sidecar_image=%s runtime_class=%s opnet_targets=%s",
            starterId,
            operatorName,
            executorId,
            nodeId,
            request.workload.operator_container.image,
            request.workload.sidecar_container.image,
            request.workload.kubernetes_placement.runtime_class or "<none>",
            kubernetes_launch.summarizeSidecarTargets(request.workload),
            extra=_flowLogAttrs(
                starter_id=starterId,
                **{
                    lumesof_logging.LUMESOF_EXECUTOR_ID: executorId,
                    lumesof_logging.LUMESOF_NODE_ID: nodeId,
                    lumesof_logging.LUMESOF_OPERATOR_NAME: operatorName,
                },
            ),
        )

        async def _async_invokeLaunch():
            try:
                return await self._executor_control_client.Launch(request)
            except GRPCError as exc:
                if exc.status in _RETRYABLE_DEPENDENCY_GRPC_STATUSES:
                    # A lost response: the Kubernetes API call behind this Launch
                    # may or may not have landed. Retrying is safe on this
                    # backend because names are deterministic, so the second
                    # attempt addresses the same Deployment rather than creating
                    # a second one -- but it has to be visible, because a launch
                    # that succeeded on attempt two looks identical to one that
                    # succeeded on attempt one.
                    self._kubernetesLaunchMetrics.recordLostResponse()
                    logger.warning(
                        "StartJob kubernetes launch response was lost, retrying the "
                        "same deterministic name starter_id=%s operator_name=%s "
                        "executor_id=%s status=%s reason_code=%s:%s",
                        starterId,
                        operatorName,
                        executorId,
                        exc.status,
                        kubernetes_launch.STATUS_SOURCE,
                        kubernetes_launch.REASON_LOST_RESPONSE,
                        extra=_flowLogAttrs(
                            starter_id=starterId,
                            **{
                                lumesof_logging.LUMESOF_EXECUTOR_ID: executorId,
                                lumesof_logging.LUMESOF_NODE_ID: nodeId,
                                lumesof_logging.LUMESOF_OPERATOR_NAME: operatorName,
                            },
                            status=exc.status,
                        ),
                    )
                raise

        try:
            response = await self._dependencyRetry.async_retryUntilReady(
                operationName="FlowServer StartJob Launch",
                invocation=_async_invokeLaunch,
            )
        except RetryDeadlineExceededError as exc:
            logger.warning(
                "StartJob launch retry deadline exceeded starter_id=%s operator_name=%s executor_id=%s "
                "node_id=%s error=%s",
                starterId,
                operatorName,
                executorId,
                nodeId,
                str(exc),
                exc_info=True,
                extra=_flowLogAttrs(
                    starter_id=starterId,
                    **{
                        lumesof_logging.LUMESOF_EXECUTOR_ID: executorId,
                        lumesof_logging.LUMESOF_NODE_ID: nodeId,
                        lumesof_logging.LUMESOF_OPERATOR_NAME: operatorName,
                    },
                ),
            )
            raise GRPCError(
                Status.UNAVAILABLE,
                f"Executor control service is not ready for operator {operatorName}.",
            ) from exc
        except GRPCError as exc:
            logger.warning(
                "StartJob launch RPC returned gRPC error starter_id=%s operator_name=%s executor_id=%s "
                "node_id=%s status=%s message=%s details=%s",
                starterId,
                operatorName,
                executorId,
                nodeId,
                exc.status,
                exc.message or "<none>",
                exc.details if exc.details is not None else "<none>",
                exc_info=True,
                extra=_flowLogAttrs(
                    starter_id=starterId,
                    **{
                        lumesof_logging.LUMESOF_EXECUTOR_ID: executorId,
                        lumesof_logging.LUMESOF_NODE_ID: nodeId,
                        lumesof_logging.LUMESOF_OPERATOR_NAME: operatorName,
                    },
                    status=exc.status,
                ),
            )
            raise
        except Exception as exc:
            logger.warning(
                f"StartJob launch RPC failed "
                f"starter_id={starterId} operator_name={operatorName}",
                exc_info=True,
                extra=_flowLogAttrs(
                    starter_id=starterId,
                    **{
                        lumesof_logging.LUMESOF_EXECUTOR_ID: executorId,
                        lumesof_logging.LUMESOF_NODE_ID: nodeId,
                        lumesof_logging.LUMESOF_OPERATOR_NAME: operatorName,
                    },
                ),
            )
            raise GRPCError(Status.UNAVAILABLE, f"Failed launching operator {operatorName}.") from exc
        if response.status not in (
            executor_control_service_pb2.LAUNCH_STATUS_PENDING,
            executor_control_service_pb2.LAUNCH_STATUS_RUNNING,
        ):
            logger.warning(
                f"StartJob launch returned non-running status "
                f"starter_id={starterId} operator_name={operatorName} status={response.status}",
                extra=_flowLogAttrs(
                    starter_id=starterId,
                    **{
                        lumesof_logging.LUMESOF_EXECUTOR_ID: executorId,
                        lumesof_logging.LUMESOF_NODE_ID: nodeId,
                        lumesof_logging.LUMESOF_OPERATOR_NAME: operatorName,
                    },
                    status=response.status,
                ),
            )
            # A failed launch is terminal by design: the executor never
            # patches, never deletes and recreates, and never adopts a divergent
            # object, so a canonical-spec conflict or a refusal to recreate a
            # deleted Deployment will not become successful on retry.
            # FAILED_PRECONDITION rather than INTERNAL because INTERNAL is
            # classified as retryable and would burn every remaining launch
            # attempt on a decision already made.
            self._kubernetesLaunchMetrics.recordSpecConflict()
            logger.error(
                "StartJob kubernetes launch refused terminally starter_id=%s "
                "operator_name=%s executor_id=%s reason_code=%s:%s",
                starterId,
                operatorName,
                executorId,
                kubernetes_launch.STATUS_SOURCE,
                kubernetes_launch.REASON_SPEC_CONFLICT,
                extra=_flowLogAttrs(
                    starter_id=starterId,
                    **{
                        lumesof_logging.LUMESOF_EXECUTOR_ID: executorId,
                        lumesof_logging.LUMESOF_NODE_ID: nodeId,
                        lumesof_logging.LUMESOF_OPERATOR_NAME: operatorName,
                    },
                ),
            )
            raise GRPCError(
                Status.FAILED_PRECONDITION,
                f"{kubernetes_launch.STATUS_SOURCE}:"
                f"{kubernetes_launch.REASON_SPEC_CONFLICT} "
                f"Kubernetes workload launch was refused for operator {operatorName}.",
            )
        self._kubernetesLaunchMetrics.recordLaunch(
            latencySeconds=time.monotonic() - launchStartedAt,
        )
        logger.info(
            "StartJob kubernetes launch accepted starter_id=%s operator_name=%s "
            "executor_id=%s status=%s creation_latency_s=%.3f",
            starterId,
            operatorName,
            executorId,
            executor_control_service_pb2.LaunchStatus.Name(response.status),
            self._kubernetesLaunchMetrics.launchLatencyLastSeconds,
            extra=_flowLogAttrs(
                starter_id=starterId,
                **{
                    lumesof_logging.LUMESOF_EXECUTOR_ID: executorId,
                    lumesof_logging.LUMESOF_NODE_ID: nodeId,
                    lumesof_logging.LUMESOF_OPERATOR_NAME: operatorName,
                },
            ),
        )

    def _buildOperatorNodeInfoByNode(
        self,
        *,
        instancesByName: dict[str, list[_MaterializedLogicalInstance]],
    ) -> dict[str, _OperatorNodeIdentity]:
        nodeInfoByNode: dict[str, _OperatorNodeIdentity] = {}
        for operatorName, instances in instancesByName.items():
            for instance in instances:
                if instance.executorId is None:
                    continue
                nodeInfoByNode[str(instance.nodeId)] = _OperatorNodeIdentity(
                    operatorName=operatorName,
                    slotIndex=instance.slotKey.slotIndex,
                    attempt=instance.attempt,
                    nodeId=str(instance.nodeId),
                    executorId=str(instance.executorId),
                )
        return nodeInfoByNode

    async def _async_getNodeStatuses(
        self,
        *,
        nodeIds: list[str],
    ) -> dict[str, opnet_controller_pb2.OpNetNodeStatus]:
        request = opnet_controller_pb2.OpNetGetNodeStatusesRequest(
            node_ids=nodeIds,
        )
        try:
            response = await self._dependencyRetry.async_retryUntilReady(
                operationName="FlowServer GetNodeStatuses",
                invocation=lambda request=request: self._opnet_manager_client.GetNodeStatuses(request),
            )
        except RetryDeadlineExceededError as exc:
            raise GRPCError(Status.UNAVAILABLE, "OpNet manager is not ready.") from exc
        except GRPCError:
            raise
        except Exception as exc:
            logger.warning(
                "FlowServer failed querying operator status",
                exc_info=True,
            )
            raise GRPCError(Status.UNAVAILABLE, "Failed querying OpNet node status.") from exc
        return {entry.node_id: entry for entry in response.entries if entry.node_id}

    async def _async_getExecutorRuntimeStatus(
        self,
        *,
        executorId: str,
    ) -> executor_control_service_pb2.GetStatusResponse | None:
        getStatus = getattr(self._executor_control_client, "GetStatus", None)
        if not callable(getStatus):
            return None
        try:
            return await getStatus(
                executor_control_service_pb2.GetStatusRequest(executor_id=executorId)
            )
        except Exception:
            return None

    def _buildOperatorFailureSummary(
        self,
        *,
        nodeInfo: _OperatorNodeIdentity,
        source: str,
        statusName: str = "",
        detailMessage: str = "",
    ) -> str:
        parts = [
            f"operator={nodeInfo.operatorName}",
            f"slot_index={nodeInfo.slotIndex}",
            f"attempt={nodeInfo.attempt}",
            f"node_id={nodeInfo.nodeId}",
            f"executor_id={nodeInfo.executorId}",
            f"source={source}",
        ]
        if statusName:
            parts.append(f"status={statusName}")
        normalizedDetail = (detailMessage or "").strip()
        if normalizedDetail:
            parts.append(f"detail={normalizedDetail}")
        return ", ".join(parts)

    async def _async_evaluateOperatorNode(
        self,
        *,
        nodeInfo: _OperatorNodeIdentity,
        entry: opnet_controller_pb2.OpNetNodeStatus | None,
        heartbeatRecencySeconds: float,
        prefetchedExecutorStatus: (
            executor_control_service_pb2.GetStatusResponse | None
        ) = None,
    ) -> _OperatorNodeEvaluation:
        failedRuntimeStatuses = {
            executor_control_service_pb2.RUNTIME_STATUS_EXITED,
            executor_control_service_pb2.RUNTIME_STATUS_FAILED,
            executor_control_service_pb2.RUNTIME_STATUS_TERMINATED,
        }
        if entry is None or not entry.has_heartbeat:
            # A caller that already read the status for its own classification
            # passes it in rather than making this poll read it a second time.
            executorStatus = prefetchedExecutorStatus
            if executorStatus is None:
                executorStatus = await self._async_getExecutorRuntimeStatus(
                    executorId=nodeInfo.executorId
                )
            if executorStatus is not None and executorStatus.status in failedRuntimeStatuses:
                return _OperatorNodeEvaluation(
                    nodeInfo=nodeInfo,
                    classification=_NODE_EVALUATION_TERMINAL_FAILURE,
                    source="executor_fallback",
                    statusName=executor_control_service_pb2.RuntimeStatus.Name(
                        executorStatus.status
                    ),
                    summary=self._buildOperatorFailureSummary(
                        nodeInfo=nodeInfo,
                        source="executor_fallback",
                        statusName=executor_control_service_pb2.RuntimeStatus.Name(
                            executorStatus.status
                        ),
                        detailMessage=executorStatus.message or "",
                    ),
                )
            return _OperatorNodeEvaluation(
                nodeInfo=nodeInfo,
                classification=_NODE_EVALUATION_PENDING,
                source="no_heartbeat",
            )

        if (
            entry.status_source
            == opnet_controller_pb2.OPNET_NODE_STATUS_SOURCE_HEARTBEAT_PARSE_FAILURE
        ):
            return _OperatorNodeEvaluation(
                nodeInfo=nodeInfo,
                classification=_NODE_EVALUATION_INVALID_STATUS,
                source="heartbeat_parse_failure",
                summary=self._buildOperatorFailureSummary(
                    nodeInfo=nodeInfo,
                    source="heartbeat_parse_failure",
                    detailMessage=entry.detail_message or entry.message or "",
                ),
            )

        if heartbeatRecencySeconds > 0:
            heartbeatRecencyMillis = int(heartbeatRecencySeconds * 1000)
            if entry.heartbeat_age_ms > heartbeatRecencyMillis:
                staleDetail = (
                    f"heartbeat_age_ms={entry.heartbeat_age_ms} exceeds "
                    f"max_age_ms={heartbeatRecencyMillis}"
                )
                if entry.detail_message:
                    staleDetail = f"{staleDetail}; {entry.detail_message}"
                return _OperatorNodeEvaluation(
                    nodeInfo=nodeInfo,
                    classification=_NODE_EVALUATION_TERMINAL_FAILURE,
                    source="heartbeat_stale",
                    statusName=opnet_types_pb2.OperatorStatus.Name(entry.status),
                    summary=self._buildOperatorFailureSummary(
                        nodeInfo=nodeInfo,
                        source="heartbeat_stale",
                        statusName=opnet_types_pb2.OperatorStatus.Name(entry.status),
                        detailMessage=staleDetail,
                    ),
                )

        if entry.status == opnet_types_pb2.RUNNING:
            return _OperatorNodeEvaluation(
                nodeInfo=nodeInfo,
                classification=_NODE_EVALUATION_READY,
                source="sidecar_status",
                statusName=opnet_types_pb2.OperatorStatus.Name(entry.status),
            )

        if entry.status in (
            opnet_types_pb2.DOWNLOAD_FAILED,
            opnet_types_pb2.LAUNCH_FAILED,
            opnet_types_pb2.PROCESS_EXITED,
            opnet_types_pb2.PROCESS_CRASHED,
            opnet_types_pb2.NOT_RESPONSIVE,
        ):
            return _OperatorNodeEvaluation(
                nodeInfo=nodeInfo,
                classification=_NODE_EVALUATION_TERMINAL_FAILURE,
                source="sidecar_status",
                statusName=opnet_types_pb2.OperatorStatus.Name(entry.status),
                summary=self._buildOperatorFailureSummary(
                    nodeInfo=nodeInfo,
                    source="sidecar_status",
                    statusName=opnet_types_pb2.OperatorStatus.Name(entry.status),
                    detailMessage=entry.detail_message or entry.message or "",
                ),
            )

        if entry.status == opnet_types_pb2.NOT_STARTED:
            return _OperatorNodeEvaluation(
                nodeInfo=nodeInfo,
                classification=_NODE_EVALUATION_PENDING,
                source="sidecar_status",
                statusName=opnet_types_pb2.OperatorStatus.Name(entry.status),
            )

        return _OperatorNodeEvaluation(
            nodeInfo=nodeInfo,
            classification=_NODE_EVALUATION_INVALID_STATUS,
            source="sidecar_status_invalid",
            statusName=opnet_types_pb2.OperatorStatus.Name(entry.status),
            summary=self._buildOperatorFailureSummary(
                nodeInfo=nodeInfo,
                source="sidecar_status_invalid",
                statusName=opnet_types_pb2.OperatorStatus.Name(entry.status),
                detailMessage=entry.detail_message
                or entry.message
                or "unsupported operator status for readiness evaluation",
            ),
        )

    def _evaluateKubernetesWorkload(
        self,
        *,
        nodeInfo: _OperatorNodeIdentity,
        pollBound: kubernetes_launch.KubernetesPollBound,
        executorStatus: executor_control_service_pb2.GetStatusResponse | None,
        imagePullOnly: bool = False,
    ) -> _OperatorNodeEvaluation | None:
        """Classify a workload's status for an operator that is not yet ready.

        Returns ``None`` when there is nothing backend-specific to say -- no
        status, or a status with no workload detail, which is what the VM backend
        always returns. A ``None`` leaves the generic evaluation untouched.

        The retry decision differs per cause and that is the whole reason this
        exists: pending on scheduling keeps waiting, pending on an image pull
        fails after a bound, a restart loop is reported rather than retried, and
        a terminal container failure is not retried at all. Encoding that as a
        bare runtime status is not possible, which is why the status detail
        exists.

        `imagePullOnly` restricts this to the image-pull arm, and the caller sets
        it exactly when the operator's OpNet heartbeat is already present. The
        image-pull arm describes a container that has not started and cannot
        start, so it is meaningful with or without a heartbeat; the restart-loop
        and terminal arms describe history that a live heartbeat supersedes, and
        acting on them here would fail launches that succeed today. In this mode
        the restart-count metric is deliberately not recorded either, so a
        heartbeat-present poll observes exactly what it did before this
        parameter existed unless the workload names an image-pull failure.
        """
        if executorStatus is None:
            return None
        if not executorStatus.HasField("workload_detail"):
            return None
        detail = executorStatus.workload_detail
        if imagePullOnly:
            decision = kubernetes_launch.classifyImagePullFailure(
                executorStatus,
                pollBound=pollBound,
            )
            if decision is None:
                return None
        else:
            self._kubernetesLaunchMetrics.recordRestartCounts(
                operatorRestarts=detail.operator_restart_count,
                sidecarRestarts=detail.sidecar_restart_count,
            )
            decision = kubernetes_launch.classifyKubernetesWorkloadStatus(
                executorStatus,
                pollBound=pollBound,
            )
        self._kubernetesLaunchMetrics.recordDecision(decision)
        summary = self._buildOperatorFailureSummary(
            nodeInfo=nodeInfo,
            source=kubernetes_launch.STATUS_SOURCE,
            statusName=decision.reasonName,
            detailMessage=decision.detail,
        )
        logLevel = (
            logging.WARNING
            if decision.action == kubernetes_launch.ACTION_FAIL
            else logging.INFO
        )
        logger.log(
            logLevel,
            "Kubernetes workload evaluation action=%s reason=%s operator=%s "
            "executor_id=%s operator_restarts=%s sidecar_restarts=%s detail=%s",
            decision.action,
            decision.reasonName or "<none>",
            nodeInfo.operatorName,
            nodeInfo.executorId,
            detail.operator_restart_count,
            detail.sidecar_restart_count,
            decision.detail or "<none>",
            extra=_flowLogAttrs(
                operator_name=nodeInfo.operatorName,
                node_id=nodeInfo.nodeId,
                executor_id=nodeInfo.executorId,
                source=kubernetes_launch.STATUS_SOURCE,
                status=decision.reasonName or "",
            ),
        )
        if decision.action == kubernetes_launch.ACTION_FAIL:
            return _OperatorNodeEvaluation(
                nodeInfo=nodeInfo,
                classification=_NODE_EVALUATION_TERMINAL_FAILURE,
                source=kubernetes_launch.STATUS_SOURCE,
                statusName=decision.reasonName,
                summary=summary,
            )
        return _OperatorNodeEvaluation(
            nodeInfo=nodeInfo,
            classification=_NODE_EVALUATION_PENDING,
            source=kubernetes_launch.STATUS_SOURCE,
            statusName=decision.reasonName,
        )

    async def _async_collectOperatorNodeEvaluations(
        self,
        *,
        nodeInfoByNode: dict[str, _OperatorNodeIdentity],
        entriesByNode: dict[str, opnet_controller_pb2.OpNetNodeStatus],
        heartbeatRecencySeconds: float,
    ) -> list[_OperatorNodeEvaluation]:
        evaluations: list[_OperatorNodeEvaluation] = []
        for nodeId in sorted(nodeInfoByNode):
            evaluation = await self._async_evaluateOperatorNode(
                nodeInfo=nodeInfoByNode[nodeId],
                entry=entriesByNode.get(nodeId),
                heartbeatRecencySeconds=heartbeatRecencySeconds,
            )
            logger.info(
                "Operator node evaluation classification=%s operator=%s node_id=%s executor_id=%s source=%s status=%s",
                evaluation.classification,
                evaluation.nodeInfo.operatorName,
                evaluation.nodeInfo.nodeId,
                evaluation.nodeInfo.executorId,
                evaluation.source,
                evaluation.statusName or "",
                extra=_flowLogAttrs(
                    operator_name=evaluation.nodeInfo.operatorName,
                    node_id=evaluation.nodeInfo.nodeId,
                    executor_id=evaluation.nodeInfo.executorId,
                    classification=evaluation.classification,
                    source=evaluation.source,
                    status=evaluation.statusName or "",
                ),
            )
            evaluations.append(evaluation)
        return evaluations

    async def _async_waitForOperatorReadiness(
        self,
        *,
        job_id: uuid.UUID,
        starterId: uuid.UUID,
        nodeIds: list[str],
        nodeInfoByNode: dict[str, _OperatorNodeIdentity],
    ) -> None:
        if not nodeIds:
            return
        timeout_seconds = await self._async_getStartJobOperatorReadyTimeoutSeconds()
        poll_interval = await self._async_getStartJobOperatorReadyPollIntervalSeconds()
        heartbeat_recency_seconds = await self._async_getStartJobOperatorReadyHeartbeatRecencySeconds()
        deadline = time.monotonic() + timeout_seconds
        logger.info(
            "StartJob waiting for operator readiness node_count=%s timeout_s=%s",
            len(nodeIds),
            timeout_seconds,
            extra=_flowLogAttrs(node_count=len(nodeIds), timeout_s=timeout_seconds),
        )

        while True:
            now = time.monotonic()
            if now >= deadline:
                raise GRPCError(
                    Status.DEADLINE_EXCEEDED,
                    "StartJob timed out waiting for operators to become RUNNING.",
                )

            entriesByNode = await self._async_getNodeStatuses(nodeIds=nodeIds)
            evaluations = await self._async_collectOperatorNodeEvaluations(
                nodeInfoByNode=nodeInfoByNode,
                entriesByNode=entriesByNode,
                heartbeatRecencySeconds=heartbeat_recency_seconds,
            )

            failedEvaluations = [
                evaluation
                for evaluation in evaluations
                if evaluation.classification
                in (_NODE_EVALUATION_TERMINAL_FAILURE, _NODE_EVALUATION_INVALID_STATUS)
            ]
            running_count = sum(
                1
                for evaluation in evaluations
                if evaluation.classification == _NODE_EVALUATION_READY
            )
            pending_count = sum(
                1
                for evaluation in evaluations
                if evaluation.classification == _NODE_EVALUATION_PENDING
            )

            if failedEvaluations:
                failure_descriptions = "; ".join(
                    evaluation.summary for evaluation in failedEvaluations
                )
                raise GRPCError(
                    Status.FAILED_PRECONDITION,
                    f"StartJob detected operator failure: {failure_descriptions}.",
                )

            if running_count == len(nodeIds):
                logger.info(
                    "StartJob operators ready node_count=%s",
                    running_count,
                    extra=_flowLogAttrs(node_count=running_count),
                )
                return

            logger.debug(
                "StartJob waiting for operators running=%s pending=%s",
                running_count,
                pending_count,
                extra=_flowLogAttrs(running=running_count, pending=pending_count),
            )

            refreshed = await self._async_refreshStartJobLease(
                job_id=job_id,
                starterId=starterId,
            )
            if not refreshed:
                logger.warning(
                    "StartJob lease refresh precondition failed while waiting",
                    extra=_flowLogAttrs(starter_id=starterId),
                )
                raise GRPCError(Status.FAILED_PRECONDITION, self._buildStartJobPreconditionMessage())

            remaining = deadline - time.monotonic()
            if remaining <= 0:
                continue
            await asyncio.sleep(min(poll_interval, remaining))

    def _buildLogicalInstanceFailureSummary(
        self,
        *,
        materializedInstance: _MaterializedLogicalInstance,
        reasonCode: str,
        detailMessage: str,
    ) -> str:
        detailParts = [
            f"operator={materializedInstance.slotKey.operatorName}",
            f"slot_index={materializedInstance.slotKey.slotIndex}",
            f"attempt={materializedInstance.attempt}",
            f"node_id={materializedInstance.nodeId}",
            f"executor_id={materializedInstance.executorId or '<missing>'}",
            f"reason_code={reasonCode}",
        ]
        normalizedDetail = (detailMessage or "").strip()
        if normalizedDetail:
            detailParts.append(f"detail={normalizedDetail}")
        return ", ".join(detailParts)

    def _classifyStartupFailure(self, exc: BaseException) -> _StartupFailureDecision:
        if isinstance(exc, _StartupReadinessFailure):
            source = exc.evaluation.source or "startup_readiness"
            statusName = exc.evaluation.statusName or "UNKNOWN"
            reasonCode = f"{source}:{statusName}"
            retryableStatuses = {
                "LAUNCH_FAILED",
                "PROCESS_EXITED",
                "PROCESS_CRASHED",
                "NOT_RESPONSIVE",
                "RUNTIME_STATUS_EXITED",
                "RUNTIME_STATUS_FAILED",
                "RUNTIME_STATUS_TERMINATED",
                "NOT_STARTED",
            }
            retryableSources = {
                "heartbeat_stale",
                "executor_fallback",
            }
            retryable = statusName in retryableStatuses or source in retryableSources
            if statusName == "DOWNLOAD_FAILED":
                retryable = False
            if source == kubernetes_launch.STATUS_SOURCE:
                # The Kubernetes backend decides retryability by cause, not by
                # source. `executor_fallback` is a retryable *source* because a
                # VM executor that exited can be replaced; a Kubernetes spec
                # conflict, an unpullable image, a restart loop, and a terminal
                # container exit are all decisions that a replacement would only
                # reach again, so they must not inherit that.
                if statusName in kubernetes_launch.NON_RETRYABLE_REASONS:
                    retryable = False
            return _StartupFailureDecision(
                retryable=retryable,
                reasonCode=reasonCode,
                detailMessage=exc.evaluation.summary,
            )

        if isinstance(exc, GRPCError):
            reasonCode = f"grpc:{exc.status.name}"
            retryable = exc.status in (
                Status.UNAVAILABLE,
                Status.DEADLINE_EXCEEDED,
                Status.INTERNAL,
            )
            return _StartupFailureDecision(
                retryable=retryable,
                reasonCode=reasonCode,
                detailMessage=exc.message or str(exc),
            )

        return _StartupFailureDecision(
            retryable=False,
            reasonCode=exc.__class__.__name__,
            detailMessage=str(exc),
        )

    async def _async_waitForLogicalInstanceReadiness(
        self,
        *,
        jobId: uuid.UUID,
        starterId: uuid.UUID,
        materializedInstance: _MaterializedLogicalInstance,
        startupPolicy: _StartupPolicy,
    ) -> None:
        poll_interval = await self._async_getStartJobOperatorReadyPollIntervalSeconds()
        heartbeatRecencySeconds = await self._async_getStartJobOperatorReadyHeartbeatRecencySeconds()
        deadline = time.monotonic() + float(startupPolicy.readinessTimeoutSeconds)
        nodeId = str(materializedInstance.nodeId)
        nodeInfo = _OperatorNodeIdentity(
            operatorName=materializedInstance.slotKey.operatorName,
            slotIndex=materializedInstance.slotKey.slotIndex,
            attempt=materializedInstance.attempt,
            nodeId=nodeId,
            executorId=str(materializedInstance.executorId or ""),
        )
        # The image-pull bound is counted here rather than read off the response:
        # the status detail carries no phase-entry timestamp by decision, and the
        # polling caller already knows when it first saw a phase and reason.
        # One counter per readiness wait, so a replacement instance starts fresh.
        pollBound = kubernetes_launch.KubernetesPollBound()
        waitStartedAt = time.monotonic()
        schedulingLatencyRecorded = False

        while True:
            if time.monotonic() >= deadline:
                raise GRPCError(
                    Status.DEADLINE_EXCEEDED,
                    self._buildLogicalInstanceFailureSummary(
                        materializedInstance=materializedInstance,
                        reasonCode="readiness_timeout",
                        detailMessage="timed out waiting for operator readiness",
                    ),
                )

            entriesByNode = await self._async_getNodeStatuses(nodeIds=[nodeId])
            entry = entriesByNode.get(nodeId)
            # Whether the operator's OpNet heartbeat has been seen at all. It
            # selects *how much* of the workload classification applies, not
            # whether any of it does -- see the two branches below.
            heartbeatPresent = entry is not None and entry.has_heartbeat
            # Read on every not-yet-ready poll, including once a heartbeat
            # exists, because the image-pull arm below needs it there.
            #
            # An earlier form of this also gated the *read* on the absence of a
            # heartbeat, which is what made an unpullable image invisible on the
            # local backend: there the sidecar is a separate subprocess started
            # before the image is pulled, so it registers and heartbeats
            # (`NOT_STARTED`) during its brief life, and by the time the pull
            # fails a heartbeat already exists. The status was never read,
            # `ErrImagePull` was never counted, and the job waited out the entire
            # readiness deadline with nothing in any log naming the cause.
            #
            # Read once and shared with the generic evaluation below, so a poll
            # still makes one status call and both readers classify the same
            # snapshot. `_async_evaluateOperatorNode` ignores it while a
            # heartbeat is present, so passing it always changes nothing there.
            prefetchedExecutorStatus = await self._async_getExecutorRuntimeStatus(
                executorId=nodeInfo.executorId
            )
            evaluation = await self._async_evaluateOperatorNode(
                nodeInfo=nodeInfo,
                entry=entry,
                heartbeatRecencySeconds=heartbeatRecencySeconds,
                prefetchedExecutorStatus=prefetchedExecutorStatus,
            )
            if evaluation.classification == _NODE_EVALUATION_READY:
                return
            # Reached only when the operator is not ready, because readiness
            # returns above. Workload state decides whether to keep waiting --
            # never whether the operator is live. The OpNet heartbeat stays the
            # sole readiness authority (a probe-passing Pod is a Kubernetes-level
            # signal, not Flow readiness), so this branch can turn a wait into a
            # failure but can never turn one into a success.
            #
            # `imagePullOnly` once a heartbeat exists, and that narrowing is
            # deliberate. An unpullable image is a statement about a container
            # that has not started and cannot start, so it stays true whatever
            # the operator's transport is doing -- which is exactly the local
            # backend's case. The restart-loop and terminal-workload arms are
            # not like that: a workload that restarted and recovered is
            # described by the heartbeat it is now sending, not by its history,
            # and letting those arms fire with a heartbeat present would fail a
            # launch that has always succeeded -- an operator past the restart
            # threshold that is up and still initialising. With no heartbeat this
            # is the full classification.
            kubernetesEvaluation = self._evaluateKubernetesWorkload(
                nodeInfo=nodeInfo,
                pollBound=pollBound,
                executorStatus=prefetchedExecutorStatus,
                imagePullOnly=heartbeatPresent,
            )
            if kubernetesEvaluation is not None:
                if kubernetesEvaluation.classification == _NODE_EVALUATION_TERMINAL_FAILURE:
                    raise _StartupReadinessFailure(kubernetesEvaluation)
                if (
                    not heartbeatPresent
                    and not schedulingLatencyRecorded
                    and kubernetesEvaluation.statusName
                    != kubernetes_launch.REASON_SCHEDULING_PENDING
                ):
                    schedulingLatencyRecorded = True
                    self._kubernetesLaunchMetrics.recordSchedulingLatency(
                        latencySeconds=time.monotonic() - waitStartedAt,
                    )
            if evaluation.classification in (
                _NODE_EVALUATION_TERMINAL_FAILURE,
                _NODE_EVALUATION_INVALID_STATUS,
            ):
                raise _StartupReadinessFailure(evaluation)

            refreshed = await self._async_refreshStartJobLease(
                job_id=jobId,
                starterId=starterId,
            )
            if not refreshed:
                raise GRPCError(Status.FAILED_PRECONDITION, self._buildStartJobPreconditionMessage())

            remaining = deadline - time.monotonic()
            if remaining <= 0:
                continue
            await asyncio.sleep(min(poll_interval, remaining))

    async def _async_launchLogicalInstanceWithRetry(
        self,
        *,
        jobId: uuid.UUID,
        starterId: uuid.UUID,
        operator: dag_pb2.Operator,
        dag: dag_pb2.Dag,
        substrate: str,
        sidecarJobId: uuid.UUID,
        enableDebug: bool,
        loggingAppId: str,
        startupPolicy: _StartupPolicy,
        materializedInstance: _MaterializedLogicalInstance,
        replacementSemaphore: asyncio.Semaphore,
        executorDestroySemaphore: asyncio.Semaphore,
        nodeDeleteSemaphore: asyncio.Semaphore,
    ) -> _MaterializedLogicalInstance:
        currentInstance = materializedInstance
        while True:
            try:
                await self._async_launchSingleOperator(
                    jobId=jobId,
                    sidecarJobId=sidecarJobId,
                    starterId=starterId,
                    operatorName=currentInstance.slotKey.operatorName,
                    nodeId=str(currentInstance.nodeId),
                    nodeBindToken=currentInstance.nodeBindToken,
                    executorId=str(currentInstance.executorId),
                    operator=operator,
                    dag=dag,
                    substrate=substrate,
                    enableDebug=enableDebug,
                    startupPolicy=startupPolicy,
                    loggingAppId=loggingAppId,
                )
            except _JobReleasedError:
                # The fan-out abandons the start on this error without running
                # the failure teardown, on the grounds that the job's own
                # teardown has already destroyed everything. That is true of
                # the instance this call started with -- the teardown found it
                # in the operator-instance rows -- but it is not true of a
                # replacement made on a later pass of this loop: the node and
                # executor for it were created *after* the teardown enumerated
                # them, so nothing else will ever destroy them. Spun down here,
                # before the error leaves this frame.
                if currentInstance is not materializedInstance:
                    await self._async_spinDownReleasedReplacement(
                        replacementInstance=currentInstance,
                        executorDestroySemaphore=executorDestroySemaphore,
                        nodeDeleteSemaphore=nodeDeleteSemaphore,
                    )
                raise
            try:
                await self._async_waitForLogicalInstanceReadiness(
                    jobId=jobId,
                    starterId=starterId,
                    materializedInstance=currentInstance,
                    startupPolicy=startupPolicy,
                )
                return currentInstance
            except Exception as exc:
                decision = self._classifyStartupFailure(exc)
                if decision.retryable and currentInstance.attempt < startupPolicy.maxLaunchAttempts:
                    desiredSpec = await self._async_buildDesiredSpecForMaterializedInstance(
                        materializedInstance=currentInstance,
                        kvStores=tuple(operator.kv_stores),
                        nextAttempt=currentInstance.attempt + 1,
                    )
                    async with replacementSemaphore:
                        replacementResult = await self._async_replaceLogicalInstance(
                            jobId=jobId,
                            loggingAppId=loggingAppId,
                            desiredInstance=desiredSpec,
                            materializedInstance=currentInstance,
                            executorDestroySemaphore=executorDestroySemaphore,
                            nodeDeleteSemaphore=nodeDeleteSemaphore,
                        )
                    currentInstance = replacementResult.newInstance
                    if startupPolicy.replacementBackoffMs > 0:
                        await asyncio.sleep(startupPolicy.replacementBackoffMs / 1000.0)
                    continue
                if isinstance(exc, GRPCError) and exc.status == Status.DEADLINE_EXCEEDED:
                    raise exc
                raise GRPCError(
                    Status.FAILED_PRECONDITION,
                    self._buildLogicalInstanceFailureSummary(
                        materializedInstance=currentInstance,
                        reasonCode=decision.reasonCode,
                        detailMessage=decision.detailMessage,
                    ),
                ) from exc

    async def _async_releaseStartJobClaim(
        self, *, job_id: uuid.UUID, starterId: uuid.UUID
    ) -> None:
        """Give a claim back, for a StartJob that stopped part way.

        Gives back the lease and nothing else: nothing this attempt created is
        torn down here. Called from the two aborts that leave the job exactly as
        startable as they found it -- the identity probe, which runs before any
        launch, and the mid-fan-out outage, which leaves the operators it
        launched running for the next attempt to reuse.

        Conditioned on this starter still holding the claim and the job still
        being `CREATED`, so a starter that lost its claim to a lease expiry
        cannot clear the claim of the one that took it over.

        A failure here is logged and dropped. The claim is a lease: not
        clearing it costs the next `StartJob` a wait, which is exactly what
        happened before this method existed, so failing the RPC over it would
        turn a slower retry into no retry.
        """
        try:
            async with self._session_maker() as session:
                async with _async_transaction(session):
                    await session.execute(
                        update(TabFlowJobs)
                        .where(
                            (TabFlowJobs.id == job_id)
                            & (TabFlowJobs.status == "CREATED")
                            & (TabFlowJobs.job_starter_id == starterId)
                        )
                        .values(
                            job_starter_id=None,
                            job_starter_ts=None,
                            last_action_ts=func.now(),
                        )
                    )
        except DBAPIError:
            logger.warning(
                "StartJob could not give its claim back; the next attempt "
                "waits for the lease instead",
                exc_info=True,
                extra=_flowLogAttrs(starter_id=starterId),
            )

    async def _async_tryClaimStartJob(
        self,
        *,
        job_id: uuid.UUID,
        starterId: uuid.UUID,
        debugHoldSeconds: int | None,
    ) -> bool:
        with _jobLoggingContext(jobId=job_id):
            lease_seconds = max(1, int(self._startJobLeaseSeconds))
            stale_interval = text(f"INTERVAL '{lease_seconds} seconds'")
            async def _attempt() -> int:
                # A fresh session per attempt: once a transaction aborts with a
                # serialization failure its session cannot be reused.
                async with self._session_maker() as session:
                    async with _async_transaction(session):
                        result = await session.execute(
                            update(TabFlowJobs)
                            .where(
                                (TabFlowJobs.id == job_id)
                                & (TabFlowJobs.status == "CREATED")
                                & (
                                    (TabFlowJobs.job_starter_id.is_(None))
                                    | (TabFlowJobs.job_starter_ts.is_(None))
                                    | (TabFlowJobs.job_starter_ts <= (func.now() - stale_interval))
                                )
                            )
                            .values(
                                job_starter_id=starterId,
                                job_starter_ts=func.now(),
                                last_action_ts=func.now(),
                                # One write, so the schema's "a hold needs
                                # debug" CHECK holds by construction.
                                debug_enabled=debugHoldSeconds is not None,
                                debug_hold_seconds=debugHoldSeconds,
                            )
                        )
                    return int(result.rowcount or 0)

            try:
                rowcount = await sqldb_utils.async_runWithSerializationRetries(_attempt)
            except DBAPIError:
                logger.warning("StartJob claim failed", exc_info=True)
                return False

            if rowcount != 1:
                logger.warning(
                    "StartJob claim update affected unexpected rows",
                    extra=_flowLogAttrs(starter_id=starterId, rowcount=rowcount),
                )
                return False

            async with self._session_maker() as session:
                try:
                    row = (
                        await session.execute(
                            select(
                                TabFlowJobs.status,
                                TabFlowJobs.job_starter_id,
                            ).where(TabFlowJobs.id == job_id)
                        )
                    ).one_or_none()
                except DBAPIError:
                    logger.warning("StartJob claim check failed", exc_info=True)
                    return False

            if row is None:
                logger.warning(
                    "StartJob claim check missing job row",
                    extra=_flowLogAttrs(starter_id=starterId),
                )
                return False
            status, claimed_starter_id = row
            if status != "CREATED" or str(claimed_starter_id) != str(starterId):
                logger.warning(
                    "StartJob claim check mismatch",
                    extra=_flowLogAttrs(
                        starter_id=starterId,
                        expected_status="CREATED",
                        actual_status=status,
                        actual_starter_id=claimed_starter_id,
                    ),
                )
                return False
            return True

    async def _async_loadStartJobLaunchPlan(
        self,
        *,
        job_id: uuid.UUID,
        starterId: uuid.UUID,
    ) -> _StartJobLaunchPlan:
        with _jobLoggingContext(jobId=job_id):
            async with self._session_maker() as session:
                try:
                    job_row = (
                        await session.execute(
                            select(
                                TabFlowJobs.serialized_dag,
                                TabFlowJobs.status,
                                TabFlowJobs.job_starter_id,
                                TabFlowJobs.contains_loops,
                                TabFlowJobs.substrate,
                                TabFlowJobs.controller_id,
                                TabFlowJobs.app_id,
                            ).where(TabFlowJobs.id == job_id)
                        )
                    ).one_or_none()
                except DBAPIError as exc:
                    logger.warning("StartJob failed reading job row", exc_info=True)
                    raise GRPCError(Status.INTERNAL, "Database error while preparing StartJob.") from exc

            if job_row is None:
                logger.warning(
                    "StartJob launch plan precondition failed missing job row",
                    extra=_flowLogAttrs(starter_id=starterId),
                )
                raise GRPCError(Status.FAILED_PRECONDITION, self._buildStartJobPreconditionMessage())
            (
                serialized_dag,
                status,
                starter_id,
                contains_loops,
                substrate,
                controller_id,
                app_id,
            ) = job_row
            if status != "CREATED" or str(starter_id) != str(starterId):
                logger.warning(
                    "StartJob launch plan precondition failed job state mismatch",
                    extra=_flowLogAttrs(
                        starter_id=starterId,
                        expected_status="CREATED",
                        actual_status=status,
                        actual_starter_id=starter_id,
                    ),
                )
                raise GRPCError(Status.FAILED_PRECONDITION, self._buildStartJobPreconditionMessage())
            if substrate is None or not str(substrate).strip():
                logger.warning(
                    "StartJob launch plan missing substrate",
                    extra=_flowLogAttrs(starter_id=starterId),
                )
                raise GRPCError(Status.FAILED_PRECONDITION, "Job is not startable. Missing OpNet substrate.")
            if controller_id is None:
                logger.warning(
                    "StartJob launch plan missing controller",
                    extra=_flowLogAttrs(starter_id=starterId),
                )
                raise GRPCError(Status.FAILED_PRECONDITION, "Job is not startable. Missing OpNet controller.")

            try:
                dag_bytes = base64.b64decode(serialized_dag.encode("ascii"))
                dag = dag_pb2.Dag()
                dag.ParseFromString(dag_bytes)
                loaded_flow = FlowGraph(dag=dag)
                loaded_flow.validate(allowLoop=contains_loops)
            except Exception as exc:
                logger.warning(
                    "StartJob launch plan DAG validation failed",
                    exc_info=True,
                )
                raise GRPCError(Status.FAILED_PRECONDITION, "Job DAG is invalid.") from exc

            operators_by_name = {operator.name: operator for operator in dag.operators}
            try:
                materializedInstances = await self._async_loadMaterializedInstancesForJob(job_id)
            except DBAPIError as exc:
                logger.warning("StartJob failed reading operator instances", exc_info=True)
                raise GRPCError(Status.INTERNAL, "Database error while loading operator instances.") from exc

            loggingAppId = (app_id or "").strip() or str(job_id)
            instancesByName: dict[str, list[_MaterializedLogicalInstance]] = {}
            for materializedInstance in materializedInstances.values():
                if not materializedInstance.nodeId or not materializedInstance.executorId:
                    logger.warning(
                        "StartJob launch plan missing operator instance fields",
                        extra=_flowLogAttrs(
                            operator_name=materializedInstance.slotKey.operatorName,
                            node_id=materializedInstance.nodeId,
                            executor_id=materializedInstance.executorId,
                        ),
                    )
                    raise GRPCError(
                        Status.FAILED_PRECONDITION,
                        "Job is not startable. Missing operator instance fields.",
                    )
                instancesByName.setdefault(
                    materializedInstance.slotKey.operatorName,
                    [],
                ).append(materializedInstance)

            missing = [name for name in operators_by_name if len(instancesByName.get(name, [])) == 0]
            if missing:
                logger.warning(
                    "StartJob launch plan missing operator instances",
                    extra=_flowLogAttrs(missing_count=len(missing), missing=sorted(missing)),
                )
                raise GRPCError(
                    Status.FAILED_PRECONDITION,
                    "Job is not startable. Missing operator instances.",
                )

            return _StartJobLaunchPlan(
                dag=dag,
                operatorsByName=operators_by_name,
                instancesByName=instancesByName,
                substrate=str(substrate).strip(),
                sidecarJobId=controller_id,
                loggingAppId=loggingAppId,
            )

    async def _async_refreshStartJobLease(self, *, job_id: uuid.UUID, starterId: uuid.UUID) -> bool:
        with _jobLoggingContext(jobId=job_id):
            async def _attempt() -> int:
                async with self._session_maker() as session:
                    async with _async_transaction(session):
                        result = await session.execute(
                            update(TabFlowJobs)
                            .where(
                                (TabFlowJobs.id == job_id)
                                & (TabFlowJobs.status == "CREATED")
                                & (TabFlowJobs.job_starter_id == starterId)
                            )
                            .values(job_starter_ts=func.now(), last_action_ts=func.now())
                        )
                    return int(result.rowcount or 0)

            try:
                rowcount = await sqldb_utils.async_runWithSerializationRetries(_attempt)
            except DBAPIError:
                logger.warning("StartJob failed updating lease", exc_info=True)
                return False
            if rowcount != 1:
                logger.warning(
                    "StartJob lease refresh affected unexpected rows",
                    extra=_flowLogAttrs(starter_id=starterId, rowcount=rowcount),
                )
                return False
            return True

    async def _async_isStartJobClaimValid(self, *, job_id: uuid.UUID, starterId: uuid.UUID) -> bool:
        with _jobLoggingContext(jobId=job_id):
            async with self._session_maker() as session:
                try:
                    row = (
                        await session.execute(
                            select(
                                TabFlowJobs.status,
                                TabFlowJobs.job_starter_id,
                            ).where(TabFlowJobs.id == job_id)
                        )
                    ).one_or_none()
                except DBAPIError:
                    logger.warning(
                        "StartJob claim validation failed",
                        exc_info=True,
                        extra=_flowLogAttrs(starter_id=starterId),
                    )
                    return False

            if row is None:
                logger.warning(
                    "StartJob claim validation missing job row",
                    extra=_flowLogAttrs(starter_id=starterId),
                )
                return False
            status, claimed_starter_id = row
            return status == "CREATED" and str(claimed_starter_id) == str(starterId)

    async def _async_handleStartJobFailure(
        self,
        *,
        job_id: uuid.UUID,
        starterId: uuid.UUID,
        reason: str,
        enableDebug: bool,
    ) -> None:
        with _jobLoggingContext(jobId=job_id):
            claim_valid = await self._async_isStartJobClaimValid(
                job_id=job_id,
                starterId=starterId,
            )
            if not claim_valid:
                logger.warning(
                    "StartJob failure skipped teardown because claim was lost",
                    extra=_flowLogAttrs(starter_id=starterId),
                )
                return

            await self._async_markJobFailed(job_id, reason=reason)
            if enableDebug:
                logger.info(
                    "StartJob failure expects preserved resources because debug is enabled",
                    extra=_flowLogAttrs(starter_id=starterId),
                )
            try:
                # The in-memory `enableDebug` is used for the log line above
                # only. The skip decision itself is made from the persisted
                # `debug_enabled` flag, written by _async_tryClaimStartJob in
                # the same CAS update that granted this starter its claim, so
                # this path and every frameless cleanup path read one source of
                # truth. The claim was revalidated above, which makes a
                # different starter's flag very unlikely rather than impossible;
                # if that raced, the value read is the newer starter's own
                # choice, which is the safer of the two to honor here.
                await self._async_teardownJobResources(
                    job_id=job_id,
                    honorDebugPreservation=True,
                )
            except Exception:
                logger.warning(
                    "StartJob teardown failed",
                    exc_info=True,
                    extra=_flowLogAttrs(starter_id=starterId),
                )

    async def _async_markJobStarted(self, *, job_id: uuid.UUID, starterId: uuid.UUID) -> bool:
        with _jobLoggingContext(jobId=job_id):
            async def _attempt() -> int:
                async with self._session_maker() as session:
                    async with _async_transaction(session):
                        result = await session.execute(
                            update(TabFlowJobs)
                            .where(
                                (TabFlowJobs.id == job_id)
                                & (TabFlowJobs.status == "CREATED")
                                & (TabFlowJobs.job_starter_id == starterId)
                            )
                            .values(
                                status="STARTED",
                                last_action_ts=func.now(),
                                job_starter_ts=func.now(),
                            )
                        )
                    return int(result.rowcount or 0)

            try:
                rowcount = await sqldb_utils.async_runWithSerializationRetries(_attempt)
            except DBAPIError:
                logger.warning("StartJob failed marking STARTED", exc_info=True)
                return False
            if rowcount != 1:
                logger.warning(
                    "StartJob mark STARTED affected unexpected rows",
                    extra=_flowLogAttrs(starter_id=starterId, rowcount=rowcount),
                )
                return False
            return True

    async def _async_buildKubernetesLaunchRequest(
        self,
        *,
        jobId: uuid.UUID,
        sidecarJobId: uuid.UUID,
        executorId: str,
        nodeId: str,
        nodeBindToken: str,
        operator: dag_pb2.Operator,
        dag: dag_pb2.Dag,
        substrate: str,
        loggingAppId: str,
    ) -> executor_control_service_pb2.LaunchRequest:
        """Build a typed-workload LaunchRequest for the Kubernetes backend.

        `nodeBindToken` goes into the workload's `node_bind_token` and nowhere
        else; the request is held in memory for the Launch call only, and no
        log line below prints the workload.

        The only launch builder. It produces two independent container specs,
        because the sidecar launches nothing on this path: in Kubernetes the
        kubelet owns the operator's lifetime, and locally the executor starts the
        operator container itself.

        No reference is resolved, no payload is packaged, and no upload happens.
        The CAS builder this one was once the sibling of is deleted, and so is
        the `GetCapabilities` round trip that used to pick between them -- there
        is one payload shape and nothing to negotiate (executor design §14.2,
        §14.3).
        """
        if substrate != "braft":
            logger.warning(
                "StartJob kubernetes launch requires the braft substrate substrate=%s",
                substrate,
            )
            raise GRPCError(
                Status.FAILED_PRECONDITION,
                "The Kubernetes executor requires the braft OpNet substrate.",
            )
        if (
            not self._sidecarBraftNodeControlTarget
            or not self._sidecarBraftDataPlaneTarget
            or not self._sidecarBraftControlTarget
        ):
            logger.warning("StartJob kubernetes launch missing braft sidecar targets")
            raise GRPCError(
                Status.FAILED_PRECONDITION,
                "StartJob braft sidecar targets are not configured.",
            )
        settings = await self._async_getKubernetesLaunchSettings()
        # Immediately before the Launch, and never cached: the namespace and
        # ServiceAccount have to exist at the moment the Pod is created, and the
        # call is also what waits for the Security Controller to finish creating
        # them.
        (
            identityNamespace,
            identityServiceAccountName,
            identityHash,
        ) = await self._async_resolveIdentityPlacement(
            jobId=jobId,
            operatorName=operator.name or "",
            dag=dag,
            controlNamespace=settings.controlNamespace,
        )
        opnetPortSpecs = self._buildOpnetPortSpecs(
            operator=operator,
            dag=dag,
            substrate=substrate,
        )
        sidecarEnv = kubernetes_launch.buildSidecarEnv(
            operatorName=operator.name or "",
            logLevel=self._sidecarLogLevel,
            otelServiceNameEnv=_LUMESOF_OTEL_SERVICE_NAME_ENV,
            logLevelEnv=_LUMESOF_LOG_LEVEL_ENV,
        )
        operatorEnv = kubernetes_launch.buildOperatorEnv(
            operatorConnectMaxAttempts=self._sidecarOperatorConnectMaxAttempts,
            operatorConnectBackoffMs=self._sidecarOperatorConnectBackoffMs,
            deliveryLeaseMs=self._operatorDeliveryLeaseMs,
        )
        try:
            workload = kubernetes_launch.buildOperatorWorkload(
                jobId=str(jobId),
                executorId=executorId,
                nodeId=nodeId,
                sidecarJobId=str(sidecarJobId),
                operatorName=operator.name or "",
                operatorImage=operator.image_url,
                loggingAppId=loggingAppId,
                opnetPortSpecs=opnetPortSpecs,
                configuredOpnetControllerTarget=self._sidecarBraftControlTarget,
                configuredNodeControlTarget=self._sidecarBraftNodeControlTarget,
                configuredDataPlaneTarget=self._sidecarBraftDataPlaneTarget,
                settings=settings,
                sidecarEnv=sidecarEnv,
                operatorEnv=operatorEnv,
                identityNamespace=identityNamespace,
                identityServiceAccountName=identityServiceAccountName,
                identityHash=identityHash,
                nodeBindToken=nodeBindToken,
                # Rendered into the operator's own argv rather than handed to the
                # sidecar to expand: on this path the sidecar launches nothing, so
                # there is no later step that would expand them.
                operatorInitArgs=dict(operator.init_args),
            )
        except kubernetes_launch.KubernetesLaunchUnavailableError as exc:
            # A retryable gap, not a misconfiguration. Reported as UNAVAILABLE so
            # the job stays startable, matching how the settings reader above
            # classifies the same missing value.
            logger.warning(
                "StartJob kubernetes workload could not be built yet: %s",
                str(exc),
            )
            raise GRPCError(Status.UNAVAILABLE, str(exc)) from exc
        except kubernetes_launch.KubernetesLaunchConfigurationError as exc:
            logger.warning(
                "StartJob kubernetes workload could not be built: %s",
                str(exc),
            )
            raise GRPCError(Status.FAILED_PRECONDITION, str(exc)) from exc
        except ValueError as exc:
            logger.warning(
                "StartJob kubernetes workload target is invalid: %s",
                str(exc),
            )
            raise GRPCError(Status.FAILED_PRECONDITION, str(exc)) from exc
        return executor_control_service_pb2.LaunchRequest(
            executor_id=executorId,
            workload=workload,
        )

    def _getPortDirectionName(self, direction: int) -> str:
        if direction == dag_pb2.Port.INGRESS:
            return "INGRESS"
        if direction == dag_pb2.Port.EGRESS:
            return "EGRESS"
        logger.warning(f"StartJob invalid port direction direction={direction}")
        raise GRPCError(Status.FAILED_PRECONDITION, "Port direction is invalid for StartJob.")

    def _getSerializationName(self, serialization_format: int) -> str:
        try:
            name = opnet_types_pb2.OpNetPayloadType.SerializationFormat.Name(serialization_format)
        except ValueError as exc:
            logger.warning(
                f"StartJob invalid payload serialization format value={serialization_format}"
            )
            raise GRPCError(Status.FAILED_PRECONDITION, "Port serialization format is invalid.") from exc
        if name == "SERIALIZATION_FORMAT_UNSPECIFIED":
            return "UNSPECIFIED"
        return name

    def _buildOpnetPortSpecs(
        self,
        *,
        operator: dag_pb2.Operator,
        dag: dag_pb2.Dag,
        substrate: str,
    ) -> list[str]:
        opnetPortSpecs: list[str] = []
        seenPortNames: set[str] = set()
        treatSyncRetrieverDagEgressAsBridge = substrate == "braft"
        for port in operator.ports:
            if port.name in seenPortNames:
                logger.warning(
                    "StartJob duplicate operator port name operator=%s port=%s",
                    operator.name,
                    port.name,
                )
                raise GRPCError(
                    Status.FAILED_PRECONDITION,
                    f"Operator port name is duplicated for StartJob: {port.name}",
                )
            seenPortNames.add(port.name)
            if port.direction == dag_pb2.Port.INGRESS:
                if operator.name == dag.dag_ingress.operator and port.name == dag.dag_ingress.port:
                    direction = "INGRESS_BRIDGE"
                else:
                    direction = "INGRESS"
            elif port.direction == dag_pb2.Port.EGRESS:
                isSyncRetrieverDagEgress = (
                    treatSyncRetrieverDagEgressAsBridge
                    and
                    bool(dag.dag_egress.operator)
                    and operator.name == dag.dag_egress.operator
                    and port.name == dag.dag_egress.port
                    and any(
                        self._normalizeDagLinkType(link=link) == _LINK_TYPE_SYNC_RETRIEVER
                        and _singleEgressOperatorAndPort(link) == (operator.name, port.name)
                        for link in dag.links
                    )
                )
                if (
                    (
                        dag.dag_egress.operator
                        and operator.name == dag.dag_egress.operator
                        and port.name == dag.dag_egress.port
                    )
                    or isSyncRetrieverDagEgress
                ):
                    direction = "EGRESS_BRIDGE"
                else:
                    direction = "EGRESS"
            elif port.direction == dag_pb2.Port.CALL:
                # Sidecar design §13.3; the sidecar's `--ports` parser takes it from plan PR 16.
                direction = _PORT_KIND_CALL
            elif port.direction == dag_pb2.Port.SERVICE:
                # Sidecar design §13.1.
                direction = _PORT_KIND_SERVICE
            else:
                logger.warning(f"StartJob invalid port direction direction={port.direction}")
                raise GRPCError(Status.FAILED_PRECONDITION, "Port direction is invalid for StartJob.")
            serialization = self._getSerializationName(port.payload_type.serialization_format)
            opnetPortSpecs.append(
                f"{port.name},{direction},{port.payload_type.type_url},{serialization}"
            )

        for scatterPort in operator.scatter_ports:
            scatterPortName = (scatterPort.name or "").strip()
            if not scatterPortName:
                logger.warning(
                    "StartJob scatter port missing name operator=%s",
                    operator.name,
                )
                raise GRPCError(Status.FAILED_PRECONDITION, "Scatter port name is invalid for StartJob.")
            if scatterPortName in seenPortNames:
                logger.warning(
                    "StartJob duplicate scatter port name operator=%s port=%s",
                    operator.name,
                    scatterPortName,
                )
                raise GRPCError(
                    Status.FAILED_PRECONDITION,
                    f"Operator port name is duplicated for StartJob: {scatterPortName}",
                )
            seenPortNames.add(scatterPortName)
            payloadType = _resolveScatterGatherPortPayloadType(
                subports=list(scatterPort.egress_subports),
            )
            serialization = self._getSerializationName(payloadType.serialization_format)
            if not payloadType.type_url:
                logger.warning(
                    "StartJob scatter port payload type missing type_url operator=%s scatter_port=%s",
                    operator.name,
                    scatterPortName,
                )
                raise GRPCError(
                    Status.FAILED_PRECONDITION,
                    f"Scatter port payload type is invalid for StartJob: {scatterPortName}",
                )
            scatterSubportNames = [subport.name for subport in scatterPort.egress_subports]
            if not scatterSubportNames or any(not subportName for subportName in scatterSubportNames):
                logger.warning(
                    "StartJob scatter port has invalid subport names operator=%s scatter_port=%s",
                    operator.name,
                    scatterPortName,
                )
                raise GRPCError(
                    Status.FAILED_PRECONDITION,
                    f"Scatter port subports are invalid for StartJob: {scatterPortName}",
                )
            opnetPortSpecs.append(
                f"{scatterPortName},{_PORT_KIND_SCATTER},{payloadType.type_url},"
                f"{serialization},{'|'.join(scatterSubportNames)}"
            )

        for gatherPort in operator.gather_ports:
            gatherPortName = (gatherPort.name or "").strip()
            if not gatherPortName:
                logger.warning(
                    "StartJob gather port missing name operator=%s",
                    operator.name,
                )
                raise GRPCError(Status.FAILED_PRECONDITION, "Gather port name is invalid for StartJob.")
            if gatherPortName in seenPortNames:
                logger.warning(
                    "StartJob duplicate gather port name operator=%s port=%s",
                    operator.name,
                    gatherPortName,
                )
                raise GRPCError(
                    Status.FAILED_PRECONDITION,
                    f"Operator port name is duplicated for StartJob: {gatherPortName}",
                )
            seenPortNames.add(gatherPortName)
            payloadType = _resolveScatterGatherPortPayloadType(
                subports=list(gatherPort.ingress_subports),
            )
            serialization = self._getSerializationName(payloadType.serialization_format)
            if not payloadType.type_url:
                logger.warning(
                    "StartJob gather port payload type missing type_url operator=%s gather_port=%s",
                    operator.name,
                    gatherPortName,
                )
                raise GRPCError(
                    Status.FAILED_PRECONDITION,
                    f"Gather port payload type is invalid for StartJob: {gatherPortName}",
                )
            gatherSubportNames = [subport.name for subport in gatherPort.ingress_subports]
            if not gatherSubportNames or any(not subportName for subportName in gatherSubportNames):
                logger.warning(
                    "StartJob gather port has invalid subport names operator=%s gather_port=%s",
                    operator.name,
                    gatherPortName,
                )
                raise GRPCError(
                    Status.FAILED_PRECONDITION,
                    f"Gather port subports are invalid for StartJob: {gatherPortName}",
                )
            opnetPortSpecs.append(
                f"{gatherPortName},{_PORT_KIND_GATHER},{payloadType.type_url},"
                f"{serialization},{'|'.join(gatherSubportNames)}"
            )
        return opnetPortSpecs

    def _normalizeDagLinkType(self, *, link: dag_pb2.Link) -> str:
        if link.link_type in (dag_pb2.Link.LINK_TYPE_UNSPECIFIED, dag_pb2.Link.REGULAR):
            return _LINK_TYPE_REGULAR
        if link.link_type == dag_pb2.Link.GATHERER_SUBLINK:
            return _LINK_TYPE_GATHERER_SUBLINK
        if link.link_type == dag_pb2.Link.SYNC_INJECTOR:
            return _LINK_TYPE_SYNC_INJECTOR
        if link.link_type == dag_pb2.Link.ASYNC_INJECTOR:
            return _LINK_TYPE_ASYNC_INJECTOR
        if link.link_type == dag_pb2.Link.SYNC_RETRIEVER:
            return _LINK_TYPE_SYNC_RETRIEVER
        if link.link_type == dag_pb2.Link.CALL:
            return _LINK_TYPE_CALL
        logger.warning(f"Unsupported link_type value link_name={link.name} link_type={link.link_type}")
        raise ValueError(f'Unsupported link_type for link "{link.name}".')

    def _buildConfigServiceChannel(self) -> Channel:
        return buildChannelForTarget(
            self._configServiceTarget,
            caCertPath=self._tlsCaCertPath,
        )

    async def _async_getOptionalConfigFloat(
        self,
        *,
        key: str,
        fallback: float,
        minValue: float | None = None,
    ) -> float:
        if not self._configServiceTarget:
            return fallback
        channel: Channel | None = None
        try:
            channel = self._buildConfigServiceChannel()
            stub = config_query_server_grpc.ClusterConfigServiceStub(channel)
            try:
                response = await stub.GetConfig(
                    config_query_server_pb2.GetConfigRequest(key=key)
                )
            except GRPCError as exc:
                if exc.status == Status.NOT_FOUND:
                    return fallback
                raise
        except Exception:
            logger.warning(
                "StartJob config fetch failed key=%s; using fallback=%s",
                key,
                fallback,
                exc_info=True,
            )
            return fallback
        finally:
            if channel is not None:
                channel.close()

        if not response.HasField("entry"):
            return fallback
        value_kind = response.entry.value.WhichOneof("kind")
        if value_kind == "number_value":
            value = float(response.entry.value.number_value)
        elif value_kind == "string_value":
            try:
                value = float(response.entry.value.string_value.strip())
            except ValueError:
                logger.warning(
                    "StartJob config value must be a float key=%s value=%s; using fallback=%s",
                    key,
                    response.entry.value.string_value,
                    fallback,
                )
                return fallback
        else:
            logger.warning(
                "StartJob config value must be numeric key=%s kind=%s; using fallback=%s",
                key,
                value_kind or "<unset>",
                fallback,
            )
            return fallback

        if minValue is not None and value < minValue:
            logger.warning(
                "StartJob config value below minimum key=%s value=%s min=%s; using fallback=%s",
                key,
                value,
                minValue,
                fallback,
            )
            return fallback
        return value

    async def _async_getDefaultStartJobMaxLaunchAttempts(self) -> int:
        return DEFAULT_START_JOB_MAX_LAUNCH_ATTEMPTS

    async def _async_getDefaultStartJobLaunchTimeoutSeconds(self) -> float:
        return self._startJobOperatorLaunchTimeoutSeconds

    async def _async_getDefaultStartJobReadinessTimeoutSeconds(self) -> float:
        return self._startJobOperatorReadyTimeoutSeconds

    async def _async_getDefaultStartJobNonresponsiveTimeoutSeconds(self) -> float:
        return self._startJobOperatorNonresponsiveTimeoutSeconds

    async def _async_getDefaultStartJobMaxConcurrentLaunches(self) -> int:
        return self._startJobLaunchMaxParallelism

    async def _async_getDefaultStartJobMaxConcurrentReplacements(self) -> int:
        return self._startJobLaunchMaxParallelism

    async def _async_getDefaultStartJobMaxConcurrentExecutorDestroys(self) -> int:
        return self._cancelJobDestroyMaxParallelism

    async def _async_getDefaultStartJobMaxConcurrentNodeDeletes(self) -> int:
        return self._cancelJobDestroyMaxParallelism

    async def _async_getDefaultStartJobReplacementBackoffMs(self) -> int:
        return DEFAULT_START_JOB_REPLACEMENT_BACKOFF_MS

    async def _async_getStartJobOperatorReadyTimeoutSeconds(self) -> float:
        if self._startJobOperatorReadyTimeoutSecondsResolved is not None:
            return self._startJobOperatorReadyTimeoutSecondsResolved
        async with self._startJobOperatorReadyConfigLock:
            if self._startJobOperatorReadyTimeoutSecondsResolved is not None:
                return self._startJobOperatorReadyTimeoutSecondsResolved
            resolved = await self._async_getOptionalConfigFloat(
                key=_START_JOB_OPERATOR_READY_TIMEOUT_CONFIG_KEY,
                fallback=self._startJobOperatorReadyTimeoutSeconds,
                minValue=0.1,
            )
            self._startJobOperatorReadyTimeoutSecondsResolved = resolved
            return resolved

    async def _async_getStartJobOperatorLaunchTimeoutSeconds(self) -> float:
        if self._startJobOperatorLaunchTimeoutSecondsResolved is not None:
            return self._startJobOperatorLaunchTimeoutSecondsResolved
        async with self._startJobOperatorReadyConfigLock:
            if self._startJobOperatorLaunchTimeoutSecondsResolved is not None:
                return self._startJobOperatorLaunchTimeoutSecondsResolved
            resolved = await self._async_getOptionalConfigFloat(
                key=_START_JOB_OPERATOR_LAUNCH_TIMEOUT_CONFIG_KEY,
                fallback=self._startJobOperatorLaunchTimeoutSeconds,
                minValue=0.1,
            )
            self._startJobOperatorLaunchTimeoutSecondsResolved = resolved
            return resolved

    async def _async_getStartJobOperatorNonresponsiveTimeoutSeconds(self) -> float:
        if self._startJobOperatorNonresponsiveTimeoutSecondsResolved is not None:
            return self._startJobOperatorNonresponsiveTimeoutSecondsResolved
        async with self._startJobOperatorReadyConfigLock:
            if self._startJobOperatorNonresponsiveTimeoutSecondsResolved is not None:
                return self._startJobOperatorNonresponsiveTimeoutSecondsResolved
            resolved = await self._async_getOptionalConfigFloat(
                key=_START_JOB_OPERATOR_NONRESPONSIVE_TIMEOUT_CONFIG_KEY,
                fallback=self._startJobOperatorNonresponsiveTimeoutSeconds,
                minValue=0.0,
            )
            self._startJobOperatorNonresponsiveTimeoutSecondsResolved = resolved
            return resolved

    async def _async_getStartJobOperatorReadyPollIntervalSeconds(self) -> float:
        if self._startJobOperatorReadyPollIntervalSecondsResolved is not None:
            return self._startJobOperatorReadyPollIntervalSecondsResolved
        async with self._startJobOperatorReadyConfigLock:
            if self._startJobOperatorReadyPollIntervalSecondsResolved is not None:
                return self._startJobOperatorReadyPollIntervalSecondsResolved
            resolved = await self._async_getOptionalConfigFloat(
                key=_START_JOB_OPERATOR_READY_POLL_INTERVAL_CONFIG_KEY,
                fallback=self._startJobOperatorReadyPollIntervalSeconds,
                minValue=0.1,
            )
            self._startJobOperatorReadyPollIntervalSecondsResolved = resolved
            return resolved

    async def _async_getStartJobOperatorReadyHeartbeatRecencySeconds(self) -> float:
        if self._startJobOperatorReadyHeartbeatRecencySecondsResolved is not None:
            return self._startJobOperatorReadyHeartbeatRecencySecondsResolved
        async with self._startJobOperatorReadyConfigLock:
            if self._startJobOperatorReadyHeartbeatRecencySecondsResolved is not None:
                return self._startJobOperatorReadyHeartbeatRecencySecondsResolved
            resolved = await self._async_getOptionalConfigFloat(
                key=_START_JOB_OPERATOR_READY_HEARTBEAT_RECENCY_CONFIG_KEY,
                fallback=self._startJobOperatorReadyHeartbeatRecencySeconds,
                minValue=0.0,
            )
            self._startJobOperatorReadyHeartbeatRecencySecondsResolved = resolved
            return resolved

    def getKubernetesLaunchMetrics(self) -> kubernetes_launch.KubernetesLaunchMetrics:
        """The Kubernetes-path counters this process has accumulated."""
        return self._kubernetesLaunchMetrics

    async def _async_getRequiredConfigString(self, *, key: str) -> str:
        """Read one string cluster-config value, distinguishing absent from down.

        The two cases must not be collapsed, and this is the reason the reader is
        separate from the optional-float one:

        * **key absent** (`NOT_FOUND`, or a set-but-empty value) is a
          configuration error. The caller turns it into `FAILED_PRECONDITION`
          naming the key, which is correct and permanent -- retrying will not
          make the cluster grow a setting.
        * **service unreachable** is transient, and raising `UNAVAILABLE` keeps
          it retryable. Swallowing it would return an empty string, which the
          caller cannot tell from "absent", so one config-service blip would
          permanently fail every job launched during it. The CAS path this
          replaces surfaces an outage as retryable; this path has to match.

        A wrong-typed value is treated as absent rather than as an outage: the
        key exists and its value is unusable, which is a configuration error.
        """
        if not self._configServiceTarget:
            return ""
        channel: Channel | None = None
        try:
            channel = self._buildConfigServiceChannel()
            stub = config_query_server_grpc.ClusterConfigServiceStub(channel)
            try:
                response = await stub.GetConfig(
                    config_query_server_pb2.GetConfigRequest(key=key)
                )
            except GRPCError as exc:
                if exc.status == Status.NOT_FOUND:
                    return ""
                logger.warning(
                    "StartJob config fetch failed key=%s status=%s; treating as "
                    "unavailable so the launch stays retryable",
                    key,
                    exc.status,
                )
                raise GRPCError(
                    Status.UNAVAILABLE,
                    f"Cluster config service is not available for key {key}.",
                ) from exc
        except GRPCError:
            raise
        except Exception as exc:
            logger.warning(
                "StartJob config fetch failed key=%s; treating as unavailable so "
                "the launch stays retryable",
                key,
                exc_info=True,
            )
            raise GRPCError(
                Status.UNAVAILABLE,
                f"Cluster config service is not reachable for key {key}.",
            ) from exc
        finally:
            if channel is not None:
                channel.close()
        if not response.HasField("entry"):
            return ""
        if response.entry.value.WhichOneof("kind") != "string_value":
            logger.warning(
                "StartJob config value must be a string key=%s; treating as unset",
                key,
            )
            return ""
        return response.entry.value.string_value.strip()

    async def _async_getKubernetesLaunchSettings(
        self,
    ) -> kubernetes_launch.KubernetesLaunchSettings:
        """Resolve the cluster-controlled sidecar image and resource settings.

        These are cluster settings rather than per-job inputs, so they are read
        once and cached. A missing required value raises FAILED_PRECONDITION
        naming the key: guessing a sidecar image would start the wrong sidecar,
        and admitting an operator with no resource requests onto a fixed,
        non-autoscaling pool is the fastest way to make the pool unusable for
        every other job.
        """
        if self._kubernetesLaunchSettings is not None:
            return self._kubernetesLaunchSettings
        async with self._kubernetesLaunchSettingsLock:
            if self._kubernetesLaunchSettings is not None:
                return self._kubernetesLaunchSettings
            settings = kubernetes_launch.KubernetesLaunchSettings(
                sidecarImage=await self._async_getRequiredConfigString(
                    key=kubernetes_launch.SIDECAR_IMAGE_CONFIG_KEY,
                ),
                # Read through the same reader as every other key, so that
                # "absent" and "config service unreachable" stay distinguishable:
                # the reader raises UNAVAILABLE for an outage and returns the
                # empty string only for a genuinely unset key.
                controlNamespace=await self._async_getRequiredConfigString(
                    key=kubernetes_launch.CONTROL_NAMESPACE_CONFIG_KEY,
                ),
                runtimeClass=await self._async_getRequiredConfigString(
                    key=kubernetes_launch.RUNTIME_CLASS_CONFIG_KEY,
                ),
                operatorResources=kubernetes_launch.ContainerResourceSettings(
                    cpuRequest=await self._async_getRequiredConfigString(
                        key=kubernetes_launch.OPERATOR_CPU_REQUEST_CONFIG_KEY,
                    ),
                    memoryRequest=await self._async_getRequiredConfigString(
                        key=kubernetes_launch.OPERATOR_MEMORY_REQUEST_CONFIG_KEY,
                    ),
                    cpuLimit=await self._async_getRequiredConfigString(
                        key=kubernetes_launch.OPERATOR_CPU_LIMIT_CONFIG_KEY,
                    ),
                    memoryLimit=await self._async_getRequiredConfigString(
                        key=kubernetes_launch.OPERATOR_MEMORY_LIMIT_CONFIG_KEY,
                    ),
                ),
                sidecarResources=kubernetes_launch.ContainerResourceSettings(
                    cpuRequest=await self._async_getRequiredConfigString(
                        key=kubernetes_launch.SIDECAR_CPU_REQUEST_CONFIG_KEY,
                    ),
                    memoryRequest=await self._async_getRequiredConfigString(
                        key=kubernetes_launch.SIDECAR_MEMORY_REQUEST_CONFIG_KEY,
                    ),
                    cpuLimit=await self._async_getRequiredConfigString(
                        key=kubernetes_launch.SIDECAR_CPU_LIMIT_CONFIG_KEY,
                    ),
                    memoryLimit=await self._async_getRequiredConfigString(
                        key=kubernetes_launch.SIDECAR_MEMORY_LIMIT_CONFIG_KEY,
                    ),
                ),
                # Optional and off by default: unset renders no `-v` flag at all,
                # so a normal cluster's sidecar argv is unchanged. Read through
                # the same reader as every other key so a config-service outage
                # is still UNAVAILABLE rather than an accidental "unset".
                sidecarVlogLevel=await self._async_getRequiredConfigString(
                    key=kubernetes_launch.SIDECAR_VLOG_LEVEL_CONFIG_KEY,
                ),
                # The cluster shape's reconnect attempt deadline; optional, and
                # read like the verbosity key for the same reason.
                sidecarReconnectAttemptDeadlineMs=await self._async_getRequiredConfigString(
                    key=kubernetes_launch.SIDECAR_RECONNECT_ATTEMPT_DEADLINE_MS_CONFIG_KEY,
                ),
                # Provider placement, rendered per provider by the deploy and
                # copied into every operator workload. Both are required: every
                # provider exports them, so an absent value is refused below as
                # retryable, like the control namespace. `validate` refuses a
                # malformed value by its key.
                operatorNodeClass=await self._async_getRequiredConfigString(
                    key=kubernetes_launch.OPERATOR_NODE_CLASS_CONFIG_KEY,
                ),
                identityAntiAffinity=await self._async_getRequiredConfigString(
                    key=kubernetes_launch.IDENTITY_ANTI_AFFINITY_CONFIG_KEY,
                ),
            )
            try:
                settings.validate()
            except kubernetes_launch.KubernetesLaunchConfigurationError as exc:
                # FAILED_PRECONDITION only for a genuinely missing setting. A
                # config-service outage already escaped above as UNAVAILABLE and
                # never reaches here, so a retryable fault cannot be misreported
                # as a permanent one.
                logger.warning(
                    "StartJob kubernetes launch settings incomplete: %s",
                    str(exc),
                )
                raise GRPCError(Status.FAILED_PRECONDITION, str(exc)) from exc
            try:
                settings.validateControlNamespace()
                settings.validateOperatorNodeClassPresent()
                settings.validateIdentityAntiAffinityPresent()
            except kubernetes_launch.KubernetesLaunchUnavailableError as exc:
                # UNAVAILABLE, not FAILED_PRECONDITION, and nothing is cached.
                # The control namespace is exported unconditionally by the
                # cluster manifest builder rather than authored by an operator,
                # so an absent value means the export has not reached this
                # process's config service yet -- a snapshot from before the key
                # existed, or a cluster mid-re-materialization. Failing the job
                # permanently would be wrong, and caching the empty value would
                # make the first such launch poison every later one. The
                # provider placement keys are exported the same way, and caching
                # an absent anti-affinity as "off" would launch every operator
                # without it.
                logger.warning(
                    "StartJob kubernetes launch settings unavailable: %s",
                    str(exc),
                )
                raise GRPCError(Status.UNAVAILABLE, str(exc)) from exc
            logger.info(
                "StartJob kubernetes launch settings resolved sidecar_image=%s "
                "runtime_class=%s control_namespace=%s "
                "sidecar_resources_overridden=%s",
                settings.sidecarImage,
                settings.runtimeClass or "<none>",
                settings.controlNamespace,
                not settings.sidecarResources.isEmpty(),
            )
            self._kubernetesLaunchSettings = settings
            return settings

    def _buildStartJobPreconditionMessage(self) -> str:
        lease_seconds = int(self._startJobLeaseSeconds)
        return (
            "Job is not startable. If this is unexpected, "
            f"please wait {lease_seconds} seconds and try again"
        )

    def _formatStartJobFailureReason(self, exc: Exception) -> str:
        if isinstance(exc, GRPCError):
            if exc.message:
                return exc.message
            return f"StartJob failed with status={exc.status}"
        message = str(exc).strip()
        if message:
            return message
        return exc.__class__.__name__

    async def _async_getJobStatus(
        self,
        job_id: uuid.UUID,
    ) -> tuple[int, str, timestamp_pb2.Timestamp]:
        with _jobLoggingContext(jobId=job_id):
            async with self._session_maker() as session:
                try:
                    row = (
                        await session.execute(
                            select(
                                TabFlowJobs.status,
                                TabFlowJobs.last_action_ts,
                                TabFlowJobs.job_termination_reason,
                            ).where(TabFlowJobs.id == job_id)
                        )
                    ).one_or_none()
                except DBAPIError as exc:
                    logger.exception("GetJobStatus failed database error")
                    raise GRPCError(Status.INTERNAL, "Database error while fetching job status.") from exc

            if row is None:
                logger.warning("GetJobStatus missing job row")
                raise GRPCError(Status.NOT_FOUND, "job_id is not found.")

            status, last_action_ts, termination_reason = row
            timestamp = self._timestampFromDatetime(last_action_ts)
            return self._toJobStatusEnum(status), (termination_reason or ""), timestamp

    async def _async_markCancelRequested(
        self,
        *,
        job_id: uuid.UUID,
        reason: str,
    ) -> str:
        with _jobLoggingContext(jobId=job_id):
            async with self._session_maker() as session:
                try:
                    row = (
                        await session.execute(
                            select(TabFlowJobs.status).where(TabFlowJobs.id == job_id)
                        )
                    ).one_or_none()
                except DBAPIError as exc:
                    logger.exception("CancelJob failed reading job row")
                    raise GRPCError(Status.INTERNAL, "Database error while cancelling job.") from exc

            if row is None:
                logger.warning("CancelJob missing job row")
                raise GRPCError(Status.NOT_FOUND, "job_id is not found.")
            (status,) = row
            if status in ("FINISHED", "FAILED"):
                raise GRPCError(Status.FAILED_PRECONDITION, f"Cannot cancel terminal job with status={status}.")
            if status == "CANCELLED":
                return str(job_id)
            if status == "CANCEL_PENDING":
                return str(job_id)

            async with self._session_maker() as session:
                try:
                    async with _async_transaction(session):
                        result = await session.execute(
                            update(TabFlowJobs)
                            .where(
                                (TabFlowJobs.id == job_id)
                                & (
                                    TabFlowJobs.status.in_(
                                        ["SUBMITTED", "CREATED", "READY", "STARTED", "CANCEL_PENDING"]
                                    )
                                )
                            )
                            .values(
                                status="CANCEL_PENDING",
                                last_action_ts=func.now(),
                                job_termination_reason=reason or None,
                            )
                        )
                except DBAPIError as exc:
                    logger.exception("CancelJob failed updating job row")
                    raise GRPCError(Status.INTERNAL, "Database error while cancelling job.") from exc

            if result.rowcount != 1:
                logger.warning(
                    "CancelJob update race encountered",
                    extra=_flowLogAttrs(rowcount=result.rowcount),
                )
            return str(job_id)

    async def _async_deleteTerminalJob(
        self,
        job_id: uuid.UUID,
    ) -> str:
        terminalStatuses = ("FINISHED", "FAILED", "CANCELLED", "CANCEL_PENDING")
        with _jobLoggingContext(jobId=job_id):
            async with self._session_maker() as session:
                try:
                    row = (
                        await session.execute(
                            select(TabFlowJobs.status).where(TabFlowJobs.id == job_id)
                        )
                    ).one_or_none()
                except DBAPIError as exc:
                    logger.exception("DeleteJob failed reading job row")
                    raise GRPCError(Status.INTERNAL, "Database error while deleting job.") from exc

            if row is None:
                logger.warning("DeleteJob missing job row")
                raise GRPCError(Status.NOT_FOUND, "job_id is not found.")

            (status,) = row
            if status not in terminalStatuses:
                raise GRPCError(
                    Status.FAILED_PRECONDITION,
                    f"Cannot delete active job with status={status}. Cancel the job first.",
                )

            await self._async_teardownJobResources(
                job_id=job_id,
                expectedStatus=status,
                honorDebugPreservation=False,
            )

            async with self._session_maker() as session:
                try:
                    async with _async_transaction(session):
                        # The debug-hold GC also comes here; if it deletes the
                        # row first, a user's `:delete` answers NOT_FOUND, which
                        # is the true state (the job is gone).
                        result = await session.execute(
                            delete(TabFlowJobs).where(TabFlowJobs.id == job_id)
                        )
                except DBAPIError as exc:
                    logger.exception("DeleteJob failed deleting job row")
                    raise GRPCError(Status.INTERNAL, "Database error while deleting job.") from exc
            # The row is gone (a `CANCEL_PENDING` job's teardown writes no
            # terminal status, so this is its only drop).
            self._dropSyncConnectionIds(job_id)

            if result.rowcount != 1:
                logger.warning(
                    "DeleteJob missing job row during delete",
                    extra=_flowLogAttrs(rowcount=result.rowcount),
                )
                raise GRPCError(Status.NOT_FOUND, "job_id is not found.")
            return str(job_id)

    async def _async_teardownJobResources(
        self,
        *,
        job_id: uuid.UUID,
        expectedStatus: str | None = None,
        finalStatus: str | None = None,
        terminationReason: str | None = None,
        honorDebugPreservation: bool,
    ) -> None:
        """Tear down the persisted and remote resources of a flow job.

        `honorDebugPreservation` distinguishes automatic teardown from an
        explicit request. It is required so that every call site has to decide
        the category, rather than letting this method infer it from
        `finalStatus`/`expectedStatus` or letting a new frameless cleanup path
        inherit a default:

        * `True` (automatic: startup failure, maintenance reconciliation) reads
          the persisted `debug_enabled` flag from the job row and, when it is
          set, still records the final status but skips every destructive step,
          so a developer can inspect the failed job. Reading the persisted flag
          is what makes this work in cleanup paths that lack the StartJob call
          frame (a restarted Flow Server, a maintenance tick, another service
          instance).
        * `False` (explicit `CancelJob` and `DeleteJob`) always destroys. Debug
          mode is not a protection against a deliberate request. Every automatic
          preserve leaves the job `FAILED`, so a `DeleteJob` is what reaches an
          already-preserved job; a `CancelJob` reaches the job only while it is
          still active, before any automatic preserve has happened.
        """
        with _jobLoggingContext(jobId=job_id):
            async with self._session_maker() as session:
                try:
                    row = (
                        await session.execute(
                            select(
                                TabFlowJobs.status,
                                TabFlowJobs.controller_id,
                                TabFlowJobs.debug_enabled,
                                TabFlowJobs.debug_hold_seconds,
                            )
                            .where(TabFlowJobs.id == job_id)
                        )
                    ).one_or_none()
                except DBAPIError:
                    logger.warning("Flow teardown failed reading job row", exc_info=True)
                    return
            if row is None:
                logger.debug("Flow teardown skipping missing job row")
                return

            status, controller_id, debug_enabled, debug_hold_seconds = row
            if expectedStatus is not None and status != expectedStatus:
                logger.debug(
                    "Flow teardown skipping unexpected status=%s expected=%s",
                    status,
                    expectedStatus,
                    extra=_flowLogAttrs(expected_status=expectedStatus, actual_status=status),
                )
                return

            # From here on the job is ending: the rows go, the executors are
            # destroyed, and the terminal status is written. The release side of
            # the launch gate is taken *now*, before the first of those, and held
            # through the `ReleaseJob` at the end. A launch already inside the
            # gate finishes first, so its Pod exists before the Destroy fan-out
            # enumerates the executors -- taking the gate only around the release
            # let an in-flight launch complete after every Destroy had run and
            # leave its Pod behind.
            async with self._async_holdingJobRelease(job_id):
                if honorDebugPreservation and bool(debug_enabled):
                    # Skip every destructive step: clearing controller_id/substrate,
                    # deleting the operator-instance/link/operator rows, destroying
                    # the executors, and tearing down the OpNet controller. The rows
                    # are what a later explicit DeleteJob (or a CancelJob issued
                    # while the job was still active) uses to find the executors, so
                    # deleting them here would strand the preserved resources.
                    preservedExecutorIds = await self._async_loadJobExecutorIds(job_id)
                    # Counted as well as logged: a preserved Deployment holds one of
                    # a small number of operator nodes, so it has to be visible as a
                    # number rather than only as a log line someone has to already
                    # suspect and go looking for.
                    self._kubernetesLaunchMetrics.recordDebugPreservation(
                        preservedExecutors=len(preservedExecutorIds),
                    )
                    logger.info(
                        "Flow teardown preserving resources because debug is enabled "
                        f"preserved_executors={len(preservedExecutorIds)} "
                        f"preserved_controller={controller_id is not None} "
                        f"preserved_executor_ids={[str(eid) for eid in preservedExecutorIds]} "
                        f"debug_hold_seconds={debug_hold_seconds}",
                        extra=_flowLogAttrs(job_status=status, controller_id=controller_id),
                    )
                    # Boundary design 9.2: a finite hold's release time is
                    # written by the FAILED write itself (Maintain's below, or
                    # `_async_markJobFailed` before a StartJob failure gets
                    # here), never by a statement of its own.
                    await self._async_markTeardownFinalStatus(
                        job_id=job_id,
                        expectedStatus=expectedStatus,
                        finalStatus=finalStatus,
                        terminationReason=terminationReason,
                        release_gate_held=True,
                    )
                    return

                controllerReferenceCleared = False
                async with self._session_maker() as session:
                    try:
                        async with _async_transaction(session):
                            update_stmt = update(TabFlowJobs).where(TabFlowJobs.id == job_id)
                            if expectedStatus is not None:
                                update_stmt = update_stmt.where(TabFlowJobs.status == expectedStatus)
                            result = await session.execute(
                                update_stmt.values(
                                    controller_id=None,
                                    substrate=None,
                                    last_action_ts=func.now(),
                                )
                            )
                            controllerReferenceCleared = result.rowcount == 1
                    except DBAPIError:
                        logger.warning(
                            "Flow teardown failed clearing controller reference",
                            exc_info=True,
                        )

                executor_ids = await self._async_loadJobExecutorIds(job_id)

                async with self._session_maker() as session:
                    try:
                        async with _async_transaction(session):
                            operator_subquery = (
                                select(TabDagOperators.id).where(TabDagOperators.flow_job_id == job_id)
                            )
                            await session.execute(
                                delete(TabOperatorInstances).where(
                                    TabOperatorInstances.operator_id.in_(operator_subquery)
                                )
                            )
                            await session.execute(
                                delete(TabDagLinkEgressEndpoints).where(
                                    TabDagLinkEgressEndpoints.flow_job_id == job_id
                                )
                            )
                            await session.execute(delete(TabDagLinks).where(TabDagLinks.flow_job_id == job_id))
                            await session.execute(delete(TabDagOperators).where(TabDagOperators.flow_job_id == job_id))
                            await session.execute(
                                update(TabFlowJobs)
                                .where(TabFlowJobs.id == job_id)
                                .values(last_action_ts=func.now())
                            )
                    except DBAPIError:
                        logger.warning("Flow teardown failed deleting flow resources", exc_info=True)

                destroy_semaphore = asyncio.Semaphore(self._cancelJobDestroyMaxParallelism)
                # Both explicit CancelJob and explicit DeleteJob reach the executor
                # through this one Destroy fan-out, which is what makes the Kubernetes
                # Deployment teardown -- including a job's preserved debug resources --
                # a consequence of the existing cleanup contract rather than a second
                # cleanup path that could disagree with it.
                async def _async_destroyExecutor(executor_id: uuid.UUID) -> None:
                    async with destroy_semaphore:
                        try:
                            response = await self._async_retryCleanupOperation(
                                operationName="FlowServer FlowTeardown Destroy",
                                invocation=lambda executor_id=executor_id: self._executor_control_client.Destroy(
                                    executor_control_service_pb2.DestroyRequest(executor_id=str(executor_id))
                                ),
                            )
                        except GRPCError as exc:
                            if exc.status in (
                                Status.DEADLINE_EXCEEDED,
                                Status.UNAVAILABLE,
                            ):
                                # Metadata outlives a teardown timeout by design, so
                                # this is retryable rather than lost. Only these two
                                # statuses are timeouts; a TypeError is not one, and
                                # counting it as one would make the metric mean
                                # "something went wrong" rather than what it says.
                                self._kubernetesLaunchMetrics.recordDestroyTimeout()
                                logger.warning(
                                    "Flow teardown kubernetes destroy timed out status=%s",
                                    exc.status,
                                    extra=_flowLogAttrs(
                                        executor_id=executor_id,
                                        status=exc.status,
                                    ),
                                )
                            if exc.status != Status.NOT_FOUND:
                                logger.warning(
                                    "Flow teardown executor destroy failed status=%s message=%s",
                                    exc.status,
                                    exc.message,
                                    extra=_flowLogAttrs(
                                        executor_id=executor_id,
                                        status=exc.status,
                                    ),
                                )
                            return
                        except Exception:
                            logger.warning(
                                "Flow teardown executor destroy failed",
                                exc_info=True,
                                extra=_flowLogAttrs(executor_id=executor_id),
                            )
                            return
                        # A Destroy that did not complete does not raise: the
                        # executor reports DESTROY_STATUS_FAILED, which is the
                        # retained-metadata teardown-timeout case and the refusal to
                        # delete an unverified object at a managed name. Treating it
                        # as success would mark the job torn down with a Deployment
                        # possibly still running and a node still held.
                        if (
                            response is not None
                            and getattr(response, "status", None)
                            == executor_control_service_pb2.DESTROY_STATUS_FAILED
                        ):
                            self._kubernetesLaunchMetrics.recordDestroyIncomplete()
                            logger.warning(
                                "Flow teardown executor destroy reported failure; the "
                                "cluster resource may still exist",
                                extra=_flowLogAttrs(executor_id=executor_id),
                            )

                await asyncio.gather(*[_async_destroyExecutor(eid) for eid in executor_ids])

                if controller_id is not None and controllerReferenceCleared:
                    try:
                        await self._async_retryCleanupOperation(
                            operationName="FlowServer FlowTeardown DestroyControllerResources",
                            invocation=lambda: self._opnet_manager_client.DestroyControllerResources(
                                opnet_controller_pb2.OpNetDestroyControllerResourcesRequest(
                                    cluster_id=str(self._cluster_id),
                                    usecase="OPERATORS",
                                    controller_id=str(controller_id),
                                )
                            ),
                        )
                    except Exception:
                        logger.warning(
                            "Flow teardown opnet teardown failed",
                            exc_info=True,
                            extra=_flowLogAttrs(controller_id=controller_id),
                        )
                elif controller_id is not None:
                    logger.warning(
                        "Flow teardown skipping opnet teardown because controller reference was not cleared",
                        extra=_flowLogAttrs(controller_id=controller_id),
                    )

                await self._async_markTeardownFinalStatus(
                    job_id=job_id,
                    expectedStatus=expectedStatus,
                    finalStatus=finalStatus,
                    terminationReason=terminationReason,
                    release_gate_held=True,
                )

    async def _async_loadJobExecutorIds(self, job_id: uuid.UUID) -> list[uuid.UUID]:
        async with self._session_maker() as session:
            try:
                operator_rows = (
                    await session.execute(
                        select(
                            TabOperatorInstances.executor_id,
                            TabDagOperators.id,
                        )
                        .join(
                            TabDagOperators,
                            TabOperatorInstances.operator_id == TabDagOperators.id,
                        )
                        .where(TabDagOperators.flow_job_id == job_id)
                    )
                ).all()
            except DBAPIError:
                logger.warning("Flow teardown failed reading operator instances", exc_info=True)
                return []

        executor_ids: list[uuid.UUID] = []
        for executor_id, _ in operator_rows:
            if executor_id is not None:
                executor_ids.append(executor_id)
        return executor_ids

    async def _async_markTeardownFinalStatus(
        self,
        *,
        job_id: uuid.UUID,
        expectedStatus: str | None,
        finalStatus: str | None,
        terminationReason: str | None,
        release_gate_held: bool,
    ) -> None:
        """Write the terminal status and, for a terminal one, release.

        `release_gate_held` is required rather than defaulted because getting
        it wrong is a deadlock, not a bug that shows up as a wrong answer: the
        gate's lock is a plain `asyncio.Lock`, so re-entering it from inside a
        teardown that already holds it would hang the teardown forever. Both
        call sites are inside `_async_teardownJobResources`, which holds it.

        A FAILED write carries the row's `debug_hold_until` in the same
        statement (`_debugHoldUntilOnFailureExpr`), so a preserved job never
        exists without its release time.
        """
        if finalStatus is None:
            return

        async with self._session_maker() as session:
            try:
                async with _async_transaction(session):
                    update_stmt = update(TabFlowJobs).where(TabFlowJobs.id == job_id)
                    if expectedStatus is not None:
                        update_stmt = update_stmt.where(TabFlowJobs.status == expectedStatus)
                    update_values: dict[str, object] = {
                        "status": finalStatus,
                        "last_action_ts": func.now(),
                    }
                    if terminationReason is not None:
                        update_values["job_termination_reason"] = terminationReason or None
                    if finalStatus == "FAILED":
                        update_values["debug_hold_until"] = _debugHoldUntilOnFailureExpr()
                    await session.execute(update_stmt.values(**update_values))
            except DBAPIError:
                logger.warning(
                    "Flow teardown failed marking final status status=%s",
                    finalStatus,
                    exc_info=True,
                    extra=_flowLogAttrs(status=finalStatus),
                )

        # Every teardown that names a final status ends the job: FINISHED,
        # FAILED and CANCELLED all arrive here, which is why the release hangs
        # off the status write rather than off each caller.
        if finalStatus in _TERMINAL_JOB_STATUSES:
            # Boundary design §11: the job's connection IDs leave memory with
            # the terminal write, so a lookup during the teardown (which still
            # reads the job as running) cannot leave one behind.
            self._dropSyncConnectionIds(job_id)
            if release_gate_held:
                await self._async_releaseJobIdentitiesGated(job_id)
            else:
                await self._async_releaseJobIdentities(job_id)

    async def _async_finalizeCancelledJob(self, job_id: uuid.UUID) -> None:
        await self._async_teardownJobResources(
            job_id=job_id,
            expectedStatus="CANCEL_PENDING",
            finalStatus="CANCELLED",
            honorDebugPreservation=False,
        )

    async def async_createFlowJob(self, job_id: uuid.UUID) -> int:
        mutationLeaseToken = await self._async_tryClaimMutationLease(jobId=job_id)
        if mutationLeaseToken is None:
            return flow_server_pb2.JOB_STATUS_UNKNOWN
        createResult = await self._async_runClaimedCreateFlowJob(
            job_id=job_id,
            mutationLeaseToken=mutationLeaseToken,
        )
        if createResult.outcome == _CreateFlowOutcome.RETRYABLE_ERROR:
            await self._async_makeCreateJobRetryable(
                job_id,
                mutationLeaseToken=mutationLeaseToken,
            )
        return createResult.jobStatus

    async def _async_runClaimedCreateFlowJob(
        self,
        *,
        job_id: uuid.UUID,
        mutationLeaseToken: uuid.UUID,
    ) -> _CreateFlowResult:
        activeToken = _activeMutationLeaseToken.set(mutationLeaseToken)
        try:
            return await self._async_runClaimedCreateFlowJobImpl(
                job_id=job_id,
                mutationLeaseToken=mutationLeaseToken,
            )
        except _MutationLeaseLostError:
            logger.warning("CreateFlowJob lost mutation lease")
            # Boundary design §11: a creation that lost its job keeps none of
            # the connection IDs it may have seeded.
            self._dropSyncConnectionIds(job_id)
            return _CreateFlowResult(
                outcome=_CreateFlowOutcome.CLAIM_LOST,
                jobStatus=flow_server_pb2.JOB_STATUS_UNKNOWN,
            )
        except RuntimeError:
            raise
        except Exception as error:
            logger.exception("CreateFlowJob failed unexpectedly")
            try:
                await self._async_markJobFailed(
                    job_id,
                    reason=str(error).strip() or None,
                )
            except _MutationLeaseLostError:
                self._dropSyncConnectionIds(job_id)
                return _CreateFlowResult(
                    outcome=_CreateFlowOutcome.CLAIM_LOST,
                    jobStatus=flow_server_pb2.JOB_STATUS_UNKNOWN,
                )
            return _CreateFlowResult(
                outcome=_CreateFlowOutcome.FAILED,
                jobStatus=flow_server_pb2.JOB_STATUS_FAILED,
            )
        finally:
            _activeMutationLeaseToken.reset(activeToken)

    async def _async_runClaimedCreateFlowJobImpl(
        self,
        *,
        job_id: uuid.UUID,
        mutationLeaseToken: uuid.UUID,
    ) -> _CreateFlowResult:
        with lumesof_logging.loggingContext(
            **{
                lumesof_logging.LUMESOF_JOB_ID: str(job_id),
            }
        ):
            structuredLogger.info(
                "CreateFlowJob start",
                event="lumeflow.flow.create_flow_job.start",
                attrs=_flowEventAttrs(outcome="start"),
            )
            await self._async_requireMutationLease(
                jobId=job_id,
                mutationLeaseToken=mutationLeaseToken,
            )
            async with self._session_maker() as session:
                try:
                    row = (
                        await session.execute(
                            select(
                                TabFlowJobs.status,
                                TabFlowJobs.controller_id,
                                TabFlowJobs.serialized_dag,
                                TabFlowJobs.contains_loops,
                                TabFlowJobs.app_id,
                                TabFlowJobs.job_type,
                            ).where(TabFlowJobs.id == job_id)
                        )
                    ).one_or_none()
                except DBAPIError:
                    logger.warning("CreateFlowJob database error", exc_info=True)
                    return _CreateFlowResult(
                        outcome=_CreateFlowOutcome.RETRYABLE_ERROR,
                        jobStatus=flow_server_pb2.JOB_STATUS_UNKNOWN,
                    )

            if row is None:
                logger.warning("CreateFlowJob missing job row")
                return _CreateFlowResult(
                    outcome=_CreateFlowOutcome.CLAIM_LOST,
                    jobStatus=flow_server_pb2.JOB_STATUS_UNKNOWN,
                )
            (
                status,
                controller_id,
                serialized_dag,
                contains_loops,
                app_id,
                persisted_job_type,
            ) = row
            if status != "SUBMITTED":
                logger.debug(f"CreateFlowJob skipping non-submitted status={status}")
                return _CreateFlowResult(
                    outcome=_CreateFlowOutcome.NOOP,
                    jobStatus=flow_server_pb2.JOB_STATUS_UNKNOWN,
                )

            structuredLogger.debug(
                "CreateFlowJob claimed",
                event="lumeflow.flow.create_flow_job.claimed",
                attrs=_flowEventAttrs(outcome="success"),
            )
            try:
                dag_bytes = base64.b64decode(serialized_dag.encode("ascii"))
                dag = dag_pb2.Dag()
                dag.ParseFromString(dag_bytes)
                loaded_flow = FlowGraph(dag=dag)
                loaded_flow.validate(allowLoop=loaded_flow.getAllowLoops())
                inferred_job_type = self._inferAndValidateJobType(loaded_flow=loaded_flow)
                structuredLogger.debug(
                    "CreateFlowJob dag validated",
                    event="lumeflow.flow.create_flow_job.dag_validated",
                    attrs=_flowEventAttrs(outcome="success", app_id=app_id),
                )
            except Exception:
                logger.warning("CreateFlowJob failed to parse or validate dag", exc_info=True)
                await self._async_markJobFailed(job_id)
                return _CreateFlowResult(
                    outcome=_CreateFlowOutcome.FAILED,
                    jobStatus=flow_server_pb2.JOB_STATUS_FAILED,
                )

            if persisted_job_type and persisted_job_type != inferred_job_type:
                logger.warning(
                    f"CreateFlowJob job_type mismatch "
                    f"persisted={persisted_job_type} inferred={inferred_job_type}"
                )
                await self._async_markJobFailed(job_id)
                return _CreateFlowResult(
                    outcome=_CreateFlowOutcome.FAILED,
                    jobStatus=flow_server_pb2.JOB_STATUS_FAILED,
                )
            if persisted_job_type != inferred_job_type:
                async with self._session_maker() as session:
                    try:
                        async with _async_transaction(session):
                            await session.execute(
                                update(TabFlowJobs)
                                .where(TabFlowJobs.id == job_id)
                                .values(job_type=inferred_job_type, last_action_ts=func.now())
                            )
                    except DBAPIError:
                        logger.warning(
                            f"CreateFlowJob failed to persist inferred job_type "
                            f"inferred={inferred_job_type}",
                            exc_info=True,
                        )
                        await self._async_markJobFailed(job_id)
                        return _CreateFlowResult(
                            outcome=_CreateFlowOutcome.FAILED,
                            jobStatus=flow_server_pb2.JOB_STATUS_FAILED,
                        )

            await self._async_requireMutationLease(
                jobId=job_id,
                mutationLeaseToken=mutationLeaseToken,
            )

            structuredLogger.info(
                "CreateFlowJob stage begin",
                event="lumeflow.flow.create_flow_job.stage.begin",
                attrs=_flowEventAttrs(outcome="start", stage="CreateFlowJobController"),
            )
            controller_step_status = await self._async_createFlowJobController(job_id)
            if controller_step_status == flow_server_pb2.JOB_STATUS_FAILED:
                structuredLogger.error(
                    "CreateFlowJob stage failed",
                    event="lumeflow.flow.create_flow_job.stage.failed",
                    attrs=_flowEventAttrs(outcome="failure", stage="CreateFlowJobController"),
                )
                return _CreateFlowResult(
                    outcome=_CreateFlowOutcome.FAILED,
                    jobStatus=controller_step_status,
                )
            if controller_step_status == flow_server_pb2.JOB_STATUS_UNKNOWN:
                return _CreateFlowResult(
                    outcome=_CreateFlowOutcome.RETRYABLE_ERROR,
                    jobStatus=flow_server_pb2.JOB_STATUS_UNKNOWN,
                )

            await self._async_requireMutationLease(
                jobId=job_id,
                mutationLeaseToken=mutationLeaseToken,
            )

            structuredLogger.info(
                "CreateFlowJob stage begin",
                event="lumeflow.flow.create_flow_job.stage.begin",
                attrs=_flowEventAttrs(outcome="start", stage="CreateDagOperators"),
            )
            operators_ok = await self._async_createDagOperators(job_id, dag)
            if operators_ok is None:
                return _CreateFlowResult(
                    outcome=_CreateFlowOutcome.RETRYABLE_ERROR,
                    jobStatus=flow_server_pb2.JOB_STATUS_UNKNOWN,
                )
            if not operators_ok:
                structuredLogger.error(
                    "CreateFlowJob stage failed",
                    event="lumeflow.flow.create_flow_job.stage.failed",
                    attrs=_flowEventAttrs(outcome="failure", stage="CreateDagOperators"),
                )
                return _CreateFlowResult(
                    outcome=_CreateFlowOutcome.FAILED,
                    jobStatus=flow_server_pb2.JOB_STATUS_FAILED,
                )

            await self._async_requireMutationLease(
                jobId=job_id,
                mutationLeaseToken=mutationLeaseToken,
            )

            structuredLogger.info(
                "CreateFlowJob stage begin",
                event="lumeflow.flow.create_flow_job.stage.begin",
                attrs=_flowEventAttrs(outcome="start", stage="CreateDagLinks"),
            )
            try:
                links_ok = await self._async_createDagLinks(job_id, dag)
            except Exception:
                structuredLogger.exception(
                    "CreateFlowJob stage exception",
                    event="lumeflow.flow.create_flow_job.stage.exception",
                    attrs=_flowEventAttrs(outcome="failure", stage="CreateDagLinks"),
                )
                await self._async_markJobFailed(job_id)
                return _CreateFlowResult(
                    outcome=_CreateFlowOutcome.FAILED,
                    jobStatus=flow_server_pb2.JOB_STATUS_FAILED,
                )
            if links_ok is None:
                return _CreateFlowResult(
                    outcome=_CreateFlowOutcome.RETRYABLE_ERROR,
                    jobStatus=flow_server_pb2.JOB_STATUS_UNKNOWN,
                )
            if not links_ok:
                structuredLogger.error(
                    "CreateFlowJob stage failed",
                    event="lumeflow.flow.create_flow_job.stage.failed",
                    attrs=_flowEventAttrs(outcome="failure", stage="CreateDagLinks"),
                )
                return _CreateFlowResult(
                    outcome=_CreateFlowOutcome.FAILED,
                    jobStatus=flow_server_pb2.JOB_STATUS_FAILED,
                )

            await self._async_requireMutationLease(
                jobId=job_id,
                mutationLeaseToken=mutationLeaseToken,
            )

            structuredLogger.info(
                "CreateFlowJob stage begin",
                event="lumeflow.flow.create_flow_job.stage.begin",
                attrs=_flowEventAttrs(outcome="start", stage="CreateOperatorInstances"),
            )
            instances_ok = await self._async_createOperatorInstances(job_id, dag)
            if instances_ok is None:
                return _CreateFlowResult(
                    outcome=_CreateFlowOutcome.RETRYABLE_ERROR,
                    jobStatus=flow_server_pb2.JOB_STATUS_UNKNOWN,
                )
            if not instances_ok:
                structuredLogger.error(
                    "CreateFlowJob stage failed",
                    event="lumeflow.flow.create_flow_job.stage.failed",
                    attrs=_flowEventAttrs(outcome="failure", stage="CreateOperatorInstances"),
                )
                return _CreateFlowResult(
                    outcome=_CreateFlowOutcome.FAILED,
                    jobStatus=flow_server_pb2.JOB_STATUS_FAILED,
                )

            completeness_ok = await self._async_verifyCreateMaterializationComplete(job_id)
            if completeness_ok is None:
                return _CreateFlowResult(
                    outcome=_CreateFlowOutcome.RETRYABLE_ERROR,
                    jobStatus=flow_server_pb2.JOB_STATUS_UNKNOWN,
                )
            if not completeness_ok:
                return _CreateFlowResult(
                    outcome=_CreateFlowOutcome.FAILED,
                    jobStatus=flow_server_pb2.JOB_STATUS_FAILED,
                )

            await self._async_requireMutationLease(
                jobId=job_id,
                mutationLeaseToken=mutationLeaseToken,
            )

            structuredLogger.info(
                "CreateFlowJob stage begin",
                event="lumeflow.flow.create_flow_job.stage.begin",
                attrs=_flowEventAttrs(outcome="start", stage="MarkCreated"),
            )
            created_status = await self._async_markJobCreated(job_id)
            if created_status == flow_server_pb2.JOB_STATUS_CREATED:
                return _CreateFlowResult(
                    outcome=_CreateFlowOutcome.CREATED,
                    jobStatus=created_status,
                )
            return _CreateFlowResult(
                outcome=_CreateFlowOutcome.RETRYABLE_ERROR,
                jobStatus=created_status,
            )

    async def _async_markJobFailed(self, job_id: uuid.UUID, *, reason: str | None = None) -> None:
        with _jobLoggingContext(jobId=job_id):
            logger.error(
                "Marking job failed reason=%s",
                reason or "<none>",
                extra=_flowLogAttrs(exception=reason or "<none>"),
            )
            mutationLeaseToken = _activeMutationLeaseToken.get()
            if mutationLeaseToken is not None:
                marked = await self._async_clearMutationLeaseOnTerminalTransition(
                    jobId=job_id,
                    mutationLeaseToken=mutationLeaseToken,
                    terminalStatus="FAILED",
                    reason=reason,
                )
                if not marked:
                    # The job is no longer this creation's to end; whatever it
                    # seeded is dropped with the lease.
                    self._dropSyncConnectionIds(job_id)
                    raise _MutationLeaseLostError(
                        "CreateFlowJob failed to mark FAILED because mutation lease was lost"
                    )
                logger.debug("Marked job failed")
                # Boundary design §11: a failed job's connection IDs leave memory.
                self._dropSyncConnectionIds(job_id)
                await self._async_releaseJobIdentities(job_id)
                return
            async with self._session_maker() as session:
                try:
                    async with _async_transaction(session):
                        update_values: dict[str, object] = {
                            "status": "FAILED",
                            "last_action_ts": func.now(),
                            # Same statement as FAILED, so a finite hold
                            # cannot lose its release time (design 9.2).
                            "debug_hold_until": _debugHoldUntilOnFailureExpr(),
                        }
                        if reason is not None:
                            update_values["job_termination_reason"] = reason or None
                        await session.execute(
                            update(TabFlowJobs)
                            .where(TabFlowJobs.id == job_id)
                            .values(**update_values)
                        )
                    logger.debug("Marked job failed")
                    self._dropSyncConnectionIds(job_id)
                    # Inside the `try`, after the transaction committed. A
                    # FAILED write that did not land leaves a row that is still
                    # live -- something will retry it, or reconciliation will
                    # find it running -- and a live job must keep its
                    # admission: releasing here would drop the identity
                    # references out from under a job that is not over, and the
                    # next launch would land in a namespace the job no longer
                    # holds. A reference that outlives its job is the cheap
                    # mistake, and `ReportLiveJobs` reclaims it within a pass.
                    await self._async_releaseJobIdentities(job_id)
                except DBAPIError:
                    logger.exception("Failed to mark job failed")

    async def _async_handleCreateStageDbError(
        self,
        job_id: uuid.UUID,
        exc: DBAPIError,
        *,
        message: str,
    ) -> bool | None:
        logger.warning(message, exc_info=True)
        if sqldb_utils.isRetryableSerializationError(exc):
            return None
        await self._async_markJobFailed(job_id)
        return False

    async def _async_verifyCreateMaterializationComplete(
        self,
        job_id: uuid.UUID,
    ) -> bool | None:
        async with self._session_maker() as session:
            try:
                operator_rows = (
                    await session.execute(
                        select(
                            TabDagOperators.id,
                            TabDagOperators.name,
                            TabDagOperators.policy,
                        ).where(TabDagOperators.flow_job_id == job_id)
                    )
                ).all()
            except DBAPIError as exc:
                return await self._async_handleCreateStageDbError(
                    job_id,
                    exc,
                    message="CreateFlowJob failed reading operators for completeness check",
                )

        desiredSlotKeys = {
            _LogicalOperatorSlotKey(
                operatorId=operatorId,
                operatorName=operatorName,
                slotIndex=slotIndex,
            )
            for operatorId, operatorName, policyBytes in operator_rows
            for slotIndex in range(self._instanceCountFromPolicyBytes(policyBytes))
        }
        if not desiredSlotKeys:
            return True

        try:
            existingInstances = await self._async_loadMaterializedInstancesForJob(job_id)
        except DBAPIError as exc:
            return await self._async_handleCreateStageDbError(
                job_id,
                exc,
                message="CreateFlowJob failed reading operator instances for completeness check",
            )

        actualSlotKeys = set(existingInstances.keys())
        if actualSlotKeys != desiredSlotKeys:
            logger.warning(
                "CreateFlowJob materialization incomplete desired_slots=%s actual_slots=%s",
                len(desiredSlotKeys),
                len(actualSlotKeys),
            )
            return None

        for materializedInstance in existingInstances.values():
            if materializedInstance.nodeId is None or materializedInstance.executorId is None:
                logger.warning(
                    "CreateFlowJob materialization incomplete for slot "
                    "operator_name=%s slot_index=%s node_id=%s executor_id=%s",
                    materializedInstance.slotKey.operatorName,
                    materializedInstance.slotKey.slotIndex,
                    materializedInstance.nodeId,
                    materializedInstance.executorId,
                )
                return None
        return True

    async def _async_markJobCreated(self, job_id: uuid.UUID) -> int:
        with _jobLoggingContext(jobId=job_id):
            mutationLeaseToken = _activeMutationLeaseToken.get()
            if mutationLeaseToken is not None:
                marked = await self._async_clearMutationLeaseOnTerminalTransition(
                    jobId=job_id,
                    mutationLeaseToken=mutationLeaseToken,
                    terminalStatus="CREATED",
                )
                if not marked:
                    raise _MutationLeaseLostError(
                        "CreateFlowJob failed to mark CREATED because mutation lease was lost"
                    )
                return flow_server_pb2.JOB_STATUS_CREATED
            async with self._session_maker() as session:
                try:
                    async with _async_transaction(session):
                        result = await session.execute(
                            update(TabFlowJobs)
                            .where(
                                (TabFlowJobs.id == job_id)
                                & (TabFlowJobs.status == "SUBMITTED")
                            )
                            .values(status="CREATED", last_action_ts=func.now())
                        )
                except DBAPIError:
                    logger.warning("CreateFlowJob failed to mark job created", exc_info=True)
                    return flow_server_pb2.JOB_STATUS_UNKNOWN

            if result.rowcount == 1:
                return flow_server_pb2.JOB_STATUS_CREATED
            return await self._async_getJobStatus(job_id)

    async def _async_createFlowJobController(self, job_id: uuid.UUID) -> int:
        async with self._session_maker() as session:
            try:
                row = (
                    await session.execute(
                        select(TabFlowJobs.controller_id).where(TabFlowJobs.id == job_id)
                    )
                ).one_or_none()
            except DBAPIError:
                logger.warning("CreateFlowJobController database error", exc_info=True)
                return flow_server_pb2.JOB_STATUS_UNKNOWN

        if row is None:
            logger.warning("CreateFlowJobController missing job row")
            return flow_server_pb2.JOB_STATUS_UNKNOWN

        (controller_id,) = row
        if controller_id is not None:
            logger.debug(f"CreateFlowJobController reusing existing controller controller_id={controller_id}")
            return flow_server_pb2.JOB_STATUS_CREATED

        if self._opnet_manager_client is None:
            logger.warning("CreateFlowJobController missing opnet manager client")
            await self._async_markJobFailed(job_id)
            return flow_server_pb2.JOB_STATUS_FAILED

        controller_name = f"contoller-{str(job_id)}"
        create_request = opnet_controller_pb2.OpNetCreateControllerRequest(
            cluster_id=str(self._cluster_id),
            usecase="OPERATORS",
            name=controller_name,
        )
        try:
            response = await self._dependencyRetry.async_retryUntilReady(
                operationName="FlowServer CreateFlowJobController CreateController",
                invocation=lambda: self._opnet_manager_client.CreateController(create_request),
            )
        except RetryDeadlineExceededError:
            logger.warning(
                "CreateFlowJobController opnet manager not ready before deadline",
                exc_info=True,
            )
            await self._async_markJobFailed(job_id)
            return flow_server_pb2.JOB_STATUS_FAILED
        except Exception:
            logger.warning("CreateFlowJobController failed to create controller", exc_info=True)
            await self._async_markJobFailed(job_id)
            return flow_server_pb2.JOB_STATUS_FAILED

        try:
            controller_id = uuid.UUID(response.controller_id)
        except Exception:
            logger.warning(
                f"CreateFlowJobController returned invalid controller id "
                f"value={getattr(response, 'controller_id', None)}",
                exc_info=True,
            )
            await self._async_markJobFailed(job_id)
            return flow_server_pb2.JOB_STATUS_FAILED
        substrate = response.substrate.strip() or None
        logger.debug(f"CreateFlowJobController created controller controller_id={controller_id}")
        await self._async_refreshActiveMutationLease(jobId=job_id)

        async with self._session_maker() as session:
            try:
                async with _async_transaction(session):
                    result = await session.execute(
                        update(TabFlowJobs)
                        .where(
                            (TabFlowJobs.id == job_id)
                            & (TabFlowJobs.controller_id.is_(None))
                            & (TabFlowJobs.status == "SUBMITTED")
                        )
                        .values(
                            controller_id=controller_id,
                            substrate=substrate,
                            last_action_ts=func.now(),
                        )
                    )
                    if result.rowcount != 1:
                        logger.warning(f"CreateFlowJobController final update affected {result.rowcount} rows")
                        return await self._async_checkControllerCreated(job_id)
            except DBAPIError:
                logger.warning("CreateFlowJobController failed to persist controller", exc_info=True)
                return flow_server_pb2.JOB_STATUS_UNKNOWN

        logger.info(f"CreateFlowJobController updated job controller_id={controller_id}")
        return flow_server_pb2.JOB_STATUS_CREATED

    async def _async_createDagOperators(self, job_id: uuid.UUID, dag: dag_pb2.Dag) -> bool | None:
        async with self._session_maker() as session:
            try:
                async with _async_transaction(session):
                    await session.execute(
                        update(TabFlowJobs)
                        .where(TabFlowJobs.id == job_id)
                        .values(last_action_ts=func.now())
                    )
                    row = (
                        await session.execute(
                            select(TabFlowJobs.id).where(TabFlowJobs.id == job_id)
                        )
                    ).one_or_none()
            except DBAPIError as exc:
                return await self._async_handleCreateStageDbError(
                    job_id,
                    exc,
                    message="CreateDagOperators database error",
                )

        if row is None:
            logger.warning("CreateDagOperators missing job row")
            return True

        desired = []
        for op in dag.operators:
            if not op.name:
                logger.warning("CreateDagOperators missing operator name")
                await self._async_markJobFailed(job_id)
                return False
            if not op.image_url:
                logger.warning(f"CreateDagOperators missing operator image_url name={op.name}")
                await self._async_markJobFailed(job_id)
                return False
            policy_bytes = self._serializeOperatorInstancePolicy(op)
            desired.append(
                {
                    "flow_job_id": job_id,
                    "name": op.name,
                    "image_url": op.image_url,
                    "is_entry_point": False,  # dag_ingress on Dag is the source of truth; column retained for schema compat
                    "info": None,
                    "serialized_operator": op.SerializeToString(),
                    "policy": policy_bytes,
                }
            )

        async with self._session_maker() as session:
            try:
                existing_rows = (
                    await session.execute(
                        select(TabDagOperators.name).where(TabDagOperators.flow_job_id == job_id)
                    )
                ).all()
            except DBAPIError as exc:
                return await self._async_handleCreateStageDbError(
                    job_id,
                    exc,
                    message="CreateDagOperators failed reading existing operators",
                )

        existing = {name for (name,) in existing_rows}
        missing = [item for item in desired if item["name"] not in existing]
        if missing:
            async def _async_persist(batch):
                async with self._session_maker() as session:
                    async with _async_transaction(session):
                        await session.execute(insert(TabDagOperators), batch)

            try:
                _, failures = await sqldb_utils.async_partitionOnIntegrityErrors(
                    missing,
                    _async_persist,
                    reason_fn=lambda exc: str(exc.orig),
                )
            except DBAPIError as exc:
                return await self._async_handleCreateStageDbError(
                    job_id,
                    exc,
                    message="CreateDagOperators failed inserting operators",
                )
            if failures:
                logger.debug(f"CreateDagOperators ignored {len(failures)} operator insert failures")

        async with self._session_maker() as session:
            try:
                async with _async_transaction(session):
                    await session.execute(
                        update(TabFlowJobs)
                        .where(TabFlowJobs.id == job_id)
                        .values(last_action_ts=func.now())
                    )
            except DBAPIError as exc:
                return await self._async_handleCreateStageDbError(
                    job_id,
                    exc,
                    message="CreateDagOperators failed to update last_action_ts",
                )

        logger.info(f"CreateDagOperators completed missing={len(missing)}")
        return True

    def _serializeOperatorInstancePolicy(self, operator: dag_pb2.Operator) -> bytes:
        policy = dag_pb2.OperatorInstancePolicy(
            num_min_instances=1,
            num_max_instances=1,
        )
        policy.MergeFrom(operator.instance_policy)
        return policy.SerializeToString()

    def _instanceCountFromPolicyBytes(self, policy_bytes: bytes | memoryview | None) -> int:
        if not policy_bytes:
            return 1
        if isinstance(policy_bytes, memoryview):
            policy_bytes = bytes(policy_bytes)
        policy = dag_pb2.OperatorInstancePolicy()
        try:
            policy.ParseFromString(policy_bytes)
        except Exception:
            return 1
        if policy.num_min_instances <= 0:
            return 1
        return int(policy.num_min_instances)

    def _buildLogicalInstanceName(self, operatorName: str, slotIndex: int) -> str:
        return f"{operatorName}-{slotIndex}"

    def _buildPhysicalAttemptName(self, operatorName: str, slotIndex: int, attempt: int) -> str:
        return f"{self._buildLogicalInstanceName(operatorName, slotIndex)}-attempt-{attempt}"

    async def _async_loadMaterializedInstancesForJob(
        self,
        jobId: uuid.UUID,
    ) -> dict[_LogicalOperatorSlotKey, _MaterializedLogicalInstance]:
        async with self._session_maker() as session:
            rows = (
                await session.execute(
                    select(
                        TabDagOperators.id,
                        TabDagOperators.name,
                        TabOperatorInstances.slot_index,
                        TabOperatorInstances.attempt,
                        TabOperatorInstances.state,
                        TabOperatorInstances.node_id,
                        TabOperatorInstances.executor_id,
                        TabNodes.name,
                    )
                    .join(
                        TabOperatorInstances,
                        TabOperatorInstances.operator_id == TabDagOperators.id,
                    )
                    .join(TabNodes, TabNodes.id == TabOperatorInstances.node_id)
                    .where(TabDagOperators.flow_job_id == jobId)
                    .order_by(TabDagOperators.name.asc(), TabOperatorInstances.slot_index.asc())
                )
            ).all()

        instancesByKey: dict[_LogicalOperatorSlotKey, _MaterializedLogicalInstance] = {}
        for (
            operatorId,
            operatorName,
            slotIndex,
            attempt,
            state,
            nodeId,
            executorId,
            physicalName,
        ) in rows:
            slotKey = _LogicalOperatorSlotKey(
                operatorId=operatorId,
                operatorName=operatorName,
                slotIndex=int(slotIndex),
            )
            instancesByKey[slotKey] = _MaterializedLogicalInstance(
                slotKey=slotKey,
                attempt=int(attempt),
                state=(state or "").strip(),
                nodeId=nodeId,
                executorId=executorId,
                physicalName=physicalName,
            )
        return instancesByKey

    async def _async_persistMaterializedLogicalInstance(
        self,
        materializedInstance: _MaterializedLogicalInstance,
    ) -> None:
        async with self._session_maker() as session:
            async with _async_transaction(session):
                result = await session.execute(
                    update(TabOperatorInstances)
                    .where(
                        (TabOperatorInstances.operator_id == materializedInstance.slotKey.operatorId)
                        & (TabOperatorInstances.slot_index == materializedInstance.slotKey.slotIndex)
                    )
                    .values(
                        attempt=materializedInstance.attempt,
                        state=materializedInstance.state,
                        node_id=materializedInstance.nodeId,
                        executor_id=materializedInstance.executorId,
                    )
                )
                if result.rowcount == 0:
                    try:
                        await session.execute(
                            insert(TabOperatorInstances).values(
                                operator_id=materializedInstance.slotKey.operatorId,
                                slot_index=materializedInstance.slotKey.slotIndex,
                                attempt=materializedInstance.attempt,
                                state=materializedInstance.state,
                                node_id=materializedInstance.nodeId,
                                executor_id=materializedInstance.executorId,
                            )
                        )
                    except IntegrityError as exc:
                        reason = str(exc.orig) if getattr(exc, "orig", None) else str(exc)
                        if "tab_operator_instances_node_id_uk" not in reason:
                            raise

    async def _async_buildDesiredSpecForMaterializedInstance(
        self,
        *,
        materializedInstance: _MaterializedLogicalInstance,
        kvStores: tuple[str, ...],
        nextAttempt: int | None = None,
    ) -> _DesiredLogicalInstanceSpec:
        async with self._session_maker() as session:
            controllerId = (
                await session.execute(
                    select(TabNodes.controller_id).where(TabNodes.id == materializedInstance.nodeId)
                )
            ).scalar_one()
            portRows = (
                await session.execute(
                    select(
                        TabPorts.name,
                        TabPorts.kind,
                        TabPorts.payload_type,
                        JoinPortLinkBindings.c.link_id,
                    )
                    .select_from(
                        TabPorts.__table__.outerjoin(
                            JoinPortLinkBindings,
                            TabPorts.id == JoinPortLinkBindings.c.port_id,
                        )
                    )
                    .where(TabPorts.node_id == materializedInstance.nodeId)
                    .order_by(TabPorts.name.asc())
                )
            ).all()

        portSpecs = tuple(
            opnet_controller_pb2.OpNetPortCreateSpec(
                name=portName,
                kind=portKind,
                payload_type=bytes(payloadType) if isinstance(payloadType, memoryview) else payloadType,
                link_id=str(linkId) if linkId is not None else "",
            )
            for portName, portKind, payloadType, linkId in portRows
        )
        return _DesiredLogicalInstanceSpec(
            slotKey=materializedInstance.slotKey,
            controllerId=controllerId,
            attempt=nextAttempt if nextAttempt is not None else materializedInstance.attempt,
            portSpecs=portSpecs,
            kvStores=kvStores,
        )

    async def _async_createExecutorForMaterializedLogicalInstance(
        self,
        *,
        jobId: uuid.UUID,
        loggingAppId: str,
        materializedInstance: _MaterializedLogicalInstance,
    ) -> _MaterializedLogicalInstance:
        createRequest = executor_control_service_pb2.CreateRequest(
            executor_name=materializedInstance.physicalName,
            job_id=str(jobId),
            runtime_identity=executor_control_service_pb2.OperatorRuntimeIdentity(
                operator_name=materializedInstance.slotKey.operatorName,
                instance_id=str(materializedInstance.nodeId),
                logging_app_id=loggingAppId,
            ),
        )
        try:
            response = await self._dependencyRetry.async_retryUntilReady(
                operationName="FlowServer CreateOperatorInstances CreateExecutor",
                invocation=lambda request=createRequest: self._executor_control_client.Create(request),
            )
        except RetryDeadlineExceededError as exc:
            raise RuntimeError(
                "executor control not ready before deadline "
                f"operator_id={materializedInstance.slotKey.operatorId}"
            ) from exc
        except Exception as exc:
            raise RuntimeError(
                "failed to create executor "
                f"operator_id={materializedInstance.slotKey.operatorId}: {exc}"
            ) from exc
        if not response.executor_id:
            raise RuntimeError(
                "CreateOperatorInstances missing executor id "
                f"operator_id={materializedInstance.slotKey.operatorId}"
            )
        try:
            executorId = uuid.UUID(response.executor_id)
        except Exception as exc:
            raise RuntimeError(
                f"invalid executor id executor_id={response.executor_id}"
            ) from exc
        persistedInstance = _MaterializedLogicalInstance(
            slotKey=materializedInstance.slotKey,
            attempt=materializedInstance.attempt,
            state="READY_TO_LAUNCH",
            nodeId=materializedInstance.nodeId,
            executorId=executorId,
            physicalName=materializedInstance.physicalName,
            # Carried in memory to this instance's launch; the persist below
            # writes the row's columns and nothing of this.
            nodeBindToken=materializedInstance.nodeBindToken,
        )
        try:
            await self._async_persistMaterializedLogicalInstance(persistedInstance)
        except Exception:
            # The executor exists and the row that would let anything find it
            # again does not. The caller's own cleanup deletes the node it
            # created but knows nothing about this executor -- it never got an
            # id back -- so unless it is destroyed here it is destroyed by
            # nobody. The live case is a replacement raced by the job's own
            # teardown: the teardown deleted the operator and node rows, so the
            # insert fails on a foreign key with a running executor already
            # created.
            await self._async_destroyOrphanedExecutor(
                executorId=executorId,
                materializedInstance=persistedInstance,
            )
            raise
        return persistedInstance

    async def _async_destroyOrphanedExecutor(
        self,
        *,
        executorId: uuid.UUID,
        materializedInstance: _MaterializedLogicalInstance,
    ) -> None:
        """Destroy the orphan, and finish doing it even if cancelled.

        Same reasoning as `_async_spinDownReleasedReplacement`: this runs from
        an `except` on the way out of a launch, the fan-out cancels its
        siblings as soon as one of them raises, and the executor being
        destroyed here is by construction one no row names. A cancellation
        mid-flight leaks it permanently.
        """
        await _async_completeThroughCancellation(
            self._async_destroyOrphanedExecutorUnit(
                executorId=executorId,
                materializedInstance=materializedInstance,
            ),
            description=(
                f"cleanup of an orphaned executor executor_id={executorId} "
                f"operator_name={materializedInstance.slotKey.operatorName} "
                f"attempt={materializedInstance.attempt}"
            ),
            deferralSeconds=self._cleanupCancellationDeferralSeconds,
            retain=self._detachedCleanups,
        )

    async def _async_destroyOrphanedExecutorUnit(
        self,
        *,
        executorId: uuid.UUID,
        materializedInstance: _MaterializedLogicalInstance,
    ) -> None:
        """Best-effort Destroy of an executor no row will ever name.

        The persist raised, but "raised" is not the same as "did not commit".
        A connection-class failure at COMMIT -- the class
        `isRetryableSerializationError` exists for -- can surface as an
        exception on a transaction the database went on to apply, and then the
        instance row *does* name this executor. Destroying it there is the worst
        outcome available: the retry sees a materialized row, skips the backfill
        that would create a replacement, and the fan-out launches an executor
        that no longer exists.

        So the row is re-read in a fresh transaction first, and the Destroy is
        skipped when it names this executor. If the re-read itself fails, the
        executor is *not* destroyed either: leaking one is recoverable -- the
        orphan sweep collects it -- while destroying a referenced one is not.
        Both refusals log at WARNING, because a leak nobody hears about is how a
        cluster quietly fills up.
        """
        try:
            namedExecutorId = await self._async_readInstanceExecutorId(
                slotKey=materializedInstance.slotKey
            )
        except Exception:
            logger.warning(
                "executor cleanup skipped: its instance row could not be "
                "re-read, so whether the row names this executor is unknown "
                f"executor_id={executorId} "
                f"operator_name={materializedInstance.slotKey.operatorName} "
                f"attempt={materializedInstance.attempt}",
                exc_info=True,
                extra=_flowLogAttrs(
                    executor_id=executorId,
                    node_id=materializedInstance.nodeId,
                    operator_name=materializedInstance.slotKey.operatorName,
                ),
            )
            return
        if namedExecutorId == executorId:
            logger.warning(
                "executor cleanup skipped: the persist reported a failure but "
                "the committed instance row names this executor "
                f"executor_id={executorId} "
                f"operator_name={materializedInstance.slotKey.operatorName} "
                f"attempt={materializedInstance.attempt}",
                extra=_flowLogAttrs(
                    executor_id=executorId,
                    node_id=materializedInstance.nodeId,
                    operator_name=materializedInstance.slotKey.operatorName,
                ),
            )
            return
        try:
            await self._async_retryCleanupOperation(
                operationName="FlowServer CreateOperatorInstances CleanupExecutor",
                invocation=lambda: self._executor_control_client.Destroy(
                    executor_control_service_pb2.DestroyRequest(
                        executor_id=str(executorId)
                    )
                ),
            )
        except Exception:
            logger.warning(
                "executor cleanup failed after its instance row could not be "
                f"persisted executor_id={executorId} "
                f"operator_name={materializedInstance.slotKey.operatorName} "
                f"attempt={materializedInstance.attempt}",
                exc_info=True,
                extra=_flowLogAttrs(
                    executor_id=executorId,
                    node_id=materializedInstance.nodeId,
                    operator_name=materializedInstance.slotKey.operatorName,
                ),
            )

    async def _async_readInstanceExecutorId(
        self,
        *,
        slotKey: _LogicalOperatorSlotKey,
    ) -> uuid.UUID | None:
        """The executor id the instance row names now, in a fresh transaction.

        Fresh deliberately: the session the failed persist used is in whatever
        state the failure left it, and the question being asked is what the
        *database* committed, not what that session believed. `None` means no
        row, or a row that names no executor.
        """
        async with self._session_maker() as session:
            async with _async_transaction(session):
                return (
                    await session.execute(
                        select(TabOperatorInstances.executor_id).where(
                            (TabOperatorInstances.operator_id == slotKey.operatorId)
                            & (TabOperatorInstances.slot_index == slotKey.slotIndex)
                        )
                    )
                ).scalar_one_or_none()

    async def _async_spinUpLogicalInstance(
        self,
        *,
        jobId: uuid.UUID,
        loggingAppId: str,
        desiredInstance: _DesiredLogicalInstanceSpec,
    ) -> _MaterializedLogicalInstance:
        physicalName = self._buildPhysicalAttemptName(
            desiredInstance.slotKey.operatorName,
            desiredInstance.slotKey.slotIndex,
            desiredInstance.attempt,
        )
        createNodeRequest = opnet_controller_pb2.OpNetCreateNodesRequest(
            cluster_id=str(self._cluster_id),
            usecase="OPERATORS",
        )
        node = createNodeRequest.nodes.add(
            controller_id=str(desiredInstance.controllerId),
            name=physicalName,
            logical_operator_name=desiredInstance.slotKey.operatorName,
            kv_stores=desiredInstance.kvStores,
        )
        for portSpec in desiredInstance.portSpecs:
            node.ports.add(
                name=portSpec.name,
                kind=portSpec.kind,
                payload_type=portSpec.payload_type,
                link_id=portSpec.link_id,
            )

        response = await self._dependencyRetry.async_retryUntilReady(
            operationName="FlowServer CreateOperatorInstances CreateNodes",
            invocation=lambda request=createNodeRequest: self._opnet_manager_client.CreateNodes(request),
        )
        if len(response.node_ids) != 1:
            raise RuntimeError(
                "CreateOperatorInstances node count mismatch "
                f"slot={desiredInstance.slotKey.operatorName}[{desiredInstance.slotKey.slotIndex}]"
            )
        try:
            nodeId = uuid.UUID(response.node_ids[0])
        except Exception as exc:
            raise RuntimeError(
                f"CreateOperatorInstances invalid node id node_id={response.node_ids[0]}"
            ) from exc

        emptyMaterialization = _MaterializedLogicalInstance(
            slotKey=desiredInstance.slotKey,
            attempt=desiredInstance.attempt,
            state="READY_TO_LAUNCH",
            nodeId=nodeId,
            executorId=None,
            physicalName=physicalName,
            nodeBindToken=next(
                (
                    entry.node_bind_token
                    for entry in response.node_bind_tokens
                    if entry.node_id == response.node_ids[0]
                ),
                "",
            ),
        )
        try:
            return await self._async_createExecutorForMaterializedLogicalInstance(
                jobId=jobId,
                loggingAppId=loggingAppId,
                materializedInstance=emptyMaterialization,
            )
        except Exception:
            try:
                await self._async_retryCleanupOperation(
                    operationName="FlowServer CreateOperatorInstances CleanupNode",
                    invocation=lambda: self._opnet_manager_client.DeleteNodes(
                        opnet_controller_pb2.OpNetDeleteNodesRequest(
                            cluster_id=str(self._cluster_id),
                            usecase="OPERATORS",
                            node_ids=[str(nodeId)],
                        )
                    ),
                )
            except Exception:
                logger.warning(
                    "CreateOperatorInstances cleanup failed after executor create error",
                    exc_info=True,
                    extra=_flowLogAttrs(node_id=nodeId),
                )
            raise

    async def _async_spinDownLogicalInstance(
        self,
        *,
        materializedInstance: _MaterializedLogicalInstance,
        tolerateMissingResources: bool = True,
        executorDestroySemaphore: asyncio.Semaphore | None = None,
        nodeDeleteSemaphore: asyncio.Semaphore | None = None,
        persistDeletingRow: bool = True,
    ) -> _LogicalInstanceTeardownResult:
        """Destroy one logical instance's executor and node.

        The `DELETING` row is written first so a Flow Server that dies midway
        leaves a row that says what it was doing. `persistDeletingRow=False`
        turns that off for the one caller that cannot write it: after a job's
        teardown the operator rows are gone (`tab_operator_instances` is a
        child of `tab_dag_operators`), so persisting would raise a foreign-key
        error and the executor and node it was about to destroy would leak.
        """
        deletingInstance = _MaterializedLogicalInstance(
            slotKey=materializedInstance.slotKey,
            attempt=materializedInstance.attempt,
            state="DELETING",
            nodeId=materializedInstance.nodeId,
            executorId=materializedInstance.executorId,
            physicalName=materializedInstance.physicalName,
        )
        if persistDeletingRow:
            await self._async_persistMaterializedLogicalInstance(deletingInstance)
        cleanupWarnings: list[str] = []

        async def _async_destroyExecutor() -> bool:
            if deletingInstance.executorId is None:
                return False

            async def _async_doDestroy() -> bool:
                try:
                    await self._async_retryCleanupOperation(
                        operationName="FlowServer SpinDownLogicalInstance DestroyExecutor",
                        invocation=lambda: self._executor_control_client.Destroy(
                            executor_control_service_pb2.DestroyRequest(
                                executor_id=str(deletingInstance.executorId)
                            )
                        ),
                    )
                except GRPCError as exc:
                    if tolerateMissingResources and exc.status == Status.NOT_FOUND:
                        return False
                    warning = (
                        "executor destroy best-effort cleanup failed "
                        f"executor_id={deletingInstance.executorId} "
                        f"status={exc.status.name} message={exc.message or ''}"
                    )
                    cleanupWarnings.append(warning)
                    logger.warning(
                        warning,
                        extra=_flowLogAttrs(
                            executor_id=deletingInstance.executorId,
                            node_id=deletingInstance.nodeId,
                            operator_name=deletingInstance.slotKey.operatorName,
                            status=exc.status,
                        ),
                    )
                    return False
                except Exception:
                    warning = (
                        "executor destroy best-effort cleanup failed "
                        f"executor_id={deletingInstance.executorId}"
                    )
                    cleanupWarnings.append(warning)
                    logger.warning(
                        warning,
                        exc_info=True,
                        extra=_flowLogAttrs(
                            executor_id=deletingInstance.executorId,
                            node_id=deletingInstance.nodeId,
                            operator_name=deletingInstance.slotKey.operatorName,
                        ),
                    )
                    return False
                return True

            if executorDestroySemaphore is None:
                return await _async_doDestroy()
            async with executorDestroySemaphore:
                return await _async_doDestroy()

        async def _async_deleteNode() -> bool:
            async def _async_doDelete() -> bool:
                try:
                    await self._async_retryCleanupOperation(
                        operationName="FlowServer SpinDownLogicalInstance DeleteNodes",
                        invocation=lambda: self._opnet_manager_client.DeleteNodes(
                            opnet_controller_pb2.OpNetDeleteNodesRequest(
                                cluster_id=str(self._cluster_id),
                                usecase="OPERATORS",
                                node_ids=[str(deletingInstance.nodeId)],
                            )
                        ),
                    )
                except GRPCError as exc:
                    if tolerateMissingResources and exc.status == Status.NOT_FOUND:
                        return False
                    warning = (
                        "node delete best-effort cleanup failed "
                        f"node_id={deletingInstance.nodeId} "
                        f"status={exc.status.name} message={exc.message or ''}"
                    )
                    cleanupWarnings.append(warning)
                    logger.warning(
                        warning,
                        extra=_flowLogAttrs(
                            executor_id=deletingInstance.executorId,
                            node_id=deletingInstance.nodeId,
                            operator_name=deletingInstance.slotKey.operatorName,
                            status=exc.status,
                        ),
                    )
                    return False
                except Exception:
                    warning = (
                        "node delete best-effort cleanup failed "
                        f"node_id={deletingInstance.nodeId}"
                    )
                    cleanupWarnings.append(warning)
                    logger.warning(
                        warning,
                        exc_info=True,
                        extra=_flowLogAttrs(
                            executor_id=deletingInstance.executorId,
                            node_id=deletingInstance.nodeId,
                            operator_name=deletingInstance.slotKey.operatorName,
                        ),
                    )
                    return False
                return True

            if nodeDeleteSemaphore is None:
                return await _async_doDelete()
            async with nodeDeleteSemaphore:
                return await _async_doDelete()

        executorDestroyed, nodeDeleted = await asyncio.gather(
            _async_destroyExecutor(),
            _async_deleteNode(),
        )
        return _LogicalInstanceTeardownResult(
            instance=deletingInstance,
            executorDestroyed=executorDestroyed,
            nodeDeleted=nodeDeleted,
            cleanupWarnings=tuple(cleanupWarnings),
        )

    async def _async_spinDownReleasedReplacement(
        self,
        *,
        replacementInstance: _MaterializedLogicalInstance,
        executorDestroySemaphore: asyncio.Semaphore | None,
        nodeDeleteSemaphore: asyncio.Semaphore | None,
    ) -> None:
        """Spin the replacement down, and finish doing it even if cancelled.

        The caller is unwinding with a `_JobReleasedError`, and the fan-out
        cancels its sibling launch tasks the moment any one of them raises. So
        the ordinary case is two operators refused by the same release: the
        first to reach the fan-out cancels the second *while* it is in the
        middle of this spin-down, and a cancellation here loses the only two
        resources in the cluster that nothing else can find -- the job's
        teardown enumerated its instances before this replacement existed, and
        the replacement's own row is gone with the operator rows it hung off.

        `_async_completeThroughCancellation` is what closes that: the work runs
        as a shielded task and is awaited to completion before the cancellation
        is re-raised. The destroy and the node delete carry no deadlines of
        their own, so that wait is bounded by
        `cleanupCancellationDeferralSeconds`; past it the spin-down continues
        detached and the cancellation proceeds.
        """
        await _async_completeThroughCancellation(
            self._async_spinDownReleasedReplacementUnit(
                replacementInstance=replacementInstance,
                executorDestroySemaphore=executorDestroySemaphore,
                nodeDeleteSemaphore=nodeDeleteSemaphore,
            ),
            description=(
                f"spin-down of a released job's replacement instance "
                f"operator_name={replacementInstance.slotKey.operatorName} "
                f"attempt={replacementInstance.attempt}"
            ),
            deferralSeconds=self._cleanupCancellationDeferralSeconds,
            retain=self._detachedCleanups,
        )

    async def _async_spinDownReleasedReplacementUnit(
        self,
        *,
        replacementInstance: _MaterializedLogicalInstance,
        executorDestroySemaphore: asyncio.Semaphore | None,
        nodeDeleteSemaphore: asyncio.Semaphore | None,
    ) -> None:
        """Destroy a replacement instance the job's teardown never saw.

        No row is written on the way: this runs *after* the job's teardown, and
        that teardown deleted the job's `tab_dag_operators` rows, which the
        operator-instance rows hang off. Persisting a `DELETING` row first --
        the way every other spin-down does -- raises a foreign-key error before
        a single Destroy is sent, and the whole point of this path is that the
        replacement executor and node are the two resources nothing else will
        ever clean up. So the row is skipped and the resources are destroyed
        directly.

        Best effort, and it must not raise: the caller is on its way out with a
        `_JobReleasedError`, which the fan-out turns into a
        `FAILED_PRECONDITION` for the starter. Replacing that with whatever
        went wrong while cleaning up would tell the caller the wrong thing
        about a job that is already over.
        """
        try:
            teardownResult = await self._async_spinDownLogicalInstance(
                materializedInstance=replacementInstance,
                executorDestroySemaphore=executorDestroySemaphore,
                nodeDeleteSemaphore=nodeDeleteSemaphore,
                persistDeletingRow=False,
            )
            warnings = teardownResult.cleanupWarnings
        except Exception:
            logger.warning(
                "spin-down of a released job's replacement instance failed "
                f"operator_name={replacementInstance.slotKey.operatorName} "
                f"attempt={replacementInstance.attempt}",
                exc_info=True,
                extra=_flowLogAttrs(
                    executor_id=replacementInstance.executorId,
                    node_id=replacementInstance.nodeId,
                    operator_name=replacementInstance.slotKey.operatorName,
                ),
            )
            return
        logger.info(
            "spun down the replacement instance of a released job "
            f"operator_name={replacementInstance.slotKey.operatorName} "
            f"attempt={replacementInstance.attempt} "
            f"warning_count={len(warnings)}",
            extra=_flowLogAttrs(
                executor_id=replacementInstance.executorId,
                node_id=replacementInstance.nodeId,
                operator_name=replacementInstance.slotKey.operatorName,
            ),
        )

    async def _async_replaceLogicalInstance(
        self,
        *,
        jobId: uuid.UUID,
        loggingAppId: str,
        desiredInstance: _DesiredLogicalInstanceSpec,
        materializedInstance: _MaterializedLogicalInstance,
        tolerateMissingResources: bool = True,
        executorDestroySemaphore: asyncio.Semaphore | None = None,
        nodeDeleteSemaphore: asyncio.Semaphore | None = None,
    ) -> _LogicalInstanceReplacementResult:
        """Destroy a slot's physical instance and build it again, atomically.

        The three steps -- persist `DELETING` with the old ids, destroy them,
        spin a replacement up over the same row -- are one unit, and the row is
        inconsistent with reality in the middle of it: it names an executor
        that is being or has been destroyed. Cancellation is real here, because
        the launch fan-out cancels its sibling tasks the moment one of them
        fails, and `StartJob` is a handler whose task dies with the RPC. A
        cancellation landing between the persist and the spin-up leaves the
        slot in `DELETING` pointing at a destroyed executor.

        `asyncio.shield` is what closes that window: the unit runs to
        completion even when the awaiting task is cancelled, so the row that
        outlives the cancellation is either the old instance or a whole new
        one, never a half of either. The cancellation still propagates to the
        caller -- shield does not swallow it -- it just does not stop the work
        already in flight.

        A killed process or a lost database connection between the persist and
        the spin-up leaves the slot in `DELETING` with the old ids; `StartJob`
        does not detect that state and launches into the recorded ids; see
        design §7.8 orphan posture. Recovery is future work, tracked in the
        stack backlog.
        """

        async def _async_replaceUnit() -> _LogicalInstanceReplacementResult:
            teardownResult = await self._async_spinDownLogicalInstance(
                materializedInstance=materializedInstance,
                tolerateMissingResources=tolerateMissingResources,
                executorDestroySemaphore=executorDestroySemaphore,
                nodeDeleteSemaphore=nodeDeleteSemaphore,
            )
            if teardownResult.cleanupWarnings:
                logger.warning(
                    "logical instance replacement continuing after best-effort cleanup failures "
                    f"operator_name={materializedInstance.slotKey.operatorName} "
                    f"attempt={materializedInstance.attempt} "
                    f"warning_count={len(teardownResult.cleanupWarnings)}",
                    extra=_flowLogAttrs(
                        executor_id=materializedInstance.executorId,
                        node_id=materializedInstance.nodeId,
                        operator_name=materializedInstance.slotKey.operatorName,
                    ),
                )
            replacementSpec = _DesiredLogicalInstanceSpec(
                slotKey=desiredInstance.slotKey,
                controllerId=desiredInstance.controllerId,
                attempt=materializedInstance.attempt + 1,
                portSpecs=desiredInstance.portSpecs,
                kvStores=desiredInstance.kvStores,
            )
            replacementInstance = await self._async_spinUpLogicalInstance(
                jobId=jobId,
                loggingAppId=loggingAppId,
                desiredInstance=replacementSpec,
            )
            return _LogicalInstanceReplacementResult(
                oldInstance=materializedInstance,
                newInstance=replacementInstance,
            )

        return await asyncio.shield(_async_replaceUnit())

    async def _async_createDagLinks(self, job_id: uuid.UUID, dag: dag_pb2.Dag) -> bool | None:
        logger.debug(f"CreateDagLinks begin dag_link_count={len(dag.links)}")
        async with self._session_maker() as session:
            try:
                async with _async_transaction(session):
                    await session.execute(
                        update(TabFlowJobs)
                        .where(TabFlowJobs.id == job_id)
                        .values(last_action_ts=func.now())
                    )
                    row = (
                        await session.execute(
                            select(
                                TabFlowJobs.controller_id,
                                TabFlowJobs.substrate,
                                TabFlowJobs.job_type,
                            ).where(TabFlowJobs.id == job_id)
                        )
                    ).one_or_none()
            except DBAPIError as exc:
                return await self._async_handleCreateStageDbError(
                    job_id,
                    exc,
                    message="CreateDagLinks database error",
                )

        if row is None:
            logger.warning("CreateDagLinks missing job row")
            return True

        (controller_id, substrate, job_type) = row
        normalized_substrate = (substrate or "").strip().lower()
        normalized_job_type = (job_type or "").strip().upper()
        if controller_id is None:
            logger.warning("CreateDagLinks missing controller")
            await self._async_markJobFailed(job_id)
            return False

        try:
            loadedFlow = FlowGraph(dag=dag)
            loadedFlow.validate(allowLoop=loadedFlow.getAllowLoops())
        except Exception:
            reason = "invalid dag scatter/gather consistency validation"
            logger.warning("CreateDagLinks failed flow-graph validation", exc_info=True)
            await self._async_markJobFailed(job_id, reason=reason)
            return False

        desired = []
        for link in dag.links:
            if not link.name:
                logger.warning("CreateDagLinks missing link name")
                await self._async_markJobFailed(job_id)
                return False
            try:
                link_type = self._normalizeDagLinkType(link=link)
            except ValueError:
                logger.warning(
                    f"CreateDagLinks unsupported link type link_name={link.name}",
                    exc_info=True,
                )
                await self._async_markJobFailed(job_id)
                return False
            # Every producer of the link (dataflow model §2); the singular
            # pair is set only for a link with exactly one.
            egress_endpoints = _egressOperatorsAndPorts(link)
            singleEgressOperator, singleEgressPort = _singleEgressOperatorAndPort(link)
            egress_operator = singleEgressOperator or None
            egress_port = singleEgressPort or None
            ingress_operator = link.ingress_operator or None
            ingress_port = link.ingress_port or None
            logger.debug(
                f"CreateDagLinks parsed link "
                f"link_name={link.name} link_type={link_type} "
                f"egress_endpoints={egress_endpoints} "
                f"ingress_operator={ingress_operator} ingress_port={ingress_port}"
            )

            parent_link = (link.parent_link or "").strip() or None
            link_group = (link.link_group or "").strip() or None
            group_subport = (link.group_subport or "").strip() or None
            if parent_link is not None and "/" in parent_link:
                logger.warning(
                    "CreateDagLinks parent_link must not include '/' link_name=%s parent_link=%s",
                    link.name,
                    parent_link,
                )
                await self._async_markJobFailed(
                    job_id,
                    reason=f"invalid parent_link delimiter on {link.name}",
                )
                return False
            if link_group is not None and "/" in link_group:
                logger.warning(
                    "CreateDagLinks link_group must not include '/' link_name=%s link_group=%s",
                    link.name,
                    link_group,
                )
                await self._async_markJobFailed(
                    job_id,
                    reason=f"invalid link_group delimiter on {link.name}",
                )
                return False
            if group_subport is not None and "/" in group_subport:
                logger.warning(
                    "CreateDagLinks group_subport must not include '/' link_name=%s group_subport=%s",
                    link.name,
                    group_subport,
                )
                await self._async_markJobFailed(
                    job_id,
                    reason=f"invalid group_subport delimiter on {link.name}",
                )
                return False

            if link_type in (_LINK_TYPE_REGULAR, _LINK_TYPE_CALL):
                if not egress_endpoints:
                    logger.warning(f"CreateDagLinks missing egress operator link_name={link.name}")
                    await self._async_markJobFailed(job_id)
                    return False
                if any(not operatorName or not portName for operatorName, portName in egress_endpoints):
                    logger.warning(f"CreateDagLinks missing egress port link_name={link.name}")
                    await self._async_markJobFailed(job_id)
                    return False
                if len(set(egress_endpoints)) != len(egress_endpoints):
                    logger.warning(f"CreateDagLinks duplicate producer link_name={link.name}")
                    await self._async_markJobFailed(job_id)
                    return False
                if link_type == _LINK_TYPE_CALL and (link_group is not None or group_subport is not None):
                    logger.warning(f"CreateDagLinks call link cannot set link_group link_name={link.name}")
                    await self._async_markJobFailed(job_id)
                    return False
                if ingress_operator is None:
                    logger.warning(f"CreateDagLinks missing ingress operator link_name={link.name}")
                    await self._async_markJobFailed(job_id)
                    return False
                if ingress_port is None:
                    logger.warning(f"CreateDagLinks missing ingress port link_name={link.name}")
                    await self._async_markJobFailed(job_id)
                    return False
                if parent_link is not None:
                    logger.warning(
                        f"CreateDagLinks regular link cannot set parent_link link_name={link.name}"
                    )
                    await self._async_markJobFailed(job_id)
                    return False
                if group_subport is not None and link_group is None:
                    logger.warning(
                        "CreateDagLinks regular link cannot set group_subport without link_group "
                        "link_name=%s",
                        link.name,
                    )
                    await self._async_markJobFailed(job_id)
                    return False
            elif link_type == _LINK_TYPE_GATHERER_SUBLINK:
                if egress_operator is None or egress_port is None:
                    logger.warning(
                        f"CreateDagLinks missing gatherer sublink egress fields link_name={link.name}"
                    )
                    await self._async_markJobFailed(job_id)
                    return False
                if ingress_operator is None or ingress_port is None:
                    logger.warning(
                        f"CreateDagLinks missing gatherer sublink ingress fields link_name={link.name}"
                    )
                    await self._async_markJobFailed(job_id)
                    return False
                if parent_link is None or link_group is None or group_subport is None:
                    logger.warning(
                        f"CreateDagLinks missing gatherer sublink metadata link_name={link.name}"
                    )
                    await self._async_markJobFailed(job_id)
                    return False
                expected_name = f"{parent_link}/{group_subport}"
                if link.name != expected_name:
                    logger.warning(
                        "CreateDagLinks gatherer sublink name mismatch link_name=%s expected=%s",
                        link.name,
                        expected_name,
                    )
                    await self._async_markJobFailed(job_id)
                    return False
            elif link_type in (_LINK_TYPE_SYNC_INJECTOR, _LINK_TYPE_ASYNC_INJECTOR):
                if link.egress_endpoints:
                    logger.warning(f"CreateDagLinks invalid {link_type} egress fields link_name={link.name}")
                    await self._async_markJobFailed(job_id)
                    return False
                if ingress_operator is None or ingress_port is None:
                    logger.warning(
                        f"CreateDagLinks missing {link_type} ingress fields link_name={link.name}"
                    )
                    await self._async_markJobFailed(job_id)
                    return False
                if parent_link is not None or group_subport is not None:
                    logger.warning(
                        f"CreateDagLinks injector link contains gatherer metadata link_name={link.name}"
                    )
                    await self._async_markJobFailed(job_id)
                    return False
            elif link_type == _LINK_TYPE_SYNC_RETRIEVER:
                if ingress_operator is not None or ingress_port is not None:
                    logger.warning(
                        f"CreateDagLinks invalid SYNC_RETRIEVER ingress fields link_name={link.name}"
                    )
                    await self._async_markJobFailed(job_id)
                    return False
                if egress_operator is None or egress_port is None:
                    logger.warning(f"CreateDagLinks missing SYNC_RETRIEVER egress fields link_name={link.name}")
                    await self._async_markJobFailed(job_id)
                    return False
                if parent_link is not None or link_group is not None or group_subport is not None:
                    logger.warning(
                        f"CreateDagLinks retriever link contains gatherer metadata link_name={link.name}"
                    )
                    await self._async_markJobFailed(job_id)
                    return False
            if not link.payload_type.SerializeToString():
                logger.warning(f"CreateDagLinks missing payload type link_name={link.name}")
                await self._async_markJobFailed(job_id)
                return False
            desired.append(
                {
                    "name": link.name,
                    "link_type": link_type,
                    "egress_operator": egress_operator,
                    "egress_port": egress_port,
                    "egress_endpoints": tuple(egress_endpoints),
                    "ingress_operator": ingress_operator,
                    "ingress_port": ingress_port,
                    "payload_type": link.payload_type.SerializeToString(),
                    "parent_link": parent_link,
                    "link_group": link_group,
                    "group_subport": (
                        group_subport if link_type == _LINK_TYPE_GATHERER_SUBLINK else None
                    ),
                }
            )
        logger.debug(f"CreateDagLinks desired materialized desired_count={len(desired)}")

        desired_link_groups: list[dict[str, str | None]] = []
        desired_group_sublinks: list[dict[str, str]] = []
        desired_group_bindings: list[dict[str, str]] = []

        for link_group in dag.link_groups:
            link_group_name = (link_group.name or "").strip()
            anchor_operator_name = (link_group.anchor_port.operator or "").strip()
            anchor_port_name = (link_group.anchor_port.port or "").strip()
            root_link_name = (link_group.root_link or "").strip() or None
            if not link_group_name:
                logger.warning("CreateDagLinks link_group name is required")
                await self._async_markJobFailed(job_id)
                return False
            if not anchor_operator_name or not anchor_port_name:
                logger.warning(
                    "CreateDagLinks link_group anchor_port is required link_group=%s",
                    link_group_name,
                )
                await self._async_markJobFailed(job_id)
                return False
            desired_link_groups.append(
                {
                    "name": link_group_name,
                    "anchor_operator_name": anchor_operator_name,
                    "anchor_port": anchor_port_name,
                    "root_link": root_link_name,
                }
            )
            for sublink in link_group.sublinks:
                subport_name = (sublink.subport or "").strip()
                sublink_name = (sublink.link_name or "").strip()
                if not subport_name or not sublink_name:
                    logger.warning(
                        "CreateDagLinks link_group sublink requires subport/link_name link_group=%s",
                        link_group_name,
                    )
                    await self._async_markJobFailed(job_id)
                    return False
                desired_group_sublinks.append(
                    {
                        "link_group": link_group_name,
                        "subport": subport_name,
                        "link_name": sublink_name,
                    }
                )

        for group_binding in dag.scatter_gather_group_bindings:
            scatterer_group = (group_binding.scatterer_group or "").strip()
            gatherer_group = (group_binding.gatherer_group or "").strip()
            if not scatterer_group or not gatherer_group:
                logger.warning("CreateDagLinks scatter_gather_group_binding requires both groups")
                await self._async_markJobFailed(job_id)
                return False
            desired_group_bindings.append(
                {
                    "scatterer_group": scatterer_group,
                    "gatherer_group": gatherer_group,
                }
            )

        if normalized_job_type == _JOB_TYPE_SYNCHRONOUS and normalized_substrate == "braft":
            syncInjectorLinks = [
                item for item in desired if item["link_type"] == _LINK_TYPE_SYNC_INJECTOR
            ]
            syncRetrieverLinks = [
                item for item in desired if item["link_type"] == _LINK_TYPE_SYNC_RETRIEVER
            ]
            if len(syncInjectorLinks) != 1 or len(syncRetrieverLinks) != 1:
                logger.warning(
                    "CreateDagLinks braft synchronous job requires exactly one sync injector and one sync retriever"
                )
                await self._async_markJobFailed(job_id)
                return False
            syncInjectorLink = syncInjectorLinks[0]
            syncRetrieverLink = syncRetrieverLinks[0]
            syncScattererGroupName = f"__sync_scatterer_group__{syncInjectorLink['name']}"
            syncGathererGroupName = f"__sync_gatherer_group__{syncRetrieverLink['name']}"
            syncGathererSublinkName = (
                f"{syncRetrieverLink['name']}/{_SYNC_SCATTER_GATHER_SUBPORT_NAME}"
            )
            desired.append(
                {
                    "name": syncGathererSublinkName,
                    "link_type": _LINK_TYPE_GATHERER_SUBLINK,
                    "egress_operator": syncRetrieverLink["egress_operator"],
                    "egress_port": syncRetrieverLink["egress_port"],
                    "egress_endpoints": (
                        (syncRetrieverLink["egress_operator"], syncRetrieverLink["egress_port"]),
                    ),
                    "ingress_operator": syncRetrieverLink["egress_operator"],
                    "ingress_port": syncRetrieverLink["egress_port"],
                    "payload_type": syncRetrieverLink["payload_type"],
                    "parent_link": syncRetrieverLink["name"],
                    "link_group": syncGathererGroupName,
                    "group_subport": _SYNC_SCATTER_GATHER_SUBPORT_NAME,
                }
            )
            desired_link_groups.append(
                {
                    "name": syncScattererGroupName,
                    "anchor_operator_name": str(syncInjectorLink["ingress_operator"]),
                    "anchor_port": str(syncInjectorLink["ingress_port"]),
                    "root_link": None,
                }
            )
            desired_link_groups.append(
                {
                    "name": syncGathererGroupName,
                    "anchor_operator_name": str(syncRetrieverLink["egress_operator"]),
                    "anchor_port": str(syncRetrieverLink["egress_port"]),
                    "root_link": str(syncRetrieverLink["name"]),
                }
            )
            desired_group_sublinks.append(
                {
                    "link_group": syncScattererGroupName,
                    "subport": _SYNC_SCATTER_GATHER_SUBPORT_NAME,
                    "link_name": str(syncInjectorLink["name"]),
                }
            )
            desired_group_sublinks.append(
                {
                    "link_group": syncGathererGroupName,
                    "subport": _SYNC_SCATTER_GATHER_SUBPORT_NAME,
                    "link_name": syncGathererSublinkName,
                }
            )
            desired_group_bindings.append(
                {
                    "scatterer_group": syncScattererGroupName,
                    "gatherer_group": syncGathererGroupName,
                }
            )

        desiredLinkByName = {str(item["name"]): item for item in desired}
        if len(desiredLinkByName) != len(desired):
            await self._async_markJobFailed(job_id, reason="duplicate link names in DAG")
            return False

        desiredLinkGroupsByName = {str(group["name"]): group for group in desired_link_groups}
        if len(desiredLinkGroupsByName) != len(desired_link_groups):
            await self._async_markJobFailed(job_id, reason="duplicate link_group names in DAG")
            return False

        desiredGroupSublinksByGroup: dict[str, dict[str, str]] = defaultdict(dict)
        for sublink in desired_group_sublinks:
            groupName = sublink["link_group"]
            subportName = sublink["subport"]
            linkName = sublink["link_name"]
            existingLink = desiredGroupSublinksByGroup[groupName].get(subportName)
            if existingLink is not None and existingLink != linkName:
                await self._async_markJobFailed(
                    job_id,
                    reason=f"duplicate subport mapping in group {groupName}",
                )
                return False
            desiredGroupSublinksByGroup[groupName][subportName] = linkName
        desiredGroupSublinkByKey = {
            (sublink["link_group"], sublink["subport"]): sublink["link_name"]
            for sublink in desired_group_sublinks
        }
        for (groupName, subportName), linkName in desiredGroupSublinkByKey.items():
            mappedLink = desiredLinkByName.get(linkName)
            if mappedLink is None:
                await self._async_markJobFailed(
                    job_id,
                    reason=f"link_group sublink references unknown link {groupName}/{subportName}",
                )
                return False
            mappedLinkGroup = mappedLink["link_group"]
            if mappedLinkGroup is not None and mappedLinkGroup != groupName:
                await self._async_markJobFailed(
                    job_id,
                    reason=f"link_group sublink mismatch for link {linkName}",
                )
                return False

        seenScattererGroups: set[str] = set()
        seenGathererGroups: set[str] = set()
        for groupBinding in desired_group_bindings:
            scattererGroup = groupBinding["scatterer_group"]
            gathererGroup = groupBinding["gatherer_group"]
            if scattererGroup not in desiredLinkGroupsByName or gathererGroup not in desiredLinkGroupsByName:
                await self._async_markJobFailed(
                    job_id,
                    reason=f"scatter_gather_group_binding references unknown group {scattererGroup}->{gathererGroup}",
                )
                return False
            if scattererGroup in seenScattererGroups or gathererGroup in seenGathererGroups:
                await self._async_markJobFailed(
                    job_id,
                    reason=f"scatter_gather_group_binding violates 1:1 pairing {scattererGroup}->{gathererGroup}",
                )
                return False
            seenScattererGroups.add(scattererGroup)
            seenGathererGroups.add(gathererGroup)

            scattererSublinks = desiredGroupSublinksByGroup.get(scattererGroup, {})
            gathererSublinks = desiredGroupSublinksByGroup.get(gathererGroup, {})
            if len(scattererSublinks) != len(gathererSublinks):
                await self._async_markJobFailed(
                    job_id,
                    reason=f"scatter_gather_group_binding cardinality mismatch {scattererGroup}->{gathererGroup}",
                )
                return False
            if set(scattererSublinks.keys()) != set(gathererSublinks.keys()):
                await self._async_markJobFailed(
                    job_id,
                    reason=f"scatter_gather_group_binding subport mismatch {scattererGroup}->{gathererGroup}",
                )
                return False
            gathererRootLink = desiredLinkGroupsByName[gathererGroup].get("root_link")
            for subportName, gathererLinkName in gathererSublinks.items():
                gathererLink = desiredLinkByName.get(gathererLinkName)
                if gathererLink is None:
                    await self._async_markJobFailed(
                        job_id,
                        reason=f"gatherer sublink missing DAG link {gathererLinkName}",
                    )
                    return False
                if gathererLink["link_type"] != _LINK_TYPE_GATHERER_SUBLINK:
                    await self._async_markJobFailed(
                        job_id,
                        reason=f"gatherer group link is not GATHERER_SUBLINK {gathererLinkName}",
                    )
                    return False
                if gathererLink["group_subport"] != subportName:
                    await self._async_markJobFailed(
                        job_id,
                        reason=f"gatherer sublink subport mismatch {gathererLinkName}",
                    )
                    return False
                if gathererLink["link_group"] != gathererGroup:
                    await self._async_markJobFailed(
                        job_id,
                        reason=f"gatherer sublink group mismatch {gathererLinkName}",
                    )
                    return False
                expectedGathererLinkName = f"{gathererLink['parent_link']}/{subportName}"
                if gathererLink["name"] != expectedGathererLinkName:
                    await self._async_markJobFailed(
                        job_id,
                        reason=f"gatherer sublink naming mismatch {gathererLinkName}",
                    )
                    return False
                if gathererRootLink is not None and gathererLink["parent_link"] != gathererRootLink:
                    await self._async_markJobFailed(
                        job_id,
                        reason=f"gatherer sublink parent mismatch {gathererLinkName}",
                    )
                    return False

        if (
            not desired
            and not desired_link_groups
            and not desired_group_bindings
            and not desired_group_sublinks
        ):
            logger.info("CreateDagLinks completed with no links/link-groups")
            return await self._async_persistInjectorLinkRefForJob(
                job_id=job_id,
                controller_id=controller_id,
                substrate=normalized_substrate,
                job_type=normalized_job_type,
            )

        async with self._session_maker() as session:
            try:
                existing_rows = (
                    await session.execute(
                        select(
                            TabDagLinks.name,
                            TabDagLinks.link_type,
                            TabDagLinks.parent_link,
                            TabDagLinks.link_group,
                            TabDagLinks.group_subport,
                        ).where(TabDagLinks.flow_job_id == job_id)
                    )
                ).all()
                existing_endpoint_rows = (
                    await session.execute(
                        select(
                            TabDagLinkEgressEndpoints.link_name,
                            TabDagOperators.name,
                            TabDagLinkEgressEndpoints.egress_port,
                        )
                        .join(
                            TabDagOperators,
                            (TabDagOperators.flow_job_id == TabDagLinkEgressEndpoints.flow_job_id)
                            & (TabDagOperators.id == TabDagLinkEgressEndpoints.egress_operator_id),
                        )
                        .where(TabDagLinkEgressEndpoints.flow_job_id == job_id)
                    )
                ).all()
            except DBAPIError as exc:
                return await self._async_handleCreateStageDbError(
                    job_id,
                    exc,
                    message="CreateDagLinks failed reading existing links",
                )

        # The producers of each persisted link, from the endpoints table only
        # (dataflow model §2, Flow DB storage).
        existingEndpointsByLink: dict[str, set[tuple[str, str]]] = defaultdict(set)
        for endpointLinkName, endpointOperatorName, endpointPort in existing_endpoint_rows:
            existingEndpointsByLink[endpointLinkName].add((endpointOperatorName, endpointPort))

        existing = set()
        for (
            existingLinkName,
            existingLinkType,
            existingParentLink,
            existingLinkGroup,
            existingGroupSubport,
        ) in existing_rows:
            desiredLink = desiredLinkByName.get(existingLinkName)
            if desiredLink is None:
                await self._async_markJobFailed(
                    job_id,
                    reason=f"unexpected persisted dag link {existingLinkName}",
                )
                return False
            if (
                existingLinkType != desiredLink["link_type"]
                or (existingParentLink or None) != desiredLink["parent_link"]
                or (existingLinkGroup or None) != desiredLink["link_group"]
                or (existingGroupSubport or None) != desiredLink["group_subport"]
                or existingEndpointsByLink.get(existingLinkName, set()) != set(desiredLink["egress_endpoints"])
            ):
                await self._async_markJobFailed(
                    job_id,
                    reason=f"persisted dag link mismatch {existingLinkName}",
                )
                return False
            existing.add(existingLinkName)
        missing = [item for item in desired if item["name"] not in existing]
        logger.debug(
            f"CreateDagLinks reconciliation "
            f"existing_count={len(existing)} missing_count={len(missing)}"
        )
        links_for_create: list[dict[str, object]] = list(missing)
        if not links_for_create and desired_group_bindings:
            # Reconcile scatterer/gatherer substrate entities even when all links already exist.
            links_for_create = list(desired)

        if links_for_create:
            logger.debug(
                "CreateDagLinks creating/reconciling opnet links "
                "requested_count=%s missing_count=%s",
                len(links_for_create),
                len(missing),
            )
            create_request = opnet_controller_pb2.OpNetCreateLinksRequest(
                cluster_id=str(self._cluster_id),
                usecase="OPERATORS",
            )
            for item in links_for_create:
                queue_kind = opnet_controller_pb2.OPNET_QUEUE_KIND_STANDARD
                if item["link_type"] == _LINK_TYPE_GATHERER_SUBLINK:
                    create_request.links.add(
                        controller_id=str(controller_id),
                        payload_type=item["payload_type"],
                        queue_kind=queue_kind,
                        link_class=opnet_controller_pb2.OPNET_LINK_CLASS_GATHERER_SUBLINK,
                        parent_link_name=item["parent_link"] or "",
                        link_group=item["link_group"] or "",
                        group_subport=item["group_subport"] or "",
                        derive_link_name=True,
                    )
                elif item["link_type"] == _LINK_TYPE_CALL:
                    # The OpNet server keeps the call link and its port
                    # bindings and creates no queue (substrate design §15.1).
                    create_request.links.add(
                        controller_id=str(controller_id),
                        link_name=item["name"],
                        payload_type=item["payload_type"],
                        queue_kind=queue_kind,
                        link_class=opnet_controller_pb2.OPNET_LINK_CLASS_CALL,
                    )
                else:
                    create_request.links.add(
                        controller_id=str(controller_id),
                        link_name=item["name"],
                        payload_type=item["payload_type"],
                        queue_kind=queue_kind,
                    )

            for link_group in desired_link_groups:
                link_group_spec = create_request.link_groups.add()
                link_group_spec.group_name = str(link_group["name"])
                link_group_spec.anchor_port_name = str(link_group["anchor_port"])
                if link_group["root_link"]:
                    link_group_spec.root_link_name = str(link_group["root_link"])
                for sublink in desired_group_sublinks:
                    if sublink["link_group"] != link_group["name"]:
                        continue
                    sublink_spec = link_group_spec.sublinks.add()
                    sublink_spec.subport = sublink["subport"]
                    sublink_spec.link_name = sublink["link_name"]

            for group_binding in desired_group_bindings:
                binding_spec = create_request.scatter_gather_group_bindings.add()
                binding_spec.scatterer_group = group_binding["scatterer_group"]
                binding_spec.gatherer_group = group_binding["gatherer_group"]

            try:
                response = await self._dependencyRetry.async_retryUntilReady(
                    operationName="FlowServer CreateDagLinks CreateLinks",
                    invocation=lambda: self._opnet_manager_client.CreateLinks(create_request),
                )
            except RetryDeadlineExceededError:
                logger.warning(
                    "CreateDagLinks opnet manager not ready before deadline",
                    exc_info=True,
                )
                await self._async_markJobFailed(job_id)
                return False
            except Exception:
                logger.warning("CreateDagLinks failed to create opnet links", exc_info=True)
                await self._async_markJobFailed(job_id)
                return False

            result_map = {
                (result.controller_id, result.link_name): result for result in response.results
            }
            logger.debug(
                f"CreateDagLinks opnet create response "
                f"result_count={len(response.results)}"
            )
            for item in missing:
                key = (str(controller_id), item["name"])
                result = result_map.get(key)
                if result is None:
                    logger.error(
                        f"CreateDagLinks missing opnet link result "
                        f"link_name={item['name']}"
                    )
                    await self._async_markJobFailed(job_id)
                    return False
                if result.status not in (
                    opnet_controller_pb2.CREATED,
                    opnet_controller_pb2.ALREADY_EXISTS,
                ):
                    logger.warning(
                        f"CreateDagLinks opnet link failed "
                        f"link_name={item['name']} "
                        f"status={result.status} message={result.message}"
                    )
                    await self._async_markJobFailed(job_id)
                    return False
                if not result.link_id:
                    logger.error(
                        f"CreateDagLinks missing link_id for opnet link "
                        f"link_name={item['name']}"
                    )
                    await self._async_markJobFailed(job_id)
                    return False
                try:
                    item["link_id"] = uuid.UUID(result.link_id)
                except Exception:
                    logger.error(
                        f"CreateDagLinks invalid link_id for opnet link "
                        f"link_name={item['name']} value={result.link_id}",
                        exc_info=True,
                    )
                    await self._async_markJobFailed(job_id)
                    return False
                if item["link_type"] in (_LINK_TYPE_SYNC_INJECTOR, _LINK_TYPE_ASYNC_INJECTOR):
                    link_ref = (result.link_ref or "").strip()
                    if not link_ref:
                        logger.error(
                            f"CreateDagLinks missing link_ref for injector link "
                            f"link_name={item['name']}"
                        )
                        await self._async_markJobFailed(job_id)
                        return False
                    item["link_ref"] = link_ref
                logger.debug(
                    f"CreateDagLinks opnet link resolved "
                    f"link_name={item['name']} link_id={item['link_id']}"
                )

        async with self._session_maker() as session:
            try:
                operator_rows = (
                    await session.execute(
                        select(TabDagOperators.id, TabDagOperators.name)
                        .where(TabDagOperators.flow_job_id == job_id)
                    )
                ).all()
            except DBAPIError as exc:
                return await self._async_handleCreateStageDbError(
                    job_id,
                    exc,
                    message="CreateDagLinks failed reading operators",
                )

        operator_ids = {name: operator_id for (operator_id, name) in operator_rows}
        logger.debug(
            f"CreateDagLinks operator rows loaded operator_count={len(operator_ids)}"
        )

        for link_group in desired_link_groups:
            anchor_operator_name = str(link_group["anchor_operator_name"])
            anchor_operator_id = operator_ids.get(anchor_operator_name)
            if anchor_operator_id is None:
                logger.warning(
                    "CreateDagLinks missing anchor operator row for link_group=%s operator=%s",
                    link_group["name"],
                    anchor_operator_name,
                )
                await self._async_markJobFailed(job_id)
                return False
            link_group["anchor_operator_id"] = anchor_operator_id

        existing_group_names: set[str] = set()
        async with self._session_maker() as session:
            try:
                existing_group_rows = (
                    await session.execute(
                        select(
                            TabDagLinkGroups.name,
                            TabDagLinkGroups.anchor_operator_id,
                            TabDagLinkGroups.anchor_port,
                            TabDagLinkGroups.root_link,
                        ).where(
                            TabDagLinkGroups.flow_job_id == job_id
                        )
                    )
                ).all()
            except DBAPIError as exc:
                return await self._async_handleCreateStageDbError(
                    job_id,
                    exc,
                    message="CreateDagLinks failed reading existing link groups",
                )
        for (
            existingGroupName,
            existingAnchorOperatorId,
            existingAnchorPort,
            existingRootLink,
        ) in existing_group_rows:
            desiredGroup = desiredLinkGroupsByName.get(existingGroupName)
            if desiredGroup is None:
                await self._async_markJobFailed(
                    job_id,
                    reason=f"unexpected persisted link_group {existingGroupName}",
                )
                return False
            if (
                existingAnchorOperatorId != desiredGroup["anchor_operator_id"]
                or existingAnchorPort != desiredGroup["anchor_port"]
                or (existingRootLink or None) != desiredGroup["root_link"]
            ):
                await self._async_markJobFailed(
                    job_id,
                    reason=f"persisted link_group mismatch {existingGroupName}",
                )
                return False
            existing_group_names.add(existingGroupName)

        missing_link_groups = [
            group for group in desired_link_groups if str(group["name"]) not in existing_group_names
        ]

        async def _async_persistLinkGroups(batch):
            async with self._session_maker() as session:
                async with _async_transaction(session):
                    await session.execute(
                        insert(TabDagLinkGroups),
                        [
                            {
                                "flow_job_id": job_id,
                                "name": group["name"],
                                "anchor_operator_id": group["anchor_operator_id"],
                                "anchor_port": group["anchor_port"],
                                "root_link": group["root_link"],
                            }
                            for group in batch
                        ],
                    )

        try:
            _, group_failures = await sqldb_utils.async_partitionOnIntegrityErrors(
                missing_link_groups,
                _async_persistLinkGroups,
                reason_fn=lambda exc: str(exc.orig),
            )
        except DBAPIError as exc:
            return await self._async_handleCreateStageDbError(
                job_id,
                exc,
                message="CreateDagLinks failed inserting link groups",
            )

        unexpected_group_failures = [
            reason
            for _, reason in group_failures
            if reason is None or "tab_dag_link_groups_flow_job_id_name_uk" not in reason
        ]
        if unexpected_group_failures:
            logger.warning(
                "CreateDagLinks failed to persist link groups failures=%s",
                len(unexpected_group_failures),
            )
            await self._async_markJobFailed(job_id)
            return False
        existing_group_names.update(str(group["name"]) for group in desired_link_groups)

        for item in missing:
            ingress_name = item["ingress_operator"]
            egressEndpointRows: list[tuple[uuid.UUID, str]] = []
            for egress_name, egressPort in item["egress_endpoints"]:
                egressOperatorId = operator_ids.get(egress_name)
                if egressOperatorId is None:
                    logger.warning(
                        f"CreateDagLinks missing egress operator row "
                        f"link_name={item['name']} operator={egress_name}"
                    )
                    await self._async_markJobFailed(job_id)
                    return False
                egressEndpointRows.append((egressOperatorId, egressPort))
            item["egress_endpoint_rows"] = egressEndpointRows
            if ingress_name:
                item["ingress_operator_id"] = operator_ids.get(ingress_name)
                if item["ingress_operator_id"] is None:
                    logger.warning(
                        f"CreateDagLinks missing ingress operator row "
                        f"link_name={item['name']} operator={ingress_name}"
                    )
                    await self._async_markJobFailed(job_id)
                    return False
            else:
                item["ingress_operator_id"] = None

        async def _async_persist(batch):
            async with self._session_maker() as session:
                async with _async_transaction(session):
                    await session.execute(
                        insert(TabDagLinks),
                        [
                            {
                                "flow_job_id": job_id,
                                "name": item["name"],
                                "link_type": item["link_type"],
                                "ingress_operator_id": item["ingress_operator_id"],
                                "ingress_port": item["ingress_port"],
                                "payload_type": item["payload_type"],
                                "link_id": item["link_id"],
                                "parent_link": item["parent_link"],
                                "link_group": item["link_group"],
                                "group_subport": item["group_subport"],
                            }
                            for item in batch
                        ],
                    )
                    # One row per producer, in the link's transaction, so a
                    # persisted link always has its producers (dataflow model
                    # §2, Flow DB storage).
                    endpointRows = [
                        {
                            "flow_job_id": job_id,
                            "link_name": item["name"],
                            "egress_operator_id": egressOperatorId,
                            "egress_port": egressPort,
                        }
                        for item in batch
                        for egressOperatorId, egressPort in item["egress_endpoint_rows"]
                    ]
                    if endpointRows:
                        await session.execute(insert(TabDagLinkEgressEndpoints), endpointRows)

        linkPersistenceBatches = [
            [item for item in missing if item["link_type"] != _LINK_TYPE_GATHERER_SUBLINK],
            [item for item in missing if item["link_type"] == _LINK_TYPE_GATHERER_SUBLINK],
        ]
        failures = []
        for batch in linkPersistenceBatches:
            if not batch:
                continue
            try:
                _, batchFailures = await sqldb_utils.async_partitionOnIntegrityErrors(
                    batch,
                    _async_persist,
                    reason_fn=lambda exc: str(exc.orig),
                )
            except DBAPIError as exc:
                return await self._async_handleCreateStageDbError(
                    job_id,
                    exc,
                    message="CreateDagLinks failed inserting links",
                )
            failures.extend(batchFailures)
        logger.debug(
            f"CreateDagLinks persisted batch attempted={len(missing)} failures={len(failures)}"
        )

        unexpected_failures = [
            reason
            for _, reason in failures
            if reason is None or "tab_dag_links_flow_job_id_name_uk" not in reason
        ]
        if unexpected_failures:
            logger.warning(
                "CreateDagLinks failed to persist links failures=%s reasons=%s",
                len(unexpected_failures),
                unexpected_failures,
            )
            await self._async_markJobFailed(job_id)
            return False

        if desired_group_sublinks:
            async with self._session_maker() as session:
                try:
                    existing_sublink_rows = (
                        await session.execute(
                            select(
                                TabDagLinkGroupSublinks.link_group,
                                TabDagLinkGroupSublinks.subport,
                                TabDagLinkGroupSublinks.link_name,
                            ).where(TabDagLinkGroupSublinks.flow_job_id == job_id)
                        )
                    ).all()
                except DBAPIError as exc:
                    return await self._async_handleCreateStageDbError(
                        job_id,
                        exc,
                        message="CreateDagLinks failed reading link group sublinks",
                    )

            existing_sublink_keys = set()
            for groupName, subportName, linkName in existing_sublink_rows:
                key = (groupName, subportName)
                desiredLinkName = desiredGroupSublinkByKey.get(key)
                if desiredLinkName is None:
                    await self._async_markJobFailed(
                        job_id,
                        reason=f"unexpected persisted link_group sublink {groupName}/{subportName}",
                    )
                    return False
                if linkName != desiredLinkName:
                    await self._async_markJobFailed(
                        job_id,
                        reason=f"persisted link_group sublink mismatch {groupName}/{subportName}",
                    )
                    return False
                existing_sublink_keys.add(key)
            missing_sublinks = [
                item
                for item in desired_group_sublinks
                if (item["link_group"], item["subport"]) not in existing_sublink_keys
            ]

            async def _async_persistGroupSublinks(batch):
                async with self._session_maker() as session:
                    async with _async_transaction(session):
                        await session.execute(
                            insert(TabDagLinkGroupSublinks),
                            [
                                {
                                    "flow_job_id": job_id,
                                    "link_group": item["link_group"],
                                    "subport": item["subport"],
                                    "link_name": item["link_name"],
                                }
                                for item in batch
                            ],
                        )

            try:
                _, sublink_failures = await sqldb_utils.async_partitionOnIntegrityErrors(
                    missing_sublinks,
                    _async_persistGroupSublinks,
                    reason_fn=lambda exc: str(exc.orig),
                )
            except DBAPIError as exc:
                return await self._async_handleCreateStageDbError(
                    job_id,
                    exc,
                    message="CreateDagLinks failed inserting link group sublinks",
                )

            unexpected_sublink_failures = [
                reason
                for _, reason in sublink_failures
                if reason is None
                or "tab_dag_link_group_sublinks_flow_job_group_subport_uk" not in reason
            ]
            if unexpected_sublink_failures:
                logger.warning(
                    "CreateDagLinks failed to persist link group sublinks failures=%s",
                    len(unexpected_sublink_failures),
                )
                await self._async_markJobFailed(job_id)
                return False
        else:
            async with self._session_maker() as session:
                try:
                    existingSublinkCount = (
                        await session.execute(
                            select(func.count())
                            .select_from(TabDagLinkGroupSublinks)
                            .where(TabDagLinkGroupSublinks.flow_job_id == job_id)
                        )
                    ).scalar_one()
                except DBAPIError as exc:
                    return await self._async_handleCreateStageDbError(
                        job_id,
                        exc,
                        message="CreateDagLinks failed reading link group sublink count",
                    )
            if existingSublinkCount:
                await self._async_markJobFailed(
                    job_id,
                    reason="unexpected persisted link_group sublinks for DAG without sublinks",
                )
                return False

        if desired_group_bindings:
            async with self._session_maker() as session:
                try:
                    existing_binding_rows = (
                        await session.execute(
                            select(
                                TabDagScatterGatherGroupBindings.scatterer_group,
                                TabDagScatterGatherGroupBindings.gatherer_group,
                            ).where(TabDagScatterGatherGroupBindings.flow_job_id == job_id)
                        )
                    ).all()
                except DBAPIError as exc:
                    return await self._async_handleCreateStageDbError(
                        job_id,
                        exc,
                        message="CreateDagLinks failed reading scatter/gather group bindings",
                    )

            desiredBindingByScatterer = {
                binding["scatterer_group"]: binding["gatherer_group"]
                for binding in desired_group_bindings
            }
            desiredBindingByGatherer = {
                binding["gatherer_group"]: binding["scatterer_group"]
                for binding in desired_group_bindings
            }
            existing_binding_keys = set()
            for scattererGroup, gathererGroup in existing_binding_rows:
                expectedGatherer = desiredBindingByScatterer.get(scattererGroup)
                expectedScatterer = desiredBindingByGatherer.get(gathererGroup)
                if expectedGatherer is None or expectedScatterer is None:
                    await self._async_markJobFailed(
                        job_id,
                        reason=f"unexpected persisted scatter/gather binding {scattererGroup}->{gathererGroup}",
                    )
                    return False
                if expectedGatherer != gathererGroup or expectedScatterer != scattererGroup:
                    await self._async_markJobFailed(
                        job_id,
                        reason=f"persisted scatter/gather binding mismatch {scattererGroup}->{gathererGroup}",
                    )
                    return False
                existing_binding_keys.add((scattererGroup, gathererGroup))
            missing_group_bindings = [
                item
                for item in desired_group_bindings
                if (item["scatterer_group"], item["gatherer_group"]) not in existing_binding_keys
            ]

            async def _async_persistGroupBindings(batch):
                async with self._session_maker() as session:
                    async with _async_transaction(session):
                        await session.execute(
                            insert(TabDagScatterGatherGroupBindings),
                            [
                                {
                                    "flow_job_id": job_id,
                                    "scatterer_group": item["scatterer_group"],
                                    "gatherer_group": item["gatherer_group"],
                                }
                                for item in batch
                            ],
                        )

            try:
                _, binding_failures = await sqldb_utils.async_partitionOnIntegrityErrors(
                    missing_group_bindings,
                    _async_persistGroupBindings,
                    reason_fn=lambda exc: str(exc.orig),
                )
            except DBAPIError as exc:
                return await self._async_handleCreateStageDbError(
                    job_id,
                    exc,
                    message="CreateDagLinks failed inserting scatter/gather group bindings",
                )

            unexpected_binding_failures = [
                reason
                for _, reason in binding_failures
                if reason is None
                or (
                    "tab_dag_scatter_gather_group_bindings_flow_job_scatterer_uk" not in reason
                    and "tab_dag_scatter_gather_group_bindings_flow_job_gatherer_uk" not in reason
                )
            ]
            if unexpected_binding_failures:
                logger.warning(
                    "CreateDagLinks failed to persist scatter/gather group bindings failures=%s",
                    len(unexpected_binding_failures),
                )
                await self._async_markJobFailed(job_id)
                return False
        else:
            async with self._session_maker() as session:
                try:
                    existingBindingCount = (
                        await session.execute(
                            select(func.count())
                            .select_from(TabDagScatterGatherGroupBindings)
                            .where(TabDagScatterGatherGroupBindings.flow_job_id == job_id)
                        )
                    ).scalar_one()
                except DBAPIError as exc:
                    return await self._async_handleCreateStageDbError(
                        job_id,
                        exc,
                        message="CreateDagLinks failed reading scatter/gather binding count",
                    )
            if existingBindingCount:
                await self._async_markJobFailed(
                    job_id,
                    reason="unexpected persisted scatter/gather bindings for DAG without bindings",
                )
                return False

        injectorLinkRef = None
        for item in missing:
            if item["link_type"] not in (_LINK_TYPE_SYNC_INJECTOR, _LINK_TYPE_ASYNC_INJECTOR):
                continue
            candidate = item.get("link_ref")
            if not candidate:
                continue
            if injectorLinkRef is not None and injectorLinkRef != candidate:
                logger.error("CreateDagLinks found multiple injector refs")
                await self._async_markJobFailed(job_id)
                return False
            injectorLinkRef = candidate

        async with self._session_maker() as session:
            try:
                async with _async_transaction(session):
                    values: dict[str, object] = {"last_action_ts": func.now()}
                    if injectorLinkRef:
                        values["bridge_ingress_link_ref"] = injectorLinkRef
                    await session.execute(update(TabFlowJobs).where(TabFlowJobs.id == job_id).values(**values))
            except DBAPIError as exc:
                return await self._async_handleCreateStageDbError(
                    job_id,
                    exc,
                    message="CreateDagLinks failed to update last_action_ts",
                )

        logger.info(f"CreateDagLinks completed missing={len(missing)}")
        return await self._async_persistInjectorLinkRefForJob(
            job_id=job_id,
            controller_id=controller_id,
            substrate=normalized_substrate,
            job_type=normalized_job_type,
        )

    async def _async_getOrCreateSyncHandlesAttempt(
        self,
        request: opnet_controller_pb2.OpNetGetOrCreateSyncScatterGatherHandlesRequest,
    ) -> opnet_controller_pb2.OpNetGetOrCreateSyncScatterGatherHandlesResponse:
        """One `GetOrCreateSyncScatterGatherHandles` attempt, bounded.

        A manager that never answers ends the attempt at the bound instead of
        holding the job's create forever (GKE stress run 5: 28 minutes); the
        attempt then fails `DEADLINE_EXCEEDED`, which the dependency retry
        retries. The call is a get-or-create, so a retry is safe.
        """

        try:
            return await asyncio.wait_for(
                self._opnet_manager_client.GetOrCreateSyncScatterGatherHandles(request),
                timeout=self._syncHandleAttemptTimeoutSeconds,
            )
        except TimeoutError as exc:
            raise GRPCError(
                Status.DEADLINE_EXCEEDED,
                "GetOrCreateSyncScatterGatherHandles did not answer within "
                f"{self._syncHandleAttemptTimeoutSeconds:g} s",
            ) from exc

    async def _async_persistInjectorLinkRefForJob(
        self,
        *,
        job_id: uuid.UUID,
        controller_id: uuid.UUID | None = None,
        substrate: str = "",
        job_type: str = "",
    ) -> bool | None:
        async with self._session_maker() as session:
            try:
                injector_rows = (
                    await session.execute(
                        select(TabDagLinks.link_id)
                        .where(TabDagLinks.flow_job_id == job_id)
                        .where(TabDagLinks.link_type.in_([_LINK_TYPE_SYNC_INJECTOR, _LINK_TYPE_ASYNC_INJECTOR]))
                        .order_by(TabDagLinks.name.asc())
                        .limit(2)
                    )
                ).all()
            except DBAPIError as exc:
                return await self._async_handleCreateStageDbError(
                    job_id,
                    exc,
                    message="PersistInjectorLinkRef failed reading links",
                )

        if len(injector_rows) > 1:
            logger.warning("PersistInjectorLinkRef found multiple injectors")
            await self._async_markJobFailed(job_id)
            return False

        has_injector = len(injector_rows) == 1
        injector_link_id: uuid.UUID | None = injector_rows[0][0] if has_injector else None
        retriever_link_id: uuid.UUID | None = None
        if (job_type or "").strip().upper() == _JOB_TYPE_SYNCHRONOUS:
            async with self._session_maker() as session:
                try:
                    retriever_rows = (
                        await session.execute(
                            select(TabDagLinks.link_id)
                            .where(TabDagLinks.flow_job_id == job_id)
                            .where(TabDagLinks.link_type == _LINK_TYPE_SYNC_RETRIEVER)
                            .order_by(TabDagLinks.name.asc())
                            .limit(2)
                        )
                    ).all()
                except DBAPIError as exc:
                    return await self._async_handleCreateStageDbError(
                        job_id,
                        exc,
                        message="PersistInjectorLinkRef failed reading retriever links",
                    )
            if len(retriever_rows) != 1:
                logger.warning(
                    "PersistInjectorLinkRef synchronous job must have exactly one retriever link"
                )
                await self._async_markJobFailed(job_id)
                return False
            retriever_link_id = retriever_rows[0][0]

        # Read, call OpNet Manager, then write, each on its own: no network call
        # is made while a Flow DB transaction is open, so a manager that never
        # answers holds no transaction (and no row lock) with it.
        async with self._session_maker() as session:
            try:
                current = (
                    await session.execute(
                        select(
                            TabFlowJobs.controller_id,
                            TabFlowJobs.substrate,
                            TabFlowJobs.job_type,
                            TabFlowJobs.bridge_ingress_link_ref,
                            TabFlowJobs.return_queue_link_ref,
                        ).where(TabFlowJobs.id == job_id)
                    )
                ).one_or_none()
            except DBAPIError as exc:
                return await self._async_handleCreateStageDbError(
                    job_id,
                    exc,
                    message="PersistInjectorLinkRef failed reading flow job",
                )
        if current is None:
            logger.warning("PersistInjectorLinkRef missing job row")
            await self._async_markJobFailed(job_id)
            return False
        (
            persisted_controller_id,
            persisted_substrate,
            persisted_job_type,
            current_bridge_link_ref,
            current_return_queue_link_ref,
        ) = current
        if controller_id is None:
            controller_id = persisted_controller_id
        if not substrate:
            substrate = (persisted_substrate or "").strip().lower()
        if not job_type:
            job_type = (persisted_job_type or "").strip().upper()
        current_bridge_link_ref = (current_bridge_link_ref or "").strip()
        current_return_queue_link_ref = (current_return_queue_link_ref or "").strip()

        # Never replace an opaque CreateLinks-returned ref with link_id text.
        # If injector exists but ref is empty, caller must populate it from CreateLinks response.
        if has_injector and not current_bridge_link_ref:
            logger.warning(
                "PersistInjectorLinkRef injector present but bridge ingress ref is empty"
            )

        update_values: dict[str, object] = {"last_action_ts": func.now()}
        connectionIdsToSeed: _SyncConnectionIds | None = None
        if (
            job_type == _JOB_TYPE_SYNCHRONOUS
            and substrate == "braft"
            and retriever_link_id is not None
        ):
            if controller_id is None:
                logger.warning(
                    "PersistInjectorLinkRef braft synchronous job missing controller_id"
                )
                await self._async_markJobFailed(job_id)
                return False
            if self._opnet_manager_client is None:
                logger.warning("PersistInjectorLinkRef missing opnet manager client")
                await self._async_markJobFailed(job_id)
                return False
            if injector_link_id is None:
                logger.warning(
                    "PersistInjectorLinkRef braft synchronous job missing injector link"
                )
                await self._async_markJobFailed(job_id)
                return False
            # Boundary design §11 "Handle source": the connection IDs
            # this answers are capabilities and stay in memory (the
            # per-job cache `GetJobIngressLinkRefByAppId` reads); only
            # the gatherer subport ref, which is not one, is written.
            if not current_return_queue_link_ref:
                request = opnet_controller_pb2.OpNetGetOrCreateSyncScatterGatherHandlesRequest(
                    cluster_id=str(self._cluster_id),
                    usecase="OPERATORS",
                    controller_id=str(controller_id),
                    injector_link_id=str(injector_link_id),
                    retriever_link_id=str(retriever_link_id),
                    subport_name=_SYNC_SCATTER_GATHER_SUBPORT_NAME,
                    max_concurrency=1,
                )
                try:
                    response = await self._dependencyRetry.async_retryUntilReady(
                        operationName=(
                            "FlowServer PersistInjectorLinkRef GetOrCreateSyncScatterGatherHandles"
                        ),
                        invocation=lambda request=request: self._async_getOrCreateSyncHandlesAttempt(
                            request
                        ),
                    )
                except RetryDeadlineExceededError:
                    logger.warning(
                        "PersistInjectorLinkRef opnet manager not ready before deadline",
                        exc_info=True,
                    )
                    await self._async_markJobFailed(job_id)
                    return False
                except Exception:
                    logger.warning(
                        "PersistInjectorLinkRef failed to get sync scatter/gather handles",
                        exc_info=True,
                    )
                    await self._async_markJobFailed(job_id)
                    return False
                resolved_scatterer_connection_id = (
                    response.scatterer_connection_id.strip()
                    if response.scatterer_connection_id
                    else ""
                )
                resolved_gatherer_consumer_handle = (
                    response.gatherer_consumer_handle.strip()
                    if response.gatherer_consumer_handle
                    else ""
                )
                resolved_bridge_link_ref = (
                    response.bridge_link_ref.strip() if response.bridge_link_ref else ""
                )
                if (
                    not resolved_scatterer_connection_id
                    or not resolved_gatherer_consumer_handle
                    or not resolved_bridge_link_ref
                ):
                    logger.warning(
                        "PersistInjectorLinkRef sync scatter/gather handle response missing fields"
                    )
                    await self._async_markJobFailed(job_id)
                    return False
                update_values["return_queue_link_ref"] = resolved_bridge_link_ref
                connectionIdsToSeed = _SyncConnectionIds(
                    producerHandle=resolved_scatterer_connection_id,
                    returnConsumerHandle=resolved_gatherer_consumer_handle,
                )

        # The write is idempotent: OpNet Manager answers the same handles for
        # the same request, so a create retried after this commit writes the
        # same ref again.
        async with self._session_maker() as session:
            try:
                async with _async_transaction(session):
                    await session.execute(
                        update(TabFlowJobs)
                        .where(TabFlowJobs.id == job_id)
                        .values(**update_values)
                    )
            except DBAPIError as exc:
                return await self._async_handleCreateStageDbError(
                    job_id,
                    exc,
                    message="PersistInjectorLinkRef failed writing flow job",
                )
        if connectionIdsToSeed is not None:
            await self._async_seedSyncConnectionIds(
                job_id=job_id,
                connectionIds=connectionIdsToSeed,
            )
        return True

    async def _async_checkControllerCreated(self, job_id: uuid.UUID) -> int:
        async with self._session_maker() as session:
            try:
                row = (
                    await session.execute(
                        select(TabFlowJobs.controller_id).where(TabFlowJobs.id == job_id)
                    )
                ).one_or_none()
            except DBAPIError:
                logger.warning("CreateFlowJobController check database error", exc_info=True)
                return flow_server_pb2.JOB_STATUS_UNKNOWN

        if row is None:
            logger.warning("CreateFlowJobController check missing job row")
            return flow_server_pb2.JOB_STATUS_UNKNOWN

        (controller_id,) = row
        if controller_id is not None:
            logger.debug(f"CreateFlowJobController check found controller controller_id={controller_id}")
            return flow_server_pb2.JOB_STATUS_UNKNOWN

        logger.warning("CreateFlowJobController check no controller")
        return flow_server_pb2.JOB_STATUS_UNKNOWN

    async def _async_createOperatorInstances(
        self,
        job_id: uuid.UUID,
        dag: dag_pb2.Dag,
    ) -> bool | None:
        async def _async_handleDbError(exc: DBAPIError, message: str) -> bool | None:
            logger.warning(message, exc_info=True)
            if sqldb_utils.isRetryableSerializationError(exc):
                return None
            await self._async_markJobFailed(job_id)
            return False

        def _isRetryableDbError(exc: BaseException) -> bool:
            return sqldb_utils.isRetryableSerializationError(exc)

        logger.debug(
            f"CreateOperatorInstances begin "
            f"dag_operator_count={len(dag.operators)} dag_link_count={len(dag.links)}"
        )
        async with self._session_maker() as session:
            try:
                async with _async_transaction(session):
                    await session.execute(
                        update(TabFlowJobs)
                        .where(TabFlowJobs.id == job_id)
                        .values(last_action_ts=func.now())
                    )
                    row = (
                        await session.execute(
                            select(
                                TabFlowJobs.controller_id,
                                TabFlowJobs.app_id,
                                TabFlowJobs.substrate,
                                TabFlowJobs.job_type,
                            )
                            .where(TabFlowJobs.id == job_id)
                        )
                    ).one_or_none()
            except DBAPIError as exc:
                return await _async_handleDbError(exc, "CreateOperatorInstances database error")

        if row is None:
            logger.warning("CreateOperatorInstances missing job row")
            return True

        controller_id, persistedAppId, persistedSubstrate, persistedJobType = row
        if controller_id is None:
            logger.warning("CreateOperatorInstances missing controller")
            await self._async_markJobFailed(job_id)
            return False
        loggingAppId = (persistedAppId or "").strip() or str(job_id)
        normalizedSubstrate = (persistedSubstrate or "").strip().lower()
        normalizedJobType = (persistedJobType or "").strip().upper()
        treatSyncRetrieverDagEgressAsBridge = (
            normalizedSubstrate == "braft"
            and normalizedJobType == _JOB_TYPE_SYNCHRONOUS
        )

        operator_names = {operator.name for operator in dag.operators if operator.name}
        if not operator_names and dag.operators:
            logger.warning("CreateOperatorInstances missing operator names")
            await self._async_markJobFailed(job_id)
            return False

        async with self._session_maker() as session:
            try:
                operator_rows = (
                    await session.execute(
                        select(
                            TabDagOperators.id,
                            TabDagOperators.name,
                            TabDagOperators.policy,
                        )
                        .where(TabDagOperators.flow_job_id == job_id)
                    )
                ).all()
            except DBAPIError as exc:
                return await _async_handleDbError(
                    exc,
                    "CreateOperatorInstances failed reading operators",
                )

        operator_ids: dict[str, uuid.UUID] = {}
        desired_counts_by_operator_name: dict[str, int] = {}
        for operator_id, name, policy_bytes in operator_rows:
            operator_ids[name] = operator_id
            desired_counts_by_operator_name[name] = self._instanceCountFromPolicyBytes(policy_bytes)
        logger.debug(
            f"CreateOperatorInstances operator rows loaded operator_count={len(operator_ids)}"
        )
        missing_operators = [name for name in operator_names if name not in operator_ids]
        if missing_operators:
            logger.warning(f"CreateOperatorInstances missing operators missing={len(missing_operators)}")
            await self._async_markJobFailed(job_id)
            return False

        async with self._session_maker() as session:
            try:
                link_rows = (
                    await session.execute(
                        select(TabDagLinks.name, TabDagLinks.link_id)
                        .where(TabDagLinks.flow_job_id == job_id)
                    )
                ).all()
            except DBAPIError as exc:
                return await _async_handleDbError(
                    exc,
                    "CreateOperatorInstances failed reading links",
                )

        link_ids = {name: link_id for (name, link_id) in link_rows}
        logger.debug(f"CreateOperatorInstances link rows loaded link_count={len(link_ids)}")

        port_links: dict[tuple[str, str, str], tuple[str, str]] = {}
        port_payloads: dict[tuple[str, str, str], bytes] = {}

        def _registerPortLink(
            *,
            operator_name: str,
            link_direction: str,
            port_name: str,
            port_kind: str,
            link_name: str,
            payload_bytes: bytes,
        ) -> bool:
            key = (operator_name, link_direction, port_name)
            if key in port_links:
                logger.warning(
                    f"CreateOperatorInstances multiple links for port "
                    f"operator={operator_name} port={port_name}"
                )
                return False
            port_links[key] = (link_name, port_kind)
            port_payloads[key] = payload_bytes
            logger.debug(
                f"CreateOperatorInstances registered port-link "
                f"operator={operator_name} direction={link_direction} "
                f"port={port_name} port_kind={port_kind} link_name={link_name}"
            )
            return True

        def _isSubportEndpoint(endpoint: dag_pb2.EndpointRef) -> bool:
            return endpoint.WhichOneof("endpoint") == "subport"

        linksByName = {link.name: link for link in dag.links if link.name}

        for link in dag.links:
            if not link.name:
                logger.warning("CreateOperatorInstances missing link name")
                await self._async_markJobFailed(job_id)
                return False

            payload_bytes = link.payload_type.SerializeToString()
            if not payload_bytes:
                logger.warning(f"CreateOperatorInstances missing link payload link_name={link.name}")
                await self._async_markJobFailed(job_id)
                return False

            try:
                link_type = self._normalizeDagLinkType(link=link)
            except ValueError:
                logger.warning(
                    f"CreateOperatorInstances unsupported link type link_name={link.name}",
                    exc_info=True,
                )
                await self._async_markJobFailed(job_id)
                return False
            singleEgressOperator, singleEgressPort = _singleEgressOperatorAndPort(link)
            egress_operator = singleEgressOperator or None
            egress_port = singleEgressPort or None
            # Every producer of the link (dataflow model §2).
            egressEndpoints = list(zip(link.egress_endpoints, _egressOperatorsAndPorts(link)))
            ingress_operator = link.ingress_operator or None
            ingress_port = link.ingress_port or None
            logger.debug(
                f"CreateOperatorInstances parsed link "
                f"link_name={link.name} link_type={link_type} "
                f"egress_endpoints={[operatorPort for _, operatorPort in egressEndpoints]} "
                f"ingress_operator={ingress_operator} ingress_port={ingress_port}"
            )

            if link_type == _LINK_TYPE_CALL:
                # Dataflow model §7.1: each CALL port is a producer of the call
                # link, the SERVICE port its consumer; both bind to the link.
                if not egressEndpoints or ingress_operator is None or ingress_port is None:
                    logger.warning("CreateOperatorInstances missing call link fields")
                    await self._async_markJobFailed(job_id)
                    return False
                for _, (callerOperator, callerPort) in egressEndpoints:
                    if callerOperator not in operator_names:
                        logger.warning("CreateOperatorInstances missing operator for call link")
                        await self._async_markJobFailed(job_id)
                        return False
                    if not _registerPortLink(
                        operator_name=callerOperator,
                        link_direction=_PORT_KIND_CALL,
                        port_name=callerPort,
                        port_kind=_PORT_KIND_CALL,
                        link_name=link.name,
                        payload_bytes=payload_bytes,
                    ):
                        await self._async_markJobFailed(job_id)
                        return False
                if ingress_operator not in operator_names:
                    logger.warning("CreateOperatorInstances missing operator for call link")
                    await self._async_markJobFailed(job_id)
                    return False
                if not _registerPortLink(
                    operator_name=ingress_operator,
                    link_direction=_PORT_KIND_SERVICE,
                    port_name=ingress_port,
                    port_kind=_PORT_KIND_SERVICE,
                    link_name=link.name,
                    payload_bytes=payload_bytes,
                ):
                    await self._async_markJobFailed(job_id)
                    return False
                continue

            if link_type in (_LINK_TYPE_REGULAR, _LINK_TYPE_GATHERER_SUBLINK):
                if not egressEndpoints or any(
                    not operatorName or not portName for _, (operatorName, portName) in egressEndpoints
                ):
                    logger.warning("CreateOperatorInstances missing egress link fields")
                    await self._async_markJobFailed(job_id)
                    return False
                if link_type == _LINK_TYPE_GATHERER_SUBLINK and len(egressEndpoints) != 1:
                    logger.warning("CreateOperatorInstances gatherer sublink must have one producer")
                    await self._async_markJobFailed(job_id)
                    return False
                if ingress_operator is None or ingress_port is None:
                    logger.warning("CreateOperatorInstances missing ingress link fields")
                    await self._async_markJobFailed(job_id)
                    return False
                if ingress_operator not in operator_names or any(
                    operatorName not in operator_names for _, (operatorName, _) in egressEndpoints
                ):
                    logger.warning("CreateOperatorInstances missing operator for link")
                    await self._async_markJobFailed(job_id)
                    return False
                skipGathererSublinkEgressRegistration = False
                if link_type == _LINK_TYPE_GATHERER_SUBLINK and (link.parent_link or "").strip():
                    parentLink = linksByName.get(link.parent_link)
                    if parentLink is not None:
                        try:
                            parentLinkType = self._normalizeDagLinkType(link=parentLink)
                        except ValueError:
                            parentLinkType = ""
                        if (
                            parentLinkType == _LINK_TYPE_REGULAR
                            and (egress_operator, egress_port) in _egressOperatorsAndPorts(parentLink)
                        ):
                            # Prefer the parent regular link binding when both regular and
                            # virtual gatherer-sublink edges reference the same egress port.
                            skipGathererSublinkEgressRegistration = True

                for egressEndpoint, (producerOperator, producerPort) in egressEndpoints:
                    if _isSubportEndpoint(egressEndpoint) or skipGathererSublinkEgressRegistration:
                        continue
                    if not _registerPortLink(
                        operator_name=producerOperator,
                        link_direction="EGRESS",
                        port_name=producerPort,
                        port_kind="EGRESS",
                        link_name=link.name,
                        payload_bytes=payload_bytes,
                    ):
                        await self._async_markJobFailed(job_id)
                        return False
                if not _isSubportEndpoint(link.ingress_endpoint):
                    if not _registerPortLink(
                        operator_name=ingress_operator,
                        link_direction="INGRESS",
                        port_name=ingress_port,
                        port_kind="INGRESS",
                        link_name=link.name,
                        payload_bytes=payload_bytes,
                    ):
                        await self._async_markJobFailed(job_id)
                        return False
                continue

            if link_type in (_LINK_TYPE_SYNC_INJECTOR, _LINK_TYPE_ASYNC_INJECTOR):
                if link.egress_endpoints:
                    logger.warning(
                        f"CreateOperatorInstances invalid injector egress fields "
                        f"link_name={link.name}"
                    )
                    await self._async_markJobFailed(job_id)
                    return False
                if ingress_operator is None or ingress_port is None:
                    logger.warning(
                        f"CreateOperatorInstances missing injector ingress fields "
                        f"link_name={link.name}"
                    )
                    await self._async_markJobFailed(job_id)
                    return False
                if ingress_operator not in operator_names:
                    logger.warning("CreateOperatorInstances missing ingress operator for link")
                    await self._async_markJobFailed(job_id)
                    return False
                ingress_port_kind = (
                    "INGRESS_BRIDGE"
                    if ingress_operator == dag.dag_ingress.operator and ingress_port == dag.dag_ingress.port
                    else "INGRESS"
                )
                if not _registerPortLink(
                    operator_name=ingress_operator,
                    link_direction="INGRESS",
                    port_name=ingress_port,
                    port_kind=ingress_port_kind,
                    link_name=link.name,
                    payload_bytes=payload_bytes,
                ):
                    await self._async_markJobFailed(job_id)
                    return False
                continue

            if link_type == _LINK_TYPE_SYNC_RETRIEVER:
                if ingress_operator is not None or ingress_port is not None:
                    logger.warning(
                        f"CreateOperatorInstances invalid deadend ingress fields "
                        f"link_name={link.name}"
                    )
                    await self._async_markJobFailed(job_id)
                    return False
                if egress_operator is None or egress_port is None:
                    logger.warning(
                        f"CreateOperatorInstances missing deadend egress fields "
                        f"link_name={link.name}"
                    )
                    await self._async_markJobFailed(job_id)
                    return False
                if egress_operator not in operator_names:
                    logger.warning("CreateOperatorInstances missing egress operator for link")
                    await self._async_markJobFailed(job_id)
                    return False
                egress_port_kind = (
                    "EGRESS_BRIDGE"
                    if treatSyncRetrieverDagEgressAsBridge
                    else "EGRESS"
                )
                if not _registerPortLink(
                    operator_name=egress_operator,
                    link_direction="EGRESS",
                    port_name=egress_port,
                    port_kind=egress_port_kind,
                    link_name=link.name,
                    payload_bytes=payload_bytes,
                ):
                    await self._async_markJobFailed(job_id)
                    return False
                continue

        logger.debug(
            f"CreateOperatorInstances link registration complete "
            f"port_link_count={len(port_links)}"
        )
        scatterPortLinkByOperatorPort: dict[tuple[str, str], str] = {}
        gatherPortLinkByOperatorPort: dict[tuple[str, str], str] = {}
        linkGroupsByName = {
            (group.name or "").strip(): group
            for group in dag.link_groups
            if (group.name or "").strip()
        }
        for groupBinding in dag.scatter_gather_group_bindings:
            scattererGroupName = (groupBinding.scatterer_group or "").strip()
            gathererGroupName = (groupBinding.gatherer_group or "").strip()
            scattererGroup = linkGroupsByName.get(scattererGroupName)
            gathererGroup = linkGroupsByName.get(gathererGroupName)
            if scattererGroup is None or gathererGroup is None:
                logger.warning(
                    "CreateOperatorInstances missing link_group for scatter/gather binding "
                    "scatterer_group=%s gatherer_group=%s",
                    scattererGroupName,
                    gathererGroupName,
                )
                await self._async_markJobFailed(job_id)
                return False

            scattererOperatorName = (scattererGroup.anchor_port.operator or "").strip()
            scattererPortName = (scattererGroup.anchor_port.port or "").strip()
            gathererOperatorName = (gathererGroup.anchor_port.operator or "").strip()
            gathererPortName = (gathererGroup.anchor_port.port or "").strip()
            if (
                not scattererOperatorName
                or not scattererPortName
                or not gathererOperatorName
                or not gathererPortName
            ):
                logger.warning(
                    "CreateOperatorInstances scatter/gather binding is missing anchor ports "
                    "scatterer_group=%s gatherer_group=%s",
                    scattererGroupName,
                    gathererGroupName,
                )
                await self._async_markJobFailed(job_id)
                return False

            scattererSublinkNamesBySubport = {
                (sublink.subport or "").strip(): (sublink.link_name or "").strip()
                for sublink in scattererGroup.sublinks
                if (sublink.subport or "").strip() and (sublink.link_name or "").strip()
            }
            if not scattererSublinkNamesBySubport:
                logger.warning(
                    "CreateOperatorInstances scatterer link_group has no sublinks "
                    "link_group=%s",
                    scattererGroupName,
                )
                await self._async_markJobFailed(job_id)
                return False

            gathererRootLinkName = (gathererGroup.root_link or "").strip()
            if not gathererRootLinkName:
                gathererSublinkNames = [
                    (sublink.link_name or "").strip()
                    for sublink in gathererGroup.sublinks
                    if (sublink.link_name or "").strip()
                ]
                gathererParentLinkNames = {
                    sublinkName.rsplit("/", 1)[0]
                    for sublinkName in gathererSublinkNames
                    if "/" in sublinkName
                }
                if len(gathererParentLinkNames) == 1:
                    gathererRootLinkName = next(iter(gathererParentLinkNames))
            if not gathererRootLinkName:
                logger.warning(
                    "CreateOperatorInstances gatherer link_group is missing root_link "
                    "link_group=%s",
                    gathererGroupName,
                )
                await self._async_markJobFailed(job_id)
                return False

            scattererRepresentativeLinkName = sorted(scattererSublinkNamesBySubport.values())[0]
            scattererKey = (scattererOperatorName, scattererPortName)
            gathererKey = (gathererOperatorName, gathererPortName)
            existingScattererLink = scatterPortLinkByOperatorPort.get(scattererKey)
            if existingScattererLink is not None and existingScattererLink != scattererRepresentativeLinkName:
                logger.warning(
                    "CreateOperatorInstances scatter port has conflicting scatterer links "
                    "operator=%s port=%s first=%s second=%s",
                    scattererOperatorName,
                    scattererPortName,
                    existingScattererLink,
                    scattererRepresentativeLinkName,
                )
                await self._async_markJobFailed(job_id)
                return False
            scatterPortLinkByOperatorPort[scattererKey] = scattererRepresentativeLinkName

            existingGathererRoot = gatherPortLinkByOperatorPort.get(gathererKey)
            if existingGathererRoot is not None and existingGathererRoot != gathererRootLinkName:
                logger.warning(
                    "CreateOperatorInstances gather port has conflicting gatherer root links "
                    "operator=%s port=%s first=%s second=%s",
                    gathererOperatorName,
                    gathererPortName,
                    existingGathererRoot,
                    gathererRootLinkName,
                )
                await self._async_markJobFailed(job_id)
                return False
            gatherPortLinkByOperatorPort[gathererKey] = gathererRootLinkName

        desiredInstances: list[_DesiredLogicalInstanceSpec] = []
        for operator in dag.operators:
            if not operator.name:
                logger.warning("CreateOperatorInstances missing operator name")
                await self._async_markJobFailed(job_id)
                return False
            operator_id = operator_ids.get(operator.name)
            if operator_id is None:
                logger.warning("CreateOperatorInstances missing operator id")
                await self._async_markJobFailed(job_id)
                return False
            port_specs: list[opnet_controller_pb2.OpNetPortCreateSpec] = []
            if operator.ports:
                for port in operator.ports:
                    if not port.name:
                        logger.warning("CreateOperatorInstances missing port name")
                        await self._async_markJobFailed(job_id)
                        return False
                    if port.direction == dag_pb2.Port.INGRESS:
                        link_direction = "INGRESS"
                        port_kind = (
                            "INGRESS_BRIDGE"
                            if operator.name == dag.dag_ingress.operator and port.name == dag.dag_ingress.port
                            else "INGRESS"
                        )
                    elif port.direction == dag_pb2.Port.EGRESS:
                        link_direction = "EGRESS"
                        isSyncRetrieverDagEgress = (
                            treatSyncRetrieverDagEgressAsBridge
                            and
                            bool(dag.dag_egress.operator)
                            and operator.name == dag.dag_egress.operator
                            and port.name == dag.dag_egress.port
                            and any(
                                self._normalizeDagLinkType(link=link) == _LINK_TYPE_SYNC_RETRIEVER
                                and _singleEgressOperatorAndPort(link) == (operator.name, port.name)
                                for link in dag.links
                            )
                        )
                        port_kind = (
                            "EGRESS_BRIDGE"
                            if (
                                (
                                    dag.dag_egress.operator
                                    and operator.name == dag.dag_egress.operator
                                    and port.name == dag.dag_egress.port
                                )
                                or isSyncRetrieverDagEgress
                            )
                            else "EGRESS"
                        )
                    elif port.direction == dag_pb2.Port.CALL:
                        link_direction = _PORT_KIND_CALL
                        port_kind = _PORT_KIND_CALL
                    elif port.direction == dag_pb2.Port.SERVICE:
                        link_direction = _PORT_KIND_SERVICE
                        port_kind = _PORT_KIND_SERVICE
                    else:
                        logger.warning("CreateOperatorInstances missing port direction")
                        await self._async_markJobFailed(job_id)
                        return False
                    key = (operator.name, link_direction, port.name)
                    link_info = port_links.get(key)
                    if link_info is None:
                        logger.warning(f"CreateOperatorInstances missing link for port operator={operator.name} port={port.name}")
                        await self._async_markJobFailed(job_id)
                        return False
                    link_name, inferred_port_kind = link_info
                    if inferred_port_kind != port_kind:
                        logger.warning(
                            f"CreateOperatorInstances port kind mismatch "
                            f"operator={operator.name} port={port.name} "
                            f"link_name={link_name} expected={inferred_port_kind} actual={port_kind}"
                        )
                        await self._async_markJobFailed(job_id)
                        return False
                    link_id = link_ids.get(link_name)
                    if link_id is None:
                        logger.warning(f"CreateOperatorInstances missing link id for port link={link_name}")
                        await self._async_markJobFailed(job_id)
                        return False
                    link_payload = port_payloads[key]
                    port_payload = port.payload_type.SerializeToString()
                    if port_payload and port_payload != link_payload:
                        logger.warning(f"CreateOperatorInstances payload mismatch operator={operator.name} port={port.name}")
                        await self._async_markJobFailed(job_id)
                        return False
                    payload_bytes = port_payload or link_payload
                    port_specs.append(
                        opnet_controller_pb2.OpNetPortCreateSpec(
                            name=port.name,
                            kind=inferred_port_kind,
                            payload_type=payload_bytes,
                            link_id=str(link_id),
                        )
                    )
            else:
                for (operator_name, direction, port_name), (link_name, port_kind) in port_links.items():
                    if operator_name != operator.name:
                        continue
                    link_id = link_ids.get(link_name)
                    if link_id is None:
                        logger.warning(f"CreateOperatorInstances missing link id for port link={link_name}")
                        await self._async_markJobFailed(job_id)
                        return False
                    port_specs.append(
                        opnet_controller_pb2.OpNetPortCreateSpec(
                            name=port_name,
                            kind=port_kind,
                            payload_type=port_payloads[(operator_name, direction, port_name)],
                            link_id=str(link_id),
                        )
                    )

            for scatterPort in operator.scatter_ports:
                scatterPortName = (scatterPort.name or "").strip()
                if not scatterPortName:
                    logger.warning("CreateOperatorInstances scatter port missing name")
                    await self._async_markJobFailed(job_id)
                    return False
                if any(existingPort.name == scatterPortName for existingPort in port_specs):
                    logger.warning(
                        "CreateOperatorInstances duplicate node port name for scatter port "
                        "operator=%s port=%s",
                        operator.name,
                        scatterPortName,
                    )
                    await self._async_markJobFailed(job_id)
                    return False
                scattererLinkName = scatterPortLinkByOperatorPort.get((operator.name, scatterPortName))
                if scattererLinkName is None:
                    logger.warning(
                        "CreateOperatorInstances missing scatterer link for scatter port "
                        "operator=%s scatter_port=%s",
                        operator.name,
                        scatterPortName,
                    )
                    await self._async_markJobFailed(job_id)
                    return False
                scattererLinkId = link_ids.get(scattererLinkName)
                if scattererLinkId is None:
                    logger.warning(
                        "CreateOperatorInstances missing scatterer link id for scatter port "
                        "operator=%s scatter_port=%s link_name=%s",
                        operator.name,
                        scatterPortName,
                        scattererLinkName,
                    )
                    await self._async_markJobFailed(job_id)
                    return False
                scatterPortPayload = _resolveScatterGatherPortPayloadType(
                    subports=list(scatterPort.egress_subports),
                ).SerializeToString()
                port_specs.append(
                    opnet_controller_pb2.OpNetPortCreateSpec(
                        name=scatterPortName,
                        kind=_PORT_KIND_SCATTER,
                        payload_type=scatterPortPayload,
                        link_id=str(scattererLinkId),
                    )
                )

            for gatherPort in operator.gather_ports:
                gatherPortName = (gatherPort.name or "").strip()
                if not gatherPortName:
                    logger.warning("CreateOperatorInstances gather port missing name")
                    await self._async_markJobFailed(job_id)
                    return False
                if any(existingPort.name == gatherPortName for existingPort in port_specs):
                    logger.warning(
                        "CreateOperatorInstances duplicate node port name for gather port "
                        "operator=%s port=%s",
                        operator.name,
                        gatherPortName,
                    )
                    await self._async_markJobFailed(job_id)
                    return False
                gathererRootLinkName = gatherPortLinkByOperatorPort.get((operator.name, gatherPortName))
                if gathererRootLinkName is None:
                    logger.warning(
                        "CreateOperatorInstances missing gatherer root link for gather port "
                        "operator=%s gather_port=%s",
                        operator.name,
                        gatherPortName,
                    )
                    await self._async_markJobFailed(job_id)
                    return False
                gathererRootLinkId = link_ids.get(gathererRootLinkName)
                if gathererRootLinkId is None:
                    logger.warning(
                        "CreateOperatorInstances missing gatherer root link id for gather port "
                        "operator=%s gather_port=%s root_link=%s",
                        operator.name,
                        gatherPortName,
                        gathererRootLinkName,
                    )
                    await self._async_markJobFailed(job_id)
                    return False
                gatherPortPayload = _resolveScatterGatherPortPayloadType(
                    subports=list(gatherPort.ingress_subports),
                ).SerializeToString()
                port_specs.append(
                    opnet_controller_pb2.OpNetPortCreateSpec(
                        name=gatherPortName,
                        kind=_PORT_KIND_GATHER,
                        payload_type=gatherPortPayload,
                        link_id=str(gathererRootLinkId),
                    )
                )

            logger.debug(
                f"CreateOperatorInstances operator port specs prepared "
                f"operator={operator.name} port_spec_count={len(port_specs)}"
            )
            desired_count = desired_counts_by_operator_name.get(operator.name, 1)
            for index in range(desired_count):
                slotKey = _LogicalOperatorSlotKey(
                    operatorId=operator_id,
                    operatorName=operator.name,
                    slotIndex=index,
                )
                desiredInstances.append(
                    _DesiredLogicalInstanceSpec(
                        slotKey=slotKey,
                        controllerId=controller_id,
                        attempt=1,
                        portSpecs=tuple(port_specs),
                        kvStores=tuple(operator.kv_stores),
                    )
                )

        if not desiredInstances:
            logger.info("CreateOperatorInstances completed with no operators")
            return True
        try:
            existingInstances = await self._async_loadMaterializedInstancesForJob(job_id)
        except DBAPIError as exc:
            return await _async_handleDbError(
                exc,
                "CreateOperatorInstances failed reading existing instances",
            )

        createExecutorSemaphore = asyncio.Semaphore(self._createExecutorsMaxParallelism)

        async def _async_spinUpMissingInstance(
            desiredInstance: _DesiredLogicalInstanceSpec,
        ) -> tuple[_LogicalOperatorSlotKey, _MaterializedLogicalInstance]:
            async with createExecutorSemaphore:
                materializedInstance = await self._async_spinUpLogicalInstance(
                    jobId=job_id,
                    loggingAppId=loggingAppId,
                    desiredInstance=desiredInstance,
                )
                await self._async_refreshActiveMutationLease(jobId=job_id)
            return desiredInstance.slotKey, materializedInstance

        async def _async_backfillMissingExecutor(
            existingInstance: _MaterializedLogicalInstance,
        ) -> tuple[_LogicalOperatorSlotKey, _MaterializedLogicalInstance]:
            async with createExecutorSemaphore:
                materializedInstance = (
                    await self._async_createExecutorForMaterializedLogicalInstance(
                        jobId=job_id,
                        loggingAppId=loggingAppId,
                        materializedInstance=existingInstance,
                    )
                )
                await self._async_refreshActiveMutationLease(jobId=job_id)
            return existingInstance.slotKey, materializedInstance

        missingSpinUpTasks: list[
            tuple[_DesiredLogicalInstanceSpec, asyncio.Task[tuple[_LogicalOperatorSlotKey, _MaterializedLogicalInstance]]]
        ] = []
        executorBackfillTasks: list[
            tuple[_MaterializedLogicalInstance, asyncio.Task[tuple[_LogicalOperatorSlotKey, _MaterializedLogicalInstance]]]
        ] = []
        for desiredInstance in desiredInstances:
            existingInstance = existingInstances.get(desiredInstance.slotKey)
            if existingInstance is None:
                missingSpinUpTasks.append(
                    (
                        desiredInstance,
                        asyncio.create_task(_async_spinUpMissingInstance(desiredInstance)),
                    )
                )
                continue

            if existingInstance.executorId is None:
                executorBackfillTasks.append(
                    (
                        existingInstance,
                        asyncio.create_task(_async_backfillMissingExecutor(existingInstance)),
                    )
                )

        missingSlotCount = len(missingSpinUpTasks)
        if missingSpinUpTasks:
            for desiredInstance, task in missingSpinUpTasks:
                try:
                    slotKey, materializedInstance = await task
                    existingInstances[slotKey] = materializedInstance
                except Exception as exc:
                    if _isRetryableDbError(exc):
                        logger.warning(
                            "CreateOperatorInstances spin-up hit retryable database error",
                            exc_info=True,
                        )
                        return None
                    failureReason = str(exc).strip() or None
                    logger.warning(
                        "CreateOperatorInstances spin-up failed reason=%s",
                        failureReason or "<none>",
                    )
                    await self._async_markJobFailed(job_id, reason=failureReason)
                    return False

        if executorBackfillTasks:
            for existingInstance, task in executorBackfillTasks:
                try:
                    slotKey, materializedInstance = await task
                    existingInstances[slotKey] = materializedInstance
                except Exception as exc:
                    if _isRetryableDbError(exc):
                        logger.warning(
                            "CreateOperatorInstances executor backfill hit retryable database error",
                            exc_info=True,
                        )
                        return None
                    failureReason = str(exc).strip() or None
                    logger.warning(
                        "CreateOperatorInstances executor backfill failed reason=%s",
                        failureReason or "<none>",
                    )
                    await self._async_markJobFailed(job_id, reason=failureReason)
                    return False

        async with self._session_maker() as session:
            try:
                async with _async_transaction(session):
                    await session.execute(
                        update(TabFlowJobs)
                        .where(TabFlowJobs.id == job_id)
                        .values(last_action_ts=func.now())
                    )
            except DBAPIError as exc:
                return await _async_handleDbError(
                    exc,
                    "CreateOperatorInstances failed persisting instances",
                )

        if missingSlotCount == 0:
            logger.info("CreateOperatorInstances completed with no missing nodes")
            return True

        logger.info(f"CreateOperatorInstances completed missing={missingSlotCount}")
        return True



def addFlowServerServiceToServer(
    service: FlowServerService,
    server,
) -> None:
    """Attach the FlowServer servicer to a grpclib server instance."""
    if hasattr(server, "add_service"):
        server.add_service(service)
    elif hasattr(server, "services"):
        server.services.append(service)
    else:  # pragma: no cover - defensive: unexpected server type
        raise TypeError("Server does not support grpclib service registration.")
