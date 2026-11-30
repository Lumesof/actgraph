"""Turns one `OperatorWorkload` into the local instance directory, sidecar argv,
and Docker run spec -- and refuses the workloads that cannot work locally.

Everything here is pure and deterministic given the workload plus the executor's
own configuration. Nothing in this module touches the filesystem, spawns a
process, or talks to Docker, which is what makes the invariants below assertable
without a daemon and what lets Launch validate a workload *before* it has caused
any side effect.

Three invariants are easy to "simplify" away and each has a regression test:

1. **`operator_container.argv` and `.env` pass through byte for byte.** The whole
   value of this backend is that an operator image which works here has resolved
   the same argv, the same environment, and the same socket path it will resolve
   in a Pod. Normalizing, reordering, injecting, or dropping one element converts
   the harness from evidence into noise, because the difference would first be
   observed in production.
2. **The sidecar's argv comes from `sidecar_container.argv`.** Only
   `--braft_opnet_sidecar_bind` is rewritten, and
   `--braft_opnet_sidecar_node_bind_token_path` is appended for the token file
   this backend writes. This is not an aesthetic choice:
   `--braft_opnet_sidecar_opnet_ports` and the OpNet-side job id are rendered
   only into that argv and exist nowhere else in the payload, so a sidecar
   launched from a locally-invented argv binds no ports and the job hangs at
   readiness with nothing naming the cause.
3. **The operator keeps the Pod-contract socket path.** The instance directory
   is bind-mounted at the directory the workload's own `sidecar_bind_target`
   names, so the operator resolves `unix:///var/run/lumeflow/opnet/sidecar.sock`
   unchanged. Only the *sidecar's* view of where it created the socket differs.

What is ignored, and ignored wholesale: `sidecar_container.image` (there is no
sidecar container -- the binary is executor configuration) and the entire
`kubernetes_placement` submessage (it describes a scheduler and a kubelet that a
single machine does not have).
"""

from __future__ import annotations

import hashlib
import json
import os
from dataclasses import dataclass, field
from typing import Mapping, Sequence

from lumecode.actgraph.runtime.v1.executor import executor_control_service_pb2
from lumecode.actgraph.runtime.v1.executor.local.docker_api import ContainerRunSpec

# --- Sidecar flags ----------------------------------------------------------
# Spelled here rather than imported from `flow_server/kubernetes_launch.py`,
# which is where they are rendered, because this package must not depend on Flow
# Server. `tests/local_launch_spec_test.py` asserts the two spellings agree, so a
# rename cannot drift silently.
SIDECAR_FLAG_BIND = "--braft_opnet_sidecar_bind"
SIDECAR_FLAG_OPNET_PORTS = "--braft_opnet_sidecar_opnet_ports"
SIDECAR_FLAG_SHUTDOWN_GRACE_MS = "--braft_opnet_sidecar_shutdown_grace_ms"
#: Rendered by this backend, never by Flow Server: the path is where this
#: backend writes the node bind token. Restated rather than imported from
#: `executor/kubernetes/kubernetes_identity.py`, which renders the Pod's;
#: `tests/local_launch_spec_test.py` pins the two spellings together.
SIDECAR_FLAG_NODE_BIND_TOKEN_PATH = "--braft_opnet_sidecar_node_bind_token_path"

#: The sidecar's own default for `--braft_opnet_sidecar_shutdown_grace_ms`. Used
#: only to size the wait after SIGTERM when the workload's argv does not set it.
DEFAULT_SIDECAR_SHUTDOWN_GRACE_MS = 15000

# --- Pod contract -----------------------------------------------------------
#: The directory the operator container mounts the socket at. This is the Pod
#: contract, decided by the Kubernetes execution design and restated here rather
#: than imported so this package depends on nothing under `executor/kubernetes/`.
#: `tests/local_launch_spec_test.py` pins it against `kubernetes_identity`.
EXPECTED_OPNET_MOUNT_PATH = "/var/run/lumeflow/opnet"

# --- Local identity ---------------------------------------------------------
#: There are no namespaces on one machine. The value is written into the
#: reconcile snapshot's `namespace` field so the row shape matches the Kubernetes
#: one and a reader can tell which backend produced it.
LOCAL_NAMESPACE = "local"
CONTAINER_NAME_PREFIX = "lf-op"
ID_PREFIX_LENGTH = 8

LABEL_APP_KEY = "app"
LABEL_APP_VALUE = "lumeflow-operator"
LABEL_JOB_ID_KEY = "lumeflow-job-id"
LABEL_EXECUTOR_ID_KEY = "lumeflow-executor-id"
LABEL_OPERATOR_NAME_KEY = "lumeflow-operator-name"
LABEL_SPEC_HASH_KEY = "lumeflow-spec-hash"
#: Whose run this container belongs to. The value is the *process* run token of
#: the interpreter that created it -- `local_cleanup.PROCESS_RUN_TOKEN` -- and
#: not a constant like `lumeflow`, because the only question the label is ever
#: asked is "did this process create this container", by a crash sweep deciding
#: what it is allowed to delete. A constant value would answer "some Lumeflow
#: run did", which is the answer that deletes a concurrently running stack's
#: live operator.
#:
#: The key lives here, with the rest of the label vocabulary, rather than beside
#: the token in `local_cleanup`, and the dependency only points one way. This
#: module is the only one that renders labels, and it imports
#: `executor_control_service_pb2`; `local_cleanup` imports the standard library
#: and nothing else, because its code runs inside a signal handler and every
#: import it takes is one more module whose lock a handler can deadlock on. So
#: the key cannot live there and be used here without dragging the proto into a
#: signal path, and it cannot live there and be imported from here without
#: `local_cleanup` gaining a dependency it deliberately does not have.
#:
#: The token travels the other way -- in, as a parameter -- so that nothing in
#: this renderer reads process state and every pure test of it stays a pure test.
LABEL_MANAGED_BY_KEY = "lumeflow-managed-by"

#: Labels that describe *this run* rather than *this workload*, and so must not
#: reach `computeCanonicalSpecHash`.
#:
#: `LABEL_SPEC_HASH_KEY` for the obvious reason -- a digest cannot cover itself.
#: `LABEL_MANAGED_BY_KEY` for a much less obvious one, and it is the bug this
#: frozenset exists to prevent: its value differs in every interpreter, so a
#: hash that covered it would differ between processes for one unchanged
#: workload. `_requireMatchingContainer` compares the intended hash against the
#: one on the container, so the next process to Launch the same workload would
#: find a hash mismatch and raise `LocalSpecConflictError` -- reporting "the
#: container does not match the intended workload" about a container that
#: matches it in every respect except which process made it.
#:
#: The hash is not the only equality that could bite, and the next person to
#: touch adoption should know it. The Kubernetes backend adopts on *full label
#: equality* -- `kubernetes_executor._requireMatchingResource` compares
#: `observedLabels == dict(intended.identityLabels)` -- while this backend's
#: `_requireMatchingContainer` reads only the spec hash and `_containerIsOwned`
#: reads only the executor-id label. That difference is the entire reason this
#: exclusion is sufficient. A local path that adopted the Kubernetes pattern
#: would break on `LABEL_MANAGED_BY_KEY` immediately and in a way no hash
#: exclusion can repair: a per-process value can never satisfy label equality
#: across two processes, so the label would have to be excluded from that
#: comparison too.
_LABELS_EXCLUDED_FROM_SPEC_HASH = frozenset(
    (
        LABEL_SPEC_HASH_KEY,
        LABEL_MANAGED_BY_KEY,
    )
)

#: Files inside the instance directory.
SIDECAR_LOG_FILE_NAME = "sidecar.log"
OPERATOR_LOG_FILE_NAME = "operator.log"
INSTANCE_FILE_NAME = "instance.json"
#: The sidecar subprocess's pid, written once at spawn and **never read back**.
#:
#: It is there so a human debugging a wedged run can `kill -QUIT` or `gdb` the
#: sidecar without grepping a log for the pid the executor already knew. Reading
#: it back would be cross-run state, and cross-run state about a pid is exactly
#: what this package refuses to trust: `local_cleanup._processHasExited` handles
#: `ChildProcessError` precisely because a pid outlives its process and the
#: kernel hands it to somebody else, so a recorded integer proves nothing about
#: who holds it now. A file on disk is a weaker version of that same integer --
#: it can also outlive the whole interpreter -- so nothing in this package may
#: take a decision from it.
SIDECAR_PID_FILE_NAME = "sidecar.pid"

#: Every regular file this executor creates inside an instance directory, and so
#: the only names a cleanup may unlink. The socket is deliberately absent: its
#: basename comes from the workload's own `sidecar_bind_target` and is not a
#: constant, so it is reached through `IntendedLocalWorkload.hostSocketPath`
#: instead.
#:
#: A cleanup unlinks exactly these and then `rmdir`s. It never walks the
#: directory and never uses `shutil.rmtree`: an unexpected file making the
#: `rmdir` fail is the *correct* outcome, because a file this tuple does not
#: name is a file this code does not understand, which is precisely the moment
#: not to delete a directory.
MANAGED_INSTANCE_FILE_NAMES = (
    SIDECAR_LOG_FILE_NAME,
    OPERATOR_LOG_FILE_NAME,
    INSTANCE_FILE_NAME,
    SIDECAR_PID_FILE_NAME,
)

#: The node bind token's home (design §5, §10.6): a directory **beside** the
#: instance directory, never inside it, because the instance directory is
#: bind-mounted into the operator container and the token must not be. Its
#: location is what keeps the token from the operator, which may run as root; the
#: modes keep it from other users of the machine. The sidecar is a subprocess of
#: this process and runs as its user, so owner-only modes are enough for it.
NODE_BIND_TOKEN_DIR_SUFFIX = "-node-bind"
NODE_BIND_TOKEN_FILE_NAME = "token"
NODE_BIND_TOKEN_DIR_MODE = 0o700
NODE_BIND_TOKEN_FILE_MODE = 0o400

#: Mode `0750`, not `mkdtemp`'s `0700`. The socket is created `0660` and the
#: operator container joins its owning group, so the added group needs the
#: directory's execute bit to traverse into it. `0750` grants exactly that and
#: nothing to the world; the socket's own `0660` still decides who may connect.
INSTANCE_DIR_MODE = 0o750
#: The fallback for topologies where `--group-add` cannot work -- a rootless or
#: remote daemon that does not share the host's group namespace. Selected only by
#: explicit configuration and logged loudly, because it grants every process on
#: the machine write access to the operator's transport.
INSTANCE_DIR_MODE_WORLD_WRITABLE = 0o777

#: The `--add-host` entry `LocalExecutorConfig.hostGatewayAlias` switches on.
#: Never added by default. See that field for why.
HOST_GATEWAY_ALIAS_HOSTS = {"host.docker.internal": "host-gateway"}

#: `/tmp`, and deliberately never `TEST_TMPDIR`. The socket path has to be
#: resolvable by the **Docker daemon**, which does not run inside the Bazel
#: sandbox; a sandbox path is frequently not visible to it, and the bind mount
#: then either fails or silently mounts an empty directory. Anchoring here is why
#: this works identically under `bazel run` and `bazel test` -- the alternative
#: works under one and fails under the other, which is an expensive afternoon.
DEFAULT_INSTANCE_ROOT = "/tmp"


@dataclass(frozen=True)
class LocalExecutorConfig:
    """Machine-level settings for the local backend. Not per-job inputs.

    Every default here is the one with **cluster parity**: an operator launched
    under the defaults sees exactly what a Pod gives it, and each field that
    departs from that has to be switched on deliberately, by a caller that knows
    why.
    """

    #: Where per-instance directories are created. `/tmp` and deliberately never
    #: `TEST_TMPDIR`; see `DEFAULT_INSTANCE_ROOT`.
    instanceRoot: str = DEFAULT_INSTANCE_ROOT

    #: Widen the instance directory and socket to world access instead of relying
    #: on `docker run --group-add`. For topologies where the added group cannot
    #: work -- a rootless or remote daemon that does not share the host's group
    #: namespace -- and nothing else. It grants every process on the machine
    #: access to the operator's transport, so it is logged loudly when selected.
    worldWritableSocketDir: bool = False

    #: Add `--add-host host.docker.internal:host-gateway` to the operator
    #: container.
    #:
    #: **Off by default, and that default is the point.** A Pod has no equivalent
    #: of this name, so an operator that resolves it works locally and fails in a
    #: cluster -- the silent divergence this backend exists to prevent. It does
    #: not travel through argv or environment, so the byte-for-byte guarantee
    #: does not catch it either, which makes it worse than a visible difference
    #: rather than better.
    #:
    #: It exists because a *test fixture* may legitimately need to call back into
    #: the harness that launched it -- the even-odd async evaluator reports its
    #: verdicts to a collector on the host. `StandaloneGraphTestDriver` switches
    #: it on for its own fixtures, knowingly, at one site. Nothing else should.
    #:
    #: On Docker Desktop the name resolves anyway; on Linux it does not. The
    #: alias grants no reachability the container lacked -- the gateway is its
    #: default route -- it only gives that address a stable name.
    hostGatewayAlias: bool = False

    def resolveExtraHosts(self) -> dict[str, str]:
        return dict(HOST_GATEWAY_ALIAS_HOSTS) if self.hostGatewayAlias else {}

    def resolveSocketGroupId(self, processGroupId: int) -> str:
        """The gid `docker run --group-add` receives, or none in the fallback."""
        return "" if self.worldWritableSocketDir else str(processGroupId)

    def resolveInstanceDirMode(self) -> int:
        return (
            INSTANCE_DIR_MODE_WORLD_WRITABLE
            if self.worldWritableSocketDir
            else INSTANCE_DIR_MODE
        )


class LocalWorkloadValidationError(ValueError):
    """A workload cannot be launched locally, named before any side effect.

    A `ValueError` because `ExecutorControlService` already maps that to
    `INVALID_ARGUMENT`, which is the right answer: validation runs before the
    instance directory exists, before the sidecar is spawned, and before the
    reconciliation state advances, so nothing needs undoing.
    """


@dataclass(frozen=True)
class IntendedLocalWorkload:
    """The complete, deterministic rendering of one local operator instance."""

    jobId: str
    executorId: str
    operatorName: str
    containerName: str
    instanceDir: str
    #: Where the *sidecar* binds on the host.
    hostSocketPath: str
    #: Where the *operator* sees the same socket, unchanged from the workload.
    containerSocketPath: str
    #: The directory bind-mounted into the container: the container-side parent
    #: of `containerSocketPath`.
    containerMountPath: str
    sidecarArgv: tuple[str, ...]
    sidecarEnv: Mapping[str, str]
    operatorRunSpec: ContainerRunSpec
    canonicalSpecHash: str
    sidecarShutdownGraceMs: int
    #: Where the node bind token is written for the sidecar, outside every
    #: directory mounted into the operator container. The token's value is not
    #: held here: this dataclass is kept for the executor's lifetime and its
    #: repr is the kind of thing a log line prints.
    nodeBindTokenDir: str
    nodeBindTokenPath: str
    identityLabels: Mapping[str, str] = field(default_factory=dict)

    def getSidecarLogPath(self) -> str:
        return os.path.join(self.instanceDir, SIDECAR_LOG_FILE_NAME)

    def getOperatorLogPath(self) -> str:
        return os.path.join(self.instanceDir, OPERATOR_LOG_FILE_NAME)

    def getInstanceFilePath(self) -> str:
        return os.path.join(self.instanceDir, INSTANCE_FILE_NAME)

    def getSidecarPidPath(self) -> str:
        """Where the sidecar's pid is written for a human. Never read back."""
        return os.path.join(self.instanceDir, SIDECAR_PID_FILE_NAME)

    def getManagedInstanceFilePaths(self) -> tuple[str, ...]:
        """Every path a cleanup may unlink, socket included.

        The socket is appended rather than living in
        `MANAGED_INSTANCE_FILE_NAMES` because its basename is the workload's,
        not this module's -- `sidecar_bind_target` names it.
        """
        return (
            *(
                os.path.join(self.instanceDir, fileName)
                for fileName in MANAGED_INSTANCE_FILE_NAMES
            ),
            self.hostSocketPath,
        )

    def renderInstanceRecord(self) -> str:
        """The `instance.json` body: what a human needs to find this instance.

        Written for the operator developer staring at a wedged run, not for the
        executor -- nothing reads it back. Every value in it is recomputable, so
        a corrupt or missing file is a debugging inconvenience and never a
        correctness input.
        """
        return json.dumps(
            {
                "job_id": self.jobId,
                "executor_id": self.executorId,
                "operator_name": self.operatorName,
                "container_name": self.containerName,
                "host_socket_path": self.hostSocketPath,
                "container_socket_path": self.containerSocketPath,
                "sidecar_argv": list(self.sidecarArgv),
                "operator_image": self.operatorRunSpec.image,
                "operator_argv": list(self.operatorRunSpec.command),
                "canonical_spec_hash": self.canonicalSpecHash,
            },
            indent=2,
            sort_keys=True,
        )


def buildContainerName(*, jobId: str, executorId: str) -> str:
    """The deterministic container name, mirroring the Deployment name shape.

    Deterministic so that a Launch whose response was lost addresses the same
    container on retry, and so that Destroy and GetStatus can find it from the
    ids on the metadata row with no workload in hand.
    """
    return (
        f"{CONTAINER_NAME_PREFIX}-{jobId[:ID_PREFIX_LENGTH]}-"
        f"{executorId[:ID_PREFIX_LENGTH]}"
    )


def buildInstanceDirName(*, jobId: str, executorId: str) -> str:
    return f"{jobId[:ID_PREFIX_LENGTH]}-{executorId[:ID_PREFIX_LENGTH]}"


def buildNodeBindTokenDirName(*, jobId: str, executorId: str) -> str:
    """The token directory's name: the instance directory's, plus a suffix.

    A sibling, so the bind mount of the instance directory cannot reach it.
    """
    return f"{buildInstanceDirName(jobId=jobId, executorId=executorId)}{NODE_BIND_TOKEN_DIR_SUFFIX}"


def buildNodeBindTokenPaths(
    *, instanceRoot: str, jobId: str, executorId: str
) -> tuple[str, str]:
    """`(directory, file)` of an executor's node bind token, from the ids alone.

    Deterministic, so a Destroy in a process that launched nothing can find
    and remove what an earlier process wrote.
    """
    tokenDir = os.path.join(
        instanceRoot, buildNodeBindTokenDirName(jobId=jobId, executorId=executorId)
    )
    return tokenDir, os.path.join(tokenDir, NODE_BIND_TOKEN_FILE_NAME)


def buildIdentityLabels(
    *,
    jobId: str,
    executorId: str,
    operatorName: str,
    managedByToken: str = "",
) -> dict[str, str]:
    """Ownership labels. Full ids, not the truncated name, so identity survives
    a name collision.

    `managedByToken` is an input and defaults to empty, which is what keeps this
    function pure: the token is a property of the running interpreter, and a
    renderer that read it would produce a different result on every call and
    make every test of it a test of the process it runs in. An empty token omits
    `LABEL_MANAGED_BY_KEY` entirely rather than writing a blank value, so a
    label-scoped listing can never match on "" and sweep containers that were
    never attributed to anything.
    """
    labels = {
        LABEL_APP_KEY: LABEL_APP_VALUE,
        LABEL_JOB_ID_KEY: jobId,
        LABEL_EXECUTOR_ID_KEY: executorId,
    }
    normalizedOperatorName = (operatorName or "").strip()
    if normalizedOperatorName:
        labels[LABEL_OPERATOR_NAME_KEY] = normalizedOperatorName
    normalizedManagedByToken = (managedByToken or "").strip()
    if normalizedManagedByToken:
        labels[LABEL_MANAGED_BY_KEY] = normalizedManagedByToken
    return labels


def parseUnixSocketPath(target: str) -> str:
    """The filesystem path inside a `unix:///...` target.

    Hand-rolled rather than routed through `parseTarget` for one reason: this
    module is the validator, and it must reject `unix://relative` and `tcp://`
    with its own message naming the sidecar's rule, rather than surfacing a
    generic parse error. The sidecar's own bind-target check requires exactly
    the `unix:///` prefix.
    """
    normalized = (target or "").strip()
    if not normalized.startswith("unix:///"):
        raise LocalWorkloadValidationError(
            "opnet_targets.sidecar_bind_target must be a unix:/// target: the "
            "sidecar refuses any other form so the socket can be created with "
            f"mode 0660; got {target!r}"
        )
    return normalized[len("unix://") :]


def _flagValue(argv: Sequence[str], flag: str) -> str | None:
    """The value of `flag` in `argv`, handling both `--flag=v` and `--flag v`.

    Returns `None` when the flag is absent and `""` when it is present with an
    empty value, because those are different answers: a missing ports flag and an
    empty ports flag both break the job, but only one of them is a Flow Server
    bug worth naming separately.
    """
    prefix = f"{flag}="
    for index, token in enumerate(argv):
        if token.startswith(prefix):
            return token[len(prefix) :]
        if token == flag:
            nextToken = argv[index + 1] if index + 1 < len(argv) else ""
            # A bare boolean flag is "true"; a flag whose next token is another
            # flag never consumed it as a value.
            if nextToken.startswith("-"):
                return "true"
            return nextToken
    return None


def rewriteSidecarBindFlag(argv: Sequence[str], *, bindTarget: str) -> list[str]:
    """Copy `argv`, replacing only `--braft_opnet_sidecar_bind`.

    Both spellings are handled -- `--flag=value` and `--flag value` -- because
    the argv is produced by another process and this backend does not get to
    decide which one it used. Everything else passes through in order: the ports
    flag, the OpNet job id, the targets, and any verbosity flag the cluster set.
    Appended when absent, because a sidecar with no bind target refuses to start.
    """
    rewritten: list[str] = []
    replaced = False
    index = 0
    prefix = f"{SIDECAR_FLAG_BIND}="
    while index < len(argv):
        token = argv[index]
        if token.startswith(prefix):
            rewritten.append(f"{SIDECAR_FLAG_BIND}={bindTarget}")
            replaced = True
            index += 1
            continue
        if token == SIDECAR_FLAG_BIND:
            rewritten.append(SIDECAR_FLAG_BIND)
            rewritten.append(bindTarget)
            replaced = True
            # Skip the original value when there was one.
            index += 2 if index + 1 < len(argv) else 1
            continue
        rewritten.append(token)
        index += 1
    if not replaced:
        rewritten.append(f"{SIDECAR_FLAG_BIND}={bindTarget}")
    return rewritten


def resolveSidecarShutdownGraceMs(argv: Sequence[str]) -> int:
    """The sidecar's own grace window, so teardown waits at least that long.

    Read off the argv rather than assumed, because SIGTERM starts an ordered
    shutdown (stop pumps, `nackAll`, drain) whose duration the flag sets. Killing
    before it finishes strands every in-flight message on the substrate
    visibility timeout.
    """
    rawValue = _flagValue(argv, SIDECAR_FLAG_SHUTDOWN_GRACE_MS)
    if rawValue is None:
        return DEFAULT_SIDECAR_SHUTDOWN_GRACE_MS
    try:
        parsed = int(rawValue)
    except ValueError:
        return DEFAULT_SIDECAR_SHUTDOWN_GRACE_MS
    return parsed if parsed > 0 else DEFAULT_SIDECAR_SHUTDOWN_GRACE_MS


def _validateSidecarArgv(argv: Sequence[str]) -> None:
    if _flagValue(argv, SIDECAR_FLAG_NODE_BIND_TOKEN_PATH) is not None:
        raise LocalWorkloadValidationError(
            f"sidecar_container.argv must not carry {SIDECAR_FLAG_NODE_BIND_TOKEN_PATH}: "
            "the backend renders it for the file it writes the token to, and a "
            "second spelling would name a path nothing backs."
        )
    ports = _flagValue(argv, SIDECAR_FLAG_OPNET_PORTS)
    if not ports or not ports.strip():
        raise LocalWorkloadValidationError(
            f"sidecar_container.argv must carry a non-empty {SIDECAR_FLAG_OPNET_PORTS}: "
            "the port specs are rendered only into this argv and exist nowhere "
            "else in the workload, so a sidecar without them binds nothing and "
            "the job hangs at readiness."
        )


def computeCanonicalSpecHash(
    *,
    sidecarArgv: Sequence[str],
    sidecarEnv: Mapping[str, str],
    runSpec: ContainerRunSpec,
) -> str:
    """A stable digest of everything a relaunch would have to reproduce.

    Over the *rendered* spec rather than over the workload proto, so two
    workloads that differ only in a field this backend ignores -- the sidecar
    image, the whole of `kubernetes_placement` -- hash identically and a relaunch
    adopts rather than conflicting. The instance directory is excluded for the
    same reason it is deterministic: it is a function of the ids, which the
    labels already cover.

    Labels are covered *except* those in `_LABELS_EXCLUDED_FROM_SPEC_HASH`. See
    that constant: one of the two exclusions is not cosmetic, and omitting it
    turns an ordinary relaunch from a second process into a spec conflict.
    """
    payload = {
        "sidecar_argv": list(sidecarArgv),
        "sidecar_env": dict(sorted(sidecarEnv.items())),
        "image": runSpec.image,
        "command": list(runSpec.command),
        "env": dict(sorted(runSpec.env.items())),
        "binds": dict(sorted(runSpec.binds.items())),
        "group_add": list(runSpec.groupAdd),
        "extra_hosts": dict(sorted(runSpec.extraHosts.items())),
        "labels": {
            key: value
            for key, value in sorted(runSpec.labels.items())
            if key not in _LABELS_EXCLUDED_FROM_SPEC_HASH
        },
    }
    encoded = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def buildIntendedLocalWorkload(
    workload: executor_control_service_pb2.OperatorWorkload,
    *,
    config: LocalExecutorConfig | None = None,
    socketGroupId: str = "",
    managedByToken: str = "",
) -> IntendedLocalWorkload:
    """Validate the workload and render it. No side effects.

    `socketGroupId` is the gid the socket will be owned by, added to the operator
    container as a supplementary group -- the direct analogue of the Pod's
    `fsGroup`. It is empty in the world-writable fallback, where there is no
    group to join.

    `managedByToken` is the caller's run token, written as
    `LABEL_MANAGED_BY_KEY` and omitted when empty. It is threaded through as an
    argument rather than read from `local_cleanup` here so that this module
    stays pure and stays free of that import; it does not participate in the
    canonical spec hash.
    """
    config = config or LocalExecutorConfig()
    instanceRoot = config.instanceRoot
    jobId = (workload.job_id or "").strip()
    if not jobId:
        raise LocalWorkloadValidationError("workload.job_id must be provided.")
    executorId = (workload.executor_id or "").strip()
    if not executorId:
        raise LocalWorkloadValidationError("workload.executor_id must be provided.")

    operatorImage = (workload.operator_container.image or "").strip()
    if not operatorImage:
        raise LocalWorkloadValidationError(
            "operator_container.image must be provided: the local backend runs "
            "the operator as a Docker container and has nothing else to run."
        )

    sidecarArgvIn = list(workload.sidecar_container.argv)
    if not sidecarArgvIn:
        raise LocalWorkloadValidationError(
            "sidecar_container.argv must be provided: it is the only place the "
            "OpNet port specs and the OpNet-side job id appear."
        )
    _validateSidecarArgv(sidecarArgvIn)
    if not (workload.node_bind_token or "").strip():
        # Named without the value: a token is never put in an error.
        raise LocalWorkloadValidationError(
            "node_bind_token must be provided: the sidecar needs it to create its "
            "OpNet bindings (design §10.6)."
        )

    containerSocketPath = parseUnixSocketPath(workload.opnet_targets.sidecar_bind_target)
    containerMountPath = os.path.dirname(containerSocketPath)
    if containerMountPath != EXPECTED_OPNET_MOUNT_PATH:
        raise LocalWorkloadValidationError(
            "opnet_targets.sidecar_bind_target must be inside the Pod-contract "
            f"mount path {EXPECTED_OPNET_MOUNT_PATH}: the operator container "
            "resolves that path unchanged, and a workload naming a different one "
            "would be exercising a contract no Pod provides; got "
            f"{workload.opnet_targets.sidecar_bind_target!r}"
        )
    socketFileName = os.path.basename(containerSocketPath)
    if not socketFileName:
        raise LocalWorkloadValidationError(
            "opnet_targets.sidecar_bind_target must name a socket file, not a "
            f"directory; got {workload.opnet_targets.sidecar_bind_target!r}"
        )

    instanceDir = os.path.join(
        instanceRoot,
        buildInstanceDirName(jobId=jobId, executorId=executorId),
    )
    hostSocketPath = os.path.join(instanceDir, socketFileName)
    nodeBindTokenDir, nodeBindTokenPath = buildNodeBindTokenPaths(
        instanceRoot=instanceRoot, jobId=jobId, executorId=executorId
    )
    sidecarArgv = rewriteSidecarBindFlag(
        sidecarArgvIn,
        bindTarget=f"unix://{hostSocketPath}",
    )
    # The path, never the value, so the canonical hash below covers where the
    # token lives and nothing that changes with it.
    sidecarArgv.append(f"{SIDECAR_FLAG_NODE_BIND_TOKEN_PATH}={nodeBindTokenPath}")

    operatorName = (workload.runtime_identity.operator_name or "").strip()
    identityLabels = buildIdentityLabels(
        jobId=jobId,
        executorId=executorId,
        operatorName=operatorName,
        managedByToken=managedByToken,
    )
    containerName = buildContainerName(jobId=jobId, executorId=executorId)

    # Byte for byte. Not sorted, not deduplicated, not filtered, not extended.
    operatorArgv = tuple(workload.operator_container.argv)
    operatorEnv = dict(workload.operator_container.env)

    runSpec = ContainerRunSpec(
        name=containerName,
        image=operatorImage,
        command=operatorArgv,
        env=operatorEnv,
        labels=dict(identityLabels),
        binds={instanceDir: containerMountPath},
        groupAdd=(socketGroupId,) if socketGroupId else (),
        extraHosts=config.resolveExtraHosts(),
    )
    sidecarEnv = dict(workload.sidecar_container.env)
    canonicalSpecHash = computeCanonicalSpecHash(
        sidecarArgv=sidecarArgv,
        sidecarEnv=sidecarEnv,
        runSpec=runSpec,
    )
    labelsWithHash = dict(identityLabels)
    labelsWithHash[LABEL_SPEC_HASH_KEY] = canonicalSpecHash

    return IntendedLocalWorkload(
        jobId=jobId,
        executorId=executorId,
        operatorName=operatorName,
        containerName=containerName,
        instanceDir=instanceDir,
        hostSocketPath=hostSocketPath,
        containerSocketPath=containerSocketPath,
        containerMountPath=containerMountPath,
        sidecarArgv=tuple(sidecarArgv),
        sidecarEnv=sidecarEnv,
        operatorRunSpec=ContainerRunSpec(
            name=runSpec.name,
            image=runSpec.image,
            command=runSpec.command,
            env=runSpec.env,
            labels=labelsWithHash,
            binds=runSpec.binds,
            groupAdd=runSpec.groupAdd,
            extraHosts=runSpec.extraHosts,
        ),
        canonicalSpecHash=canonicalSpecHash,
        sidecarShutdownGraceMs=resolveSidecarShutdownGraceMs(sidecarArgv),
        nodeBindTokenDir=nodeBindTokenDir,
        nodeBindTokenPath=nodeBindTokenPath,
        identityLabels=identityLabels,
    )
