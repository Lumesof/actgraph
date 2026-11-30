from __future__ import annotations

from dataclasses import dataclass
import json
import re
import subprocess
import time
from typing import Callable

from lumecode.actgraph.runtime.v1.executor.kubernetes.kubernetes_identity import buildLabelSelector
from lumecode.actgraph.runtime.v1.executor.kubernetes.kubernetes_identity import (
    IDENTITY_NAMESPACE_LABEL_KEY,
    IDENTITY_NAMESPACE_LABEL_VALUE,
)
from lumecode.actgraph.runtime.v1.executor.kubernetes.kubernetes_identity import LABEL_APP_KEY
from lumecode.actgraph.runtime.v1.executor.kubernetes.kubernetes_identity import LABEL_APP_VALUE
from lumecode.actgraph.runtime.v1.executor.kubernetes.kubernetes_identity import LABEL_JOB_ID_KEY
from lumecode.actgraph.runtime.v1.executor.kubernetes.kubernetes_identity import normalizeLabelValue
from lumecode.actgraph.runtime.v1.executor.kubernetes.kubernetes_identity import (
    OPERATOR_CONTAINER_NAME,
)
from lumecode.actgraph.runtime.v1.executor.kubernetes.kubernetes_identity import (
    SIDECAR_CONTAINER_NAME,
)


_REPLICA_SELECTOR = "opnet-substrate-cluster=opnet-substrate"
_RAFT_STAT_URL = "http://127.0.0.1:50063/raft_stat"
# Content tokens only. The level is *not* one of them: this list used to carry
# "ERROR:"/"WARNING:" from when telemetry arrived as an OTEL debug body that
# spelled the level into the text, and neither log shape read here does that any
# more. Kept as substrings they matched nothing real and would have promoted any
# INFO message that merely contained "ERROR:" -- a URL, a quoted upstream error
# -- to a diagnostic. The level is now read from where it actually lives, by
# `_OPERATOR_DIAGNOSTIC_SEVERITIES` below.
_OPERATOR_DIAGNOSTIC_TOKENS = (
    "opnet_stream_client_",
    "opnet_unary_client_",
    "Operator stream ended",
    "Operator publish stream established",
    # Deterministic output slot replay evidence. These are the only way the
    # harness can see that a redelivered handler reused its slots instead of
    # publishing duplicates downstream.
    "acceptance=duplicate",
    "scatter already accepted",
    "duplicate confirms earlier commit",
    "outcome unknown",
    "Publish outcome totals",
)
# Severities that make a record diagnostic whatever its text says: `severity` on
# a JSON record, the level field on a plain-text one.
_OPERATOR_DIAGNOSTIC_SEVERITIES = frozenset(
    {"WARNING", "WARN", "ERROR", "CRITICAL", "FATAL"}
)
# `logging.Formatter` output for `SERVICE_LOG_FORMAT`. `Operator.runMain` now
# configures JSON on stdout, so a current operator image writes the JSON shape
# handled above; this pattern still earns its place because an operator that
# passed `jsonLogs=False`, an image built before that change, or any third-party
# library writing through a plain `basicConfig` still produces these lines.
_PLAIN_TEXT_RECORD_PATTERN = re.compile(
    r"^(?P<timestamp>\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2},\d{3}) "
    r"(?P<severity>[A-Z]+) \S+ (?P<message>.*)$"
)
# Both containers of an operator Pod are read. The Python operator process holds
# the replay evidence and emits `JsonLogFormatter` JSON on stdout; the C++
# sidecar holds the OpNet client diagnostics and emits `JsonStderrLogSink` JSON
# on stderr. Neither shape can be assumed -- the two JSON producers are
# independent, and a plain-text line still arrives from anything that configured
# its own logging -- so each line is parsed for whichever it turns out to be.
_OPERATOR_TELEMETRY_CONTAINERS = (OPERATOR_CONTAINER_NAME, SIDECAR_CONTAINER_NAME)

# Tokens counted out of collected operator telemetry to build replay metrics.
REPLAY_ACCEPTANCE_TOKEN = "acceptance=duplicate"
SCATTER_REPLAY_HIT_TOKEN = "scatter already accepted"
DUPLICATE_COMMIT_CONFIRMED_TOKEN = "duplicate confirms earlier commit"
OUTCOME_UNKNOWN_TOKEN = "outcome unknown"
_MAX_OPERATOR_TELEMETRY_RECORDS = 1000


def buildOperatorPodSelector(*, jobId: str) -> str:
    """The label selector for one flow job's operator Pods.

    Not `buildSelectorLabels`: that set also pins `lumeflow-executor-id`, and
    this caller holds only the flow job id -- it never sees the executor row.
    Passing a placeholder executor id would select nothing at all, which is the
    failure this whole function exists to stop repeating. The keys and the value
    normalization still come from `kubernetes_identity` so the selector cannot
    drift from the labels the executor renders.
    """
    return buildLabelSelector(
        {
            LABEL_APP_KEY: LABEL_APP_VALUE,
            LABEL_JOB_ID_KEY: normalizeLabelValue(jobId),
        }
    )


def buildIdentityNamespaceSelector() -> str:
    """The label selector that finds every identity namespace on a cluster.

    Operator Pods no longer live in one derived `<control>-operators` namespace:
    each Lumesof service identity gets its own namespace, named from 100 random
    bits the Security Controller drew, so nothing can compute where a job's
    Pods are. The Security Controller labels each of those namespaces, and that
    label is the only way back to them from outside.

    Read from `kubernetes_identity` rather than spelled here, for the same
    reason `buildOperatorPodSelector` is: a selector that matches nothing is not
    an error, so a drifted copy would make this harness silently collect no
    telemetry at all -- which is exactly the failure it has already had once.
    """
    return buildLabelSelector(
        {IDENTITY_NAMESPACE_LABEL_KEY: IDENTITY_NAMESPACE_LABEL_VALUE}
    )


def parseOperatorTelemetryLine(line: str) -> tuple[str, str, str]:
    """Split one container log line into (timestamp, severity, body).

    Three shapes reach this, and the caller cannot know which it will get:

    - `JsonStderrLogSink` JSON from the C++ sidecar, and any future JSON emitter
      in the Pod. `json.loads` per line, then `message` is the body.
    - `logging.Formatter` plain text from the Python operator process.
    - Anything else -- a traceback continuation, glog output from a linked
      library. The whole line becomes the body, with no timestamp and no
      severity.

    Parsing a line is not keeping it. A record with no severity has nothing for
    `isOperatorDiagnostic` to appeal to, so it survives only if its text carries
    a diagnostic token; a bare `Traceback (most recent call last):` continuation
    does not, and is dropped. Returning the whole line rather than "" is what
    gives the token filter something to match at all, and is what lets a glog
    line carrying one of those tokens still be collected.
    """
    stripped = line.strip()
    if not stripped:
        return "", "", ""
    if stripped.startswith("{"):
        try:
            record = json.loads(stripped)
        except json.JSONDecodeError:
            record = None
        if isinstance(record, dict):
            body = str(record.get("message", "")).strip()
            return (
                str(record.get("timestamp", "")),
                str(record.get("severity", "")),
                body or stripped,
            )
    match = _PLAIN_TEXT_RECORD_PATTERN.match(stripped)
    if match is not None:
        return match.group("timestamp"), match.group("severity"), match.group("message")
    return "", "", stripped


def isOperatorDiagnostic(*, severity: str, body: str) -> bool:
    """Whether a parsed record is worth carrying into the experiment report."""
    if severity.strip().upper() in _OPERATOR_DIAGNOSTIC_SEVERITIES:
        return True
    return any(token in body for token in _OPERATOR_DIAGNOSTIC_TOKENS)


@dataclass(frozen=True)
class PodIdentity:
    replica: str
    name: str
    uid: str
    ip: str
    node: str
    zone: str
    ready: bool


@dataclass(frozen=True)
class ReplicaRaftState:
    replica: str
    pod: PodIdentity
    peerId: str
    role: str
    leaderId: str
    term: int
    peers: tuple[str, ...]
    lastCommittedIndex: int
    knownAppliedIndex: int


@dataclass(frozen=True)
class RaftClusterState:
    replicas: tuple[ReplicaRaftState, ...]

    def leader(self) -> ReplicaRaftState | None:
        leaders = [replica for replica in self.replicas if replica.role == "LEADER"]
        return leaders[0] if len(leaders) == 1 else None

    def isHealthy(self, *, expectedReplicas: int = 3) -> bool:
        if len(self.replicas) != expectedReplicas or self.leader() is None:
            return False
        if not all(replica.pod.ready for replica in self.replicas):
            return False
        terms = {replica.term for replica in self.replicas}
        peers = {replica.peers for replica in self.replicas}
        leaderPeer = self.leader().peerId
        return len(terms) == 1 and len(peers) == 1 and all(
            replica.role == "LEADER" or replica.leaderId == leaderPeer
            for replica in self.replicas
        )

    def isExactlyConverged(self) -> bool:
        if not self.isHealthy():
            return False
        committed = {replica.lastCommittedIndex for replica in self.replicas}
        applied = {replica.knownAppliedIndex for replica in self.replicas}
        return len(committed) == 1 and applied == committed

    def isConverged(self, *, maxIndexLag: int) -> bool:
        if not self.isHealthy() or maxIndexLag < 0:
            return False
        committed = [replica.lastCommittedIndex for replica in self.replicas]
        applied = [replica.knownAppliedIndex for replica in self.replicas]
        if any(appliedIndex > committedIndex for appliedIndex, committedIndex in zip(applied, committed)):
            return False
        return (
            max(committed) - min(committed) <= maxIndexLag
            and max(applied) - min(applied) <= maxIndexLag
            and max(
                committedIndex - appliedIndex
                for committedIndex, appliedIndex in zip(committed, applied)
            )
            <= maxIndexLag
        )


def parseRaftStat(*, replica: str, pod: PodIdentity, payload: str) -> ReplicaRaftState:
    values: dict[str, str] = {}
    for rawLine in payload.splitlines():
        line = rawLine.strip()
        if ":" not in line:
            continue
        key, value = line.split(":", 1)
        key = key.strip()
        if key in {
            "peer_id",
            "state",
            "term",
            "peers",
            "known_applied_index",
            "last_committed_index",
        }:
            values[key] = value.strip()
    required = {"peer_id", "state", "term", "peers", "known_applied_index", "last_committed_index"}
    missing = sorted(required - values.keys())
    if missing:
        raise ValueError(f"raft_stat for {replica} is missing: {', '.join(missing)}")
    leaderMatch = re.search(r"(?:^|\n)leader:\s*([^\s]+)", payload)
    leaderId = values["peer_id"] if values["state"] == "LEADER" else ""
    if not leaderId:
        for line in payload.splitlines():
            if line.strip().startswith("leader_id:"):
                leaderId = line.split(":", 1)[1].strip()
                break
    if not leaderId and leaderMatch:
        leaderId = leaderMatch.group(1)
    return ReplicaRaftState(
        replica=replica,
        pod=pod,
        peerId=values["peer_id"],
        role=values["state"],
        leaderId=leaderId,
        term=int(values["term"]),
        peers=tuple(sorted(values["peers"].split())),
        lastCommittedIndex=int(values["last_committed_index"]),
        knownAppliedIndex=int(values["known_applied_index"]),
    )


class KubectlClient:
    def __init__(
        self,
        *,
        context: str,
        namespace: str,
        kubectlBin: str = "kubectl",
        gkeAuth: bool = False,
        commandRunner: Callable[..., subprocess.CompletedProcess[str]] = subprocess.run,
    ) -> None:
        self._context = context
        self._namespace = namespace
        self._kubectlBin = kubectlBin
        self._gkeAuth = gkeAuth
        self._commandRunner = commandRunner
        self._accessToken = ""
        self._accessTokenExpiresMonotonic = 0.0

    def _getAccessToken(self) -> str:
        if not self._gkeAuth:
            return ""
        if self._accessToken and time.monotonic() < self._accessTokenExpiresMonotonic:
            return self._accessToken
        result = self._commandRunner(
            ["gcloud", "auth", "print-access-token"],
            capture_output=True,
            text=True,
            check=True,
            timeout=30,
        )
        self._accessToken = result.stdout.strip()
        if not self._accessToken:
            raise RuntimeError("gcloud returned an empty access token")
        self._accessTokenExpiresMonotonic = time.monotonic() + 300.0
        return self._accessToken

    @property
    def namespace(self) -> str:
        """The control-plane namespace this client was built for."""
        return self._namespace

    def run(self, args: list[str], *, namespace: str = "", timeout: float = 30.0) -> str:
        # `namespace` overrides for the one caller that reads a different one:
        # operator Pods live in the control namespace's operator namespace, not
        # in the control namespace. Threading it through here keeps a single
        # client -- and so a single access token -- for both.
        command = [self._kubectlBin, f"--context={self._context}"]
        token = self._getAccessToken()
        if token:
            command.append(f"--token={token}")
        command.extend(["-n", namespace or self._namespace, *args])
        result = self._commandRunner(
            command,
            capture_output=True,
            text=True,
            check=True,
            timeout=timeout,
        )
        return result.stdout

    def getJson(self, args: list[str], *, namespace: str = "") -> dict:
        return json.loads(self.run([*args, "-o", "json"], namespace=namespace))


class RaftController:
    def __init__(self, kubectl: KubectlClient) -> None:
        self._kubectl = kubectl

    def _listPods(self) -> list[PodIdentity]:
        response = self._kubectl.getJson(["get", "pods", "-l", _REPLICA_SELECTOR])
        nodes: dict[str, str] = {}
        pods: list[PodIdentity] = []
        for item in response.get("items", []):
            metadata = item.get("metadata", {})
            status = item.get("status", {})
            spec = item.get("spec", {})
            nodeName = str(spec.get("nodeName", ""))
            if nodeName and nodeName not in nodes:
                node = self._kubectl.getJson(["get", "node", nodeName])
                nodes[nodeName] = str(
                    node.get("metadata", {}).get("labels", {}).get("topology.kubernetes.io/zone", "")
                )
            labels = metadata.get("labels", {})
            ready = any(
                condition.get("type") == "Ready" and condition.get("status") == "True"
                for condition in status.get("conditions", [])
            )
            pods.append(
                PodIdentity(
                    replica=str(labels.get("app", "")),
                    name=str(metadata.get("name", "")),
                    uid=str(metadata.get("uid", "")),
                    ip=str(status.get("podIP", "")),
                    node=nodeName,
                    zone=nodes.get(nodeName, ""),
                    ready=ready,
                )
            )
        return sorted(pods, key=lambda pod: pod.replica)

    def sample(self) -> RaftClusterState:
        states: list[ReplicaRaftState] = []
        for pod in self._listPods():
            if not pod.ready:
                continue
            payload = self._kubectl.run(
                ["exec", pod.name, "--", "curl", "--silent", "--show-error", "--max-time", "3", _RAFT_STAT_URL],
                timeout=10.0,
            )
            states.append(parseRaftStat(replica=pod.replica, pod=pod, payload=payload))
        return RaftClusterState(replicas=tuple(states))

    def serviceVip(self, replica: str) -> str:
        service = self._kubectl.getJson(["get", "service", replica])
        return str(service.get("spec", {}).get("clusterIP", ""))

    def endpointPodUid(self, replica: str) -> str:
        endpoints = self._kubectl.getJson(["get", "endpoints", replica])
        for subset in endpoints.get("subsets", []):
            for address in subset.get("addresses", []):
                uid = address.get("targetRef", {}).get("uid", "")
                if uid:
                    return str(uid)
        return ""

    def deletePod(self, podName: str) -> None:
        self._kubectl.run(["delete", "pod", podName, "--wait=false"], timeout=30.0)

    def collectOperatorTelemetry(self, *, sinceTimestamp: str, jobIds: list[str]) -> list[str]:
        """Collect diagnostic records from every job's operator Pods.

        Reads the Pods themselves. It used to read an `operator-otel-collector`
        Deployment's debug-exporter dump; that Deployment is gone, and because a
        selector matching nothing is not an error, this returned `[]` forever
        without anything failing.

        The job id now comes from the Pod's own `lumeflow-job-id` label rather
        than from the record text. That is stricter: a record was previously
        attributed to a job because the job id happened to appear somewhere in
        the block, so an unrelated operator logging another job's id was counted
        against it.
        """
        namespaces = self._identityNamespaces()
        matches: list[str] = []
        for jobId in jobIds:
            if not jobId:
                continue
            for namespace in namespaces:
                pods = self._kubectl.getJson(
                    ["get", "pods", "-l", buildOperatorPodSelector(jobId=jobId)],
                    namespace=namespace,
                )
                matches.extend(
                    self._collectPodTelemetry(
                        pods=pods,
                        namespace=namespace,
                        jobId=jobId,
                        sinceTimestamp=sinceTimestamp,
                    )
                )
        if len(matches) <= _MAX_OPERATOR_TELEMETRY_RECORDS:
            return matches
        halfLimit = _MAX_OPERATOR_TELEMETRY_RECORDS // 2
        return matches[:halfLimit] + matches[-halfLimit:]

    def _identityNamespaces(self) -> list[str]:
        """Every identity namespace this cluster holds, by its label.

        A cluster-scoped read: the names are random draws held on the Security
        Controller's rows, so there is nothing here to derive them from.
        """
        response = self._kubectl.getJson(
            ["get", "namespaces", "-l", buildIdentityNamespaceSelector()]
        )
        return [
            name
            for name in (
                str(item.get("metadata", {}).get("name", ""))
                for item in response.get("items", [])
            )
            if name
        ]

    def _collectPodTelemetry(
        self,
        *,
        pods: dict,
        namespace: str,
        jobId: str,
        sinceTimestamp: str,
    ) -> list[str]:
        matches: list[str] = []
        for item in pods.get("items", []):
            podName = str(item.get("metadata", {}).get("name", ""))
            if not podName:
                continue
            for container in _OPERATOR_TELEMETRY_CONTAINERS:
                output = self._kubectl.run(
                    [
                        "logs",
                        podName,
                        "-c",
                        container,
                        f"--since-time={sinceTimestamp}",
                    ],
                    namespace=namespace,
                    timeout=60.0,
                )
                for line in output.splitlines():
                    timestamp, severity, body = parseOperatorTelemetryLine(line)
                    if not body:
                        continue
                    if not isOperatorDiagnostic(severity=severity, body=body):
                        continue
                    matches.append(
                        f"pod={podName} container={container} job_id={jobId} "
                        f"timestamp={timestamp} body={body}"
                    )
        return matches
