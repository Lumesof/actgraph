from __future__ import annotations

import asyncio
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
import json
import random
import re
import secrets
import time
from typing import Any

from lumecode.test_apps.opnet_reliability_test.models import FaultObservation
from lumecode.test_apps.opnet_reliability_test.raft_controller import DUPLICATE_COMMIT_CONFIRMED_TOKEN
from lumecode.test_apps.opnet_reliability_test.raft_controller import SCATTER_REPLAY_HIT_TOKEN
from lumecode.test_apps.opnet_reliability_test.raft_controller import OUTCOME_UNKNOWN_TOKEN
from lumecode.test_apps.opnet_reliability_test.raft_controller import RaftClusterState
from lumecode.test_apps.opnet_reliability_test.raft_controller import RaftController
from lumecode.test_apps.opnet_reliability_test.raft_controller import REPLAY_ACCEPTANCE_TOKEN
from lumecode.test_apps.opnet_reliability_test.workloads import WorkloadRunner


_ACCEPTANCE_TOTALS_PATTERN = re.compile(
    r"original_acceptances=(?P<original>\d+)\s+replay_acceptances=(?P<replay>\d+)"
)
_PUBLISH_OUTCOME_TOTALS_PATTERN = re.compile(
    r"gatherer_reply_replay_hits=(?P<completed>\d+)\s+"
    r"expired_late_reply_discards=(?P<expired>\d+)\s+"
    r"unknown_child_token_failures=(?P<unknown>\d+)"
)
_JOB_ID_PATTERN = re.compile(r"\bjob_id=(?P<job_id>[^\s]+)")


@dataclass(frozen=True)
class ExperimentConfig:
    durationSeconds: float = 1200.0
    warmupSeconds: float = 120.0
    cooldownSeconds: float = 60.0
    faultIntervalSeconds: float = 120.0
    raftRecoveryTimeoutSeconds: float = 60.0
    raftPollIntervalSeconds: float = 1.0
    raftStableSamples: int = 3
    maxFinalReplicationLag: int = 100
    maxRequestErrorRate: float = 0.05
    maxFailureWindowSeconds: float = 30.0
    reportPath: str = ""
    randomSeed: int = 0
    minCopiesPerGraphFamily: int = 1
    requireReplayEvidence: bool = False
    requireGathererRecoveryEvidence: bool = False
    gathererChildOutcomeEpochCapacity: int = 1024


def raftStateToDict(state: RaftClusterState | None) -> dict[str, Any] | None:
    if state is None:
        return None
    return {
        "replicas": [
            {
                "replica": replica.replica,
                "pod": asdict(replica.pod),
                "peerId": replica.peerId,
                "role": replica.role,
                "leaderId": replica.leaderId,
                "term": replica.term,
                "peers": list(replica.peers),
                "lastCommittedIndex": replica.lastCommittedIndex,
                "knownAppliedIndex": replica.knownAppliedIndex,
            }
            for replica in state.replicas
        ]
    }


def resolveMinCopiesPerGraphFamily(*, provider: str, override: int) -> int:
    """Resolve the per-graph-family copy floor for a run.

    GKE runs are the qualification check, so they require at least four
    concurrent copies of each graph family; one copy cannot show cross-copy
    interference. Every other provider defaults to one so a developer loop
    stays cheap.
    """

    if override > 0:
        return override
    return 4 if provider == "gke" else 1


def resolveRandomSeed(*, requestedSeed: int) -> int:
    """Return the run's seed, generating one when the caller did not pin it.

    The seed is recorded in the report and drives run identity, so a failing run
    can be reproduced by passing it back in.
    """

    if requestedSeed > 0:
        return requestedSeed
    return random.SystemRandom().getrandbits(48)


def resolveRunId(*, randomSeed: int, runEntropy: str | None = None) -> str:
    """Build a unique external identity while retaining the seed as metadata.

    The seed remains in the prefix for evidence correlation, while fresh
    entropy prevents a repeated qualification run from colliding with jobs and
    applications left by an earlier run using the same seed.
    """

    entropy = runEntropy if runEntropy is not None else secrets.token_hex(5)
    if not entropy:
        raise ValueError("run entropy must not be empty")
    return f"{randomSeed:x}-{entropy}"


def validateGraphCopyFloor(
    *,
    provider: str,
    override: int,
    copiesByFamily: dict[str, int],
) -> None:
    """Raise when any graph family runs fewer copies than the run requires."""

    minimumCopies = resolveMinCopiesPerGraphFamily(provider=provider, override=override)
    for family, copies in sorted(copiesByFamily.items()):
        if copies < minimumCopies:
            raise ValueError(
                f"graph family {family} is configured for {copies} copies, below the "
                f"required {minimumCopies} concurrent copies per graph family for "
                f"provider={provider}"
            )


def parseReplayMetrics(telemetry: list[str]) -> dict[str, Any]:
    """Derive deterministic-replay counters from collected operator telemetry.

    The harness is a black-box client, so replay evidence has to come from the
    operators' own logs. Each counted token is emitted by a specific layer:

    - `acceptance=duplicate` -- the Python operator runtime accepted a publish
      whose deterministic slot OpNet already held, meaning a redelivered handler
      reused its slot rather than delivering a second message downstream.
    - `scatter already accepted` -- the state machine recognized a repeated scatter
      master message ID and returned it without building a second fanout.
    - `duplicate confirms earlier commit` -- the sync client resolved an
      ambiguous retry by reading a later duplicate as confirmation.
    - `outcome unknown` -- an attempt whose result was never resolved. Counted
      so it stays visible rather than being mistaken for a replay success.

    Original acceptance totals ride along on the replay lines, so the highest
    total observed is the best available lower bound. It is reported as such
    rather than as an exact count.
    """

    metrics = {
        "replayAcceptances": 0,
        "scatterReplayHits": 0,
        "duplicateConfirmedCommits": 0,
        "outcomeUnknownEvents": 0,
        "maxObservedOriginalAcceptances": 0,
        "maxObservedReplayAcceptances": 0,
        "completedGathererReplyReplayHits": 0,
        "expiredLateReplyDiscards": 0,
        "unknownChildTokenFailures": 0,
    }
    outcomeTotalsByJob: dict[str, dict[str, int]] = {}
    for record in telemetry:
        if REPLAY_ACCEPTANCE_TOKEN in record:
            metrics["replayAcceptances"] += 1
        if SCATTER_REPLAY_HIT_TOKEN in record:
            metrics["scatterReplayHits"] += 1
        if DUPLICATE_COMMIT_CONFIRMED_TOKEN in record:
            metrics["duplicateConfirmedCommits"] += 1
        if OUTCOME_UNKNOWN_TOKEN in record:
            metrics["outcomeUnknownEvents"] += 1
        match = _ACCEPTANCE_TOTALS_PATTERN.search(record)
        if match is not None:
            metrics["maxObservedOriginalAcceptances"] = max(
                metrics["maxObservedOriginalAcceptances"], int(match.group("original"))
            )
            metrics["maxObservedReplayAcceptances"] = max(
                metrics["maxObservedReplayAcceptances"], int(match.group("replay"))
            )
        outcomeMatch = _PUBLISH_OUTCOME_TOTALS_PATTERN.search(record)
        if outcomeMatch is not None:
            jobMatch = _JOB_ID_PATTERN.search(record)
            identity = jobMatch.group("job_id") if jobMatch is not None else "<unknown>"
            totals = outcomeTotalsByJob.setdefault(
                identity,
                {"completed": 0, "expired": 0, "unknown": 0},
            )
            for name in totals:
                totals[name] = max(totals[name], int(outcomeMatch.group(name)))
    metrics["completedGathererReplyReplayHits"] = sum(
        totals["completed"] for totals in outcomeTotalsByJob.values()
    )
    metrics["expiredLateReplyDiscards"] = sum(
        totals["expired"] for totals in outcomeTotalsByJob.values()
    )
    metrics["unknownChildTokenFailures"] = sum(
        totals["unknown"] for totals in outcomeTotalsByJob.values()
    )
    return metrics


def evaluateGathererRecoveryMetrics(
    *,
    gathererMetrics: dict[str, Any],
    config: ExperimentConfig,
) -> list[str]:
    """Validate gatherer-specific evidence independently of general replay."""

    violations: list[str] = []
    unknownFailures = int(gathererMetrics.get("unknownChildTokenFailures", 0))
    if unknownFailures:
        violations.append(f"unknown child token failures={unknownFailures}")
    if config.requireGathererRecoveryEvidence:
        completedReplays = int(
            gathererMetrics.get("completedGathererReplyReplayHits", 0)
        )
        expiredDiscards = int(gathererMetrics.get("expiredLateReplyDiscards", 0))
        if completedReplays == 0 and expiredDiscards == 0:
            violations.append(
                "no gatherer recovery evidence observed; expected a completed reply replay "
                "or an obsolete late-reply discard"
            )
    return violations


def evaluateReplayMetrics(
    *,
    replayMetrics: dict[str, Any],
    jobReports: list[dict[str, Any]],
    config: ExperimentConfig,
) -> list[str]:
    """Check the deterministic-replay assertions observable from a black box.

    Several assertions in the design are structural and are pinned by unit tests
    instead, because a client cannot see them: gatherer deadlines not being
    extended, gather-handler replay reusing slots, and scatter fanout cardinality
    inside the state machine. What is checkable from here is that replay never
    corrupted a response, that duplicates completed rather than failing, and
    that genuine failures stayed visible.
    """

    violations: list[str] = []

    # Assertion: retries do not poison the original delivery. A replayed output
    # that leaked a second message downstream, or a duplicate mistaken for a
    # real payload, would surface as a wrong answer to the client.
    incorrect = sum(report["counts"].get("incorrect_response", 0) for report in jobReports)
    if incorrect:
        violations.append(
            f"replay corrupted {incorrect} response(s); deterministic slots must be substitutable"
        )

    # Assertion: non-ALREADY_EXISTS failures remain observable. An unresolved
    # outcome is allowed to happen, but it must not be the terminal state of the
    # run for every request in a family.
    for report in jobReports:
        if report["counts"].get("success", 0) == 0:
            violations.append(
                f"job {report['appId']}: no successful requests, so replay behavior is unverified"
            )

    if config.requireReplayEvidence:
        # Fault injection should have produced at least one replay somewhere;
        # otherwise the run proves the happy path only and must not be read as
        # evidence that replay works.
        if (
            replayMetrics["replayAcceptances"] == 0
            and replayMetrics["scatterReplayHits"] == 0
            and replayMetrics["duplicateConfirmedCommits"] == 0
        ):
            violations.append(
                "no replay evidence observed in operator telemetry; "
                "faults did not exercise deterministic output slot reuse"
            )
    return violations


def evaluateJobReport(report: dict[str, Any], config: ExperimentConfig) -> list[str]:
    violations: list[str] = []
    counts = report["counts"]
    if counts["incorrect_response"]:
        violations.append(f"incorrect responses={counts['incorrect_response']}")
    if report["requestErrorRate"] > config.maxRequestErrorRate:
        violations.append(
            f"request error rate={report['requestErrorRate']:.4f} exceeds {config.maxRequestErrorRate:.4f}"
        )
    if report["longestPostFaultFailureWindowSeconds"] > config.maxFailureWindowSeconds:
        violations.append(
            "post-fault failure window="
            f"{report['longestPostFaultFailureWindowSeconds']:.3f}s exceeds "
            f"{config.maxFailureWindowSeconds:.3f}s"
        )
    if report["warmupSuccesses"] <= 0:
        violations.append("no successful warmup requests")
    if report["cooldownSuccesses"] <= 0:
        violations.append("no successful cooldown requests")
    for window in report.get("faultWindows", []):
        if not window.get("recoveredAfterRaftRecovery", False):
            violations.append(
                f"fault {window.get('faultId')}: did not recover after Raft convergence"
            )
    if report["finalJobStatus"] not in {"JOB_STATUS_STARTED", "JOB_STATUS_CANCELLED"}:
        violations.append(f"unexpected final job status={report['finalJobStatus']}")
    return violations


def buildGathererReliabilityReport(
    *,
    jobReports: list[dict[str, Any]],
    config: ExperimentConfig,
    effectiveConfiguration: dict[str, Any],
) -> dict[str, Any]:
    """Describe execution deadlines and the count-bounded retention estimate."""

    deadlineByWorkload = {
        "even-odd": int(effectiveConfiguration.get("even_odd_request_timeout_ms", 0)),
        "scatter-gather": int(
            effectiveConfiguration.get("scatter_gather_request_timeout_ms", 0)
        ),
    }
    estimatedHorizonByJob: dict[str, float | None] = {}
    retainedOutcomes = 2 * config.gathererChildOutcomeEpochCapacity
    for report in jobReports:
        elapsedSeconds = max(
            0.0,
            float(report["stoppedTimestamp"]) - float(report["startedTimestamp"]),
        )
        observedRate = (
            float(report["completed"]) / elapsedSeconds if elapsedSeconds > 0 else 0.0
        )
        estimatedHorizonByJob[report["appId"]] = (
            retainedOutcomes / observedRate if observedRate > 0 else None
        )
    return {
        "executionDeadlineMsByWorkload": deadlineByWorkload,
        "outcomeRetention": {
            "policy": "two count-bounded epochs per gatherer",
            "epochCapacity": config.gathererChildOutcomeEpochCapacity,
            "maximumRetainedOutcomesPerGatherer": retainedOutcomes,
            "estimatedHorizonSecondsByJobAtObservedRequestRate": (
                estimatedHorizonByJob
            ),
            "estimateCaveat": (
                "workload request rate is a proxy; actual per-gatherer terminal "
                "outcome rate determines retention"
            ),
        },
    }


class ExperimentCoordinator:
    def __init__(
        self,
        *,
        config: ExperimentConfig,
        raftController: RaftController,
        workloads: list[WorkloadRunner],
        effectiveConfiguration: dict[str, Any],
        copiesPerGraph: dict[str, int] | None = None,
    ) -> None:
        self._config = config
        self._raft = raftController
        self._workloads = workloads
        self._effectiveConfiguration = effectiveConfiguration
        self._copiesPerGraph = dict(copiesPerGraph or {})
        if not self._copiesPerGraph:
            for workload in workloads:
                family = workload.adapter.workloadType
                self._copiesPerGraph[family] = self._copiesPerGraph.get(family, 0) + 1
        self._faultSchedule: list[dict[str, Any]] = []
        self._faults: list[FaultObservation] = []
        self._initialState: RaftClusterState | None = None
        self._finalState: RaftClusterState | None = None
        self._experimentStartedTimestamp = time.time()
        self._experimentStartedIso = datetime.now(timezone.utc).isoformat()
        self._warmupEndMonotonic = 0.0
        self._cooldownStartMonotonic = 0.0
        self._fatalErrors: list[str] = []
        self._operatorTelemetry: list[str] = []

    async def _asyncSample(self) -> RaftClusterState:
        return await asyncio.to_thread(self._raft.sample)

    async def _asyncWaitWhileMonitoringWorkloads(self, seconds: float) -> bool:
        deadline = time.monotonic() + max(0.0, seconds)
        while time.monotonic() < deadline:
            await asyncio.sleep(min(5.0, deadline - time.monotonic()))
            health = await asyncio.gather(
                *(workload.async_checkHealthy() for workload in self._workloads),
                return_exceptions=True,
            )
            unhealthy = [result for result in health if result is not True]
            if unhealthy:
                detail = ", ".join(
                    f"{type(result).__name__}: {result}"
                    if isinstance(result, BaseException)
                    else "terminal job status"
                    for result in unhealthy
                )
                self._fatalErrors.append(f"workload health check failed: {detail}")
                return False
        return True

    async def _asyncPreflight(self) -> RaftClusterState:
        state = await self._asyncSample()
        if not state.isHealthy():
            raise RuntimeError("OpNet Raft cluster is not a healthy three-replica quorum")
        zones = {replica.pod.zone for replica in state.replicas}
        if "" in zones or len(zones) != 3:
            raise RuntimeError(f"OpNet replicas are not distributed across three zones: {sorted(zones)}")
        for replica in state.replicas:
            vip = await asyncio.to_thread(self._raft.serviceVip, replica.replica)
            endpointUid = await asyncio.to_thread(self._raft.endpointPodUid, replica.replica)
            if not vip or vip == "None":
                raise RuntimeError(f"{replica.replica} does not have a stable ClusterIP")
            if endpointUid != replica.pod.uid:
                raise RuntimeError(f"{replica.replica} service endpoint does not select its ready Pod")
        return state

    async def _asyncWaitForStableLeadership(
        self,
        *,
        deadline: float,
        leaderBefore: str,
    ) -> tuple[RaftClusterState, float, bool]:
        stable = 0
        signature: tuple[str, int] | None = None
        leadershipContinuous = True
        while time.monotonic() < deadline:
            try:
                state = await self._asyncSample()
                leader = state.leader()
                terms = {replica.term for replica in state.replicas}
                peers = {replica.peers for replica in state.replicas}
                consistent = (
                    len(state.replicas) >= 2
                    and leader is not None
                    and len(terms) == 1
                    and len(peers) == 1
                    and all(
                        replica.role == "LEADER" or replica.leaderId == leader.peerId
                        for replica in state.replicas
                    )
                )
                if not consistent:
                    stable = 0
                else:
                    leadershipContinuous = leadershipContinuous and leader.peerId == leaderBefore
                    current = (leader.peerId, leader.term)
                    if current == signature:
                        stable += 1
                    else:
                        signature = current
                        stable = 1
                    if stable >= self._config.raftStableSamples:
                        return state, time.time(), leadershipContinuous
            except Exception:
                stable = 0
            await asyncio.sleep(self._config.raftPollIntervalSeconds)
        raise TimeoutError("timed out waiting for stable Raft leadership")

    async def _asyncWaitForFullRecovery(
        self,
        *,
        deadline: float,
        replica: str,
        deletedUid: str,
        serviceVip: str,
        expectedLeaderId: str,
        expectedTerm: int,
    ) -> tuple[RaftClusterState, float, str, float]:
        stable = 0
        signature: tuple[str, int, tuple[str, ...]] | None = None
        replacementUid = ""
        replacementReadyTimestamp = 0.0
        while time.monotonic() < deadline:
            try:
                state = await self._asyncSample()
                replacement = next(item for item in state.replicas if item.replica == replica)
                if replacement.pod.uid != deletedUid and not replacementReadyTimestamp:
                    replacementReadyTimestamp = time.time()
                vip = await asyncio.to_thread(self._raft.serviceVip, replica)
                endpointUid = await asyncio.to_thread(self._raft.endpointPodUid, replica)
                leader = state.leader()
                valid = (
                    state.isHealthy()
                    and replacement.pod.uid != deletedUid
                    and vip == serviceVip
                    and endpointUid == replacement.pod.uid
                    and leader is not None
                    and leader.peerId == expectedLeaderId
                    and leader.term == expectedTerm
                )
                if valid:
                    replacementUid = replacement.pod.uid
                    current = (leader.peerId, leader.term, replacement.peers)
                    if current == signature:
                        stable += 1
                    else:
                        signature = current
                        stable = 1
                    if stable >= self._config.raftStableSamples:
                        return state, time.time(), replacementUid, replacementReadyTimestamp
                else:
                    stable = 0
            except Exception:
                stable = 0
            await asyncio.sleep(self._config.raftPollIntervalSeconds)
        raise TimeoutError(f"timed out waiting for {replica} replacement and full Raft recovery")

    async def _asyncInjectFault(self, faultId: int, intendedRole: str) -> FaultObservation:
        before = await self._asyncSample()
        if not before.isHealthy() or before.leader() is None:
            raise RuntimeError("refusing fault injection because Raft is not healthy")
        leader = before.leader()
        if intendedRole == "leader":
            target = leader
        else:
            followers = sorted(
                (replica for replica in before.replicas if replica.role == "FOLLOWER"),
                key=lambda replica: replica.replica,
            )
            target = followers[(faultId // 2) % len(followers)]
        serviceVip = await asyncio.to_thread(self._raft.serviceVip, target.replica)
        deletedTimestamp = time.time()
        deletedMonotonic = time.monotonic()
        print(
            f"FAULT {faultId} deleting role={target.role.lower()} replica={target.replica} "
            f"pod={target.pod.name} term={leader.term} leader={leader.peerId}"
        )
        await asyncio.to_thread(self._raft.deletePod, target.pod.name)
        deadline = deletedMonotonic + self._config.raftRecoveryTimeoutSeconds
        leadership, leaderStableTimestamp, continuous = await self._asyncWaitForStableLeadership(
            deadline=deadline,
            leaderBefore=leader.peerId,
        )
        stableLeader = leadership.leader()
        assert stableLeader is not None
        recovered, recoveredTimestamp, replacementUid, replacementReadyTimestamp = (
            await self._asyncWaitForFullRecovery(
                deadline=deadline,
                replica=target.replica,
                deletedUid=target.pod.uid,
                serviceVip=serviceVip,
                expectedLeaderId=stableLeader.peerId,
                expectedTerm=stableLeader.term,
            )
        )
        replacement = next(replica for replica in recovered.replicas if replica.replica == target.replica)
        serviceVipAfter = await asyncio.to_thread(self._raft.serviceVip, target.replica)
        observation = FaultObservation(
            faultId=faultId,
            intendedRole=intendedRole,
            observedRole=target.role.lower(),
            replica=target.replica,
            deletedPod=target.pod.name,
            deletedPodUid=target.pod.uid,
            deletedPodIp=target.pod.ip,
            serviceVipBefore=serviceVip,
            serviceVipAfter=serviceVipAfter,
            leaderBefore=leader.peerId,
            leaderAfter=stableLeader.peerId,
            termBefore=leader.term,
            termAfter=stableLeader.term,
            deletedTimestamp=deletedTimestamp,
            deletedMonotonic=deletedMonotonic,
            leaderStableTimestamp=leaderStableTimestamp,
            electionSeconds=leaderStableTimestamp - deletedTimestamp,
            replacementPod=replacement.pod.name,
            replacementPodUid=replacementUid,
            replacementPodIp=replacement.pod.ip,
            replacementReadyTimestamp=replacementReadyTimestamp,
            recoveredTimestamp=recoveredTimestamp,
            recoverySeconds=recoveredTimestamp - deletedTimestamp,
            leadershipContinuous=continuous,
        )
        print(
            f"FAULT {faultId} recovered leader={observation.leaderAfter} "
            f"term={observation.termAfter} recovery_seconds={observation.recoverySeconds:.3f}"
        )
        return observation

    async def _asyncWaitForFinalConvergence(self) -> RaftClusterState:
        deadline = time.monotonic() + self._config.raftRecoveryTimeoutSeconds
        stable = 0
        signature: int | None = None
        while time.monotonic() < deadline:
            try:
                state = await self._asyncSample()
                if state.isConverged(maxIndexLag=self._config.maxFinalReplicationLag):
                    leader = state.leader()
                    assert leader is not None
                    current = leader.term
                    if current == signature:
                        stable += 1
                    else:
                        signature = current
                        stable = 1
                    if stable >= self._config.raftStableSamples:
                        return state
                else:
                    stable = 0
            except Exception:
                stable = 0
            await asyncio.sleep(self._config.raftPollIntervalSeconds)
        raise TimeoutError(
            "timed out waiting for final Raft convergence within "
            f"index_lag={self._config.maxFinalReplicationLag}"
        )

    async def _asyncCaptureOperatorTelemetry(self) -> None:
        jobIds = [workload.statistics.jobId for workload in self._workloads]
        try:
            self._operatorTelemetry = await asyncio.to_thread(
                self._raft.collectOperatorTelemetry,
                sinceTimestamp=self._experimentStartedIso,
                jobIds=jobIds,
            )
        except Exception as exc:
            self._operatorTelemetry = [
                f"telemetry unavailable: {type(exc).__name__}: {exc}"
            ]

    async def async_run(self) -> int:
        experimentStartMonotonic = 0.0
        try:
            self._initialState = await self._asyncPreflight()
            print(f"Starting {len(self._workloads)} reliability jobs")
            await asyncio.gather(*(workload.async_start() for workload in self._workloads))
            experimentStartMonotonic = time.monotonic()
            self._cooldownStartMonotonic = experimentStartMonotonic + (
                self._config.durationSeconds - self._config.cooldownSeconds
            )
            warmupHealthy = await self._asyncWaitWhileMonitoringWorkloads(
                self._config.warmupSeconds
            )
            if not warmupHealthy:
                raise RuntimeError("one or more workloads failed during warmup")
            self._warmupEndMonotonic = time.monotonic()
            warmupHealth = await asyncio.gather(
                *(workload.async_checkHealthy() for workload in self._workloads)
            )
            if not all(warmupHealth):
                raise RuntimeError("one or more workloads failed during warmup")
            if any(
                not any(
                    observation.outcome == "success"
                    and observation.completedMonotonic <= self._warmupEndMonotonic
                    for observation in workload.statistics.observations
                )
                for workload in self._workloads
            ):
                raise RuntimeError("one or more workloads completed warmup without a successful request")
            faultId = 0
            nextFault = time.monotonic()
            while time.monotonic() < self._cooldownStartMonotonic:
                delay = min(nextFault, self._cooldownStartMonotonic) - time.monotonic()
                if delay > 0:
                    if not await self._asyncWaitWhileMonitoringWorkloads(delay):
                        break
                if time.monotonic() >= self._cooldownStartMonotonic:
                    break
                intendedRole = "leader" if faultId % 2 == 0 else "follower"
                # The schedule is recorded independently of the outcome so a
                # failed run can be replayed with the same fault sequence.
                self._faultSchedule.append(
                    {
                        "faultId": faultId,
                        "intendedRole": intendedRole,
                        "plannedOffsetSeconds": max(
                            0.0, nextFault - experimentStartMonotonic
                        ),
                        "actualOffsetSeconds": max(
                            0.0, time.monotonic() - experimentStartMonotonic
                        ),
                    }
                )
                try:
                    fault = await self._asyncInjectFault(faultId, intendedRole)
                    self._faults.append(fault)
                except Exception as exc:
                    self._fatalErrors.append(f"fault {faultId}: {type(exc).__name__}: {exc}")
                    break
                workloadHealth = await asyncio.gather(
                    *(workload.async_checkHealthy() for workload in self._workloads)
                )
                if not all(workloadHealth):
                    self._fatalErrors.append(f"one or more workloads failed after fault {faultId}")
                    break
                faultId += 1
                nextFault = max(
                    nextFault + self._config.faultIntervalSeconds,
                    time.monotonic(),
                )
            remaining = (
                self._config.durationSeconds - (time.monotonic() - experimentStartMonotonic)
                if experimentStartMonotonic
                else 0.0
            )
            if self._fatalErrors:
                remaining = min(remaining, 30.0)
            if remaining > 0:
                await self._asyncWaitWhileMonitoringWorkloads(remaining)
        except Exception as exc:
            self._fatalErrors.append(f"{type(exc).__name__}: {exc}")
        finally:
            stopResults = await asyncio.gather(
                *(workload.async_stop() for workload in self._workloads),
                return_exceptions=True,
            )
            for result in stopResults:
                if isinstance(result, BaseException):
                    self._fatalErrors.append(
                        f"workload stop: {type(result).__name__}: {result}"
                    )
            try:
                self._finalState = await self._asyncWaitForFinalConvergence()
            except Exception as exc:
                self._fatalErrors.append(f"final convergence: {type(exc).__name__}: {exc}")
            await asyncio.gather(*(workload.async_cleanup() for workload in self._workloads))
            # Job cancellation shuts down the remote operators, which emits the
            # one-per-process aggregate outcome totals consumed by the gatherer
            # evidence gate. Capture after cleanup so those summaries are not
            # missed while retaining all records since experiment start.
            await self._asyncCaptureOperatorTelemetry()

        report = await self._asyncBuildReport()
        self._writeReport(report)
        self._printSummary(report)
        return 0 if report["passed"] else 1

    async def _asyncBuildReport(self) -> dict[str, Any]:
        jobReports = [
            workload.statistics.buildReport(
                faults=self._faults,
                warmupEndMonotonic=self._warmupEndMonotonic,
                cooldownStartMonotonic=self._cooldownStartMonotonic,
            )
            for workload in self._workloads
        ]
        violations = list(self._fatalErrors)
        for jobReport in jobReports:
            for violation in evaluateJobReport(jobReport, self._config):
                violations.append(f"job {jobReport['appId']}: {violation}")
        for fault in self._faults:
            if fault.recoverySeconds > self._config.raftRecoveryTimeoutSeconds:
                violations.append(
                    f"fault {fault.faultId}: recovery {fault.recoverySeconds:.3f}s exceeds budget"
                )
        replayMetrics = parseReplayMetrics(self._operatorTelemetry)
        violations.extend(
            evaluateReplayMetrics(
                replayMetrics=replayMetrics,
                jobReports=jobReports,
                config=self._config,
            )
        )
        violations.extend(
            evaluateGathererRecoveryMetrics(
                gathererMetrics=replayMetrics,
                config=self._config,
            )
        )
        for family, copies in sorted(self._copiesPerGraph.items()):
            if copies < self._config.minCopiesPerGraphFamily:
                violations.append(
                    f"graph family {family} ran {copies} copies, below the required "
                    f"{self._config.minCopiesPerGraphFamily}"
                )
        return {
            "schemaVersion": 3,
            "randomSeed": self._config.randomSeed,
            "copiesPerGraph": dict(sorted(self._copiesPerGraph.items())),
            "faultSchedule": self._faultSchedule,
            "replayMetrics": replayMetrics,
            "gathererReliability": buildGathererReliabilityReport(
                jobReports=jobReports,
                config=self._config,
                effectiveConfiguration=self._effectiveConfiguration,
            ),
            "startedTimestamp": self._experimentStartedTimestamp,
            "completedTimestamp": time.time(),
            "configuration": self._effectiveConfiguration,
            "initialRaftState": raftStateToDict(self._initialState),
            "finalRaftState": raftStateToDict(self._finalState),
            "faults": [asdict(fault) for fault in self._faults],
            "jobs": jobReports,
            "operatorTelemetry": self._operatorTelemetry,
            "violations": violations,
            "passed": not violations,
        }

    def _writeReport(self, report: dict[str, Any]) -> None:
        path = self._config.reportPath
        if not path:
            stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
            path = f"/tmp/opnet-reliability-{stamp}.json"
        with open(path, "w", encoding="utf-8") as output:
            json.dump(report, output, indent=2, sort_keys=True)
            output.write("\n")
        print(f"RELIABILITY REPORT {path}")

    def _printSummary(self, report: dict[str, Any]) -> None:
        for job in report["jobs"]:
            latency = job["latencyMs"]
            print(
                f"JOB SUMMARY app_id={job['appId']} workload={job['workloadType']} "
                f"requests={job['completed']} successes={job['counts']['success']} "
                f"errors={job['completed'] - job['counts']['success']} "
                f"error_rate={job['requestErrorRate']:.4f} "
                f"longest_failure_window_seconds={job['longestPostFaultFailureWindowSeconds']:.3f} "
                f"latency_p50_ms={latency['p50']:.3f} latency_p95_ms={latency['p95']:.3f} "
                f"latency_p99_ms={latency['p99']:.3f}"
            )
        replayMetrics = report.get("replayMetrics", {})
        copies = report.get("copiesPerGraph", {})
        print(
            "REPLAY SUMMARY "
            + " ".join(f"copies_per_graph[{family}]={count}" for family, count in copies.items())
            + f" replay_acceptances={replayMetrics.get('replayAcceptances', 0)}"
            + f" scatter_replay_hits={replayMetrics.get('scatterReplayHits', 0)}"
            + f" duplicate_confirmed_commits={replayMetrics.get('duplicateConfirmedCommits', 0)}"
            + f" outcome_unknown_events={replayMetrics.get('outcomeUnknownEvents', 0)}"
            + f" gatherer_reply_replay_hits="
            f"{replayMetrics.get('completedGathererReplyReplayHits', 0)}"
            + f" expired_late_reply_discards="
            f"{replayMetrics.get('expiredLateReplyDiscards', 0)}"
            + f" unknown_child_token_failures="
            f"{replayMetrics.get('unknownChildTokenFailures', 0)}"
            + f" max_observed_original_acceptances="
            f"{replayMetrics.get('maxObservedOriginalAcceptances', 0)}"
            + f" random_seed={report.get('randomSeed', 0)}"
        )
        status = "PASSED" if report["passed"] else "FAILED"
        print(f"OPNET RELIABILITY TEST {status} faults={len(report['faults'])}")
        for violation in report["violations"]:
            print(f"  - {violation}")
