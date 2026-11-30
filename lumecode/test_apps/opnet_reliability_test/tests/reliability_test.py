from __future__ import annotations

from dataclasses import replace
import json
import subprocess
import unittest

from lumecode.test_apps.opnet_reliability_test.experiment import evaluateJobReport
from lumecode.test_apps.opnet_reliability_test.experiment import buildGathererReliabilityReport
from lumecode.test_apps.opnet_reliability_test.experiment import evaluateGathererRecoveryMetrics
from lumecode.test_apps.opnet_reliability_test.experiment import evaluateReplayMetrics
from lumecode.test_apps.opnet_reliability_test.experiment import ExperimentConfig
from lumecode.test_apps.opnet_reliability_test.experiment import parseReplayMetrics
from lumecode.test_apps.opnet_reliability_test.experiment import resolveMinCopiesPerGraphFamily
from lumecode.test_apps.opnet_reliability_test.experiment import resolveRandomSeed
from lumecode.test_apps.opnet_reliability_test.experiment import resolveRunId
from lumecode.test_apps.opnet_reliability_test.experiment import validateGraphCopyFloor
from lumecode.test_apps.opnet_reliability_test.main import buildParser
from lumecode.test_apps.opnet_reliability_test.main import buildWorkloads
from lumecode.test_apps.opnet_reliability_test.main import validateArgs
from lumecode.test_apps.opnet_reliability_test.models import FaultObservation
from lumecode.test_apps.opnet_reliability_test.models import JobStatistics
from lumecode.test_apps.opnet_reliability_test.models import percentile
from lumecode.test_apps.opnet_reliability_test.models import RequestObservation
from lumecode.test_apps.opnet_reliability_test.raft_controller import buildIdentityNamespaceSelector
from lumecode.test_apps.opnet_reliability_test.raft_controller import buildOperatorPodSelector
from lumecode.test_apps.opnet_reliability_test.raft_controller import KubectlClient
from lumecode.test_apps.opnet_reliability_test.raft_controller import parseOperatorTelemetryLine
from lumecode.test_apps.opnet_reliability_test.raft_controller import parseRaftStat
from lumecode.test_apps.opnet_reliability_test.raft_controller import PodIdentity
from lumecode.test_apps.opnet_reliability_test.raft_controller import RaftClusterState
from lumecode.test_apps.opnet_reliability_test.raft_controller import RaftController


def _pod(replica: str, index: int) -> PodIdentity:
    return PodIdentity(
        replica=replica,
        name=f"{replica}-pod",
        uid=f"uid-{index}",
        ip=f"172.16.0.{index}",
        node=f"node-{index}",
        zone=f"zone-{index}",
        ready=True,
    )


def _raftPayload(*, peer: str, role: str, leader: str, index: int = 42) -> str:
    return f"""[opnet-substrate]
peer_id: {peer}
state: {role}
leader: {leader}
term: 7
peers: 10.0.0.1:50063:0:0 10.0.0.2:50063:0:0 10.0.0.3:50063:0:0
known_applied_index: {index}
last_committed_index: {index}
"""


def _fault() -> FaultObservation:
    return FaultObservation(
        faultId=0,
        intendedRole="leader",
        observedRole="leader",
        replica="opnet-substrate-replica0",
        deletedPod="pod-0",
        deletedPodUid="uid-0",
        deletedPodIp="172.16.0.1",
        serviceVipBefore="10.0.0.1",
        serviceVipAfter="10.0.0.1",
        leaderBefore="10.0.0.1:50063:0:0",
        leaderAfter="10.0.0.2:50063:0:0",
        termBefore=6,
        termAfter=7,
        deletedTimestamp=1000.0,
        deletedMonotonic=10.0,
        leaderStableTimestamp=1003.0,
        electionSeconds=3.0,
        replacementPod="pod-0-new",
        replacementPodUid="uid-0-new",
        replacementPodIp="172.16.0.8",
        replacementReadyTimestamp=1008.0,
        recoveredTimestamp=1008.0,
        recoverySeconds=8.0,
        leadershipContinuous=False,
    )


_CONTROL_NAMESPACE = "lumeflow-local"
# One of the identity namespaces the Security Controller drew for this
# cluster. The key is 20 random base32 characters, so nothing computes it: the
# harness finds these namespaces by their label and reads Pods in each.
_IDENTITY_NAMESPACE = "lumeflow-local-id-abcdefghijklmnopqrst"
_JOB_ID = "22222222-2222-2222-2222-222222222222"
_SINCE_TIMESTAMP = "2026-08-08T00:00:00Z"


class _FakeKubectlProcess:
    """A ``subprocess.run`` stand-in for ``KubectlClient``, keyed by real argv.

    Injected at the ``commandRunner`` boundary rather than by replacing
    ``KubectlClient`` with a duck-typed object, because a duck-typed object
    cannot fail the way this code fails. ``main.async_main`` hands
    ``RaftController`` a real ``KubectlClient``, and every defect this test
    exists to catch -- the wrong namespace, a label selector that matches
    nothing, a container name that does not exist -- lives in the argv that
    client builds. Here an unexpected argv raises ``KeyError`` rather than
    being quietly answered, which is exactly what the previous fake did.
    """

    def __init__(
        self,
        *,
        podsBySelector: dict[tuple[str, str], list[str]],
        logsByContainer: dict[tuple[str, str, str], str],
        namespacesBySelector: dict[str, list[str]] | None = None,
    ) -> None:
        self._podsBySelector = podsBySelector
        self._logsByContainer = logsByContainer
        self._namespacesBySelector = namespacesBySelector or {}
        self.commands: list[list[str]] = []

    def __call__(
        self,
        command: list[str],
        *,
        capture_output: bool,
        text: bool,
        check: bool,
        timeout: float,
    ) -> subprocess.CompletedProcess:
        self.commands.append(list(command))
        namespace = command[command.index("-n") + 1]
        if "namespaces" in command:
            selector = command[command.index("-l") + 1]
            names = self._namespacesBySelector[selector]
            payload = {"items": [{"metadata": {"name": name}} for name in names]}
            return subprocess.CompletedProcess(
                command, 0, stdout=json.dumps(payload), stderr=""
            )
        if "get" in command:
            selector = command[command.index("-l") + 1]
            podNames = self._podsBySelector[(namespace, selector)]
            payload = {"items": [{"metadata": {"name": name}} for name in podNames]}
            return subprocess.CompletedProcess(
                command, 0, stdout=json.dumps(payload), stderr=""
            )
        podName = command[command.index("logs") + 1]
        container = command[command.index("-c") + 1]
        return subprocess.CompletedProcess(
            command,
            0,
            stdout=self._logsByContainer[(namespace, podName, container)],
            stderr="",
        )


def _operatorController(
    *,
    podsBySelector: dict[tuple[str, str], list[str]],
    logsByContainer: dict[tuple[str, str, str], str],
    identityNamespaces: list[str] | None = None,
) -> tuple[RaftController, _FakeKubectlProcess]:
    runner = _FakeKubectlProcess(
        podsBySelector=podsBySelector,
        logsByContainer=logsByContainer,
        namespacesBySelector={
            buildIdentityNamespaceSelector(): (
                [_IDENTITY_NAMESPACE]
                if identityNamespaces is None
                else identityNamespaces
            )
        },
    )
    kubectl = KubectlClient(
        context="minikube",
        namespace=_CONTROL_NAMESPACE,
        commandRunner=runner,
    )
    return RaftController(kubectl), runner


def _plainTextRecord(*, severity: str, message: str) -> str:
    """One line in the shape ``SERVICE_LOG_FORMAT`` produces.

    No longer what a current operator container writes -- ``Operator.runMain``
    passes ``jsonToStdout=True``, so ``_operatorJsonRecord`` is that shape. This
    one is still reachable from the same container: an operator that passed
    ``jsonLogs=False``, an image built before that change, or a library that
    installed its own ``basicConfig`` handler alongside the JSON one.
    """
    return (
        f"2026-08-30 00:00:01,000 {severity} "
        f"lumecode.actgraph.runtime.v1.operator.operator {message}"
    )


def _operatorJsonRecord(*, severity: str, message: str) -> str:
    """One line in the shape ``JsonLogFormatter`` produces for an operator.

    The identity fields are the ones ``Operator.runMain`` derives: a
    ``service.name`` of ``lumeflow-operator.<class>`` and a
    ``service.instance.id`` that carries the Pod's hostname and the process id.
    """
    return json.dumps(
        {
            "timestamp": "2026-08-30T00:00:03.000000+00:00",
            "severity": severity,
            "logger": "lumecode.actgraph.runtime.v1.operator.operator",
            "message": message,
            "service.name": "lumeflow-operator.EvenOddSyncSorterOperator",
            "service.instance.id": (
                "lumeflow-operator.EvenOddSyncSorterOperator:even-odd-sorter-0:1"
            ),
        },
        separators=(",", ":"),
    )


def _sidecarJsonRecord(*, severity: str, message: str) -> str:
    """One line in the shape ``JsonStderrLogSink`` produces."""
    return json.dumps(
        {
            "timestamp": "2026-08-30T00:00:02.000000+00:00",
            "severity": severity,
            "message": message,
            "file": "braft_opnet_sidecar_main.cc",
            "line": 204,
            "service.name": "braft-opnet-sidecar",
            "service.instance.id": "braft-opnet-sidecar:1",
        },
        separators=(",", ":"),
    )


class ReliabilityTest(unittest.TestCase):
    def test_collectOperatorTelemetryFindsIdentityNamespacesByTheirLabel(
        self,
    ) -> None:
        """There is no derived operator namespace to read any more.

        `<control>-operators` no longer holds an operator Pod: each service
        identity has its own namespace whose name is 100 random bits on a
        Security Controller row, so nothing outside that row can compute it.
        The namespaces carry `lumesof.dev/identity-namespace=true`, and finding
        them by that label is the only way back. A harness still deriving the
        old name would list a namespace that does not exist, get an empty
        answer -- which is not an error -- and report no diagnostics forever,
        which is exactly the failure this method has already had once.
        """
        selector = buildOperatorPodSelector(jobId=_JOB_ID)
        otherNamespace = "lumeflow-local-id-tsrqponmlkjihgfedcba"
        controller, runner = _operatorController(
            identityNamespaces=[_IDENTITY_NAMESPACE, otherNamespace],
            podsBySelector={
                (_IDENTITY_NAMESPACE, selector): ["even-odd-sorter-0"],
                (otherNamespace, selector): ["even-odd-scatterer-0"],
            },
            logsByContainer={
                (_IDENTITY_NAMESPACE, "even-odd-sorter-0", "operator"): "",
                (_IDENTITY_NAMESPACE, "even-odd-sorter-0", "opnet-sidecar"): "",
                (otherNamespace, "even-odd-scatterer-0", "operator"): "",
                (otherNamespace, "even-odd-scatterer-0", "opnet-sidecar"): "",
            },
        )

        controller.collectOperatorTelemetry(
            sinceTimestamp=_SINCE_TIMESTAMP, jobIds=[_JOB_ID]
        )

        # The namespace selector is the label the Security Controller stamps,
        # read from the executor's concrete-values module rather than restated.
        self.assertEqual(
            buildIdentityNamespaceSelector(),
            "lumesof.dev/identity-namespace=true",
        )
        # The selector is the executor's own label set, not a restatement: it
        # pins app and job id and nothing else, so it matches the Pods a live
        # executor renders.
        self.assertEqual(
            selector, f"app=lumeflow-operator,lumeflow-job-id={_JOB_ID}"
        )
        self.assertEqual(
            runner.commands[0][4:],
            [
                "get",
                "namespaces",
                "-l",
                buildIdentityNamespaceSelector(),
                "-o",
                "json",
            ],
        )
        # One Pod listing per identity namespace, and logs read out of the
        # namespace the Pod was found in -- never out of the control namespace
        # the client was built with.
        self.assertEqual(
            [command[3:] for command in runner.commands[1:]],
            [
                [
                    _IDENTITY_NAMESPACE,
                    "get",
                    "pods",
                    "-l",
                    selector,
                    "-o",
                    "json",
                ],
                [
                    _IDENTITY_NAMESPACE,
                    "logs",
                    "even-odd-sorter-0",
                    "-c",
                    "operator",
                    f"--since-time={_SINCE_TIMESTAMP}",
                ],
                [
                    _IDENTITY_NAMESPACE,
                    "logs",
                    "even-odd-sorter-0",
                    "-c",
                    "opnet-sidecar",
                    f"--since-time={_SINCE_TIMESTAMP}",
                ],
                [otherNamespace, "get", "pods", "-l", selector, "-o", "json"],
                [
                    otherNamespace,
                    "logs",
                    "even-odd-scatterer-0",
                    "-c",
                    "operator",
                    f"--since-time={_SINCE_TIMESTAMP}",
                ],
                [
                    otherNamespace,
                    "logs",
                    "even-odd-scatterer-0",
                    "-c",
                    "opnet-sidecar",
                    f"--since-time={_SINCE_TIMESTAMP}",
                ],
            ],
        )
        for command in runner.commands[1:]:
            self.assertNotEqual(
                command[command.index("-n") + 1], _CONTROL_NAMESPACE
            )

    def test_collectOperatorTelemetryReadsBothLogShapes(self) -> None:
        selector = buildOperatorPodSelector(jobId=_JOB_ID)
        operatorLines = [
            _plainTextRecord(severity="INFO", message="Operator handler idle"),
            # An INFO line whose text merely contains "ERROR:". It must not be
            # collected: the level lives in the level field, and matching that
            # substring is how a routine message about someone else's error
            # gets counted as this operator's diagnostic.
            _plainTextRecord(
                severity="INFO", message="upstream replied ERROR: not found"
            ),
            _plainTextRecord(
                severity="INFO",
                message=(
                    "publish acceptance=duplicate original_acceptances=3 "
                    "replay_acceptances=1"
                ),
            ),
            _plainTextRecord(severity="ERROR", message="handler raised ValueError"),
            "Traceback (most recent call last):",
        ]
        sidecarLines = [
            _sidecarJsonRecord(severity="INFO", message="sidecar heartbeat"),
            _sidecarJsonRecord(
                severity="WARNING", message="opnet publish retry exhausted"
            ),
        ]
        controller, _ = _operatorController(
            podsBySelector={(_IDENTITY_NAMESPACE, selector): ["even-odd-sorter-0"]},
            logsByContainer={
                (_IDENTITY_NAMESPACE, "even-odd-sorter-0", "operator"): "\n".join(
                    operatorLines
                ),
                (_IDENTITY_NAMESPACE, "even-odd-sorter-0", "opnet-sidecar"): "\n".join(
                    sidecarLines
                ),
            },
        )

        telemetry = controller.collectOperatorTelemetry(
            sinceTimestamp=_SINCE_TIMESTAMP, jobIds=[_JOB_ID]
        )

        self.assertFalse(any("ERROR: not found" in record for record in telemetry))
        self.assertEqual(
            telemetry,
            [
                (
                    f"pod=even-odd-sorter-0 container=operator job_id={_JOB_ID} "
                    "timestamp=2026-08-30 00:00:01,000 body=publish "
                    "acceptance=duplicate original_acceptances=3 replay_acceptances=1"
                ),
                (
                    f"pod=even-odd-sorter-0 container=operator job_id={_JOB_ID} "
                    "timestamp=2026-08-30 00:00:01,000 "
                    "body=handler raised ValueError"
                ),
                (
                    f"pod=even-odd-sorter-0 container=opnet-sidecar job_id={_JOB_ID} "
                    "timestamp=2026-08-30T00:00:02.000000+00:00 "
                    "body=opnet publish retry exhausted"
                ),
            ],
        )

    def test_collectOperatorTelemetryReadsJsonOperatorRecords(self) -> None:
        # The current operator container's real shape: `Operator.runMain`
        # configures `JsonLogFormatter` on stdout, so the replay evidence this
        # harness exists to collect arrives as JSON fields rather than as a
        # formatted prefix. Reading it must go through the same severity and
        # token rules as the plain-text shape, including the trap where "ERROR:"
        # appears inside an INFO record's message.
        selector = buildOperatorPodSelector(jobId=_JOB_ID)
        operatorLines = [
            _operatorJsonRecord(severity="INFO", message="Operator handler idle"),
            _operatorJsonRecord(
                severity="INFO", message="upstream replied ERROR: not found"
            ),
            _operatorJsonRecord(
                severity="INFO",
                message=(
                    "publish acceptance=duplicate original_acceptances=3 "
                    "replay_acceptances=1"
                ),
            ),
            _operatorJsonRecord(severity="ERROR", message="handler raised ValueError"),
        ]
        controller, _ = _operatorController(
            podsBySelector={(_IDENTITY_NAMESPACE, selector): ["even-odd-sorter-0"]},
            logsByContainer={
                (_IDENTITY_NAMESPACE, "even-odd-sorter-0", "operator"): "\n".join(
                    operatorLines
                ),
                (_IDENTITY_NAMESPACE, "even-odd-sorter-0", "opnet-sidecar"): "",
            },
        )

        telemetry = controller.collectOperatorTelemetry(
            sinceTimestamp=_SINCE_TIMESTAMP, jobIds=[_JOB_ID]
        )

        self.assertFalse(any("ERROR: not found" in record for record in telemetry))
        self.assertEqual(
            telemetry,
            [
                (
                    f"pod=even-odd-sorter-0 container=operator job_id={_JOB_ID} "
                    "timestamp=2026-08-30T00:00:03.000000+00:00 body=publish "
                    "acceptance=duplicate original_acceptances=3 replay_acceptances=1"
                ),
                (
                    f"pod=even-odd-sorter-0 container=operator job_id={_JOB_ID} "
                    "timestamp=2026-08-30T00:00:03.000000+00:00 "
                    "body=handler raised ValueError"
                ),
            ],
        )

    def test_collectOperatorTelemetryFeedsReplayMetrics(self) -> None:
        selector = buildOperatorPodSelector(jobId=_JOB_ID)
        operatorLines = [
            _plainTextRecord(
                severity="INFO",
                message=(
                    "publish acceptance=duplicate original_acceptances=7 "
                    "replay_acceptances=2 slot=3"
                ),
            ),
            _plainTextRecord(
                severity="INFO",
                message=(
                    "Publish outcome totals publish_original_acceptances=7 "
                    "publish_replay_acceptances=2 gatherer_reply_replay_hits=4 "
                    "expired_late_reply_discards=1 unknown_child_token_failures=0"
                ),
            ),
        ]
        controller, _ = _operatorController(
            podsBySelector={(_IDENTITY_NAMESPACE, selector): ["even-odd-sorter-0"]},
            logsByContainer={
                (_IDENTITY_NAMESPACE, "even-odd-sorter-0", "operator"): "\n".join(
                    operatorLines
                ),
                (_IDENTITY_NAMESPACE, "even-odd-sorter-0", "opnet-sidecar"): "",
            },
        )

        # The rendered record format is a contract with parseReplayMetrics, which
        # matches `job_id=` and the counter tokens with regexes. Reformatting the
        # record without noticing would leave every counter at zero.
        metrics = parseReplayMetrics(
            controller.collectOperatorTelemetry(
                sinceTimestamp=_SINCE_TIMESTAMP, jobIds=[_JOB_ID]
            )
        )

        self.assertEqual(metrics["replayAcceptances"], 1)
        self.assertEqual(metrics["maxObservedOriginalAcceptances"], 7)
        self.assertEqual(metrics["maxObservedReplayAcceptances"], 2)
        self.assertEqual(metrics["completedGathererReplyReplayHits"], 4)
        self.assertEqual(metrics["expiredLateReplyDiscards"], 1)
        self.assertEqual(metrics["unknownChildTokenFailures"], 0)

    def test_collectOperatorTelemetryPreservesFirstAndLastDiagnostics(self) -> None:
        selector = buildOperatorPodSelector(jobId=_JOB_ID)
        operatorLines = [_plainTextRecord(severity="INFO", message="routine event")]
        operatorLines.extend(
            _plainTextRecord(severity="ERROR", message=f"diagnostic-{index}")
            for index in range(1001)
        )
        controller, _ = _operatorController(
            podsBySelector={(_IDENTITY_NAMESPACE, selector): ["even-odd-sorter-0"]},
            logsByContainer={
                (_IDENTITY_NAMESPACE, "even-odd-sorter-0", "operator"): "\n".join(
                    operatorLines
                ),
                (_IDENTITY_NAMESPACE, "even-odd-sorter-0", "opnet-sidecar"): "",
            },
        )

        telemetry = controller.collectOperatorTelemetry(
            sinceTimestamp=_SINCE_TIMESTAMP, jobIds=[_JOB_ID]
        )

        self.assertEqual(len(telemetry), 1000)
        self.assertIn("body=diagnostic-0", telemetry[0])
        self.assertIn("body=diagnostic-1000", telemetry[-1])
        self.assertIn(f"job_id={_JOB_ID}", telemetry[0])
        self.assertFalse(any("routine event" in record for record in telemetry))

    def test_parseOperatorTelemetryLineHandlesEveryShapeAPodEmits(self) -> None:
        self.assertEqual(
            parseOperatorTelemetryLine(
                _sidecarJsonRecord(severity="WARNING", message="retry exhausted")
            ),
            ("2026-08-30T00:00:02.000000+00:00", "WARNING", "retry exhausted"),
        )
        self.assertEqual(
            parseOperatorTelemetryLine(
                _plainTextRecord(severity="ERROR", message="handler raised")
            ),
            ("2026-08-30 00:00:01,000", "ERROR", "handler raised"),
        )
        # Neither shape: kept whole rather than dropped, because a traceback
        # continuation line is real diagnostic text.
        self.assertEqual(
            parseOperatorTelemetryLine("  ValueError: bad payload  "),
            ("", "", "ValueError: bad payload"),
        )
        # A `{` that is not JSON must not be swallowed either.
        self.assertEqual(
            parseOperatorTelemetryLine("{not json"),
            ("", "", "{not json"),
        )
        self.assertEqual(parseOperatorTelemetryLine("   "), ("", "", ""))

    def test_parseRaftStatBuildsHealthyCluster(self) -> None:
        peers = [f"10.0.0.{index}:50063:0:0" for index in range(1, 4)]
        states = []
        for index, peer in enumerate(peers, start=1):
            states.append(
                parseRaftStat(
                    replica=f"opnet-substrate-replica{index - 1}",
                    pod=_pod(f"opnet-substrate-replica{index - 1}", index),
                    payload=_raftPayload(
                        peer=peer,
                        role="LEADER" if index == 1 else "FOLLOWER",
                        leader=peers[0],
                    ),
                )
            )
        cluster = RaftClusterState(replicas=tuple(states))
        self.assertTrue(cluster.isHealthy())
        self.assertTrue(cluster.isExactlyConverged())
        self.assertTrue(cluster.isConverged(maxIndexLag=0))
        self.assertEqual(cluster.leader(), states[0])

        lagging = RaftClusterState(
            replicas=(
                states[0],
                replace(states[1], lastCommittedIndex=40, knownAppliedIndex=39),
                replace(states[2], lastCommittedIndex=41, knownAppliedIndex=40),
            )
        )
        self.assertFalse(lagging.isExactlyConverged())
        self.assertTrue(lagging.isConverged(maxIndexLag=3))
        self.assertFalse(lagging.isConverged(maxIndexLag=1))

    def test_parseRaftStatRejectsMissingFields(self) -> None:
        with self.assertRaisesRegex(ValueError, "missing"):
            parseRaftStat(
                replica="opnet-substrate-replica0",
                pod=_pod("opnet-substrate-replica0", 1),
                payload="state: LEADER\nterm: 1\n",
            )

    def test_jobReportClassifiesOutcomesAndFaultWindow(self) -> None:
        statistics = JobStatistics(
            workloadType="even-odd",
            appId="app-1",
            jobId="job-1",
            startedTimestamp=990.0,
            stoppedTimestamp=1020.0,
            finalJobStatus="JOB_STATUS_CANCELLED",
            observations=[
                RequestObservation(0, 5.0, 6.0, 995.0, 996.0, 1000.0, "success"),
                RequestObservation(1, 10.0, 11.0, 1000.0, 1001.0, 1000.0, "timeout", "deadline"),
                RequestObservation(2, 12.0, 14.0, 1002.0, 1004.0, 2000.0, "success"),
                RequestObservation(3, 20.0, 21.0, 1010.0, 1011.0, 1000.0, "outcome_unknown", "ambiguous"),
                RequestObservation(4, 25.0, 26.0, 1015.0, 1016.0, 1000.0, "success"),
            ],
        )
        report = statistics.buildReport(
            faults=[_fault()],
            warmupEndMonotonic=9.0,
            cooldownStartMonotonic=24.0,
        )
        self.assertEqual(report["counts"]["success"], 3)
        self.assertEqual(report["counts"]["timeout"], 1)
        self.assertEqual(report["counts"]["outcome_unknown"], 1)
        self.assertEqual(report["longestPostFaultFailureWindowSeconds"], 4.0)
        self.assertEqual(report["warmupSuccesses"], 1)
        self.assertEqual(report["cooldownSuccesses"], 1)
        self.assertEqual(len(report["timelineBuckets"]), 3)
        self.assertEqual(
            report["timelineBuckets"][1]["outcomes"],
            {"timeout": 1, "success": 1},
        )

    def test_evaluateJobReportAppliesPerJobBudgets(self) -> None:
        report = {
            "counts": {"incorrect_response": 1},
            "requestErrorRate": 0.06,
            "longestPostFaultFailureWindowSeconds": 31.0,
            "warmupSuccesses": 1,
            "cooldownSuccesses": 1,
            "finalJobStatus": "JOB_STATUS_CANCELLED",
        }
        violations = evaluateJobReport(report, ExperimentConfig())
        self.assertEqual(len(violations), 3)

    def test_permanentlyStalledJobFailsPostConvergenceRecoveryGate(self) -> None:
        statistics = JobStatistics(
            workloadType="even-odd",
            appId="app-stalled",
            startedTimestamp=990.0,
            stoppedTimestamp=1030.0,
            finalJobStatus="JOB_STATUS_CANCELLED",
            observations=[
                RequestObservation(0, 5.0, 6.0, 995.0, 996.0, 100.0, "success"),
                RequestObservation(1, 11.0, 12.0, 1001.0, 1002.0, 100.0, "timeout"),
            ],
        )
        report = statistics.buildReport(
            faults=[_fault()],
            warmupEndMonotonic=9.0,
            cooldownStartMonotonic=25.0,
        )

        violations = evaluateJobReport(
            report,
            replace(
                ExperimentConfig(),
                maxRequestErrorRate=1.0,
                maxFailureWindowSeconds=100.0,
            ),
        )

        self.assertTrue(any("did not recover after Raft convergence" in item for item in violations))

    def test_faultLocalizedFailureThenCooldownSuccessPassesRecoveryGate(self) -> None:
        statistics = JobStatistics(
            workloadType="even-odd",
            appId="app-recovered",
            startedTimestamp=990.0,
            stoppedTimestamp=1030.0,
            finalJobStatus="JOB_STATUS_CANCELLED",
            observations=[
                RequestObservation(0, 5.0, 6.0, 995.0, 996.0, 100.0, "success"),
                RequestObservation(1, 11.0, 12.0, 1001.0, 1002.0, 100.0, "timeout"),
                RequestObservation(2, 19.0, 20.0, 1009.0, 1010.0, 100.0, "success"),
                RequestObservation(3, 25.0, 26.0, 1015.0, 1016.0, 100.0, "success"),
            ],
        )
        report = statistics.buildReport(
            faults=[_fault()],
            warmupEndMonotonic=9.0,
            cooldownStartMonotonic=24.0,
        )

        violations = evaluateJobReport(
            report,
            replace(
                ExperimentConfig(),
                maxRequestErrorRate=1.0,
                maxFailureWindowSeconds=100.0,
            ),
        )

        self.assertEqual(violations, [])
        self.assertEqual(report["faultWindows"][0]["failuresAfterRaftRecovery"], 0)

    def test_reportIncludesDeadlineAndEstimatedRetentionHorizon(self) -> None:
        report = buildGathererReliabilityReport(
            jobReports=[
                {
                    "appId": "app-1",
                    "startedTimestamp": 100.0,
                    "stoppedTimestamp": 110.0,
                    "completed": 20,
                }
            ],
            config=replace(
                ExperimentConfig(), gathererChildOutcomeEpochCapacity=100
            ),
            effectiveConfiguration={"even_odd_request_timeout_ms": 30_000},
        )

        self.assertEqual(report["executionDeadlineMsByWorkload"]["even-odd"], 30_000)
        self.assertEqual(
            report["outcomeRetention"]["estimatedHorizonSecondsByJobAtObservedRequestRate"]["app-1"],
            100.0,
        )

    def test_percentileInterpolates(self) -> None:
        self.assertEqual(percentile([1.0, 2.0, 3.0], 0.5), 2.0)
        self.assertEqual(percentile([], 0.99), 0.0)


class DeterministicReplayReportingTest(unittest.TestCase):
    """Replay metrics, copy floors, and run reproducibility metadata."""

    def test_parseReplayMetricsCountsEachEvidenceKind(self) -> None:
        telemetry = [
            "pod=a timestamp=t body=Publish accepted as replay output_port='out' "
            "message_id='m1' acceptance=duplicate original_acceptances=7 "
            "replay_acceptances=2 detail='message_id already exists'",
            "pod=a timestamp=t body=Best-effort publish accepted as replay port='out' "
            "message_id='m2' acceptance=duplicate original_acceptances=9 "
            "replay_acceptances=3 detail='x'",
            "pod=b timestamp=t body=scatter already accepted for scatterer_key=j:m "
            "master_message_id=abc",
            "pod=c timestamp=t body=substrate sync scatter duplicate confirms earlier commit "
            "hop=1 target=t request_id=r",
            "pod=c timestamp=t body=scatter outcome unknown after 4 attempts request_id=r",
            "pod=d timestamp=t body=Operator publish stream established",
            "pod=d job_id=job-1 timestamp=t body=Publish outcome totals "
            "publish_original_acceptances=8 publish_replay_acceptances=2 "
            "gatherer_reply_replay_hits=2 expired_late_reply_discards=3 "
            "unknown_child_token_failures=0",
        ]

        metrics = parseReplayMetrics(telemetry)

        self.assertEqual(metrics["replayAcceptances"], 2)
        self.assertEqual(metrics["scatterReplayHits"], 1)
        self.assertEqual(metrics["duplicateConfirmedCommits"], 1)
        self.assertEqual(metrics["outcomeUnknownEvents"], 1)
        self.assertEqual(metrics["completedGathererReplyReplayHits"], 2)
        self.assertEqual(metrics["expiredLateReplyDiscards"], 3)
        self.assertEqual(metrics["unknownChildTokenFailures"], 0)
        # Totals ride along on the replay lines, so the highest seen is the
        # best available lower bound on original acceptances.
        self.assertEqual(metrics["maxObservedOriginalAcceptances"], 9)
        self.assertEqual(metrics["maxObservedReplayAcceptances"], 3)

    def test_parseReplayMetricsIsZeroWithoutEvidence(self) -> None:
        metrics = parseReplayMetrics(["pod=a timestamp=t body=Operator stream ended"])
        self.assertEqual(metrics["replayAcceptances"], 0)
        self.assertEqual(metrics["scatterReplayHits"], 0)
        self.assertEqual(metrics["maxObservedOriginalAcceptances"], 0)

    def test_publishOutcomeTotalsUseLatestPerJobAndSumJobs(self) -> None:
        metrics = parseReplayMetrics(
            [
                "job_id=job-a body=Publish outcome totals "
                "gatherer_reply_replay_hits=1 expired_late_reply_discards=2 "
                "unknown_child_token_failures=0",
                "job_id=job-a body=Publish outcome totals "
                "gatherer_reply_replay_hits=3 expired_late_reply_discards=4 "
                "unknown_child_token_failures=1",
                "job_id=job-b body=Publish outcome totals "
                "gatherer_reply_replay_hits=5 expired_late_reply_discards=6 "
                "unknown_child_token_failures=2",
            ]
        )

        self.assertEqual(metrics["completedGathererReplyReplayHits"], 8)
        self.assertEqual(metrics["expiredLateReplyDiscards"], 10)
        self.assertEqual(metrics["unknownChildTokenFailures"], 3)

    @staticmethod
    def _buildJobReport(*, appId: str, success: int, incorrect: int) -> dict:
        return {
            "appId": appId,
            "counts": {"success": success, "incorrect_response": incorrect},
        }

    def test_evaluateReplayMetricsFlagsCorruptedResponses(self) -> None:
        violations = evaluateReplayMetrics(
            replayMetrics=parseReplayMetrics([]),
            jobReports=[self._buildJobReport(appId="job-a", success=10, incorrect=2)],
            config=ExperimentConfig(),
        )
        self.assertTrue(any("replay corrupted 2 response" in item for item in violations))

    def test_evaluateReplayMetricsFlagsJobWithNoSuccesses(self) -> None:
        violations = evaluateReplayMetrics(
            replayMetrics=parseReplayMetrics([]),
            jobReports=[self._buildJobReport(appId="job-a", success=0, incorrect=0)],
            config=ExperimentConfig(),
        )
        self.assertTrue(any("no successful requests" in item for item in violations))

    def test_evaluateReplayMetricsPassesCleanRunWithoutEvidenceRequirement(self) -> None:
        violations = evaluateReplayMetrics(
            replayMetrics=parseReplayMetrics([]),
            jobReports=[self._buildJobReport(appId="job-a", success=10, incorrect=0)],
            config=ExperimentConfig(),
        )
        self.assertEqual(violations, [])

    def test_evaluateReplayMetricsRequiresEvidenceWhenAsked(self) -> None:
        config = replace(ExperimentConfig(), requireReplayEvidence=True)
        jobReports = [self._buildJobReport(appId="job-a", success=10, incorrect=0)]

        withoutEvidence = evaluateReplayMetrics(
            replayMetrics=parseReplayMetrics([]),
            jobReports=jobReports,
            config=config,
        )
        self.assertTrue(any("no replay evidence" in item for item in withoutEvidence))

        withEvidence = evaluateReplayMetrics(
            replayMetrics=parseReplayMetrics(
                ["pod=a body=... acceptance=duplicate original_acceptances=1 replay_acceptances=1"]
            ),
            jobReports=jobReports,
            config=config,
        )
        self.assertEqual(withEvidence, [])

    def test_obsoleteDiscardIsRecoveryEvidenceButNotClientSuccess(self) -> None:
        metrics = parseReplayMetrics(
            [
                "pod=a job_id=job-1 body=Publish outcome totals "
                "publish_original_acceptances=0 publish_replay_acceptances=0 "
                "gatherer_reply_replay_hits=0 expired_late_reply_discards=1 "
                "unknown_child_token_failures=0"
            ]
        )
        violations = evaluateGathererRecoveryMetrics(
            gathererMetrics=metrics,
            config=replace(ExperimentConfig(), requireGathererRecoveryEvidence=True),
        )

        self.assertEqual(violations, [])
        self.assertEqual(metrics["expiredLateReplyDiscards"], 1)

    def test_unknownChildTokenRemainsViolation(self) -> None:
        metrics = parseReplayMetrics(
            [
                "pod=a job_id=job-1 body=Publish outcome totals "
                "publish_original_acceptances=1 publish_replay_acceptances=0 "
                "gatherer_reply_replay_hits=0 expired_late_reply_discards=0 "
                "unknown_child_token_failures=2"
            ]
        )

        violations = evaluateGathererRecoveryMetrics(
            gathererMetrics=metrics,
            config=ExperimentConfig(),
        )

        self.assertTrue(any("unknown child token failures=2" in item for item in violations))

    def test_gkeQualificationRequiresFourCopiesPerGraphFamily(self) -> None:
        self.assertEqual(
            resolveMinCopiesPerGraphFamily(provider="gke", override=0), 4
        )
        validateGraphCopyFloor(
            provider="gke",
            override=0,
            copiesByFamily={"even-odd": 4, "scatter-gather": 4},
        )
        for insufficient in (
            {"even-odd": 3, "scatter-gather": 4},
            {"even-odd": 4, "scatter-gather": 1},
        ):
            with self.subTest(copies=insufficient):
                with self.assertRaises(ValueError) as raised:
                    validateGraphCopyFloor(
                        provider="gke", override=0, copiesByFamily=insufficient
                    )
                self.assertIn(
                    "concurrent copies per graph family", str(raised.exception)
                )

    def test_localRunsDefaultToOneCopyPerGraphFamily(self) -> None:
        self.assertEqual(
            resolveMinCopiesPerGraphFamily(provider="local", override=0), 1
        )
        # kubeconfig deploys onto a cluster the harness did not create, and is
        # a developer flow like local rather than the qualification check.
        self.assertEqual(
            resolveMinCopiesPerGraphFamily(provider="kubeconfig", override=0), 1
        )
        validateGraphCopyFloor(
            provider="local",
            override=0,
            copiesByFamily={"even-odd": 1, "scatter-gather": 1},
        )

    def test_explicitCopyFloorOverridesProviderDefault(self) -> None:
        self.assertEqual(
            resolveMinCopiesPerGraphFamily(provider="gke", override=2), 2
        )
        validateGraphCopyFloor(
            provider="gke",
            override=2,
            copiesByFamily={"even-odd": 2, "scatter-gather": 2},
        )

    def test_randomSeedIsHonoredAndOtherwiseGenerated(self) -> None:
        self.assertEqual(resolveRandomSeed(requestedSeed=12345), 12345)
        self.assertGreater(resolveRandomSeed(requestedSeed=0), 0)

    def test_reusedSeedDoesNotReuseRunIdentity(self) -> None:
        first = resolveRunId(randomSeed=12345, runEntropy="run-a")
        second = resolveRunId(randomSeed=12345, runEntropy="run-b")

        self.assertNotEqual(first, second)
        self.assertTrue(first.startswith("3039-"))



_RELIABILITY_REQUIRED = [
    # There is no default cluster: the runner needs the cluster's UUID.
    "--cluster-id=5a0c1000-0000-4000-8000-0000000000c1",
    "--kubectl-context=minikube",
    "--namespace=lumeflow-local",
    "--provider=local",
    "--sorter-image=registry/sorter@sha256:1",
    "--verifier-image=registry/verifier@sha256:2",
    "--entrypoint-image=registry/entrypoint@sha256:3",
    "--lcm-image=registry/lcm@sha256:4",
    "--gcd-image=registry/gcd@sha256:5",
    "--product-image=registry/product@sha256:6",
]


class ReliabilityCommandLineTest(unittest.TestCase):
    """The runner reaches the cluster only through --cluster-api-url."""

    def test_everyWorkloadIsGivenTheClusterApiUrlAndTheTokenSource(self) -> None:
        args = buildParser().parse_args(
            [
                "--cluster-api-url=http://127.0.0.1:8080",
                "--capability-token-file=/tmp/token",
                "--even-odd-jobs=2",
                "--scatter-gather-jobs=1",
                *_RELIABILITY_REQUIRED,
            ]
        )
        validateArgs(args)

        workloads = buildWorkloads(args, randomSeed=7)

        self.assertEqual(len(workloads), 3)
        for workload in workloads:
            self.assertEqual(workload._clusterApiUrl, "http://127.0.0.1:8080")
            self.assertEqual(workload._capabilityTokenFile, "/tmp/token")
        self.assertEqual(
            [workload.adapter.workloadType for workload in workloads],
            ["even-odd", "even-odd", "scatter-gather"],
        )

    def test_theRetiredFlowServerAndConfigServiceFlagsAreRefused(self) -> None:
        for flag in (
            "--flow-server=tcp://127.0.0.1:30070",
            "--config-service=tcp://127.0.0.1:30074",
            "--tls-ca-cert-path=/tmp/lumesof_roots.pem",
        ):
            with self.subTest(flag=flag):
                args = buildParser().parse_args(
                    ["--cluster-api-url=http://127.0.0.1:8080", flag, *_RELIABILITY_REQUIRED]
                )
                with self.assertRaises(ValueError) as raised:
                    validateArgs(args)
                self.assertIn("--cluster-api-url", str(raised.exception))

    def test_noClusterApiUrlIsRefused(self) -> None:
        with self.assertRaises(ValueError) as raised:
            validateArgs(buildParser().parse_args(_RELIABILITY_REQUIRED))
        self.assertIn("No cluster API URL", str(raised.exception))


if __name__ == "__main__":
    unittest.main()
