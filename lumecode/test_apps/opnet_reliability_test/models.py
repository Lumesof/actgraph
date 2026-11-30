from __future__ import annotations

from dataclasses import asdict, dataclass, field
import math
from typing import Any


@dataclass(frozen=True)
class RequestObservation:
    sequence: int
    startedMonotonic: float
    completedMonotonic: float
    startedTimestamp: float
    completedTimestamp: float
    latencyMs: float
    outcome: str
    detail: str = ""


@dataclass(frozen=True)
class FaultObservation:
    faultId: int
    intendedRole: str
    observedRole: str
    replica: str
    deletedPod: str
    deletedPodUid: str
    deletedPodIp: str
    serviceVipBefore: str
    serviceVipAfter: str
    leaderBefore: str
    leaderAfter: str
    termBefore: int
    termAfter: int
    deletedTimestamp: float
    deletedMonotonic: float
    leaderStableTimestamp: float
    electionSeconds: float
    replacementPod: str
    replacementPodUid: str
    replacementPodIp: str
    replacementReadyTimestamp: float
    recoveredTimestamp: float
    recoverySeconds: float
    leadershipContinuous: bool
    error: str = ""


def percentile(values: list[float], quantile: float) -> float:
    if not values:
        return 0.0
    if quantile < 0.0 or quantile > 1.0:
        raise ValueError("quantile must be in range [0, 1]")
    ordered = sorted(values)
    position = (len(ordered) - 1) * quantile
    lower = math.floor(position)
    upper = math.ceil(position)
    if lower == upper:
        return ordered[lower]
    fraction = position - lower
    return ordered[lower] + (ordered[upper] - ordered[lower]) * fraction


@dataclass
class JobStatistics:
    workloadType: str
    appId: str
    jobId: str = ""
    startedTimestamp: float = 0.0
    stoppedTimestamp: float = 0.0
    cancelledTimestamp: float = 0.0
    finalJobStatus: str = "UNKNOWN"
    cleanupError: str = ""
    observations: list[RequestObservation] = field(default_factory=list)

    def buildReport(
        self,
        *,
        faults: list[FaultObservation],
        warmupEndMonotonic: float,
        cooldownStartMonotonic: float,
        maxFailureSamples: int = 100,
    ) -> dict[str, Any]:
        counts = {
            "success": 0,
            "incorrect_response": 0,
            "timeout": 0,
            "transport_error": 0,
            "outcome_unknown": 0,
            "other_error": 0,
        }
        latencies: list[float] = []
        failures: list[dict[str, Any]] = []
        successTimes: list[float] = []
        timeline: dict[int, dict[str, Any]] = {}
        for observation in self.observations:
            counts.setdefault(observation.outcome, 0)
            counts[observation.outcome] += 1
            latencies.append(observation.latencyMs)
            if observation.outcome == "success":
                successTimes.append(observation.completedMonotonic)
            elif len(failures) < maxFailureSamples:
                failures.append(asdict(observation))
            offset = max(0.0, observation.startedTimestamp - self.startedTimestamp)
            bucketOffset = int(offset // 10.0) * 10
            bucket = timeline.setdefault(
                bucketOffset,
                {
                    "offsetSeconds": bucketOffset,
                    "startedTimestamp": self.startedTimestamp + bucketOffset,
                    "completed": 0,
                    "success": 0,
                    "errors": 0,
                    "outcomes": {},
                    "maxLatencyMs": 0.0,
                },
            )
            bucket["completed"] += 1
            bucket["success"] += observation.outcome == "success"
            bucket["errors"] += observation.outcome != "success"
            bucket["outcomes"].setdefault(observation.outcome, 0)
            bucket["outcomes"][observation.outcome] += 1
            bucket["maxLatencyMs"] = max(bucket["maxLatencyMs"], observation.latencyMs)

        total = len(self.observations)
        errorCount = total - counts["success"]
        faultWindows: list[dict[str, Any]] = []
        longestWindow = 0.0
        for faultIndex, fault in enumerate(faults):
            faultRecoveredMonotonic = fault.deletedMonotonic + fault.recoverySeconds
            nextFaultMonotonic = (
                faults[faultIndex + 1].deletedMonotonic
                if faultIndex + 1 < len(faults)
                else math.inf
            )
            lastSuccessObservation = next(
                (
                    observation
                    for observation in reversed(self.observations)
                    if observation.outcome == "success"
                    and observation.completedMonotonic <= fault.deletedMonotonic
                ),
                None,
            )
            firstSuccessObservation = next(
                (
                    observation
                    for observation in self.observations
                    if observation.outcome == "success"
                    and observation.completedMonotonic >= fault.deletedMonotonic
                ),
                None,
            )
            firstSuccess = next(
                (value for value in successTimes if value >= fault.deletedMonotonic),
                None,
            )
            firstSuccessAfterRecoveryObservation = next(
                (
                    observation
                    for observation in self.observations
                    if observation.outcome == "success"
                    and observation.completedMonotonic >= faultRecoveredMonotonic
                    and observation.completedMonotonic < nextFaultMonotonic
                ),
                None,
            )
            interruption = (
                max(0.0, firstSuccess - fault.deletedMonotonic)
                if firstSuccess is not None
                else max(0.0, self.stoppedTimestamp - fault.deletedTimestamp)
            )
            longestWindow = max(longestWindow, interruption)
            duringFault = [
                observation
                for observation in self.observations
                if fault.deletedMonotonic
                <= observation.completedMonotonic
                <= faultRecoveredMonotonic
            ]
            recoveryEnd = (
                firstSuccessAfterRecoveryObservation.completedMonotonic
                if firstSuccessAfterRecoveryObservation is not None
                else nextFaultMonotonic
            )
            failuresAfterRaftRecovery = [
                observation
                for observation in self.observations
                if observation.outcome != "success"
                and faultRecoveredMonotonic <= observation.completedMonotonic < recoveryEnd
            ]
            faultWindows.append(
                {
                    "faultId": fault.faultId,
                    "firstSuccessAfterFaultSeconds": interruption,
                    "recovered": firstSuccess is not None,
                    "lastSuccessBeforeFaultTimestamp": (
                        lastSuccessObservation.completedTimestamp
                        if lastSuccessObservation is not None
                        else None
                    ),
                    "firstSuccessAfterFaultTimestamp": (
                        firstSuccessObservation.completedTimestamp
                        if firstSuccessObservation is not None
                        else None
                    ),
                    "recoveredAfterRaftRecovery": (
                        firstSuccessAfterRecoveryObservation is not None
                    ),
                    "firstSuccessAfterRaftRecoverySeconds": (
                        firstSuccessAfterRecoveryObservation.completedMonotonic
                        - faultRecoveredMonotonic
                        if firstSuccessAfterRecoveryObservation is not None
                        else None
                    ),
                    "firstSuccessAfterRaftRecoveryTimestamp": (
                        firstSuccessAfterRecoveryObservation.completedTimestamp
                        if firstSuccessAfterRecoveryObservation is not None
                        else None
                    ),
                    "requestsDuringRaftRecovery": len(duringFault),
                    "errorsDuringRaftRecovery": sum(
                        observation.outcome != "success" for observation in duringFault
                    ),
                    "failuresAfterRaftRecovery": len(failuresAfterRaftRecovery),
                    "failureOutcomesAfterRaftRecovery": {
                        outcome: sum(
                            observation.outcome == outcome
                            for observation in failuresAfterRaftRecovery
                        )
                        for outcome in sorted(
                            {observation.outcome for observation in failuresAfterRaftRecovery}
                        )
                    },
                }
            )

        return {
            "workloadType": self.workloadType,
            "appId": self.appId,
            "jobId": self.jobId,
            "startedTimestamp": self.startedTimestamp,
            "stoppedTimestamp": self.stoppedTimestamp,
            "cancelledTimestamp": self.cancelledTimestamp,
            "finalJobStatus": self.finalJobStatus,
            "cleanupError": self.cleanupError,
            "scheduled": total,
            "completed": total,
            "counts": counts,
            "requestErrorRate": errorCount / total if total else 1.0,
            "latencyMs": {
                "min": min(latencies, default=0.0),
                "max": max(latencies, default=0.0),
                "p50": percentile(latencies, 0.50),
                "p95": percentile(latencies, 0.95),
                "p99": percentile(latencies, 0.99),
            },
            "longestPostFaultFailureWindowSeconds": longestWindow,
            "warmupSuccesses": sum(value <= warmupEndMonotonic for value in successTimes),
            "cooldownSuccesses": sum(value >= cooldownStartMonotonic for value in successTimes),
            "lastSuccessTimestamp": (
                next(
                    observation.completedTimestamp
                    for observation in reversed(self.observations)
                    if observation.outcome == "success"
                )
                if successTimes
                else None
            ),
            "faultWindows": faultWindows,
            "timelineBuckets": [timeline[offset] for offset in sorted(timeline)],
            "failureSamples": failures,
        }
