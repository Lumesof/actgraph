"""The reliability test's workloads: synchronous jobs called through the cluster API.

Each `WorkloadRunner` submits one job and calls it on a schedule. Every request
goes to the cluster API at `clusterApiUrl` through the ActGraph SDK
(`lumecode/test_apps/smoke_test/cluster_api_access.py`); nothing dials Flow Server,
Config Query or a substrate. The fault injection (`raft_controller.py`) reaches
the substrate through kubectl, as an operator of the cluster does.
"""

from __future__ import annotations

import argparse
import asyncio
from contextlib import AsyncExitStack
from dataclasses import dataclass
import time
from typing import Protocol
import uuid

from lumecode.test_apps.scatter_gather_smoketest.smoke_flow import buildDeterministicCases
from lumecode.test_apps.scatter_gather_smoketest.smoke_flow import buildSyncDag
from lumecode.test_apps.scatter_gather_smoketest.smoke_flow import serializeRequest
from lumecode.test_apps.scatter_gather_smoketest.smoke_flow import verifyResponsePayload
from lumecode.test_apps.scatter_gather_smoketest import scatter_gather_smoketest_pb2
from lumecode.test_apps.smoke_test.cluster_api_access import (
    async_cancelAndAwaitCancelled,
    async_openClusterApiClient,
    async_submitAndAwaitStarted,
)
from lumecode.test_apps.smoke_test.even_odd.smoke_flow import buildEvenOddDag
from lumecode.actgraph.runtime.v1.flow_server.capability_token_source import (
    CAPABILITY_AUTHORITY_FAKE,
    resolveCapabilityToken,
)
from lumecode.actgraph.runtime.v1.operator.tests import even_odd_operator_pb2
from lumesof.actgraph import Client, ClusterApiError, SyncCallOutcomeUnknownError

from lumecode.test_apps.opnet_reliability_test.models import JobStatistics
from lumecode.test_apps.opnet_reliability_test.models import RequestObservation


_START_TIMEOUT_SECONDS = 500.0
_CANCEL_TIMEOUT_SECONDS = 120.0


class WorkloadAdapter(Protocol):
    workloadType: str
    payloadTypeUrl: str

    def buildDag(self): ...

    def buildPayload(self, sequence: int) -> bytes: ...

    def verifyPayload(self, sequence: int, payload: bytes) -> tuple[bool, str]: ...


@dataclass(frozen=True)
class EvenOddAdapter:
    sorterImage: str
    verifierImage: str
    workloadType: str = "even-odd"
    payloadTypeUrl: str = (
        "type.googleapis.com/" + even_odd_operator_pb2.NumberMessage.DESCRIPTOR.full_name
    )

    def buildDag(self):
        return buildEvenOddDag(sorterImage=self.sorterImage, verifierImage=self.verifierImage)

    def buildPayload(self, sequence: int) -> bytes:
        return even_odd_operator_pb2.NumberMessage(number=sequence).SerializeToString()

    def verifyPayload(self, sequence: int, payload: bytes) -> tuple[bool, str]:
        _ = sequence
        verdict = even_odd_operator_pb2.VerdictMessage()
        verdict.ParseFromString(payload)
        if verdict.verdict != "pass":
            return False, f"expected verdict='pass', actual={verdict.verdict!r}"
        return True, ""


@dataclass(frozen=True)
class ScatterGatherAdapter:
    entrypointImage: str
    lcmImage: str
    gcdImage: str
    productImage: str
    workloadType: str = "scatter-gather"
    payloadTypeUrl: str = (
        "type.googleapis.com/" + scatter_gather_smoketest_pb2.NumberPair.DESCRIPTOR.full_name
    )

    def buildDag(self):
        return buildSyncDag(
            entrypointImage=self.entrypointImage,
            lcmImage=self.lcmImage,
            gcdImage=self.gcdImage,
            productImage=self.productImage,
        )

    def buildPayload(self, sequence: int) -> bytes:
        cases = buildDeterministicCases(caseCount=100)
        return serializeRequest(case=cases[sequence % len(cases)])

    def verifyPayload(self, sequence: int, payload: bytes) -> tuple[bool, str]:
        cases = buildDeterministicCases(caseCount=100)
        return verifyResponsePayload(case=cases[sequence % len(cases)], payload=payload)


class WorkloadRunner:
    def __init__(
        self,
        *,
        adapter: WorkloadAdapter,
        clusterApiUrl: str,
        clusterId: str,
        owner: str,
        appId: str,
        requestIntervalMs: int,
        requestTimeoutMs: int,
        maxConcurrency: int,
        capabilityTokenFile: str = "",
        serviceIdentityAuthority: str = CAPABILITY_AUTHORITY_FAKE,
        startTimeoutSeconds: float = _START_TIMEOUT_SECONDS,
    ) -> None:
        self.adapter = adapter
        self.statistics = JobStatistics(workloadType=adapter.workloadType, appId=appId)
        self._clusterApiUrl = clusterApiUrl
        self._exitStack = AsyncExitStack()
        self._client: Client | None = None
        self._capabilityTokenFile = capabilityTokenFile
        self._serviceIdentityAuthority = serviceIdentityAuthority
        self._startTimeoutSeconds = startTimeoutSeconds
        self._clusterId = clusterId
        self._owner = owner
        self._appId = appId
        self._requestInterval = requestIntervalMs / 1000.0
        self._requestTimeoutMs = requestTimeoutMs
        self._semaphore = asyncio.Semaphore(maxConcurrency)
        self._job = None
        self._syncClient = None
        self._stop = asyncio.Event()
        self._scheduler: asyncio.Task[None] | None = None
        self._tasks: set[asyncio.Task[None]] = set()
        self._failureWindowStartMonotonic: float | None = None
        self._lastSuccessMonotonic = time.monotonic()
        self._lastProgressMonotonic = time.monotonic()

    def _buildSubmission(self) -> tuple[bytes, str]:
        """The DAG bytes, serialized once, and the capability token bound to them."""
        dagBytes = self.adapter.buildDag().SerializeToString()
        capabilityToken = resolveCapabilityToken(
            argparse.Namespace(capability_token_file=self._capabilityTokenFile),
            dag_bytes=dagBytes,
            cluster_id=uuid.UUID(self._clusterId),
            authority_mode=self._serviceIdentityAuthority,
        )
        return dagBytes, capabilityToken

    async def async_start(self) -> None:
        dagBytes, capabilityToken = self._buildSubmission()
        self._client = await self._exitStack.enter_async_context(
            async_openClusterApiClient(self._clusterApiUrl)
        )
        self.statistics.startedTimestamp = time.time()
        self._job = await async_submitAndAwaitStarted(
            self._client,
            owner=self._owner,
            serializedDag=dagBytes,
            capabilityToken=capabilityToken,
            appId=self._appId,
            # Started with debug on, as before the cluster API: a job that
            # fails keeps its resources for an hour to be looked at (§9.2).
            enableDebug=True,
            startTimeoutSeconds=self._startTimeoutSeconds,
        )
        self.statistics.jobId = self._job.id()
        self.statistics.finalJobStatus = "JOB_STATUS_STARTED"
        self._syncClient = self._job.syncClient()
        self._scheduler = asyncio.create_task(self._asyncSchedule())

    async def _asyncSchedule(self) -> None:
        sequence = 0
        nextRequest = time.monotonic()
        while not self._stop.is_set():
            delay = nextRequest - time.monotonic()
            if delay > 0:
                try:
                    await asyncio.wait_for(self._stop.wait(), timeout=delay)
                    break
                except TimeoutError:
                    pass
            await self._semaphore.acquire()
            if self._stop.is_set():
                self._semaphore.release()
                break
            task = asyncio.create_task(self._asyncRunRequest(sequence))
            self._tasks.add(task)
            task.add_done_callback(self._tasks.discard)
            sequence += 1
            nextRequest = max(nextRequest + self._requestInterval, time.monotonic())

    async def _asyncRunRequest(self, sequence: int) -> None:
        startedMonotonic = time.monotonic()
        startedTimestamp = time.time()
        outcome = "other_error"
        detail = ""
        try:
            assert self._syncClient is not None
            reply = await self._syncClient.async_call(
                payload=self.adapter.buildPayload(sequence),
                payloadTypeUrl=self.adapter.payloadTypeUrl,
                timeoutMs=self._requestTimeoutMs,
            )
            correct, detail = self.adapter.verifyPayload(sequence, reply)
            outcome = "success" if correct else "incorrect_response"
        except SyncCallOutcomeUnknownError as exc:
            outcome = "outcome_unknown"
            detail = str(exc)
        except ClusterApiError as exc:
            # Status 0 is the SDK's own code for a transport failure
            # (`CLUSTER_NOT_REACHABLE`); any other is the cluster API's answer.
            outcome = "transport_error" if exc.status == 0 else "other_error"
            detail = f"{type(exc).__name__}: {exc}"
        except (TimeoutError, asyncio.TimeoutError) as exc:
            outcome = "timeout"
            detail = str(exc)
        except Exception as exc:
            name = type(exc).__name__
            outcome = "transport_error" if any(
                token in name.lower() for token in ("transport", "connection", "stream")
            ) else "other_error"
            detail = f"{name}: {exc}"
        finally:
            completedMonotonic = time.monotonic()
            observation = RequestObservation(
                sequence=sequence,
                startedMonotonic=startedMonotonic,
                completedMonotonic=completedMonotonic,
                startedTimestamp=startedTimestamp,
                completedTimestamp=time.time(),
                latencyMs=(completedMonotonic - startedMonotonic) * 1000.0,
                outcome=outcome,
                detail=detail,
            )
            self.statistics.observations.append(observation)
            self._logOutcomeTransition(observation)
            self._semaphore.release()

    def _logOutcomeTransition(self, observation: RequestObservation) -> None:
        if observation.outcome == "success":
            self._lastSuccessMonotonic = observation.completedMonotonic
            if self._failureWindowStartMonotonic is not None:
                duration = observation.completedMonotonic - self._failureWindowStartMonotonic
                print(
                    f"WORKLOAD RECOVERED app_id={self._appId} "
                    f"workload={self.adapter.workloadType} sequence={observation.sequence} "
                    f"failure_window_seconds={duration:.3f}"
                )
                self._failureWindowStartMonotonic = None
        elif self._failureWindowStartMonotonic is None:
            self._failureWindowStartMonotonic = observation.completedMonotonic
            print(
                f"WORKLOAD FAILURE START app_id={self._appId} "
                f"workload={self.adapter.workloadType} sequence={observation.sequence} "
                f"outcome={observation.outcome} timestamp={observation.completedTimestamp:.6f} "
                f"detail={observation.detail!r}"
            )

        if observation.completedMonotonic - self._lastProgressMonotonic < 10.0:
            return
        observations = self.statistics.observations
        successes = sum(item.outcome == "success" for item in observations)
        print(
            f"WORKLOAD PROGRESS app_id={self._appId} workload={self.adapter.workloadType} "
            f"completed={len(observations)} successes={successes} "
            f"errors={len(observations) - successes} in_flight={len(self._tasks)} "
            f"last_success_age_seconds="
            f"{observation.completedMonotonic - self._lastSuccessMonotonic:.3f}"
        )
        self._lastProgressMonotonic = observation.completedMonotonic

    async def async_checkHealthy(self) -> bool:
        if not self.statistics.jobId or self._client is None:
            return False
        response = await self._client.async_getJobStatus(jobId=self.statistics.jobId)
        self.statistics.finalJobStatus = f"JOB_STATUS_{response.status}"
        return response.status == "STARTED"

    async def async_stop(self) -> None:
        self._stop.set()
        if self._scheduler is not None:
            await self._scheduler
        if self._tasks:
            await asyncio.gather(*tuple(self._tasks))
        self.statistics.stoppedTimestamp = time.time()
        if self._failureWindowStartMonotonic is not None:
            print(
                f"WORKLOAD FAILURE OPEN AT STOP app_id={self._appId} "
                f"workload={self.adapter.workloadType} failure_window_seconds="
                f"{time.monotonic() - self._failureWindowStartMonotonic:.3f}"
            )

    async def async_cleanup(self) -> None:
        try:
            if self.statistics.jobId and self._client is not None:
                await async_cancelAndAwaitCancelled(
                    self._client,
                    self.statistics.jobId,
                    reason="opnet reliability test cleanup",
                    timeoutSeconds=_CANCEL_TIMEOUT_SECONDS,
                )
                self.statistics.finalJobStatus = "JOB_STATUS_CANCELLED"
                self.statistics.cancelledTimestamp = time.time()
        except Exception as exc:
            self.statistics.cleanupError = f"{type(exc).__name__}: {exc}"
        finally:
            await self._exitStack.aclose()
