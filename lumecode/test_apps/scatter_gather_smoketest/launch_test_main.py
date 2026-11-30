"""Launch the scatter-gather smoke test against a cluster's cluster API.

The cluster is named by `--cluster-api-url` alone; every request goes through
the ActGraph SDK (`lumecode/test_apps/smoke_test/cluster_api_access.py`). For a local
or self-hosted cluster that URL is a port-forward to its gateway:

    kubectl -n <namespace> port-forward svc/cluster-api 8080:80
    ... --cluster-api-url=http://127.0.0.1:8080
"""

from __future__ import annotations

import argparse
import asyncio
from collections.abc import Callable
from dataclasses import dataclass
import math
import sys
import time
import uuid
from typing import Sequence

from lumecode.test_apps.scatter_gather_smoketest import scatter_gather_smoketest_pb2
from lumecode.test_apps.scatter_gather_smoketest.smoke_flow import SmokeCase
from lumecode.test_apps.scatter_gather_smoketest.smoke_flow import buildDeterministicCases
from lumecode.test_apps.scatter_gather_smoketest.smoke_flow import buildSyncDag
from lumecode.test_apps.scatter_gather_smoketest.smoke_flow import serializeRequest
from lumecode.test_apps.scatter_gather_smoketest.smoke_flow import verifyResponsePayload
from lumecode.test_apps.smoke_test.cluster_api_access import (
    addClusterApiArguments,
    async_cancelAndAwaitCancelled,
    async_openClusterApiClient,
    async_submitAndAwaitStarted,
    resolveClusterApiUrl,
)
from lumecode.actgraph.runtime.v1.flow_server import dag_pb2
from lumecode.actgraph.runtime.v1.flow_server.capability_token_source import (
    CapabilityTokenError,
    addCapabilityTokenArguments,
    resolveCapabilityToken,
)
from lumesof.actgraph import Client, ClusterApiError, Job

_DEFAULT_OWNER = "smoke-test@example.com"
_DEFAULT_APP_ID = "smoke-test-scatter-gather"
_DEFAULT_REQUEST_COUNT = 100
_DEFAULT_MAX_CONCURRENCY = 1

_SMOKE_RPC_TIMEOUT_SECONDS = 30.0
_SMOKE_CASE_DEADLINE_SECONDS = 30.0
_START_JOB_READY_TIMEOUT_SECONDS = 500.0
_CANCEL_TIMEOUT_SECONDS = 500.0
NUMBER_PAIR_TYPE_URL = (
    f"type.googleapis.com/{scatter_gather_smoketest_pb2.NumberPair.DESCRIPTOR.full_name}"
)


@dataclass(frozen=True)
class ScatterGatherSubmission:
    """What the smoke run submits: the DAG bytes, the token bound to them, and how to start it."""

    owner: str
    serializedDag: bytes
    capabilityToken: str
    appId: str
    enableDebug: bool = False


def _printSmokeStats(
    *,
    startSeconds: float | None,
    requestLatenciesMs: Sequence[float] | None,
    cancelSeconds: float | None,
    maxConcurrency: int,
) -> None:
    print("\nSMOKE TEST STATS")
    if startSeconds is not None:
        print(f"  Time to STARTED: {startSeconds:.2f}s")
    if requestLatenciesMs is not None:
        print(f"  Request latency stats (count={len(requestLatenciesMs)} max_concurrency={maxConcurrency})")
        print(
            "    "
            + " ".join(
                [
                    f"p_min={_formatLatencyMs(_percentileMs(requestLatenciesMs, 0))}",
                    f"p_max={_formatLatencyMs(_percentileMs(requestLatenciesMs, 100))}",
                    f"p_50={_formatLatencyMs(_percentileMs(requestLatenciesMs, 50))}",
                    f"p_90={_formatLatencyMs(_percentileMs(requestLatenciesMs, 90))}",
                    f"p_99={_formatLatencyMs(_percentileMs(requestLatenciesMs, 99))}",
                ]
            )
        )
    if cancelSeconds is not None:
        print(f"  CancelJob time: {cancelSeconds:.2f}s")


def _percentileMs(values: Sequence[float], percentile: float) -> float:
    if not values:
        raise ValueError("values must not be empty")
    if percentile < 0.0 or percentile > 100.0:
        raise ValueError("percentile must be in range [0, 100]")

    ordered = sorted(values)
    if len(ordered) == 1:
        return ordered[0]
    if percentile == 0.0:
        return ordered[0]
    if percentile == 100.0:
        return ordered[-1]

    position = (len(ordered) - 1) * (percentile / 100.0)
    lowerIndex = int(math.floor(position))
    upperIndex = int(math.ceil(position))
    lowerValue = ordered[lowerIndex]
    upperValue = ordered[upperIndex]
    if lowerIndex == upperIndex:
        return lowerValue
    fraction = position - lowerIndex
    return lowerValue + (upperValue - lowerValue) * fraction


def _formatLatencyMs(value: float) -> str:
    return f"{value:.3f}ms"


def _progressPercent(completed: int, total: int) -> int:
    if completed < 0:
        raise ValueError("completed must not be negative")
    if total <= 0:
        raise ValueError("total must be greater than zero")
    if completed >= total:
        return 100
    return (completed * 100) // total


def _formatProgressStatus(completed: int, total: int) -> str:
    percent = _progressPercent(completed, total)
    return f"Progress: {percent}% ({completed}/{total} requests complete)"


def _printLaunchError(exc: Exception) -> None:
    if isinstance(exc, ClusterApiError) and exc.code == "CLUSTER_NOT_REACHABLE" and exc.status == 0:
        # The SDK's own (status 0): nothing was sent (boundary design §14). An
        # answered `CLUSTER_NOT_REACHABLE` (an HTTP answer) is a refusal below.
        print(f"ERROR: the cluster API is unreachable: {exc.message}", file=sys.stderr)
        return
    if isinstance(exc, ClusterApiError):
        print(
            f"ERROR: the cluster API refused the request: {exc.code} (HTTP {exc.status}, "
            f"request {exc.request_id or '<none>'}): {exc.message}",
            file=sys.stderr,
        )
        return
    print(f"ERROR: {exc}", file=sys.stderr)


def buildParser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Launch the scatter-gather Lumeflow smoke test against a cluster's cluster API.",
    )
    addClusterApiArguments(parser)
    parser.add_argument(
        "--cluster-id",
        required=True,
        help=(
            "The cluster's UUID, as `lumectl clusters list` shows it; a `fake` "
            "cluster's fixed capability token is found by it. There is no default."
        ),
    )
    parser.add_argument("--owner", default=_DEFAULT_OWNER, help="SubmitJob owner")
    parser.add_argument("--app-id", default=_DEFAULT_APP_ID, help="Sync app id used for the smoke job")
    parser.add_argument(
        "--enable-debug",
        action="store_true",
        help="Preserve failed StartJob resources and emit sidecar logs to /tmp for debugging.",
    )
    parser.add_argument("--entrypoint-image", required=True, help="Entrypoint operator image URL")
    parser.add_argument("--lcm-image", required=True, help="LCM operator image URL")
    parser.add_argument("--gcd-image", required=True, help="GCD operator image URL")
    parser.add_argument("--product-image", required=True, help="Product operator image URL")
    parser.add_argument(
        "--request-count",
        type=int,
        default=_DEFAULT_REQUEST_COUNT,
        help=f"Number of deterministic requests to send (default: {_DEFAULT_REQUEST_COUNT})",
    )
    parser.add_argument(
        "--max-concurrency",
        type=int,
        default=_DEFAULT_MAX_CONCURRENCY,
        help=f"Maximum in-flight requests (default: {_DEFAULT_MAX_CONCURRENCY})",
    )
    addCapabilityTokenArguments(parser)
    return parser


def validateArgs(args: argparse.Namespace) -> str:
    """The cluster API URL, once every flag is usable.

    Raises:
        ValueError: (or `ClusterApiTargetError`) naming the unusable flag.
    """
    if args.request_count <= 0:
        raise ValueError("--request-count must be greater than zero")
    if args.max_concurrency <= 0:
        raise ValueError("--max-concurrency must be greater than zero")
    return resolveClusterApiUrl(args)


def buildSubmission(args: argparse.Namespace, dag: dag_pb2.Dag) -> ScatterGatherSubmission:
    """What the smoke run submits, token included.

    The token is resolved exactly as `lumectl jobs submit` resolves it: a
    pre-minted file wins; otherwise a `fake`-mode cluster's fixed token is read
    from this machine's lumectl state, which the deploy wrote. The DAG is
    serialized once and those bytes are submitted, because the token is bound
    to their hash.
    """
    dagBytes = dag.SerializeToString()
    capabilityToken = resolveCapabilityToken(
        args,
        dag_bytes=dagBytes,
        cluster_id=uuid.UUID(args.cluster_id.strip()),
        authority_mode=args.service_identity_authority,
    )
    return ScatterGatherSubmission(
        owner=args.owner.strip(),
        serializedDag=dagBytes,
        capabilityToken=capabilityToken,
        appId=args.app_id.strip(),
        enableDebug=args.enable_debug,
    )


async def async_submitScatterGatherJob(
    client: Client,
    submission: ScatterGatherSubmission,
    *,
    startTimeoutSeconds: float = _START_JOB_READY_TIMEOUT_SECONDS,
    report: Callable[[str], None] = print,
) -> Job:
    """Submit the smoke job and start it; its handle once it is `STARTED`."""
    report("Submitting job")
    return await async_submitAndAwaitStarted(
        client,
        owner=submission.owner,
        serializedDag=submission.serializedDag,
        capabilityToken=submission.capabilityToken,
        appId=submission.appId,
        enableDebug=submission.enableDebug,
        startTimeoutSeconds=startTimeoutSeconds,
        report=report,
    )


async def async_runCases(
    job: Job,
    cases: Sequence[SmokeCase],
    *,
    maxConcurrency: int,
    caseDeadlineSeconds: float = _SMOKE_CASE_DEADLINE_SECONDS,
    callTimeoutSeconds: float = _SMOKE_RPC_TIMEOUT_SECONDS,
) -> tuple[list[str], list[float]]:
    """Send every case through the job; the failures and the answered requests' latencies."""
    syncClient = job.syncClient()
    semaphore = asyncio.Semaphore(maxConcurrency)
    requestLatenciesMs: list[float] = []
    progressLock = asyncio.Lock()
    completedRequests = 0
    lastReportedPercent = 0
    totalRequests = len(cases)

    async def _async_recordProgress() -> None:
        nonlocal completedRequests, lastReportedPercent
        async with progressLock:
            completedRequests += 1
            currentPercent = _progressPercent(completedRequests, totalRequests)
            if currentPercent <= lastReportedPercent:
                return
            lastReportedPercent = currentPercent
            print(_formatProgressStatus(completedRequests, totalRequests))

    async def _async_runCase(caseIndex: int, case: SmokeCase) -> str | None:
        async with semaphore:
            payload = serializeRequest(case=case)
            deadline = time.monotonic() + caseDeadlineSeconds
            lastError: Exception | None = None
            while True:
                requestStart = time.monotonic()
                try:
                    reply = await syncClient.async_call(
                        payload=payload,
                        payloadTypeUrl=NUMBER_PAIR_TYPE_URL,
                        timeoutMs=int(callTimeoutSeconds * 1000),
                    )
                except Exception as exc:
                    lastError = exc
                    if time.monotonic() >= deadline:
                        break
                    await asyncio.sleep(1.0)
                    continue

                if not reply:
                    if time.monotonic() >= deadline:
                        break
                    await asyncio.sleep(1.0)
                    continue

                requestLatenciesMs.append((time.monotonic() - requestStart) * 1000.0)
                await _async_recordProgress()
                correct, detail = verifyResponsePayload(case=case, payload=reply)
                if not correct:
                    return f"Case index={caseIndex} {detail}"
                return None

            if lastError is None:
                return f"Case index={caseIndex} timed out waiting for a response"
            return f"Case index={caseIndex} failed: {type(lastError).__name__}: {lastError}"

    results = await asyncio.gather(*[_async_runCase(index, case) for index, case in enumerate(cases)])
    failures = [failure for failure in results if failure is not None]
    for failure in failures:
        print(f"  FAIL  {failure}")
    return failures, requestLatenciesMs


async def asyncRunSmokeTest(args: argparse.Namespace) -> int:
    clusterApiUrl = validateArgs(args)
    dag = buildSyncDag(
        entrypointImage=args.entrypoint_image.strip(),
        lcmImage=args.lcm_image.strip(),
        gcdImage=args.gcd_image.strip(),
        productImage=args.product_image.strip(),
    )
    submission = buildSubmission(args, dag)

    async with async_openClusterApiClient(clusterApiUrl) as client:
        submitStart = time.monotonic()
        job = await async_submitScatterGatherJob(client, submission)
        startSeconds = time.monotonic() - submitStart
        print("Job started")

        cases = buildDeterministicCases(caseCount=args.request_count)
        failures, requestLatenciesMs = await async_runCases(
            job, cases, maxConcurrency=args.max_concurrency
        )

        if failures:
            print(f"\nSMOKE TEST FAILED ({len(failures)}/{len(cases)} assertions failed)")
            _printSmokeStats(
                startSeconds=startSeconds,
                requestLatenciesMs=requestLatenciesMs if requestLatenciesMs else None,
                cancelSeconds=None,
                maxConcurrency=args.max_concurrency,
            )
            return 1

        print(f"\nSMOKE TEST PASSED ({len(cases)}/{len(cases)} assertions passed)")
        print("Cancelling smoke-test job")
        cancelStart = time.monotonic()
        await async_cancelAndAwaitCancelled(
            client, job.id(), reason="smoke test cleanup", timeoutSeconds=_CANCEL_TIMEOUT_SECONDS
        )
        cancelSeconds = time.monotonic() - cancelStart
        print(f"CancelJob issued for job_id={job.id()}")
        _printSmokeStats(
            startSeconds=startSeconds,
            requestLatenciesMs=requestLatenciesMs if requestLatenciesMs else None,
            cancelSeconds=cancelSeconds,
            maxConcurrency=args.max_concurrency,
        )
        return 0


def main(argv: Sequence[str] | None = None) -> int:
    parser = buildParser()
    args = parser.parse_args(argv)
    try:
        return asyncio.run(asyncRunSmokeTest(args))
    except KeyboardInterrupt:
        return 130
    except (
        ClusterApiError,
        TimeoutError,
        RuntimeError,
        CapabilityTokenError,
        ValueError,
    ) as exc:
        # `RuntimeError`: the job reached a status it never leaves (an image
        # that does not pull fails it) before `STARTED`.
        _printLaunchError(exc)
        return 1


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
