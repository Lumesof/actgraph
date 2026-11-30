"""Run the LangGraph smoke test against a cluster's cluster API.

It submits the smoke DAG and runs `smoke_flow.async_runScenario`: an input
that interrupts, its resume, a later input on the same thread, and two
requests at once on one thread. Each reply is checked against the same graph
run in this process. The stream sink's records are not visible from here;
`langgraph_standalone_driver_test` checks them on a local OpNet.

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
import sys
import uuid
from typing import Sequence

from lumecode.test_apps.langgraph_smoketest.smoke_flow import async_runScenario
from lumecode.test_apps.langgraph_smoketest.smoke_flow import buildSyncDag
from lumecode.test_apps.langgraph_smoketest.smoke_flow import printChecks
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
_DEFAULT_APP_ID = "smoke-test-langgraph"

_SMOKE_RPC_TIMEOUT_MS = 60_000
_START_JOB_READY_TIMEOUT_SECONDS = 500.0
_CANCEL_TIMEOUT_SECONDS = 500.0
_STREAM_SKIP_LINE = "  SKIP  stream (checked by //lumecode/test_apps/langgraph_smoketest:langgraph_standalone_driver_test)"
_ENABLE_DEBUG_REFUSAL = (
    "--enable-debug is no longer supported: the cluster API has no option to keep a failed "
    "job's resources (managed cluster API boundary design O9)."
)


@dataclass(frozen=True)
class LangGraphSubmission:
    """What the smoke run submits: the DAG bytes and the token bound to them."""

    owner: str
    serializedDag: bytes
    capabilityToken: str
    appId: str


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
        description="Launch the LangGraph smoke test against a cluster's cluster API.",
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
    parser.add_argument("--enable-debug", action="store_true", help=argparse.SUPPRESS)
    parser.add_argument("--entrypoint-image", required=True, help="Entrypoint operator image URL")
    parser.add_argument("--langgraph-image", required=True, help="LangGraph operator image URL")
    parser.add_argument("--sink-image", required=True, help="Stream sink operator image URL")
    addCapabilityTokenArguments(parser)
    return parser


def validateArgs(args: argparse.Namespace) -> str:
    """The cluster API URL, once every flag is usable.

    Raises:
        ValueError: (or `ClusterApiTargetError`) naming the unusable flag.
    """
    if args.enable_debug:
        raise ValueError(_ENABLE_DEBUG_REFUSAL)
    return resolveClusterApiUrl(args)


def buildSubmission(args: argparse.Namespace, dag: dag_pb2.Dag) -> LangGraphSubmission:
    """What the smoke run submits, token included, as `lumectl jobs submit` resolves it.

    The DAG is serialized once and those bytes are submitted, because the
    token is bound to their hash.
    """
    dagBytes = dag.SerializeToString()
    capabilityToken = resolveCapabilityToken(
        args,
        dag_bytes=dagBytes,
        cluster_id=uuid.UUID(args.cluster_id.strip()),
        authority_mode=args.service_identity_authority,
    )
    return LangGraphSubmission(
        owner=args.owner.strip(),
        serializedDag=dagBytes,
        capabilityToken=capabilityToken,
        appId=args.app_id.strip(),
    )


async def async_submitLangGraphJob(
    client: Client,
    submission: LangGraphSubmission,
    *,
    startTimeoutSeconds: float = _START_JOB_READY_TIMEOUT_SECONDS,
    report: Callable[[str], None] = print,
) -> Job:
    """Submit the smoke job and wait until it has started."""
    report("Submitting job")
    return await async_submitAndAwaitStarted(
        client,
        owner=submission.owner,
        serializedDag=submission.serializedDag,
        capabilityToken=submission.capabilityToken,
        appId=submission.appId,
        startTimeoutSeconds=startTimeoutSeconds,
        report=report,
    )


async def async_runSmokeTest(args: argparse.Namespace) -> int:
    clusterApiUrl = validateArgs(args)
    dag = buildSyncDag(
        entrypointImage=args.entrypoint_image.strip(),
        langgraphImage=args.langgraph_image.strip(),
        sinkImage=args.sink_image.strip(),
    )
    submission = buildSubmission(args, dag)

    async with async_openClusterApiClient(clusterApiUrl) as client:
        job = await async_submitLangGraphJob(client, submission)
        print(f"Job started (job_id={job.id()})")

        result = await async_runScenario(
            job.syncClient(),
            threadPrefix=f"smoke-{uuid.uuid4().hex[:12]}",
            timeoutMs=_SMOKE_RPC_TIMEOUT_MS,
        )
        printChecks(result.checks)
        print(_STREAM_SKIP_LINE)

        total = len(result.checks)
        failed = sum(1 for check in result.checks if check.failures)
        if failed:
            print(f"\nSMOKE TEST FAILED ({failed}/{total} assertions failed)")
            return 1

        print(f"\nSMOKE TEST PASSED ({total}/{total} assertions passed)")
        print("Cancelling smoke-test job")
        await async_cancelAndAwaitCancelled(
            client, job.id(), reason="smoke test cleanup", timeoutSeconds=_CANCEL_TIMEOUT_SECONDS
        )
        print(f"CancelJob issued for job_id={job.id()}")
        return 0


def main(argv: Sequence[str] | None = None) -> int:
    parser = buildParser()
    args = parser.parse_args(argv)
    try:
        return asyncio.run(async_runSmokeTest(args))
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
