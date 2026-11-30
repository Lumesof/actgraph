"""Demo CLI for the Lumeflow even-odd job, through a cluster's cluster API.

Subcommands:
  submitJob    -- Build the even-odd DAG, submit and start it, wait for
                  STARTED, print the job ID.
  submitRequest <N> -- Send NumberMessage(number=N) to the running job with
                       --app-id, print the VerdictMessage reply.
  smokeTest    -- Submit the job, wait for STARTED, run even/odd assertions,
                  cancel; exit 0 on pass or 1 on failure.

Every subcommand reaches the cluster only through `--cluster-api-url`, with the
ActGraph SDK. For a local cluster that is a port-forward to its gateway:

    kubectl -n <namespace> port-forward svc/cluster-api 8080:80
    ... --cluster-api-url=http://127.0.0.1:8080
"""

from __future__ import annotations

import argparse
import asyncio
import sys

from lumecode.test_apps.smoke_test.cluster_api_access import (
    addClusterApiArguments,
    async_openClusterApiClient,
    resolveClusterApiUrl,
)
from lumecode.test_apps.smoke_test.even_odd.smoke_flow import (
    NUMBER_TYPE_URL,
    SmokeLaunchRequest,
    asyncRunSmokeTest,
    async_submitSmokeJob,
    buildEvenOddDag,
    buildSmokeSubmission,
)
from lumecode.actgraph.runtime.v1.flow_server.capability_token_source import (
    CapabilityTokenError,
    addCapabilityTokenArguments,
)
from lumecode.actgraph.runtime.v1.operator.tests import even_odd_operator_pb2
from lumesof.actgraph import ClusterApiError

_DEFAULT_APP_ID = "local-demo-even-odd"
_DEFAULT_OWNER = "demo@example.com"


def _launchRequest(args: argparse.Namespace) -> SmokeLaunchRequest:
    return SmokeLaunchRequest(
        clusterApiUrl=resolveClusterApiUrl(args),
        clusterId=args.cluster_id,
        owner=args.owner,
        appId=args.app_id,
        sorterImage=args.sorter_image,
        verifierImage=args.verifier_image,
        capabilityTokenFile=args.capability_token_file,
        serviceIdentityAuthority=args.service_identity_authority,
    )


async def async_submitJob(args: argparse.Namespace) -> str:
    request = _launchRequest(args)
    dag = buildEvenOddDag(sorterImage=request.sorterImage, verifierImage=request.verifierImage)
    submission = buildSmokeSubmission(request=request, dag=dag)
    async with async_openClusterApiClient(request.clusterApiUrl) as client:
        job = await async_submitSmokeJob(client, submission)
    print(f"Submitted job {job.id()}, started.")
    return job.id()


async def async_submitRequest(args: argparse.Namespace) -> str:
    """Send one number to the running job whose app ID is `--app-id`; its verdict."""
    clusterApiUrl = resolveClusterApiUrl(args)
    number = int(args.number)
    async with async_openClusterApiClient(clusterApiUrl) as client:
        jobs = [j for j in await client.async_listJobs() if j.appId == args.app_id]
        if not jobs:
            raise LookupError(f"No running job has app ID {args.app_id!r}; run submitJob first.")
        job = await client.async_getJob(jobId=jobs[0].jobId)
        reply = await job.syncClient().async_call(
            payload=even_odd_operator_pb2.NumberMessage(number=number).SerializeToString(),
            payloadTypeUrl=NUMBER_TYPE_URL,
        )
    verdict = even_odd_operator_pb2.VerdictMessage.FromString(reply)
    print(f"number={number} verdict={verdict.verdict}")
    return verdict.verdict


def buildParser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Lumeflow demo CLI")
    subparsers = parser.add_subparsers(dest="subcommand", required=True)

    def _addJobArguments(subparser: argparse.ArgumentParser) -> None:
        addClusterApiArguments(subparser)
        subparser.add_argument(
            "--cluster-id",
            required=True,
            help=(
                "The cluster's UUID, as `lumectl clusters list` shows it; a `fake` "
                "cluster's fixed capability token is found by it. There is no default."
            ),
        )
        subparser.add_argument("--owner", default=_DEFAULT_OWNER)
        subparser.add_argument("--app-id", default=_DEFAULT_APP_ID)
        subparser.add_argument("--sorter-image", required=True)
        subparser.add_argument("--verifier-image", required=True)
        addCapabilityTokenArguments(subparser)

    _addJobArguments(subparsers.add_parser("submitJob", help="Submit the even-odd job"))

    request = subparsers.add_parser("submitRequest", help="Send a number to the running job")
    request.add_argument("number", help="Integer to classify as even or odd")
    addClusterApiArguments(request)
    request.add_argument("--app-id", default=_DEFAULT_APP_ID)

    _addJobArguments(
        subparsers.add_parser(
            "smokeTest",
            help="Submit the job, wait for STARTED, assert even/odd verdicts, cancel",
        )
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    args = buildParser().parse_args(argv)
    try:
        if args.subcommand == "submitJob":
            asyncio.run(async_submitJob(args))
            return 0
        if args.subcommand == "submitRequest":
            asyncio.run(async_submitRequest(args))
            return 0
        return asyncio.run(asyncRunSmokeTest(_launchRequest(args)))
    except (
        ValueError,
        LookupError,
        ClusterApiError,
        TimeoutError,
        RuntimeError,
        CapabilityTokenError,
    ) as exc:
        # A refusal, an unreachable or unanswering cluster API, a job that
        # failed before it started, or no capability token: one line, no
        # traceback.
        print(f"ERROR: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
