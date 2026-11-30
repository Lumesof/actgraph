"""Launch the even-odd smoke test against a cluster's cluster API.

The cluster is named by `--cluster-api-url` alone. For a local or self-hosted
cluster that is a port-forward to its gateway:

    kubectl -n <namespace> port-forward svc/cluster-api 8080:80
    ... --cluster-api-url=http://127.0.0.1:8080
"""

from __future__ import annotations

import argparse
import asyncio
import sys

from lumecode.test_apps.smoke_test.cluster_api_access import (
    addClusterApiArguments,
    resolveClusterApiUrl,
)
from lumecode.test_apps.smoke_test.even_odd.smoke_flow import SmokeLaunchRequest
from lumecode.test_apps.smoke_test.even_odd.smoke_flow import asyncRunSmokeTest
from lumecode.actgraph.runtime.v1.flow_server.capability_token_source import (
    addCapabilityTokenArguments,
)

_DEFAULT_OWNER = "smoke-test@example.com"
_DEFAULT_APP_ID = "smoke-test-even-odd"


def buildParser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Launch the even-odd Lumeflow smoke test against a cluster's cluster API.",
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
    parser.add_argument("--app-id", default=_DEFAULT_APP_ID, help="Sync app id of the smoke job")
    parser.add_argument(
        "--enable-debug",
        action="store_true",
        help="Preserve failed StartJob resources and emit sidecar logs to /tmp for debugging.",
    )
    parser.add_argument("--sorter-image", required=True, help="Sorter operator image URL")
    parser.add_argument("--verifier-image", required=True, help="Verifier operator image URL")
    addCapabilityTokenArguments(parser)
    return parser


def buildLaunchRequest(args: argparse.Namespace) -> SmokeLaunchRequest:
    """The smoke run the command line asks for.

    Raises:
        ClusterApiTargetError: when the command line names no usable cluster
            API, or passes a retired direct-target flag.
        ValueError: for any other unusable flag.
    """
    if not args.sorter_image.strip():
        raise ValueError("--sorter-image must not be blank")
    if not args.verifier_image.strip():
        raise ValueError("--verifier-image must not be blank")
    return SmokeLaunchRequest(
        clusterApiUrl=resolveClusterApiUrl(args),
        clusterId=args.cluster_id.strip(),
        owner=args.owner.strip(),
        appId=args.app_id.strip(),
        sorterImage=args.sorter_image.strip(),
        verifierImage=args.verifier_image.strip(),
        capabilityTokenFile=args.capability_token_file.strip(),
        serviceIdentityAuthority=args.service_identity_authority.strip(),
        enableDebug=args.enable_debug,
    )


def main(argv: list[str] | None = None) -> int:
    args = buildParser().parse_args(argv)
    try:
        request = buildLaunchRequest(args)
    except ValueError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 2
    try:
        return asyncio.run(asyncRunSmokeTest(request))
    except KeyboardInterrupt:
        return 130


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
