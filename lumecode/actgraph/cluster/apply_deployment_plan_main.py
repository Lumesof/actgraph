from __future__ import annotations

import argparse

from lumecode.actgraph.cluster.apply_deployment_plan import (
    applyDeploymentPlan,
)
from lumecode.actgraph.cluster.models import ApplyDeploymentPlanRequest


def buildParser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Apply a materialized Lumeflow deployment plan.")
    parser.add_argument(
        "--manifest-root-dir",
        required=True,
        help="Root directory produced by materialize_cluster_manifests_bin.",
    )
    parser.add_argument(
        "--plan-path",
        default="",
        help="Path to deployment_plan.json. Defaults to <manifest-root-dir>/deployment_plan.json.",
    )
    parser.add_argument("--kubectl-bin", default="kubectl", help="kubectl executable to invoke.")
    parser.add_argument("--context", default="", help="Kubectl context name.")
    parser.add_argument("--namespace", default="", help="Kubernetes namespace for namespaced waits/applies.")
    parser.add_argument(
        "--max-parallelism",
        type=int,
        default=4,
        help="Maximum number of deployment steps to execute concurrently.",
    )
    return parser


def requestFromArgs(*, args: argparse.Namespace) -> ApplyDeploymentPlanRequest:
    return ApplyDeploymentPlanRequest(
        manifest_root_dir=str(args.manifest_root_dir),
        plan_path=str(args.plan_path),
        kubectl_bin=str(args.kubectl_bin),
        context=str(args.context),
        namespace=str(args.namespace),
        max_parallelism=int(args.max_parallelism),
    )


def main(argv: list[str] | None = None) -> int:
    parser = buildParser()
    args = parser.parse_args(argv)
    request = requestFromArgs(args=args)
    applyDeploymentPlan(request=request)
    return 0


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
