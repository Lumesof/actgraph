from __future__ import annotations

import argparse
import asyncio
from dataclasses import asdict
import os

from lumecode.test_apps.opnet_reliability_test.experiment import ExperimentConfig
from lumecode.test_apps.opnet_reliability_test.experiment import ExperimentCoordinator
from lumecode.test_apps.opnet_reliability_test.experiment import resolveMinCopiesPerGraphFamily
from lumecode.test_apps.opnet_reliability_test.experiment import resolveRandomSeed
from lumecode.test_apps.opnet_reliability_test.experiment import resolveRunId
from lumecode.test_apps.opnet_reliability_test.experiment import validateGraphCopyFloor
from lumecode.test_apps.opnet_reliability_test.raft_controller import KubectlClient
from lumecode.test_apps.opnet_reliability_test.raft_controller import RaftController
from lumecode.test_apps.opnet_reliability_test.workloads import EvenOddAdapter
from lumecode.test_apps.opnet_reliability_test.workloads import ScatterGatherAdapter
from lumecode.test_apps.opnet_reliability_test.workloads import WorkloadRunner
from lumecode.test_apps.smoke_test.cluster_api_access import addClusterApiArguments
from lumecode.test_apps.smoke_test.cluster_api_access import resolveClusterApiUrl
from lumecode.actgraph.runtime.v1.flow_server.capability_token_source import (
    addCapabilityTokenArguments,
)




def buildParser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Run the OpNet Braft reliability experiment.")
    # The workloads reach the cluster only through its cluster API; kubectl is
    # what injects the substrate faults, as the cluster's operator would.
    addClusterApiArguments(parser)
    parser.add_argument("--kubectl-context", required=True)
    parser.add_argument("--namespace", required=True)
    # The provider decides two things here and nothing else: whether kubectl
    # needs a Google token, and the per-graph copy floor. `kubeconfig` answers
    # both the way `local` does -- no Google account, and a developer-sized
    # floor -- so it joins the choices rather than getting a branch.
    parser.add_argument(
        "--provider", choices=("local", "gke", "kubeconfig"), required=True
    )
    parser.add_argument("--kubectl-bin", default=os.environ.get("LUMEFLOW_KUBECTL_BIN", "kubectl"))
    parser.add_argument(
        "--cluster-id",
        required=True,
        help=(
            "The cluster's UUID, as `lumectl clusters list` shows it; a `fake` "
            "cluster's fixed capability token is found by it. There is no default."
        ),
    )
    parser.add_argument("--owner", default="opnet-reliability-test@example.com")
    parser.add_argument("--even-odd-jobs", type=int, default=1)
    parser.add_argument("--scatter-gather-jobs", type=int, default=1)
    parser.add_argument("--even-odd-request-interval-ms", type=int, default=250)
    parser.add_argument("--even-odd-request-timeout-ms", type=int, default=10_000)
    parser.add_argument("--even-odd-max-concurrency", type=int, default=16)
    parser.add_argument("--scatter-gather-request-interval-ms", type=int, default=1_000)
    parser.add_argument("--scatter-gather-request-timeout-ms", type=int, default=30_000)
    parser.add_argument("--scatter-gather-max-concurrency", type=int, default=4)
    parser.add_argument("--duration-seconds", type=float, default=1200.0)
    parser.add_argument("--warmup-seconds", type=float, default=120.0)
    parser.add_argument("--cooldown-seconds", type=float, default=60.0)
    parser.add_argument("--fault-interval-seconds", type=float, default=120.0)
    parser.add_argument("--raft-recovery-timeout-seconds", type=float, default=60.0)
    parser.add_argument("--raft-poll-interval-seconds", type=float, default=1.0)
    parser.add_argument("--raft-stable-samples", type=int, default=3)
    parser.add_argument("--max-final-replication-lag", type=int, default=100)
    parser.add_argument("--max-request-error-rate", type=float, default=0.05)
    parser.add_argument("--max-failure-window-seconds", type=float, default=30.0)
    parser.add_argument("--report-path", default="")
    parser.add_argument(
        "--random-seed",
        type=int,
        default=0,
        help=(
            "Seed recorded with the run and fault schedule. Zero picks a fresh "
            "seed; external application IDs remain unique even when it is reused."
        ),
    )
    parser.add_argument(
        "--min-copies-per-graph",
        type=int,
        default=0,
        help=(
            "Minimum concurrent copies required of every graph family. Defaults to "
            "4 for --provider=gke qualification runs and 1 otherwise."
        ),
    )
    parser.add_argument(
        "--require-replay-evidence",
        action="store_true",
        help=(
            "Fail the run if fault injection produced no deterministic output slot "
            "replay, so a clean run cannot be mistaken for proof that replay works."
        ),
    )
    parser.add_argument(
        "--require-gatherer-recovery-evidence",
        action="store_true",
        help=(
            "Fail unless telemetry contains a completed gatherer-reply replay or "
            "an obsolete late-reply discard. This is independent of general replay evidence."
        ),
    )
    parser.add_argument(
        "--gatherer-child-outcome-epoch-capacity",
        type=int,
        default=1024,
        help=(
            "Expected per-gatherer outcome epoch capacity, used only to report the "
            "estimated count-bounded retention horizon."
        ),
    )
    parser.add_argument("--sorter-image", required=True)
    parser.add_argument("--verifier-image", required=True)
    parser.add_argument("--entrypoint-image", required=True)
    parser.add_argument("--lcm-image", required=True)
    parser.add_argument("--gcd-image", required=True)
    parser.add_argument("--product-image", required=True)
    addCapabilityTokenArguments(parser)
    return parser


def validateArgs(args: argparse.Namespace) -> None:
    resolveClusterApiUrl(args)
    if args.even_odd_jobs < 0 or args.scatter_gather_jobs < 0:
        raise ValueError("job counts must not be negative")
    if args.even_odd_jobs + args.scatter_gather_jobs <= 0:
        raise ValueError("at least one reliability job is required")
    positiveNames = (
        "even_odd_request_interval_ms",
        "even_odd_request_timeout_ms",
        "even_odd_max_concurrency",
        "scatter_gather_request_interval_ms",
        "scatter_gather_request_timeout_ms",
        "scatter_gather_max_concurrency",
        "duration_seconds",
        "fault_interval_seconds",
        "raft_recovery_timeout_seconds",
        "raft_poll_interval_seconds",
        "raft_stable_samples",
        "gatherer_child_outcome_epoch_capacity",
    )
    for name in positiveNames:
        if getattr(args, name) <= 0:
            raise ValueError(f"--{name.replace('_', '-')} must be greater than zero")
    if args.warmup_seconds < 0 or args.cooldown_seconds < 0:
        raise ValueError("warmup and cooldown must not be negative")
    if args.warmup_seconds + args.cooldown_seconds >= args.duration_seconds:
        raise ValueError("warmup plus cooldown must be less than duration")
    if args.max_request_error_rate < 0 or args.max_request_error_rate > 1:
        raise ValueError("--max-request-error-rate must be in range [0, 1]")
    if args.max_failure_window_seconds < 0:
        raise ValueError("--max-failure-window-seconds must not be negative")
    if args.max_final_replication_lag < 0:
        raise ValueError("--max-final-replication-lag must not be negative")
    if args.random_seed < 0:
        raise ValueError("--random-seed must not be negative")
    if args.min_copies_per_graph < 0:
        raise ValueError("--min-copies-per-graph must not be negative")
    validateGraphCopyFloor(
        provider=args.provider,
        override=args.min_copies_per_graph,
        copiesByFamily=copiesPerGraph(args),
    )


def copiesPerGraph(args: argparse.Namespace) -> dict[str, int]:
    """Return the configured concurrent copy count for each graph family."""

    return {"even-odd": args.even_odd_jobs, "scatter-gather": args.scatter_gather_jobs}


def buildWorkloads(args: argparse.Namespace, *, randomSeed: int) -> list[WorkloadRunner]:
    # Keep external application identity unique even when the seeded workload
    # and fault schedule are intentionally replayed.
    runId = resolveRunId(randomSeed=randomSeed)
    workloads: list[WorkloadRunner] = []
    for index in range(args.even_odd_jobs):
        workloads.append(
            WorkloadRunner(
                adapter=EvenOddAdapter(
                    sorterImage=args.sorter_image,
                    verifierImage=args.verifier_image,
                ),
                clusterApiUrl=resolveClusterApiUrl(args),
                clusterId=args.cluster_id,
                owner=args.owner,
                appId=f"opnet-reliability-{runId}-even-odd-{index}",
                requestIntervalMs=args.even_odd_request_interval_ms,
                requestTimeoutMs=args.even_odd_request_timeout_ms,
                maxConcurrency=args.even_odd_max_concurrency,
                capabilityTokenFile=args.capability_token_file,
                serviceIdentityAuthority=args.service_identity_authority,
            )
        )
    for index in range(args.scatter_gather_jobs):
        workloads.append(
            WorkloadRunner(
                adapter=ScatterGatherAdapter(
                    entrypointImage=args.entrypoint_image,
                    lcmImage=args.lcm_image,
                    gcdImage=args.gcd_image,
                    productImage=args.product_image,
                ),
                clusterApiUrl=resolveClusterApiUrl(args),
                clusterId=args.cluster_id,
                owner=args.owner,
                appId=f"opnet-reliability-{runId}-scatter-gather-{index}",
                requestIntervalMs=args.scatter_gather_request_interval_ms,
                requestTimeoutMs=args.scatter_gather_request_timeout_ms,
                maxConcurrency=args.scatter_gather_max_concurrency,
                capabilityTokenFile=args.capability_token_file,
                serviceIdentityAuthority=args.service_identity_authority,
            )
        )
    return workloads


async def async_main(args: argparse.Namespace) -> int:
    validateArgs(args)
    randomSeed = resolveRandomSeed(requestedSeed=args.random_seed)
    print(f"RELIABILITY RUN random_seed={randomSeed}")
    config = ExperimentConfig(
        durationSeconds=args.duration_seconds,
        warmupSeconds=args.warmup_seconds,
        cooldownSeconds=args.cooldown_seconds,
        faultIntervalSeconds=args.fault_interval_seconds,
        raftRecoveryTimeoutSeconds=args.raft_recovery_timeout_seconds,
        raftPollIntervalSeconds=args.raft_poll_interval_seconds,
        raftStableSamples=args.raft_stable_samples,
        maxFinalReplicationLag=args.max_final_replication_lag,
        maxRequestErrorRate=args.max_request_error_rate,
        maxFailureWindowSeconds=args.max_failure_window_seconds,
        reportPath=args.report_path,
        randomSeed=randomSeed,
        minCopiesPerGraphFamily=resolveMinCopiesPerGraphFamily(
            provider=args.provider, override=args.min_copies_per_graph
        ),
        requireReplayEvidence=args.require_replay_evidence,
        requireGathererRecoveryEvidence=args.require_gatherer_recovery_evidence,
        gathererChildOutcomeEpochCapacity=(
            args.gatherer_child_outcome_epoch_capacity
        ),
    )
    controller = RaftController(
        KubectlClient(
            context=args.kubectl_context,
            namespace=args.namespace,
            kubectlBin=args.kubectl_bin,
            gkeAuth=args.provider == "gke",
        )
    )
    effective = vars(args).copy()
    effective["experiment"] = asdict(config)
    coordinator = ExperimentCoordinator(
        config=config,
        raftController=controller,
        workloads=buildWorkloads(args, randomSeed=randomSeed),
        effectiveConfiguration=effective,
        copiesPerGraph=copiesPerGraph(args),
    )
    return await coordinator.async_run()


def main(argv: list[str] | None = None) -> int:
    args = buildParser().parse_args(argv)
    try:
        return asyncio.run(async_main(args))
    except KeyboardInterrupt:
        return 130
    except Exception as exc:
        print(f"ERROR: {type(exc).__name__}: {exc}")
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
