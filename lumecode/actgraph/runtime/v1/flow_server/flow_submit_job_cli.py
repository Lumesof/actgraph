from grpclib import GRPCError
from grpclib.const import Status
import argparse
import asyncio
import time
import uuid

from lumecode.base.python.net.grpc_tls import buildChannelForTarget
from lumecode.actgraph.runtime.v1.operator.tests import even_odd_operator_pb2
from lumecode.actgraph.runtime.v1.flow_server import dag_pb2, flow_server_grpc, flow_server_pb2
from lumecode.actgraph.runtime.v1.flow_server.capability_token_source import (
    addCapabilityTokenArguments,
    resolveCapabilityToken,
)
from lumecode.actgraph.runtime.v1.graph.flow_graph import FlowGraph
from lumecode.actgraph.runtime.v1.opnet import opnet_types_pb2


def _normalizeTarget(target: str) -> str:
    if (
        target.startswith("tcp://")
        or target.startswith("tls://")
        or target.startswith("unix:///")
    ):
        return target
    return f"tcp://{target}"


def _buildChannel(target: str, *, caCertPath: str = ""):
    return buildChannelForTarget(
        _normalizeTarget(target),
        caCertPath=caCertPath,
    )


def _buildBridgeDag(
    *,
    sorterImageUrl: str,
    verifierImageUrl: str,
) -> dag_pb2.Dag:
    flow = FlowGraph(name="even-odd-lifecycle-dag")

    sorterOp = flow.createOperator(name="even-odd-sync-sorter", info={"url": sorterImageUrl})
    verifierOp = flow.createOperator(name="even-odd-sync-verifier", info={"url": verifierImageUrl})

    numberPayload = flow.protoPayload(even_odd_operator_pb2.NumberMessage.DESCRIPTOR.full_name)
    verdictPayload = flow.protoPayload(even_odd_operator_pb2.VerdictMessage.DESCRIPTOR.full_name)

    flow.getLink(name="link-input").setLinkType(linkType="SYNC_INJECTOR").addConsumer(
        sorterOp, port="input", payload_type=numberPayload
    )
    flow.getLink(name="link-even").addProducer(
        sorterOp, port="even_out", payload_type=numberPayload
    ).addConsumer(verifierOp, port="even_in", payload_type=numberPayload)
    flow.getLink(name="link-odd").addProducer(
        sorterOp, port="odd_out", payload_type=numberPayload
    ).addConsumer(verifierOp, port="odd_in", payload_type=numberPayload)
    flow.getLink(name="link-output").setLinkType(linkType="SYNC_RETRIEVER").addProducer(
        verifierOp, port="output", payload_type=verdictPayload
    )

    return flow.createDag()


async def async_waitForJobStarted(
    *,
    stub: flow_server_grpc.FlowServerStub,
    job_id: str,
    timeout_seconds: float,
) -> None:
    deadline = time.monotonic() + max(timeout_seconds, 1.0)
    while time.monotonic() < deadline:
        status_response = await stub.GetJobStatus(
            flow_server_pb2.GetJobStatusRequest(job_id=job_id)
        )
        if status_response.status == flow_server_pb2.JOB_STATUS_STARTED:
            return
        if status_response.status in (
            flow_server_pb2.JOB_STATUS_FAILED,
            flow_server_pb2.JOB_STATUS_CANCELLED,
        ):
            raise RuntimeError(
                f"job entered terminal status before STARTED: "
                f"job_id={job_id} status={status_response.status} "
                f"message={status_response.message}"
            )
        await asyncio.sleep(0.2)

    raise RuntimeError(
        f"timed out waiting for job STARTED: job_id={job_id} "
        f"timeout_seconds={timeout_seconds}"
    )


async def async_startJobWhenReady(
    *,
    stub: flow_server_grpc.FlowServerStub,
    job_id: str,
    timeout_seconds: float,
) -> None:
    """Call `StartJob` until it takes, or until the deadline.

    Two refusals are retried here, and the submitter is the only thing that
    retries either of them. The `CreateLoop` picks up `SUBMITTED` and
    `CANCEL_PENDING` jobs; a job that reached `CREATED` and then had its
    `StartJob` refused is not in either set, so nothing on the server side
    will call `StartJob` again.

    `FAILED_PRECONDITION` with "not startable" is the job not yet being
    `CREATED`. `UNAVAILABLE` is the Flow Server aborting a start it made no
    progress on -- the Security Controller was unreachable at the pre-fan-out
    probe, or went away during the launch fan-out -- which leaves the job
    `CREATED`, still admitted, with its starter claim given back, so the very
    next call can take it. Failing the submission over a Security Controller
    restart, when the job is untouched and startable, is the outcome this
    branch exists to avoid.

    The bound is the caller's `timeout_seconds` (`--ready-timeout-s`, 60s by
    default) with a 0.25s pause between attempts; past it the last refusal is
    raised as a `RuntimeError`.
    """
    deadline = time.monotonic() + max(timeout_seconds, 1.0)
    last_error: GRPCError | None = None
    while time.monotonic() < deadline:
        try:
            await stub.StartJob(flow_server_pb2.StartJobRequest(job_id=job_id))
            return
        except GRPCError as exc:
            last_error = exc
            is_retryable_precondition = (
                exc.status == Status.FAILED_PRECONDITION
                and "not startable" in (exc.message or "").lower()
            )
            is_retryable_unavailable = exc.status == Status.UNAVAILABLE
            if not (is_retryable_precondition or is_retryable_unavailable):
                raise
        await asyncio.sleep(0.25)

    if last_error is not None:
        raise RuntimeError(
            f"timed out waiting to StartJob: job_id={job_id} "
            f"status={last_error.status} message={last_error.message}"
        ) from last_error
    raise RuntimeError(f"timed out waiting to StartJob: job_id={job_id}")


async def async_submitJob(args: argparse.Namespace) -> None:
    channel = _buildChannel(
        args.flow_target,
        caCertPath=getattr(args, "tls_ca_cert_path", ""),
    )
    try:
        stub = flow_server_grpc.FlowServerStub(channel)
        dag = _buildBridgeDag(
            sorterImageUrl=args.sorter_image_url,
            verifierImageUrl=args.verifier_image_url,
        )
        # Serialized once, and these exact bytes are both hashed and sent. A
        # second `SerializeToString()` here would be a second encoding of the
        # same graph: `Operator.init_args` is a protobuf map and map fields
        # serialize in a per-process random order, so the two would disagree
        # and the server would refuse a token minted for the graph it received.
        dag_bytes = dag.SerializeToString()
        overrides = _parseOperatorInitArgOverrides(
            getattr(args, "operator_init_arg", []),
        )
        capability_token = resolveCapabilityToken(
            args,
            dag_bytes=dag_bytes,
            cluster_id=uuid.UUID(args.cluster_id),
            # A pre-minted token authorizes the whole submission, so it has to
            # have been minted over exactly what this request carries --
            # including the overrides, which replace what the operators run
            # with.
            operator_init_args_overrides={
                name: dict(override.values) for name, override in overrides.items()
            },
            # This CLI has no cluster profile, so the mode is whatever
            # `--service-identity-authority` says. Against a `fake` cluster it
            # sends that cluster's fixed token, read from the same config
            # directory `lumectl` writes it to.
            authority_mode=getattr(args, "service_identity_authority", ""),
        )
        submit_response = await stub.SubmitJob(
            flow_server_pb2.SubmitJobRequest(
                owner=args.owner,
                cluster_id=args.cluster_id,
                app_id=args.app_id,
                capability_token=capability_token,
                serialized_dag=dag_bytes,
                operator_init_args_overrides=overrides,
            )
        )
        job_id = submit_response.job_id
        if args.start_job:
            await async_startJobWhenReady(
                stub=stub,
                job_id=job_id,
                timeout_seconds=args.ready_timeout_s,
            )
        if args.wait_started:
            await async_waitForJobStarted(
                stub=stub,
                job_id=job_id,
                timeout_seconds=args.ready_timeout_s,
            )
        print(job_id)
    except GRPCError as exc:
        raise RuntimeError(
            f"flow submit/start RPC failed: status={exc.status} message={exc.message}"
        ) from exc
    finally:
        channel.close()


def _parseOperatorInitArgOverrides(
    rawOverrides: list[str],
) -> dict[str, "flow_server_pb2.OperatorInitArgs"]:
    """Parse repeated --operator-init-arg OPERATOR=KEY=VALUE flags.

    Splits on the first two '=' only, so values may contain '='.

    Raises:
        RuntimeError: If an entry is not OPERATOR=KEY=VALUE.
    """
    valuesByOperator: dict[str, dict[str, str]] = {}
    for rawOverride in rawOverrides or []:
        operatorName, separator, remainder = rawOverride.partition("=")
        key, keySeparator, value = remainder.partition("=")
        if not separator or not keySeparator or not operatorName or not key:
            raise RuntimeError(
                f"--operator-init-arg must be OPERATOR=KEY=VALUE, got: {rawOverride!r}"
            )
        valuesByOperator.setdefault(operatorName, {})[key] = value
    return {
        operatorName: flow_server_pb2.OperatorInitArgs(values=values)
        for operatorName, values in valuesByOperator.items()
    }


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Submit a bridge-enabled sync DAG to FlowServer.")
    parser.add_argument("--flow-target", required=True)
    parser.add_argument("--app-id", required=True)
    parser.add_argument("--owner", default="operator-sidecar-test")
    parser.add_argument("--sorter-image-url", required=True)
    parser.add_argument("--verifier-image-url", required=True)
    parser.add_argument("--start-job", action="store_true")
    parser.add_argument("--wait-started", action="store_true")
    parser.add_argument("--ready-timeout-s", type=float, default=60.0)
    parser.add_argument(
        "--tls-ca-cert-path",
        default="",
        help="CA bundle path for tls:// flow targets.",
    )
    parser.add_argument(
        "--cluster-id",
        required=True,
        help=(
            "UUID of the cluster the job runs on: the one `lumectl clusters create` "
            "generated, as `lumectl clusters list` shows it. A fake-mode submit "
            "reads the cluster's fixed capability token by it."
        ),
    )
    parser.add_argument(
        "--operator-init-arg",
        action="append",
        default=[],
        metavar="OPERATOR=KEY=VALUE",
        help=(
            "Override one operator init arg for this job without re-materializing "
            "the DAG. Repeatable. Overrides merge per key, so keys not named here "
            "keep their authored values."
        ),
    )
    addCapabilityTokenArguments(parser)
    args = parser.parse_args(argv)
    if args.wait_started and not args.start_job:
        raise RuntimeError("--wait-started requires --start-job")
    asyncio.run(async_submitJob(args))


if __name__ == "__main__":
    main()
