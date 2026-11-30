from __future__ import annotations

import argparse
import asyncio
import logging
import os
import uuid

from grpclib.server import Server
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from lumecode.base.python.sqldb.crdb_async_utils import createAsyncEngine

from lumecode.base.python.grpc_health.health_service import (
    ReadinessMonitor,
    ReadinessMonitorConfig,
    StandardGrpcHealthService,
    async_checkSqlAlchemyEngineReady,
)
from lumecode.base.python.logging import lumesof_logging
from lumecode.base.python.net.grpc_tls import buildServerSslContext
from lumecode.base.python.net.target_parser import NetTarget
from lumecode.actgraph.runtime.v1.opnet.braft_opnet.proto import (
    opnet_substrate_grpc,
    opnet_substrate_pb2,
)
from lumecode.actgraph.runtime.v1.opnet.opnet_controller_substrate import OpNetControllerCollection
from lumecode.actgraph.runtime.v1.opnet.opnet_substrate_config import SubstrateConfig, _channelFromTarget
from lumecode.actgraph.runtime.v1.opnet.opnet_server_substrate import (
    OpNetControllerService,
    OpNetHibernationService,
    OpNetManagerService,
)

DEFAULT_BIND_ADDRESS = "127.0.0.1:50052"
DEFAULT_USECASE = "OPERATORS"
# The substrate's redelivery lease; a cluster renders its own from the runtime
# ConfigMap (`OPNET_DELIVERY_LEASE_MS`).
DEFAULT_PENDING_ACK_MAX_DURATION_MILLIS = 10000
# The substrate replicas' raft election timeout
# (`--braft_opnet_substrate_raft_election_timeout_ms`, default 1000).
DEFAULT_RAFT_ELECTION_TIMEOUT_MILLIS = 1000
# A lease under this many election timeouts expires deliveries whose holders
# could not renew through an ordinary election.
_LEASE_ELECTION_TIMEOUT_MULTIPLE = 3
DEFAULT_SUBSTRATE_GROUP_ID = "opnet-substrate"
# The dedicated listener of `OpNetHibernationService`, which the cluster's
# NetworkPolicy admits from Flow Server's pods alone (substrate design §5.3).
DEFAULT_HIBERNATION_PORT = 50054
# The dedicated listener of `OpNetManagerService`, which the cluster's
# NetworkPolicy admits from the control plane (Flow Server and the gateway)
# alone: its RPCs return node bind tokens and the controller node's connection
# IDs, so no operator Pod may reach it (substrate design §16).
DEFAULT_MANAGER_PORT = 50053
DEFAULT_READINESS_POLL_INTERVAL_SECONDS = 1.0
DEFAULT_READINESS_PROBE_TIMEOUT_SECONDS = 5.0
DEFAULT_READINESS_FAILURES_BEFORE_NOT_SERVING = 3
DEFAULT_READINESS_SUCCESSES_BEFORE_SERVING = 2


def _normalizeTarget(target: str) -> str:
    if (
        target.startswith("tcp://")
        or target.startswith("tls://")
        or target.startswith("unix:///")
    ):
        return target
    return f"tcp://{target}"


def _requireDbUrl(db_url: str | None) -> str:
    if db_url:
        return db_url
    env_value = os.getenv("DATABASE_URL")
    if env_value:
        return env_value
    raise SystemExit("DATABASE_URL must be set or --db-url provided.")


def _parseClusterId(value: str) -> uuid.UUID:
    if not value:
        raise SystemExit("cluster-id must be provided.")
    try:
        return uuid.UUID(value)
    except ValueError as exc:
        raise SystemExit("cluster-id must be a valid UUID.") from exc


def _parseBindTarget(bind: str) -> NetTarget:
    normalized = _normalizeTarget(bind)
    try:
        return NetTarget.parseTarget(normalized)
    except ValueError as exc:
        raise SystemExit(str(exc)) from exc


def _parseSubstrateManagerTarget(value: str) -> str:
    cleanedValue = value.strip()
    if not cleanedValue:
        raise SystemExit("--opnet-substrate-manager-target must be provided.")
    try:
        NetTarget.parseTarget(cleanedValue)
    except ValueError as exc:
        raise SystemExit(
            "--opnet-substrate-manager-target must be a valid parseTarget string."
        ) from exc
    return cleanedValue


def _parsePendingAckMaxDurationMillis(value: int, *, raftElectionTimeoutMillis: int) -> int:
    """The redelivery lease, refused at startup when no election fits in it.

    A lease under 3 x the substrate's raft election timeout would expire,
    during an ordinary election, deliveries whose holders are still renewing.
    """

    if value <= 0:
        raise SystemExit("--pending-ack-max-duration-millis must be > 0.")
    if raftElectionTimeoutMillis <= 0:
        raise SystemExit("--opnet-substrate-raft-election-timeout-millis must be > 0.")
    floor = _LEASE_ELECTION_TIMEOUT_MULTIPLE * raftElectionTimeoutMillis
    if value < floor:
        raise SystemExit(
            f"--pending-ack-max-duration-millis={value} must be at least "
            f"{_LEASE_ELECTION_TIMEOUT_MULTIPLE} x --opnet-substrate-raft-election-timeout-millis "
            f"({raftElectionTimeoutMillis}), {floor}."
        )
    return value


def _parseReadinessPollIntervalSeconds(value: float) -> float:
    if value <= 0:
        raise SystemExit("--readiness-poll-interval-seconds must be > 0.")
    return value


def _parseReadinessProbeTimeoutSeconds(value: float) -> float:
    if value <= 0:
        raise SystemExit("--readiness-probe-timeout-seconds must be > 0.")
    return value


def _parseReadinessFailuresBeforeNotServing(value: int) -> int:
    if value <= 0:
        raise SystemExit("--readiness-failures-before-not-serving must be > 0.")
    return value


def _parseReadinessSuccessesBeforeServing(value: int) -> int:
    if value <= 0:
        raise SystemExit("--readiness-successes-before-serving must be > 0.")
    return value


def _parseSubstrateNodeTarget(value: str) -> str:
    cleanedValue = value.strip()
    if not cleanedValue:
        raise SystemExit("--opnet-substrate-node-target must be provided.")
    try:
        NetTarget.parseTarget(cleanedValue)
    except ValueError as exc:
        raise SystemExit(
            "--opnet-substrate-node-target must be a valid parseTarget string."
        ) from exc
    return cleanedValue


def _parseSubstrateReplicaNodeTargets(value: str) -> tuple[str, ...]:
    """Each voting replica's own node target, comma-separated, in replica order.

    Empty is accepted: the Manager starts, and only the hibernation RPCs refuse
    (substrate design section 5.3).
    """
    cleanedValue = value.strip()
    if not cleanedValue:
        return ()
    targets: list[str] = []
    for rawTarget in cleanedValue.split(","):
        target = rawTarget.strip()
        try:
            NetTarget.parseTarget(target)
        except ValueError as exc:
            raise SystemExit(
                "--opnet-substrate-replica-node-targets must be a comma-separated list "
                f"of parseTarget strings; got {target!r}."
            ) from exc
        if target in targets:
            raise SystemExit(
                f"--opnet-substrate-replica-node-targets lists {target} twice."
            )
        targets.append(target)
    return tuple(targets)


def _parseSubstrateReplicaCount(value: int) -> int:
    if value < 0:
        raise SystemExit("--opnet-substrate-replica-count must be >= 0.")
    return value


def _buildHibernationBindTarget(bindTarget: NetTarget, port: int) -> NetTarget:
    """The hibernation listener: the main listener's host and scheme on its
    own port, so NetworkPolicy can admit Flow Server alone to it. A Unix
    socket has no port to restrict, so a Unix `--bind` is refused."""
    if bindTarget.getPath() is not None:
        raise SystemExit(
            "--bind must be a tcp:// or tls:// target: the hibernation listener "
            "serves --opnet-hibernation-port on its host."
        )
    if port <= 0 or port > 65535:
        raise SystemExit("--opnet-hibernation-port must be in 1..65535.")
    if port == bindTarget.getPort():
        raise SystemExit("--opnet-hibernation-port must differ from the --bind port.")
    return NetTarget(bindTarget.getHost(), port, None, isTls=bindTarget.isTls())


def _buildManagerBindTarget(bindTarget: NetTarget, port: int, *, hibernationPort: int) -> NetTarget:
    """The OpNet Manager listener: the main listener's host and scheme on its
    own port, so NetworkPolicy can admit the control plane alone to it while
    operator Pods reach the controller on the main port. A Unix socket has no
    port to restrict, so a Unix `--bind` is refused."""
    if bindTarget.getPath() is not None:
        raise SystemExit(
            "--bind must be a tcp:// or tls:// target: the manager listener "
            "serves --opnet-manager-port on its host."
        )
    if port <= 0 or port > 65535:
        raise SystemExit("--opnet-manager-port must be in 1..65535.")
    if port == bindTarget.getPort():
        raise SystemExit("--opnet-manager-port must differ from the --bind port.")
    if port == hibernationPort:
        raise SystemExit("--opnet-manager-port must differ from --opnet-hibernation-port.")
    return NetTarget(bindTarget.getHost(), port, None, isTls=bindTarget.isTls())


def _buildSubstrateConfig(args: argparse.Namespace) -> SubstrateConfig:
    """The substrate configuration the parsed flags describe."""
    substrateManagerTarget = _parseSubstrateManagerTarget(
        getattr(args, "opnet_substrate_manager_target", "")
    )
    substrateNodeTarget = _parseSubstrateNodeTarget(
        getattr(args, "opnet_substrate_node_target", "")
    )
    return SubstrateConfig(
        groupId=_parseSubstrateGroupId(
            getattr(args, "opnet_substrate_raft_group_id", DEFAULT_SUBSTRATE_GROUP_ID)
        ),
        managerTarget=substrateManagerTarget,
        nodeTarget=substrateNodeTarget,
        pendingAckMaxDurationMillis=_parsePendingAckMaxDurationMillis(
            int(getattr(args, "pending_ack_max_duration_millis", 0)),
            raftElectionTimeoutMillis=int(
                getattr(args, "opnet_substrate_raft_election_timeout_millis", DEFAULT_RAFT_ELECTION_TIMEOUT_MILLIS)
            ),
        ),
        managerTargets=(substrateManagerTarget,),
        nodeTargets=(substrateNodeTarget,),
        caCertPath=str(getattr(args, "tls_ca_cert_path", "")).strip(),
        replicaNodeTargets=_parseSubstrateReplicaNodeTargets(
            str(getattr(args, "opnet_substrate_replica_node_targets", ""))
        ),
        replicaCount=_parseSubstrateReplicaCount(
            int(getattr(args, "opnet_substrate_replica_count", 0))
        ),
    )


def _parseSubstrateGroupId(value: str) -> str:
    cleanedValue = value.strip()
    if not cleanedValue:
        raise SystemExit("--opnet-substrate-raft-group-id must be provided.")
    return cleanedValue


async def _async_checkSubstrateLeaderReady(
    *,
    substrateManagerTarget: str,
    caCertPath: str = "",
) -> None:
    channel = _channelFromTarget(substrateManagerTarget, caCertPath=caCertPath)
    try:
        substrateManagerClient = opnet_substrate_grpc.OpNetSubstrateManagerServiceStub(channel)
        request = opnet_substrate_pb2.OpNetSubstrateGetQueueStatsRequest(
            read_consistency=opnet_substrate_pb2.OPNET_SUBSTRATE_READ_CONSISTENCY_LINEARIZABLE
        )
        request.queue_key.job_id = "00000000-0000-0000-0000-000000000000"
        request.queue_key.queue_id = "00000000-0000-0000-0000-000000000000"
        request.reachable_address = substrateManagerTarget
        response = await substrateManagerClient.GetQueueStats(request)
    finally:
        channel.close()

    outcomeCase = response.WhichOneof("outcome")
    if outcomeCase == "redirect":
        if (response.redirect.target or "").strip():
            return
        raise RuntimeError("substrate readiness probe redirect is missing target.")
    if outcomeCase != "result":
        raise RuntimeError(
            f"substrate readiness probe returned unexpected outcome: {outcomeCase or 'unset'}"
        )

    result = response.result
    if result.code in (
        opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_OK,
        opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_NOT_FOUND,
    ):
        return
    if result.code in (
        opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_UNAVAILABLE,
        opnet_substrate_pb2.OPNET_SUBSTRATE_RESULT_CODE_FAILED_PRECONDITION,
    ):
        message = result.message or "leader not elected yet"
        raise RuntimeError(f"substrate leader not ready: {message}")
    raise RuntimeError(
        "substrate readiness probe failed: "
        f"code={int(result.code)} message={result.message or 'unknown error'}"
    )


async def async_runServer(args: argparse.Namespace) -> None:
    tlsCaCertPath = str(getattr(args, "tls_ca_cert_path", "")).strip()
    db_url = _requireDbUrl(args.db_url)
    cluster_id = _parseClusterId(args.cluster_id)
    usecase = args.usecase or DEFAULT_USECASE
    bindTarget = _parseBindTarget(args.bind)
    hibernationPort = int(getattr(args, "opnet_hibernation_port", DEFAULT_HIBERNATION_PORT))
    hibernationBindTarget = _buildHibernationBindTarget(bindTarget, hibernationPort)
    managerBindTarget = _buildManagerBindTarget(
        bindTarget,
        int(getattr(args, "opnet_manager_port", DEFAULT_MANAGER_PORT)),
        hibernationPort=hibernationPort,
    )
    substrateConfig = _buildSubstrateConfig(args)
    substrateManagerTarget = substrateConfig.managerTarget
    readinessConfig = ReadinessMonitorConfig(
        pollIntervalSeconds=_parseReadinessPollIntervalSeconds(
            float(
                getattr(
                    args,
                    "readiness_poll_interval_seconds",
                    DEFAULT_READINESS_POLL_INTERVAL_SECONDS,
                )
            )
        ),
        probeTimeoutSeconds=_parseReadinessProbeTimeoutSeconds(
            float(
                getattr(
                    args,
                    "readiness_probe_timeout_seconds",
                    DEFAULT_READINESS_PROBE_TIMEOUT_SECONDS,
                )
            )
        ),
        failuresBeforeNotServing=_parseReadinessFailuresBeforeNotServing(
            int(
                getattr(
                    args,
                    "readiness_failures_before_not_serving",
                    DEFAULT_READINESS_FAILURES_BEFORE_NOT_SERVING,
                )
            )
        ),
        successesBeforeServing=_parseReadinessSuccessesBeforeServing(
            int(
                getattr(
                    args,
                    "readiness_successes_before_serving",
                    DEFAULT_READINESS_SUCCESSES_BEFORE_SERVING,
                )
            )
        ),
    )

    engine = createAsyncEngine(db_url, pool_pre_ping=True)
    session_maker = async_sessionmaker(engine, expire_on_commit=False, class_=AsyncSession)

    controller_collection = OpNetControllerCollection(
        cluster_id=cluster_id,
        usecase=usecase,
        substrateConfig=substrateConfig,
        node_session_maker=session_maker,
    )

    manager_service = OpNetManagerService(
        controller_collection=controller_collection,
        controller_session_maker=session_maker,
    )
    controller_service = OpNetControllerService(
        controller_collection=controller_collection,
        link_collection=controller_collection.getLinkCollection(),
        node_session_maker=session_maker,
        manager_service=manager_service,
    )
    healthService = StandardGrpcHealthService()
    # The controller and health on `--bind`, which operator Pods reach; the
    # manager on its own control-plane-only port (substrate design §16).
    server = Server([controller_service, healthService])
    managerServer = Server([manager_service])
    hibernationServer = Server([OpNetHibernationService(manager_service=manager_service)])
    sslContext = None
    bindTarget = bindTarget.withUdsMode(0o666)
    if bindTarget.isTls():
        sslContext = buildServerSslContext(
            certPath=str(getattr(args, "tls_cert_path", "")),
            keyPath=str(getattr(args, "tls_key_path", "")),
        )
    await bindTarget.async_bindGrpclibServer(server, sslContext=sslContext)
    if bindTarget.getPath():
        logging.info("OpNet server listening on unix:///%s", bindTarget.getPath())
    else:
        logging.info("OpNet server listening on %s:%s", bindTarget.getHost(), bindTarget.getPort())
    await managerBindTarget.async_bindGrpclibServer(managerServer, sslContext=sslContext)
    logging.info(
        "OpNet manager service listening on %s:%s",
        managerBindTarget.getHost(),
        managerBindTarget.getPort(),
    )
    await hibernationBindTarget.async_bindGrpclibServer(hibernationServer, sslContext=sslContext)
    logging.info(
        "OpNet hibernation service listening on %s:%s",
        hibernationBindTarget.getHost(),
        hibernationBindTarget.getPort(),
    )

    await healthService.async_setLive()
    async def _async_readinessCheck() -> None:
        await async_checkSqlAlchemyEngineReady(engine)
        await _async_checkSubstrateLeaderReady(
            substrateManagerTarget=substrateManagerTarget,
            caCertPath=tlsCaCertPath,
        )

    monitor = ReadinessMonitor(
        componentName="opnet-server",
        healthService=healthService,
        readinessCheck=_async_readinessCheck,
        config=readinessConfig,
    )
    monitor.start()

    try:
        await server.wait_closed()
    finally:
        await healthService.async_markShutdown()
        await monitor.async_close()
        hibernationServer.close()
        await hibernationServer.wait_closed()
        managerServer.close()
        await managerServer.wait_closed()
        server.close()
        await server.wait_closed()
        await controller_collection.async_close()
        await engine.dispose()


def _buildArgumentParser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="OpNet controller gRPC server")
    parser.add_argument(
        "--bind",
        default=DEFAULT_BIND_ADDRESS,
        help="Bind target (tcp://host:port, host:port, or unix:///path)",
    )
    parser.add_argument(
        "--db-url",
        help="Override DATABASE_URL for CRDB connectivity.",
    )
    parser.add_argument(
        "--cluster-id",
        required=True,
        help="Cluster UUID for this OpNet controller collection.",
    )
    parser.add_argument(
        "--tls-cert-path",
        default="",
        help="Leaf certificate PEM path for tls:// bind targets.",
    )
    parser.add_argument(
        "--tls-key-path",
        default="",
        help="Private key PEM path for tls:// bind targets.",
    )
    parser.add_argument(
        "--tls-ca-cert-path",
        default="",
        help="CA bundle path for tls:// dependency targets.",
    )
    parser.add_argument(
        "--usecase",
        default=DEFAULT_USECASE,
        help="OpNet usecase name (default: %(default)s).",
    )
    parser.add_argument(
        "--config-service-target",
        default="",
        help=(
            "Config query service target (tcp://host:port, host:port, or unix:///path). "
            "Accepted and currently unread: this service resolves no startup config "
            "from the config service, and the cluster manifests still pass the flag."
        ),
    )
    parser.add_argument(
        "--opnet-substrate-manager-target",
        default="",
        help=(
            "Substrate manager endpoint target in parseTarget format. "
            "Examples: tcp://127.0.0.1:50150 or unix:///tmp/opnet-substrate.sock."
        ),
    )
    parser.add_argument(
        "--opnet-substrate-node-target",
        default="",
        help=(
            "Substrate node endpoint target in parseTarget format. "
            "Examples: tcp://127.0.0.1:50160 or unix:///tmp/opnet-substrate-node.sock."
        ),
    )
    parser.add_argument(
        "--opnet-hibernation-port",
        type=int,
        default=DEFAULT_HIBERNATION_PORT,
        help=(
            "Port of the listener that serves OpNetHibernationService "
            "(PrepareForHibernation, ResumeAfterHibernation, CheckpointOpNet), on "
            "the --bind host with its TLS. Only Flow Server's pods may reach it; "
            "the main listener does not serve these RPCs. Requires a tcp:// or "
            "tls:// --bind."
        ),
    )
    parser.add_argument(
        "--opnet-manager-port",
        type=int,
        default=DEFAULT_MANAGER_PORT,
        help=(
            "Port of the listener that serves OpNetManagerService, on the --bind "
            "host with its TLS. Only the control plane (Flow Server and the "
            "gateway) may reach it; the main listener serves the OpNet controller "
            "and health only. Must differ from the --bind port and "
            "--opnet-hibernation-port. Requires a tcp:// or tls:// --bind."
        ),
    )
    parser.add_argument(
        "--opnet-substrate-replica-node-targets",
        default="",
        help=(
            "Comma-separated node targets of every voting substrate replica, in "
            "parseTarget format, one per replica (not the load-balanced node "
            "Service). Read only by the hibernation RPCs (PrepareForHibernation, "
            "ResumeAfterHibernation, CheckpointOpNet), which refuse when it is "
            "empty or its length differs from --opnet-substrate-replica-count."
        ),
    )
    parser.add_argument(
        "--opnet-substrate-replica-count",
        type=int,
        default=0,
        help="The configured voting substrate replica count (opnet.substrate.replica_count).",
    )
    parser.add_argument(
        "--opnet-substrate-raft-group-id",
        default=DEFAULT_SUBSTRATE_GROUP_ID,
        help="Braft group id used to build substrate link refs.",
    )
    parser.add_argument(
        "--pending-ack-max-duration-millis",
        type=int,
        default=DEFAULT_PENDING_ACK_MAX_DURATION_MILLIS,
        help=(
            "The redelivery lease in milliseconds fixed into every substrate queue "
            "this server creates. Must be at least 3 x "
            "--opnet-substrate-raft-election-timeout-millis."
        ),
    )
    parser.add_argument(
        "--opnet-substrate-raft-election-timeout-millis",
        type=int,
        default=DEFAULT_RAFT_ELECTION_TIMEOUT_MILLIS,
        help=(
            "The substrate replicas' raft election timeout in milliseconds, which the "
            "lease must be at least 3 x."
        ),
    )
    parser.add_argument(
        "--readiness-poll-interval-seconds",
        type=float,
        default=DEFAULT_READINESS_POLL_INTERVAL_SECONDS,
        help="Readiness monitor poll interval in seconds. Must be > 0.",
    )
    parser.add_argument(
        "--readiness-probe-timeout-seconds",
        type=float,
        default=DEFAULT_READINESS_PROBE_TIMEOUT_SECONDS,
        help="Readiness probe timeout in seconds. Must be > 0.",
    )
    parser.add_argument(
        "--readiness-failures-before-not-serving",
        type=int,
        default=DEFAULT_READINESS_FAILURES_BEFORE_NOT_SERVING,
        help=(
            "Consecutive readiness probe failures required before "
            "marking NOT_SERVING. Must be > 0."
        ),
    )
    parser.add_argument(
        "--readiness-successes-before-serving",
        type=int,
        default=DEFAULT_READINESS_SUCCESSES_BEFORE_SERVING,
        help=(
            "Consecutive readiness probe successes required before "
            "marking SERVING. Must be > 0."
        ),
    )
    return parser


def main(argv: list[str] | None = None) -> None:
    # JSON on stdout, not OTLP: the platform log agent collects the container's
    # stdout, so every attribute a StructuredLogger binds survives as its own
    # field instead of being flattened into a formatted stderr prefix.
    lumesof_logging.configureServiceLogging(
        jsonToStdout=True,
        serviceName="opnet-server",
        serviceInstanceId=f"opnet-server:{os.getpid()}",
    )
    parser = _buildArgumentParser()
    args = parser.parse_args(argv)
    asyncio.run(async_runServer(args))


if __name__ == "__main__":
    main()
