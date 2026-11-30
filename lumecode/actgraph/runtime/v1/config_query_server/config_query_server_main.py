from __future__ import annotations

import argparse
import asyncio
import os

from grpclib.server import Server

from lumecode.base.python.grpc_health.health_service import StandardGrpcHealthService
from lumecode.base.python.logging import lumesof_logging
from lumecode.base.python.net.grpc_tls import buildServerSslContext
from lumecode.base.python.net.target_parser import NetTarget
from lumecode.actgraph.runtime.v1.config_query_server.config_query_server import ClusterConfigService
from lumecode.actgraph.runtime.v1.config_query_server.snapshot_builder import buildSnapshotFromManifestBundle


DEFAULT_BIND_ADDRESS = "127.0.0.1:50074"
structuredLogger = lumesof_logging.getLogger(__name__)


def _normalizeTarget(target: str) -> str:
    if (
        target.startswith("tcp://")
        or target.startswith("tls://")
        or target.startswith("unix:///")
    ):
        return target
    return f"tcp://{target}"


def _parseBindTarget(bind: str) -> NetTarget:
    normalized = _normalizeTarget(bind)
    try:
        return NetTarget.parseTarget(normalized)
    except ValueError as exc:
        raise SystemExit(str(exc)) from exc


async def async_runServer(args: argparse.Namespace) -> None:
    parsedTarget = _parseBindTarget(args.bind)
    structuredLogger.info(
        "Config query server starting",
        event="lumeflow.config_query_server.starting",
        attrs={
            "bind": args.bind,
            "manifest_bundle_path": args.manifest_bundle_path,
        },
    )
    snapshot = buildSnapshotFromManifestBundle(args.manifest_bundle_path)
    service = ClusterConfigService(snapshot=snapshot)
    healthService = StandardGrpcHealthService()
    server = Server([service, healthService])
    sslContext = None
    if parsedTarget.isTls():
        sslContext = buildServerSslContext(
            certPath=str(getattr(args, "tls_cert_path", "")),
            keyPath=str(getattr(args, "tls_key_path", "")),
        )
    await parsedTarget.async_bindGrpclibServer(server, sslContext=sslContext)
    if parsedTarget.getPath() is not None:
        structuredLogger.info(
            "Config query server listening",
            event="lumeflow.config_query_server.listening",
            attrs={
                "bind": f"unix:///{parsedTarget.getPath()}",
                "transport": "unix",
            },
        )
    else:
        if parsedTarget.getPort() is None:
            raise SystemExit("bind must include a port.")
        structuredLogger.info(
            "Config query server listening",
            event="lumeflow.config_query_server.listening",
            attrs={
                "bind": f"{parsedTarget.getHost()}:{parsedTarget.getPort()}",
                "transport": "tcp",
            },
        )

    await healthService.async_setLive()
    await healthService.async_setReady()

    try:
        await server.wait_closed()
    finally:
        structuredLogger.info(
            "Config query server shutting down",
            event="lumeflow.config_query_server.shutdown",
        )
        await healthService.async_markShutdown()
        server.close()
        await server.wait_closed()


def main(argv: list[str] | None = None) -> None:
    # JSON on stdout, not OTLP: the platform log agent collects the container's
    # stdout, so every attribute a StructuredLogger binds survives as its own
    # field instead of being flattened into a formatted stderr prefix.
    lumesof_logging.configureServiceLogging(
        jsonToStdout=True,
        serviceName="config-query-server",
        serviceInstanceId=f"config-query-server:{os.getpid()}",
    )
    parser = argparse.ArgumentParser(description="Lumeflow cluster config query service")
    parser.add_argument(
        "--bind",
        default=DEFAULT_BIND_ADDRESS,
        help="Bind target (tcp://host:port, tls://host:port, host:port, or unix:///path)",
    )
    parser.add_argument(
        "--manifest-bundle-path",
        required=True,
        help="Mounted YAML manifest bundle used to build the immutable config snapshot.",
    )
    parser.add_argument("--tls-cert-path", default="", help="Leaf certificate PEM path for tls:// bind targets.")
    parser.add_argument("--tls-key-path", default="", help="Private key PEM path for tls:// bind targets.")
    parser.add_argument("--tls-ca-cert-path", default="", help="Optional CA bundle path for shared TLS flag parity.")
    args = parser.parse_args(argv)
    asyncio.run(async_runServer(args))


if __name__ == "__main__":
    main()
