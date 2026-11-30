"""A stand-in for `sidecar_main` that presents the same startup contract.

It binds the same UDS the real sidecar binds, from the same
`--braft_opnet_sidecar_bind` flag, creates it with the same `0660` mode, serves
the standard gRPC health service, and only reports
`lumeflow.opnet.sidecar.Startup` as `SERVING` after a configurable cold-path
delay. That is the entire surface the local executor's readiness gate depends
on, and it is the surface a test needs to be able to bend.

What it exists to make testable, none of which the real C++ sidecar can be
provoked into on demand:

* `--cold-path-delay-ms`: the socket exists while Startup is still NOT_SERVING.
  This is the window the executor's gate has to respect, and the reason the gate
  is a health `Check` rather than a `stat` on the socket.
* `--exit-immediately-code`: a sidecar that dies on a bad flag, so the launch
  fails in milliseconds with a log tail rather than at the deadline.
* `--never-ready`: a sidecar that binds and then never finishes, so the timeout
  path is exercised without waiting a real timeout.
* `--ignore-sigterm`: a sidecar that will not shut down, so the escalation to
  SIGKILL after the grace window is exercised.
* `--quiet`: a sidecar that writes **nothing** to stdout or stderr. This is the
  fixture for the empty-log case, which is the one the instance-directory
  cleanup turns on; it is not a claim about how chatty the real sidecar is,
  whose own logging is its business and has changed more than once. The chatty
  default is the debuggable one, and several tests read those lines back out of
  `sidecar.log`.
  It suppresses only these diagnostics: the bind, the socket mode, the health
  transitions and the SIGTERM handling are all unchanged.

Unrecognized flags are ignored rather than rejected, because the executor passes
the whole of `sidecar_container.argv` through and this binary must not have an
opinion about the parts that are not its business.
"""

from __future__ import annotations

import argparse
import asyncio
import hashlib
import os
import signal
import sys

from grpclib.server import Server

from lumecode.base.proto.grpc_health import health_pb2
from lumecode.base.python.grpc_health.health_service import StandardGrpcHealthService

STARTUP_SERVICE_NAME = "lumeflow.opnet.sidecar.Startup"
READINESS_SERVICE_NAME = "lumeflow.opnet.sidecar.Readiness"
LIVENESS_SERVICE_NAME = "lumeflow.opnet.sidecar.Liveness"

BIND_FLAG = "--braft_opnet_sidecar_bind"
#: Read at startup as the real sidecar reads it (sidecar design §13). The fake
#: logs a fingerprint of what it read -- never the value -- so a test can prove
#: the file the executor wrote was the one this process could open.
NODE_BIND_TOKEN_PATH_FLAG = "--braft_opnet_sidecar_node_bind_token_path"
NODE_BIND_TOKEN_FINGERPRINT_PREFIX = "fake sidecar read node bind token sha256="
#: The mode `operatorSocketMode` gives the socket. Owner and
#: group read/write, nothing for the world: the operator container reaches it by
#: joining the owning group, never through world access.
OPERATOR_SOCKET_MODE = 0o660


def parseArgs(argv: list[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(add_help=False)
    parser.add_argument(BIND_FLAG, dest="bind", default="")
    parser.add_argument(NODE_BIND_TOKEN_PATH_FLAG, dest="nodeBindTokenPath", default="")
    parser.add_argument("--cold-path-delay-ms", type=int, default=0)
    parser.add_argument("--exit-immediately-code", type=int, default=-1)
    parser.add_argument("--never-ready", action="store_true")
    parser.add_argument("--ignore-sigterm", action="store_true")
    parser.add_argument("--quiet", action="store_true")
    # Everything else in the real sidecar's argv is none of this binary's
    # business, and refusing it would make the fake stricter than the thing it
    # stands in for.
    namespace, _unknown = parser.parse_known_args(argv)
    return namespace


def resolveSocketPath(bindTarget: str) -> str:
    if not bindTarget.startswith("unix:///"):
        raise SystemExit(
            f"{BIND_FLAG} must be a unix:/// target, got {bindTarget!r}"
        )
    return bindTarget[len("unix://") :]


def buildEmit(args: argparse.Namespace):
    """The diagnostic printer, or a no-op under `--quiet`.

    One function rather than a flag test at each site, so `--quiet` cannot come
    to mean "quiet except for the line somebody added last week".
    """

    def emit(line: str) -> None:
        if args.quiet:
            return
        print(line, file=sys.stderr, flush=True)

    return emit


async def async_main(args: argparse.Namespace) -> int:
    emit = buildEmit(args)
    if args.exit_immediately_code >= 0:
        emit(
            "fake_sidecar_main exiting immediately as instructed "
            f"code={args.exit_immediately_code}"
        )
        return args.exit_immediately_code

    socketPath = resolveSocketPath(args.bind)
    if args.nodeBindTokenPath:
        # As the real sidecar does: a token it cannot read is a sidecar that
        # can bind nothing, so it refuses to start.
        try:
            with open(args.nodeBindTokenPath, "rb") as tokenFile:
                token = tokenFile.read()
        except OSError as exc:
            emit(f"fake_sidecar_main cannot read the node bind token: {exc.strerror}")
            return 3
        emit(f"{NODE_BIND_TOKEN_FINGERPRINT_PREFIX}{hashlib.sha256(token).hexdigest()}")
    healthService = StandardGrpcHealthService(
        registeredServices=(
            STARTUP_SERVICE_NAME,
            READINESS_SERVICE_NAME,
            LIVENESS_SERVICE_NAME,
        )
    )
    server = Server([healthService])
    if os.path.exists(socketPath):
        os.unlink(socketPath)
    await server.start(path=socketPath)
    # The real sidecar chmods the socket to 0660 right after BuildAndStart. The
    # permission model is the thing the Docker integration test proves, so the
    # fake has to reproduce it exactly rather than leave the umask's default.
    os.chmod(socketPath, OPERATOR_SOCKET_MODE)
    emit(f"fake_sidecar_main serving socket={socketPath}")

    stopEvent = asyncio.Event()

    def _onSigterm() -> None:
        if args.ignore_sigterm:
            emit("fake_sidecar_main ignoring SIGTERM as instructed")
            return
        stopEvent.set()

    asyncio.get_running_loop().add_signal_handler(signal.SIGTERM, _onSigterm)

    if not args.never_ready:
        if args.cold_path_delay_ms > 0:
            await asyncio.sleep(args.cold_path_delay_ms / 1000.0)
        await healthService.async_setStatus(
            status=health_pb2.HealthCheckResponse.SERVING,
            serviceNames=(
                STARTUP_SERVICE_NAME,
                READINESS_SERVICE_NAME,
                LIVENESS_SERVICE_NAME,
            ),
        )
        emit("fake_sidecar_main cold path complete")

    await stopEvent.wait()
    server.close()
    await server.wait_closed()
    # The sidecar owns the socket and removes it on a clean shutdown.
    if os.path.exists(socketPath):
        os.unlink(socketPath)
    emit("fake_sidecar_main shutdown complete")
    return 0


def main() -> int:
    args = parseArgs(sys.argv[1:])
    return asyncio.run(async_main(args))


if __name__ == "__main__":
    sys.exit(main())
