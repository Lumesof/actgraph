"""`cluster-api`: the managed cluster API gateway (design §8).

Every flag falls back to an environment variable (`ENV_BY_FLAG`), so the
cluster component (PR 3) can set either. `parseArguments` validates them all
before anything starts; a missing or malformed value exits naming it:

- `--bind`: `tcp://host:port` or `unix:///path`; `tls://` is refused, TLS
  terminates in front of the gateway;
- `--cluster-id`: a UUID, kept in canonical lower-case form;
- `--flow-server-target`, `--config-query-target`, `--opnet-manager-target`:
  `parseTarget` targets. The Flow adapter dials the first and the inject
  adapter the third; the sync adapter's sessions dial the first two;
- `--flow-server-ca-cert`, `--opnet-manager-ca-cert`: optional; the CA bundle
  a `tls://` Flow Server or OpNet Manager target is verified against (empty:
  the system trust store). When set each must be a readable file. The sync
  sessions trust `--flow-server-ca-cert` for Config Query and the substrate
  too: the cluster's one internal CA signs all three;
- `--min-sdk-version`: the lowest PEP 440 `ActGraph-SDK-Version` `/v1`
  accepts, `0` (any) by default;
- `--readiness-check-timeout-seconds`: how long each `/readyz` check may
  run, a number above 0, `2.0` by default;
- `--app-resolution-cache-entries` (default 10000) and
  `--app-resolution-ttl-seconds` (default 30): how many apps' resolution to
  their running job the data-plane routes cache, a positive integer, and for
  how long, a number above 0 (`app_resolver.py`);
- `--customer-jwt-audience`: the `aud` the optional customer JWT on invoke and
  inject must carry (design §10.3); the cluster ID when unset or empty. No
  route verifies a customer JWT yet: this is the configuration it will read;
- `--max-sync-sessions` (default 256), `--max-inflight-invokes` (default
  512) and `--max-inflight-invokes-per-job` (default 64): positive integers
  bounding the jobs with an open sync session, and the invokes in flight
  across the gateway and per job;
- `--sync-session-idle-seconds` (default 600) and `--sync-drain-seconds`
  (default 10): how long an unused session stays open, and how long shutdown
  waits for calls in flight before closing every session; numbers above 0;
- `--max-request-body-bytes` (default 64 MiB): the largest request body any
  route accepts, a positive integer, and so the only bound on an inject or
  invoke payload (design §9). A larger declared `Content-Length` is refused
  413 before the body is read; a chunked body is refused once it passes the
  cap;
- `--origin-bind`: optional, `tcp://host:port` or `unix:///path`; the public
  origin listener (design §7). It serves the same app over TLS and requests no
  client certificate. Absent, there is no origin listener. `tls://` is refused
  here too: the scheme names the socket, and this listener always terminates
  TLS itself;
- `--origin-secret-dir`: required with `--origin-bind`, an existing directory:
  the mounted origin Secret (`origin_tls.py` names the two keys it reads);
- `--origin-reload-seconds` (default 5): how often the Secret is polled for a
  change, a number above 0;
- `--origin-rate-per-ip` (default 500) and `--origin-rate-burst` (default
  1000): the origin listener's per-source-IP rate limit (design §9 "Origin
  limits", `rate_limit.py`), requests a second and the most at once; a
  number of 0 or above and a positive integer. A rate of 0 limits nothing.
  There is no connection cap: uvicorn's `limit_concurrency` answers a plain
  503 to every request on every connection once full, and counts idle
  keep-alives;
- `--service-identity-authority`: required, exactly `lumesof` or `fake` (design
  §7.1, §10.2). Missing or anything else refuses to start: the routes the
  reusable cluster capability protects are open on `fake`, so a missing value
  must never fall back to it;
- `--cts-base-url`: the Capability Token Service's HTTPS base URL, whose
  `GET /v1/jwks` the protected routes verify against; required with
  `lumesof`, refused with `fake`, which has no Capability Token Service;
- `--allowed-origins`: optional, comma-separated exact browser origins the
  gateway answers CORS for (design §9, "Browser access"), read with the shared
  `parseAllowedOrigins`; empty, the default, answers no CORS;
- `--control-namespace`: optional, the namespace `GET /v1/podhealth` lists;
  empty means the pod's own (the ServiceAccount mount's `namespace` file).

The `--bind` listener is plain HTTP for the probes and in-cluster clients.
The origin listener is a second uvicorn server on the same app in the same
process, with no lifespan of its own. It is opened after the first, once the
origin Secret holds valid material, and only then: while the Secret is empty
nothing listens there. `OriginTlsWatcher` swaps a changed certificate or
bundle into it for new handshakes, closes it (it stops accepting and waits
for its requests in flight, uvicorn's own graceful shutdown) when the Secret
is emptied, and opens it again on the next valid material. A request on it has
`request.state.origin` set, and its access record says `listener: origin`.
It reads no proxy headers (`proxy_headers=False`): the client address the
rate limit keys on is the TCP peer, never an `X-Forwarded-For`.

At shutdown the app's drain hooks (`app.registerDrainHook`: the sync
sessions' drain) run once, then the origin listener closes and drains, then
uvicorn closes the `--bind` listener and waits on open connections: uvicorn waits for every open request before the app's lifespan
shutdown runs, so a drain left to the lifespan could never bound an invoke
still waiting on its call.

Uvicorn's access log is off: `RequestContextMiddleware` writes the only
access record, without the client address or query string uvicorn's adds.
Uvicorn installs no logging configuration of its own (`log_config=None`), so
its loggers propagate to the structured handler `configureServiceLogging`
installs on the root.
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
from collections.abc import Mapping
import json
import logging
import math
import os
import ssl
from typing import Any
import uuid

from fastapi import FastAPI
import uvicorn

from lumecode.base.python.logging import lumesof_logging
from lumecode.base.python.net.cors import AllowedOriginsError, parseAllowedOrigins
from lumecode.base.python.net.target_parser import NetTarget
from lumecode.iam.common.token_env import CTS_ISSUER_ENV, TokenEnvError, readTokenEnv
from lumecode.actgraph.runtime.v1.cluster_api.app import (
    async_runDrainHooks,
    createApp,
    registerOriginStatus,
)
from lumecode.actgraph.runtime.v1.cluster_api.capability_gate import (
    SERVICE_IDENTITY_AUTHORITIES,
    SERVICE_IDENTITY_AUTHORITY_LUMESOF,
)
from lumecode.actgraph.runtime.v1.cluster_api.config import ClusterApiConfig
from lumecode.actgraph.runtime.v1.cluster_api.errors import renderErrorEnvelope
from lumecode.actgraph.runtime.v1.cluster_api.origin_tls import (
    DEFAULT_ORIGIN_RELOAD_SECONDS,
    OriginTlsWatcher,
)
from lumecode.actgraph.runtime.v1.cluster_api.request_context import ORIGIN_STATE
from lumecode.actgraph.runtime.v1.cluster_api.sdk_version import parseMinimumSdkVersion

__all__ = [
    "DEFAULT_APP_RESOLUTION_CACHE_ENTRIES",
    "DEFAULT_APP_RESOLUTION_TTL_SECONDS",
    "DEFAULT_MAX_INFLIGHT_INVOKES",
    "DEFAULT_MAX_INFLIGHT_INVOKES_PER_JOB",
    "DEFAULT_MAX_SYNC_SESSIONS",
    "DEFAULT_MAX_REQUEST_BODY_BYTES",
    "DEFAULT_MIN_SDK_VERSION",
    "DEFAULT_ORIGIN_RATE_BURST",
    "DEFAULT_ORIGIN_RATE_PER_IP",
    "DEFAULT_ORIGIN_RELOAD_SECONDS",
    "DEFAULT_READINESS_CHECK_TIMEOUT_SECONDS",
    "DEFAULT_SYNC_DRAIN_SECONDS",
    "DEFAULT_SYNC_SESSION_IDLE_SECONDS",
    "ENV_BY_FLAG",
    "ORIGIN_TLS_CLOSE_GRACE_SECONDS",
    "async_runServer",
    "buildOriginUvicornConfig",
    "buildUvicornBindArgs",
    "createArgumentParser",
    "main",
    "parseArguments",
    "parseBindTarget",
    "parseOriginBindTarget",
]

DEFAULT_MIN_SDK_VERSION = "0"
DEFAULT_READINESS_CHECK_TIMEOUT_SECONDS = "2.0"
DEFAULT_APP_RESOLUTION_CACHE_ENTRIES = "10000"
DEFAULT_APP_RESOLUTION_TTL_SECONDS = "30"
DEFAULT_MAX_REQUEST_BODY_BYTES = str(64 * 1024 * 1024)
DEFAULT_MAX_SYNC_SESSIONS = "256"
DEFAULT_SYNC_SESSION_IDLE_SECONDS = "600"
DEFAULT_MAX_INFLIGHT_INVOKES = "512"
DEFAULT_MAX_INFLIGHT_INVOKES_PER_JOB = "64"
DEFAULT_SYNC_DRAIN_SECONDS = "10"
DEFAULT_ORIGIN_RATE_PER_IP = "500"
DEFAULT_ORIGIN_RATE_BURST = "1000"
ENV_BY_FLAG: dict[str, str] = {
    "bind": "CLUSTER_API_BIND",
    "cluster_id": "CLUSTER_API_CLUSTER_ID",
    "flow_server_target": "CLUSTER_API_FLOW_SERVER_TARGET",
    "flow_server_ca_cert": "CLUSTER_API_FLOW_SERVER_CA_CERT",
    "config_query_target": "CLUSTER_API_CONFIG_QUERY_TARGET",
    "opnet_manager_target": "CLUSTER_API_OPNET_MANAGER_TARGET",
    "opnet_manager_ca_cert": "CLUSTER_API_OPNET_MANAGER_CA_CERT",
    "min_sdk_version": "CLUSTER_API_MIN_SDK_VERSION",
    "readiness_check_timeout_seconds": "CLUSTER_API_READINESS_CHECK_TIMEOUT_SECONDS",
    "app_resolution_cache_entries": "CLUSTER_API_APP_RESOLUTION_CACHE_ENTRIES",
    "app_resolution_ttl_seconds": "CLUSTER_API_APP_RESOLUTION_TTL_SECONDS",
    "customer_jwt_audience": "CLUSTER_API_CUSTOMER_JWT_AUDIENCE",
    "max_request_body_bytes": "CLUSTER_API_MAX_REQUEST_BODY_BYTES",
    "max_sync_sessions": "CLUSTER_API_MAX_SYNC_SESSIONS",
    "sync_session_idle_seconds": "CLUSTER_API_SYNC_SESSION_IDLE_SECONDS",
    "max_inflight_invokes": "CLUSTER_API_MAX_INFLIGHT_INVOKES",
    "max_inflight_invokes_per_job": "CLUSTER_API_MAX_INFLIGHT_INVOKES_PER_JOB",
    "sync_drain_seconds": "CLUSTER_API_SYNC_DRAIN_SECONDS",
    "origin_bind": "CLUSTER_API_ORIGIN_BIND",
    "origin_secret_dir": "CLUSTER_API_ORIGIN_SECRET_DIR",
    "origin_reload_seconds": "CLUSTER_API_ORIGIN_RELOAD_SECONDS",
    "origin_rate_per_ip": "CLUSTER_API_ORIGIN_RATE_PER_IP",
    "origin_rate_burst": "CLUSTER_API_ORIGIN_RATE_BURST",
    "service_identity_authority": "CLUSTER_API_SERVICE_IDENTITY_AUTHORITY",
    "cts_base_url": "CLUSTER_API_CTS_BASE_URL",
    "allowed_origins": "CLUSTER_API_ALLOWED_ORIGINS",
    "control_namespace": "CLUSTER_API_CONTROL_NAMESPACE",
}
#: Flags that fall back to a default when neither the flag nor its variable is set.
_DEFAULTS: dict[str, str] = {
    "flow_server_ca_cert": "",
    "opnet_manager_ca_cert": "",
    "min_sdk_version": DEFAULT_MIN_SDK_VERSION,
    "readiness_check_timeout_seconds": DEFAULT_READINESS_CHECK_TIMEOUT_SECONDS,
    "app_resolution_cache_entries": DEFAULT_APP_RESOLUTION_CACHE_ENTRIES,
    "app_resolution_ttl_seconds": DEFAULT_APP_RESOLUTION_TTL_SECONDS,
    "customer_jwt_audience": "",
    "max_request_body_bytes": DEFAULT_MAX_REQUEST_BODY_BYTES,
    "max_sync_sessions": DEFAULT_MAX_SYNC_SESSIONS,
    "sync_session_idle_seconds": DEFAULT_SYNC_SESSION_IDLE_SECONDS,
    "max_inflight_invokes": DEFAULT_MAX_INFLIGHT_INVOKES,
    "max_inflight_invokes_per_job": DEFAULT_MAX_INFLIGHT_INVOKES_PER_JOB,
    "sync_drain_seconds": DEFAULT_SYNC_DRAIN_SECONDS,
    "origin_bind": "",
    "origin_secret_dir": "",
    "origin_reload_seconds": str(DEFAULT_ORIGIN_RELOAD_SECONDS),
    "origin_rate_per_ip": DEFAULT_ORIGIN_RATE_PER_IP,
    "origin_rate_burst": DEFAULT_ORIGIN_RATE_BURST,
    # No default for `service_identity_authority`: it is required.
    "cts_base_url": "",
    "allowed_origins": "",
    "control_namespace": "",
}
#: How long closing the origin listener waits for its connections' TLS closes
#: once every request on it has answered (`_OriginListener`).
ORIGIN_TLS_CLOSE_GRACE_SECONDS = 1.0
#: What the origin listener answers once closed (`_OriginListenerApp`), rendered
#: as the app's `JSONResponse` renders an envelope.
_ORIGIN_CLOSED_BODY = json.dumps(
    renderErrorEnvelope(
        code="UNAVAILABLE", message="origin listener closed", request_id="", retryable=True
    ),
    ensure_ascii=False,
    allow_nan=False,
    indent=None,
    separators=(",", ":"),
).encode("utf-8")
_INTERNAL_TARGET_FLAGS = ("flow_server_target", "config_query_target", "opnet_manager_target")
_LOG = logging.getLogger(__name__)


def _flagName(dest: str) -> str:
    return f"--{dest.replace('_', '-')}"


def createArgumentParser(environ: Mapping[str, str] | None = None) -> argparse.ArgumentParser:
    """The parser; each flag's default is its `ENV_BY_FLAG` variable in `environ`."""
    environment = os.environ if environ is None else environ
    parser = argparse.ArgumentParser(description="Run cluster-api, the managed cluster API gateway.")
    helps = {
        "bind": "Listen target (tcp://host:port or unix:///path).",
        "cluster_id": "UUID of the cluster this gateway serves.",
        "flow_server_target": "Flow Server target.",
        "flow_server_ca_cert": "CA bundle for a tls:// Flow Server target (optional).",
        "config_query_target": "Config Query target (sync invocation sessions).",
        "opnet_manager_target": "OpNet Manager target (async inject).",
        "opnet_manager_ca_cert": "CA bundle for a tls:// OpNet Manager target (optional).",
        "min_sdk_version": "Lowest ActGraph-SDK-Version /v1 accepts (PEP 440).",
        "readiness_check_timeout_seconds": "Seconds each /readyz check may run (> 0).",
        "app_resolution_cache_entries": "Apps whose job resolution is cached (> 0).",
        "app_resolution_ttl_seconds": "Seconds an app's job resolution is cached (> 0).",
        "customer_jwt_audience": "aud a customer JWT must carry (default: the cluster ID).",
        "max_request_body_bytes": "Largest request body any route accepts (> 0).",
        "max_sync_sessions": "Jobs with an open sync session (> 0).",
        "sync_session_idle_seconds": "Seconds an unused sync session stays open (> 0).",
        "max_inflight_invokes": "Invokes in flight across the gateway (> 0).",
        "max_inflight_invokes_per_job": "Invokes in flight for one job (> 0).",
        "sync_drain_seconds": "Seconds shutdown waits for invokes in flight (> 0).",
        "origin_bind": "Public origin listener, TLS with no client certificate (optional).",
        "origin_secret_dir": "Mounted origin Secret directory (with --origin-bind).",
        "origin_reload_seconds": "Seconds between origin Secret polls (> 0).",
        "origin_rate_per_ip": "Origin requests a second per source IP (>= 0; 0: no limit).",
        "origin_rate_burst": "Origin requests at once per source IP (> 0).",
        "service_identity_authority": "The cluster's service identity authority: lumesof or fake.",
        "cts_base_url": "Capability Token Service base URL (lumesof only).",
        "allowed_origins": "Comma-separated browser origins to answer CORS for (optional).",
        "control_namespace": "Namespace GET /v1/podhealth lists (default: the pod's own).",
    }
    for dest, envName in ENV_BY_FLAG.items():
        default = environment.get(envName)
        if default is None:
            default = _DEFAULTS.get(dest)
        parser.add_argument(
            _flagName(dest),
            dest=dest,
            default=default,
            help=f"{helps[dest]} Env: {envName}.",
        )
    return parser


def parseBindTarget(value: str) -> NetTarget:
    try:
        parsedTarget = NetTarget.parseTarget(value.strip())
    except ValueError as exc:
        raise SystemExit(f"invalid --bind target: {exc}") from exc
    if parsedTarget.isTls():
        raise SystemExit("tls:// bind targets are not supported; terminate TLS upstream")
    return parsedTarget


def parseOriginBindTarget(value: str) -> NetTarget:
    try:
        parsedTarget = NetTarget.parseTarget(value.strip())
    except ValueError as exc:
        raise SystemExit(f"invalid --origin-bind target: {exc}") from exc
    if parsedTarget.isTls():
        raise SystemExit(
            "--origin-bind takes tcp:// or unix://; the origin listener always terminates TLS"
        )
    return parsedTarget


def buildUvicornBindArgs(bindTarget: NetTarget) -> dict[str, Any]:
    udsPath = bindTarget.getPath()
    if udsPath is not None:
        return {"uds": udsPath}
    host = bindTarget.getHost()
    port = bindTarget.getPort()
    if host is None or port is None:
        raise SystemExit("--bind must resolve to tcp://host:port or unix:///path")
    return {"host": host, "port": port}


def _required(args: argparse.Namespace, dest: str) -> str:
    value = getattr(args, dest)
    if value is None or not value.strip():
        raise SystemExit(f"{_flagName(dest)} (or {ENV_BY_FLAG[dest]}) must be set")
    return value.strip()


def parseArguments(
    argv: list[str] | None = None, environ: Mapping[str, str] | None = None
) -> tuple[NetTarget, ClusterApiConfig]:
    """The listen target and configuration, or `SystemExit` naming the bad value."""
    args = createArgumentParser(environ).parse_args(argv)
    bindTarget = parseBindTarget(_required(args, "bind"))
    rawClusterId = _required(args, "cluster_id")
    try:
        clusterId = uuid.UUID(rawClusterId)
    except ValueError as exc:
        raise SystemExit(f"--cluster-id must be a UUID, got {rawClusterId!r}") from exc
    targets: dict[str, str] = {}
    for dest in _INTERNAL_TARGET_FLAGS:
        value = _required(args, dest)
        try:
            NetTarget.parseTarget(value)
        except ValueError as exc:
            raise SystemExit(f"invalid {_flagName(dest)}: {exc}") from exc
        targets[dest] = value
    minSdkVersion = _required(args, "min_sdk_version")
    try:
        parseMinimumSdkVersion(minSdkVersion)
    except ValueError as exc:
        raise SystemExit(f"invalid --min-sdk-version: {exc}") from exc
    originBind = (args.origin_bind or "").strip()
    originSecretDir = ""
    if originBind:
        parseOriginBindTarget(originBind)
        originSecretDir = _required(args, "origin_secret_dir")
        if not os.path.isdir(originSecretDir):
            raise SystemExit(f"--origin-secret-dir {originSecretDir!r} is not a directory")
    authority = _required(args, "service_identity_authority")
    if authority not in SERVICE_IDENTITY_AUTHORITIES:
        raise SystemExit(
            f"--service-identity-authority must be one of "
            f"{', '.join(SERVICE_IDENTITY_AUTHORITIES)}, got {authority!r}"
        )
    ctsBaseUrl = (args.cts_base_url or "").strip()
    if authority == SERVICE_IDENTITY_AUTHORITY_LUMESOF and not ctsBaseUrl:
        raise SystemExit(
            f"--cts-base-url (or {ENV_BY_FLAG['cts_base_url']}) must be set when "
            "--service-identity-authority is lumesof"
        )
    if authority != SERVICE_IDENTITY_AUTHORITY_LUMESOF and ctsBaseUrl:
        raise SystemExit(
            f"--cts-base-url is refused when --service-identity-authority is {authority}: "
            "the cluster has no Capability Token Service"
        )
    # Unified design §4.5: the one issuer a reusable cluster capability may
    # carry, `LUMESOF_CTS_ISSUER`, read through `readTokenEnv` as the Security
    # Controller reads it, and required on `lumesof`, where the gate verifies.
    # `fake` verifies nothing and needs none.
    ctsIssuer = ""
    if authority == SERVICE_IDENTITY_AUTHORITY_LUMESOF:
        try:
            ctsIssuer = readTokenEnv(
                os.environ if environ is None else environ, ctsIssuer=True
            ).ctsIssuer
        except TokenEnvError as exc:
            raise SystemExit(
                f"{CTS_ISSUER_ENV} is required when --service-identity-authority is "
                f"lumesof: {exc}"
            ) from None
    try:
        allowedOrigins = parseAllowedOrigins(
            ENV_BY_FLAG["allowed_origins"], args.allowed_origins
        )
    except AllowedOriginsError as exc:
        raise SystemExit(f"invalid --allowed-origins: {exc}") from exc
    return bindTarget, ClusterApiConfig(
        cluster_id=clusterId,
        service_identity_authority=authority,
        cts_base_url=ctsBaseUrl,
        cts_issuer=ctsIssuer,
        allowed_origins=allowedOrigins,
        control_namespace=(args.control_namespace or "").strip(),
        origin_bind=originBind,
        origin_secret_dir=originSecretDir,
        origin_reload_seconds=_positiveSeconds(args, "origin_reload_seconds"),
        origin_rate_per_ip=_nonNegativeRate(args, "origin_rate_per_ip"),
        origin_rate_burst=_positiveInteger(args, "origin_rate_burst"),
        min_sdk_version=minSdkVersion,
        flow_server_ca_cert_path=_optionalFile(args, "flow_server_ca_cert"),
        opnet_manager_ca_cert_path=_optionalFile(args, "opnet_manager_ca_cert"),
        app_resolution_cache_entries=_positiveInteger(args, "app_resolution_cache_entries"),
        app_resolution_ttl_seconds=_positiveSeconds(args, "app_resolution_ttl_seconds"),
        customer_jwt_audience=(args.customer_jwt_audience or "").strip() or str(clusterId),
        max_request_body_bytes=_positiveInteger(args, "max_request_body_bytes"),
        max_sync_sessions=_positiveInteger(args, "max_sync_sessions"),
        sync_session_idle_seconds=_positiveSeconds(args, "sync_session_idle_seconds"),
        max_inflight_invokes=_positiveInteger(args, "max_inflight_invokes"),
        max_inflight_invokes_per_job=_positiveInteger(args, "max_inflight_invokes_per_job"),
        sync_drain_seconds=_positiveSeconds(args, "sync_drain_seconds"),
        readiness_check_timeout_seconds=_positiveSeconds(
            args, "readiness_check_timeout_seconds"
        ),
        **targets,
    )


def _optionalFile(args: argparse.Namespace, dest: str) -> str:
    path = (getattr(args, dest) or "").strip()
    if path and not os.path.isfile(path):
        raise SystemExit(f"{_flagName(dest)} {path!r} is not a file")
    return path


def _positiveInteger(args: argparse.Namespace, dest: str) -> int:
    raw = _required(args, dest)
    try:
        value = int(raw)
    except ValueError:
        value = 0
    if value <= 0:
        raise SystemExit(f"{_flagName(dest)} must be a positive integer, got {raw!r}")
    return value


def _positiveSeconds(args: argparse.Namespace, dest: str) -> float:
    raw = _required(args, dest)
    try:
        value = float(raw)
    except ValueError:
        value = float("nan")
    if not math.isfinite(value) or value <= 0:
        raise SystemExit(f"{_flagName(dest)} must be a positive number of seconds, got {raw!r}")
    return value


def _nonNegativeRate(args: argparse.Namespace, dest: str) -> float:
    raw = _required(args, dest)
    try:
        value = float(raw)
    except ValueError:
        value = float("nan")
    if not math.isfinite(value) or value < 0:
        raise SystemExit(f"{_flagName(dest)} must be a number of 0 or above, got {raw!r}")
    return value


#: How long both listeners keep an idle client connection open. Longer than
#: any client reuses one (the SDK's and lumectl's pools drop idle connections
#: after 30 s), so a client never sends a request on a connection the server is
#: closing at that moment: with uvicorn's 5 s default against httpx's 5 s pool
#: expiry, a request sent as the server closes fails with a read error (a test
#: job start lost that way on CI; in production an unkeyed mutation would
#: surface as an unknown outcome).
KEEP_ALIVE_SECONDS = 75


def buildInternalUvicornConfig(app: Any, bindArgs: dict[str, Any]) -> uvicorn.Config:
    """The `--bind` listener's uvicorn configuration (runs the app's lifespan)."""
    return uvicorn.Config(
        app=app,
        log_level="info",
        access_log=False,
        # Uvicorn's default dictConfig gives its loggers their own plain
        # handler and stops them propagating to the root's JSON handler.
        log_config=None,
        timeout_keep_alive=KEEP_ALIVE_SECONDS,
        **bindArgs,
    )


def buildOriginUvicornConfig(
    app: Any, sslContext: ssl.SSLContext, bindArgs: dict[str, Any]
) -> uvicorn.Config:
    """The origin listener's uvicorn configuration, loaded.

    No lifespan (the `--bind` server runs the app's), no access log, and no
    proxy headers: the client address is the TCP peer (design §9 "Origin
    limits"), never an `X-Forwarded-For` uvicorn would trust from a loopback
    peer by default.
    """
    config = uvicorn.Config(
        app=app,
        lifespan="off",
        log_level="info",
        access_log=False,
        log_config=None,
        proxy_headers=False,
        timeout_keep_alive=KEEP_ALIVE_SECONDS,
        ssl_context_factory=lambda _config, _default: sslContext,
        **bindArgs,
    )
    config.load()
    return config


class _OriginListenerApp:
    """The app as the origin listener serves it: each request marked as the origin's.

    Once `closed`, a request is answered 503 `UNAVAILABLE` with `connection:
    close` without reaching the app, and a WebSocket is closed.
    """

    def __init__(self, app: FastAPI) -> None:
        self._app = app
        self.closed = False

    async def __call__(self, scope: dict[str, Any], receive: Any, send: Any) -> None:
        if self.closed and scope["type"] == "http":
            await send(
                {
                    "type": "http.response.start",
                    "status": 503,
                    "headers": [
                        (b"content-type", b"application/json; charset=utf-8"),
                        (b"cache-control", b"no-store"),
                        (b"connection", b"close"),
                    ],
                }
            )
            await send({"type": "http.response.body", "body": _ORIGIN_CLOSED_BODY})
            return
        if self.closed and scope["type"] == "websocket":
            await send({"type": "websocket.close"})
            return
        if scope["type"] in ("http", "websocket"):
            scope.setdefault("state", {})[ORIGIN_STATE] = True
        await self._app(scope, receive, send)


class _OriginListener:
    """The origin listener: a uvicorn server opened and closed by `OriginTlsWatcher`.

    It has no lifespan (`lifespan="off"`): the `--bind` server runs the app's
    one lifespan. Each open is a fresh uvicorn server bound with the
    watcher's `ReloadingServerSslContext.outer`. A close follows uvicorn's
    graceful shutdown (`uvicorn.Server.shutdown`): stop accepting, ask each
    open connection to close after its current request, wait for the
    requests in flight. It differs in one bound. Uvicorn then waits until
    every connection is gone, and closing a TLS connection sends
    `close_notify` and waits for the client's, up to asyncio's 30 s SSL
    shutdown timeout; a pooling client holding a keep-alive connection does
    not read it, so each such connection would hold the close (and the
    process's shutdown) for the whole timeout. Here, once every request has
    answered, the connections' TLS closes get
    `ORIGIN_TLS_CLOSE_GRACE_SECONDS`; one still pending then is left to
    asyncio, which keeps flushing it and drops it at its own timeout. Nothing
    is aborted, and there is no lifespan to shut down. A connection whose
    handshake completes after the close is answered 503 with `connection:
    close` and so never carries a request.
    """

    def __init__(self, app: FastAPI, bindTarget: NetTarget) -> None:
        self._app = _OriginListenerApp(app)
        self._bindArgs = buildUvicornBindArgs(bindTarget)
        self._server: uvicorn.Server | None = None
        self._ticker: asyncio.Task | None = None

    async def async_open(self, sslContext: ssl.SSLContext) -> None:
        config = buildOriginUvicornConfig(self._app, sslContext, self._bindArgs)
        server = uvicorn.Server(config)
        server.lifespan = config.lifespan_class(config)
        self._app.closed = False
        try:
            await server.startup()
        except SystemExit as exc:
            # Uvicorn exits the process when a TCP bind fails; this listener
            # reports it to the watcher instead, which tries again.
            raise OSError(f"the origin listener could not bind (exit {exc.code})") from None
        self._server = server
        # Uvicorn's own loop: it refreshes the `date` header every second and
        # returns once `should_exit` is set.
        self._ticker = asyncio.create_task(server.main_loop(), name="cluster-api-origin-loop")

    async def async_close(self) -> None:
        server, ticker = self._server, self._ticker
        self._server = self._ticker = None
        if server is None:
            return
        self._app.closed = True
        server.should_exit = True
        # Close the listening sockets first, so that nothing is accepted after
        # readiness reports no certificate; then wait for the ticker; then ask
        # each connection to close (an idle one at once, a busy one after its
        # request).
        for listening in server.servers:
            listening.close()
        if ticker is not None:
            await ticker
        for connection in list(server.server_state.connections):
            connection.shutdown()
        # Every request in flight is one of these tasks.
        while server.server_state.tasks:
            await asyncio.sleep(0.05)
        loop = asyncio.get_running_loop()
        deadline = loop.time() + ORIGIN_TLS_CLOSE_GRACE_SECONDS
        while server.server_state.connections and loop.time() < deadline:
            await asyncio.sleep(0.05)
        _LOG.info(
            f"origin listener closed; {len(server.server_state.connections)} "
            "connection(s) still closing"
        )


class _DrainingServer(uvicorn.Server):
    """`uvicorn.Server` that runs the app's drain hooks first when it shuts down.

    With an origin watcher, it starts the watcher once its own listener is up,
    and at shutdown stops it (closing and draining the origin listener) after
    the drain hooks and before closing its own listener: one drain for both.
    """

    def __init__(
        self,
        config: uvicorn.Config,
        *,
        app: FastAPI,
        originWatcher: OriginTlsWatcher | None = None,
    ) -> None:
        super().__init__(config)
        self._app = app
        self._originWatcher = originWatcher

    async def startup(self, sockets: list[Any] | None = None) -> None:
        await super().startup(sockets=sockets)
        if self._originWatcher is not None and self.started and not self.should_exit:
            await self._originWatcher.async_start()

    async def shutdown(self, sockets: list[Any] | None = None) -> None:
        await async_runDrainHooks(self._app)
        if self._originWatcher is not None:
            await self._originWatcher.async_stop()
        await super().shutdown(sockets=sockets)


async def async_runServer(
    app: FastAPI,
    bindTarget: NetTarget,
    *,
    shutdownEvent: asyncio.Event | None = None,
) -> None:
    """Serve `app` until `shutdownEvent` is set (or uvicorn exits on a signal).

    The origin listener runs when the app's configuration (`app.state.config`,
    which `createApp` sets) names an `origin_bind`.
    """
    config: ClusterApiConfig = app.state.config
    originWatcher: OriginTlsWatcher | None = None
    if config.origin_bind:
        originWatcher = OriginTlsWatcher(
            secretDir=config.origin_secret_dir,
            reloadSeconds=config.origin_reload_seconds,
            listener=_OriginListener(app, parseOriginBindTarget(config.origin_bind)),
        )
        registerOriginStatus(app, originWatcher.status)
    server = _DrainingServer(
        buildInternalUvicornConfig(app, buildUvicornBindArgs(bindTarget)),
        app=app,
        originWatcher=originWatcher,
    )
    watcher: asyncio.Task | None = None
    try:
        if shutdownEvent is not None:

            async def _async_stopOnShutdown() -> None:
                await shutdownEvent.wait()
                server.should_exit = True

            watcher = asyncio.create_task(_async_stopOnShutdown(), name="cluster-api-shutdown")
        await server.serve()
    finally:
        if watcher is not None:
            watcher.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await watcher


def main(argv: list[str] | None = None) -> None:
    # JSON on stdout: the platform log agent keeps every structured attribute
    # of the access record as its own field.
    lumesof_logging.configureServiceLogging(
        jsonToStdout=True,
        serviceName="cluster-api",
        serviceInstanceId=f"cluster-api:{os.getpid()}",
    )
    bindTarget, config = parseArguments(argv)
    _LOG.info(f"cluster-api starting for cluster {config.cluster_id}")
    try:
        app = createApp(config)
    except ValueError as exc:
        # A CTS base URL the client refuses (not https://, loopback http:// or
        # unix:///): refused before anything binds.
        raise SystemExit(f"invalid configuration: {exc}") from exc
    asyncio.run(async_runServer(app, bindTarget))


if __name__ == "__main__":
    main()
