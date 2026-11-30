"""The managed cluster API gateway's FastAPI application (design §8, §9).

These routes answer, and nothing else -- no OpenAPI or docs routes:

- `GET /livez`: process health, `{"status": "ok"}`;
- `GET /readyz`: `{"status": "ready"}` when every check in
  `app.state.readiness_checks` passes, else `503 UNAVAILABLE` (retryable).
  Each check runs under `config.readiness_check_timeout_seconds`; one still
  running then fails, so a hung dependency cannot hang the probe.
  The Flow adapter registers that Flow Server answers; later adapters
  register theirs with `registerReadinessCheck`. The inject adapter registers
  none: OpNet Manager is not needed to list, get or submit, so an OpNet
  outage fails injects (503) without taking the gateway out of its Service.
  The answer never says which check failed (§8). When the binary runs the
  public origin listener (`cluster_api_main --origin-bind`), a ready answer
  also carries `origin`: `serving` or `no-certificate`, from the provider
  `registerOriginStatus` installed. It is informational only and never
  fails the probe: readiness stays about Flow Server, so the in-cluster
  path keeps working on a private cluster (§7);
- `GET /v1/info`: the API version, this cluster's ID and the minimum SDK
  version;
- `GET /v1/podhealth`: the control namespace's pods grouped by `app`
  (`pod_health.py`), read through the Kubernetes API with the gateway's own
  ServiceAccount; it needs `cluster.read`;
- the job routes (`jobs_routes.py`), through one `FlowAdapter` over one
  `FlowServerClient` built from the configuration; for the data-plane routes,
  one `AppResolver` (`app_resolver.py`) over that Flow adapter, resolving an
  app id to its job; for async inject, one `InjectAdapter` over one OpNet
  Manager channel built at startup; and for sync invoke, one `SyncAdapter`
  (`sync_adapter.py`) owning a substrate session per running synchronous job.

List, get, start, cancel, delete and `GET /v1/podhealth` require the reusable
cluster capability through one `CapabilityGate` (`capability_gate.py`, design
§10.2): `jobs.read`, `jobs.cancel` and `cluster.read`, verified against the
CTS keys on a `lumesof` cluster and open on a `fake` one. Submit keeps its
presence check; invoke and inject read no capability.

When `config.allowed_origins` is set, Starlette's `CORSMiddleware` answers
CORS for exactly those origins (design §9, "Browser access"): methods `GET`,
`POST` and `OPTIONS`; request headers `X-Lumesof-Capability-Token`,
`Content-Type`, `X-Lumesof-Timeout-Ms` and `ActGraph-SDK-Version`;
`X-Request-Id` exposed; no credentials. It is the outermost middleware, so a
preflight is answered before the request context, the body cap or any route
dependency sees it, and every answer the app gives, errors included, carries
the CORS headers. Unset, no CORS header is ever sent.

The app's lifespan starts the capability key loop and the sync adapter's
sweeper and, at shutdown, drains
and closes the sync sessions, then closes the Flow adapter
(`FlowAdapter.async_close`, so a mutating Flow Server call still in flight
gets its grace period before it is cancelled), the inject adapter's
channel, the pod reader and the capability gate's key loop and CTS client.
The sync drain is also registered as a *drain hook*
(`registerDrainHook`): `cluster_api_main.async_runServer` runs those before
uvicorn waits on open connections, because uvicorn runs the lifespan's
shutdown only after every open request has answered, and an invoke waiting on
its call would otherwise hold shutdown for its whole deadline with no drain
bound. The lifespan's own call is then a no-op; it remains for an app served
some other way.

A request that arrived on the public origin listener is rate limited per
source IP (`rate_limit.py`, design §9 "Origin limits"): over
`config.origin_rate_per_ip` (up to `config.origin_rate_burst` at once) it is
answered 429 `RESOURCE_EXHAUSTED`, retryable, with `Retry-After`, before
routing and before its body is read; a rate of 0 limits nothing, and the
in-cluster listener is never limited. The limiter runs inside the request
context, so the 429 carries `X-Request-Id`, its access record and the CORS
headers; a CORS preflight is answered outside it.

Every request is held at most `requestHoldSeconds` (`REQUEST_HOLD_SECONDS`,
90 s; design §9 "Request ceiling"; `jobs_routes.py`).

Every error is §9's envelope (`errors.py`); every response carries
`X-Request-Id` and is logged once with the §15 allowlist, and every request
body is capped at `config.max_request_body_bytes` before a route reads it
(`request_context.py`). Every `/v1` route checks `ActGraph-SDK-Version`
(`sdk_version.py`) through an app-wide dependency, so a route a later PR adds
under `/v1` is checked without opting in; `/livez` and `/readyz` never are.
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Awaitable, Callable
import contextlib
import time

from fastapi import Depends, FastAPI, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse

from lumecode.base.python.logging import lumesof_logging
from lumecode.base.python.net.grpc_tls import buildChannelForTarget
from lumecode.iam.job_capability_tokens.contract import CLUSTER_READ
from lumecode.actgraph.runtime.v1.cluster_api.app_resolver import AppResolver
from lumecode.actgraph.runtime.v1.cluster_api.capability_gate import (
    CAPABILITY_TOKEN_HEADER,
    buildCapabilityGate,
)
from lumecode.actgraph.runtime.v1.cluster_api.config import ClusterApiConfig
from lumecode.actgraph.runtime.v1.cluster_api.deadlines import (
    REQUEST_HOLD_SECONDS,
    SHARED_READ_SECONDS,
)
from lumecode.actgraph.runtime.v1.cluster_api.errors import ApiError, installErrorHandlers
from lumecode.actgraph.runtime.v1.cluster_api.flow_adapter import (
    DEFAULT_CLOSE_GRACE_SECONDS,
    FlowAdapter,
)
from lumecode.actgraph.runtime.v1.cluster_api.inject_adapter import InjectAdapter
from lumecode.actgraph.runtime.v1.cluster_api.jobs_routes import (
    TIMEOUT_HEADER,
    installJobRoutes,
)
from lumecode.actgraph.runtime.v1.cluster_api.pod_health import (
    PODHEALTH_PATH,
    KubernetesPodReader,
    PodReaderHolder,
    async_readPodHealth,
)
from lumecode.actgraph.runtime.v1.cluster_api.rate_limit import (
    OriginRateLimitMiddleware,
    PerSourceRateLimiter,
)
from lumecode.actgraph.runtime.v1.cluster_api.request_context import (
    REQUEST_ID_HEADER,
    RequestContextMiddleware,
    routeTemplate,
)
from lumecode.actgraph.runtime.v1.cluster_api.sdk_version import (
    SDK_VERSION_HEADER,
    checkSdkVersion,
    parseMinimumSdkVersion,
)
from lumecode.actgraph.runtime.v1.cluster_api.sync_adapter import (
    DEFAULT_SWEEP_INTERVAL_SECONDS,
    SessionFactory,
    SyncAdapter,
)
from lumecode.actgraph.runtime.v1.flow_server.flow_server_client import FlowServerClient
from lumecode.actgraph.runtime.v1.opnet import opnet_controller_grpc

__all__ = [
    "API_VERSION",
    "CORS_ALLOWED_HEADERS",
    "CORS_ALLOWED_METHODS",
    "INFO_PATH",
    "LIVEZ_PATH",
    "READYZ_PATH",
    "V1_PREFIX",
    "DrainHook",
    "ReadinessCheck",
    "async_runDrainHooks",
    "buildAppResolver",
    "buildFlowAdapter",
    "buildInjectAdapter",
    "buildSyncAdapter",
    "createApp",
    "registerDrainHook",
    "registerOriginStatus",
    "registerReadinessCheck",
]

API_VERSION = "v1"
V1_PREFIX = "/v1/"
LIVEZ_PATH = "/livez"
READYZ_PATH = "/readyz"
INFO_PATH = "/v1/info"

#: What `CORSMiddleware` allows when `config.allowed_origins` is set (design §9).
CORS_ALLOWED_METHODS = ("GET", "POST", "OPTIONS")
CORS_ALLOWED_HEADERS = (
    CAPABILITY_TOKEN_HEADER,
    "Content-Type",
    TIMEOUT_HEADER,
    SDK_VERSION_HEADER,
)

#: A readiness check passes by returning True; False or an exception fails it.
ReadinessCheck = Callable[[], Awaitable[bool]]
#: Run once at shutdown, before the server waits on open connections.
DrainHook = Callable[[], Awaitable[None]]
#: The origin listener's state for `/readyz`: `serving` or `no-certificate`.
OriginStatus = Callable[[], str]

_LOG = lumesof_logging.getLogger(__name__)

#: FastAPI's own OpenTelemetry instrumentation switches itself on as soon as a
#: global tracer, meter or logger provider exists, and records `url.path`,
#: `url.query`, validation failures and exception messages: everything §15
#: keeps out. `RequestContextMiddleware`'s span is the gateway's only one.
_NATIVE_TELEMETRY_OFF = {
    "tracing": False,
    "metrics": False,
    "logs": False,
    "operation_spans": False,
    "auto_configure": False,
}


def registerReadinessCheck(app: FastAPI, check: ReadinessCheck) -> None:
    app.state.readiness_checks.append(check)


def registerDrainHook(app: FastAPI, hook: DrainHook) -> None:
    app.state.drain_hooks.append(hook)


def registerOriginStatus(app: FastAPI, status: OriginStatus) -> None:
    app.state.origin_status = status


async def async_runDrainHooks(app: FastAPI) -> None:
    """Run every drain hook, in order; one that raises is logged and the rest still run."""
    for hook in list(getattr(app.state, "drain_hooks", ())):
        try:
            await hook()
        except Exception:
            _LOG.exception("a shutdown drain hook raised")


def buildFlowAdapter(
    config: ClusterApiConfig, *, closeGraceSeconds: float = DEFAULT_CLOSE_GRACE_SECONDS
) -> FlowAdapter:
    """The gateway's one Flow adapter, over one `FlowServerClient`."""
    return FlowAdapter(
        client=FlowServerClient(
            target=config.flow_server_target,
            caCertPath=config.flow_server_ca_cert_path,
        ),
        clusterId=config.cluster_id,
        closeGraceSeconds=closeGraceSeconds,
    )


def buildAppResolver(
    config: ClusterApiConfig,
    flowAdapter: FlowAdapter,
    *,
    clock: Callable[[], float] = time.monotonic,
    readSeconds: float = SHARED_READ_SECONDS,
) -> AppResolver:
    """The gateway's one app resolver.

    `clock` times its cache's TTL; `readSeconds` bounds each shared resolution
    read (the gateway's bound, no caller's deadline).
    """
    return AppResolver(
        flowAdapter=flowAdapter,
        ttlSeconds=config.app_resolution_ttl_seconds,
        maxEntries=config.app_resolution_cache_entries,
        clock=clock,
        readSeconds=readSeconds,
    )


def buildInjectAdapter(
    config: ClusterApiConfig,
    *,
    opnetTimeoutSeconds: float | None = None,
) -> InjectAdapter:
    """The gateway's one inject adapter, over one OpNet Manager channel.

    `opnetTimeoutSeconds`, a test seam, further bounds each
    `InjectMessageIntoLink`; None (the binary's) leaves it to the caller's
    deadline and the request ceiling.

    The channel connects on first use, so a gateway whose OpNet Manager is
    down still starts and serves everything but inject.
    """
    channel = buildChannelForTarget(
        config.opnet_manager_target, caCertPath=config.opnet_manager_ca_cert_path
    )
    return InjectAdapter(
        opnetStub=opnet_controller_grpc.OpNetManagerServiceStub(channel),
        opnetChannel=channel,
        clusterId=config.cluster_id,
        opnetTimeoutSeconds=opnetTimeoutSeconds,
    )


def buildSyncAdapter(
    config: ClusterApiConfig,
    flowAdapter: FlowAdapter,
    *,
    sweepIntervalSeconds: float = DEFAULT_SWEEP_INTERVAL_SECONDS,
    sessionFactory: SessionFactory | None = None,
    clock: Callable[[], float] = time.monotonic,
) -> SyncAdapter:
    """The gateway's one sync adapter; its sessions are built on first invoke.

    `clock` times session activity for the idle bound; the binary keeps
    `time.monotonic`.

    The sessions dial Flow Server and Config Query, and the substrate targets
    Config Query names, all trusting the Flow Server CA: the cluster's one
    internal CA signs every one of them.
    """
    return SyncAdapter(
        flowAdapter=flowAdapter,
        flowServerTarget=config.flow_server_target,
        configQueryTarget=config.config_query_target,
        caCertPath=config.flow_server_ca_cert_path,
        maxSessions=config.max_sync_sessions,
        idleSeconds=config.sync_session_idle_seconds,
        maxInFlight=config.max_inflight_invokes,
        maxInFlightPerJob=config.max_inflight_invokes_per_job,
        drainSeconds=config.sync_drain_seconds,
        sweepIntervalSeconds=sweepIntervalSeconds,
        sessionFactory=sessionFactory,
        clock=clock,
    )


def createApp(
    config: ClusterApiConfig,
    *,
    flowCloseGraceSeconds: float = DEFAULT_CLOSE_GRACE_SECONDS,
    opnetInjectTimeoutSeconds: float | None = None,
    syncSweepIntervalSeconds: float = DEFAULT_SWEEP_INTERVAL_SECONDS,
    syncSessionFactory: SessionFactory | None = None,
    appResolutionClock: Callable[[], float] = time.monotonic,
    appResolutionReadSeconds: float = SHARED_READ_SECONDS,
    podReaderFactory: Callable[[], KubernetesPodReader] | None = None,
    requestHoldSeconds: float = REQUEST_HOLD_SECONDS,
    originRateClock: Callable[[], float] = time.monotonic,
) -> FastAPI:
    """The gateway for `config`; `ValueError` if its minimum SDK version is not PEP 440.

    `flowCloseGraceSeconds` is how long shutdown waits for a mutating Flow
    Server call still in flight, `opnetInjectTimeoutSeconds` further bounds
    each OpNet Manager `InjectMessageIntoLink` (None, the binary's: only the
    caller's deadline and the request ceiling), `syncSweepIntervalSeconds` is how
    often idle and ended sync sessions are swept, and `syncSessionFactory`
    builds a sync session (`OpNetSubstrateSyncClient`'s Flow Server and
    Config Query factory when None), `appResolutionClock` times the app
    resolution cache's TTL, and `appResolutionReadSeconds` bounds each shared
    app resolution read; `podReaderFactory` builds the Kubernetes pod reader
    on the first `GET /v1/podhealth` (`KubernetesPodReader.inCluster` when
    None); `requestHoldSeconds` is the request ceiling, and
    `originRateClock` times the origin rate limit's buckets; the binary keeps
    every default.
    The sync adapter is `app.state.sync_adapter`, the gate
    `app.state.capability_gate`.

    `ValueError` also when the configured service identity authority is not
    `lumesof` or `fake`, or a `lumesof` CTS base URL is refused.
    """
    minimumSdkVersion = parseMinimumSdkVersion(config.min_sdk_version)
    gate = buildCapabilityGate(
        serviceIdentityAuthority=config.service_identity_authority,
        clusterId=config.cluster_id,
        ctsBaseUrl=config.cts_base_url,
        ctsIssuer=config.cts_issuer,
    )
    podReaders = PodReaderHolder(
        podReaderFactory
        if podReaderFactory is not None
        else lambda: KubernetesPodReader.inCluster(namespace=config.control_namespace)
    )
    flowAdapter = buildFlowAdapter(config, closeGraceSeconds=flowCloseGraceSeconds)
    resolver = buildAppResolver(
        config,
        flowAdapter,
        clock=appResolutionClock,
        readSeconds=appResolutionReadSeconds,
    )
    injectAdapter = buildInjectAdapter(config, opnetTimeoutSeconds=opnetInjectTimeoutSeconds)
    syncAdapter = buildSyncAdapter(
        config,
        flowAdapter,
        sweepIntervalSeconds=syncSweepIntervalSeconds,
        sessionFactory=syncSessionFactory,
    )

    @contextlib.asynccontextmanager
    async def _async_lifespan(_app: FastAPI) -> AsyncIterator[None]:
        gate.start()
        syncAdapter.start()
        yield
        # Uvicorn runs this after it has stopped accepting and drained its
        # connections: a mutating Flow Server call a finished request left
        # running gets its grace period here. The sync drain normally ran
        # already, as a drain hook; then this is a no-op.
        try:
            await syncAdapter.async_drainAndClose()
        finally:
            try:
                await resolver.async_close()
                await flowAdapter.async_close()
            finally:
                try:
                    await injectAdapter.async_close()
                finally:
                    try:
                        await podReaders.async_close()
                    finally:
                        await gate.async_close()

    async def async_requireSupportedSdkVersion(request: Request) -> None:
        if routeTemplate(request.scope).startswith(V1_PREFIX):
            checkSdkVersion(request.headers.get(SDK_VERSION_HEADER), minimumSdkVersion)

    app = FastAPI(
        title="cluster-api",
        docs_url=None,
        redoc_url=None,
        openapi_url=None,
        # Starlette would answer a trailing-slash path with a body-less 307
        # instead of the envelope.
        redirect_slashes=False,
        dependencies=[Depends(async_requireSupportedSdkVersion)],
        telemetry=_NATIVE_TELEMETRY_OFF,
        lifespan=_async_lifespan,
    )
    app.state.config = config
    app.state.readiness_checks = []
    app.state.drain_hooks = []
    app.state.origin_status = None
    app.state.sync_adapter = syncAdapter
    app.state.capability_gate = gate
    # Before the first request: Starlette snapshots handlers and middleware then.
    installErrorHandlers(app)
    # Added before the request context, so inside it: the 429 gets the
    # request ID, the access record and (outermost) the CORS headers.
    app.add_middleware(
        OriginRateLimitMiddleware,
        limiter=(
            PerSourceRateLimiter(
                ratePerSecond=config.origin_rate_per_ip,
                burst=config.origin_rate_burst,
                clock=originRateClock,
            )
            if config.origin_rate_per_ip > 0
            else None
        ),
    )
    app.add_middleware(
        RequestContextMiddleware,
        clusterId=str(config.cluster_id),
        maxRequestBodyBytes=config.max_request_body_bytes,
    )
    if config.allowed_origins:
        # Added last, so outermost: Starlette wraps each added middleware
        # around the ones before it.
        app.add_middleware(
            CORSMiddleware,
            allow_origins=list(config.allowed_origins),
            allow_methods=list(CORS_ALLOWED_METHODS),
            allow_headers=list(CORS_ALLOWED_HEADERS),
            expose_headers=[REQUEST_ID_HEADER],
            allow_credentials=False,
        )

    @app.get(LIVEZ_PATH)
    async def async_livez() -> JSONResponse:
        return JSONResponse(status_code=200, content={"status": "ok"})

    @app.get(READYZ_PATH)
    async def async_readyz() -> JSONResponse:
        for check in list(app.state.readiness_checks):
            if not await _async_passes(check, config.readiness_check_timeout_seconds):
                raise ApiError(
                    code="UNAVAILABLE",
                    message="the cluster API is not ready",
                    http_status=503,
                    retryable=True,
                )
        content = {"status": "ready"}
        originStatus = app.state.origin_status
        if originStatus is not None:
            content["origin"] = originStatus()
        return JSONResponse(status_code=200, content=content)

    @app.get(INFO_PATH)
    async def async_info() -> JSONResponse:
        return JSONResponse(
            status_code=200,
            content={
                "api_version": API_VERSION,
                "cluster_id": str(config.cluster_id),
                "min_sdk_version": config.min_sdk_version,
            },
        )

    @app.get(PODHEALTH_PATH, dependencies=[Depends(gate.requireAction(CLUSTER_READ))])
    async def async_podHealth() -> JSONResponse:
        return JSONResponse(
            status_code=200, content=await async_readPodHealth(podReaders, config.cluster_id)
        )

    installJobRoutes(
        app,
        flowAdapter,
        injectAdapter,
        syncAdapter,
        resolver,
        gate,
        requestHoldSeconds=requestHoldSeconds,
    )
    registerReadinessCheck(app, flowAdapter.async_isReachable)
    registerDrainHook(app, syncAdapter.async_drainAndClose)

    return app


async def _async_passes(check: ReadinessCheck, timeoutSeconds: float) -> bool:
    name = getattr(check, "__qualname__", type(check).__name__)
    try:
        passed = await asyncio.wait_for(check(), timeout=timeoutSeconds)
    except TimeoutError:
        _LOG.warning(
            f"readiness check {name} timed out after {timeoutSeconds}s",
            attrs={"readiness_check": name},
        )
        return False
    except Exception:
        _LOG.exception(f"readiness check {name} raised", attrs={"readiness_check": name})
        return False
    if passed is not True:
        _LOG.warning(f"readiness check {name} failed", attrs={"readiness_check": name})
        return False
    return True
