"""The gateway served by real uvicorn on a UDS, and an httpx client to it.

`ClusterApiServer` runs `cluster_api_main.async_runServer` -- the binary's own
serving path -- in-process on a socket in a fresh temporary directory, and
waits until `/livez` answers. A test may add routes to `app` before
`async_start`; nothing else about the app is replaced.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import os
import tempfile
import uuid

from fastapi import FastAPI
import httpx

from lumecode.base.python.net.target_parser import NetTarget
from lumecode.actgraph.runtime.v1.cluster_api.app import createApp
from lumecode.actgraph.runtime.v1.cluster_api.cluster_api_main import async_runServer
from lumecode.actgraph.runtime.v1.cluster_api.config import ClusterApiConfig

__all__ = ["ORIGIN", "ClusterApiServer", "RecordedBodies", "buildConfig"]

#: Any origin will do over UDS: the socket decides where the request goes.
ORIGIN = "http://cluster-api.invalid"
_STARTUP_TIMEOUT_S = 30.0
#: Every request through the harness client: well past any gated deadline a test sets.
HTTP_CLIENT_TIMEOUT_SECONDS = 120.0


def buildConfig(
    *,
    clusterId: uuid.UUID | None = None,
    minSdkVersion: str = "0",
    readinessCheckTimeoutSeconds: float = 2.0,
    flowServerTarget: str = "unix:///nonexistent/flow-server.sock",
    opnetManagerTarget: str = "unix:///nonexistent/opnet-manager.sock",
    appResolutionCacheEntries: int = 10000,
    appResolutionTtlSeconds: float = 30.0,
    maxRequestBodyBytes: int = 64 * 1024 * 1024,
    serviceIdentityAuthority: str = "fake",
    ctsBaseUrl: str = "",
    ctsIssuer: str = "",
    allowedOrigins: tuple[str, ...] = (),
    controlNamespace: str = "",
) -> ClusterApiConfig:
    """A configuration as `cluster_api_main.parseArguments` builds one.

    The default Flow Server and OpNet Manager targets name no socket: a test
    that reaches either passes the target of one it started. The default
    authority is `fake`, whose protected routes are open (design §10.2): the
    suites that are not about the reusable capability drive the routes bare.
    `capability_routes_test` drives a `lumesof` gateway, which needs
    `ctsIssuer`, the `LUMESOF_CTS_ISSUER` its tokens carry.
    """
    return ClusterApiConfig(
        cluster_id=clusterId if clusterId is not None else uuid.uuid4(),
        flow_server_target=flowServerTarget,
        config_query_target="unix:///nonexistent/config-query.sock",
        opnet_manager_target=opnetManagerTarget,
        min_sdk_version=minSdkVersion,
        readiness_check_timeout_seconds=readinessCheckTimeoutSeconds,
        app_resolution_cache_entries=appResolutionCacheEntries,
        app_resolution_ttl_seconds=appResolutionTtlSeconds,
        max_request_body_bytes=maxRequestBodyBytes,
        service_identity_authority=serviceIdentityAuthority,
        cts_base_url=ctsBaseUrl,
        cts_issuer=ctsIssuer,
        allowed_origins=allowedOrigins,
        control_namespace=controlNamespace,
    )


class ClusterApiServer:
    def __init__(self, config: ClusterApiConfig, app: FastAPI | None = None) -> None:
        self.config = config
        self.app = app if app is not None else createApp(config)
        self.socketPath = ""
        self.http: httpx.AsyncClient | None = None
        self._tempDir: tempfile.TemporaryDirectory | None = None
        self._shutdown: asyncio.Event | None = None
        self._task: asyncio.Task | None = None

    async def async_start(self) -> httpx.AsyncClient:
        self._tempDir = tempfile.TemporaryDirectory(prefix="cluster-api-", dir="/tmp")
        self.socketPath = os.path.join(self._tempDir.name, "cluster-api.sock")
        self._shutdown = asyncio.Event()
        self._task = asyncio.create_task(
            async_runServer(
                self.app,
                NetTarget.parseTarget(f"unix://{self.socketPath}"),
                shutdownEvent=self._shutdown,
            )
        )
        # httpx's 5 s default timed out a job start on a loaded CI runner
        # (run 44469513399); every request a test sends through this client
        # gets the same generous bound the tests' own calls use.
        self.http = httpx.AsyncClient(
            transport=httpx.AsyncHTTPTransport(uds=self.socketPath),
            base_url=ORIGIN,
            timeout=HTTP_CLIENT_TIMEOUT_SECONDS,
        )
        deadline = asyncio.get_running_loop().time() + _STARTUP_TIMEOUT_S
        while True:
            if self._task.done():
                self._task.result()
                raise RuntimeError("cluster-api exited during startup")
            if os.path.exists(self.socketPath):
                with contextlib.suppress(httpx.TransportError):
                    if (await self.http.get("/livez")).status_code == 200:
                        return self.http
            if asyncio.get_running_loop().time() > deadline:
                raise TimeoutError("cluster-api never answered /livez")
            await asyncio.sleep(0.02)

    async def async_stop(self) -> None:
        if self.http is not None:
            await self.http.aclose()
            self.http = None
        if self._shutdown is not None:
            self._shutdown.set()
        if self._task is not None and not self._task.done():
            with contextlib.suppress(asyncio.CancelledError):
                await asyncio.wait_for(self._task, timeout=30)
        self._task = None
        if self._tempDir is not None:
            self._tempDir.cleanup()
            self._tempDir = None


class RecordedBodies:
    """The gateway app's own ASGI stack, recording each request's path and JSON body as it arrives.

    It wraps the real app's built middleware stack, so every request is
    still served by the real gateway; the test reads what its client sent.
    """

    def __init__(self, gateway: "ClusterApiServer") -> None:
        self.bodies: list[tuple[str, dict]] = []
        self._inner = gateway.app.middleware_stack
        assert self._inner is not None, "the gateway has not served a request yet"
        gateway.app.middleware_stack = self

    async def __call__(self, scope, receive, send) -> None:
        if scope["type"] != "http":
            await self._inner(scope, receive, send)
            return
        chunks: list[bytes] = []

        async def async_recordingReceive():
            message = await receive()
            if message["type"] == "http.request":
                chunks.append(message.get("body", b""))
                if not message.get("more_body", False) and scope["method"] == "POST":
                    self.bodies.append((scope["path"], json.loads(b"".join(chunks) or b"{}")))
            return message

        await self._inner(scope, async_recordingReceive, send)
