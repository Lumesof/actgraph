"""How lumectl reaches a cluster: its cluster API, through the ActGraph SDK.

Every `jobs` command and `requests submit-sync` talk to one
cluster API base URL (managed cluster API boundary design §14) with the SDK's
`lumesof.actgraph.Client`. Every request is the SDK's -- lumectl adds only the
`httpx` client it sends them with, which has no client-wide timeout and, for a
`unix:///` URL, a Unix-socket transport, and, for a `lumesof` cluster, the
reusable cluster capability's source (`RuntimeConfig.capabilityTokenProvider`)
-- and lumectl dials no Flow Server, Config Query or substrate target. (`jobs
logs` also runs kubectl.)

The URL is the profile's `clusterApiUrl` (`--cluster-api-url`, else
`$LUMECTL_CLUSTER_API_URL`):

- `https://...` or `http://...`: the cluster API's base URL -- for a managed
  cluster the URL Cluster Manager returns (`lumectl clusters list`), for a
  local one the URL of a port-forward to the `cluster-api` Service. A managed
  cluster named with `--cluster` whose URL Cluster Manager leaves empty
  (private, or in an environment that publishes no origins) has none: the
  command fails naming it.

A direct cluster named with `--cluster` and no URL flag or variable has no
URL: `runClusterApiCommand` forwards a free local port to its gateway for as
long as the command runs (`core/gateway_tunnel.py`) and uses that.
- `unix:///<socket>`: a gateway listening on a Unix socket on this host, as its
  `--bind` allows; requests go over the socket.

The SDK is imported when a command first needs it, not when lumectl starts:
`lumectl clusters ...` never talks to a cluster API and does not load it.
"""

from __future__ import annotations

import asyncio
import dataclasses
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import TYPE_CHECKING, NoReturn, TypeVar
from urllib.parse import urlsplit

from lumecode.base.python.net.target_parser import NetTarget
from lumecode.actgraph.cluster.models import (
    CLUSTER_API_LOCAL_PORT,
    CLUSTER_API_SERVICE_NAME,
    CLUSTER_API_SERVICE_PORT,
)
from lumecode.actgraph.lumectl.auth.private_access_tls import privateAccessSslContext
from lumecode.actgraph.lumectl.core.cluster_manager_client import PROVIDER_LUMESOF
from lumecode.actgraph.lumectl.core.errors import ErrorType, LumeCliError, makeError
from lumecode.actgraph.lumectl.core.profiles import CLUSTER_API_URL_ENV_VAR
from lumecode.actgraph.lumectl.core.types import CommandResponse, RuntimeConfig

if TYPE_CHECKING:
    from lumesof.actgraph import Client

CLUSTER_API_URL_FLAG = "--cluster-api-url"
#: The origin requests carry over a Unix socket: the socket decides where they
#: go, and the gateway serves any host.
_UDS_ORIGIN = "http://localhost"
#: `ProfileConfig.clusterLabel` of a managed cluster named with `--cluster`
#: (`core/profiles.py`: `<provider>:<name>`).
_MANAGED_LABEL_PREFIX = f"{PROVIDER_LUMESOF}:"
_MANAGED_LIST_COMMAND = "lumectl clusters list"


@dataclass(frozen=True)
class ClusterApiEndpoint:
    """Where requests go: an HTTP base URL, over a Unix socket when one is set."""

    baseUrl: str
    socketPath: str | None = None


def _localGuidance(namespace: str) -> str:
    return (
        f"For a cluster lumectl created (local, gke, kubeconfig), name it with --cluster "
        f"<name>: lumectl forwards its gateway itself. Otherwise port-forward the gateway "
        f"(kubectl -n {namespace} "
        f"port-forward svc/{CLUSTER_API_SERVICE_NAME} "
        f"{CLUSTER_API_LOCAL_PORT}:{CLUSTER_API_SERVICE_PORT}) "
        f"and pass {CLUSTER_API_URL_FLAG} http://127.0.0.1:{CLUSTER_API_LOCAL_PORT}."
    )


def resolveClusterApiEndpoint(runtimeConfig: RuntimeConfig) -> ClusterApiEndpoint:
    """The endpoint the profile names, or a configuration error saying what to pass.

    Raises:
        LumeCliError: (`config.error`) when a retired direct-target flag was
            given, when no cluster API URL was given, or when the URL is not an
            `http(s)://` URL or a `unix:///` socket.
    """
    profile = runtimeConfig.profile
    if profile.retiredTargetFlags:
        flags = ", ".join(profile.retiredTargetFlags)
        verb = "selects" if len(profile.retiredTargetFlags) == 1 else "select"
        raise makeError(
            ErrorType.config,
            message=(
                f"{flags} no longer {verb} a cluster: lumectl reaches a cluster's jobs "
                f"only through its cluster API and dials no Flow Server or Config Query "
                f"target. Pass {CLUSTER_API_URL_FLAG} (or set {CLUSTER_API_URL_ENV_VAR}) "
                f"instead. {_localGuidance(profile.namespace)}"
            ),
            details={"retiredFlags": list(profile.retiredTargetFlags), "flag": CLUSTER_API_URL_FLAG},
        )

    url = profile.clusterApiUrl.strip()
    if not url and profile.clusterLabel.startswith(_MANAGED_LABEL_PREFIX):
        # A managed cluster Cluster Manager answered with no URL.
        clusterName = profile.clusterLabel[len(_MANAGED_LABEL_PREFIX):]
        raise makeError(
            ErrorType.config,
            message=(
                f"Cluster {clusterName} has no cluster API URL: it is private or not reachable. "
                f"`{_MANAGED_LIST_COMMAND}` shows each cluster's URL."
            ),
            details={"cluster": clusterName, "clusterId": profile.clusterId},
        )
    if not url:
        raise makeError(
            ErrorType.config,
            message=(
                f"No cluster API URL: pass {CLUSTER_API_URL_FLAG} (or set "
                f"{CLUSTER_API_URL_ENV_VAR}). A managed cluster's is the URL Cluster "
                f"Manager returns (`{_MANAGED_LIST_COMMAND}`). {_localGuidance(profile.namespace)}"
            ),
            details={"flag": CLUSTER_API_URL_FLAG, "envVar": CLUSTER_API_URL_ENV_VAR},
        )

    parts = urlsplit(url)
    scheme = parts.scheme.lower()
    if scheme in ("http", "https") and parts.netloc:
        return ClusterApiEndpoint(baseUrl=url.rstrip("/"))
    if scheme == "unix":
        try:
            socketPath = NetTarget.parseTarget(url).getPath()
        except ValueError as exc:
            raise makeError(
                ErrorType.config,
                message=f"Invalid {CLUSTER_API_URL_FLAG} '{url}': {exc}",
                details={"flag": CLUSTER_API_URL_FLAG, "value": url},
            ) from exc
        if not socketPath:
            raise makeError(
                ErrorType.config,
                message=f"Invalid {CLUSTER_API_URL_FLAG} '{url}': name the socket, unix:///<path>.",
                details={"flag": CLUSTER_API_URL_FLAG, "value": url},
            )
        return ClusterApiEndpoint(baseUrl=_UDS_ORIGIN, socketPath=socketPath)
    raise makeError(
        ErrorType.config,
        message=(
            f"Invalid {CLUSTER_API_URL_FLAG} '{url}': pass the cluster API's http:// or "
            f"https:// base URL, or unix:///<socket> for a gateway on this host. Flow "
            f"Server and Config Query targets are not cluster API URLs."
        ),
        details={"flag": CLUSTER_API_URL_FLAG, "value": url},
    )


#: The error id for a request that was sent and not answered: unlike an
#: unreachable cluster API, it may have been applied.
OUTCOME_UNKNOWN_ERROR_CODE = "dependency.outcome_unknown"
#: What a command with no more specific advice says about such a request.
DEFAULT_OUTCOME_UNKNOWN_MESSAGE = "the request was sent and not answered; its outcome is unknown"
#: HTTP statuses that, answering a mutating request, say it ran out of time
#: past the point of sending: the gateway's own 504 `DEADLINE_EXCEEDED`, or a
#: proxy's 502/504 between lumectl and the gateway.
_AFTER_SEND_TIMEOUT_STATUSES = (502, 504)
_DEADLINE_EXCEEDED = "DEADLINE_EXCEEDED"
#: The SDK's code for a request it could not send (boundary design §14).
_CLUSTER_NOT_REACHABLE = "CLUSTER_NOT_REACHABLE"

_T = TypeVar("_T")


class _MutatingRequestFailure(Exception):
    """A command's mutating request failed; `cause` is what the SDK raised."""

    def __init__(self, cause: BaseException) -> None:
        super().__init__(str(cause))
        self.cause = cause


async def async_sendMutatingRequest(request: Awaitable[_T]) -> _T:
    """Await the request that changes the cluster -- a submit, start, cancel, delete, invoke or inject.

    A command marks the one request that may change something with this, so
    that its failure is reported as what it is: a request that may have been
    applied is never called unavailable or retryable, and the command's own
    outcome-unknown advice speaks only of that request, never of a read made
    before it.
    """
    from lumesof.actgraph import ClusterApiError

    try:
        return await request
    except ClusterApiError as exc:
        raise _MutatingRequestFailure(exc) from exc


async def _async_runWithClient(
    endpoint: ClusterApiEndpoint,
    invocation: Callable[["Client"], Awaitable[CommandResponse]],
    timeoutSeconds: float | None,
    capabilityTokenProvider: Callable[[str], Awaitable[str | None]] | None = None,
) -> CommandResponse:
    import httpx
    from lumesof.actgraph import Client

    # No client-wide bound (`timeout=None`): the SDK bounds each lifecycle
    # request itself, by `--request-timeout` when given and always by the
    # cluster API's 90 s request ceiling, plus its margin. Invoke and inject
    # carry their own deadline (`timeoutMs`).
    context = privateAccessSslContext(httpx.create_ssl_context)
    # Idle pooled connections are dropped well before the cluster API closes
    # them (its keep-alive is 75 s), so no request goes out on a closing one.
    limits = httpx.Limits(
        max_connections=100, max_keepalive_connections=20, keepalive_expiry=30.0
    )
    transport = (
        httpx.AsyncHTTPTransport(uds=endpoint.socketPath, verify=context, limits=limits)
        if endpoint.socketPath is not None
        else None
    )
    httpClient = httpx.AsyncClient(
        transport=transport, verify=context, timeout=None, limits=limits
    )
    client = Client(
        endpoint.baseUrl,
        http_client=httpClient,
        timeout_seconds=timeoutSeconds,
        capability_token_provider=capabilityTokenProvider,
    )
    try:
        return await invocation(client)
    finally:
        await client.async_close()
        await httpClient.aclose()


def _clusterApiErrorDetails(exc) -> dict:
    return {
        "code": exc.code,
        "message": exc.message,
        "httpStatus": exc.status,
        "requestId": exc.request_id,
        "retryable": exc.retryable,
    }


def runClusterApiCommand(
    runtimeConfig: RuntimeConfig,
    invocation: Callable[["Client"], Awaitable[CommandResponse]],
    *,
    timeoutSeconds: float | None = None,
    outcomeUnknownMessage: str = DEFAULT_OUTCOME_UNKNOWN_MESSAGE,
) -> CommandResponse:
    """Run `invocation` with a `Client` for the profile's cluster API.

    `timeoutSeconds` is the command's `--request-timeout`: the SDK client's
    per-lifecycle-request deadline, sent as `X-Lumesof-Timeout-Ms` (None:
    the SDK's own, the cluster API's 90 s request ceiling); `outcomeUnknownMessage` is what this command tells the user
    about its mutating request -- the one `invocation` awaits through
    `async_sendMutatingRequest` -- when that request may have been applied.

    The SDK's failures become lumectl's error categories:

    - a cluster API that cannot be reached -- the SDK's `CLUSTER_NOT_REACHABLE`,
      nothing was sent -- is `dependency.error` (exit 12);
    - a request that was sent and not answered, which may have been applied,
      is `dependency.outcome_unknown` (exit 12, `details.retryable` false):
      a read the SDK sent and got no answer to (its `DEADLINE_EXCEEDED`,
      status 0), or -- for the mutating request -- an
      exchange the SDK says broke after sending or a server error from
      anything in front of the gateway (its `SyncCallOutcomeUnknownError`),
      or the gateway's 504 `DEADLINE_EXCEEDED`;
    - any other failure the cluster API or something in front of it says is
      retryable (a 503 `UNAVAILABLE`, a read's proxy 502/503/504) is
      `dependency.error` (exit 12);
    - any other refusal the cluster API answered (`ClusterApiError`), or a job
      it does not list, is `rpc.error` (exit 14);
    - a job of the other type is `precondition.error` (exit 15).
    """
    target = runtimeConfig.profile.gatewayTunnel
    if target is None:
        return _runWithEndpoint(
            runtimeConfig,
            invocation,
            timeoutSeconds=timeoutSeconds,
            outcomeUnknownMessage=outcomeUnknownMessage,
        )
    # A direct cluster `--cluster` named with no URL flag or variable: reached
    # through a port-forward this command opens and closes
    # (`core/gateway_tunnel.py`).
    from lumecode.actgraph.lumectl.core.gateway_tunnel import GatewayTunnel

    with GatewayTunnel(target) as url:
        forwarded = dataclasses.replace(
            runtimeConfig,
            profile=dataclasses.replace(runtimeConfig.profile, clusterApiUrl=url),
        )
        return _runWithEndpoint(
            forwarded,
            invocation,
            timeoutSeconds=timeoutSeconds,
            outcomeUnknownMessage=outcomeUnknownMessage,
        )


def _runWithEndpoint(
    runtimeConfig: RuntimeConfig,
    invocation: Callable[["Client"], Awaitable[CommandResponse]],
    *,
    timeoutSeconds: float | None,
    outcomeUnknownMessage: str,
) -> CommandResponse:
    endpoint = resolveClusterApiEndpoint(runtimeConfig)
    from lumesof.actgraph import (
        ClusterApiError,
        JobResolutionError,
        JobTypeMismatchError,
    )

    try:
        return asyncio.run(
            _async_runWithClient(
                endpoint,
                invocation,
                timeoutSeconds,
                capabilityTokenProvider=runtimeConfig.capabilityTokenProvider,
            )
        )
    except (
        _MutatingRequestFailure,
        ClusterApiError,
        JobResolutionError,
        JobTypeMismatchError,
    ) as exc:
        _raiseAsCommandError(
            exc, runtimeConfig=runtimeConfig, outcomeUnknownMessage=outcomeUnknownMessage
        )


async def async_awaitAsCommand(
    runtimeConfig: RuntimeConfig,
    request: Awaitable[_T],
    *,
    outcomeUnknownMessage: str = DEFAULT_OUTCOME_UNKNOWN_MESSAGE,
) -> _T:
    """Await `request` inside an invocation; its failure becomes the `LumeCliError` `runClusterApiCommand` raises.

    For an invocation that makes several independent calls on one `Client`
    (`requests submit-sync --payloads-file`): each call's failure is reported
    as that call alone would have been, and the others go on.

    Raises:
        LumeCliError: the error, and exit code, `runClusterApiCommand` would
            have raised had `request` been its invocation's only call.
    """
    from lumesof.actgraph import (
        ClusterApiError,
        JobResolutionError,
        JobTypeMismatchError,
    )

    try:
        return await request
    except (
        _MutatingRequestFailure,
        ClusterApiError,
        JobResolutionError,
        JobTypeMismatchError,
    ) as exc:
        _raiseAsCommandError(
            exc, runtimeConfig=runtimeConfig, outcomeUnknownMessage=outcomeUnknownMessage
        )


def _raiseAsCommandError(
    exc: BaseException, *, runtimeConfig: RuntimeConfig, outcomeUnknownMessage: str
) -> NoReturn:
    if isinstance(exc, _MutatingRequestFailure):
        _raiseCommandError(
            exc.cause,
            runtimeConfig=runtimeConfig,
            mutating=True,
            outcomeUnknownMessage=outcomeUnknownMessage,
        )
    _raiseCommandError(
        exc,
        runtimeConfig=runtimeConfig,
        mutating=False,
        outcomeUnknownMessage=outcomeUnknownMessage,
    )


def _isOutcomeUnknown(exc: BaseException, *, mutating: bool) -> bool:
    from lumesof.actgraph import ClusterApiError, SyncCallOutcomeUnknownError

    if isinstance(exc, SyncCallOutcomeUnknownError):
        return True
    if isinstance(exc, ClusterApiError) and exc.code == _DEADLINE_EXCEEDED and exc.status == 0:
        # The SDK's own: a read sent and not answered.
        return True
    return (
        mutating
        and isinstance(exc, ClusterApiError)
        and (exc.code == _DEADLINE_EXCEEDED or exc.status in _AFTER_SEND_TIMEOUT_STATUSES)
    )


def _clusterApiTarget(runtimeConfig: RuntimeConfig) -> str:
    """How an error names the cluster API: `at <url>`, or `of <provider>:<name>` behind a forward.

    A forward's URL is a port that is gone once the command ends, so a
    tunnelled cluster is named by its record instead.
    """
    profile = runtimeConfig.profile
    if profile.gatewayTunnel is not None:
        label = profile.gatewayTunnel.clusterLabel or profile.clusterLabel or "the cluster"
        return f"of {label}"
    return f"at {profile.clusterApiUrl}"


def _raiseCommandError(
    exc: BaseException,
    *,
    runtimeConfig: RuntimeConfig,
    mutating: bool,
    outcomeUnknownMessage: str,
) -> NoReturn:
    from lumesof.actgraph import ClusterApiError, JobResolutionError, JobTypeMismatchError

    clusterApiUrl = runtimeConfig.profile.clusterApiUrl
    target = _clusterApiTarget(runtimeConfig)
    if _isOutcomeUnknown(exc, mutating=mutating):
        details = {"clusterApiUrl": clusterApiUrl}
        if isinstance(exc, ClusterApiError):
            details.update(_clusterApiErrorDetails(exc))
        # Whatever answered may call it retryable; sending it again may apply it twice.
        details["retryable"] = False
        message = outcomeUnknownMessage if mutating else DEFAULT_OUTCOME_UNKNOWN_MESSAGE
        raise LumeCliError(
            code=OUTCOME_UNKNOWN_ERROR_CODE,
            message=f"The cluster API {target} did not answer: {message}.",
            exitCode=ErrorType.dependency.exitCode,
            details=details,
        ) from exc
    if isinstance(exc, ClusterApiError) and exc.code == _CLUSTER_NOT_REACHABLE and exc.status == 0:
        # The SDK's own (status 0): nothing was sent. An answered
        # `CLUSTER_NOT_REACHABLE` (an HTTP answer) falls through to the refusal.
        raise makeError(
            ErrorType.dependency,
            message=f"The cluster API {target} is unreachable: {exc.message}",
            details={"clusterApiUrl": clusterApiUrl, **_clusterApiErrorDetails(exc)},
        ) from exc
    if isinstance(exc, ClusterApiError):
        if exc.retryable:
            raise makeError(
                ErrorType.dependency,
                message=f"The cluster API {target} is unavailable: {exc}",
                details={"clusterApiUrl": clusterApiUrl, **_clusterApiErrorDetails(exc)},
            ) from exc
        raise makeError(
            ErrorType.rpc,
            message=f"The cluster API refused the request: {exc}",
            details=_clusterApiErrorDetails(exc),
        ) from exc
    if isinstance(exc, JobResolutionError):
        raise makeError(
            ErrorType.rpc,
            message=f"The cluster API lists no job {exc.jobId}.",
            details={"jobId": exc.jobId, "code": "NOT_FOUND"},
        ) from exc
    if isinstance(exc, JobTypeMismatchError):
        raise makeError(
            ErrorType.precondition,
            message=(
                f"Job {exc.jobId} is a {exc.actualType} job; this command needs a "
                f"{exc.requestedType} one."
            ),
            details={
                "jobId": exc.jobId,
                "jobType": exc.actualType,
                "requestedType": exc.requestedType,
            },
        ) from exc
    raise exc
