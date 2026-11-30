"""How the smoke apps, the demo and the reliability test reach a cluster.

Every one of them reaches a cluster only through its cluster API (managed
cluster API boundary design §14): one base URL, served by the cluster's
gateway, through the ActGraph SDK's `lumesof.actgraph.Client`. Nothing here
dials Flow Server, Config Query or a substrate target, and the NodePorts those
used to be reached on are not a way in.

The URL is `--cluster-api-url`:

- `https://...` or `http://...`: the cluster API's base URL. For a local or
  self-hosted cluster that is a port-forward to the gateway's `cluster-api`
  Service (`portForwardGuidance`); for a managed one, the URL Cluster Manager
  returns (`lumectl clusters list`).
- `unix:///<socket>`: a gateway listening on a Unix socket on this host.

The flags that used to name Flow Server, Config Query or a node's public host
(`--public-host`, `--flow-server`, `--config-service`, `--tls`, `--no-tls`,
`--tls-ca-cert-path`) are still recognised so that passing one fails, naming
`--cluster-api-url`, instead of being ignored or misread.

The job helpers below are what every caller does the same way: submit and
start the job, wait for a status, and cancel.
"""

from __future__ import annotations

import argparse
import asyncio
from collections.abc import AsyncIterator, Callable, Mapping
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
import re
import time
from typing import TYPE_CHECKING
from urllib.parse import urlsplit

from lumecode.base.python.net.target_parser import NetTarget

if TYPE_CHECKING:
    from lumesof.actgraph import Client, Job, JobInfo, JobStatus

CLUSTER_API_URL_FLAG = "--cluster-api-url"
#: The gateway's Service and port, named in guidance: restated from
#: `lumecode.actgraph.cluster.models` because this target stays off the
#: cluster package's dependencies, and pinned to it (and to `components.py`)
#: by `//lumecode/actgraph/cluster:cluster_orchestration_models_test`.
GATEWAY_SERVICE_NAME = "cluster-api"
GATEWAY_SERVICE_PORT = 80
LOCAL_FORWARDED_PORT = 8080
#: The origin requests carry over a Unix socket: the socket decides where they
#: go, and the gateway serves any host.
_UDS_ORIGIN = "http://localhost"
#: The SDK's code for a request it could not send (boundary design §14).
_CLUSTER_NOT_REACHABLE = "CLUSTER_NOT_REACHABLE"

#: Flags that named Flow Server, Config Query or a node's NodePorts. Each is
#: refused by name. The value is how argparse stores it.
_RETIRED_VALUE_FLAGS = {
    "--public-host": "retired_public_host",
    "--flow-server": "retired_flow_server",
    "--config-service": "retired_config_service",
    "--tls-ca-cert-path": "retired_tls_ca_cert_path",
}
_RETIRED_SWITCH_FLAGS = {
    "--tls": "retired_tls",
    "--no-tls": "retired_no_tls",
}
#: Statuses a job never leaves.
FINAL_STATUSES = frozenset({"FINISHED", "FAILED", "CANCELLED"})
_STATUS_POLL_SECONDS = 0.5
_SUBMIT_RETRY_INTERVAL_SECONDS = 1.0
#: How much earlier than this call's first attempt a job found by its app id
#: may say it was created and still be adopted as this call's: the gateway's
#: clock and this host's need not agree.
ADOPTION_CLOCK_SKEW = timedelta(seconds=5)
#: An RFC 3339 fraction longer than microseconds, cut to six digits to parse.
_LONG_FRACTION = re.compile(r"(\.\d{6})\d+")


class ClusterApiTargetError(ValueError):
    """The command line names no usable cluster API, and says what to pass."""


def portForwardGuidance(namespace: str = "<namespace>") -> str:
    """What a local or self-hosted cluster's user runs to reach its gateway."""
    return (
        f"For a local or self-hosted cluster, port-forward its gateway "
        f"(kubectl -n {namespace} port-forward svc/{GATEWAY_SERVICE_NAME} "
        f"{LOCAL_FORWARDED_PORT}:{GATEWAY_SERVICE_PORT}) and pass "
        f"{CLUSTER_API_URL_FLAG}=http://127.0.0.1:{LOCAL_FORWARDED_PORT}."
    )


def addClusterApiArguments(parser: argparse.ArgumentParser) -> None:
    """`--cluster-api-url`, and the retired direct-target flags, hidden, so they can be refused."""
    parser.add_argument(
        CLUSTER_API_URL_FLAG,
        dest="cluster_api_url",
        default="",
        help=(
            "The cluster API's base URL: https://... (a managed cluster's is "
            "the URL Cluster Manager returns, `lumectl clusters list`), the URL of a "
            "port-forward to a local cluster's gateway (kubectl -n <namespace> "
            f"port-forward svc/{GATEWAY_SERVICE_NAME} {LOCAL_FORWARDED_PORT}:"
            f"{GATEWAY_SERVICE_PORT}, then http://127.0.0.1:{LOCAL_FORWARDED_PORT}), "
            "or unix:///<socket> for a gateway on this host."
        ),
    )
    for flag, dest in _RETIRED_VALUE_FLAGS.items():
        parser.add_argument(flag, dest=dest, default=None, help=argparse.SUPPRESS)
    for flag, dest in _RETIRED_SWITCH_FLAGS.items():
        parser.add_argument(flag, dest=dest, action="store_true", help=argparse.SUPPRESS)


def retiredTargetFlags(args: argparse.Namespace) -> list[str]:
    """The retired direct-target flags `args` was given, in a stable order."""
    given = [flag for flag, dest in _RETIRED_VALUE_FLAGS.items() if getattr(args, dest, None) is not None]
    given += [flag for flag, dest in _RETIRED_SWITCH_FLAGS.items() if getattr(args, dest, False)]
    return given


def resolveClusterApiUrl(args: argparse.Namespace) -> str:
    """The cluster API URL `args` names.

    Raises:
        ClusterApiTargetError: when a retired direct-target flag was given,
            when no URL was given, or when the URL is not an `http(s)://` URL
            or a `unix:///` socket.
    """
    retired = retiredTargetFlags(args)
    if retired:
        verb = "selects" if len(retired) == 1 else "select"
        raise ClusterApiTargetError(
            f"{', '.join(retired)} no longer {verb} a cluster: this command reaches a "
            f"cluster only through its cluster API and dials no Flow Server, Config Query "
            f"or NodePort target. Pass {CLUSTER_API_URL_FLAG} instead. {portForwardGuidance()}"
        )
    url = (getattr(args, "cluster_api_url", "") or "").strip()
    if not url:
        raise ClusterApiTargetError(
            f"No cluster API URL: pass {CLUSTER_API_URL_FLAG}. A managed cluster's is "
            f"the URL Cluster Manager returns (`lumectl clusters list`). {portForwardGuidance()}"
        )
    validateClusterApiUrl(url)
    return url


def validateClusterApiUrl(url: str) -> None:
    """Refuse anything but an `http(s)://` base URL or a `unix:///<socket>`."""
    parts = urlsplit(url)
    scheme = parts.scheme.lower()
    if scheme in ("http", "https") and parts.netloc:
        return
    if scheme == "unix":
        try:
            socketPath = NetTarget.parseTarget(url).getPath()
        except ValueError as exc:
            raise ClusterApiTargetError(f"Invalid {CLUSTER_API_URL_FLAG} {url!r}: {exc}") from exc
        if socketPath:
            return
        raise ClusterApiTargetError(
            f"Invalid {CLUSTER_API_URL_FLAG} {url!r}: name the socket, unix:///<path>."
        )
    raise ClusterApiTargetError(
        f"Invalid {CLUSTER_API_URL_FLAG} {url!r}: pass the cluster API's http:// or https:// "
        f"base URL, or unix:///<socket> for a gateway on this host. Flow Server and Config "
        f"Query targets are not cluster API URLs."
    )


@asynccontextmanager
async def async_openClusterApiClient(
    url: str, *, timeoutSeconds: float | None = None
) -> AsyncIterator["Client"]:
    """An SDK `Client` for the cluster API at `url`, closed on exit.

    `timeoutSeconds` is the SDK's per-request lifecycle deadline
    (`timeout_seconds`); None, the default, leaves each request at the
    SDK's own bound, the cluster API's 90 s request ceiling (design §9). A `unix:///` URL is
    served over an `httpx` Unix-socket transport; every request is still the
    SDK's.
    """
    validateClusterApiUrl(url)
    from lumesof.actgraph import Client

    httpClient = None
    baseUrl = url.rstrip("/")
    if urlsplit(url).scheme.lower() == "unix":
        import httpx

        socketPath = NetTarget.parseTarget(url).getPath()
        httpClient = httpx.AsyncClient(transport=httpx.AsyncHTTPTransport(uds=socketPath))
        baseUrl = _UDS_ORIGIN
    client = Client(baseUrl, http_client=httpClient, timeout_seconds=timeoutSeconds)
    try:
        yield client
    finally:
        await client.async_close()
        if httpClient is not None:
            await httpClient.aclose()


async def async_waitForJobStatus(
    client: "Client",
    jobId: str,
    targetStatus: str,
    *,
    timeoutSeconds: float,
    allowCancelPending: bool = False,
    report: Callable[[str], None] = print,
    clock: Callable[[], float] = time.monotonic,
    sleep: Callable[[float], object] = asyncio.sleep,
) -> "JobStatus":
    """Poll the job until it is `targetStatus`; its status then.

    Raises:
        RuntimeError: when the job reaches a status it never leaves first, or
            `CANCEL_PENDING` unless `allowCancelPending`.
        TimeoutError: when `timeoutSeconds` pass first.
    """
    deadline = clock() + timeoutSeconds
    while True:
        status = await client.async_getJobStatus(jobId=jobId)
        if status.status == targetStatus:
            report(f"JOB {targetStatus}")
            return status
        if status.status == "CANCEL_PENDING" and allowCancelPending:
            report(f"AWAITING {targetStatus} (CANCEL_PENDING) {jobId}")
        elif status.status in FINAL_STATUSES or status.status == "CANCEL_PENDING":
            reason = status.message.strip()
            message = f"Job {jobId} reached {status.status} before {targetStatus}"
            raise RuntimeError(f"{message}: {reason}" if reason else message)
        else:
            report(f"AWAITING {targetStatus} {jobId}")
        if clock() >= deadline:
            raise TimeoutError(
                f"Timed out waiting for job {jobId} to reach {targetStatus} "
                f"(last_status={status.status})"
            )
        await sleep(_STATUS_POLL_SECONDS)


def _utcNow() -> datetime:
    return datetime.now(timezone.utc)


def _parseCreatedAt(createdAt: str | None) -> datetime | None:
    """`createdAt` (RFC 3339, as the gateway renders it) as an aware datetime; None if it is not one."""
    if not createdAt:
        return None
    text = _LONG_FRACTION.sub(r"\1", createdAt.strip())
    if text[-1:] in ("Z", "z"):
        text = f"{text[:-1]}+00:00"
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        return None
    return parsed if parsed.tzinfo is not None else None


async def _async_findActiveJobByAppId(client: "Client", appId: str) -> "JobInfo | None":
    for info in await client.async_listJobs(includeTerminal=False):
        if info.appId == appId:
            return info
    return None


def _sentNothing(exc: BaseException) -> bool:
    """Whether `exc` is the SDK's `CLUSTER_NOT_REACHABLE`: the request could not
    be sent at all (managed cluster API boundary design §14)."""
    from lumesof.actgraph import ClusterApiError

    return isinstance(exc, ClusterApiError) and exc.code == _CLUSTER_NOT_REACHABLE and exc.status == 0


def _mayHaveReachedTheGateway(exc: BaseException) -> bool:
    """Whether the failed attempt that raised `exc` may have reached the gateway.

    A `SyncCallOutcomeUnknownError` was sent and not answered. Any other
    `ClusterApiError` whose code is not `HTTP_<status>` is the gateway's own
    envelope, except the SDK's `CLUSTER_NOT_REACHABLE`, which sent nothing.
    """
    from lumesof.actgraph import ClusterApiError, SyncCallOutcomeUnknownError

    if isinstance(exc, SyncCallOutcomeUnknownError):
        return True
    if _sentNothing(exc):
        return False
    return isinstance(exc, ClusterApiError) and not exc.code.startswith("HTTP_")


def _submittedJobId(exc: BaseException) -> str | None:
    """The job a submit made, when `exc` came from its start step; else None.

    Once the submit has answered, the SDK's start step raises a
    `RuntimeError` (the job reached a status it cannot be started from) or a
    `TimeoutError` (it was not started in time) that carries the job's
    `jobId`: the job exists, and is this call's.
    """
    if not isinstance(exc, (RuntimeError, TimeoutError)):
        return None
    jobId = getattr(exc, "jobId", None)
    return jobId if isinstance(jobId, str) and jobId else None


def _notStartedError(jobId: str, appId: str, lastStatus: str, startTimeoutSeconds: float) -> TimeoutError:
    """The error for a job not started within `startTimeoutSeconds`."""
    return TimeoutError(
        f"Job {jobId} (app_id={appId}) is still {lastStatus} after "
        f"{startTimeoutSeconds:g}s and is reported as not started. Cancel it and "
        f"submit again."
    )


async def async_submitAndAwaitStarted(
    client: "Client",
    *,
    owner: str,
    serializedDag: bytes,
    capabilityToken: str,
    appId: str,
    operatorInitArgsOverrides: Mapping[str, Mapping[str, str]] | None = None,
    enableDebug: bool = False,
    startTimeoutSeconds: float,
    report: Callable[[str], None] = print,
    clock: Callable[[], float] = time.monotonic,
    sleep: Callable[[float], object] = asyncio.sleep,
    wallClock: Callable[[], datetime] = _utcNow,
) -> "Job":
    """Submit a synchronous job and start it; its handle once it is `STARTED`.

    The SDK submits the job and starts it once it is `CREATED`
    (`async_submitJob(startJob=True)`, with `enableDebug` on the start),
    within `startTimeoutSeconds`. A submission that did not complete is sent
    again, until `startTimeoutSeconds` runs out, after:

    - a retryable refusal, such as the gateway's `DEADLINE_EXCEEDED` when the
      client's `X-Lumesof-Timeout-Ms` ran out before Flow Server answered (the
      submit may still complete);
    - a request that was sent and not answered: the SDK's
      `SyncCallOutcomeUnknownError` (a dropped connection, a timeout, or a
      proxy's 502/504 in front of the gateway), whatever its `retryable`;
    - a request that could not be sent at all (the SDK's
      `CLUSTER_NOT_REACHABLE`: nothing reached the gateway).

    Resending the identical submission is safe in both token modes. Under a
    capability token with an ID, the retry returns the same job. Under a
    `fake` cluster's fixed token every submission is a new one, and the retry
    is refused because the first job already holds the application ID (unique
    among a cluster's active jobs): then that job is the one, found by its
    application ID.

    A job found by the application ID is adopted only when both hold:

    - some earlier attempt of this call may have reached the gateway: it was
      answered with the gateway's envelope (a retryable refusal) or ended in a
      `SyncCallOutcomeUnknownError`. An attempt that failed with
      `CLUSTER_NOT_REACHABLE` sent nothing and does not count;
    - the found job's `createdAt` is not earlier than this call's first
      attempt (by `wallClock`) less `ADOPTION_CLOCK_SKEW` (5 s). A job with no
      `createdAt`, or one that does not parse, is not adopted.

    Otherwise the job is another one, left by an earlier run, and the refusal
    is raised, naming the application ID that job holds.

    A submission that was answered is never sent again: when only its start
    step failed (the SDK's `RuntimeError` or `TimeoutError`, carrying the
    job's id), the job is this call's. A `TimeoutError` there means the SDK
    spent what was left of `startTimeoutSeconds` starting it: the job is
    reported as not started at once, with no further start. After a
    `RuntimeError`, and for an adopted job, the job is started with
    `async_startJobWhenReady` in what is left of `startTimeoutSeconds` (at
    least a second). A job still not started when it runs out, `CREATED` for
    one whose start never went through, is reported as not started: this
    raises a `TimeoutError` naming it and its status. Cancel it and submit
    again.

    A refusal of the start step carries no job id: a non-retryable
    `ClusterApiError` other than `FAILED_PRECONDITION` is raised again saying
    a job may now hold `appId` in `CREATED`, with the original as its cause.

    `startTimeoutSeconds` is checked between attempts and bounds the SDK's
    start step; it does not bound a single request. One that is never
    answered (a connection that stalls) waits until the client's own
    per-request deadline (`async_openClusterApiClient`'s `timeoutSeconds`),
    without one for ever, as the callers' Flow Server calls did before the
    cluster API.
    """
    from lumesof.actgraph import ClusterApiError, SyncCallOutcomeUnknownError

    if not appId:
        raise ValueError("appId is required: a synchronous job is found by it")
    deadline = clock() + startTimeoutSeconds
    firstAttemptAt = wallClock()
    attempt = 1
    mayHaveReached = False
    while True:
        try:
            submitted = await client.async_submitJob(
                owner=owner,
                serializedDag=serializedDag,
                capabilityToken=capabilityToken,
                appId=appId,
                operatorInitArgsOverrides=operatorInitArgsOverrides,
                startJob=True,
                enableDebug=enableDebug,
                startTimeoutSeconds=max(deadline - clock(), 0.0),
            )
            report(f"Job submitted and started (job_id={submitted.jobId})")
            return await client.async_getJob(jobId=submitted.jobId)
        except (ClusterApiError, TimeoutError, RuntimeError) as exc:
            submittedJobId = _submittedJobId(exc)
            if submittedJobId is not None:
                report(f"Job {submittedJobId} was submitted; starting it did not complete ({exc})")
                if isinstance(exc, TimeoutError):
                    # The SDK's start step had the whole budget left: it is spent.
                    raise _notStartedError(
                        submittedJobId, appId, getattr(exc, "lastStatus", "UNKNOWN"), startTimeoutSeconds
                    ) from exc
                jobId = submittedJobId
                break
            if isinstance(exc, RuntimeError):
                raise
            # A submission that was sent and not answered is resent before the
            # `retryable` check: the SDK marks it not retryable because a
            # caller without an idempotency key must not resend, and this one
            # has one (see above).
            # So is one the SDK could not send at all.
            resend = isinstance(exc, SyncCallOutcomeUnknownError) or _sentNothing(exc)
            if not resend and isinstance(exc, ClusterApiError) and not exc.retryable:
                found = None
                if exc.code == "FAILED_PRECONDITION":
                    found = await _async_findActiveJobByAppId(client, appId)
                if found is None and exc.code != "FAILED_PRECONDITION":
                    # Possibly the start step's refusal, after the submit made
                    # the job: it names no job, so say where to look.
                    raise ClusterApiError(
                        code=exc.code,
                        message=(
                            f"{exc.message}; a job may now hold app_id={appId} in CREATED: "
                            f"`lumectl jobs list` shows it, cancel or start it"
                        ),
                        request_id=exc.request_id,
                        retryable=exc.retryable,
                        status=exc.status,
                    ) from exc
                if found is None:
                    raise
                createdAt = _parseCreatedAt(found.createdAt)
                if (
                    not mayHaveReached
                    or createdAt is None
                    or createdAt < firstAttemptAt - ADOPTION_CLOCK_SKEW
                ):
                    raise ClusterApiError(
                        code=exc.code,
                        message=(
                            f"app_id={appId} is held by another active job, {found.jobId} "
                            f"(created_at={found.createdAt}), not one this submit made: "
                            f"cancel that job, or pass --unique-app-id. ({exc.message})"
                        ),
                        request_id=exc.request_id,
                        retryable=exc.retryable,
                        status=exc.status,
                    ) from exc
                report(f"The first submission holds app_id={appId}: job {found.jobId}")
                jobId = found.jobId
                break
            mayHaveReached = mayHaveReached or _mayHaveReachedTheGateway(exc)
            if clock() >= deadline:
                raise
            attempt += 1
            report(f"Submit did not complete ({exc}); sending the same submission again (attempt {attempt})")
            await sleep(_SUBMIT_RETRY_INTERVAL_SECONDS)
    report(f"Starting job {jobId}")
    try:
        await client.async_startJobWhenReady(
            jobId=jobId,
            timeoutSeconds=max(deadline - clock(), 0.0),
            enableDebug=enableDebug,
        )
    except TimeoutError as exc:
        raise _notStartedError(
            jobId, appId, getattr(exc, "lastStatus", "UNKNOWN"), startTimeoutSeconds
        ) from exc
    report(f"Job {jobId} started")
    return await client.async_getJob(jobId=jobId)


async def async_cancelAndAwaitCancelled(
    client: "Client",
    jobId: str,
    *,
    reason: str,
    timeoutSeconds: float = 120.0,
    report: Callable[[str], None] = print,
) -> None:
    """Cancel the job and wait until it is `CANCELLED`."""
    await client.async_cancelJob(jobId=jobId, reason=reason)
    await async_waitForJobStatus(
        client,
        jobId,
        "CANCELLED",
        timeoutSeconds=timeoutSeconds,
        allowCancelPending=True,
        report=report,
    )
