"""Flow Server's client for the Security Controller's admission API.

This is the caller's end of Security Controller design §8.3: the four admission
RPCs Flow Server makes across a job's life. `FlowServerApi` on the other side
of the wire is the authority on every decision; nothing here re-derives one.

Four things are decided in this module and nowhere else:

- **The bearer is the pod's projected ServiceAccount token.** Everything in the
  cluster attests to the Security Controller with its Kubernetes ServiceAccount
  token, never with a token the Security Controller issued (identity design
  §10.8, D19). The Security Controller has the API server review it and admits
  only the control namespace's `flow-server` ServiceAccount. Flow Server's
  Lumesof access token, minted by `Credentials` through `MintAccessToken`, is
  for calls that leave the cluster and is never sent here: the admission RPCs
  refuse it as `UNAUTHENTICATED`, which is the behaviour
  `test_aLumesofAccessTokenIsRefusedOnAnAdmissionRpc` pins.

- **The token file is read on every call, and nothing is cached.** The kubelet
  rotates the projected file in place well inside a Pod's lifetime, so a copy
  kept across calls goes stale; re-reading is the whole of the rotation
  handling. A file that cannot be read -- not mounted yet, mid-swap, empty --
  is `CredentialsUnavailable`, the same "ask again" Flow Server's callers
  already handle for a bearer they cannot get.

- **A refusal of the bearer is `CredentialsRejected`.** `UNAUTHENTICATED` on
  an admission RPC means the API server does not vouch for this Pod's token or
  that it is not the `flow-server` ServiceAccount: Flow Server's *own*
  identity is refused, permanently, and retrying cannot change it. Flow
  Server's callers name that misconfiguration rather than retry it, so it
  surfaces as the type they branch on and not as a raw `GRPCError`.

- **Every retryable transport failure becomes `SecurityControllerUnavailable`,
  in one place.** A Security Controller that is restarting, draining, or gone
  fails an in-flight RPC in three different shapes -- `OSError` from a socket
  that was never connected, `StreamTerminatedError` from one that was cut
  mid-stream, and a `GRPCError` with `UNAVAILABLE` or `DEADLINE_EXCEEDED` from
  a server that answered and refused (an API server that could not review the
  bearer arrives as the last). They mean the same thing to every caller in
  Flow Server -- ask again later -- and any one of them left untranslated
  escapes as a raw grpclib exception into a caller that has no `except` for
  it, which is a permanently failed job over a rolling restart.
  `_async_invoke` is the single point that maps all three.

- **`FetchJobArtifact` is the one call with a deadline.** The Security
  Controller bounds its LORe fetch at 45 s; this client gives the RPC 55 s
  (`FETCH_JOB_ARTIFACT_DEADLINE_SECONDS`), the fetch plus verification and a
  possible token mint, so a reference submit fits inside lumectl's 80 s submit
  bound (Security Controller design §8.3, "Deadlines"). grpclib
  raises an expired client-side deadline as `asyncio.TimeoutError`, an
  `OSError` subclass, so `_async_invoke` catches it first and keeps the
  channel: the connection is healthy, the server was merely slow. Every
  outcome but `FETCHED` is `JobArtifactRefused`, carrying the outcome name the
  caller maps to a status.

- **`FAILED_PRECONDITION` stays typed.** `ResolveServiceAccount` refuses two
  ways and the difference is the whole contract -- not-admitted is permanent,
  objects-not-ready is temporary. Collapsing them into one exception would make
  Flow Server either fail jobs over a slow API server or retry a refusal
  forever, so they surface as two exception types and the retry policy lives at
  the call site that knows what a job's deadline is.

Nothing here logs a token of any kind.

`IDENTITY_TOKEN_PATH_DEFAULT`, `REFRESH_MARGIN_SECONDS` and the `Credentials`
types are re-exported from `//lumecode/actgraph/runtime/v1/identity` so callers
and flags that already name them keep working and there is still only one
definition of each.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Optional, Protocol, Sequence
import asyncio
import logging
import pathlib
import uuid

from grpclib import GRPCError
from grpclib.const import Status
from grpclib.exceptions import StreamTerminatedError

from lumecode.base.python.net.grpc_tls import buildChannelForTarget
from lumecode.actgraph.runtime.v1.identity.credentials import (
    IDENTITY_TOKEN_PATH_DEFAULT,
    REFRESH_MARGIN_SECONDS,
    Credentials,
    MintedAccessToken,
    CredentialsRejected,
    CredentialsUnavailable,
)
from lumecode.actgraph.security_controller import (
    security_controller_api_grpc,
    security_controller_api_pb2,
)

logger = logging.getLogger(__name__)

__all__ = [
    "AUTHORIZATION_METADATA_KEY",
    "FETCH_JOB_ARTIFACT_DEADLINE_SECONDS",
    "FETCH_VERIFY_AND_MINT_MARGIN_SECONDS",
    "IDENTITY_TOKEN_PATH_DEFAULT",
    "REFRESH_MARGIN_SECONDS",
    "SUBMIT_ADMISSION_HEADROOM_SECONDS",
    "Admission",
    "AdmittedIdentity",
    "AdmissionRefused",
    "AlreadyAdmitted",
    "BearerProvider",
    "Credentials",
    "CredentialsRejected",
    "CredentialsUnavailable",
    "FetchedJobArtifact",
    "IdentityNotAdmitted",
    "IdentityNotReady",
    "JobArtifactRefused",
    "MintedAccessToken",
    "ProjectedServiceAccountToken",
    "ResolvedServiceAccount",
    "SecurityControllerClient",
    "SecurityControllerUnavailable",
]

AUTHORIZATION_METADATA_KEY = "authorization"

#: Flow Server's deadline on `FetchJobArtifact`: the Security Controller's 45 s
#: bound on the LORe fetch, plus verification and a possible `image-puller`
#: token mint, inside lumectl's 80 s submit bound (Security Controller design
#: §8.3, "Deadlines").
FETCH_JOB_ARTIFACT_DEADLINE_SECONDS = 55.0

#: What the Security Controller spends on `FetchJobArtifact` before its own
#: fetch deadline starts: capability verification and a possible
#: `image-puller` token mint. Its fetch deadline plus this fits inside
#: `FETCH_JOB_ARTIFACT_DEADLINE_SECONDS`.
FETCH_VERIFY_AND_MINT_MARGIN_SECONDS = 10.0

#: The time a reference submit needs after the fetch returns -- the hash
#: comparison, `AdmitJob`, the insert, the gateway and edge latency -- under
#: lumectl's 80 s submit bound (`START_REQUEST_TIMEOUT_SECONDS`,
#: `lumectl/jobs/shared.py`). `FETCH_JOB_ARTIFACT_DEADLINE_SECONDS` plus this
#: fits inside that bound.
SUBMIT_ADMISSION_HEADROOM_SECONDS = 20.0


class SecurityControllerUnavailable(Exception):
    """The Security Controller could not be reached or answered retryably.

    `reason` says which, for a caller that names the cause to a person; every
    caller still treats all three alike, as "ask again later":

    - `UNREACHABLE`: a transport failure -- the socket refused, reset or never
      there, or the stream cut mid-RPC;
    - `DEADLINE`: the call's own client-side deadline expired with the server
      still working on it;
    - `ANSWERED_UNAVAILABLE`: the server answered, retryably -- a gRPC
      `UNAVAILABLE` or `DEADLINE_EXCEEDED`, or an answer this client could not
      use.
    """

    UNREACHABLE = "unreachable"
    DEADLINE = "deadline"
    ANSWERED_UNAVAILABLE = "answered_unavailable"

    def __init__(self, message: str, *, reason: str = UNREACHABLE) -> None:
        super().__init__(message)
        self.reason = reason


class AdmissionRefused(Exception):
    """`AdmitJob` answered with an outcome other than `ADMITTED`.

    Carries the outcome and the server's reason verbatim. Both are safe to show
    a user -- the server's contract is that `reason` names principals and
    outcomes and never token or key material -- and both are needed, because
    the outcome is what a caller branches on and the reason is what a person
    reads.
    """

    def __init__(self, *, outcome: str, reason: str) -> None:
        super().__init__(f"job admission refused: {outcome}: {reason}")
        self.outcome = outcome
        self.reason = reason


class AlreadyAdmitted(Exception):
    """`ALREADY_ADMITTED`: this capability token has already produced a job.

    Not a refusal, and deliberately a different type from `AdmissionRefused`.
    The token id it carries is what the caller looks the existing job up by:
    if that job's graph and overrides match the request, the submission is a
    retry and the caller returns the id it finds; if they differ, it is a
    replay. Only the caller holds the rows to tell those apart.
    """

    def __init__(self, *, capability_token_id: uuid.UUID, reason: str) -> None:
        super().__init__(
            f"capability token {capability_token_id} has already admitted a job: "
            f"{reason}"
        )
        self.capability_token_id = capability_token_id
        self.reason = reason


class JobArtifactRefused(Exception):
    """`FetchJobArtifact` answered with an outcome other than `FETCHED`.

    `outcome` is the response enum's name -- `REJECTED_TOKEN`, `NOT_FOUND`,
    `FORBIDDEN`, `INVALID_ARTIFACT`, `UNAVAILABLE` or `NOT_CONFIGURED` -- and is
    what the caller maps to a status. `message` is the server's, which by its
    contract names the fetch stage and an HTTP status or error type and never a
    URL, a token or a token claim, so it is safe to show a submitter.
    """

    def __init__(self, *, outcome: str, message: str) -> None:
        super().__init__(f"job artifact fetch refused: {outcome}: {message}")
        self.outcome = outcome
        self.message = message


@dataclass(frozen=True)
class FetchedJobArtifact:
    """The verified job layer the Security Controller fetched from LORe."""

    job_bytes: bytes = field(repr=False)
    layer_digest: str
    size_bytes: int


class IdentityNotAdmitted(Exception):
    """`PERMISSION_DENIED`: this job was never admitted for this identity.

    Permanent under this admission. Retrying cannot change it, and launching
    anyway would put a Pod in a namespace the job holds no reference to.
    """


class IdentityNotReady(Exception):
    """`FAILED_PRECONDITION`: the identity's Kubernetes objects are not ready.

    Temporary. The Security Controller's background pass is still creating the
    namespace and ServiceAccount; the caller backs off and asks again.
    """


@dataclass(frozen=True)
class Admission:
    """What one accepted `AdmitJob` produced.

    `capability_token_id` is the verified `jti`, and it is the whole reason
    this is a record rather than a bare list: Flow Server stores it on the job
    row and keys every later call about that job on it. It comes back from the
    Security Controller instead of being read out of the token here, because
    this process does not verify capability tokens and a claim taken from an
    unverified token is a verifier bypass.
    """

    capability_token_id: uuid.UUID
    identities: tuple["AdmittedIdentity", ...]


@dataclass(frozen=True)
class AdmittedIdentity:
    """One identity a job was admitted for, and where its pods run."""

    principal: str
    namespace: str
    service_account_name: str
    kubernetes_objects_ready: bool


@dataclass(frozen=True)
class ResolvedServiceAccount:
    """Where one admitted identity's operator pods run, right now."""

    namespace: str
    service_account_name: str


class BearerProvider(Protocol):
    """Anything that can produce the bearer the admission RPCs carry."""

    async def async_accessToken(self) -> str:
        ...


class ProjectedServiceAccountToken:
    """Flow Server's projected ServiceAccount token, read fresh on every call.

    The bearer of the four admission RPCs (Security Controller design §8.3).
    The file is the one the control-namespace manifest mounts with audience
    `security-controller` -- the same file `Credentials` reads for the token
    exchange -- and it is re-read every time because the kubelet replaces it in
    place. Nothing is cached: a cached copy is exactly the stale token rotation
    exists to retire.

    A file that cannot be read is `CredentialsUnavailable` at once, without a
    wait: every caller of the admission client already treats that type as
    "ask again", and each has its own deadline to spend.
    """

    def __init__(self, *, token_path: str = IDENTITY_TOKEN_PATH_DEFAULT) -> None:
        if not (token_path or "").strip():
            raise ValueError("token_path must be provided")
        self._tokenPath = pathlib.Path(token_path.strip())

    async def async_accessToken(self) -> str:
        """The token as mounted now; messages name the path, never the bytes."""
        try:
            token = self._tokenPath.read_text(encoding="ascii").strip()
        except UnicodeDecodeError:
            # No detail and no `__cause__`: a UnicodeDecodeError quotes the
            # offending byte, and that byte is a byte of the token.
            raise CredentialsUnavailable(
                f"the projected ServiceAccount token at {self._tokenPath} is "
                f"not ASCII"
            ) from None
        except OSError as error:
            raise CredentialsUnavailable(
                f"the projected ServiceAccount token at {self._tokenPath} could "
                f"not be read: {error}"
            ) from error
        if not token:
            raise CredentialsUnavailable(
                f"the projected ServiceAccount token at {self._tokenPath} is "
                f"empty"
            )
        return token


def _outcomeName(outcome: int) -> str:
    """The `AdmitJobResponse.Outcome` name, or `OUTCOME_<n>` for an unknown one.

    The enum is open, and a Security Controller newer than this client may
    answer an outcome this build does not know. That is still a refusal --
    anything but `ADMITTED` and `ALREADY_ADMITTED` is -- and must reach the
    caller as `AdmissionRefused` with the server's reason, not as the
    `ValueError` `Outcome.Name` raises for a number it has no name for.
    """
    outcomes = security_controller_api_pb2.AdmitJobResponse.Outcome
    if outcome in outcomes.values():
        return outcomes.Name(outcome)
    return f"OUTCOME_{outcome}"


def _parseTokenId(rawTokenId: str) -> uuid.UUID:
    """The verified `jti` the server returned, or a protocol error.

    An admitted response without one is the server disagreeing with its own
    contract, and continuing would insert a job row with no capability token
    id -- the exact state the flow schema's partial unique index cannot police.
    """
    try:
        return uuid.UUID(rawTokenId)
    except (ValueError, AttributeError, TypeError):
        raise SecurityControllerUnavailable(
            f"the Security Controller answered AdmitJob with "
            f"{rawTokenId!r} as the capability token id",
            reason=SecurityControllerUnavailable.ANSWERED_UNAVAILABLE,
        ) from None


class SecurityControllerClient:
    """The four admission RPCs of design §8.3, over one grpclib channel.

    The fifth RPC on that service, `MintAccessToken`, is not here: it mints a
    Lumesof access token, which is `Credentials`' job and is for calls that
    leave the cluster. `bearer` is the pod's projected ServiceAccount token;
    production passes a `ProjectedServiceAccountToken`.
    """

    def __init__(
        self,
        *,
        target: str,
        bearer: Optional[BearerProvider] = None,
        ca_cert_path: str = "",
        fetch_job_artifact_deadline_seconds: float = FETCH_JOB_ARTIFACT_DEADLINE_SECONDS,
    ) -> None:
        if not (target or "").strip():
            raise ValueError("target must be provided")
        if fetch_job_artifact_deadline_seconds <= 0:
            raise ValueError("fetch_job_artifact_deadline_seconds must be positive")
        self._fetchJobArtifactDeadlineSeconds = float(
            fetch_job_artifact_deadline_seconds
        )
        self._target = target.strip()
        self._bearer = bearer
        self._caCertPath = ca_cert_path
        self._channel = None
        self._channelLock = asyncio.Lock()

    # ------------------------------------------------------------------- RPCs

    async def async_admitJob(
        self,
        *,
        service_principals: Sequence[str],
        capability_token: str,
    ) -> Admission:
        """Admit a job for `service_principals`, or raise.

        No job id is sent: the job does not exist yet, and its id is generated
        by the flow database once this returns.

        `AlreadyAdmitted` is raised rather than `AdmissionRefused`, and the
        difference is the whole retry story. A burnt `jti` means *this token
        already produced a job*; whether that is a replay or a submission whose
        response was lost is decided against the stored row, not here. Folding
        it into `AdmissionRefused` would turn every lost response into a
        permanent failure.

        The principals are sent as given. The caller sorts them, because a
        stable order makes the request reproducible in a log and the server
        treats the field as a set either way.
        """
        request = security_controller_api_pb2.AdmitJobRequest(
            service_principals=list(service_principals),
            capability_token=capability_token,
        )
        response = await self._async_call("AdmitJob", request)
        outcomes = security_controller_api_pb2.AdmitJobResponse
        if response.outcome == outcomes.ALREADY_ADMITTED:
            raise AlreadyAdmitted(
                capability_token_id=_parseTokenId(response.capability_token_id),
                reason=response.reason,
            )
        if response.outcome != outcomes.ADMITTED:
            raise AdmissionRefused(
                outcome=_outcomeName(response.outcome),
                reason=response.reason,
            )
        return Admission(
            capability_token_id=_parseTokenId(response.capability_token_id),
            identities=tuple(
                AdmittedIdentity(
                    principal=identity.service_principal,
                    namespace=identity.namespace,
                    service_account_name=identity.service_account_name,
                    kubernetes_objects_ready=identity.kubernetes_objects_ready,
                )
                for identity in response.identities
            ),
        )

    async def async_resolveServiceAccount(
        self, *, capability_token_id: uuid.UUID, service_principal: str
    ) -> ResolvedServiceAccount:
        """Where this identity's pods run, or one of the two typed refusals."""
        request = security_controller_api_pb2.ResolveServiceAccountRequest(
            capability_token_id=str(capability_token_id),
            service_principal=service_principal,
        )
        try:
            response = await self._async_call("ResolveServiceAccount", request)
        except GRPCError as error:
            if error.status == Status.PERMISSION_DENIED:
                raise IdentityNotAdmitted(str(error.message or "")) from None
            if error.status == Status.FAILED_PRECONDITION:
                raise IdentityNotReady(str(error.message or "")) from None
            raise
        return ResolvedServiceAccount(
            namespace=response.namespace,
            service_account_name=response.service_account_name,
        )

    async def async_releaseJob(self, *, capability_token_id: uuid.UUID) -> None:
        """Drop the job's identity references. Idempotent on the server."""
        await self._async_call(
            "ReleaseJob",
            security_controller_api_pb2.ReleaseJobRequest(
                capability_token_id=str(capability_token_id)
            ),
        )

    async def async_reportLiveJobs(
        self, *, live_capability_token_ids: Sequence[uuid.UUID], as_of: datetime
    ) -> list[uuid.UUID]:
        """Reconcile against the full live set, taken at `as_of`.

        `as_of` is required by the server and is taken *before* the live set is
        listed, so a job admitted while the listing was in flight is newer than
        the stamp and is spared.
        """
        request = security_controller_api_pb2.ReportLiveJobsRequest(
            live_capability_token_ids=[
                str(tokenId) for tokenId in live_capability_token_ids
            ]
        )
        request.as_of.FromDatetime(as_of.astimezone(timezone.utc))
        response = await self._async_call("ReportLiveJobs", request)
        return [
            uuid.UUID(rawTokenId)
            for rawTokenId in response.released_capability_token_ids
        ]

    async def async_fetchJobArtifact(
        self,
        *,
        lore_instance: str,
        job_name: str,
        manifest_digest: str,
        capability_token: str,
    ) -> FetchedJobArtifact:
        """The job bytes of a LORe reference, fetched by the Security Controller.

        The capability token is the submitter's, sent as received: the server
        verifies it without consuming it, and `AdmitJob` burns it later. Every
        outcome but `FETCHED` is `JobArtifactRefused`; an expired deadline, like
        every other retryable failure, is `SecurityControllerUnavailable`.
        """
        request = security_controller_api_pb2.FetchJobArtifactRequest(
            lore_instance=lore_instance,
            job_name=job_name,
            manifest_digest=manifest_digest,
            capability_token=capability_token,
        )
        response = await self._async_call(
            "FetchJobArtifact",
            request,
            timeout=self._fetchJobArtifactDeadlineSeconds,
        )
        outcomes = security_controller_api_pb2.FetchJobArtifactResponse
        if response.outcome != outcomes.FETCHED:
            # Proto3 keeps an outcome number this client's enum does not name
            # (a newer Security Controller), and `Name` raises on it. It is
            # still a refusal, named by its number, which the caller treats as
            # it treats any outcome it does not recognise: retryable.
            try:
                outcomeName = outcomes.Outcome.Name(response.outcome)
            except ValueError:
                outcomeName = f"UNKNOWN_{response.outcome}"
            raise JobArtifactRefused(
                outcome=outcomeName,
                message=response.message,
            )
        return FetchedJobArtifact(
            job_bytes=response.job_bytes,
            layer_digest=response.layer_digest,
            size_bytes=response.size_bytes,
        )

    async def async_close(self) -> None:
        channel = self._channel
        self._channel = None
        if channel is not None:
            channel.close()

    # ---------------------------------------------------------- module local

    async def _async_stub(self):
        if self._channel is None:
            async with self._channelLock:
                if self._channel is None:
                    self._channel = buildChannelForTarget(
                        self._target, caCertPath=self._caCertPath
                    )
        return security_controller_api_grpc.SecurityControllerServiceStub(
            self._channel
        )

    async def _async_call(
        self, rpcName: str, request, *, timeout: Optional[float] = None
    ):
        """`timeout` is grpclib's client-side deadline, in seconds; `None` is
        none, which every RPC but `FetchJobArtifact` passes."""
        if self._bearer is None:
            raise RuntimeError(
                f"{rpcName} needs a bearer; this client was built without one"
            )

        async def _async_perform():
            bearer = await self._bearer.async_accessToken()
            stub = await self._async_stub()
            method = getattr(stub, rpcName)
            try:
                return await method(
                    request,
                    metadata={AUTHORIZATION_METADATA_KEY: f"Bearer {bearer}"},
                    timeout=timeout,
                )
            except GRPCError as error:
                if error.status == Status.UNAUTHENTICATED:
                    # The bearer, not the request: this Pod's own ServiceAccount
                    # is refused, and no retry changes that.
                    raise CredentialsRejected(
                        f"the Security Controller at {self._target} refused "
                        f"this Flow Server's ServiceAccount token on {rpcName}: "
                        f"{error.message or ''}"
                    ) from None
                raise

        return await self._async_invoke(rpcName, _async_perform, timeout=timeout)

    async def _async_invoke(
        self, rpcName: str, call, *, timeout: Optional[float] = None
    ):
        """Run `call`, and turn every retryable failure into one exception type.

        The one translation point. Three shapes reach here from a Security
        Controller that is restarting, draining or gone, and Flow Server's
        callers branch on none of them individually:

        - `OSError` -- the socket was refused, reset or never there;
        - `StreamTerminatedError` -- the connection went away with the RPC in
          flight, which is what a `SIGTERM` to the server looks like from here;
        - `GRPCError` with `UNAVAILABLE` or `DEADLINE_EXCEEDED` -- the server
          answered and said "not now", which a draining one does.

        The first two are connection-level, so the channel is dropped: it may be
        half-open, and keeping it makes every later attempt fail on a dead
        socket instead of dialling afresh. The third arrived over a channel that
        demonstrably works, so it is kept.

        A call made with a `timeout` can also expire on this side: grpclib
        raises its client deadline as `asyncio.TimeoutError`, which is an
        `OSError` subclass and so is caught first. That is a slow server, not a
        broken connection, so the channel is kept (the pattern of
        `connection_gateway/gateway/scp_client.py`) and the reason is
        `DEADLINE`. grpclib's deadline error carries no `errno`; the kernel's
        `ETIMEDOUT` is the same `TimeoutError` type *with* one, and is a socket
        failure. So the channel is kept only for a `TimeoutError` with no
        `errno` on a call that had a deadline; one with an `errno`, or on a call
        with no deadline, is the socket's own and is handled as the `OSError` it
        is: the channel is dropped and the reason is `UNREACHABLE`.

        Every other `GRPCError` propagates untouched. `PERMISSION_DENIED` and
        `FAILED_PRECONDITION` are decisions, not outages, and the callers above
        map them to their own typed exceptions.
        """
        try:
            return await call()
        except asyncio.TimeoutError as error:
            if timeout is None or getattr(error, "errno", None) is not None:
                await self.async_close()
                raise SecurityControllerUnavailable(
                    f"{rpcName} could not reach the Security Controller at "
                    f"{self._target}: {error}",
                    reason=SecurityControllerUnavailable.UNREACHABLE,
                ) from error
            raise SecurityControllerUnavailable(
                f"{rpcName} did not answer within its {timeout:g} s deadline "
                f"at the Security Controller at {self._target}",
                reason=SecurityControllerUnavailable.DEADLINE,
            ) from error
        except (OSError, StreamTerminatedError) as error:
            await self.async_close()
            raise SecurityControllerUnavailable(
                f"{rpcName} could not reach the Security Controller at "
                f"{self._target}: {error}",
                reason=SecurityControllerUnavailable.UNREACHABLE,
            ) from error
        except GRPCError as error:
            if error.status in (Status.UNAVAILABLE, Status.DEADLINE_EXCEEDED):
                raise SecurityControllerUnavailable(
                    f"{rpcName} was refused retryably by the Security "
                    f"Controller at {self._target} ({error.status.name}): "
                    f"{error.message or ''}",
                    reason=SecurityControllerUnavailable.ANSWERED_UNAVAILABLE,
                ) from error
            raise
