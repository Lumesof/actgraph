"""The gRPC surface Flow Server drives job admission through.

This is the wire end of Security Controller design §8.3 "Admission": the four
calls Flow Server makes across a job's life, plus `FetchJobArtifact` of "Job
artifact fetch", on the ClusterIP Service of §8.3 "Token exchange", port
50076. The logic lives in `FlowServerApi` and the
grpclib adapter `SecurityControllerApiService` is a thin shell over it, so the
same behaviour is reachable with and without a channel.

Four decisions here are load-bearing:

- **Authentication is per RPC and is one ServiceAccount.** Every call reads
  the `authorization` bearer as the caller's projected Kubernetes
  ServiceAccount token, has the API server review it with audience
  `security-controller` -- the same `async_reviewProjectedToken` the token
  exchange uses -- and then requires the reviewed ServiceAccount to be the
  control namespace's `flow-server` account (design §8.3, identity design
  §10.8 D19). Everything in the cluster attests to this component with its
  ServiceAccount token, never with a token this component issued, so no
  service access token is verified here and no Service Identity Manager
  anchor is consulted. A token the API server accepts is not enough: every pod
  on the cluster holds one, and accepting any reviewed ServiceAccount would let
  any of them admit jobs. Network position is not accepted either, which is
  the reason §8.3 gives for the bearer existing at all. A refused or
  unreviewable token is `UNAUTHENTICATED`; an API server that cannot be asked
  is `UNAVAILABLE`, because the caller's token may be perfectly good.

- **A refusal is a response, not a status.** `AdmitJob` returns its outcome so
  Flow Server can tell the user *why* a job was refused and can branch on it;
  a gRPC status carries a string and would force it to match on message text.
  Statuses are reserved for what the request itself got wrong -- a malformed id
  -- for failed authentication, and for `UNAVAILABLE` while the Capability
  Token Service's keys have not been fetched yet or the held set is at least
  the client's maximum age old (§8.6), which is retryable and says nothing
  about the token. `ALREADY_ADMITTED` is in that same channel
  and is deliberately not a refusal: only Flow Server, which holds the job
  rows, can tell a replay from a retried submission.

- **`ResolveServiceAccount` refuses two different ways, and the difference is
  the contract.** No (token, identity) row is `PERMISSION_DENIED` and permanent:
  the job was never admitted for that identity and never will be under this
  admission. A row whose Kubernetes objects are not ready is
  `FAILED_PRECONDITION` and temporary: the background pass of §8.3 step 4 is
  still creating the namespace, and Flow Server retries rather than failing the
  job. Collapsing the two would either fail jobs over a slow API server or make
  Flow Server retry a refusal forever.

- **`ReportLiveJobs` requires `as_of`.** The stamp is what makes reconciliation
  safe: a job admitted while the snapshot was in flight could not have appeared
  in it, and releasing it would tear down the identity of a job that is
  starting. A request without the stamp is refused rather than defaulted to
  "now", because "now" is exactly the value that deletes those jobs. Behind
  the stamp sits `RECONCILIATION_GRACE_SECONDS`, which spares an admission too
  young to have reached anyone's live set -- the two cases the stamp cannot
  cover: a response still in transit when Flow Server took its in-flight
  snapshot, and a Flow Server that restarted mid-submission with neither a row
  nor an in-flight entry.

- **`MintAccessToken` reads the same header and reviews it the same way,** but
  admits every ServiceAccount the exchange maps -- an identity namespace's or
  Flow Server's -- rather than Flow Server's alone. So it never reaches
  `_async_authenticate`; its bearer goes to `TokenExchange`, which reviews it
  through the same shared function and then maps it.

No log line and no error message in this module carries a bearer token, a
capability token, or key material.
"""

from __future__ import annotations

from datetime import timedelta, timezone
from typing import Optional
import logging
import re
import uuid

from grpclib import GRPCError
from grpclib.const import Status
from grpclib.server import Stream

from lumecode.iam.capability_token_service.api.key_cache import (
    CapabilityKeysUnavailableError,
)
from lumecode.iam.job_capability_tokens.contract import InvalidCapabilityTokenError
from lumecode.iam.service_identity_tokens.contract import (
    InvalidServiceTokenError,
    parseServicePrincipal,
)
from lumecode.actgraph.security_controller import (
    security_controller_api_grpc,
    security_controller_api_pb2,
)
from lumecode.actgraph.security_controller.workload.admission import (
    AdmissionOutcome,
    AdmissionResult,
    JobAdmitter,
)
from lumecode.actgraph.security_controller.workload.incarnations import (
    IncarnationResolutionFailed,
    IncarnationResolutionUnavailable,
)
from lumecode.actgraph.security_controller.workload.job_artifact_fetch import (
    SHA256_DIGEST_RE,
    FetchOutcome,
    JobArtifactFetcher,
)
from lumecode.actgraph.security_controller.workload.store import (
    IdentityMissing,
    WorkloadStore,
)
from lumecode.actgraph.runtime.v1.executor.kubernetes.kubernetes_api import (
    KubernetesApi,
)
from lumecode.actgraph.security_controller.workload.token_exchange import (
    TokenExchange,
    TokenExchangeError,
    TokenReviewUnavailable,
    async_reviewProjectedToken,
)

logger = logging.getLogger(__name__)

__all__ = [
    "AUTHORIZATION_METADATA_KEY",
    "BEARER_PREFIX",
    "RECONCILIATION_GRACE_SECONDS",
    "FlowServerApi",
    "SecurityControllerApiService",
]

AUTHORIZATION_METADATA_KEY = "authorization"
BEARER_PREFIX = "bearer "

#: How long an admission is spared by reconciliation regardless of the live set.
#:
#: `as_of` already protects an admission made after the snapshot was taken, and
#: Flow Server reports the admissions still in flight inside its own process.
#: The window covers the two cases neither of those reaches. An admission this
#: service committed before `as_of` whose `AdmitJob` response has not reached
#: Flow Server yet is in neither set: it is older than the stamp and it is not
#: in flight over there. And a submission that is admitted and then restarted
#: before its row commits has no in-flight set to appear in and no row to be
#: listed from. Without a window the next reconciliation releases either one
#: while the submission is still running.
#:
#: Five minutes, and design section 8.3 states it as the bound the other way
#: round: a submission has this long to persist its job row or fail. Anything
#: still unresolved after it is not a submission in progress, and holding a
#: namespace open for it indefinitely is worse than releasing it.
RECONCILIATION_GRACE_SECONDS = 300

_OUTCOME_BY_ADMISSION = {
    AdmissionOutcome.ADMITTED: (
        security_controller_api_pb2.AdmitJobResponse.ADMITTED
    ),
    AdmissionOutcome.REJECTED_TOKEN: (
        security_controller_api_pb2.AdmitJobResponse.REJECTED_TOKEN
    ),
    AdmissionOutcome.REJECTED_IDENTITY_NOT_GRANTED: (
        security_controller_api_pb2.AdmitJobResponse.REJECTED_IDENTITY_NOT_GRANTED
    ),
    AdmissionOutcome.ALREADY_ADMITTED: (
        security_controller_api_pb2.AdmitJobResponse.ALREADY_ADMITTED
    ),
    AdmissionOutcome.REJECTED_IDENTITY_ENDED: (
        security_controller_api_pb2.AdmitJobResponse.REJECTED_IDENTITY_ENDED
    ),
}

#: One `/v2` repository path component, for `lore_instance` and `job_name`.
#: `lore/v1/metadata/repository_paths.py` (`LoreRepositoryPath.fromRepositoryPath`)
#: requires each of the three segments to be non-empty and free of `/` but
#: names no character grammar, so this is the OCI distribution spec's
#: path-component grammar, which every `/v2` repository name already satisfies.
#: Anything else -- a `/`, `?` or `#` -- would change the LORe path requested.
_REPOSITORY_PATH_COMPONENT_RE = re.compile(r"[a-z0-9]+(?:(?:\.|_|__|-+)[a-z0-9]+)*")

_FETCH_RESPONSE = security_controller_api_pb2.FetchJobArtifactResponse
_OUTCOME_BY_FETCH = {
    FetchOutcome.FETCHED: _FETCH_RESPONSE.FETCHED,
    FetchOutcome.NOT_FOUND: _FETCH_RESPONSE.NOT_FOUND,
    FetchOutcome.FORBIDDEN: _FETCH_RESPONSE.FORBIDDEN,
    FetchOutcome.INVALID_ARTIFACT: _FETCH_RESPONSE.INVALID_ARTIFACT,
    FetchOutcome.UNAVAILABLE: _FETCH_RESPONSE.UNAVAILABLE,
}


class FlowServerApi:
    """The four admission calls of design §8.3, without any transport."""

    def __init__(
        self,
        *,
        admitter: JobAdmitter,
        store: WorkloadStore,
        kubernetes_api: Optional[KubernetesApi],
        control_namespace: str,
        flow_server_service_account_name: str,
        exchange: Optional[TokenExchange] = None,
        reconciliation_grace_seconds: float = RECONCILIATION_GRACE_SECONDS,
        job_artifact_fetcher: Optional[JobArtifactFetcher] = None,
    ) -> None:
        if reconciliation_grace_seconds < 0:
            raise ValueError("reconciliation_grace_seconds must not be negative")
        if not control_namespace:
            raise ValueError("control_namespace must be provided")
        if not flow_server_service_account_name:
            raise ValueError("flow_server_service_account_name must be provided")
        self._admitter = admitter
        self._store = store
        self._reconciliationGrace = timedelta(seconds=reconciliation_grace_seconds)
        # `None` when the process holds no Kubernetes API client -- the
        # `--kubernetes-mode=disabled` deployments and every test of the binary
        # that does not need one. There is no TokenReview to make in that state,
        # so every RPC is refused as unimplemented rather than answered wrongly:
        # the admission calls and the exchange both authenticate by one.
        self._kubernetesApi = kubernetes_api
        self._exchange = exchange
        # `None` when there is no LORe to fetch from: no `--lore-registry-host`,
        # or the `fake` authority, whose `image-puller` LORe does not trust and
        # whose admitter has no capability verifier. `FetchJobArtifact` then
        # answers `NOT_CONFIGURED` (design §8.3, "Job artifact fetch").
        self._jobArtifactFetcher = job_artifact_fetcher
        # The one ServiceAccount the admission calls admit: the control
        # namespace's `flow-server`, the same pair the exchange maps to Flow
        # Server's principal.
        self._flowServerServiceAccount = (
            control_namespace,
            flow_server_service_account_name,
        )

    # ------------------------------------------------------------------- RPCs

    async def async_admitJob(
        self,
        request: security_controller_api_pb2.AdmitJobRequest,
        *,
        authorization: Optional[str],
    ) -> security_controller_api_pb2.AdmitJobResponse:
        """Admit a job for the identities its capability token grants.

        No job id is taken and none is returned: the job does not exist yet.
        What comes back instead is the verified `jti`, which is the key Flow
        Server stores on the row it is about to insert and passes to every
        later call about that job.
        """
        await self._async_authenticate(authorization)
        try:
            result = await self._admitter.async_admit(
                requested_principals=list(request.service_principals),
                capability_token=request.capability_token,
            )
        except CapabilityKeysUnavailableError:
            # Before the first successful fetch of the Capability Token
            # Service's keys, or once the held set is at least the client's
            # `CAPABILITY_KEYS_MAX_AGE_SECONDS` old, or when the forced
            # refresh for an unknown `kid` failed (design §8.6).
            # The token may well be good, so this is retryable and must never
            # read as `REJECTED_TOKEN`.
            raise GRPCError(
                Status.UNAVAILABLE,
                "capability verification keys are not available; retry",
            ) from None
        except IncarnationResolutionUnavailable as error:
            # SIM could not be reached, refused this Security Controller's own
            # operational token (`401`), or this Security Controller holds no
            # usable operational certificate yet (design §8.3, *Admission*
            # step 2). Nothing was admitted or pinned and the `jti` is not
            # burnt, so the same token may be presented again.
            logger.warning("admission is unavailable: %s", error)
            raise GRPCError(
                Status.UNAVAILABLE,
                "the identity authority could not resolve the workload "
                "incarnations; retry",
            ) from None
        except IdentityMissing as error:
            # An identity row admission read was removed before the admission
            # transaction opened -- by the idle-removal pass, or by the release
            # of an ended identity, which the removal pass or another
            # admission's inline release runs with no grace period -- so its
            # reference failed its foreign key inside that transaction. The
            # transaction rolled back whole, `jti` included, and the next
            # attempt reads the rows afresh and prepares a key for the removed
            # one.
            logger.warning(
                "admission raced an identity removal or the release of an "
                "ended identity: %s",
                error,
            )
            raise GRPCError(
                Status.UNAVAILABLE,
                "a workload identity was removed while the admission was in "
                "progress; the submission can be retried",
            ) from None
        except IncarnationResolutionFailed as error:
            # A refusal no retry changes: a 400 or 409 from SIM, an answer that
            # does not parse, or a certificate that names no incarnation.
            # Nothing was admitted or pinned and the `jti` is not burnt.
            logger.error("admission failed resolving incarnations: %s", error)
            raise GRPCError(
                Status.INTERNAL,
                "the workload incarnations could not be resolved",
            ) from None
        return _admitJobResponse(result)

    async def async_fetchJobArtifact(
        self,
        request: security_controller_api_pb2.FetchJobArtifactRequest,
        *,
        authorization: Optional[str],
    ) -> security_controller_api_pb2.FetchJobArtifactResponse:
        """Fetch a job submitted by LORe reference (design §8.3).

        The order is the security property. Flow Server is authenticated first,
        or this service would be an `image-puller` fetch proxy for every pod
        that can reach it. The request's shape comes next, then whether there
        is a LORe at all, so `fake` mode verifies nothing. The capability token
        is verified before LORe is asked anything, and is not consumed:
        `AdmitJob` burns it later over the same token.
        """
        await self._async_authenticate(authorization)
        if SHA256_DIGEST_RE.fullmatch(request.manifest_digest) is None:
            raise GRPCError(
                Status.INVALID_ARGUMENT,
                "manifest_digest must be a sha256:<64 hex> digest; a tag is not "
                "accepted",
            )
        for field, value in (
            ("lore_instance", request.lore_instance),
            ("job_name", request.job_name),
        ):
            if _REPOSITORY_PATH_COMPONENT_RE.fullmatch(value) is None:
                raise GRPCError(
                    Status.INVALID_ARGUMENT,
                    f"{field} must be one LORe repository path component "
                    f"([a-z0-9] runs joined by '.', '_', '__' or '-')",
                )
        if self._jobArtifactFetcher is None:
            return _FETCH_RESPONSE(
                outcome=_FETCH_RESPONSE.NOT_CONFIGURED,
                message=(
                    "this Security Controller fetches no job artifacts: it has no "
                    "LORe registry host, or runs the fake identity authority"
                ),
            )
        try:
            await self._admitter.async_verifyLaunchToken(request.capability_token)
        except CapabilityKeysUnavailableError:
            # As `async_admitJob`: retryable, and never `REJECTED_TOKEN`.
            raise GRPCError(
                Status.UNAVAILABLE,
                "capability verification keys are not available; retry",
            ) from None
        except InvalidCapabilityTokenError as error:
            # The reason name only: no claim of a token that did not verify,
            # `jti` included, is repeated back or logged.
            logger.info(
                f"refused a job artifact fetch: capability token rejected "
                f"({error.reason.name})"
            )
            return _FETCH_RESPONSE(
                outcome=_FETCH_RESPONSE.REJECTED_TOKEN,
                message=f"capability token rejected: {error.reason.name}",
            )
        result = await self._jobArtifactFetcher.async_fetch(
            lore_instance=request.lore_instance,
            job_name=request.job_name,
            manifest_digest=request.manifest_digest,
        )
        return _FETCH_RESPONSE(
            outcome=_OUTCOME_BY_FETCH[result.outcome],
            job_bytes=result.job_bytes,
            layer_digest=result.layer_digest,
            size_bytes=result.size_bytes,
            message=result.message,
        )

    async def async_resolveServiceAccount(
        self,
        request: security_controller_api_pb2.ResolveServiceAccountRequest,
        *,
        authorization: Optional[str],
    ) -> security_controller_api_pb2.ResolveServiceAccountResponse:
        """Where this admitted identity's operator pods run, if it is ready.

        **The answer is point-in-time and this service does not hold it.** The
        reference check and the placement come from one store read, so they
        cannot disagree with each other -- but nothing here stops a `ReleaseJob`
        arriving the moment after the response is written, and this service
        cannot issue a launch lease without inventing a second lifecycle for a
        job it does not own. Flow Server is the only caller of this call and of
        `ReleaseJob`, so it is Flow Server that serializes an operator's
        resolve-and-launch against the release of that job (design §8.3,
        "Resolve is a snapshot").
        """
        await self._async_authenticate(authorization)
        tokenId = _parseCapabilityTokenId(request.capability_token_id)
        principal = _parsePrincipal(request.service_principal)

        record = await self._store.async_resolveReferencedIdentity(
            token_id=tokenId, principal=principal
        )
        if record is None:
            # Permanent under this admission: the job was not admitted for this
            # identity, or it has already been released.
            raise GRPCError(
                Status.PERMISSION_DENIED,
                f"capability token {tokenId} was not admitted for {principal}",
            )
        if not record.kubernetes_objects_ready:
            raise GRPCError(
                Status.FAILED_PRECONDITION,
                f"the namespace and ServiceAccount for {principal} are not ready "
                f"yet; retry",
            )
        return security_controller_api_pb2.ResolveServiceAccountResponse(
            namespace=record.namespace_name,
            service_account_name=record.service_account_name,
        )

    async def async_releaseJob(
        self,
        request: security_controller_api_pb2.ReleaseJobRequest,
        *,
        authorization: Optional[str],
    ) -> security_controller_api_pb2.ReleaseJobResponse:
        """Drop a token's references. Idempotent: an unknown token succeeds."""
        await self._async_authenticate(authorization)
        tokenId = _parseCapabilityTokenId(request.capability_token_id)
        await self._store.async_releaseJob(token_id=tokenId)
        return security_controller_api_pb2.ReleaseJobResponse()

    async def async_reportLiveJobs(
        self,
        request: security_controller_api_pb2.ReportLiveJobsRequest,
        *,
        authorization: Optional[str],
    ) -> security_controller_api_pb2.ReportLiveJobsResponse:
        """Release every admitted job absent from a snapshot taken at `as_of`.

        Two things spare an admission: the stamp, and `RECONCILIATION_GRACE_SECONDS`
        behind it. A reference created less than that before `as_of` is kept
        whatever the live set says, because a submission that is still deciding
        whether it has a job row appears in no live set a restarted Flow Server
        can build.
        """
        await self._async_authenticate(authorization)
        if not request.HasField("as_of"):
            raise GRPCError(
                Status.INVALID_ARGUMENT,
                "as_of is required: it is what protects a job admitted while the "
                "live set was in flight",
            )
        asOf = request.as_of.ToDatetime(tzinfo=timezone.utc)
        liveTokenIds = [
            _parseCapabilityTokenId(rawTokenId)
            for rawTokenId in request.live_capability_token_ids
        ]
        released = await self._store.async_releaseJobsNotIn(
            live_token_ids=liveTokenIds,
            as_of=asOf,
            grace=self._reconciliationGrace,
        )
        return security_controller_api_pb2.ReportLiveJobsResponse(
            released_capability_token_ids=[str(tokenId) for tokenId in released]
        )

    async def async_mintAccessToken(
        self,
        request: security_controller_api_pb2.MintAccessTokenRequest,
        *,
        authorization: Optional[str],
    ) -> security_controller_api_pb2.MintAccessTokenResponse:
        """Exchange the caller's projected Kubernetes token for a Lumesof one.

        `request.audience` is forwarded as is; `TokenExchange` resolves empty to
        the ordinary audience and refuses anything but that and the identity
        audience with `INVALID_ARGUMENT`. The request has no subject field, so
        the only thing a caller can choose is which of those two audiences it
        gets. Every successful response carries the ordinary audience in
        `ordinary_audience`, whichever was minted.
        """
        if self._exchange is None:
            raise GRPCError(
                Status.UNIMPLEMENTED,
                "the token exchange needs a Kubernetes API client; this Security "
                "Controller was started with --kubernetes-mode=disabled",
            )
        projectedToken = _readBearer(authorization)
        if projectedToken is None:
            raise GRPCError(
                Status.UNAUTHENTICATED,
                "a Bearer projected ServiceAccount token is required",
            )
        try:
            minted = await self._exchange.async_mintForProjectedToken(
                projectedToken, audience=request.audience
            )
        except TokenExchangeError as error:
            # The exchange decided both the refusal and its retryability; this
            # layer only carries them across the wire.
            raise GRPCError(error.status, str(error)) from None
        return security_controller_api_pb2.MintAccessTokenResponse(
            token=minted.token,
            expires_at_unix=minted.expires_at_unix,
            # Whatever audience was asked for: it is also the Lumesof domain
            # the workload builds `creds.api.<domain>` from.
            ordinary_audience=self._exchange.ordinaryAudience,
        )

    # ---------------------------------------------------------- authentication

    async def _async_authenticate(self, authorization: Optional[str]) -> None:
        """Require Flow Server's projected ServiceAccount token.

        Every refusal is the same status and a message that names no claim and
        no token bytes: a caller learning *which* check failed learns how to
        make the next attempt fail differently. The one exception is an API
        server that could not be asked, which is `UNAVAILABLE` because it says
        nothing about the token.
        """
        if self._kubernetesApi is None:
            raise GRPCError(
                Status.UNIMPLEMENTED,
                "admission authenticates Flow Server with a TokenReview, which "
                "needs a Kubernetes API client; this Security Controller was "
                "started with --kubernetes-mode=disabled",
            )
        token = _readBearer(authorization)
        if token is None:
            raise GRPCError(
                Status.UNAUTHENTICATED,
                "a Bearer projected ServiceAccount token is required",
            )
        try:
            reviewed = await async_reviewProjectedToken(self._kubernetesApi, token)
        except TokenReviewUnavailable as error:
            logger.info(
                "an admission call could not be authenticated: the Kubernetes "
                f"API server could not review its token (failure={error.failure})"
            )
            raise GRPCError(
                Status.UNAVAILABLE,
                "the Kubernetes API server could not review the bearer; retry",
            ) from None
        except TokenExchangeError:
            # Not accepted by the API server, or not a ServiceAccount at all.
            raise GRPCError(
                Status.UNAUTHENTICATED,
                "the bearer is not a projected ServiceAccount token the "
                "Kubernetes API server accepts",
            ) from None
        presented = (reviewed.namespace, reviewed.service_account_name)
        if presented != self._flowServerServiceAccount:
            # A genuine ServiceAccount, and not Flow Server's: every pod on this
            # cluster holds a token like this, and none of them may admit a job.
            logger.info(
                f"refused an admission call presented by ServiceAccount "
                f"{reviewed.service_account_name!r} in namespace "
                f"{reviewed.namespace!r}; only "
                f"{self._flowServerServiceAccount[1]!r} in "
                f"{self._flowServerServiceAccount[0]!r} may make it"
            )
            raise GRPCError(
                Status.UNAUTHENTICATED,
                "the bearer does not prove this cluster's Flow Server "
                "ServiceAccount",
            )


class SecurityControllerApiService(
    security_controller_api_grpc.SecurityControllerServiceBase
):
    """grpclib adapter: proto method names, delegating straight to `async_`."""

    def __init__(self, *, api: FlowServerApi) -> None:
        self._api = api

    async def AdmitJob(
        self,
        stream: Stream[
            security_controller_api_pb2.AdmitJobRequest,
            security_controller_api_pb2.AdmitJobResponse,
        ],
    ) -> None:
        await self.async_admitJob(stream)

    async def async_admitJob(
        self,
        stream: Stream[
            security_controller_api_pb2.AdmitJobRequest,
            security_controller_api_pb2.AdmitJobResponse,
        ],
    ) -> None:
        request = await _async_recvRequest(stream, "AdmitJob")
        await stream.send_message(
            await self._api.async_admitJob(
                request, authorization=_authorizationOf(stream)
            )
        )

    async def ResolveServiceAccount(
        self,
        stream: Stream[
            security_controller_api_pb2.ResolveServiceAccountRequest,
            security_controller_api_pb2.ResolveServiceAccountResponse,
        ],
    ) -> None:
        await self.async_resolveServiceAccount(stream)

    async def async_resolveServiceAccount(
        self,
        stream: Stream[
            security_controller_api_pb2.ResolveServiceAccountRequest,
            security_controller_api_pb2.ResolveServiceAccountResponse,
        ],
    ) -> None:
        request = await _async_recvRequest(stream, "ResolveServiceAccount")
        await stream.send_message(
            await self._api.async_resolveServiceAccount(
                request, authorization=_authorizationOf(stream)
            )
        )

    async def ReleaseJob(
        self,
        stream: Stream[
            security_controller_api_pb2.ReleaseJobRequest,
            security_controller_api_pb2.ReleaseJobResponse,
        ],
    ) -> None:
        await self.async_releaseJob(stream)

    async def async_releaseJob(
        self,
        stream: Stream[
            security_controller_api_pb2.ReleaseJobRequest,
            security_controller_api_pb2.ReleaseJobResponse,
        ],
    ) -> None:
        request = await _async_recvRequest(stream, "ReleaseJob")
        await stream.send_message(
            await self._api.async_releaseJob(
                request, authorization=_authorizationOf(stream)
            )
        )

    async def ReportLiveJobs(
        self,
        stream: Stream[
            security_controller_api_pb2.ReportLiveJobsRequest,
            security_controller_api_pb2.ReportLiveJobsResponse,
        ],
    ) -> None:
        await self.async_reportLiveJobs(stream)

    async def async_reportLiveJobs(
        self,
        stream: Stream[
            security_controller_api_pb2.ReportLiveJobsRequest,
            security_controller_api_pb2.ReportLiveJobsResponse,
        ],
    ) -> None:
        request = await _async_recvRequest(stream, "ReportLiveJobs")
        await stream.send_message(
            await self._api.async_reportLiveJobs(
                request, authorization=_authorizationOf(stream)
            )
        )

    async def FetchJobArtifact(
        self,
        stream: Stream[
            security_controller_api_pb2.FetchJobArtifactRequest,
            security_controller_api_pb2.FetchJobArtifactResponse,
        ],
    ) -> None:
        await self.async_fetchJobArtifact(stream)

    async def async_fetchJobArtifact(
        self,
        stream: Stream[
            security_controller_api_pb2.FetchJobArtifactRequest,
            security_controller_api_pb2.FetchJobArtifactResponse,
        ],
    ) -> None:
        request = await _async_recvRequest(stream, "FetchJobArtifact")
        await stream.send_message(
            await self._api.async_fetchJobArtifact(
                request, authorization=_authorizationOf(stream)
            )
        )

    async def MintAccessToken(
        self,
        stream: Stream[
            security_controller_api_pb2.MintAccessTokenRequest,
            security_controller_api_pb2.MintAccessTokenResponse,
        ],
    ) -> None:
        await self.async_mintAccessToken(stream)

    async def async_mintAccessToken(
        self,
        stream: Stream[
            security_controller_api_pb2.MintAccessTokenRequest,
            security_controller_api_pb2.MintAccessTokenResponse,
        ],
    ) -> None:
        request = await _async_recvRequest(stream, "MintAccessToken")
        await stream.send_message(
            await self._api.async_mintAccessToken(
                request, authorization=_authorizationOf(stream)
            )
        )


# ---------------------------------------------------------------- module local


def _authorizationOf(stream: Stream) -> Optional[str]:
    """The `authorization` metadata value, or `None` when the header is absent."""
    metadata = getattr(stream, "metadata", None)
    if metadata is None:
        return None
    value = metadata.get(AUTHORIZATION_METADATA_KEY)
    return value if isinstance(value, str) else None


def _readBearer(authorization: Optional[str]) -> Optional[str]:
    """The token out of `Bearer <token>`, or `None` if that is not what it is."""
    if not authorization:
        return None
    if not authorization.lower().startswith(BEARER_PREFIX):
        return None
    token = authorization[len(BEARER_PREFIX) :].strip()
    return token or None


async def _async_recvRequest(stream: Stream, method: str):
    request = await stream.recv_message()
    if request is None:
        raise GRPCError(Status.INVALID_ARGUMENT, f"{method} requires a request")
    return request


def _parseCapabilityTokenId(rawTokenId: str) -> uuid.UUID:
    try:
        return uuid.UUID(rawTokenId)
    except (ValueError, AttributeError, TypeError):
        raise GRPCError(
            Status.INVALID_ARGUMENT,
            f"{rawTokenId!r} is not a capability token UUID",
        ) from None


def _parsePrincipal(rawPrincipal: str) -> str:
    """A canonical service principal, or `INVALID_ARGUMENT`.

    Canonical, not merely parseable: the principal is a database key here, and
    two spellings of one identity would look up two different rows.
    """
    try:
        principal = parseServicePrincipal(rawPrincipal)
    except InvalidServiceTokenError:
        raise GRPCError(
            Status.INVALID_ARGUMENT,
            f"{rawPrincipal!r} is not a canonical service principal",
        ) from None
    if str(principal) != rawPrincipal:
        raise GRPCError(
            Status.INVALID_ARGUMENT,
            f"{rawPrincipal!r} is not a canonical service principal",
        )
    return rawPrincipal


def _admitJobResponse(
    result: AdmissionResult,
) -> security_controller_api_pb2.AdmitJobResponse:
    return security_controller_api_pb2.AdmitJobResponse(
        outcome=_OUTCOME_BY_ADMISSION[result.outcome],
        reason=result.reason,
        # Empty exactly when the token did not verify, which is the one case
        # where no claim of it -- `jti` included -- may be repeated back.
        capability_token_id=(
            "" if result.capability_token_id is None
            else str(result.capability_token_id)
        ),
        identities=[
            security_controller_api_pb2.AdmittedIdentity(
                service_principal=identity.principal,
                namespace=identity.namespace_name,
                service_account_name=identity.service_account_name,
                kubernetes_objects_ready=identity.kubernetes_objects_ready,
            )
            for identity in result.identities
        ],
    )
