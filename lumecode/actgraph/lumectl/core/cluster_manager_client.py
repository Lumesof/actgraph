"""Cluster Manager's gateway, as `lumectl clusters` reaches the `lumesof` provider.

`LUMECTL_DESIGN.md`, *Clusters* and *Local state*. Cluster Manager owns a
`lumesof` cluster's lifecycle; lumectl never records one. Every request goes to
`https://cmgr.api.<dev domain>` (`core/environments.py`, `clusterManagerUrl`)
with the caller token of the current dev domain's active account -- the user
token `UserTokenSource` exchanged, or a workload's
(`auth/caller_token_source.py`), or `--access-token-file`'s -- as
`Authorization: Bearer <token>`, and lumectl's `User-Agent`:

    list       GET    /api/v1/clusters                                        200
    create     POST   /api/v1/clusters        {cloud_connection_id, cluster_name,
                                               cluster_spec: {region}, shape,
                                               idempotency_key}               202
    delete     DELETE /api/v1/clusters/{id}   {idempotency_key}               202
    operation  GET    /api/v1/operations/{id}                                 200
    attach     POST   /api/v1/clusters/{id}/image-pull-connections
                                              {repository_url_prefix,
                                               provider_connection_reference,
                                               idempotency_key}               202
    detach     DELETE /api/v1/clusters/{id}/image-pull-connections/{attachment_id}
                                              {idempotency_key}               202
    attached   GET    /api/v1/clusters/{id}/image-pull-connections            200

(`platform/cluster_manager/gateway/gateway_app.py`). How each answer maps to
an exit, as the connections commands map Connection Gateway's (`### Connections`,
"Errors"):

- a `401` whose `reason` is `user_token_expired` -- or, for a workload source,
  `authentication_required`, which the gateway answers for an expired service
  token -- : the caller token source is refreshed once (an access token file is never refreshed: `15`) and the
  request retried once; any other `401`, or a second one: `15`, with the
  source's sign-in instruction;
- `403`, `404`, `409` (`ALREADY_EXISTS`, `FAILED_PRECONDITION`): `15`, with
  the gateway's `detail`;
- `400`, `422` (`INVALID_ARGUMENT`, a body the gateway refuses): `10`, with
  the gateway's `detail`;
- `5xx` (`503` is Cluster Manager unavailable), no answer, any other status, a
  body lumectl cannot use: `12`.

The transport is the connections client's (`connections/client.py`): the
standard library over `https://` through the token exchange's proxy settings,
or `unix:///<socket>` for a test's in-process gateway. Nothing here carries the
user token or the session cookie into a message, `details` or a log.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass
import json
import logging
import os
import time
from typing import Any
from urllib.parse import quote

from lumecode.actgraph.lumectl.auth.caller_token_source import (
    CallerTokenSource,
    resolveAccessTokenFile,
    resolveExternalTokenFile,
)
from lumecode.actgraph.lumectl.auth.caller_tokens import callerTokenSource, identityTokenUrlFor
from lumecode.actgraph.lumectl.auth.session_store import (
    notSignedInError,
    readActiveAccount,
)
from lumecode.actgraph.lumectl.auth.user_token_source import (
    UserToken,
    sanitizeDetail,
    signInCommand,
)
from lumecode.actgraph.lumectl.core.environments import (
    clusterManagerUrl,
    resolveDevDomain,
)
from lumecode.actgraph.lumectl.core.errors import ErrorType, LumeCliError, makeError
from lumecode.actgraph.lumectl.services.client import (
    # The shared service client's transport, reused as it stands: one
    # connection per request, no redirect followed, the token exchange's proxy
    # settings.
    _noteSuffix,
    _readDetail,
    _readReason,
    _transportFor,
    _TransportFailure,
)
from lumecode.actgraph.lumectl.services.client import Answer as _Answer

__all__ = [
    "ACCOUNT_CREDENTIAL_EXPIRED",
    "ACCOUNT_NOT_SIGNED_IN",
    "ACCOUNT_USABLE",
    "CLUSTERS_PATH",
    "OBSERVED_STATE_DELETED",
    "OPERATIONS_PATH",
    "PROVIDER_LUMESOF",
    "AccountState",
    "ClusterManagerAccess",
    "ClusterManagerClient",
    "ImagePullConnection",
    "ImagePullConnectionList",
    "ManagedCluster",
    "Operation",
]

#: The provider whose lifecycle Cluster Manager owns.
PROVIDER_LUMESOF = "lumesof"
#: A `lumesof` cluster's service identity authority: its jobs need a
#: Capability Token Service token, which `jobs submit` mints.
_LUMESOF_AUTHORITY = "lumesof"

CLUSTERS_PATH = "/api/v1/clusters"
#: Under a cluster's path: its image pull connection attachments (Cluster Manager design section 3).
IMAGE_PULL_CONNECTIONS_SEGMENT = "image-pull-connections"
OPERATIONS_PATH = "/api/v1/operations"
REQUEST_TIMEOUT_SECONDS = 30.0

#: `AccountState.kind`.
ACCOUNT_USABLE = "usable"
ACCOUNT_NOT_SIGNED_IN = "not_signed_in"
ACCOUNT_CREDENTIAL_EXPIRED = "credential_expired"

#: A deleted cluster's `observed_state`, as the gateway writes it
#: (`platform/cluster_manager/gateway/cm_client.py`, `_CLUSTER_OBSERVED_STATE`,
#: for `CLUSTER_OBSERVED_STATE_DELETED`). Cluster Manager keeps a deleted
#: cluster's row and lists it, and frees its name; the live list leaves it out.
OBSERVED_STATE_DELETED = "DELETED"

# `CallerAuthenticationReason.USER_TOKEN_EXPIRED` (`iam/user_tokens/contract.py`).
_USER_TOKEN_EXPIRED = "user_token_expired"
# `CallerAuthenticationReason.AUTHENTICATION_REQUIRED`: what the gateway answers
# for every refused service token, an expired one included -- cluster-manager-grpc
# sends no reason trailer for it (`auth/caller_auth.py`), and the gateway reads
# a missing one as this (`gateway/cm_client.py`).
_AUTHENTICATION_REQUIRED = "authentication_required"


def _retriesOnce(reason: str | None, source: CallerTokenSource) -> bool:
    """Whether a `401` with `reason` earns the one retry with a refreshed token:
    `user_token_expired` for any source, and `authentication_required` for a
    workload source, whose expired token is answered so."""
    if reason == _USER_TOKEN_EXPIRED:
        return True
    return reason == _AUTHENTICATION_REQUIRED and getattr(source, "refreshesOnAuthenticationRequired", False)

_LOG = logging.getLogger(__name__)


@dataclass(frozen=True)
class ManagedCluster:
    """One entry of Cluster Manager's live list.

    Carries the attributes the resolution's callers read off a direct record
    (`clusterUuid`, `clusterName`, `provider`, `clusterApiUrl`,
    `serviceIdentityAuthority`), so a `lumesof` match stands where a record
    would.
    """

    clusterUuid: str
    clusterName: str
    shapeName: str
    state: str
    cloudConnectionId: str
    clusterApiUrl: str
    provider: str = PROVIDER_LUMESOF
    serviceIdentityAuthority: str = _LUMESOF_AUTHORITY


@dataclass(frozen=True)
class OperationStep:
    """One step of an operation's path as Cluster Manager names it, with its
    state: `PENDING`, `RUNNING`, `DONE` or `FAILED` (Cluster Manager design
    section 9)."""

    name: str
    state: str


@dataclass(frozen=True)
class Operation:
    operationId: str
    status: str
    errorText: str | None
    # The step the operation is at or ended at, and each step of its path in
    # order; None and empty from a Cluster Manager that answers none.
    currentStep: str | None = None
    steps: tuple[OperationStep, ...] = ()


@dataclass(frozen=True)
class ImagePullConnection:
    """One image pull connection attachment of a cluster, as the gateway lists it.

    The connection is the Cloud Connection the prefix maps to; `None` only on
    a row older than Cluster Manager design section 3's amendment.
    `latestOperationStatus` is `UNSPECIFIED` when the attachment has no
    operation.
    """

    attachmentId: str
    clusterId: str
    repositoryUrlPrefix: str
    providerConnectionReference: str | None
    createdAt: str | None
    latestOperationId: str | None
    latestOperationStatus: str

    def toData(self) -> dict[str, Any]:
        """The gateway's field names, for `--output json`."""
        return {
            "id": self.attachmentId,
            "cluster_id": self.clusterId,
            "repository_url_prefix": self.repositoryUrlPrefix,
            "provider_connection_reference": self.providerConnectionReference,
            "created_at": self.createdAt,
            "latest_operation_id": self.latestOperationId,
            "latest_operation_status": self.latestOperationStatus,
        }


@dataclass(frozen=True)
class ImagePullConnectionList:
    """A cluster's live attachments and the set version Cluster Manager keeps for them."""

    connections: tuple[ImagePullConnection, ...]
    version: int


class _Malformed(Exception):
    """A body lumectl cannot use; the message says what, never a value."""


class ClusterManagerClient:
    """Cluster Manager's gateway routes for the signed-in account. Blocking, standard library."""

    def __init__(
        self,
        *,
        origin: str,
        tokenSource: CallerTokenSource,
        requestTimeoutSeconds: float = REQUEST_TIMEOUT_SECONDS,
    ) -> None:
        try:
            self._transport = _transportFor(
                origin, serviceName="Cluster Manager", originDetailKey="cluster_manager_origin"
            )
        except LumeCliError:
            raise makeError(
                ErrorType.config,
                f"The Cluster Manager origin {origin} cannot be used: lumectl takes "
                "https://<host>[:<port>] or unix:///<socket>.",
                details={"cluster_manager_origin": origin},
            ) from None
        self._origin = origin
        self._tokenSource = tokenSource
        self._requestTimeoutSeconds = requestTimeoutSeconds

    @property
    def origin(self) -> str:
        return self._origin

    @property
    def tokenSource(self) -> CallerTokenSource:
        return self._tokenSource

    # -- routes ------------------------------------------------------------

    def listClusters(self) -> list[ManagedCluster]:
        """Cluster Manager's live list: every cluster of the caller's organization not `DELETED`."""
        subject = "the clusters list"
        answer = self._call("GET", CLUSTERS_PATH, subject=subject)
        self._expectStatus(answer, 200, subject=subject)
        return self._parse(answer, subject, self._parseClusterList)

    def createCluster(
        self,
        *,
        connectionId: str,
        clusterName: str,
        region: str,
        shape: str,
        idempotencyKey: str,
    ) -> str:
        """The create's operation id. `shape` is sent as given; Cluster Manager owns the names."""
        subject = f"a new cluster {clusterName!r}"
        answer = self._call(
            "POST",
            CLUSTERS_PATH,
            subject=subject,
            body={
                "cloud_connection_id": connectionId,
                "cluster_name": clusterName,
                "cluster_spec": {"region": region},
                "shape": shape,
                "idempotency_key": idempotencyKey,
            },
        )
        self._expectStatus(answer, 202, subject=subject)
        return self._parse(answer, subject, _parseOperationId)

    def deleteCluster(self, clusterId: str, *, idempotencyKey: str) -> str:
        """The delete's operation id."""
        subject = f"cluster {clusterId}"
        answer = self._call(
            "DELETE",
            f"{CLUSTERS_PATH}/{quote(clusterId, safe='')}",
            subject=subject,
            body={"idempotency_key": idempotencyKey},
        )
        self._expectStatus(answer, 202, subject=subject)
        return self._parse(answer, subject, _parseOperationId)

    def getOperation(self, operationId: str) -> Operation:
        subject = f"operation {operationId}"
        answer = self._call("GET", f"{OPERATIONS_PATH}/{quote(operationId, safe='')}", subject=subject)
        self._expectStatus(answer, 200, subject=subject)
        return self._parse(answer, subject, _parseOperation)

    def attachImagePullConnection(
        self, clusterId: str, *, repositoryUrlPrefix: str, connectionId: str, idempotencyKey: str
    ) -> str:
        """The attach's operation id. The operation carries no attachment id:
        `listImagePullConnections` finds the attachment once it is done."""
        subject = f"an image pull connection of {repositoryUrlPrefix} on cluster {clusterId}"
        answer = self._call(
            "POST",
            _imagePullConnectionsPath(clusterId),
            subject=subject,
            body={
                "repository_url_prefix": repositoryUrlPrefix,
                "provider_connection_reference": connectionId,
                "idempotency_key": idempotencyKey,
            },
        )
        self._expectStatus(answer, 202, subject=subject)
        return self._parse(answer, subject, _parseOperationId)

    def detachImagePullConnection(self, clusterId: str, attachmentId: str, *, idempotencyKey: str) -> str:
        """The detach's operation id."""
        subject = f"image pull connection {attachmentId} on cluster {clusterId}"
        answer = self._call(
            "DELETE",
            f"{_imagePullConnectionsPath(clusterId)}/{quote(attachmentId, safe='')}",
            subject=subject,
            body={"idempotency_key": idempotencyKey},
        )
        self._expectStatus(answer, 202, subject=subject)
        return self._parse(answer, subject, _parseOperationId)

    def listImagePullConnections(self, clusterId: str) -> ImagePullConnectionList:
        """The cluster's live attachments and the set version."""
        subject = f"the image pull connections of cluster {clusterId}"
        answer = self._call("GET", _imagePullConnectionsPath(clusterId), subject=subject)
        self._expectStatus(answer, 200, subject=subject)
        return self._parse(answer, subject, _parseImagePullConnections)

    # -- one request, with its one retry -----------------------------------

    def _call(self, method: str, path: str, *, subject: str, body: Mapping[str, Any] | None = None) -> _Answer:
        answer = self._send(method, path, self._tokenSource.getToken(), subject=subject, body=body)
        if answer.status != 401:
            return answer
        reason = _readReason(answer.body)
        if not _retriesOnce(reason, self._tokenSource):
            raise self._refusedTokenError(reason, subject)
        _LOG.debug(f"Cluster Manager at {self._origin} answered {reason}; refreshing the caller token once")
        answer = self._send(method, path, self._tokenSource.refresh(), subject=subject, body=body)
        if answer.status != 401:
            return answer
        raise self._refusedTokenError(_readReason(answer.body), subject)

    def _send(
        self, method: str, path: str, token: UserToken, *, subject: str, body: Mapping[str, Any] | None
    ) -> _Answer:
        headers = {
            "Authorization": f"Bearer {token.token}",
            "User-Agent": self._tokenSource.userAgent,
            "Accept": "application/json",
        }
        encoded: bytes | None = None
        if body is not None:
            encoded = json.dumps(dict(body)).encode("utf-8")
            headers["Content-Type"] = "application/json"
        # Built inside the `except` and raised after it: no `__context__`.
        failure: LumeCliError | None = None
        try:
            answer = self._transport.send(method, path, headers, encoded, self._requestTimeoutSeconds)
        except _TransportFailure as exc:
            _LOG.debug(f"Cluster Manager at {self._origin} did not answer {method} {path}: {exc.typeName}")
            failure = makeError(
                ErrorType.dependency,
                f"Cannot reach Cluster Manager at {self._origin} for {subject}: {exc.description}."
                f"{_noteSuffix('It may have been accepted.' if exc.sent and method != 'GET' else '')}",
                details={"cluster_manager_origin": self._origin},
            )
        if failure is not None:
            raise failure
        _LOG.debug(f"Cluster Manager at {self._origin}: {method} {path} -> {answer.status}")
        return answer

    # -- answers to errors -------------------------------------------------

    def _refusedTokenError(self, reason: str | None, subject: str) -> LumeCliError:
        details: dict[str, Any] = {"cluster_manager_origin": self._origin, "status": 401}
        if reason is not None:
            details["reason"] = reason
        return makeError(
            ErrorType.precondition,
            f"Cluster Manager at {self._origin} refused the caller token ({reason or 'no reason given'}) "
            f"for {subject}. {self._tokenSource.signInInstruction()}",
            details=details,
        )

    def _expectStatus(self, answer: _Answer, success: int, *, subject: str) -> None:
        if answer.status == success:
            return
        status = answer.status
        detail = _readDetail(answer.body)
        suffix = f": {detail}" if detail else ""
        details: dict[str, Any] = {"cluster_manager_origin": self._origin, "status": status}
        if detail:
            details["detail"] = detail
        if status in (403, 404, 409):
            raise makeError(
                ErrorType.precondition,
                f"Cluster Manager at {self._origin} refused the request for {subject} (status {status}){suffix}.",
                details=details,
            )
        if status in (400, 422):
            raise makeError(
                ErrorType.validation,
                f"Cluster Manager at {self._origin} refused the request for {subject} as invalid "
                f"(status {status}){suffix}.",
                details=details,
            )
        unavailable = " Cluster Manager is unavailable; try again shortly." if status == 503 else ""
        raise makeError(
            ErrorType.dependency,
            f"Cluster Manager at {self._origin} could not answer the request for {subject} "
            f"(status {status}){suffix}.{unavailable}",
            details=details,
        )

    def _parse(self, answer: _Answer, subject: str, parser: Callable[[_Answer], Any]) -> Any:
        what: str | None = None
        try:
            return parser(answer)
        except _Malformed as exc:
            what = str(exc)
        raise makeError(
            ErrorType.dependency,
            f"Cluster Manager at {self._origin} answered the request for {subject} with something "
            f"lumectl cannot use ({what}).",
            details={"cluster_manager_origin": self._origin},
        )

    def _parseClusterList(self, answer: _Answer) -> list[ManagedCluster]:
        payload = _loadJson(answer.body)
        if not isinstance(payload, list):
            raise _Malformed("the body is not a JSON list")
        clusters: list[ManagedCluster] = []
        for entry in payload:
            cluster = _object(entry, "a cluster")
            clusterId = _string(cluster, "cluster_id", "a cluster")
            clusterName = _string(cluster, "cluster_name", "a cluster")
            state = _optionalString(cluster, "observed_state", "a cluster") or ""
            if state == OBSERVED_STATE_DELETED:
                # Gone, and its name free for another cluster: not live.
                continue
            clusters.append(
                ManagedCluster(
                    clusterUuid=clusterId,
                    clusterName=clusterName,
                    shapeName=_optionalString(cluster, "shape", "a cluster") or "",
                    state=state,
                    cloudConnectionId=_optionalString(cluster, "cloud_connection_id", "a cluster") or "",
                    # Cluster Manager's own: its origin URL when the cluster is
                    # public, else empty (boundary design section 14).
                    clusterApiUrl=_optionalString(cluster, "cluster_api_url", "a cluster") or "",
                )
            )
        return clusters


def _loadJson(raw: bytes) -> Any:
    try:
        return json.loads(raw)
    except (ValueError, RecursionError):
        pass
    raise _Malformed("the body is not JSON")


def _object(value: Any, where: str) -> dict[str, Any]:
    if not isinstance(value, dict):
        raise _Malformed(f"{where} is not a JSON object")
    return value


def _string(source: dict[str, Any], key: str, where: str) -> str:
    value = source.get(key)
    if not isinstance(value, str) or not value:
        raise _Malformed(f"{where} has no string {key}")
    return value


def _optionalString(source: dict[str, Any], key: str, where: str) -> str | None:
    value = source.get(key)
    if value is not None and not isinstance(value, str):
        raise _Malformed(f"{where} has a {key} that is not a string")
    return value


def _parseOperationId(answer: _Answer) -> str:
    return _string(_object(_loadJson(answer.body), "the answer"), "operation_id", "the answer")


def _imagePullConnectionsPath(clusterId: str) -> str:
    return f"{CLUSTERS_PATH}/{quote(clusterId, safe='')}/{IMAGE_PULL_CONNECTIONS_SEGMENT}"


def _parseImagePullConnections(answer: _Answer) -> ImagePullConnectionList:
    payload = _object(_loadJson(answer.body), "the answer")
    entries = payload.get("connections")
    if not isinstance(entries, list):
        raise _Malformed("the answer has no connections list")
    version = payload.get("version")
    # `int64` in the proto, passed through by the gateway as a JSON number.
    if isinstance(version, bool) or not isinstance(version, int):
        raise _Malformed("the answer has no integer version")
    connections = []
    where = "an image pull connection"
    for entry in entries:
        connection = _object(entry, where)
        connections.append(
            ImagePullConnection(
                attachmentId=_string(connection, "id", where),
                clusterId=_string(connection, "cluster_id", where),
                # Reaches the terminal: sanitized as the operation's text is.
                repositoryUrlPrefix=sanitizeDetail(_string(connection, "repository_url_prefix", where)),
                providerConnectionReference=(
                    _optionalString(connection, "provider_connection_reference", where) or None
                ),
                createdAt=_optionalString(connection, "created_at", where) or None,
                latestOperationId=_optionalString(connection, "latest_operation_id", where) or None,
                latestOperationStatus=(
                    _optionalString(connection, "latest_operation_status", where) or "UNSPECIFIED"
                ),
            )
        )
    return ImagePullConnectionList(connections=tuple(connections), version=version)


def _parseOperation(answer: _Answer) -> Operation:
    operation = _object(_loadJson(answer.body), "the operation")
    errorText = _optionalString(operation, "error_text", "the operation")
    steps = operation.get("steps")
    if steps is None:
        steps = []
    if not isinstance(steps, list):
        raise _Malformed("the operation has steps that are not a list")
    currentStep = _optionalString(operation, "current_step", "the operation")
    # Step identifiers reach the terminal on every spinner frame: sanitized
    # as the error text is.
    return Operation(
        operationId=_string(operation, "operation_id", "the operation"),
        status=_string(operation, "status", "the operation"),
        errorText=sanitizeDetail(errorText) if errorText else None,
        currentStep=sanitizeDetail(currentStep or "") or None,
        steps=tuple(
            OperationStep(
                name=sanitizeDetail(_string(_object(step, "an operation step"), "name", "an operation step")),
                state=_string(step, "state", "an operation step"),
            )
            for step in steps
        ),
    )


# -- the account ---------------------------------------------------------------


@dataclass(frozen=True)
class AccountState:
    """Whether the current dev domain has a usable account, and if not, why.

    `reason` is a sentence fit to show; for an expired credential it carries
    the sign-in command.
    """

    kind: str
    devDomain: str
    reason: str

    @property
    def usable(self) -> bool:
        return self.kind == ACCOUNT_USABLE


class ClusterManagerAccess:
    """The current dev domain's active account and, through it, Cluster Manager.

    `accessTokenFile` (`--access-token-file`; `$LUMECTL_AUTH_ACCESS_TOKEN_FILE`
    when not given) stands in for the account for this invocation. `fromArgs`
    is the real thing. Tests build one with their own environment
    (a config directory with a stored session), clock and a client factory
    that points the real `ClusterManagerClient` at an in-process gateway;
    there is no flag or environment variable for that, as for the
    connections commands (`ConnectionsIo`).
    """

    def __init__(
        self,
        *,
        environ: Mapping[str, str],
        devDomain: str,
        userAgent: str,
        clock: Callable[[], float] = time.time,
        clientFactory: Callable[[CallerTokenSource], ClusterManagerClient] | None = None,
        tokenSourceFactory: Callable[
            [Mapping[str, str], str, str, Callable[[], float]], CallerTokenSource
        ]
        | None = None,
        accessTokenFile: str | None = None,
        externalTokenFile: str | None = None,
        workloadIdentity: str | None = None,
        identityTokenUrl: str | None = None,
    ) -> None:
        self._environ = environ
        self._identityTokenUrl = identityTokenUrl
        # `--external-token` and `--workload-identity`, passed through to the
        # caller-token source (which reads their variables when they are unset).
        self._externalTokenFile = externalTokenFile
        self._workloadIdentity = workloadIdentity
        self._devDomain = devDomain
        self._userAgent = userAgent
        self._clock = clock
        self._clientFactory = clientFactory
        self._accessTokenFile = resolveAccessTokenFile(accessTokenFile, environ)
        self._tokenSourceFactory = (
            tokenSourceFactory if tokenSourceFactory is not None else self._defaultTokenSource
        )
        self._state: AccountState | None = None
        self._client: ClusterManagerClient | None = None

    @classmethod
    def fromArgs(
        cls,
        args: Any,
        *,
        environ: Mapping[str, str] | None = None,
        clientFactory: Callable[[CallerTokenSource], ClusterManagerClient] | None = None,
    ) -> ClusterManagerAccess:
        """The process's own: `--dev-domain` (else `$LUMESOF_DEV_DOMAIN`),
        `--access-token-file`, lumectl's `User-Agent`. `clientFactory` is a
        test's, pointing the client at an in-process gateway; `None` is
        `https://cmgr.api.<dev domain>`."""
        # Imported here: `core/user_agent.py` reads the stamped version.
        from lumecode.actgraph.lumectl.core.user_agent import lumectlUserAgent

        environ = os.environ if environ is None else environ
        return cls(
            environ=environ,
            devDomain=resolveDevDomain(args, environ),
            userAgent=lumectlUserAgent(),
            accessTokenFile=getattr(args, "access_token_file", None),
            externalTokenFile=getattr(args, "external_token", None),
            workloadIdentity=getattr(args, "workload_identity_selector", None),
            identityTokenUrl=identityTokenUrlFor(args),
            clientFactory=clientFactory,
        )

    def _defaultTokenSource(
        self, environ: Mapping[str, str], userAgent: str, devDomain: str, clock: Callable[[], float]
    ) -> CallerTokenSource:
        return callerTokenSource(
            environ=environ,
            devDomain=devDomain,
            userAgent=userAgent,
            accessTokenFile=self._accessTokenFile,
            externalTokenFile=self._externalTokenFile,
            workloadIdentity=self._workloadIdentity,
            identityTokenUrl=self._identityTokenUrl,
            clock=clock,
        )

    @property
    def devDomain(self) -> str:
        return self._devDomain

    def accountState(self) -> AccountState:
        """Read once: none stored, its credential expired, or usable.

        Raises `LumeCliError` (`11`, `12`) when the database cannot be read.
        """
        if self._state is None:
            self._state = self._readState()
        return self._state

    def _readState(self) -> AccountState:
        if self._accessTokenFile is not None or resolveExternalTokenFile(self._externalTokenFile, self._environ):
            # The file's (or the exchanged external) token stands in for the
            # account; a service refuses it if it must.
            return AccountState(kind=ACCOUNT_USABLE, devDomain=self._devDomain, reason="")
        account = readActiveAccount(environ=self._environ, devDomain=self._devDomain)
        if account is None:
            return AccountState(
                kind=ACCOUNT_NOT_SIGNED_IN,
                devDomain=self._devDomain,
                reason=f"not signed in to {self._devDomain}",
            )
        session = account.session
        if session is None:
            # A workload has no session to expire; its source mints or
            # exchanges on use, and says so when it cannot.
            return AccountState(kind=ACCOUNT_USABLE, devDomain=self._devDomain, reason="")
        if session.expiresAtUnix <= self._clock():
            return AccountState(
                kind=ACCOUNT_CREDENTIAL_EXPIRED,
                devDomain=self._devDomain,
                reason=(
                    f"the stored session for {self._devDomain} has expired; "
                    f"run {signInCommand(session)} again"
                ),
            )
        return AccountState(kind=ACCOUNT_USABLE, devDomain=self._devDomain, reason="")

    def requireClient(self) -> ClusterManagerClient:
        """The client, signed in: `15` with the sign-in instruction when no account is usable.

        The token source's own checks give the message: no session, an expired
        one, or one that cannot be used (`11`).
        """
        if self._client is not None:
            return self._client
        source = self._tokenSourceFactory(self._environ, self._userAgent, self._devDomain, self._clock)
        if self.accountState().kind == ACCOUNT_NOT_SIGNED_IN:
            raise notSignedInError(environ=self._environ, devDomain=self._devDomain)
        source.precheck()
        if self._clientFactory is not None:
            client = self._clientFactory(source)
        else:
            client = ClusterManagerClient(origin=clusterManagerUrl(self._devDomain), tokenSource=source)
        self._client = client
        return client
