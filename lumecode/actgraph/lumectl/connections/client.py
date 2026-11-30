"""Connection Gateway's Cloud Connection routes, as `lumectl connections` calls them.

`LUMECTL_DESIGN.md`, `### Connections`. Every request carries the caller token
of the active account (`auth/caller_token_source.py`: a user token
`UserTokenSource` exchanged for the stored session, a workload's, or
`--access-token-file`'s), as `Authorization: Basic` with the username `_token`
and the token as the password, and lumectl's
`User-Agent`; `customer_id` is the organization the token names
(`UserToken.organizationId`), never a flag, and is sent only on the routes that
take it:

    list          GET    /api/v1/cloud-connections?customer_id=<org>&include_disabled=true   200
    describe      GET    /api/v1/cloud-connections/{id}?customer_id=<org>                     200
    create        POST   /api/v1/cloud-connections               {customer_id, ...}          201
    setup-script  GET    /api/v1/cloud-connections/{id}/setup-script                          200
    validate      POST   /api/v1/cloud-connections/{id}/validate {customer_id, setup_outcome_code}  200
    delete        DELETE /api/v1/cloud-connections/{id}          {customer_id}               200

How each answer maps to an exit (`### Connections`, "Errors"):

- a gateway `401` whose `reason` is `user_token_expired` -- or, for a workload
  source, `authentication_required`, which conngw-grpc answers for an expired
  service token -- : the caller token source is refreshed once (`refresh()`; an access token file never is: `15`)
  and the request retried once; any other `401`, or a second one: `15`, with
  the source's sign-in instruction;
- `403`, `404`: `15`, naming the connection;
- `409`: `15`, with the gateway's `detail` -- except `validate`'s send-back
  `409`, which is a `ValidationOutcome`;
- `422`: `10`, with the gateway's `detail` -- except `validate`'s failure-class
  `422`, which is a `ValidationOutcome`;
- `5xx`, a `3xx` (no redirect is followed), any other status, a `2xx` other
  than the route's own, a body lumectl cannot use, no answer: `12`;
- `validate` only: a failure while reading the answer, a body lumectl cannot
  use, or a `5xx` adds that the validation may still have been recorded; a
  failure to connect or send adds nothing (`validateConnection`);
- the token source's own errors (`11`, `12`, `15`, naming the Auth API
  origin) are raised unchanged.

Every message and `details` names the gateway origin and, when there is one,
the connection id. None carries the user token, the session cookie or the
setup script; the gateway's `detail` is shown only through `sanitizeDetail`.
Requests are logged at `DEBUG`, method, path and status only.

An `https://` origin is reached through a urllib opener built as the token
exchange's (`buildOpener`), so the same proxy settings (`HTTPS_PROXY`,
`NO_PROXY`) apply to both; `unix:///` (tests only) is never proxied.

The transport, the one retry, the generic rows of the table above and the
body helpers are `ServiceClient`'s (`services/client.py`); this module adds
the routes, the types, `validate`'s outcomes and its may-be-recorded note.
"""

from __future__ import annotations

from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
import logging
from typing import Any
from urllib.parse import quote

from lumecode.actgraph.lumectl.auth.caller_token_source import CallerTokenSource
from lumecode.actgraph.lumectl.core.errors import ErrorType, makeError
from lumecode.actgraph.lumectl.services.client import (
    MAX_RESPONSE_BYTES,
    SCRIPT_VERSION_HEADER,
    Answer,
    Malformed,
    ServiceClient,
    deriveServiceOrigin,
    expectObject,
    expectOptionalString,
    expectString,
    jsonObjectOrNone,
    jsonValue,
)

__all__ = [
    "CLOUD_CONNECTIONS_PATH",
    "GATEWAY_TIMEOUT_SECONDS",
    "SCP_ROUTE_TIMEOUT_SECONDS",
    "VALIDATION_FAILURE_CLASS",
    "VALIDATION_RECORDED",
    "VALIDATION_SENT_BACK",
    "PURPOSE_PLATFORM",
    "PURPOSE_WORKLOAD",
    "Check",
    "Connection",
    "ConnectionGatewayClient",
    "SetupScript",
    "ValidationOutcome",
    "ValidationSummary",
    "gatewayOriginFor",
]

# `connection_gateway.core.gateway_routes.CLOUD_CONNECTIONS_ROUTE_PREFIX`,
# written out: lumectl depends on Connection Gateway only for its stdlib-only
# setup-code grammar, never its routes.
CLOUD_CONNECTIONS_PATH = "/api/v1/cloud-connections"
GATEWAY_TIMEOUT_SECONDS = 30.0
# `validate` and `setup-script`: the gateway waits on Scope Credential Provider
# inside both requests. SCP's RPC is bounded at 120 s
# (`connection_gateway/gateway/scp_client.py`, `rpc_timeout_seconds`); the rest
# of the request (the identity-token mint, the cloud-connection-grpc calls) is
# not, and Cloud Run allows `conngw-api` 300 s
# (`services/service_deployments/cloudconnections/services.yaml`,
# `timeoutSeconds`). The public edge may cut sooner (Cloudflare answers `524`
# after about 100 s), in which case the edge's answer comes first.
SCP_ROUTE_TIMEOUT_SECONDS = 150.0

# `Connection.purpose`: the gateway's JSON names (CONNECTION_GATEWAY_DESIGN.md
# section 7). Set at create and never changed.
PURPOSE_PLATFORM = "PLATFORM"
PURPOSE_WORKLOAD = "WORKLOAD"
# Reads tolerate a gateway that predates purpose: it answers no `purpose`, and
# `cc_client` answers `UNSPECIFIED` for a conngw-grpc older than it; every
# connection either holds was created `PLATFORM` (`cc_client`'s
# `_CREATED_UNSPECIFIED_READS_AS`). `create` (and so `setup`) needs a gateway
# from #8846 on: an older one answers 422 to the unknown `purpose` field.
_PURPOSE_UNSPECIFIED = "UNSPECIFIED"

# `ValidationOutcome.kind`.
VALIDATION_RECORDED = "recorded"
VALIDATION_SENT_BACK = "sentBack"
VALIDATION_FAILURE_CLASS = "failureClass"

_LOG = logging.getLogger(__name__)

_SERVICE_NAME = "Connection Gateway"
# SVCDEP's route namespace for `conngw-api` (`### Connections`, "Which servers").
_GATEWAY_HOST_PREFIX = "conngw.api."

_SETUP_SCRIPT_MEDIA_TYPE = "text/x-shellscript"

# The shared client's, under the names `connections_client_test` imports.
_Answer = Answer
_MAX_RESPONSE_BYTES = MAX_RESPONSE_BYTES

# Added to `validate`'s failures once the gateway may have processed the
# request (`validateConnection`).
_MAY_BE_RECORDED_NOTE = (
    "The validation may still have been recorded; describe the connection to see its status."
)

_LIST_SUBJECT = "the connections list"
_CREATE_SUBJECT = "a new connection"


def gatewayOriginFor(authUrl: str) -> str:
    """`https://auth.api.<domain>[:port]` -> `https://conngw.api.<domain>[:port]`.

    The same scheme, domain and port, with the leading `auth.api.` host labels
    replaced by `conngw.api.` (as `login.deriveAppUrl` derives the web app).
    Any other host has no gateway to derive: a configuration error (`11`)
    naming it, before any request (`deriveServiceOrigin`).
    """
    return deriveServiceOrigin(authUrl, _GATEWAY_HOST_PREFIX, serviceName=_SERVICE_NAME)


# -- what the gateway answers ------------------------------------------------


@dataclass(frozen=True)
class Check:
    """One check of a validation: `status` is `NOT_RUN`, `RUNNING`, `SUCCEEDED` or `FAILED`."""

    name: str
    status: str
    message: str


@dataclass(frozen=True)
class ValidationSummary:
    """A connection's latest validation, as the gateway records it."""

    status: str
    lastValidatedAt: str | None
    lastErrorCode: str | None
    lastErrorMessage: str | None
    checks: tuple[Check, ...]


@dataclass(frozen=True)
class Connection:
    """A Cloud Connection as the gateway answers it (`cc_client._connectionToDict`).

    `serviceAccountEmail` is the customer's account the setup script sets up
    (`gcp_config.customer_service_account_email`), not Lumesof's identity.
    `purpose` is `PURPOSE_PLATFORM` or `PURPOSE_WORKLOAD`; an answer without
    one, or with `UNSPECIFIED`, reads as `PURPOSE_PLATFORM`.
    """

    id: str
    customerId: str
    displayName: str
    status: str
    purpose: str
    projectId: str
    serviceAccountEmail: str
    serviceAccountSource: str
    serviceAccountLocked: bool
    projectNumber: int | None
    lastValidation: ValidationSummary | None


@dataclass(frozen=True)
class SetupScript:
    """The setup script SCP rendered for a connection; `text` is never in a repr."""

    text: str = field(repr=False)
    version: str
    # `""` when the gateway's header is empty.
    serviceAccountEmail: str


@dataclass(frozen=True)
class ValidationOutcome:
    """What `validate` answered, as the gateway said it; lumectl adds no status.

    - `VALIDATION_RECORDED` (`200`): the recorded validation -- `connection`
      (`ACTIVE` or `VALIDATION_FAILED`) and `summary`;
    - `VALIDATION_SENT_BACK` (`409` with `setup_code_class`): back to the
      script -- `detail`, `setupCodeClass`, `serviceAccountEmail`;
    - `VALIDATION_FAILURE_CLASS` (`422` with `setup_code_class`): a class that
      is not retryable, recorded `FAILED` -- `detail`, `setupCodeClass`,
      `requiredChange`.

    Fields a kind does not set are `None`. The strings are the gateway's,
    unchanged.
    """

    kind: str
    connection: Connection | None = None
    summary: ValidationSummary | None = None
    detail: str | None = None
    setupCodeClass: str | None = None
    serviceAccountEmail: str | None = None
    requiredChange: str | None = None


# -- the client --------------------------------------------------------------


class ConnectionGatewayClient(ServiceClient):
    """Connection Gateway's Cloud Connection routes for the active account.

    Synchronous and blocking (standard-library HTTP, one connection per
    request); a caller on an event loop runs it off the loop, as it does
    `UserTokenSource`. A request waits `requestTimeoutSeconds` for an answer,
    `validate` and `setup-script` `scpRouteTimeoutSeconds` (the gateway waits
    on Scope Credential Provider inside them); production uses the defaults.
    `onResponse(method, pathWithQuery, status)` is called once for every HTTP
    response received, retries included; it is given neither headers nor the
    token.
    """

    def __init__(
        self,
        *,
        gatewayOrigin: str,
        tokenSource: CallerTokenSource,
        onResponse: Callable[[str, str, int], None] | None = None,
        requestTimeoutSeconds: float = GATEWAY_TIMEOUT_SECONDS,
        scpRouteTimeoutSeconds: float = SCP_ROUTE_TIMEOUT_SECONDS,
    ) -> None:
        super().__init__(
            origin=gatewayOrigin,
            tokenSource=tokenSource,
            onResponse=onResponse,
            requestTimeoutSeconds=requestTimeoutSeconds,
            serviceName=_SERVICE_NAME,
            originDetailKey="gateway_origin",
            resourceIdDetailKey="cloud_connection_id",
            logger=_LOG,
        )
        self._scpRouteTimeoutSeconds = scpRouteTimeoutSeconds

    @property
    def gatewayOrigin(self) -> str:
        return self._origin

    # -- routes ------------------------------------------------------------

    def listConnections(self) -> list[Connection]:
        """The organization's live connections, `DISABLED` ones included."""
        answer = self._call(
            "GET",
            CLOUD_CONNECTIONS_PATH,
            subject=_LIST_SUBJECT,
            customerIn="query",
            # Never `include_deleted`: a deleted connection is gone to lumectl.
            query={"include_disabled": "true"},
        )
        self._expectStatus(answer, 200, subject=_LIST_SUBJECT)
        return self._parse(answer, _LIST_SUBJECT, None, _parseConnectionList)

    def findByName(self, displayName: str) -> Connection | None:
        """The live connection named exactly `displayName`, or `None`.

        Display names are unique per organization among live connections; two
        matches are an answer lumectl cannot use (`12`).
        """
        matches = [connection for connection in self.listConnections() if connection.displayName == displayName]
        if len(matches) > 1:
            raise self._unusable(_LIST_SUBJECT, None, f"{len(matches)} connections share one display name")
        return matches[0] if matches else None

    def describeConnection(self, connectionId: str) -> Connection:
        subject = _connectionSubject(connectionId)
        answer = self._call(
            "GET",
            _connectionPath(connectionId),
            subject=subject,
            resourceId=connectionId,
            customerIn="query",
        )
        self._expectStatus(answer, 200, subject=subject, resourceId=connectionId)
        return self._parse(answer, subject, connectionId, lambda a: _parseConnection(jsonValue(a)))

    def createConnection(
        self,
        *,
        displayName: str,
        projectId: str,
        purpose: str,
        allowedRegions: Sequence[str] = (),
    ) -> Connection:
        """Register a connection; Lumesof names its service account (no `service_account_id`).

        `purpose` is `PURPOSE_PLATFORM` or `PURPOSE_WORKLOAD`, sent as is. A
        gateway whose conngw-grpc cannot store it answers `503` with its own
        message (the error table's `12`); it is not retried.
        """
        answer = self._call(
            "POST",
            CLOUD_CONNECTIONS_PATH,
            subject=_CREATE_SUBJECT,
            customerIn="body",
            body={
                "display_name": displayName,
                "gcp_config": {"project_id": projectId, "allowed_regions": list(allowedRegions)},
                "purpose": purpose,
            },
        )
        self._expectStatus(answer, 201, subject=_CREATE_SUBJECT)
        return self._parse(answer, _CREATE_SUBJECT, None, lambda a: _parseConnection(jsonValue(a)))

    def fetchSetupScript(self, connectionId: str) -> SetupScript:
        """The script SCP rendered for the connection. The route takes no `customer_id`."""
        subject = _connectionSubject(connectionId)
        answer = self._call(
            "GET",
            f"{_connectionPath(connectionId)}/setup-script",
            subject=subject,
            resourceId=connectionId,
            customerIn=None,
            accept=_SETUP_SCRIPT_MEDIA_TYPE,
            timeoutSeconds=self._scpRouteTimeoutSeconds,
        )
        self._expectStatus(answer, 200, subject=subject, resourceId=connectionId)
        return self._parse(answer, subject, connectionId, _parseSetupScript)

    def validateConnection(self, connectionId: str, *, setupCode: str | None = None) -> ValidationOutcome:
        """Ask the gateway to validate the connection, with the script's code if given.

        `setupCode` is sent exactly as given; `None` sends `""`, the gateway's
        "no code". Its grammar is not checked here.

        Once the request is sent, the gateway goes on with it whether or not
        lumectl waits. So a failure while reading the answer (no answer in
        time, the connection reset, a broken answer), an answer lumectl
        cannot use, or a `5xx` says the validation may still have been
        recorded. A failure to connect or send (refused, the TLS handshake, a
        proxy's tunnel, a request that could not be built) says nothing of
        it: the gateway never had the request.
        """
        subject = _connectionSubject(connectionId)
        note = _MAY_BE_RECORDED_NOTE
        answer = self._call(
            "POST",
            f"{_connectionPath(connectionId)}/validate",
            subject=subject,
            resourceId=connectionId,
            customerIn="body",
            body={"setup_outcome_code": "" if setupCode is None else setupCode},
            timeoutSeconds=self._scpRouteTimeoutSeconds,
            processedNote=note,
        )
        if answer.status == 200:
            return self._parse(answer, subject, connectionId, _parseRecordedOutcome, processedNote=note)
        if answer.status in (409, 422):
            outcome = self._parse(answer, subject, connectionId, _parseSetupCodeOutcome, processedNote=note)
            if outcome is not None:
                return outcome
        raise self._statusError(answer, subject=subject, resourceId=connectionId, serverFailureNote=note)

    def deleteConnection(self, connectionId: str) -> None:
        subject = _connectionSubject(connectionId)
        answer = self._call(
            "DELETE",
            _connectionPath(connectionId),
            subject=subject,
            resourceId=connectionId,
            customerIn="body",
            body={},
        )
        self._expectStatus(answer, 200, subject=subject, resourceId=connectionId)
        self._parse(answer, subject, connectionId, _parseDeleted)


# -- reading bodies ----------------------------------------------------------


def _connectionSubject(connectionId: str) -> str:
    return f"connection {connectionId}"


def _connectionPath(connectionId: str) -> str:
    if not connectionId:
        raise makeError(ErrorType.validation, "A connection id is required.")
    return f"{CLOUD_CONNECTIONS_PATH}/{quote(connectionId, safe='')}"


def _parseCheck(value: Any) -> Check:
    check = expectObject(value, "a check")
    return Check(
        name=expectString(check, "name", "a check"),
        status=expectString(check, "status", "a check"),
        message=expectString(check, "message", "a check"),
    )


def _parseSummary(value: Any) -> ValidationSummary:
    summary = expectObject(value, "validation_summary")
    checks = summary.get("checks")
    if not isinstance(checks, list):
        raise Malformed("validation_summary has no checks list")
    return ValidationSummary(
        status=expectString(summary, "status", "validation_summary"),
        lastValidatedAt=expectOptionalString(summary, "last_validated_at", "validation_summary"),
        lastErrorCode=expectOptionalString(summary, "last_error_code", "validation_summary"),
        lastErrorMessage=expectOptionalString(summary, "last_error_message", "validation_summary"),
        checks=tuple(_parseCheck(check) for check in checks),
    )


def _parseConnection(value: Any) -> Connection:
    connection = expectObject(value, "a connection")
    gcpConfig = expectObject(connection.get("gcp_config"), "gcp_config")
    locked = gcpConfig.get("service_account_locked")
    if not isinstance(locked, bool):
        raise Malformed("gcp_config has no boolean service_account_locked")
    projectNumber = gcpConfig.get("project_number")
    if projectNumber is not None and (isinstance(projectNumber, bool) or not isinstance(projectNumber, int)):
        raise Malformed("gcp_config has a project_number that is not an integer")
    summary = connection.get("validation_summary")
    purpose = expectOptionalString(connection, "purpose", "a connection")
    if purpose in (None, _PURPOSE_UNSPECIFIED):
        purpose = PURPOSE_PLATFORM
    return Connection(
        id=expectString(connection, "id", "a connection"),
        customerId=expectString(connection, "customer_id", "a connection"),
        displayName=expectString(connection, "display_name", "a connection"),
        status=expectString(connection, "status", "a connection"),
        purpose=purpose,
        projectId=expectString(gcpConfig, "project_id", "gcp_config"),
        serviceAccountEmail=expectString(gcpConfig, "customer_service_account_email", "gcp_config"),
        serviceAccountSource=expectString(gcpConfig, "service_account_source", "gcp_config"),
        serviceAccountLocked=locked,
        projectNumber=projectNumber,
        lastValidation=None if summary is None else _parseSummary(summary),
    )


def _parseConnectionList(answer: Answer) -> list[Connection]:
    payload = jsonValue(answer)
    if not isinstance(payload, list):
        raise Malformed("the body is not a JSON array")
    return [_parseConnection(item) for item in payload]


def _parseSetupScript(answer: Answer) -> SetupScript:
    mediaType = (answer.contentType or "").partition(";")[0].strip().lower()
    if mediaType != _SETUP_SCRIPT_MEDIA_TYPE:
        raise Malformed(f"the body is not {_SETUP_SCRIPT_MEDIA_TYPE}")
    if answer.scriptVersion is None:
        raise Malformed(f"no {SCRIPT_VERSION_HEADER} header")
    # Raised after the `except`: the `UnicodeDecodeError`'s `object` is the script.
    text: str | None = None
    try:
        text = answer.body.decode("utf-8")
    except UnicodeDecodeError:
        pass
    if text is None:
        raise Malformed("the script is not UTF-8")
    return SetupScript(
        text=text,
        version=answer.scriptVersion,
        serviceAccountEmail=answer.serviceAccount or "",
    )


def _parseRecordedOutcome(answer: Answer) -> ValidationOutcome:
    # `200` `{cloud_connection, validation_summary}` (`cc_client`,
    # `async_recordCloudConnectionValidation`).
    payload = expectObject(jsonValue(answer), "the body")
    return ValidationOutcome(
        kind=VALIDATION_RECORDED,
        connection=_parseConnection(payload.get("cloud_connection")),
        summary=_parseSummary(payload.get("validation_summary")),
    )


def _parseSetupCodeOutcome(answer: Answer) -> ValidationOutcome | None:
    """A `409` send-back or `422` failure class, or `None` for any other `409`/`422`.

    Both carry `setup_code_class` (`gateway_app._sendBackResponse` and the
    failure-class answer of `async_validateCloudConnection`); a plain `409`
    or `422` (`{detail}`, a malformed code's `{detail, setup_code_error}`,
    FastAPI's body validation) does not, and follows the error table.
    """
    payload = jsonObjectOrNone(answer.body)
    if payload is None or "setup_code_class" not in payload:
        return None
    if answer.status == 409:
        return ValidationOutcome(
            kind=VALIDATION_SENT_BACK,
            detail=expectString(payload, "detail", "the send-back answer"),
            setupCodeClass=expectString(payload, "setup_code_class", "the send-back answer"),
            serviceAccountEmail=expectString(payload, "service_account_email", "the send-back answer"),
        )
    return ValidationOutcome(
        kind=VALIDATION_FAILURE_CLASS,
        detail=expectString(payload, "detail", "the failure-class answer"),
        setupCodeClass=expectString(payload, "setup_code_class", "the failure-class answer"),
        requiredChange=expectString(payload, "required_change", "the failure-class answer"),
    )


def _parseDeleted(answer: Answer) -> None:
    # `200` `{cloud_connection_id, deleted}` (`cc_client`, `async_deleteCloudConnection`).
    payload = expectObject(jsonValue(answer), "the body")
    if payload.get("deleted") is not True:
        raise Malformed("deleted is not true")
