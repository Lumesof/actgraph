"""`lumectl connections` list, describe, create, setup-script, validate and delete.

`LUMECTL_DESIGN.md`, `### Connections`. Each command is a keyword-only function
taking a `ConnectionsIo` (everything it touches outside the process) and
returning a `CommandResponse`; every failure is a `LumeCliError`.

Signed in first: every command opens the gateway through `_openGateway` before
it does anything else -- the local setup-code check, resolving the name,
prompting, writing. The gate reads the stored session, derives the gateway
origin from it, and exchanges it for a user token, which the client then
reuses: one exchange per command.

Display names are resolved to ids through `list`. Strings lumectl prints from
the gateway's answers pass through `printable` in the text `message`; the
JSON `data` keeps them raw.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
import dataclasses
from dataclasses import dataclass
import logging
import os
from pathlib import Path
import shlex
import shutil
import sys
import time
from typing import Any
import uuid

from lumecode.actgraph.connection_gateway.gateway.setup_code import COMPLETE, SetupCodeError, parseSetupCode
from lumecode.actgraph.lumectl.auth.caller_token_source import (
    ACCESS_TOKEN_FILE_ENV_VAR,
    EXTERNAL_TOKEN_FILE_ENV_VAR,
    WORKLOAD_IDENTITY_ENV_VAR,
    CallerTokenSource,
)
from lumecode.actgraph.lumectl.auth.user_token_source import UserTokenSource
from lumecode.actgraph.lumectl.connections.client import (
    VALIDATION_FAILURE_CLASS,
    VALIDATION_RECORDED,
    VALIDATION_SENT_BACK,
    Check,
    Connection,
    ConnectionGatewayClient,
    ValidationOutcome,
    ValidationSummary,
    gatewayOriginFor,
)
from lumecode.actgraph.lumectl.connections.setup_code import meaningOf
from lumecode.actgraph.lumectl.core.environments import (
    DEV_DOMAIN_ENV_VAR,
    connectionGatewayUrl,
)
from lumecode.actgraph.lumectl.core.printable import printable
from lumecode.actgraph.lumectl.core.spinner import Spinner
from lumecode.actgraph.lumectl.core.errors import ErrorType, LumeCliError, makeError
from lumecode.actgraph.lumectl.core.types import CommandResponse
from lumecode.actgraph.lumectl.services.commands import ServiceIo, openService
from lumecode.actgraph.lumectl.services.commands import askYesNo as _askYesNo
from lumecode.actgraph.lumectl.services.commands import writeAtomically as _writeAtomically

__all__ = [
    "ConnectionsIo",
    "cleanupGuidance",
    "runCreate",
    "runDelete",
    "runDescribe",
    "runList",
    "runSetupScript",
    "runValidate",
    "validateWithPropagationRetry",
]

_LOG = logging.getLogger(__name__)

# The names the setup script gives what it makes in the customer's project
# (`scope_credential_provider/setup/gcp_setup.sh.tmpl`): `POOL_ID` (line 47),
# `PROVIDER_ID` (line 49), `TOKEN_CREATOR_ROLE` (line 46), the account's
# `SERVICE_ACCOUNT_DESCRIPTION` (line 45, set on creation at lines 399-401),
# and the impersonation grant's member under the pool (lines 570-576).
_POOL_ID = "lumesof-connections"
_PROVIDER_ID = "lumesof-oidc"
_TOKEN_CREATOR_ROLE = "roles/iam.serviceAccountTokenCreator"
_DESCRIPTION_PREFIX = "lumesof-connection:"
_SUBJECT_MEMBER_PATH = f"workloadIdentityPools/{_POOL_ID}/subject/"

# `gcp_config.service_account_source` (`cloud_connection_types.proto`).
_SOURCE_GENERATED = "GENERATED"
_SOURCE_CUSTOMER = "CUSTOMER"

# A `COMPLETE` setup code means the script just made (or verified) the grant
# that lets this connection's Lumesof identity impersonate the account. Google
# IAM can take minutes to apply a new grant, so a federation failure answered
# right after such a code is validated again every `_PROPAGATION_POLL_SECONDS`
# until the next wait would end more than `_PROPAGATION_BUDGET_SECONDS` after
# the first answer (`validateWithPropagationRetry`). A uniform poll: this is
# propagation delay, not congestion.
_PROPAGATION_POLL_SECONDS = 15
_PROPAGATION_BUDGET_SECONDS = 300
_PROPAGATION_LABEL = "Waiting for IAM to apply the connection's new grant"
# SCP's `error_codes.GCP_FEDERATION_FAILED` (`scope_credential_provider/core/
# error_codes.py`), as the gateway records it in `last_error_code`.
_FEDERATION_FAILED_CODE = "GCP_FEDERATION_FAILED"


def _defaultClient(source: CallerTokenSource) -> ConnectionGatewayClient:
    # A user's gateway is derived from the Auth API Server the session came
    # from; a workload's, or an access token file's, from the dev domain.
    if isinstance(source, UserTokenSource):
        origin = gatewayOriginFor(source.authUrl)
    else:
        origin = connectionGatewayUrl(source.devDomain)
    return ConnectionGatewayClient(gatewayOrigin=origin, tokenSource=source)


def _defaultWhich(name: str, path: str | None) -> str | None:
    return shutil.which(name, path=path)


@dataclass(frozen=True)
class ConnectionsIo(ServiceIo):
    """Everything a `connections` command touches outside its own process state.

    `ServiceIo`'s fields, then the gateway client's factory and `which`.
    `fromProcess` is the real thing. Tests pass their own environment (a
    config directory with a stored session), streams, working directory, and
    factories that point the client at an in-process gateway; there is no flag
    or environment variable for that. Relative script paths resolve against
    `workingDirectory`, which only `setup-script` reads, and only when it
    needs one (`_resolveTarget`).
    """

    clientFactory: Callable[[CallerTokenSource], ConnectionGatewayClient] = _defaultClient
    # `which(name, path)`: the executable `name` on the search path `path`, or
    # `None`. `setup --run` passes `environ`'s `PATH` (`os.defpath` when it
    # has none), never `None`, which would read the process's own.
    which: Callable[[str, str | None], str | None] = _defaultWhich
    # The waits between validations while IAM applies a new grant
    # (`validateWithPropagationRetry`) use only these two: tests pass a fake
    # clock whose `sleep` advances its `monotonic`.
    sleep: Callable[[float], None] = time.sleep
    monotonic: Callable[[], float] = time.monotonic

    @classmethod
    def fromProcess(
        cls,
        *,
        userAgent: str,
        devDomain: str | None = None,
        accessTokenFile: str | None = None,
        externalTokenFile: str | None = None,
        workloadIdentity: str | None = None,
        identityTokenUrl: str | None = None,
    ) -> ConnectionsIo:
        """The process's own `ConnectionsIo`.

        `devDomain` (the resolved `--dev-domain`) is folded into a copy of the
        environment as `$LUMESOF_DEV_DOMAIN`, so the token source reads that
        dev domain's active account; `accessTokenFile` (`--access-token-file`)
        as `$LUMECTL_AUTH_ACCESS_TOKEN_FILE`, so the flag wins over the
        variable. `os.environ` itself is never changed.
        """
        environ: Mapping[str, str] = os.environ
        if devDomain is not None:
            environ = {**environ, DEV_DOMAIN_ENV_VAR: devDomain}
        if accessTokenFile is not None and accessTokenFile.strip():
            environ = {**environ, ACCESS_TOKEN_FILE_ENV_VAR: accessTokenFile}
        # `--external-token` and `--workload-identity` the same way, over their variables.
        if externalTokenFile is not None and externalTokenFile.strip():
            environ = {**environ, EXTERNAL_TOKEN_FILE_ENV_VAR: externalTokenFile}
        if workloadIdentity is not None and workloadIdentity.strip():
            environ = {**environ, WORKLOAD_IDENTITY_ENV_VAR: workloadIdentity}
        return cls(
            environ=environ,
            userAgent=userAgent,
            stdin=sys.stdin,
            stderr=sys.stderr,
            identityTokenUrl=identityTokenUrl,
        )


# -- the commands ----------------------------------------------------------


def runList(*, io: ConnectionsIo, purpose: str | None = None) -> CommandResponse:
    """The organization's connections; with `purpose` (`PLATFORM` or `WORKLOAD`), only those.

    The filter is lumectl's, over the gateway's whole list.
    """
    _source, client = _openGateway(io)
    connections = sorted(
        (connection for connection in client.listConnections() if purpose is None or connection.purpose == purpose),
        key=lambda connection: (connection.displayName, connection.id),
    )
    data = {
        "connections": [
            {
                "id": connection.id,
                "display_name": connection.displayName,
                "status": connection.status,
                "purpose": connection.purpose,
                "project_id": connection.projectId,
                "last_validated_at": _lastValidatedAt(connection),
            }
            for connection in connections
        ]
    }
    if not connections:
        message = "No connections." if purpose is None else f"No {purpose} connections."
    else:
        rows = [("NAME", "STATUS", "PURPOSE", "PROJECT", "LAST VALIDATED", "ID")]
        rows.extend(
            (
                printable(connection.displayName),
                printable(connection.status),
                printable(connection.purpose),
                printable(connection.projectId),
                printable(_lastValidatedAt(connection) or "never"),
                printable(connection.id),
            )
            for connection in connections
        )
        widths = [max(len(row[column]) for row in rows) for column in range(len(rows[0]))]
        table = ["  ".join(cell.ljust(width) for cell, width in zip(row, widths)).rstrip() for row in rows]
        count = len(connections)
        message = "\n".join([f"{count} connection{'' if count == 1 else 's'}:", *table])
    return CommandResponse(command="connections list", success=True, message=message, data=data)


def runDescribe(*, name: str, io: ConnectionsIo) -> CommandResponse:
    _source, client = _openGateway(io)
    connection = client.describeConnection(_resolve(client, name).id)
    lines = [
        f"Name: {printable(connection.displayName)}",
        f"ID: {printable(connection.id)}",
        f"Status: {printable(connection.status)}",
        f"Purpose: {printable(connection.purpose)}",
        f"Project: {printable(connection.projectId)}",
        f"Project number: {'not recorded' if connection.projectNumber is None else connection.projectNumber}",
        f"Service account: {printable(connection.serviceAccountEmail)}",
        f"Account source: {printable(connection.serviceAccountSource)}",
        f"Name locked: {'yes' if connection.serviceAccountLocked else 'no'}",
    ]
    summary = connection.lastValidation
    if summary is None:
        lines.append("Last validation: never")
    else:
        lines.append(
            f"Last validation: {printable(summary.status)}, {printable(summary.lastValidatedAt or 'never')}"
        )
        lines.extend(_errorLines(summary))
        lines.extend(_checkLines(summary.checks))
    return CommandResponse(
        command="connections describe",
        success=True,
        message="\n".join(lines),
        data={
            "id": connection.id,
            "display_name": connection.displayName,
            "status": connection.status,
            "purpose": connection.purpose,
            "project_id": connection.projectId,
            "project_number": connection.projectNumber,
            "service_account_email": connection.serviceAccountEmail,
            "service_account_source": connection.serviceAccountSource,
            "service_account_locked": connection.serviceAccountLocked,
            "last_validation": None if summary is None else _summaryData(summary),
        },
    )


def runCreate(
    *, name: str, gcpProject: str, purpose: str, regions: Sequence[str], io: ConnectionsIo
) -> CommandResponse:
    """Register the connection with `purpose` (`PLATFORM` or `WORKLOAD`).

    No pre-check: a duplicate is the gateway's `409` (`15`).
    """
    _source, client = _openGateway(io)
    connection = client.createConnection(
        displayName=name, projectId=gcpProject, purpose=purpose, allowedRegions=list(regions)
    )
    printableName = printable(connection.displayName)
    lines = [
        f"Created connection {printableName} ({printable(connection.id)}).",
        f"Status: {printable(connection.status)}",
        f"Purpose: {printable(connection.purpose)}",
        f"Project: {printable(connection.projectId)}",
        f"Next: lumectl connections setup-script -- {shlex.quote(printableName)}",
    ]
    return CommandResponse(
        command="connections create",
        success=True,
        message="\n".join(lines),
        data={
            "id": connection.id,
            "display_name": connection.displayName,
            "status": connection.status,
            "purpose": connection.purpose,
            "project_id": connection.projectId,
        },
    )


def runSetupScript(*, name: str, outputPath: str | None, io: ConnectionsIo) -> CommandResponse:
    """Save the connection's setup script, `0600`, replacing the target atomically. Never runs it."""
    _source, client = _openGateway(io)
    connection = _resolve(client, name)
    script = client.fetchSetupScript(connection.id)
    target = _resolveTarget(io.workingDirectory, outputPath, connection, details=_details(client, connection))
    reason = _writeAtomically(script.text, target)
    if reason is not None:
        raise makeError(
            ErrorType.config,
            f"Could not write the setup script for {printable(connection.displayName)} "
            f"({printable(connection.id)}) to {target}: {reason}.",
            details=_details(client, connection),
        )
    serviceAccount = script.serviceAccountEmail or connection.serviceAccountEmail
    lines = [
        f"Saved the setup script for {printable(connection.displayName)} ({printable(connection.id)}) "
        f"to {target}.",
        f"Version: {printable(script.version)}",
        f"Service account: {printable(serviceAccount)}",
        f"Run: bash {shlex.quote(str(target))}",
    ]
    return CommandResponse(
        command="connections setup-script",
        success=True,
        message="\n".join(lines),
        data={
            "id": connection.id,
            "path": str(target),
            "version": script.version,
            "service_account_email": serviceAccount,
        },
    )


def runValidate(*, name: str, setupCode: str | None, io: ConnectionsIo) -> CommandResponse:
    """Validate the connection; exit `0` only when it is `ACTIVE`.

    A `setupCode` is stripped of surrounding whitespace and checked with the
    gateway's own grammar after the gate and before any gateway request: a
    malformed one is `10`, and nothing is recorded.
    """
    _source, client = _openGateway(io)
    code: str | None = None
    if setupCode is not None:
        code = setupCode.strip()
        refusal: SetupCodeError | None = None
        try:
            parseSetupCode(code)
        except SetupCodeError as exc:
            refusal = exc
        if refusal is not None:
            raise makeError(
                ErrorType.validation,
                f"The setup code is malformed ({refusal.reason}): {refusal.message}",
                details={"gateway_origin": client.gatewayOrigin, "display_name": name},
            )
    connection = _resolve(client, name)
    outcome, lines, error = validateWithPropagationRetry(client, connection, code, io)
    if error is not None:
        raise error
    recorded = outcome.connection
    summary = outcome.summary
    return CommandResponse(
        command="connections validate",
        success=True,
        message="\n".join(lines),
        data={
            "id": recorded.id,
            "display_name": recorded.displayName,
            "status": recorded.status,
            "checks": [_checkData(check) for check in summary.checks],
        },
    )


def runDelete(*, name: str, yes: bool, io: ConnectionsIo) -> CommandResponse:
    """Delete the connection, after a confirmation on stderr unless `yes`; then the GCP cleanup guidance."""
    _source, client = _openGateway(io)
    connection = _resolve(client, name)
    if not yes:
        _confirmDelete(client, connection, io)
    client.deleteConnection(connection.id)
    guidance = cleanupGuidance(connection)
    lines = [
        f"Deleted {printable(connection.displayName)} ({printable(connection.id)}).",
        "Cleanup in the GCP project (lumectl changes nothing there):",
        *(f"- {printable(line)}" for line in guidance),
    ]
    return CommandResponse(
        command="connections delete",
        success=True,
        message="\n".join(lines),
        data={
            "id": connection.id,
            "display_name": connection.displayName,
            "deleted": True,
            "cleanup": guidance,
        },
    )


def cleanupGuidance(connection: Connection) -> list[str]:
    """What the setup script made in the customer's project, for the user to remove. Pure.

    By `serviceAccountSource` (`### Connections`, `delete`): a `GENERATED`
    account is Lumesof's and is removed with its grants; a `CUSTOMER` account
    is the customer's own and only the grants made for Lumesof are listed;
    any other source gets the `CUSTOMER` guidance, since lumectl cannot tell.
    The shared pool and provider are always named, never listed for removal.
    """
    email = connection.serviceAccountEmail
    project = connection.projectId
    listGrants = shlex.join(
        [
            "gcloud",
            "projects",
            "get-iam-policy",
            project,
            "--flatten=bindings",
            f"--filter=bindings.members:serviceAccount:{email}",
            "--format=table(bindings.role)",
        ]
    )
    if connection.serviceAccountSource == _SOURCE_GENERATED:
        lines = [
            f"If you ran the setup script, it created the service account {email}; its description is "
            f"{_DESCRIPTION_PREFIX}{connection.id} — check it before deleting.",
            f"Remove the project role grants of the service account {email} first. List them with: {listGrants}",
            f"Then delete the service account {email}; that also removes its own IAM policy, including the "
            f"{_TOKEN_CREATOR_ROLE} grant that let this connection's Lumesof identity impersonate it.",
        ]
    else:
        lines = [
            f"The service account {email} is yours and is not listed for removal.",
            f"Remove the project role grants Lumesof's setup added to {email}. The script bound only roles "
            f"that were missing, so keep any you granted yourself. List them with: {listGrants}",
            f"Each Lumesof connection that uses {email} has its own {_TOKEN_CREATOR_ROLE} grant on it, with a "
            f"member under {_SUBJECT_MEMBER_PATH}. lumectl cannot tell which is this connection's: if no other "
            "Lumesof connection uses this account, remove those grants; otherwise leave them. List them with: "
            f"{shlex.join(['gcloud', 'iam', 'service-accounts', 'get-iam-policy', email])}",
            f"If the setup script created the account, its description is {_DESCRIPTION_PREFIX}{connection.id}, "
            "and keeping it is your call.",
        ]
        if connection.serviceAccountSource != _SOURCE_CUSTOMER:
            lines.append("lumectl cannot tell whether Lumesof created this account.")
    lines.append(
        f"The workload identity pool {_POOL_ID} and its provider {_PROVIDER_ID} may still be used by other "
        f"connections in project {project}."
    )
    return lines


# -- the gate and name resolution -------------------------------------------


def _openGateway(io: ConnectionsIo) -> tuple[CallerTokenSource, ConnectionGatewayClient]:
    """The signed-in gate (`openService`): the caller token source, the gateway origin, then the token.

    1. The source's own check (`precheck`): for a user, the stored session,
       unexpired (`15` when there is none or it expired, `11` when it cannot
       be used);
    2. the client, whose default factory derives the gateway origin -- from a
       user session's `auth_url` (`11` for a host that is not `auth.api.`),
       else from the dev domain -- before any request;
    3. the caller token (for a user, `15` when the Auth API Server refuses the
       session, `12` when it cannot answer). The source caches it, so the
       client's requests reuse it.

    The source's and the client's own errors are raised unchanged.
    """
    source, client = openService(io, io.clientFactory)
    _LOG.debug(f"Signed in for Connection Gateway at {client.gatewayOrigin}")
    return source, client


def _resolve(client: ConnectionGatewayClient, name: str) -> Connection:
    """The live connection named `name`, or `15` naming it."""
    connection = client.findByName(name)
    if connection is None:
        raise makeError(
            ErrorType.precondition,
            f"No connection named {name} in this organization.",
            details={"gateway_origin": client.gatewayOrigin, "display_name": name},
        )
    _LOG.debug(f"Resolved a connection name to {connection.id}")
    return connection


def _confirmDelete(client: ConnectionGatewayClient, connection: Connection, io: ConnectionsIo) -> None:
    """Warn and ask on stderr; anything but `y` or `yes`, EOF or an interrupt is `15`, and nothing is sent."""
    printableName = printable(connection.displayName)
    printableId = printable(connection.id)
    io.stderr.write(
        f"Deleting {printableName} ({printableId}) stops anything built on it from working, such as LORe "
        "registries and clusters: Connection Gateway deletes a connection whatever its status and does not "
        "refuse one in use.\n"
    )
    if not _askYesNo(io, f"Delete connection {printableName} ({printableId})?"):
        raise makeError(
            ErrorType.precondition,
            f"Aborted: connection {printableName} was not deleted.",
            details=_details(client, connection),
        )


# -- a validation's outcome ----------------------------------------------------


def validateWithPropagationRetry(
    client: ConnectionGatewayClient, connection: Connection, code: str | None, io: ConnectionsIo
) -> tuple[ValidationOutcome, list[str], LumeCliError | None]:
    """Validate `connection` with `code`; the final outcome, and its lines and error as `_validationOutcome`'s.

    When `code` is a `COMPLETE` setup code and the answer is a recorded
    `VALIDATION_FAILED` whose `last_error_code` is `GCP_FEDERATION_FAILED`,
    the grant the script just made may not have been applied by IAM yet: the
    same request is sent again on the schedule above `_PROPAGATION_*`. Any
    other answer ends the loop. On a terminal a spinner line turns meanwhile,
    ending `done.` when the connection became `ACTIVE`, else `failed.`; off one
    nothing extra is written. When the budget runs out on a federation
    failure, its error message carries one more line saying so. An interrupt
    during a wait is not caught, and neither is a failed request on a retry:
    it ends the wait with its own error, and running `validate` again resumes.
    """
    outcome = client.validateConnection(connection.id, setupCode=code)
    exhaustedAfter: float | None = None
    if _isCompleteCode(code) and _federationFailed(outcome):
        firstAnswerAt = io.monotonic()
        spinner = Spinner(stream=io.stderr, animate=io.stderr.isatty(), sleep=io.sleep)
        spinner.start(_PROPAGATION_LABEL)
        try:
            attempt = 1
            while _federationFailed(outcome):
                if io.monotonic() + _PROPAGATION_POLL_SECONDS - firstAnswerAt > _PROPAGATION_BUDGET_SECONDS:
                    exhaustedAfter = io.monotonic() - firstAnswerAt
                    break
                attempt += 1
                # DEBUG, not INFO: lumectl's root handler writes INFO to stderr, the
                # spinner's stream, and off a terminal the wait prints nothing.
                _LOG.debug(
                    f"Federation failed validating connection {connection.id} after a COMPLETE setup code; "
                    f"validating again in {_PROPAGATION_POLL_SECONDS}s (attempt {attempt})"
                )
                spinner.wait(_PROPAGATION_POLL_SECONDS)
                outcome = client.validateConnection(connection.id, setupCode=code)
            activated = outcome.kind == VALIDATION_RECORDED and outcome.connection.status == "ACTIVE"
            spinner.finish("done." if activated else "failed.")
        finally:
            # An interrupt or an error ends the open line, so its message starts on its own.
            spinner.close()
    lines, error = _validationOutcome(client, connection, outcome)
    if exhaustedAfter is not None and error is not None:
        stillFailing = (
            f"Still failing after {exhaustedAfter:.0f}s of retries; if the grant exists "
            f"(gcloud iam service-accounts get-iam-policy {printable(connection.serviceAccountEmail)}), "
            "validate again later."
        )
        lines.append(stillFailing)
        error = dataclasses.replace(error, message=f"{error.message}\n{stillFailing}")
    return outcome, lines, error


def _isCompleteCode(code: str | None) -> bool:
    """Whether `code` parses, with the gateway's grammar, as a `COMPLETE` setup code."""
    if code is None:
        return False
    try:
        parsed = parseSetupCode(code)
    except SetupCodeError:
        return False
    return parsed.class_name == COMPLETE


def _federationFailed(outcome: ValidationOutcome) -> bool:
    """Whether `outcome` is a recorded `VALIDATION_FAILED` whose structured error code is a federation failure."""
    return (
        outcome.kind == VALIDATION_RECORDED
        and outcome.connection is not None
        and outcome.connection.status == "VALIDATION_FAILED"
        and outcome.summary is not None
        and outcome.summary.lastErrorCode == _FEDERATION_FAILED_CODE
    )


def _validationOutcome(
    client: ConnectionGatewayClient, connection: Connection, outcome: ValidationOutcome
) -> tuple[list[str], LumeCliError | None]:
    """The lines `validate` prints for `outcome`, and the error it exits with: `None` only when `ACTIVE`.

    `validate` raises the error, whose message is the lines; `setup` adds its
    next step to them first.
    """
    printableName = printable(connection.displayName)
    printableId = printable(connection.id)
    if outcome.kind == VALIDATION_RECORDED:
        recorded = outcome.connection
        summary = outcome.summary
        if recorded.status == "ACTIVE":
            lines = [f"Validated {printableName} ({printableId}): {printable(recorded.status)}."]
            lines.extend(_checkLines(summary.checks))
            return lines, None
        lines = [f"Validation of {printableName} ({printableId}) failed (status {printable(recorded.status)})."]
        lines.extend(_checkLines(summary.checks))
        lines.extend(_errorLines(summary))
        return lines, makeError(
            ErrorType.precondition,
            "\n".join(lines),
            details=_details(client, connection, connection_status=recorded.status),
        )
    if outcome.kind == VALIDATION_SENT_BACK:
        # The gateway's `detail` is the instruction; lumectl adds none of its
        # own (`### Connections`, "Sent back to the script").
        lines = [
            f"Connection Gateway sent the setup back for {printableName} ({printableId}); its instruction:",
            printable(outcome.detail or ""),
        ]
        if outcome.serviceAccountEmail:
            lines.append(f"Service account: {printable(outcome.serviceAccountEmail)}")
        return lines, makeError(
            ErrorType.precondition,
            "\n".join(lines),
            details=_details(client, connection, setup_code_class=outcome.setupCodeClass),
        )
    if outcome.kind == VALIDATION_FAILURE_CLASS:
        # The class's meaning, then the gateway's `detail`, which already
        # carries `required_change`: it is not printed a second time.
        setupCodeClass = outcome.setupCodeClass or ""
        meaning = meaningOf(setupCodeClass)
        lines = [
            f"{printable(setupCodeClass)}: {meaning if meaning is not None else '(unknown to this lumectl)'}",
            printable(outcome.detail or ""),
        ]
        return lines, makeError(
            ErrorType.precondition,
            "\n".join(lines),
            details=_details(client, connection, setup_code_class=setupCodeClass),
        )
    lines = [
        f"Connection Gateway at {client.gatewayOrigin} answered the validation of {printableName} "
        f"({printableId}) in a way this lumectl does not know."
    ]
    return lines, makeError(ErrorType.dependency, lines[0], details=_details(client, connection))


# -- rendering -------------------------------------------------------------


def _lastValidatedAt(connection: Connection) -> str | None:
    summary = connection.lastValidation
    return None if summary is None else summary.lastValidatedAt


def _checkLines(checks: Sequence[Check]) -> list[str]:
    return [
        f"  {printable(check.name)}: {printable(check.status)} — {printable(check.message)}" for check in checks
    ]


def _errorLines(summary: ValidationSummary) -> list[str]:
    if summary.lastErrorCode is None and summary.lastErrorMessage is None:
        return []
    return [f"Last error: {printable(summary.lastErrorCode or '')}: {printable(summary.lastErrorMessage or '')}"]


def _checkData(check: Check) -> dict[str, str]:
    return {"name": check.name, "status": check.status, "message": check.message}


def _summaryData(summary: ValidationSummary) -> dict[str, Any]:
    return {
        "status": summary.status,
        "last_validated_at": summary.lastValidatedAt,
        "last_error_code": summary.lastErrorCode,
        "last_error_message": summary.lastErrorMessage,
        "checks": [_checkData(check) for check in summary.checks],
    }


def _details(client: ConnectionGatewayClient, connection: Connection, **extra: str) -> dict[str, Any]:
    """An error's `details`: scalars only -- the origin, the connection's id and name, and `extra`."""
    return {
        "gateway_origin": client.gatewayOrigin,
        "cloud_connection_id": connection.id,
        "display_name": connection.displayName,
        **extra,
    }


# -- the script file -------------------------------------------------------


def _resolveTarget(
    workingDirectory: Path | None, outputPath: str | None, connection: Connection, *, details: Mapping[str, Any]
) -> Path:
    """Where `setup-script` writes: `-o`, or the default name, against the working directory.

    An absolute `-o` reads no working directory. Otherwise `workingDirectory`,
    or the process's own when it is `None`: one that no longer exists is `11`.
    The default name is `_defaultScriptName`'s (`12` for an id it refuses).
    `details` is the caller's `_details(client, connection)`, carried by
    either error.
    """
    if outputPath is not None and os.path.isabs(outputPath):
        return Path(outputPath)
    fileName = _defaultScriptName(connection, details=details) if outputPath is None else outputPath
    if workingDirectory is not None:
        return workingDirectory / fileName
    directory: Path | None = None
    try:
        directory = Path.cwd()
    except FileNotFoundError:
        pass
    # Raised after the `except`, never in it: the error carries no `__context__`.
    if directory is None:
        raise makeError(
            ErrorType.config,
            "The current directory no longer exists; pass -o with an absolute path.",
            details=dict(details),
        )
    return directory / fileName


def _defaultScriptName(connection: Connection, *, details: Mapping[str, Any]) -> str:
    """`lumesof-setup-<id>.sh`, built only from a canonical UUID; any other id is `12`.

    The client takes any string as an id: this keeps a gateway's `../x`, or
    one carrying a control character, out of a file name. `details` is the
    caller's `_details(client, connection)`; the error names its gateway.
    """
    canonical: str | None = None
    try:
        canonical = str(uuid.UUID(connection.id))
    except ValueError:
        pass
    if canonical != connection.id:
        raise makeError(
            ErrorType.dependency,
            f"Connection Gateway at {details['gateway_origin']} returned a connection id lumectl cannot use "
            "in a file name; pass -o to name the file.",
            details=dict(details),
        )
    return f"lumesof-setup-{connection.id}.sh"
