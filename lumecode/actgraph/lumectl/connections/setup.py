"""`lumectl connections setup`: the guided path from nothing to an `ACTIVE` connection.

`LUMECTL_DESIGN.md`, `### Connections`, the `setup` and `setup --run` bullets.
In order:

0. the argument checks, which never touch the gateway: `--yes` without
   `--run` is `10`; with `--external-token -`, a command that would read stdin
   (no `--run`, the paste prompt; or `--run` without `--yes`, the
   confirmation) is `10`, naming `--run --yes` or a token file;
1. the signed-in gate (`_openGateway`), before anything else that reaches
   the gateway;
2. on an existing connection of that name: a different `--gcp-project` or
   `--purpose` is `10`, `ACTIVE` is reported (`0`, nothing changed), `DISABLED` is `15`;
   anything else is resumed;
3. with `--run`, before anything is created: `bash` and `gcloud` on the
   environment's `PATH` (`12` naming what is missing), then lumectl's one own
   `gcloud` call, the read-only `gcloud auth list`;
4. the connection is created when there is none;
5. its script is fetched and saved as `setup-script` saves it;
6. without `--run`: numbered instructions on stderr, then the
   `LUMESOF-SETUP-...` line read from stdin;
7. with `--run`: the script's field block, cross-checked against the
   connection, summarized on stderr; the `[y/N]` confirmation unless `--yes`;
   the saved file opened once, read and compared with what was summarized;
   then `bash` runs that open file in its own process group, its output
   streamed to stderr, and the last `LUMESOF-SETUP-...` line it prints is
   captured;
8. the line is validated and the outcome rendered exactly as `validate`
   renders it, followed by the next step, chosen by the outcome's kind --
   never by the class table, which only explains.

An interrupt anywhere outside the script run is `15`, naming what exists by
then; the script run has its own handling (`_runScript`).
"""

from __future__ import annotations

from collections.abc import Sequence
import dataclasses
from dataclasses import dataclass
import logging
import os
from pathlib import Path
import queue
import re
import shlex
import signal
import subprocess
import threading
import time
from typing import IO

from lumecode.actgraph.connection_gateway.gateway.setup_code import SetupCodeError, parseSetupCode
from lumecode.actgraph.lumectl.auth.caller_token_source import refuseStdinPromptWithExternalToken
from lumecode.actgraph.lumectl.connections.client import (
    CLOUD_CONNECTIONS_PATH,
    VALIDATION_FAILURE_CLASS,
    VALIDATION_RECORDED,
    VALIDATION_SENT_BACK,
    Connection,
    ConnectionGatewayClient,
)
from lumecode.actgraph.lumectl.connections.commands import (
    ConnectionsIo,
    _details,
    _openGateway,
    _resolveTarget,
    validateWithPropagationRetry,
)
from lumecode.actgraph.lumectl.core.errors import ErrorType, LumeCliError, makeError
from lumecode.actgraph.lumectl.core.printable import printable
from lumecode.actgraph.lumectl.core.types import CommandResponse
from lumecode.actgraph.lumectl.services.commands import askYesNo as _askYesNo
from lumecode.actgraph.lumectl.services.commands import writeAtomically as _writeAtomically

__all__ = ["FieldBlockError", "ScriptFields", "parseFieldBlock", "runSetup"]

_LOG = logging.getLogger(__name__)

_COMMAND = "connections setup"

# The setup line's fixed prefix (`gateway/setup_code.py`, `SETUP_CODE_PREFIX`).
_SETUP_LINE_PREFIX = "LUMESOF-SETUP-"

_PASTE_ATTEMPTS = 3
_PASTE_PROMPT = "Paste the LUMESOF-SETUP line: "
_LINE_PLACEHOLDER = "<the LUMESOF-SETUP line>"

# `gcloud auth list`: lumectl's only own `gcloud` call, and it is read-only.
_AUTH_LIST_ARGS = ("auth", "list", "--filter=status:ACTIVE", "--format=value(account)")
_AUTH_LIST_TIMEOUT_SECONDS = 30.0
_STDERR_LINE_LIMIT = 200

# After an interrupt, how long the script's own output is still read: lumectl
# forwards the interrupt to the script's process group, and its EXIT trap
# prints a setup line.
_DRAIN_SECONDS = 10.0
# After SIGTERM to the group, how long before SIGKILL.
_TERMINATE_WAIT_SECONDS = 5.0
# Once the group is gone, how long the rest of its output is still read.
_READER_JOIN_SECONDS = 2.0
# How often the run looks at bash while no output arrives.
_POLL_SECONDS = 0.1

# The fixed names in the setup script (`gcp_setup.sh.tmpl` lines 46-49).
_POOL_ID = "lumesof-connections"
_PROVIDER_ID = "lumesof-oidc"
_TOKEN_CREATOR_ROLE = "roles/iam.serviceAccountTokenCreator"


# -- the script's field block ------------------------------------------------

# `gcp_setup.sh.tmpl` lines 31-42, filled by SCP's renderer
# (`scope_credential_provider/setup/renderer.py`, `_fieldBlock`).
_FIELDS_BEGIN = "# --- lumesof:fields:begin ---"
_FIELDS_END = "# --- lumesof:fields:end ---"
_SCRIPT_VERSION_NAME = "SCRIPT_VERSION"
_SCALAR_FIELDS = (
    "PROJECT_ID",
    "SERVICE_ACCOUNT_ID",
    "SERVICE_ACCOUNT_SOURCE",
    "CONNECTION_ID",
    "CONNECTION_SUBJECT",
    "OIDC_ISSUER",
    "LOCKED",
)
_ARRAY_FIELDS = ("REQUIRED_ROLES", "REQUIRED_SERVICES")
# The only line forms the renderer writes (`_quote` and `_fieldBlock`; its own
# check, `_RENDERED_BLOCK_LINES`, has the same outline with each value's shape
# filled in). Matched whole with `fullmatch`.
_SCALAR_LINE = re.compile(r"([A-Z_]+)='([^']*)'")
_ARRAY_LINE = re.compile(r"([A-Z_]+)=\(((?:'[^']*'(?: '[^']*')*)?)\)")
_ARRAY_ITEM = re.compile(r"'([^']*)'")


class FieldBlockError(ValueError):
    """The script's field block is not one lumectl can read; the message says why, never a value."""


@dataclass(frozen=True)
class ScriptFields:
    """The values SCP filled into a setup script, as the script itself reads them."""

    scriptVersion: str
    projectId: str
    serviceAccountId: str
    serviceAccountSource: str
    connectionId: str
    connectionSubject: str
    oidcIssuer: str
    locked: str
    requiredRoles: tuple[str, ...]
    requiredServices: tuple[str, ...]


def parseFieldBlock(text: str) -> ScriptFields:
    """The setup script's field block, or `FieldBlockError`. Pure.

    The begin and end lines each exactly once, begin first. Every line
    between is in exactly the form SCP's renderer writes (`_fieldBlock`):
    `NAME='value'`, or for `REQUIRED_ROLES` and `REQUIRED_SERVICES`
    `NAME=('value' 'value')` (`NAME=()` when empty), each value
    single-quoted and holding no quote. Inside single quotes bash expands
    nothing, so the value read here is the value the script assigns; any
    other form -- double quotes, `$`, backticks, braces, a bare word, a
    backslash -- is refused rather than interpreted. Each known name exactly
    once; an unknown name is refused. `SCRIPT_VERSION` is read from its own
    line above the block, exactly once, in the same scalar form.
    """
    lines = text.split("\n")
    begins = [index for index, line in enumerate(lines) if line == _FIELDS_BEGIN]
    ends = [index for index, line in enumerate(lines) if line == _FIELDS_END]
    if len(begins) != 1 or len(ends) != 1:
        raise FieldBlockError("the block's begin and end lines are not each there exactly once")
    begin, end = begins[0], ends[0]
    if begin > end:
        raise FieldBlockError("the block ends before it begins")

    versions = [line for line in lines[:begin] if line.startswith(f"{_SCRIPT_VERSION_NAME}=")]
    if len(versions) != 1:
        raise FieldBlockError(f"{_SCRIPT_VERSION_NAME} is not set exactly once above the block")
    scriptVersion = _scalarValue(_SCRIPT_VERSION_NAME, versions[0])

    scalars: dict[str, str] = {}
    arrays: dict[str, tuple[str, ...]] = {}
    for line in lines[begin + 1:end]:
        name, equals, _value = line.partition("=")
        if not equals:
            raise FieldBlockError("a line in the block is not NAME=VALUE")
        if name in scalars or name in arrays:
            raise FieldBlockError(f"{name} is set more than once")
        if name in _SCALAR_FIELDS:
            scalars[name] = _scalarValue(name, line)
        elif name in _ARRAY_FIELDS:
            arrays[name] = _arrayValue(name, line)
        else:
            raise FieldBlockError("the block sets a name lumectl does not know")
    missing = [name for name in (*_SCALAR_FIELDS, *_ARRAY_FIELDS) if name not in scalars and name not in arrays]
    if missing:
        raise FieldBlockError(f"the block does not set {', '.join(missing)}")
    return ScriptFields(
        scriptVersion=scriptVersion,
        projectId=scalars["PROJECT_ID"],
        serviceAccountId=scalars["SERVICE_ACCOUNT_ID"],
        serviceAccountSource=scalars["SERVICE_ACCOUNT_SOURCE"],
        connectionId=scalars["CONNECTION_ID"],
        connectionSubject=scalars["CONNECTION_SUBJECT"],
        oidcIssuer=scalars["OIDC_ISSUER"],
        locked=scalars["LOCKED"],
        requiredRoles=arrays["REQUIRED_ROLES"],
        requiredServices=arrays["REQUIRED_SERVICES"],
    )


def _scalarValue(name: str, line: str) -> str:
    matched = _SCALAR_LINE.fullmatch(line)
    if matched is None:
        raise FieldBlockError(f"{name}'s value is not one single-quoted value in the renderer's form")
    return matched.group(2)


def _arrayValue(name: str, line: str) -> tuple[str, ...]:
    matched = _ARRAY_LINE.fullmatch(line)
    if matched is None:
        raise FieldBlockError(f"{name}'s value is not a ( ... ) list of single-quoted values in the renderer's form")
    return tuple(_ARRAY_ITEM.findall(matched.group(2)))


# -- the command ---------------------------------------------------------------


@dataclass
class _Progress:
    """What exists so far, for the messages that stop the flow."""

    connection: Connection | None = None
    scriptPath: Path | None = None


def runSetup(
    *,
    name: str,
    gcpProject: str,
    purpose: str,
    regions: Sequence[str],
    outputPath: str | None,
    run: bool,
    yes: bool,
    io: ConnectionsIo,
    authListTimeoutSeconds: float = _AUTH_LIST_TIMEOUT_SECONDS,
    drainSeconds: float = _DRAIN_SECONDS,
) -> CommandResponse:
    """`setup`: create or resume, save the script, have it run, validate with its line.

    `purpose` (`PLATFORM` or `WORKLOAD`) is the new connection's, and the one a
    resumed connection must already have.

    `authListTimeoutSeconds` and `drainSeconds` are not flags: tests shorten
    them (`gcloud auth list`'s wait, and how long an interrupted script's
    output is still read).
    """
    if yes and not run:
        raise makeError(ErrorType.validation, "--yes applies only to --run.", details={"display_name": name})
    if not run or not yes:
        # Without --run the paste prompt reads stdin, and with --run but no
        # --yes the confirmation does: refused before anything is created.
        refuseStdinPromptWithExternalToken(io.environ, remedy="pass --run --yes")
    progress = _Progress()
    try:
        return _runSetupFlow(
            name=name,
            gcpProject=gcpProject,
            purpose=purpose,
            regions=regions,
            outputPath=outputPath,
            run=run,
            yes=yes,
            io=io,
            progress=progress,
            authListTimeoutSeconds=authListTimeoutSeconds,
            drainSeconds=drainSeconds,
        )
    except KeyboardInterrupt:
        pass
    # Only an interrupt gets here. Raised after the `except`: the error
    # carries no `__context__`.
    _endPromptLine(io)
    details: dict[str, str] = {"display_name": name}
    if progress.connection is not None:
        details["cloud_connection_id"] = progress.connection.id
    raise makeError(ErrorType.precondition, f"Interrupted.{_whatExists(progress)}", details=details)


def _runSetupFlow(
    *,
    name: str,
    gcpProject: str,
    purpose: str,
    regions: Sequence[str],
    outputPath: str | None,
    run: bool,
    yes: bool,
    io: ConnectionsIo,
    progress: _Progress,
    authListTimeoutSeconds: float,
    drainSeconds: float,
) -> CommandResponse:
    _source, client = _openGateway(io)

    existing = client.findByName(name)
    if existing is not None:
        stopped = _checkExisting(client, existing, gcpProject, purpose)
        if stopped is not None:
            return stopped
        progress.connection = existing

    tools: _RunTools | None = None
    if run:
        tools = _checkRunTools(client, name, io, authListTimeoutSeconds=authListTimeoutSeconds)

    created = existing is None
    if existing is None:
        connection = client.createConnection(
            displayName=name, projectId=gcpProject, purpose=purpose, allowedRegions=list(regions)
        )
        progress.connection = connection
        _say(io, f"Created connection {printable(connection.displayName)} ({printable(connection.id)}).")
    else:
        connection = existing
        _say(
            io,
            f"Resuming connection {printable(connection.displayName)} ({printable(connection.id)}), "
            f"status {printable(connection.status)}.",
        )
        if regions:
            _say(io, "--region is ignored: the connection exists and lumectl does not change it.")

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
    progress.scriptPath = target
    _say(io, f"Saved the setup script (version {printable(script.version)}) to {target}.")

    if tools is None:
        line = _readPastedLine(client, connection, target, io)
    else:
        line = _runWithConfirmation(client, connection, script.text, target, tools, yes, io, drainSeconds=drainSeconds)

    _LOG.info(f"Validating connection {connection.id} with the setup line")
    outcome, lines, error = validateWithPropagationRetry(client, connection, line, io)
    if error is None:
        recorded = outcome.connection
        lines.append(f"Connection {printable(recorded.displayName)} ({printable(recorded.id)}) is ready.")
        return CommandResponse(
            command=_COMMAND,
            success=True,
            message="\n".join(lines),
            data={
                "id": recorded.id,
                "display_name": recorded.displayName,
                "status": recorded.status,
                "project_id": recorded.projectId,
                "script_path": str(target),
                "created": created,
                "validated": True,
            },
        )
    ending = _nextStep(connection, outcome.kind)
    if ending is None:
        raise error
    raise dataclasses.replace(error, message=f"{error.message}\n{ending}")


def _checkExisting(
    client: ConnectionGatewayClient, existing: Connection, gcpProject: str, purpose: str
) -> CommandResponse | None:
    """The design's checks on an existing connection, in order; a response when it is already `ACTIVE`."""
    printableName = printable(existing.displayName)
    printableId = printable(existing.id)
    if existing.projectId != gcpProject:
        raise makeError(
            ErrorType.validation,
            f"Connection {printableName} ({printableId}) is for GCP project {printable(existing.projectId)}, "
            f"not {printable(gcpProject)}; lumectl does not change a connection's project. Pass "
            f"--gcp-project {shlex.quote(printable(existing.projectId))} to resume it, or choose another name.",
            details=_details(client, existing),
        )
    if existing.purpose != purpose:
        # Never resumed across purposes: a purpose is fixed for the
        # connection's life, and the two grant different things.
        raise makeError(
            ErrorType.validation,
            f"Connection {printableName} ({printableId}) is a {printable(existing.purpose)} connection, not "
            f"{printable(purpose)}; a connection's purpose never changes. Pass "
            f"--purpose {shlex.quote(printable(existing.purpose).lower())} to resume it, or choose another name.",
            details=_details(client, existing, purpose=existing.purpose, requested_purpose=purpose),
        )
    if existing.status == "ACTIVE":
        return CommandResponse(
            command=_COMMAND,
            success=True,
            message=f"Connection {printableName} ({printableId}) is already ACTIVE; nothing was changed.",
            data={
                "id": existing.id,
                "display_name": existing.displayName,
                "status": existing.status,
                "project_id": existing.projectId,
                "script_path": None,
                "created": False,
                "validated": False,
            },
        )
    if existing.status == "DISABLED":
        raise makeError(
            ErrorType.precondition,
            f"Connection {printableName} ({printableId}) is disabled, and a disabled connection cannot be "
            "validated. Enabling it is not a lumectl command: Connection Gateway's "
            f"POST {CLOUD_CONNECTIONS_PATH}/{printableId}/enable does it.",
            details=_details(client, existing, connection_status=existing.status),
        )
    return None


# -- `--run`: the tools and the account ------------------------------------------


@dataclass(frozen=True)
class _RunTools:
    bashPath: str
    gcloudPath: str
    account: str
    # The children's environment: the user's, with `PATH` the one lumectl
    # searched, so the script finds the `gcloud` the account check used.
    childEnviron: dict[str, str]


def _checkRunTools(
    client: ConnectionGatewayClient, name: str, io: ConnectionsIo, *, authListTimeoutSeconds: float
) -> _RunTools:
    """`bash` and `gcloud` on the environment's `PATH`, and the active `gcloud` account; before anything is made."""
    # Never empty: with `PATH` unset or empty, bash would search its own
    # default, or the current directory, and could run another `gcloud`.
    searchPath = io.environ.get("PATH") or os.defpath
    childEnviron = {**io.environ, "PATH": searchPath}
    found = {tool: io.which(tool, searchPath) for tool in ("bash", "gcloud")}
    missing = [tool for tool, path in found.items() if path is None]
    if missing:
        raise makeError(
            ErrorType.dependency,
            f"setup --run needs {' and '.join(missing)} on PATH; install "
            f"{' and '.join(_INSTALL_HINTS[tool] for tool in missing)}, or run setup without --run.",
            details={"gateway_origin": client.gatewayOrigin, "display_name": name},
        )
    bashPath = os.path.abspath(found["bash"])
    gcloudPath = os.path.abspath(found["gcloud"])
    account = _activeAccount(client, name, gcloudPath, childEnviron, timeoutSeconds=authListTimeoutSeconds)
    return _RunTools(bashPath=bashPath, gcloudPath=gcloudPath, account=account, childEnviron=childEnviron)


_INSTALL_HINTS = {
    "bash": "bash",
    "gcloud": "gcloud (the Google Cloud CLI, https://cloud.google.com/sdk/docs/install)",
}


def _activeAccount(
    client: ConnectionGatewayClient,
    name: str,
    gcloudPath: str,
    childEnviron: dict[str, str],
    *,
    timeoutSeconds: float,
) -> str:
    details = {"gateway_origin": client.gatewayOrigin, "display_name": name}
    completed: subprocess.CompletedProcess[str] | None = None
    failure: LumeCliError | None = None
    try:
        # In lumectl's own process group: on the timeout `subprocess.run`
        # kills this one process and waits for it alone, so a child a
        # wrapper forked could outlive it. Accepted: the call is read-only,
        # and the real launcher replaces itself with Python (one process).
        completed = subprocess.run(
            [gcloudPath, *_AUTH_LIST_ARGS],
            stdin=subprocess.DEVNULL,
            capture_output=True,
            env=dict(childEnviron),
            timeout=timeoutSeconds,
            encoding="utf-8",
            errors="replace",
            check=False,
        )
    except subprocess.TimeoutExpired:
        failure = makeError(
            ErrorType.timeout,
            f"gcloud auth list did not finish within {timeoutSeconds:g} seconds.",
            details=details,
        )
    except OSError as exc:
        failure = makeError(
            ErrorType.dependency,
            f"Could not run gcloud at {gcloudPath}: {exc.strerror or type(exc).__name__}.",
            details=details,
        )
    # Raised after the `except`: the error carries no `__context__`.
    if failure is not None:
        raise failure
    assert completed is not None
    if completed.returncode != 0:
        firstLine = (completed.stderr.splitlines() or [""])[0]
        shown = printable(firstLine)[:_STDERR_LINE_LIMIT]
        raise makeError(
            ErrorType.dependency,
            f"gcloud auth list failed (exit {completed.returncode}){f': {shown}' if shown else ''}",
            details=details,
        )
    account = (completed.stdout.splitlines() or [""])[0].strip()
    if not account:
        raise makeError(
            ErrorType.precondition, "No active gcloud account; run `gcloud auth login` first.", details=details
        )
    return account


# -- without `--run`: the user runs the script and pastes its line -------------


def _readPastedLine(client: ConnectionGatewayClient, connection: Connection, target: Path, io: ConnectionsIo) -> str:
    """The numbered instructions, then the pasted line: up to three tries, each checked with the gateway's grammar."""
    project = printable(connection.projectId)
    _say(
        io,
        "\n".join(
            [
                "Next:",
                f"  1. Sign in to gcloud as a principal with IAM and Service Usage admin on project {project}: "
                "gcloud auth login",
                f"  2. Run the setup script: bash {shlex.quote(str(target))}",
                "  3. Paste the last line it prints (LUMESOF-SETUP-...) here.",
            ]
        ),
    )
    for _attempt in range(_PASTE_ATTEMPTS):
        io.stderr.write(_PASTE_PROMPT)
        io.stderr.flush()
        line = io.stdin.readline()
        if not line:
            _endPromptLine(io)
            raise makeError(
                ErrorType.precondition,
                f"Stopped before validation: {_existsWithScript(connection, target)}. When you have the line, "
                f"run `{_validateCommand(connection, _LINE_PLACEHOLDER)}`.",
                details=_details(client, connection),
            )
        code = line.strip()
        refusal: SetupCodeError | None = None
        try:
            parseSetupCode(code)
        except SetupCodeError as exc:
            refusal = exc
        if refusal is None:
            return code
        _say(io, f"That is not a setup line ({refusal.reason}): {refusal.message}.")
    raise makeError(
        ErrorType.validation,
        f"No setup line after {_PASTE_ATTEMPTS} tries: {_existsWithScript(connection, target)}. When you have "
        f"the line, run `{_validateCommand(connection, _LINE_PLACEHOLDER)}`.",
        details=_details(client, connection),
    )


# -- with `--run`: the summary, the confirmation and the run ---------------------


def _runWithConfirmation(
    client: ConnectionGatewayClient,
    connection: Connection,
    scriptText: str,
    target: Path,
    tools: _RunTools,
    yes: bool,
    io: ConnectionsIo,
    *,
    drainSeconds: float,
) -> str:
    """The script's field block, checked and summarized; the confirmation; the run; its captured line."""
    unreadable: str | None = None
    fields: ScriptFields | None = None
    try:
        fields = parseFieldBlock(scriptText)
    except FieldBlockError as exc:
        unreadable = str(exc)
    if unreadable is not None:
        raise makeError(
            ErrorType.dependency,
            f"The setup script lumectl received has an unexpected field block ({unreadable}); it was not run. "
            f"It is saved at {target}.",
            details=_details(client, connection),
        )
    assert fields is not None
    mismatches = _mismatches(fields, connection)
    if mismatches:
        raise makeError(
            ErrorType.dependency,
            f"The setup script lumectl received does not match connection {printable(connection.displayName)} "
            f"({printable(connection.id)}): {'; '.join(mismatches)}; it was not run.",
            details=_details(client, connection),
        )
    _say(io, "\n".join(_summaryLines(fields, tools.account, target)))
    if not yes:
        if not _askYesNo(
            io, f"Run the setup script for {printable(connection.displayName)} ({printable(connection.id)}) now?"
        ):
            raise makeError(
                ErrorType.precondition,
                f"Aborted: the setup script was not run; {_existsWithScript(connection, target)}.",
                details=_details(client, connection),
            )

    # Run exactly what was summarized: the prompt can wait any length of time,
    # and with `-o` the file can sit in a directory others can write.
    scriptFd, changed = _openUnchanged(target, scriptText)
    if changed is not None:
        raise makeError(ErrorType.dependency, changed, details=_details(client, connection))
    assert scriptFd is not None

    returnCode, line, interrupted = _runScript(
        tools.bashPath, scriptFd, tools.childEnviron, io, drainSeconds=drainSeconds
    )
    if interrupted:
        hint = "" if line is None else f" To validate with the line it printed, run `{_validateCommand(connection, line)}`."
        raise makeError(
            ErrorType.precondition,
            f"Interrupted; the script may have changed the project partly. Run setup again to resume.{hint}",
            details=_details(client, connection),
        )
    if line is None:
        raise makeError(
            ErrorType.dependency,
            f"The setup script for {printable(connection.displayName)} ({printable(connection.id)}) ended "
            f"(exit {returnCode}) without a LUMESOF-SETUP line.",
            details=_details(client, connection),
        )
    code = line.strip()
    refusal: SetupCodeError | None = None
    try:
        parseSetupCode(code)
    except SetupCodeError as exc:
        refusal = exc
    if refusal is not None:
        raise makeError(
            ErrorType.dependency,
            f"The setup script printed a setup line lumectl cannot read ({refusal.reason}): {refusal.message}.",
            details=_details(client, connection),
        )
    return code


def _mismatches(fields: ScriptFields, connection: Connection) -> list[str]:
    """Each identifying field the script sets differently from the connection, as a phrase naming both values."""
    p = printable
    expected = (
        ("PROJECT_ID", fields.projectId, connection.projectId),
        ("SERVICE_ACCOUNT_ID", fields.serviceAccountId, connection.serviceAccountEmail.partition("@")[0]),
        ("CONNECTION_ID", fields.connectionId, connection.id),
        ("SERVICE_ACCOUNT_SOURCE", fields.serviceAccountSource, connection.serviceAccountSource),
        # The renderer writes `'true'` or `'false'` (`_fieldBlock`).
        ("LOCKED", fields.locked, "true" if connection.serviceAccountLocked else "false"),
    )
    return [
        f"its {name} is {p(inScript)}, the connection's is {p(onConnection)}"
        for name, inScript, onConnection in expected
        if inScript != onConnection
    ]


def _summaryLines(fields: ScriptFields, account: str, target: Path) -> list[str]:
    p = printable
    locked = (
        "yes: the account's name is fixed, and this run repairs grants only"
        if fields.locked == "true"
        else f"no ({p(fields.locked)})"
    )
    if fields.serviceAccountSource == "CUSTOMER":
        source = "CUSTOMER: the account is your own; you own its uniqueness in the project and its lifetime"
    else:
        source = f"{p(fields.serviceAccountSource)}: Lumesof chose the account's name"
    email = f"{fields.serviceAccountId}@{fields.projectId}.iam.gserviceaccount.com"
    return [
        "The setup script will make these changes:",
        f"  Script version: {p(fields.scriptVersion)}",
        f"  GCP project: {p(fields.projectId)}",
        f"  Service account: {p(email)} (created if it does not exist)",
        f"  Roles granted to it on the project: {_listOrNone(fields.requiredRoles)}",
        f"  APIs enabled: {_listOrNone(fields.requiredServices)}",
        f"  Issuer the provider trusts: {p(fields.oidcIssuer)}",
        f"  Impersonation grant: this connection's Lumesof identity, {p(fields.connectionSubject)}, through the "
        f"pool {_POOL_ID}, gets {_TOKEN_CREATOR_ROLE} on the account",
        f"  Name locked: {locked}",
        f"  Account source: {source}",
        f"  Shared pool and provider: {_POOL_ID} and {_PROVIDER_ID}, shared by every Lumesof connection in the "
        "project. If either was deleted or disabled, restoring or enabling it re-trusts every other Lumesof "
        "connection in the project whose grant survives.",
        f"  Active gcloud account: {p(account)}",
        f"  Script: {target}",
    ]


def _listOrNone(values: Sequence[str]) -> str:
    return ", ".join(printable(value) for value in values) if values else "none"


def _openUnchanged(target: Path, scriptText: str) -> tuple[int | None, str | None]:
    """The saved script, opened once, read whole and compared with what was summarized; its descriptor, or why not.

    On a match the descriptor is rewound and returned, and bash runs it
    (`/dev/fd/N`, `_runScript`), never the path again: a file renamed over
    the path after the compare is not what runs. On a difference or an
    error the descriptor is closed, and the message says nothing was run.
    """
    scriptFd: int | None = None
    changed: str | None = None
    try:
        scriptFd = os.open(target, os.O_RDONLY)
        if _readAll(scriptFd) != scriptText.encode("utf-8"):
            changed = f"The saved script at {target} changed after it was summarized; nothing was run."
        else:
            os.lseek(scriptFd, 0, os.SEEK_SET)
    except OSError as exc:
        changed = (
            f"Could not read the saved script at {target} again before running it "
            f"({exc.strerror or type(exc).__name__}); nothing was run."
        )
    if changed is not None and scriptFd is not None:
        os.close(scriptFd)
        scriptFd = None
    return scriptFd, changed


def _readAll(fd: int) -> bytes:
    chunks: list[bytes] = []
    while True:
        chunk = os.read(fd, 65536)
        if not chunk:
            return b"".join(chunks)
        chunks.append(chunk)


def _runScript(
    bashPath: str, scriptFd: int, childEnviron: dict[str, str], io: ConnectionsIo, *, drainSeconds: float
) -> tuple[int | None, str | None, bool]:
    """Run the saved script with `bash` in its own process group, streaming each output line to stderr.

    `scriptFd` is the descriptor `_openUnchanged` compared, rewound; bash
    reads the script from it (`/dev/fd/N`, the descriptor passed to it),
    and it is closed here once `Popen` returns, whether bash started or not.

    The exit code, the last line starting `LUMESOF-SETUP-`, and whether the
    user interrupted. The exit code decides nothing: the script's EXIT trap
    prints its line on every exit (`gcp_setup.sh.tmpl` line 614).

    Every exit ends the whole group -- bash and everything it started -- and
    reaps bash:

    - bash cannot start: the `OSError` is `12`, and no process exists;
    - bash ends, with or without a setup line: whatever it left in the group
      is terminated, then killed (`_ScriptRun.end`);
    - the first interrupt: SIGINT to the group, its output read until bash
      ends or `drainSeconds` pass, then the same;
    - the drain deadline passing: SIGTERM to the group, 5 s, SIGKILL;
    - a second interrupt anywhere in that: SIGKILL to the group at once;
    - anything else once bash has started and before the group is known to
      be gone -- an exception those paths do not handle (writing the
      script's output to stderr can raise `BrokenPipeError`, also while a
      child bash left is being terminated after bash itself was reaped), or
      an interrupt outside them: a `finally` kills the group and reaps bash
      if bash is not reaped yet, and the exception goes on.

    Whether the group is gone is tracked on its own (`_ScriptRun.groupEnded`),
    not read off bash's exit code: bash can be reaped while a process it
    started still runs. Each exit, and what sets it:

    - bash cannot start: no group exists, and it is never read;
    - bash ends and the group is empty: set once `_terminateGroup` finds it
      gone;
    - bash ends and members are left, the first interrupt, the drain
      deadline: set once `_terminateGroup` has seen the group go, or the
      SIGKILL after it has been sent and bash reaped;
    - a second interrupt: set once that SIGKILL has been sent and bash
      reaped;
    - an exception in any of those: not set, and the `finally` kills the
      group. One after it is set (printing what the pipe still held) leaves
      the group alone.

    Once bash has started, nothing leaves this function with the group
    still running: the paths before the last end it themselves (and no
    `KeyboardInterrupt` leaves through them), and the `finally` ends it for
    anything they miss.
    """
    _LOG.info(f"Running the setup script with {bashPath}")
    process: subprocess.Popen[str] | None = None
    reason: str | None = None
    try:
        process = subprocess.Popen(
            [bashPath, f"/dev/fd/{scriptFd}"],
            pass_fds=(scriptFd,),
            env=dict(childEnviron),
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            encoding="utf-8",
            errors="replace",
            # A new session, so a process group of its own whose id is bash's
            # pid: lumectl signals bash and everything it started together.
            # The terminal's Ctrl-C (SIGINT) reaches lumectl alone, which
            # forwards it -- the only signal forwarded. A closed terminal
            # (SIGHUP), Ctrl-\, Ctrl-Z, or a SIGTERM to lumectl's group does
            # not reach the script: once lumectl is gone, the script stops at
            # its next write (SIGPIPE), and what it has done by then are steps
            # the user confirmed.
            start_new_session=True,
        )
    except OSError as exc:
        reason = exc.strerror or type(exc).__name__
    finally:
        # bash has its own descriptor now, or never started.
        os.close(scriptFd)
    # Raised after the `except`: the error carries no `__context__`.
    if reason is not None:
        raise makeError(ErrorType.dependency, f"Could not run bash at {bashPath}: {reason}.")
    assert process is not None
    run: _ScriptRun | None = None
    try:
        run = _ScriptRun(process, io)
        interrupted = False
        try:
            run.readUntilBashEnds(deadline=None)
        except KeyboardInterrupt:
            interrupted = True
        interrupted = run.end(interrupted=interrupted, drainSeconds=drainSeconds)
        returnCode = process.poll()
        _LOG.info(f"The setup script ended (exit {returnCode})")
        return returnCode, run.captured, interrupted
    finally:
        # Only what the paths above miss: each of them ends the group and
        # reaps bash. bash may be reaped already while a member still runs;
        # the group's id is not reused while any member lives, and once the
        # group is empty `killpg` answers `ProcessLookupError` (ignored).
        if run is None or not run.groupEnded:
            _killGroup(process)
            _LOG.info("The setup script's run stopped unexpectedly; its process group was killed")


class _ScriptRun:
    """One run of the setup script: its process group, its output and the line it printed.

    A daemon thread reads bash's stdout into a queue; the caller's thread
    takes lines off it, so an interrupt never lands inside a blocked read.
    The stream is never closed under that reader: a process still holding
    the pipe would make `close()` wait for it. Once the group is gone the
    pipe's last writer is gone, and the reader ends by itself.
    """

    def __init__(self, process: subprocess.Popen[str], io: ConnectionsIo) -> None:
        assert process.stdout is not None
        self._process = process
        # `start_new_session`: bash leads the group, so its id is bash's pid.
        self._groupId = process.pid
        self._io = io
        self._lines: queue.Queue[str | None] = queue.Queue()
        self._streamEnded = False
        self.captured: str | None = None
        # Set only once the group is gone and bash reaped (`end`); the group
        # is never signalled after that.
        self.groupEnded = False
        self._reader = threading.Thread(target=_pump, args=(process.stdout, self._lines), daemon=True)
        self._reader.start()

    def readUntilBashEnds(self, *, deadline: float | None) -> None:
        """Stream the output until bash has ended, or until `deadline`.

        What bash wrote before it ended stays in the pipe; `end` reads it.
        A process bash left behind may hold the pipe open, so the stream's
        end is not waited for here.
        """
        while self._process.poll() is None:
            timeout = _POLL_SECONDS
            if deadline is not None:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return
                timeout = min(timeout, remaining)
            self._take(timeout)

    def end(self, *, interrupted: bool, drainSeconds: float) -> bool:
        """End the whole group and reap bash, whatever happens; whether the user interrupted.

        Never raises `KeyboardInterrupt`: one while stopping kills the group
        at once, and still reports the run as interrupted.
        """
        killNow = False
        try:
            if interrupted:
                _LOG.info("Interrupted while the setup script runs; reading what it prints as it stops")
                # The template's `trap 'exit 130' INT TERM` (`gcp_setup.sh.tmpl`
                # line 616) exits through `trap closing_block EXIT` (line 614),
                # which prints the setup line (lines 579-611). bash runs the
                # trap once its foreground child ends, and the child -- the
                # retry pause's `sleep` (line 196), a `gcloud` call -- got the
                # SIGINT too.
                self._signalGroup(signal.SIGINT)
                self.readUntilBashEnds(deadline=time.monotonic() + drainSeconds)
            killNow = not self._terminateGroup()
        except KeyboardInterrupt:
            _LOG.info("Interrupted while the setup script stops; killing its process group")
            interrupted = True
            killNow = True
        if killNow:
            self._killGroup()
        # Here `_terminateGroup` saw the group go (bash, its leader, is reaped:
        # unreaped it keeps the group alive), or the SIGKILL has been sent to
        # it and bash reaped. An exception before this line leaves the flag
        # unset, and `_runScript`'s `finally` kills the group.
        self.groupEnded = True
        if self._finishReading():
            interrupted = True
        return interrupted

    def _terminateGroup(self) -> bool:
        """SIGTERM to whatever is left of the group, then up to 5 s for it to go; whether it went."""
        if not self._groupExists():
            return True
        _LOG.info("The setup script's process group is still running; terminating it")
        # The same trap (line 616) takes TERM to the closing block (line 614),
        # once bash's foreground child -- which TERM ends too -- has ended.
        self._signalGroup(signal.SIGTERM)
        deadline = time.monotonic() + _TERMINATE_WAIT_SECONDS
        while True:
            # Reap bash as soon as it ends: unreaped, it keeps the group alive.
            self._process.poll()
            if not self._groupExists():
                return True
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return False
            self._take(min(_POLL_SECONDS, remaining))

    def _killGroup(self) -> None:
        """SIGKILL to the whole group, and bash reaped; another interrupt meanwhile only repeats it."""
        _LOG.info("Killing the setup script's process group")
        _killGroup(self._process)

    def _finishReading(self) -> bool:
        """What is left in the pipe, until it ends or 2 s pass; whether an interrupt arrived meanwhile.

        The group is gone, so the pipe ends once the reader has read what it
        holds. A process that left the group (its own `setsid`) may still
        hold it: the reader is then left blocked, a daemon thread.
        """
        interrupted = False
        deadline = time.monotonic() + _READER_JOIN_SECONDS
        while not self._streamEnded:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            try:
                self._take(remaining)
            except KeyboardInterrupt:
                interrupted = True
        while True:
            try:
                self._reader.join(timeout=max(0.0, deadline - time.monotonic()))
                return interrupted
            except KeyboardInterrupt:
                interrupted = True

    def _take(self, timeout: float) -> None:
        """One line, if one arrives within `timeout`: recorded if it is a setup line, then printed."""
        try:
            line = self._lines.get(timeout=timeout)
        except queue.Empty:
            return
        if line is None:
            self._streamEnded = True
            return
        text = line[:-1] if line.endswith("\n") else line
        # Before printing: an interrupt raised while printing keeps the line.
        if text.startswith(_SETUP_LINE_PREFIX):
            self.captured = text
        self._io.stderr.write(f"{printable(text)}\n")
        self._io.stderr.flush()

    def _groupExists(self) -> bool:
        try:
            os.killpg(self._groupId, 0)
        except ProcessLookupError:
            return False
        return True

    def _signalGroup(self, signalNumber: int) -> None:
        try:
            os.killpg(self._groupId, signalNumber)
        except ProcessLookupError:
            # The group is gone already.
            pass


def _killGroup(process: subprocess.Popen[str]) -> None:
    """SIGKILL to bash's whole group, and bash reaped; another interrupt meanwhile only repeats it."""
    while True:
        try:
            try:
                # `start_new_session`: the group's id is bash's pid.
                os.killpg(process.pid, signal.SIGKILL)
            except ProcessLookupError:
                # The group is gone already.
                pass
            process.wait()
            return
        except KeyboardInterrupt:
            continue


def _pump(stream: IO[str], lines: queue.Queue[str | None]) -> None:
    try:
        for line in stream:
            lines.put(line)
    except OSError:
        # A read error ends the output like its end does.
        pass
    finally:
        lines.put(None)


# -- endings -------------------------------------------------------------------


def _nextStep(connection: Connection, kind: str) -> str | None:
    """The next step after a validation that did not end `ACTIVE`, by the outcome's kind."""
    setupAgain = _setupCommand(connection)
    if kind == VALIDATION_RECORDED:
        return f"Fix what the failed checks name, then run `{setupAgain}` again."
    if kind == VALIDATION_SENT_BACK:
        return f"Running setup again fetches the current script: `{setupAgain}`."
    if kind == VALIDATION_FAILURE_CLASS:
        return "Rerunning the script will not help until you make the change above."
    return None


def _setupCommand(connection: Connection) -> str:
    return shlex.join(
        [
            "lumectl",
            "connections",
            "setup",
            "--gcp-project",
            printable(connection.projectId),
            "--purpose",
            printable(connection.purpose).lower(),
            "--",
            printable(connection.displayName),
        ]
    )


def _validateCommand(connection: Connection, line: str) -> str:
    return shlex.join(
        [
            "lumectl",
            "connections",
            "validate",
            "--setup-code",
            printable(line),
            "--",
            printable(connection.displayName),
        ]
    )


def _existsWithScript(connection: Connection, target: Path) -> str:
    return (
        f"{printable(connection.displayName)} ({printable(connection.id)}) exists and its script is saved at "
        f"{target}"
    )


def _whatExists(progress: _Progress) -> str:
    connection = progress.connection
    if connection is None:
        return ""
    if progress.scriptPath is None:
        return f" {printable(connection.displayName)} ({printable(connection.id)}) exists."
    return f" {_existsWithScript(connection, progress.scriptPath)}."


def _say(io: ConnectionsIo, text: str) -> None:
    io.stderr.write(f"{text}\n")
    io.stderr.flush()


def _endPromptLine(io: ConnectionsIo) -> None:
    # An interrupt or EOF at a prompt leaves the cursor after it.
    io.stderr.write("\n")
    io.stderr.flush()
