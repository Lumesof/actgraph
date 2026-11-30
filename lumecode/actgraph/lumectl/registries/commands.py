"""`lumectl registries` list, describe, create and delete.

`LUMECTL_DESIGN.md`, `### Registries`. Each command is a keyword-only function
taking a `RegistriesIo` (everything it touches outside the process) and
returning a `CommandResponse`; every failure is a `LumeCliError`.

Signed in first: every command passes the gate (`openService`) before it does
anything else -- the name check, a prompt, a request. LORe accepts a signed-in
user only, so the group's token source is the user's (`userTokenSourceFactory`):
a workload account or an access token file is never used. The gate reads the stored
session, builds the LORe client (whose default factory derives the LORe origin
from the session's `auth_url`, `11` for a host that is not `auth.api.`) and
exchanges the session for a user token. `create` alone also builds Connection
Gateway's client, from the same `UserTokenSource`, so one exchange serves both.

Strings LORe or the gateway control pass through `printable` in the text
`message`, with the record's id beside every name; the JSON `data` keeps them
raw. `create` and `delete` wait through `io.sleep` and `io.monotonic`, and
write one progress line to stderr per status change.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
import logging
import os
import sys
import time
from typing import Any

from lumecode.actgraph.lumectl.auth.caller_token_source import CallerTokenSource
from lumecode.actgraph.lumectl.auth.user_token_source import UserTokenSource
from lumecode.actgraph.lumectl.connections.client import Connection, ConnectionGatewayClient, gatewayOriginFor
from lumecode.actgraph.lumectl.core.environments import DEV_DOMAIN_ENV_VAR
from lumecode.actgraph.lumectl.core.errors import ErrorType, LumeCliError, makeError
from lumecode.actgraph.lumectl.core.types import CommandResponse
from lumecode.actgraph.lumectl.lore.client import LoreClient, LoreInstance, loreOriginFor
from lumecode.actgraph.lumectl.lore.names import registryName
from lumecode.actgraph.lumectl.services.commands import (
    ServiceIo,
    askYesNo,
    openService,
    printable,
    userTokenSourceFactory,
)

__all__ = [
    "CREATE_POLL_BUDGET_SECONDS",
    "CREATE_POLL_INTERVAL_SECONDS",
    "DELETE_POLL_BUDGET_SECONDS",
    "DELETE_POLL_INTERVAL_SECONDS",
    "RegistriesIo",
    "registryData",
    "runCreate",
    "runDelete",
    "runDescribe",
    "runList",
]

_LOG = logging.getLogger(__name__)

# `### Registries`, `create`: a `provisioning_pending` registry is read every
# 5 s for at most 10 minutes.
CREATE_POLL_INTERVAL_SECONDS = 5.0
CREATE_POLL_BUDGET_SECONDS = 600.0
# `### Registries`, `delete`: read every 15 s until `404`, for at most 20
# minutes, four of LORe's 300 s sweep periods.
DELETE_POLL_INTERVAL_SECONDS = 15.0
DELETE_POLL_BUDGET_SECONDS = 1200.0

_ACTIVE_CONNECTION = "ACTIVE"
_ACTIVE = "active"
_PROVISIONING_PENDING = "provisioning_pending"
_PROVISIONING_FAILED = "provisioning_failed"
_DELETION_PENDING = "deletion_pending"
_DELETION_FAILED = "deletion_failed"
# LORe's `404` body for a registry it does not have (`{"error": ...}`,
# `http/management_api.py` `_async_getInstance`), as `readErrorDetail` reads it.
_LORE_INSTANCE_NOT_FOUND = "lore_instance_not_found"
# A registry LORe has not made a bucket for (`provisioning_pending`, or
# `provisioning_failed`) has an empty `bucket`; text shows this instead.
_NO_BUCKET = "none"


def _defaultLoreClient(source: UserTokenSource) -> LoreClient:
    return LoreClient(origin=loreOriginFor(source.authUrl), tokenSource=source)


def _defaultGatewayClient(source: UserTokenSource) -> ConnectionGatewayClient:
    return ConnectionGatewayClient(gatewayOrigin=gatewayOriginFor(source.authUrl), tokenSource=source)


@dataclass(frozen=True)
class RegistriesIo(ServiceIo):
    """Everything a `registries` command touches outside its own process state.

    `ServiceIo`'s fields -- the token source the user's
    (`userTokenSourceFactory`) -- then the LORe and Connection Gateway client
    factories (each given the gate's one `UserTokenSource`), and the clock
    the waits use. `fromProcess` is the real thing; tests pass factories that
    point the clients at in-process servers, and a fake clock.
    """

    tokenSourceFactory: Callable[[Mapping[str, str], str], CallerTokenSource] = userTokenSourceFactory
    loreClientFactory: Callable[[UserTokenSource], LoreClient] = _defaultLoreClient
    gatewayClientFactory: Callable[[UserTokenSource], ConnectionGatewayClient] = _defaultGatewayClient
    sleep: Callable[[float], None] = time.sleep
    monotonic: Callable[[], float] = time.monotonic

    @classmethod
    def fromProcess(cls, *, userAgent: str, devDomain: str | None = None) -> RegistriesIo:
        """The process's own `RegistriesIo`.

        `devDomain` (the resolved `--dev-domain`) is folded into a copy of the
        environment as `$LUMESOF_DEV_DOMAIN`, so the token source reads that
        dev domain's active account, as `ConnectionsIo.fromProcess` does;
        `os.environ` itself is never changed.
        """
        environ: Mapping[str, str] = os.environ
        if devDomain is not None:
            environ = {**os.environ, DEV_DOMAIN_ENV_VAR: devDomain}
        return cls(
            environ=environ,
            userAgent=userAgent,
            stdin=sys.stdin,
            stderr=sys.stderr,
        )


# -- the commands ----------------------------------------------------------


def runList(*, io: RegistriesIo) -> CommandResponse:
    lore = _openLore(io)
    registries = sorted(lore.listInstances(), key=lambda registry: (registry.name, registry.id))
    data = {"registries": [registryData(registry) for registry in registries]}
    if not registries:
        message = "No registries."
    else:
        rows = [("NAME", "STATUS", "REGION", "BUCKET", "ID")]
        rows.extend(
            (
                printable(registry.name),
                printable(str(registry.status)),
                printable(registry.region),
                _bucketText(registry),
                printable(registry.id),
            )
            for registry in registries
        )
        widths = [max(len(row[column]) for row in rows) for column in range(len(rows[0]))]
        table = ["  ".join(cell.ljust(width) for cell, width in zip(row, widths)).rstrip() for row in rows]
        count = len(registries)
        message = "\n".join([f"{count} registr{'y' if count == 1 else 'ies'}:", *table])
    return CommandResponse(command="registries list", success=True, message=message, data=data)


def runDescribe(*, name: str, io: RegistriesIo) -> CommandResponse:
    lore = _openLore(io)
    registryName(name, forCreate=False)
    registry = lore.getInstance(name)
    return CommandResponse(
        command="registries describe",
        success=True,
        message="\n".join(describeLines(registry)),
        data=registryData(registry),
    )


def runCreate(
    *, name: str, connectionName: str | None, region: str | None, noWait: bool, io: RegistriesIo
) -> CommandResponse:
    """Make the registry in the GCP project of one of the organization's `ACTIVE` connections.

    In the design's order: the name; the connection (`--connection`, or the
    one `ACTIVE`); the `ACTIVE` pre-check, before LORe is called; an existing
    registry of that name in the organization, every page read, which is
    reported (`created: false`) when it is the one asked for and refused
    (`15`) when it is not; only then the `POST`, and a read of the registry.
    A `provisioning_pending` registry is waited for unless `noWait`.
    """
    source, lore = openService(io, io.loreClientFactory)
    registryName(name, forCreate=True)
    gateway = io.gatewayClientFactory(source)
    connections = gateway.listConnections()
    connection = _chooseConnection(gateway, connections, connectionName, name)
    if connection.status != _ACTIVE_CONNECTION:
        raise makeError(
            ErrorType.precondition,
            f"Connection {printable(connection.displayName)} ({printable(connection.id)}) is "
            f"{printable(connection.status)}, not ACTIVE, so registry {name} cannot be made in its project. "
            f"Run `lumectl connections validate {printable(connection.displayName)}`.",
            details=_details(lore, name, cloud_connection_id=connection.id, connection_status=connection.status),
        )

    existing = [registry for registry in lore.listInstances() if registry.name == name]
    if existing:
        registry = existing[0]
        if registry.connectionId != connection.id or (region is not None and registry.region != region):
            raise makeError(
                ErrorType.precondition,
                f"Cannot create: registry {name} already exists on connection "
                f"{_connectionLabel(connections, registry.connectionId)} in {printable(registry.region)} "
                f"({printable(registry.id)}).",
                details=_details(
                    lore, name, cloud_connection_id=registry.connectionId, region=registry.region
                ),
            )
        if registry.status not in (_ACTIVE, _PROVISIONING_PENDING):
            raise makeError(
                ErrorType.precondition,
                f"Cannot create: registry {name} ({printable(registry.id)}) already exists and is "
                f"{printable(str(registry.status))}.{_freeTheNameHint(name, registry)}",
                details=_details(lore, name, registry_status=registry.status),
            )
        _LOG.info(f"Registry {name} already exists on the chosen connection; reporting it")
        created = False
    else:
        lore.createInstance(name, connectionId=connection.id, connectionName=connection.displayName, region=region)
        registry = lore.getInstance(name)
        created = True

    if registry.status == _PROVISIONING_PENDING and not noWait:
        registry = _waitWhileProvisioning(lore, name, registry, io)
    if registry.status == _PROVISIONING_FAILED:
        raise _provisioningFailed(lore, name, registry)
    if registry.status not in (_ACTIVE, _PROVISIONING_PENDING):
        raise makeError(
            ErrorType.precondition,
            f"Registry {name} ({printable(registry.id)}) is {printable(str(registry.status))}, not active.",
            details=_details(lore, name, registry_status=registry.status),
        )

    if created:
        headline = f"Created registry {name} ({printable(registry.id)}): {printable(str(registry.status))}."
    else:
        headline = (
            f"Registry {name} ({printable(registry.id)}) already exists on connection "
            f"{_connectionLabel(connections, registry.connectionId)}: {printable(str(registry.status))}."
        )
    lines = [headline]
    if registry.status == _PROVISIONING_PENDING:
        lines.append(f"Still provisioning; check with `lumectl registries describe {name}`.")
    lines.extend(describeLines(registry))
    return CommandResponse(
        command="registries create",
        success=True,
        message="\n".join(lines),
        data={**registryData(registry), "created": created},
    )


def runDelete(*, name: str, yes: bool, noWait: bool, io: RegistriesIo) -> CommandResponse:
    """Delete the registry, after a warning and a `[y/N]` on stderr unless `yes`; then wait for LORe's sweep.

    The registry is read first, so an unknown one is `15` before any prompt.
    Waiting ends at LORe's `404` (`deleted: true`); `noWait` returns after the
    `202` (`deleted: false`). Every prompt, wait and later request uses the
    validated `name`, never the name LORe answered with.

    The `DELETE` is by name, so it marks whichever registry holds the name
    when it arrives. The wait and the result follow the id LORe's `202` names;
    when that is not the id read before the prompt, one stderr line says so.
    """
    lore = _openLore(io)
    registryName(name, forCreate=False)
    registry = lore.getInstance(name)
    if not yes:
        _confirmDelete(lore, name, registry, io)
    marked = lore.deleteInstance(name)
    if marked.id != registry.id:
        io.stderr.write(
            f"Registry {name} is now {printable(marked.id)}, not the {printable(registry.id)} you confirmed; "
            f"LORe marked {printable(marked.id)} for deletion.\n"
        )
        io.stderr.flush()
    printableId = printable(marked.id)
    if noWait:
        removes = "its bucket and record" if registry.bucket else "its record"
        message = (
            f"Deleting registry {name} ({printableId}); LORe removes {removes} on its next sweep. "
            f"Check with `lumectl registries describe {name}`."
        )
        deleted = False
    else:
        _waitUntilDeleted(lore, name, marked.id, io)
        if registry.bucket:
            message = f"Deleted registry {name} ({printableId}) and its bucket {printable(registry.bucket)}."
        else:
            message = f"Deleted registry {name} ({printableId})."
        deleted = True
    return CommandResponse(
        command="registries delete",
        success=True,
        message=message,
        data={"id": marked.id, "name": registry.name, "deleted": deleted},
    )


# -- rendering ---------------------------------------------------------------


def registryData(registry: LoreInstance) -> dict[str, Any]:
    """`### Registries` **Output**'s `<registry>`: snake_case keys, raw values, enum names (or LORe's integer)."""
    return {
        "id": registry.id,
        "name": registry.name,
        "organization_id": registry.organizationId,
        "connection_id": registry.connectionId,
        "storage_backend": registry.storageBackend,
        "region": registry.region,
        "bucket": registry.bucket,
        "status": registry.status,
        "created_by_user_id": registry.createdByUserId,
        "created_at_unix": registry.createdAtUnix,
        "updated_at_unix": registry.updatedAtUnix,
    }


def describeLines(registry: LoreInstance) -> list[str]:
    """Every field of the registry, one per line; a status or backend lumectl does not know prints as its integer."""
    return [
        f"Name: {printable(registry.name)}",
        f"ID: {printable(registry.id)}",
        f"Status: {printable(str(registry.status))}",
        f"Region: {printable(registry.region)}",
        f"Bucket: {_bucketText(registry)}",
        f"Storage backend: {printable(str(registry.storageBackend))}",
        f"Connection ID: {printable(registry.connectionId)}",
        f"Organization ID: {printable(registry.organizationId)}",
        f"Created by user ID: {printable(registry.createdByUserId)}",
        f"Created: {_timestamp(registry.createdAtUnix)}",
        f"Updated: {_timestamp(registry.updatedAtUnix)}",
    ]


def _bucketText(registry: LoreInstance) -> str:
    """The bucket for text output: `none` when LORe has made none (JSON keeps LORe's `""`)."""
    return printable(registry.bucket) if registry.bucket else _NO_BUCKET


def _timestamp(unix: int) -> str:
    moment: datetime | None = None
    try:
        moment = datetime.fromtimestamp(unix, UTC)
    except (OverflowError, OSError, ValueError):
        pass
    if moment is None:
        return str(unix)
    return f"{moment.strftime('%Y-%m-%dT%H:%M:%SZ')} ({unix})"


# -- the gate, the connection, the waits ----------------------------------------


def _openLore(io: RegistriesIo) -> LoreClient:
    _source, lore = openService(io, io.loreClientFactory)
    _LOG.debug(f"Signed in for LORe at {lore.origin}")
    return lore


def _chooseConnection(
    gateway: ConnectionGatewayClient,
    connections: Sequence[Connection],
    connectionName: str | None,
    registry: str,
) -> Connection:
    """`--connection` by its display name (as `findByName`), or the organization's one `ACTIVE` connection."""
    if connectionName is not None:
        matches = [connection for connection in connections if connection.displayName == connectionName]
        if len(matches) > 1:
            raise makeError(
                ErrorType.dependency,
                f"Connection Gateway at {gateway.gatewayOrigin} answered the request for the connections list "
                f"with something lumectl cannot use ({len(matches)} connections share one display name).",
                details={"gateway_origin": gateway.gatewayOrigin, "display_name": connectionName},
            )
        if not matches:
            raise makeError(
                ErrorType.precondition,
                f"No connection named {printable(connectionName)} in this organization.",
                details={"gateway_origin": gateway.gatewayOrigin, "display_name": connectionName},
            )
        return matches[0]
    active = sorted(
        (connection for connection in connections if connection.status == _ACTIVE_CONNECTION),
        key=lambda connection: (connection.displayName, connection.id),
    )
    if not active:
        raise makeError(
            ErrorType.precondition,
            f"This organization has no ACTIVE Cloud Connection to make registry {registry} in. Set one up with "
            "`lumectl connections setup <name> --gcp-project <project-id>`.",
            details={"gateway_origin": gateway.gatewayOrigin, "registry": registry},
        )
    if len(active) > 1:
        names = ", ".join(f"{printable(c.displayName)} ({printable(c.id)})" for c in active)
        raise makeError(
            ErrorType.validation,
            f"This organization has {len(active)} ACTIVE Cloud Connections: {names}. Choose one with "
            "--connection <name>.",
            details={"gateway_origin": gateway.gatewayOrigin, "registry": registry},
        )
    _LOG.info(f"Using the organization's one ACTIVE connection, {active[0].id}")
    return active[0]


def _connectionLabel(connections: Sequence[Connection], connectionId: str) -> str:
    """`<name> (<id>)` from the list just read, or the id alone when the list does not have it."""
    for connection in connections:
        if connection.id == connectionId:
            return f"{printable(connection.displayName)} ({printable(connectionId)})"
    return printable(connectionId)


def _freeTheNameHint(name: str, registry: LoreInstance) -> str:
    if registry.status == _PROVISIONING_FAILED:
        return f" `lumectl registries delete {name}` frees the name."
    return ""


def _provisioningFailed(lore: LoreClient, name: str, registry: LoreInstance) -> LumeCliError:
    return makeError(
        ErrorType.dependency,
        f"Registry {name} ({printable(registry.id)}) is {_PROVISIONING_FAILED}: LORe could not make its "
        f"bucket. `lumectl registries delete {name}` frees the name.",
        details=_details(lore, name, registry_status=registry.status),
    )


def _waitWhileProvisioning(lore: LoreClient, name: str, registry: LoreInstance, io: RegistriesIo) -> LoreInstance:
    """Read the registry every 5 s while it is `provisioning_pending`, for at most 600 s; then `13`."""
    started = io.monotonic()
    io.stderr.write(
        f"Registry {name} ({printable(registry.id)}) is {_PROVISIONING_PENDING}; waiting up to "
        f"{CREATE_POLL_BUDGET_SECONDS:.0f} s for it to become active.\n"
    )
    io.stderr.flush()
    while registry.status == _PROVISIONING_PENDING:
        waited = io.monotonic() - started
        if waited >= CREATE_POLL_BUDGET_SECONDS:
            raise makeError(
                ErrorType.timeout,
                f"Registry {name} ({printable(registry.id)}) is still provisioning after {waited:.0f} s; check "
                f"with `lumectl registries describe {name}`.",
                details=_details(lore, name, registry_status=registry.status),
            )
        io.sleep(min(CREATE_POLL_INTERVAL_SECONDS, CREATE_POLL_BUDGET_SECONDS - waited))
        previous = registry.status
        registry = lore.getInstance(name)
        if registry.status != previous:
            _progress(io, name, registry)
    return registry


def _waitUntilDeleted(lore: LoreClient, name: str, markedId: str, io: RegistriesIo) -> None:
    """Read the registry every 15 s until the one LORe marked (`markedId`) is gone, for at most 1200 s.

    Gone is LORe's `404 lore_instance_not_found`, or a registry of that name
    with another id: the deleted one's record is gone and a new registry holds
    the name. The deleted registry in `deletion_failed` is `12`; in any status
    but `deletion_pending` it is `12` at once, since LORe is no longer deleting
    it.
    """
    printableId = printable(markedId)
    started = io.monotonic()
    io.stderr.write(
        f"Registry {name} ({printableId}) is being deleted; waiting up to "
        f"{DELETE_POLL_BUDGET_SECONDS:.0f} s for LORe's sweep to remove it.\n"
    )
    io.stderr.flush()
    status: str | int | None = None
    while True:
        waited = io.monotonic() - started
        if waited >= DELETE_POLL_BUDGET_SECONDS:
            raise makeError(
                ErrorType.timeout,
                f"Registry {name} ({printableId}) is still deleting, not failed, after {waited:.0f} s; "
                f"check with `lumectl registries describe {name}`.",
                details=_details(lore, name, registry_status=status),
            )
        io.sleep(min(DELETE_POLL_INTERVAL_SECONDS, DELETE_POLL_BUDGET_SECONDS - waited))
        current = _readUnlessGone(lore, name)
        if current is None:
            io.stderr.write(f"Registry {name} ({printableId}) is gone.\n")
            io.stderr.flush()
            return
        if current.id != markedId:
            io.stderr.write(
                f"Registry {name} ({printableId}) is gone; a new registry {name} ({printable(current.id)}) "
                "now holds the name.\n"
            )
            io.stderr.flush()
            return
        if current.status != status:
            status = current.status
            _progress(io, name, current)
        if current.status == _DELETION_FAILED:
            raise makeError(
                ErrorType.dependency,
                f"Registry {name} ({printable(current.id)}) is {_DELETION_FAILED}: LORe could not finish deleting "
                f"it and kept its bucket {printable(current.bucket)}. Run `lumectl registries delete {name}` again "
                "to issue a new delete.",
                details=_details(lore, name, registry_status=current.status),
            )
        if current.status != _DELETION_PENDING:
            raise makeError(
                ErrorType.dependency,
                f"LORe reports registry {name} ({printable(current.id)}) as {printable(str(current.status))} "
                "after the delete.",
                details=_details(lore, name, registry_status=current.status),
            )


def _readUnlessGone(lore: LoreClient, name: str) -> LoreInstance | None:
    """The registry, or `None` once LORe answers `404 lore_instance_not_found`; any other failure is raised unchanged.

    A `404` without LORe's code (a proxy, or another service at that origin)
    says nothing about the registry, so it is raised like any other failure.
    """
    failure: LumeCliError | None = None
    try:
        return lore.getInstance(name)
    except LumeCliError as exc:
        failure = exc
    details = failure.details or {}
    if (
        details.get("status") == 404
        and "lore_origin" in details
        and details.get("detail") == _LORE_INSTANCE_NOT_FOUND
    ):
        return None
    # Raised after the `except`, never in it: the error carries no `__context__`.
    raise failure


def _progress(io: RegistriesIo, name: str, registry: LoreInstance) -> None:
    io.stderr.write(f"Registry {name} ({printable(registry.id)}) is {printable(str(registry.status))}.\n")
    io.stderr.flush()


def _confirmDelete(lore: LoreClient, name: str, registry: LoreInstance, io: RegistriesIo) -> None:
    """Warn and ask on stderr; anything but `y` or `yes`, EOF or an interrupt is `15`, and nothing is sent.

    The warning says the delete is by name (`runDelete`).
    """
    printableId = printable(registry.id)
    if registry.bucket:
        bucket = f". Its bucket {printable(registry.bucket)} is deleted with everything in it."
    else:
        bucket = "; it has no bucket."
    # LORe's `DELETE` takes the name and has no precondition on the id, so the
    # warning says what is confirmed: the name, not the id read above.
    io.stderr.write(
        f"Deleting registry {name} ({printableId}) deletes every operator in it, and anything that pulls from "
        f"them stops working{bucket} The delete is by name: it deletes whichever registry is named {name} when "
        "lumectl sends it.\n"
    )
    if not askYesNo(io, f"Delete registry {name} ({printableId})?"):
        raise makeError(
            ErrorType.precondition,
            f"Aborted: registry {name} was not deleted.",
            details=_details(lore, name),
        )


def _details(lore: LoreClient, registry: str, **extra: Any) -> dict[str, Any]:
    """An error's `details`: scalars only -- LORe's origin, the registry's name, and `extra`."""
    return {"lore_origin": lore.origin, "registry": registry, **extra}
