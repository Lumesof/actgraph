"""`lumectl iam workload-identities`, their `keys`, and `iam federation-grants`.

`LUMECTL_DESIGN.md`, `### IAM`. Client-only commands over sim-api's and
oidc-api's routes (`iam/client.py`), under the active account, user or
workload, or `--access-token-file`.

`keys create` is the one that differs (unified design §7.1): it generates an
Ed25519 key pair here, registers the public half with a proof-of-possession
CSR, and writes the key file `auth login --cred-file` reads
(`auth/workload_key.py`), mode `0600`; the private key never leaves this
machine. Registration takes a `services` user token, which lumectl obtains
from the Auth API Server for the signed-in user (`POST
/auth/user-token?audience=services`); a workload account, or an access token
file, can hold no such token, so `keys create` refuses it (exit `15`) before
any request. `--lifetime-days` above 180, or below 1, is refused (exit `10`)
before any request; so is an existing `--key-file` without `--force`.
"""

from __future__ import annotations

import base64
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import datetime
import json
import os
from pathlib import Path
import sys
import time
from typing import Any, TextIO

from lumecode.actgraph.lumectl.auth.caller_token_source import CallerTokenSource
from lumecode.actgraph.lumectl.auth.caller_token_source import refuseStdinPromptWithExternalToken
from lumecode.actgraph.lumectl.auth.caller_tokens import callerTokenSource, identityApiOriginFor
from lumecode.actgraph.lumectl.auth.user_token_source import UserTokenSource
from lumecode.actgraph.lumectl.core.environments import identityApiUrl, resolveDevDomain, simApiUrl
from lumecode.actgraph.lumectl.core.errors import ErrorType, LumeCliError, makeError
from lumecode.actgraph.lumectl.core.printable import printable
from lumecode.actgraph.lumectl.core.types import CommandResponse
from lumecode.actgraph.lumectl.iam.client import IamApiClient

__all__ = [
    "MAX_KEY_LIFETIME_DAYS",
    "IamIo",
    "runGrantsCreate",
    "runGrantsDelete",
    "runGrantsDescribe",
    "runGrantsList",
    "runIdentitiesCreate",
    "runIdentitiesDelete",
    "runIdentitiesDescribe",
    "runIdentitiesList",
    "runKeysCreate",
    "runKeysDelete",
    "runKeysList",
]

#: SIM's `MAX_WORKLOAD_KEY_LIFETIME_SECONDS` in days (unified design §7.1).
MAX_KEY_LIFETIME_DAYS = 180
_SECONDS_PER_DAY = 86400
_SERVICES_AUDIENCE = "services"
_SIM_API = "sim-api"
_OIDC_API = "oidc-api"
_SERVICE_PREFIX = "service:"


@dataclass(frozen=True)
class IamIo:
    """Everything an `iam` command touches outside its own process state.

    `fromArgs` is the real thing. Tests pass their own environment (a config
    directory with a stored account), the in-process servers' origins and
    their streams; there is no flag for those origins.
    """

    environ: Mapping[str, str]
    devDomain: str
    userAgent: str
    simApiOrigin: str
    identityApiOrigin: str
    accessTokenFile: str | None = None
    #: `--external-token` and `--workload-identity` (their variables are read
    #: when unset); the exchange goes to `identityApiOrigin`'s `/token`.
    externalTokenFile: str | None = None
    workloadIdentity: str | None = None
    stdin: TextIO = sys.stdin
    stderr: TextIO = sys.stderr
    clock: Callable[[], float] = time.time
    #: How `keys create` writes the key file's bytes to the open descriptor:
    #: `os.write`, or a test's, which fails to show nothing is left behind.
    writeBytes: Callable[[int, bytes], int] = os.write

    @classmethod
    def fromArgs(cls, args: Any, *, environ: Mapping[str, str] | None = None) -> IamIo:
        """The process's own: `--dev-domain`, `--access-token-file`, and the
        `User-Agent` the parser was given (`args.userAgent`)."""
        environ = os.environ if environ is None else environ
        devDomain = resolveDevDomain(args, environ)
        return cls(
            environ=environ,
            devDomain=devDomain,
            userAgent=args.userAgent,
            simApiOrigin=simApiUrl(devDomain),
            identityApiOrigin=identityApiOriginFor(args) or identityApiUrl(devDomain),
            accessTokenFile=getattr(args, "access_token_file", None),
            externalTokenFile=getattr(args, "external_token", None),
            workloadIdentity=getattr(args, "workload_identity_selector", None),
        )

    def callerSource(self) -> CallerTokenSource:
        source = callerTokenSource(
            environ=self.environ,
            devDomain=self.devDomain,
            userAgent=self.userAgent,
            accessTokenFile=self.accessTokenFile,
            externalTokenFile=self.externalTokenFile,
            workloadIdentity=self.workloadIdentity,
            clock=self.clock,
            identityTokenUrl=f"{self.identityApiOrigin}/token",
            stdin=self.stdin.read,
        )
        source.precheck()
        return source

    def simApi(self, source: CallerTokenSource | None = None) -> IamApiClient:
        return IamApiClient(
            origin=self.simApiOrigin, serviceName=_SIM_API, tokenSource=source or self.callerSource()
        )

    def oidcApi(self) -> IamApiClient:
        return IamApiClient(origin=self.identityApiOrigin, serviceName=_OIDC_API, tokenSource=self.callerSource())


def _table(rows: list[tuple[str, ...]]) -> list[str]:
    widths = [max(len(row[column]) for row in rows) for column in range(len(rows[0]))]
    return ["  ".join(cell.ljust(width) for cell, width in zip(row, widths)).rstrip() for row in rows]


def _cell(item: Mapping[str, Any], key: str) -> str:
    value = item.get(key)
    return printable(str(value)) if value not in (None, "") else "-"


def _principalOf(identity: Mapping[str, Any], name: str) -> str:
    """sim-api's `principal` for workload identity `name`: a required `service:`
    string, else `12` (an answer lumectl cannot use)."""
    principal = identity.get("principal")
    if not isinstance(principal, str) or not principal.startswith(_SERVICE_PREFIX):
        raise makeError(
            ErrorType.dependency,
            f"{_SIM_API} answered workload identity {printable(name)} with something lumectl cannot use "
            "(no service: principal).",
            details={"workload_identity": printable(name)},
        )
    return principal


def _confirm(io: IamIo, prompt: str, abort: str) -> None:
    """The `[y/N]` confirmation on stderr; anything but `y` or `yes` aborts (`15`).

    With `--external-token -`, stdin holds the token: refused (`10`), naming `--yes`."""
    refuseStdinPromptWithExternalToken(io.environ, io.externalTokenFile)
    io.stderr.write(f"{prompt} [y/N] ")
    io.stderr.flush()
    answer = (io.stdin.readline() or "").strip().lower()
    if answer not in ("y", "yes"):
        raise makeError(ErrorType.precondition, abort)


# -- workload identities --------------------------------------------------------


def runIdentitiesCreate(*, name: str, io: IamIo) -> CommandResponse:
    created = io.simApi().createWorkloadIdentity(name)
    return CommandResponse(
        command="iam workload-identities create",
        success=True,
        message=f"Created workload identity {_cell(created, 'name')} ({_cell(created, 'principal')}).",
        data=created,
    )


def runIdentitiesList(*, includeDeleted: bool, io: IamIo) -> CommandResponse:
    identities = io.simApi().listWorkloadIdentities(includeDeleted=includeDeleted)
    rows = [("NAME", "UUID", "PRINCIPAL", "STATE", "CREATED", "CREATED BY")] + [
        tuple(_cell(item, key) for key in ("name", "uuid", "principal", "state", "created_at", "created_by"))
        for item in identities
    ]
    message = "\n".join(_table(rows)) if identities else "No workload identities."
    return CommandResponse(
        command="iam workload-identities list",
        success=True,
        message=message,
        data={"workload_identities": identities},
    )


def runIdentitiesDescribe(*, name: str, io: IamIo) -> CommandResponse:
    identity = io.simApi().getWorkloadIdentity(name)
    lines = [f"{label}: {_cell(identity, key)}" for label, key in (
        ("Name", "name"), ("UUID", "uuid"), ("Principal", "principal"), ("State", "state"),
        ("Created", "created_at"), ("Created by", "created_by"),
    )]
    return CommandResponse(
        command="iam workload-identities describe", success=True, message="\n".join(lines), data=identity
    )


def runIdentitiesDelete(*, name: str, yes: bool, io: IamIo) -> CommandResponse:
    client = io.simApi()
    if not yes:
        _confirm(
            io,
            f"Delete workload identity {printable(name)}? Its keys are revoked and its tokens stop verifying.",
            f"Aborted: workload identity {printable(name)} was not deleted.",
        )
    client.deleteWorkloadIdentity(name)
    return CommandResponse(
        command="iam workload-identities delete",
        success=True,
        message=f"Deleted workload identity {printable(name)}.",
        data={"name": name, "deleted": True},
    )


# -- workload identity keys -------------------------------------------------------


def _servicesSource(io: IamIo) -> UserTokenSource:
    """The signed-in user's `services`-token source; `15` for anything else, before any request."""
    source = io.callerSource()
    if not isinstance(source, UserTokenSource):
        raise makeError(
            ErrorType.precondition,
            f"`iam workload-identities keys create` registers a key with a `services` user token, which "
            f"only a signed-in user holds; the active caller is {source.describe()} ({source.kind}). "
            "Sign in as a user with `lumectl auth login --email <you>` and run it again.",
            details={"caller_token_source": source.kind},
        )
    return UserTokenSource(
        environ=io.environ,
        userAgent=io.userAgent,
        devDomain=io.devDomain,
        clock=io.clock,
        audience=_SERVICES_AUDIENCE,
    )


def _isoUtc(value: str) -> str:
    """`value` (RFC 3339 from sim-api) as given, checked to parse."""
    datetime.fromisoformat(value)
    return value


def _writeKeyFile(
    path: Path, document: Mapping[str, Any], *, force: bool, writeBytes: Callable[[int, bytes], int]
) -> None:
    """`document` as JSON at `path`, created `0600`; with `force` an existing file is replaced.

    With `force` the bytes go to a temporary file beside `path`, renamed over
    it. On any failure once a file was created -- an `OSError`, or an
    interrupt such as `KeyboardInterrupt` -- that file (the temporary one, or
    `path` itself) is removed before the exception propagates, so a failed
    write leaves no partial key file (and no private key) behind.
    """
    text = json.dumps(dict(document), indent=2, sort_keys=True).encode("utf-8") + b"\n"
    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL
    target = path.with_name(f".{path.name}.{os.getpid()}.tmp") if force else path
    descriptor = os.open(target, flags, 0o600)
    try:
        try:
            remaining = text
            while remaining:
                written = writeBytes(descriptor, remaining)
                remaining = remaining[written:]
        finally:
            os.close(descriptor)
        if force:
            os.replace(target, path)
    except BaseException:
        try:
            os.unlink(target)
        except FileNotFoundError:
            pass
        raise


def runKeysCreate(
    *, workloadIdentity: str, keyFile: str, lifetimeDays: int, force: bool, io: IamIo
) -> CommandResponse:
    """Generate a key here, register it, and write the key file `auth login --cred-file` reads."""
    if not 1 <= lifetimeDays <= MAX_KEY_LIFETIME_DAYS:
        raise makeError(
            ErrorType.validation,
            f"--lifetime-days must be between 1 and {MAX_KEY_LIFETIME_DAYS}, got {lifetimeDays}.",
            details={"lifetime_days": lifetimeDays},
        )
    path = Path(keyFile).expanduser().absolute()
    if path.is_dir():
        raise makeError(
            ErrorType.validation,
            f"The key file {printable(str(path))} is a directory; name a file.",
            details={"key_file": printable(str(path))},
        )
    if (path.exists() or path.is_symlink()) and not force:
        raise makeError(
            ErrorType.validation,
            f"The key file {printable(str(path))} exists; pass --force to replace it.",
            details={"key_file": printable(str(path))},
        )
    if not path.parent.is_dir():
        raise makeError(
            ErrorType.validation,
            f"The key file's directory {printable(str(path.parent))} does not exist.",
            details={"key_file": printable(str(path))},
        )
    servicesSource = _servicesSource(io)
    principal = _principalOf(io.simApi().getWorkloadIdentity(workloadIdentity), workloadIdentity)
    # Imported here: `cryptography`, which only a key needs.
    from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
    from cryptography.hazmat.primitives.serialization import Encoding, NoEncryption, PrivateFormat

    from lumecode.iam.service_identity_tokens.bootstrap import buildServicePrincipalCsr
    from lumecode.actgraph.lumectl.auth.workload_key import parseWorkloadKeyFile

    key = Ed25519PrivateKey.generate()
    csr = buildServicePrincipalCsr(private_key=key, principal=principal)
    registered = io.simApi(servicesSource).registerWorkloadIdentityKey(
        workloadIdentity,
        csrDerBase64=base64.b64encode(csr).decode("ascii"),
        lifetimeSeconds=lifetimeDays * _SECONDS_PER_DAY,
    )
    keyId = registered.get("key_id")
    document = {
        "type": "lumesof_workload_identity_key",
        "workload_identity": workloadIdentity,
        "email": principal.removeprefix(_SERVICE_PREFIX),
        "organization_id": servicesSource.getToken().organizationId,
        "key_id": keyId,
        "private_key": key.private_bytes(Encoding.PEM, PrivateFormat.PKCS8, NoEncryption()).decode("ascii"),
        "certificate_chain": [registered.get("certificate_der")],
        "expires_at": registered.get("expires_at"),
        # SIM's registration response, verbatim: the tokens' `iss` and `aud`.
        "issuer": registered.get("issuer"),
        "audience": registered.get("audience"),
    }
    del key
    deleteHint = (
        f"The key {keyId} is registered; delete it with `lumectl iam workload-identities keys delete "
        f"{workloadIdentity} {keyId}`."
    )
    failure: LumeCliError | None = None
    try:
        _isoUtc(str(document["expires_at"]))
        # What `auth login --cred-file` will read: refuse to write a file it would refuse.
        parseWorkloadKeyFile(document, path=str(path))
    except (ValueError, LumeCliError):
        failure = makeError(
            ErrorType.dependency,
            f"{_SIM_API} answered the registration with something lumectl cannot use as a key file. {deleteHint}",
            details={"key_id": keyId},
        )
    if failure is not None:
        raise failure
    try:
        _writeKeyFile(path, document, force=force, writeBytes=io.writeBytes)
    except OSError as exc:
        failure = makeError(
            ErrorType.config,
            f"Cannot write the key file {printable(str(path))}: {exc.strerror or type(exc).__name__}. {deleteHint}",
            details={"key_file": printable(str(path)), "key_id": keyId},
        )
    if failure is not None:
        raise failure
    return CommandResponse(
        command="iam workload-identities keys create",
        success=True,
        message=(
            f"Created key {keyId} for workload identity {printable(workloadIdentity)}, valid until "
            f"{document['expires_at']}; the key file is {printable(str(path))} (mode 0600). Sign in with "
            f"`lumectl auth login --cred-file {printable(str(path))}`."
        ),
        data={
            "key_id": keyId,
            "workload_identity": workloadIdentity,
            "key_file": str(path),
            "expires_at": document["expires_at"],
        },
    )


def runKeysList(*, workloadIdentity: str, io: IamIo) -> CommandResponse:
    keys = io.simApi().listWorkloadIdentityKeys(workloadIdentity)
    rows = [("KEY ID", "STATE", "CREATED", "EXPIRES", "CREATED BY")] + [
        tuple(_cell(item, key) for key in ("key_id", "state", "created_at", "expires_at", "created_by"))
        for item in keys
    ]
    message = "\n".join(_table(rows)) if keys else f"No keys for workload identity {printable(workloadIdentity)}."
    return CommandResponse(
        command="iam workload-identities keys list", success=True, message=message, data={"keys": keys}
    )


def runKeysDelete(*, workloadIdentity: str, keyId: str, yes: bool, io: IamIo) -> CommandResponse:
    client = io.simApi()
    if not yes:
        _confirm(
            io,
            f"Delete key {printable(keyId)} of {printable(workloadIdentity)}? Its tokens stop verifying.",
            f"Aborted: key {printable(keyId)} was not deleted.",
        )
    client.deleteWorkloadIdentityKey(workloadIdentity, keyId)
    return CommandResponse(
        command="iam workload-identities keys delete",
        success=True,
        message=f"Deleted key {printable(keyId)} of workload identity {printable(workloadIdentity)}.",
        data={"workload_identity": workloadIdentity, "key_id": keyId, "deleted": True},
    )


# -- federation grants ---------------------------------------------------------------


def _grantLines(grant: Mapping[str, Any]) -> list[str]:
    return [f"{label}: {_cell(grant, key)}" for label, key in (
        ("Grant", "grant_id"), ("Workload identity", "workload_identity"),
        ("Workload identity UUID", "workload_identity_uuid"), ("Issuer", "external_issuer"),
        ("Subject", "external_subject"), ("State", "state"), ("Description", "description"),
        ("Created", "created_at"), ("Created by", "created_by"),
    )]


def runGrantsCreate(
    *, workloadIdentity: str, issuer: str, subject: str, description: str | None, io: IamIo
) -> CommandResponse:
    """A Grant mapping one external `(issuer, subject)` to `workloadIdentity`: a name of
    the caller's organization, resolved at sim-api, or a full `service:` principal."""
    principal = workloadIdentity
    if not workloadIdentity.startswith(_SERVICE_PREFIX):
        principal = _principalOf(io.simApi().getWorkloadIdentity(workloadIdentity), workloadIdentity)
    body = {"external_issuer": issuer, "external_subject": subject, "workload_identity": principal}
    if description:
        body["description"] = description
    grant = io.oidcApi().createGrant(body)
    return CommandResponse(
        command="iam federation-grants create",
        success=True,
        message="\n".join(
            [
                f"Created federation grant {_cell(grant, 'grant_id')}.",
                *_grantLines(grant)[1:],
                # The ready-to-use line: the external token on stdin, the
                # identity by UUID (the design's "The target workload identity").
                "Run a command as the workload with the external token on stdin:",
                f"  <your OIDC token command> | lumectl --external-token - --workload-identity "
                f"{_cell(grant, 'workload_identity_uuid')} <command>",
            ]
        ),
        data=grant,
    )


def runGrantsList(*, io: IamIo) -> CommandResponse:
    grants = io.oidcApi().listGrants()
    rows = [("GRANT ID", "WORKLOAD IDENTITY", "WORKLOAD IDENTITY UUID", "ISSUER", "SUBJECT", "STATE")] + [
        tuple(_cell(item, key) for key in (
            "grant_id", "workload_identity", "workload_identity_uuid", "external_issuer", "external_subject", "state"
        ))
        for item in grants
    ]
    message = "\n".join(_table(rows)) if grants else "No federation grants."
    return CommandResponse(command="iam federation-grants list", success=True, message=message, data={"grants": grants})


def runGrantsDescribe(*, grantId: str, io: IamIo) -> CommandResponse:
    grant = io.oidcApi().getGrant(grantId)
    return CommandResponse(
        command="iam federation-grants describe", success=True, message="\n".join(_grantLines(grant)), data=grant
    )


def runGrantsDelete(*, grantId: str, yes: bool, io: IamIo) -> CommandResponse:
    client = io.oidcApi()
    if not yes:
        _confirm(
            io,
            f"Delete federation grant {printable(grantId)}? Its exchanges stop; tokens already issued keep "
            "their validity.",
            f"Aborted: federation grant {printable(grantId)} was not deleted.",
        )
    client.deleteGrant(grantId)
    return CommandResponse(
        command="iam federation-grants delete",
        success=True,
        message=f"Deleted federation grant {printable(grantId)}.",
        data={"grant_id": grantId, "deleted": True},
    )
