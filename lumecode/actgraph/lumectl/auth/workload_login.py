"""`lumectl auth login --cred-file <path>`: sign in as a workload, with no browser.

`LUMECTL_DESIGN.md`, `### Auth`, "Workload accounts". The file's `type` says
which:

- `external_account`: the RFC 8693 exchange (`external_account.py`);
- `lumesof_workload_identity_key`: tokens minted locally (`workload_key.py`);
  a key whose certificate has expired is refused (`10`).

The login obtains one token to learn the account: its `sub`
(`service:<identity UUID>`) is the account id and its certified `email`, the
readable principal, the display name, both read without verifying, as for a
user. The account becomes the dev domain's active one; its row stores the
checked configuration, or the key file's path, never a token.

A file that cannot be read, does not parse, or is of another `type` exits
`10`; a refused exchange `15`; an unreachable endpoint `12`; a token that does
not name a workload `12`. Nothing is stored on any failure.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
import json
from pathlib import Path
import time
from typing import Any
import urllib.request

from lumecode.actgraph.local_state.local_state import (
    ACCOUNT_KIND_WORKLOAD_FEDERATED,
    ACCOUNT_KIND_WORKLOAD_KEY,
)
from lumecode.actgraph.lumectl.auth.caller_token_source import WORKLOAD_KEY_TYPE
from lumecode.actgraph.lumectl.auth.caller_tokens import CREDENTIAL_FILE_KEY, EXTERNAL_ACCOUNT_KEY
from lumecode.actgraph.lumectl.auth.external_account import (
    EXTERNAL_ACCOUNT_TYPE,
    FederatedTokenSource,
    parseExternalAccountConfig,
)
from lumecode.actgraph.lumectl.auth.session_store import writeWorkloadAccount
from lumecode.actgraph.lumectl.auth.user_token_source import UserToken
from lumecode.actgraph.lumectl.core.errors import ErrorType, LumeCliError, makeError
from lumecode.actgraph.lumectl.core.printable import printable
from lumecode.actgraph.lumectl.core.types import CommandResponse

__all__ = ["runCredFileLogin"]

_MAX_CRED_FILE_BYTES = 256 * 1024
_SERVICE_SUBJECT_PREFIX = "service:"


def _invalid(credFile: str, what: str) -> LumeCliError:
    return makeError(
        ErrorType.validation,
        f"The credential file {printable(credFile)} cannot be used: {what}.",
        details={"cred_file": printable(credFile)},
    )


def _readDocument(credFile: str) -> object:
    failure: LumeCliError | None = None
    try:
        with open(credFile, "rb") as handle:
            raw = handle.read(_MAX_CRED_FILE_BYTES + 1)
    except OSError as exc:
        failure = makeError(
            ErrorType.validation,
            f"Cannot read the credential file {printable(credFile)}: {exc.strerror or type(exc).__name__}.",
            details={"cred_file": printable(credFile)},
        )
    if failure is not None:
        raise failure
    document: object = None
    if len(raw) <= _MAX_CRED_FILE_BYTES:
        try:
            document = json.loads(raw)
        except (ValueError, RecursionError):
            document = None
    if document is None:
        raise _invalid(credFile, "it is not JSON")
    return document


def runCredFileLogin(
    *,
    credFile: str,
    devDomain: str,
    environ: Mapping[str, str],
    userAgent: str,
    workingDirectory: Path,
    clock: Callable[[], float] = time.time,
    opener: urllib.request.OpenerDirector | None = None,
    workloadIdentity: str | None = None,
) -> CommandResponse:
    """Sign in as the workload `credFile` names and make it `devDomain`'s active account.

    `workloadIdentity` (`--workload-identity` or `$LUMECTL_WORKLOAD_IDENTITY`,
    normalized) fills an `external_account` configuration's missing
    `workload_identity`; a file and a flag that disagree, or neither, are `11`.
    A key file names its own identity: a flag that names another is `11`.

    `workingDirectory` resolves a relative `credFile` and a relative
    `credential_source.file`. Raises `LumeCliError` as the module docstring
    maps each failure, with nothing stored.
    """
    absolute = str((workingDirectory / Path(credFile).expanduser()).absolute())
    document = _readDocument(absolute)
    documentType = document.get("type") if isinstance(document, dict) else None
    credentialConfig: dict[str, Any]
    if documentType == EXTERNAL_ACCOUNT_TYPE:
        config = parseExternalAccountConfig(
            document, credFile=absolute, workingDirectory=workingDirectory, workloadIdentity=workloadIdentity
        )
        kind = ACCOUNT_KIND_WORKLOAD_FEDERATED
        token = FederatedTokenSource(
            config=config,
            credFile=absolute,
            devDomain=devDomain,
            userAgent=userAgent,
            environ=environ,
            clock=clock,
            opener=opener,
        ).getToken()
        credentialConfig = {CREDENTIAL_FILE_KEY: absolute, EXTERNAL_ACCOUNT_KEY: config.document}
    elif documentType == WORKLOAD_KEY_TYPE:
        # Imported here: minting needs `cryptography`.
        from lumecode.actgraph.lumectl.auth.workload_key import (
            WorkloadKeyTokenSource,
            parseWorkloadKeyFile,
        )

        keyFile = parseWorkloadKeyFile(document, path=absolute)
        # A key file names its own identity: a target identity must be it.
        keyIdentity = keyFile.certificate.certifiedIdentity
        keyAccount = f"service:{keyIdentity.identityUuid}" if keyIdentity is not None else ""
        if workloadIdentity is not None and workloadIdentity != keyAccount:
            raise makeError(
                ErrorType.config,
                f"The key file {printable(absolute)} is a key of {keyAccount or 'no identity'}, not of the "
                f"target workload identity {workloadIdentity}.",
                details={"cred_file": printable(absolute), "workload_identity": workloadIdentity},
            )
        if keyFile.isExpired(clock()):
            raise _invalid(
                absolute,
                f"key {keyFile.keyId} has expired; create a new one with "
                "`lumectl iam workload-identities keys create`",
            )
        kind = ACCOUNT_KIND_WORKLOAD_KEY
        token = WorkloadKeyTokenSource(
            keyFile=keyFile, devDomain=devDomain, userAgent=userAgent, clock=clock
        ).getToken()
        credentialConfig = {CREDENTIAL_FILE_KEY: absolute}
    else:
        raise _invalid(absolute, f"its type is neither {EXTERNAL_ACCOUNT_TYPE} nor {WORKLOAD_KEY_TYPE}")
    displayEmail = _requireWorkload(token, absolute)
    writeWorkloadAccount(
        accountId=token.subject,
        displayEmail=displayEmail,
        kind=kind,
        credentialConfig=credentialConfig,
        environ=environ,
        devDomain=devDomain,
        nowUnix=clock(),
    )
    return CommandResponse(
        command="auth login",
        success=True,
        message=f"Signed in as {printable(displayEmail)} (workload)",
        data={
            "email": displayEmail,
            "account_id": token.subject,
            "kind": kind,
            "dev_domain": devDomain,
        },
    )


def _requireWorkload(token: UserToken, credFile: str) -> str:
    """The token's readable principal; `12` when the token names no workload."""
    if not token.subject.startswith(_SERVICE_SUBJECT_PREFIX) or not token.email:
        raise makeError(
            ErrorType.dependency,
            f"The token obtained with {printable(credFile)} does not name a workload "
            "(no service subject and certified email), so nothing was stored.",
            details={"cred_file": printable(credFile)},
        )
    return token.email
