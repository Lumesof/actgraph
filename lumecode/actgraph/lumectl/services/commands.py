"""What every lumectl command group on a Lumesof service shares.

`ServiceIo` is everything such a command touches outside its own process
state; a group's own `Io` extends it with its client factory. `openService` is
the signed-in gate every command passes before it does anything else.
`printable` (`core/printable.py`'s, re-exported), `askYesNo` and
`writeAtomically` are the rendering, prompting and file writing the groups
share.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass
import os
from pathlib import Path
import secrets
from typing import TextIO, TypeVar

from lumecode.actgraph.lumectl.auth.caller_token_source import (
    CallerTokenSource,
    refuseStdinPromptWithExternalToken,
)
from lumecode.actgraph.lumectl.auth.caller_tokens import callerTokenSource
from lumecode.actgraph.lumectl.auth.user_token_source import UserTokenSource
from lumecode.actgraph.lumectl.core.environments import resolveDevDomain
from lumecode.actgraph.lumectl.core.printable import printable

__all__ = ["ServiceIo", "askYesNo", "openService", "printable", "userTokenSourceFactory", "writeAtomically"]

_ClientT = TypeVar("_ClientT")

# What `writeAtomically` writes is its owner's only: a setup script grants
# the account's project roles and lets a connection's Lumesof identity
# impersonate it, so only its owner may read or change it.
_PRIVATE_FILE_MODE = 0o600

_YES_ANSWERS = frozenset({"y", "yes"})


def _defaultTokenSource(
    environ: Mapping[str, str], userAgent: str, *, identityTokenUrl: str | None = None
) -> CallerTokenSource:
    # A group's `fromProcess` folded `--dev-domain` and `--access-token-file`
    # into `environ`, so the dev domain and the file are read from it.
    return callerTokenSource(
        environ=environ,
        devDomain=resolveDevDomain(None, environ),
        userAgent=userAgent,
        identityTokenUrl=identityTokenUrl,
    )


def userTokenSourceFactory(environ: Mapping[str, str], userAgent: str) -> CallerTokenSource:
    """The token source of a group whose service accepts a signed-in user only.

    The stored session of the dev domain's active account, exchanged for a
    user token -- never a workload's token or an access token file's. LORe's
    management and `/v2` routes require a user token bound to a live session,
    so the `registries` and `operators` groups set this as their
    `tokenSourceFactory`, as `jobs push` builds its `UserTokenSource`. With no
    stored user session (a workload account is active, or none), the gate's
    `precheck` exits `15` naming `lumectl auth login`.
    """
    return UserTokenSource(environ=environ, userAgent=userAgent)


@dataclass(frozen=True)
class ServiceIo:
    """Everything a service command touches outside its own process state.

    Tests pass their own environment (a config directory with a stored
    session), streams, working directory, and factories that point the client
    at an in-process server; there is no flag or environment variable for that.
    """

    environ: Mapping[str, str]
    userAgent: str
    stdin: TextIO
    stderr: TextIO
    # Relative paths resolve against it. `None` is the process's own, read
    # only by a command that needs one: a shell whose directory was removed
    # can still run every other command.
    workingDirectory: Path | None = None
    tokenSourceFactory: Callable[[Mapping[str, str], str], CallerTokenSource] = _defaultTokenSource
    # `--identity-api-url`'s `/token` for `--external-token`'s exchange; `None`
    # is the dev domain's. Read by the default token source only.
    identityTokenUrl: str | None = None


def openService(
    io: ServiceIo, clientFactory: Callable[[CallerTokenSource], _ClientT]
) -> tuple[CallerTokenSource, _ClientT]:
    """The signed-in gate: the caller token source, the service's origin, then the token.

    1. The source's own check (`precheck`): for a user, the stored session,
       unexpired (`15` when there is none or it expired, `11` when it cannot
       be used);
    2. the client, whose factory derives the service's origin (`11` for one
       it cannot derive), before any request;
    3. the caller token (for a user, `15` when the Auth API Server refuses the
       session, `12` when it cannot answer). The source caches it, so the
       client's requests reuse it.

    The source's and the client's own errors are raised unchanged.
    """
    if io.tokenSourceFactory is _defaultTokenSource:
        source = _defaultTokenSource(io.environ, io.userAgent, identityTokenUrl=io.identityTokenUrl)
    else:
        source = io.tokenSourceFactory(io.environ, io.userAgent)
    source.precheck()
    client = clientFactory(source)
    source.getToken()
    return source, client


def askYesNo(io: ServiceIo, question: str) -> bool:
    """Ask `question` with `[y/N]` on stderr; only `y` or `yes` (any case) is `True`, EOF and an interrupt `False`."""
    refuseStdinPromptWithExternalToken(io.environ)
    io.stderr.write(f"{question} [y/N] ")
    io.stderr.flush()
    answer = ""
    interrupted = False
    try:
        answer = io.stdin.readline()
    except KeyboardInterrupt:
        interrupted = True
    if interrupted or not answer.endswith("\n"):
        # End the prompt's line: nothing the user typed ended it.
        io.stderr.write("\n")
        io.stderr.flush()
    return not interrupted and answer.strip().lower() in _YES_ANSWERS


def writeAtomically(text: str, target: Path) -> str | None:
    """Write `text` to `target`, `0600`, replacing it atomically; `None`, or why it failed.

    A temporary file in the target's directory, created `O_EXCL` with mode
    `0600`, written, fsynced and renamed over the target. On any failure --
    and on an interrupt -- the temporary file is removed, so nothing is left
    behind. The reason is the `OSError`'s `strerror`, never its text.
    """
    temporary = target.parent / f".{target.name}.{secrets.token_hex(8)}.tmp"
    created = False
    replaced = False
    reason: str | None = None
    try:
        try:
            descriptor = os.open(temporary, os.O_CREAT | os.O_EXCL | os.O_WRONLY, _PRIVATE_FILE_MODE)
            created = True
            try:
                view = memoryview(text.encode("utf-8"))
                while view:
                    written = os.write(descriptor, view)
                    view = view[written:]
                os.fsync(descriptor)
            finally:
                os.close(descriptor)
            os.replace(temporary, target)
            replaced = True
        except OSError as exc:
            reason = exc.strerror or type(exc).__name__
    finally:
        if created and not replaced:
            try:
                os.unlink(temporary)
            except OSError:
                pass
    return reason
