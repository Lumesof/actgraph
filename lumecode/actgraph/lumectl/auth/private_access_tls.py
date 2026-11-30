"""The optional lumesof-access client identity every lumectl HTTPS client shares.

``lumesof-access`` writes a certificate chain and private key under its own
staging state directory.  It replaces the two files while holding
``state.lock`` exclusively.  Lumectl takes a shared lock while it validates
and loads both paths, so a renewal is one transaction to every cooperating
reader.

No identity is the normal state: the caller's TLS context is returned
unchanged.  A partial or unsafe identity is never silently ignored.  Fixed,
safe errors distinguish an active producer from an unsafe identity without
repeating an OpenSSL error or file contents.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass
import os
from pathlib import Path
import ssl
import stat
import sys
import time

from lumecode.actgraph.lumectl.core.errors import ErrorType, LumeCliError, makeError

PRIVATE_ACCESS_IDENTITY_ERROR = (
    "The lumesof-access identity for lumectl is incomplete or unsafe. "
    "Run lumesof-access enable --include-lumectl=false to opt out, or rerun "
    "lumesof-access enable --include-lumectl=true to repair it."
)

PRIVATE_ACCESS_IDENTITY_BUSY_ERROR = (
    "The lumesof-access identity is being updated. lumesof-access enable or "
    "lumesof-access revoke may be running. Let it finish, then retry lumectl."
)

_ACCESS_DIRECTORY = Path("lumesof-access") / "staging"
_CHAIN_FILE = "lumectl-client-chain.pem"
_KEY_FILE = "lumectl-client-key.pem"
_LOCK_FILE = "state.lock"


@dataclass(frozen=True)
class PrivateAccessIdentityPaths:
    directory: Path
    certificateChain: Path
    privateKey: Path
    stateLock: Path


def privateAccessIdentityPaths(
    *,
    environ: Mapping[str, str] | None = None,
    platform: str | None = None,
) -> PrivateAccessIdentityPaths | None:
    """The exact paths Go's ``os.UserConfigDir`` producer uses.

    Unsupported platforms, a missing ``HOME`` and a relative XDG directory
    have no producer path.  They therefore behave as a machine on which the
    optional pair is absent; no alternative directory is searched.
    """

    values = os.environ if environ is None else environ
    currentPlatform = sys.platform if platform is None else platform
    configDirectory: Path | None = None
    if currentPlatform == "darwin":
        home = values.get("HOME", "")
        if home:
            configDirectory = Path(home) / "Library" / "Application Support"
    elif currentPlatform.startswith("linux"):
        xdg = values.get("XDG_CONFIG_HOME", "")
        if xdg:
            configDirectory = Path(xdg)
        else:
            home = values.get("HOME", "")
            if home:
                configDirectory = Path(home) / ".config"
    if configDirectory is None or not configDirectory.is_absolute():
        return None
    directory = configDirectory / _ACCESS_DIRECTORY
    return PrivateAccessIdentityPaths(
        directory=directory,
        certificateChain=directory / _CHAIN_FILE,
        privateKey=directory / _KEY_FILE,
        stateLock=directory / _LOCK_FILE,
    )


def privateAccessSslContext(
    contextFactory: Callable[[], ssl.SSLContext],
    *,
    environ: Mapping[str, str] | None = None,
    platform: str | None = None,
    _lockTimeoutSeconds: float = 2.0,
) -> ssl.SSLContext:
    """Return ``contextFactory()`` with the optional client identity loaded.

    The factory is caller-owned: urllib passes ``ssl.create_default_context``
    and httpx passes its own default-context factory, preserving each
    transport's trust roots when the pair is absent.
    """

    context = contextFactory()
    paths = privateAccessIdentityPaths(environ=environ, platform=platform)
    if paths is None or not paths.directory.exists():
        return context
    # The producer's state directory and lock exist even when the user has
    # opted out.  Do not create, validate or otherwise make that ordinary
    # no-pair state observable to a caller.  If either path is present, both
    # are checked again under the producer's lock below.
    pathReadFailed = False
    try:
        if not _pathExists(paths.certificateChain) and not _pathExists(paths.privateKey):
            return context
    except OSError:
        pathReadFailed = True
    if pathReadFailed:
        _raiseIdentityError()
    invalidIdentity = False
    try:
        try:
            _validateDirectory(paths.directory)
            lockFile = _openStateLock(paths.stateLock)
        except (OSError, ValueError):
            raise ValueError("unsafe identity state") from None
        lockAcquired = False
        try:
            import fcntl

            _acquireSharedStateLock(
                lockFile,
                timeoutSeconds=_lockTimeoutSeconds,
            )
            lockAcquired = True
            try:
                chainExists = _validatePrivateFile(paths.certificateChain)
                keyExists = _validatePrivateFile(paths.privateKey)
                if not chainExists and not keyExists:
                    return context
                if not chainExists or not keyExists:
                    raise ValueError("partial identity")
                context.load_cert_chain(
                    certfile=os.fspath(paths.certificateChain),
                    keyfile=os.fspath(paths.privateKey),
                )
            finally:
                if lockAcquired:
                    fcntl.flock(lockFile.fileno(), fcntl.LOCK_UN)
        finally:
            lockFile.close()
    except LumeCliError:
        raise
    except (ImportError, OSError, ValueError):
        invalidIdentity = True
    if invalidIdentity:
        _raiseIdentityError()
    return context


def _acquireSharedStateLock(lockFile, *, timeoutSeconds: float) -> None:
    import fcntl

    deadline = time.monotonic() + max(0.0, timeoutSeconds)
    while True:
        try:
            fcntl.flock(lockFile.fileno(), fcntl.LOCK_SH | fcntl.LOCK_NB)
            return
        except BlockingIOError:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise makeError(
                    ErrorType.config,
                    PRIVATE_ACCESS_IDENTITY_BUSY_ERROR,
                ) from None
            time.sleep(min(0.05, remaining))


def _validateDirectory(directory: Path) -> None:
    info = directory.lstat()
    if not stat.S_ISDIR(info.st_mode) or stat.S_IMODE(info.st_mode) != 0o700:
        raise ValueError("unsafe directory")
    if hasattr(os, "geteuid") and info.st_uid != os.geteuid():
        raise ValueError("foreign directory")


def _pathExists(path: Path) -> bool:
    try:
        path.lstat()
    except FileNotFoundError:
        return False
    return True


def _openStateLock(path: Path):
    flags = os.O_RDWR
    if hasattr(os, "O_CLOEXEC"):
        flags |= os.O_CLOEXEC
    if hasattr(os, "O_NOFOLLOW"):
        flags |= os.O_NOFOLLOW
    created = False
    try:
        descriptor = os.open(path, flags | os.O_CREAT | os.O_EXCL, 0o600)
        created = True
    except FileExistsError:
        descriptor = os.open(path, flags)
    try:
        if created:
            os.fchmod(descriptor, 0o600)
        info = os.fstat(descriptor)
        if not stat.S_ISREG(info.st_mode) or stat.S_IMODE(info.st_mode) != 0o600:
            raise ValueError("unsafe lock")
        if hasattr(os, "geteuid") and info.st_uid != os.geteuid():
            raise ValueError("foreign lock")
        return os.fdopen(descriptor, "r+b", closefd=True)
    except BaseException:
        os.close(descriptor)
        raise


def _validatePrivateFile(path: Path) -> bool:
    try:
        info = path.lstat()
    except FileNotFoundError:
        return False
    if not stat.S_ISREG(info.st_mode) or stat.S_IMODE(info.st_mode) != 0o600:
        raise ValueError("unsafe identity")
    if hasattr(os, "geteuid") and info.st_uid != os.geteuid():
        raise ValueError("foreign identity")
    flags = os.O_RDONLY
    if hasattr(os, "O_CLOEXEC"):
        flags |= os.O_CLOEXEC
    if hasattr(os, "O_NOFOLLOW"):
        flags |= os.O_NOFOLLOW
    descriptor = os.open(path, flags)
    try:
        opened = os.fstat(descriptor)
        if (opened.st_dev, opened.st_ino) != (info.st_dev, info.st_ino):
            raise ValueError("identity changed")
    finally:
        os.close(descriptor)
    return True


def _raiseIdentityError() -> None:
    raise makeError(ErrorType.config, PRIVATE_ACCESS_IDENTITY_ERROR) from None
