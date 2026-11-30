"""The gateway's public origin TLS: material, hot-reloaded context, watcher (design §7).

The origin Secret `cluster-api-origin` in the control namespace is mounted
into the gateway pod. The gateway reads two keys from it, and these names are
the contract with the Security Controller, which writes them:

- `tls.crt`: the origin certificate chain, PEM, leaf first;
- `tls.key`: the leaf's private key, PKCS#8 PEM.

Clients connect directly and present no certificate (design §7): the origin
requests none. A Secret an earlier Security Controller image wrote may still
carry the retired `client-ca-bundle.crt`; the gateway ignores it, present or not.

The cluster manifest renders the Secret with no data, so a cluster whose
certificate was never pulled (or whose Secret was cleared) mounts an empty
directory, or files with no bytes. `OriginTlsMaterial.readFrom` returns None
then: either key absent or zero-length is *no certificate*.

`OriginTlsMaterial.buildServerContext` turns the pair into a fresh server
context that requests no client certificate; `ReloadingServerSslContext` holds
the one context the listener is bound with and points every new handshake at
the latest material; `OriginTlsWatcher` polls the mount, opens the listener on the
first valid material, swaps the context on a change, closes the listener when
the Secret is emptied, and keeps the last good material when a change is
invalid.
"""

from __future__ import annotations

import asyncio
import base64
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
import datetime
import os
import re
import ssl
from typing import Protocol

from lumecode.base.python.logging import lumesof_logging

__all__ = [
    "DEFAULT_ORIGIN_RELOAD_SECONDS",
    "ORIGIN_CERT_CHAIN_KEY",
    "ORIGIN_NO_CERTIFICATE",
    "ORIGIN_PRIVATE_KEY_KEY",
    "ORIGIN_SECRET_KEYS",
    "ORIGIN_SERVING",
    "OriginListenerControl",
    "OriginTlsMaterial",
    "OriginTlsMaterialChanged",
    "OriginTlsMaterialError",
    "OriginTlsWatcher",
    "ReloadingServerSslContext",
]

ORIGIN_CERT_CHAIN_KEY = "tls.crt"
ORIGIN_PRIVATE_KEY_KEY = "tls.key"
ORIGIN_SECRET_KEYS = (ORIGIN_CERT_CHAIN_KEY, ORIGIN_PRIVATE_KEY_KEY)
DEFAULT_ORIGIN_RELOAD_SECONDS = 5.0
#: `/readyz`'s informational `origin` field.
ORIGIN_SERVING = "serving"
ORIGIN_NO_CERTIFICATE = "no-certificate"

#: Kubernetes' atomic writer publishes a Secret volume's files in a timestamped
#: directory and swaps this link to it in one rename.
_DATA_LINK = "..data"
_READ_ATTEMPTS = 5
_PEM_CERTIFICATE = re.compile(
    rb"-----BEGIN CERTIFICATE-----\s*(.+?)\s*-----END CERTIFICATE-----", re.DOTALL
)

_LOG = lumesof_logging.getLogger(__name__)


class OriginTlsMaterialError(ValueError):
    """The origin Secret holds a full set that does not make a usable context.

    The message names what is wrong and never carries the material.
    """


class OriginTlsMaterialChanged(Exception):
    """The Secret changed between reading the material and loading it; read it again."""


@dataclass(frozen=True)
class OriginTlsMaterial:
    """One reading of the origin Secret's two keys, bytes as written.

    `source_dir` is the directory they were read from: under Kubernetes'
    layout the timestamped directory `..data` named, which the kubelet never
    modifies once published (it only removes it after the next swap).
    """

    cert_chain_pem: bytes
    private_key_pem: bytes
    source_dir: str

    @classmethod
    def readFrom(cls, secretDir: str) -> OriginTlsMaterial | None:
        """The material in `secretDir`, or None when either key is absent or empty.

        Under Kubernetes' layout the two files are read from the one
        directory `..data` names, so they come from one Secret version; if the
        link moved while they were read, they are read again.
        """
        for _ in range(_READ_ATTEMPTS):
            snapshot = _snapshotDir(secretDir)
            contents = [_readOrNone(os.path.join(snapshot, key)) for key in ORIGIN_SECRET_KEYS]
            if _snapshotDir(secretDir) == snapshot:
                break
        if any(not content for content in contents):
            return None
        chain, key = contents
        return cls(
            cert_chain_pem=chain,
            private_key_pem=key,
            source_dir=snapshot,
        )

    def leafSerialAndNotAfter(self) -> tuple[str, str]:
        """The leaf's serial (lower-case hex) and not-after (ISO 8601, UTC)."""
        match = _PEM_CERTIFICATE.search(self.cert_chain_pem)
        if match is None:
            raise OriginTlsMaterialError(f"{ORIGIN_CERT_CHAIN_KEY} holds no PEM certificate")
        try:
            der = base64.b64decode(match.group(1), validate=False)
            serial, notAfter = _parseSerialAndNotAfter(der)
        except (ValueError, IndexError) as exc:
            raise OriginTlsMaterialError(
                f"{ORIGIN_CERT_CHAIN_KEY}'s leaf is not a well-formed certificate: {exc}"
            ) from None
        return f"{serial:x}", notAfter.isoformat()

    def buildServerContext(self) -> ssl.SSLContext:
        """A fresh server context for this material; `OriginTlsMaterialError` if unusable.

        `OriginTlsMaterialChanged` when the files no longer hold the bytes read:
        the context would not be the material whose serial is logged.

        `PROTOCOL_TLS_SERVER` with `CERT_NONE`: the origin requests no client
        certificate and has no client trust store (§7); a client that sends
        one anyway is served the same. Authorization is the cluster API's
        own, per request.

        `load_cert_chain` also checks the key against the leaf (OpenSSL
        compares the key's public half with the certificate's public key) and
        refuses a mismatch.

        TLS 1.3 only, with session tickets off: every connection takes a
        full handshake against the current material.
        """
        context = _newServerContext()
        # `load_cert_chain` takes paths only: it reads the files again, and
        # they are compared with the bytes read after it has.
        chainPath = os.path.join(self.source_dir, ORIGIN_CERT_CHAIN_KEY)
        keyPath = os.path.join(self.source_dir, ORIGIN_PRIVATE_KEY_KEY)
        try:
            context.load_cert_chain(chainPath, keyPath)
        except ssl.SSLError as exc:
            if self._changedOnDisk(chainPath, keyPath):
                raise OriginTlsMaterialChanged() from None
            raise OriginTlsMaterialError(
                f"{ORIGIN_CERT_CHAIN_KEY} and {ORIGIN_PRIVATE_KEY_KEY} do not load as a "
                f"certificate chain and its key: {exc.reason or exc.__class__.__name__}"
            ) from None
        except OSError:
            raise OriginTlsMaterialChanged() from None
        if self._changedOnDisk(chainPath, keyPath):
            raise OriginTlsMaterialChanged()
        # Parsed here so a leaf the log line cannot describe is refused with
        # the rest, before the context is used.
        self.leafSerialAndNotAfter()
        return context


    def _changedOnDisk(self, chainPath: str, keyPath: str) -> bool:
        return (
            _readOrNone(chainPath) != self.cert_chain_pem
            or _readOrNone(keyPath) != self.private_key_pem
        )


def _newServerContext() -> ssl.SSLContext:
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.minimum_version = ssl.TLSVersion.TLSv1_3
    # No client certificate is requested, and none is verified (§7).
    context.verify_mode = ssl.CERT_NONE
    context.check_hostname = False
    # TLS 1.3 resumes only by ticket; no tickets, so every connection takes a full handshake.
    context.options |= ssl.OP_NO_TICKET
    context.num_tickets = 0
    return context


def _snapshotDir(secretDir: str) -> str:
    dataLink = os.path.join(secretDir, _DATA_LINK)
    if os.path.isdir(dataLink):
        return os.path.realpath(dataLink)
    return secretDir


def _readOrNone(path: str) -> bytes | None:
    try:
        with open(path, "rb") as stream:
            return stream.read()
    except (FileNotFoundError, NotADirectoryError, IsADirectoryError):
        return None


def _secretSignature(secretDir: str) -> tuple:
    """What changes whenever the mounted Secret does.

    Under Kubernetes' layout, the `..data` link's target and mtime (the
    writer replaces the link on every update); otherwise each file's inode,
    size and mtime.
    """
    dataLink = os.path.join(secretDir, _DATA_LINK)
    try:
        linkStat = os.lstat(dataLink)
        return (_DATA_LINK, os.readlink(dataLink), linkStat.st_mtime_ns)
    except OSError:
        pass
    signature: list[tuple[int, int, int] | None] = []
    for key in ORIGIN_SECRET_KEYS:
        try:
            fileStat = os.stat(os.path.join(secretDir, key))
            signature.append((fileStat.st_ino, fileStat.st_size, fileStat.st_mtime_ns))
        except OSError:
            signature.append(None)
    return tuple(signature)


def _readTlv(data: bytes, offset: int) -> tuple[int, int, int]:
    """(tag, content start, content end) of the DER TLV at `offset`."""
    tag = data[offset]
    length = data[offset + 1]
    offset += 2
    if length & 0x80:
        count = length & 0x7F
        if count == 0 or count > 4:
            raise ValueError("unsupported DER length")
        length = int.from_bytes(data[offset : offset + count], "big")
        offset += count
    end = offset + length
    if end > len(data):
        raise ValueError("truncated DER")
    return tag, offset, end


def _parseSerialAndNotAfter(der: bytes) -> tuple[int, datetime.datetime]:
    """RFC 5280 §4.1: the serial and validity.notAfter of a DER certificate."""
    tag, start, _ = _readTlv(der, 0)
    if tag != 0x30:
        raise ValueError("certificate is not a SEQUENCE")
    tag, tbs, tbsEnd = _readTlv(der, start)
    if tag != 0x30:
        raise ValueError("tbsCertificate is not a SEQUENCE")
    tag, start, end = _readTlv(der, tbs)
    if tag == 0xA0:  # [0] EXPLICIT version
        tag, start, end = _readTlv(der, end)
    if tag != 0x02:
        raise ValueError("no serialNumber INTEGER")
    serial = int.from_bytes(der[start:end], "big", signed=True)
    for field in ("signature", "issuer"):
        tag, start, end = _readTlv(der, end)
        if tag != 0x30:
            raise ValueError(f"{field} is not a SEQUENCE")
    tag, validity, _ = _readTlv(der, end)
    if tag != 0x30:
        raise ValueError("validity is not a SEQUENCE")
    _, _, notBeforeEnd = _readTlv(der, validity)
    tag, start, end = _readTlv(der, notBeforeEnd)
    if end > tbsEnd:
        raise ValueError("validity runs past tbsCertificate")
    text = der[start:end].decode("ascii")
    if tag == 0x17:  # UTCTime, YYMMDDHHMMSSZ (RFC 5280 §4.1.2.5.1)
        year = int(text[:2])
        text = f"{1900 + year if year >= 50 else 2000 + year}{text[2:]}"
    elif tag != 0x18:  # GeneralizedTime, YYYYMMDDHHMMSSZ
        raise ValueError("notAfter is not a UTCTime or GeneralizedTime")
    notAfter = datetime.datetime.strptime(text, "%Y%m%d%H%M%SZ").replace(
        tzinfo=datetime.timezone.utc
    )
    return serial, notAfter


class ReloadingServerSslContext:
    """The one context a listener is bound with, pointing each handshake at the latest material.

    `outer` carries no certificate of its own. Its SNI callback runs for every
    ClientHello, with or without a server name, before the server picks its
    certificate, and sets the connection's context to the current inner one:
    `ssl.SSLObject.context` is settable for exactly this, and the connection
    then uses that context's certificate and key. A swap therefore changes what new handshakes see and leaves
    every established connection as it is.
    """

    def __init__(self, initial: ssl.SSLContext) -> None:
        self._current = initial
        self.outer = _newServerContext()
        self.outer.sni_callback = self._selectCurrent

    def current(self) -> ssl.SSLContext:
        return self._current

    def swap(self, context: ssl.SSLContext) -> None:
        self._current = context

    def _selectCurrent(
        self, sslObject: ssl.SSLObject, _serverName: str | None, _outer: ssl.SSLContext
    ) -> None:
        sslObject.context = self._current


class OriginListenerControl(Protocol):
    """Binds and closes the origin listener; the watcher decides when."""

    async def async_open(self, sslContext: ssl.SSLContext) -> None: ...

    async def async_close(self) -> None:
        """Stop accepting, then wait for the requests in flight to finish."""
        ...


class OriginTlsWatcher:
    """Polls the origin Secret and keeps the origin listener in step with it.

    - Valid material while not serving: build a `ReloadingServerSslContext`
      and open the listener with it.
    - Valid, changed material while serving: swap the context in place; new
      handshakes use it, open connections keep theirs.
    - Empty Secret while serving: close the listener (it stops accepting and
      waits for its requests in flight), and open it again on the next valid
      material.
    - Invalid material: one ERROR line; the last good material, if any, keeps
      serving. It is not retried until the Secret changes again.

    Each load logs the leaf's serial and not-after at INFO; nothing logs the
    key.
    """

    def __init__(
        self,
        *,
        secretDir: str,
        reloadSeconds: float,
        listener: OriginListenerControl,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    ) -> None:
        self._secretDir = secretDir
        self._reloadSeconds = reloadSeconds
        self._listener = listener
        self._sleep = sleep
        self._lock = asyncio.Lock()
        self._signature: tuple | None = None
        self._context: ReloadingServerSslContext | None = None
        self._task: asyncio.Task | None = None
        self._stopping = False

    def status(self) -> str:
        return ORIGIN_SERVING if self._context is not None else ORIGIN_NO_CERTIFICATE

    async def async_start(self) -> None:
        """Check the Secret once, opening the listener if it is valid, then poll."""
        await self.async_checkOnce()
        self._task = asyncio.create_task(self._async_poll(), name="cluster-api-origin-watcher")

    async def async_stop(self) -> None:
        """Stop polling and close the listener if it is open."""
        self._stopping = True
        async with self._lock:
            if self._task is not None:
                self._task.cancel()
                try:
                    await self._task
                except asyncio.CancelledError:
                    pass
                self._task = None
            if self._context is not None:
                self._context = None
                await self._listener.async_close()

    async def async_checkOnce(self) -> None:
        async with self._lock:
            if self._stopping:
                return
            signature = _secretSignature(self._secretDir)
            if signature == self._signature:
                return
            # Stored only once the reading is applied: a read that raises
            # leaves the old signature, so the next poll reads again.
            readAgain = await self._async_apply(OriginTlsMaterial.readFrom(self._secretDir))
            self._signature = None if readAgain else signature

    async def _async_apply(self, material: OriginTlsMaterial | None) -> bool:
        """Apply one reading; True when the next poll must read again whatever the signature."""
        if material is None:
            if self._context is not None:
                _LOG.info("origin secret is empty; closing the origin listener")
                self._context = None
                await self._listener.async_close()
            else:
                _LOG.info("origin secret is empty; the origin listener stays closed")
            return False
        try:
            context = material.buildServerContext()
            serial, notAfter = material.leafSerialAndNotAfter()
        except OriginTlsMaterialChanged:
            _LOG.info("origin secret changed while it was loaded; reading it again")
            return True
        except OriginTlsMaterialError as exc:
            if self._context is not None:
                _LOG.error(f"origin secret is invalid; keeping the last good material: {exc}")
            else:
                _LOG.error(f"origin secret is invalid; the origin listener stays closed: {exc}")
            return False
        attrs = {"origin_cert_serial": serial, "origin_cert_not_after": notAfter}
        if self._context is not None:
            self._context.swap(context)
            _LOG.info(
                f"origin certificate reloaded: serial {serial}, not after {notAfter}",
                attrs=attrs,
            )
            return False
        reloading = ReloadingServerSslContext(context)
        try:
            await self._listener.async_open(reloading.outer)
        except Exception:
            _LOG.exception("the origin listener could not be opened")
            return True
        self._context = reloading
        _LOG.info(
            f"origin certificate loaded; origin listener open: serial {serial}, "
            f"not after {notAfter}",
            attrs=attrs,
        )
        return False

    async def _async_poll(self) -> None:
        while True:
            await self._sleep(self._reloadSeconds)
            try:
                await self.async_checkOnce()
            except Exception:
                _LOG.exception("checking the origin secret failed")
