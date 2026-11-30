"""A workload's caller tokens, minted locally with a workload identity key.

`LUMECTL_DESIGN.md`, `### Auth`, "Workload accounts"; unified design §7.1.
`lumectl auth login --cred-file <path>` with a file whose `type` is
`lumesof_workload_identity_key` -- the file `lumectl iam workload-identities
keys create` writes (mode `0600`):

    {
      "type": "lumesof_workload_identity_key",
      "workload_identity": "<name>",
      "email": "<name>@<organization>-workloads.<domain>",
      "organization_id": "<organization UUID>",
      "key_id": "<SIM's key id>",
      "private_key": "-----BEGIN PRIVATE KEY-----\\n...",   # PKCS #8 PEM, Ed25519
      "certificate_chain": ["<base64 DER>"],                 # the delegation certificate first
      "expires_at": "<RFC 3339>",
      "issuer": "<SIM's registration response issuer>",
      "audience": "<SIM's registration response audience>"
    }

Each token is a standard service access token (`service_identity_tokens.
minter`) with the certificate's `binding = key`, `iss` and `aud` the file's
`issuer` and `audience` -- what SIM's registration answered, never derived from
the dev domain -- and a lifetime of one hour, or less when the certificate
ends sooner. A token is minted again once it has
`WORKLOAD_REFRESH_MARGIN_SECONDS` or fewer left.

`cryptography` is a PyPI package: lumectl imports this module only for a key
(`caller_tokens.py`, `workload_login.py`), so every other command runs without
it.

A file lumectl cannot use exits `10`, naming what is wrong; so does signing in
with a key whose certificate has expired. Once signed in, the key file is read
again from its path on every invocation: a file that has gone is `11`, a key
that has expired since `15`, naming `iam workload-identities keys create`. The
private key never leaves this process; nothing here prints it or a token.
"""

from __future__ import annotations

import base64
import binascii
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import timedelta
import json
import shlex
import time
from typing import Any

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from cryptography.hazmat.primitives.serialization import load_pem_private_key

from lumecode.iam.service_identity_tokens.contract import InvalidServiceTokenError, TokenBinding
from lumecode.iam.service_identity_tokens.delegation import (
    MAX_CLOCK_SKEW_SECONDS,
    DelegationCertificate,
    parseDelegationCertificate,
)
from lumecode.iam.service_identity_tokens.minter import mintServiceAccessToken
from lumecode.actgraph.lumectl.auth.caller_token_source import (
    WORKLOAD_KEY_TYPE,
    WORKLOAD_REFRESH_MARGIN_SECONDS,
    parseCallerToken,
)
from lumecode.actgraph.lumectl.auth.user_token_source import UserToken
from lumecode.actgraph.lumectl.core.errors import ErrorType, LumeCliError, makeError
from lumecode.actgraph.lumectl.core.printable import printable

__all__ = [
    "KEY_TOKEN_LIFETIME_SECONDS",
    "WORKLOAD_KEY_TYPE",
    "WorkloadKeyFile",
    "WorkloadKeyTokenSource",
    "parseWorkloadKeyFile",
    "readWorkloadKeyFile",
]

KEY_TOKEN_LIFETIME_SECONDS = 3600
_KEYS_CREATE = "lumectl iam workload-identities keys create"
_MAX_KEY_FILE_BYTES = 256 * 1024


@dataclass(frozen=True)
class WorkloadKeyFile:
    """A checked workload identity key file. Its `repr` carries no key."""

    path: str
    keyId: str
    issuer: str
    audience: str
    certificate: DelegationCertificate = field(repr=False)
    privateKey: Ed25519PrivateKey = field(repr=False)

    @property
    def subject(self) -> str:
        return str(self.certificate.principal)

    def isExpired(self, nowUnix: float) -> bool:
        return self.certificate.notAfterUnix <= nowUnix


def _invalid(path: str, what: str) -> LumeCliError:
    return makeError(
        ErrorType.validation,
        f"The workload identity key file {printable(path)} cannot be used: {what}.",
        details={"cred_file": printable(path)},
    )


def _requireString(document: dict[str, Any], name: str, path: str) -> str:
    value = document.get(name)
    if not isinstance(value, str) or not value.strip():
        raise _invalid(path, f"{name} must be a non-empty string")
    return value.strip()


def parseWorkloadKeyFile(document: object, *, path: str) -> WorkloadKeyFile:
    """`document` (the parsed JSON) as a `WorkloadKeyFile`.

    Checks the shape, that the private key is Ed25519 and is the key the first
    certificate certifies, and that the certificate certifies a workload
    identity with `binding = key`. Not the expiry: `isExpired`. Raises
    `LumeCliError` (validation, `10`).
    """
    if not isinstance(document, dict) or document.get("type") != WORKLOAD_KEY_TYPE:
        raise _invalid(path, f"its type is not {WORKLOAD_KEY_TYPE}")
    keyId = _requireString(document, "key_id", path)
    issuer = _requireString(document, "issuer", path)
    audience = _requireString(document, "audience", path)
    pem = _requireString(document, "private_key", path)
    chain = document.get("certificate_chain")
    if not isinstance(chain, list) or not chain or not isinstance(chain[0], str):
        raise _invalid(path, "certificate_chain must list the base64 DER certificate")
    privateKey: object = None
    try:
        privateKey = load_pem_private_key(pem.encode("utf-8"), password=None)
    except (ValueError, TypeError):
        privateKey = None
    if not isinstance(privateKey, Ed25519PrivateKey):
        raise _invalid(path, "private_key is not an unencrypted Ed25519 PEM private key")
    certificate: DelegationCertificate | None = None
    try:
        certificate = parseDelegationCertificate(base64.b64decode(chain[0], validate=True))
    except (binascii.Error, ValueError, InvalidServiceTokenError):
        certificate = None
    if certificate is None:
        raise _invalid(path, "its certificate is not a delegation certificate")
    if certificate.publicKey.public_bytes_raw() != privateKey.public_key().public_bytes_raw():
        raise _invalid(path, "private_key is not the key its certificate certifies")
    identity = certificate.certifiedIdentity
    if identity is None or identity.binding is not TokenBinding.KEY:
        raise _invalid(path, "its certificate does not certify a workload identity key")
    return WorkloadKeyFile(
        path=path,
        keyId=keyId,
        issuer=issuer,
        audience=audience,
        certificate=certificate,
        privateKey=privateKey,
    )


def readWorkloadKeyFile(path: str, *, missingErrorType: ErrorType = ErrorType.validation) -> WorkloadKeyFile:
    """The key file at `path`, read and checked.

    A file that cannot be read is `missingErrorType` (validation `10` at sign
    in, config `11` for a stored account); one that is not JSON, or not a key
    file, validation (`10`).
    """
    failure: LumeCliError | None = None
    try:
        with open(path, "rb") as handle:
            raw = handle.read(_MAX_KEY_FILE_BYTES + 1)
    except OSError as exc:
        failure = makeError(
            missingErrorType,
            f"Cannot read the workload identity key file {printable(path)}: "
            f"{exc.strerror or type(exc).__name__}.",
            details={"cred_file": printable(path)},
        )
    if failure is not None:
        raise failure
    document: object = None
    if len(raw) <= _MAX_KEY_FILE_BYTES:
        try:
            document = json.loads(raw)
        except (ValueError, RecursionError):
            document = None
    if document is None:
        raise _invalid(path, "it is not JSON")
    return parseWorkloadKeyFile(document, path=path)


class WorkloadKeyTokenSource:
    """Mints a workload's service access tokens with its key.

    The caller token source of a `workload_key` account
    (`caller_token_source.CallerTokenSource`). The latest token is cached for
    this object's life, in memory only.
    """

    kind = "workload_key"
    #: A `401` `authentication_required` earns one freshly minted token:
    #: services answer an expired service token so, not `user_token_expired`.
    refreshesOnAuthenticationRequired = True

    def __init__(
        self,
        *,
        keyFile: WorkloadKeyFile,
        devDomain: str,
        userAgent: str,
        clock: Callable[[], float] = time.time,
    ) -> None:
        self._keyFile = keyFile
        self._devDomain = devDomain
        self._userAgent = userAgent
        self._clock = clock
        self._token: UserToken | None = None

    @property
    def devDomain(self) -> str:
        return self._devDomain

    @property
    def userAgent(self) -> str:
        return self._userAgent

    def precheck(self) -> None:
        self._requireUnexpired()

    def getToken(self) -> UserToken:
        cached = self._token
        if cached is not None and cached.expiresAtUnix - self._clock() > WORKLOAD_REFRESH_MARGIN_SECONDS:
            return cached
        return self.refresh()

    def refresh(self) -> UserToken:
        self._token = None
        token = self._mint()
        self._token = token
        return token

    def signInInstruction(self) -> str:
        return (
            f"Create a new key with `{_KEYS_CREATE}` and run "
            f"`{shlex.join(['lumectl', 'auth', 'login', '--cred-file', '<the new key file>'])}`."
        )

    def describe(self) -> str:
        return f"the workload identity key {printable(self._keyFile.path)}"

    def _requireUnexpired(self) -> int:
        nowUnix = int(self._clock())
        if self._keyFile.isExpired(nowUnix):
            raise makeError(
                ErrorType.precondition,
                f"The workload identity key {printable(self._keyFile.path)} (key {self._keyFile.keyId}) "
                f"expired at {_isoUtc(self._keyFile.certificate.notAfterUnix)}. {self.signInInstruction()}",
                details={"cred_file": printable(self._keyFile.path), "key_id": self._keyFile.keyId},
            )
        return nowUnix

    def _mint(self) -> UserToken:
        nowUnix = self._requireUnexpired()
        keyFile = self._keyFile
        notBeforeUnix = keyFile.certificate.notBeforeUnix
        if notBeforeUnix > nowUnix + MAX_CLOCK_SKEW_SECONDS:
            raise makeError(
                ErrorType.precondition,
                f"The workload identity key {printable(keyFile.path)} (key {keyFile.keyId}) is not valid "
                f"until {_isoUtc(notBeforeUnix)}; this machine's clock reads {_isoUtc(nowUnix)}. "
                "Check the clock, or wait until then.",
                details={"cred_file": printable(keyFile.path), "key_id": keyFile.keyId},
            )
        # A certificate SIM issued a moment ahead of this machine's clock, within
        # the skew every verifier allows, is used from its own notBefore.
        mintAtUnix = max(nowUnix, notBeforeUnix)
        lifetime = min(KEY_TOKEN_LIFETIME_SECONDS, keyFile.certificate.notAfterUnix - mintAtUnix)
        failure: LumeCliError | None = None
        try:
            token = mintServiceAccessToken(
                private_key=keyFile.privateKey,
                certificate_der=keyFile.certificate.der,
                subject=keyFile.subject,
                audience=keyFile.audience,
                issuer=keyFile.issuer,
                lifetime=timedelta(seconds=lifetime),
                now_unix=mintAtUnix,
            )
        except ValueError as exc:
            # The minter's text names claims and times, never the key.
            failure = makeError(
                ErrorType.validation,
                f"The workload identity key {printable(keyFile.path)} (key {keyFile.keyId}) cannot mint "
                f"a token: {exc}.",
                details={"cred_file": printable(keyFile.path), "key_id": keyFile.keyId},
            )
        if failure is not None:
            raise failure
        parsed = parseCallerToken(token, expiresAtUnix=mintAtUnix + lifetime)
        # The minter writes `sub` and `organization_id` from the certificate,
        # which `parseWorkloadKeyFile` required to carry them.
        assert parsed is not None
        return parsed


def _isoUtc(unix: int) -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(unix))
