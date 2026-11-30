from __future__ import annotations

import base64
import datetime
import json
import re
from dataclasses import dataclass
from typing import Protocol
from urllib.parse import urlsplit

from google.auth.credentials import Credentials


_SERVICE_ACCOUNT_PATTERN = re.compile(
    r"^[a-z][a-z0-9-]{4,28}[a-z0-9]@[a-z][a-z0-9-]{4,61}[a-z0-9]"
    r"\.iam\.gserviceaccount\.com$"
)


class IdentityTokenMintError(RuntimeError):
    pass


class IdentityTokenTransport(Protocol):
    async def async_generateIdToken(
        self,
        *,
        sourceCredentials: Credentials,
        targetServiceAccount: str,
        audience: str,
        delegates: tuple[str, ...],
        includeEmail: bool,
    ) -> str: ...


@dataclass(frozen=True, slots=True, repr=False)
class MintedIdentityToken:
    _value: str
    expiresAt: datetime.datetime | None
    usableUntil: datetime.datetime

    def reveal(self) -> str:
        return self._value

    def __repr__(self) -> str:
        return (
            "MintedIdentityToken("
            f"expiresAt={self.expiresAt!r}, usableUntil={self.usableUntil!r}, "
            "value=<redacted>)"
        )


async def async_mintIdentityToken(
    *,
    sourceCredentials: Credentials,
    targetServiceAccount: str,
    audience: str,
    transport: IdentityTokenTransport,
    maximumLifetimeSeconds: int = 600,
    now: datetime.datetime | None = None,
) -> MintedIdentityToken:
    if not _SERVICE_ACCOUNT_PATTERN.fullmatch(targetServiceAccount):
        raise ValueError("targetServiceAccount must be a service-account email")
    parsedAudience = urlsplit(audience)
    if (
        parsedAudience.scheme != "https"
        or not parsedAudience.hostname
        or parsedAudience.username is not None
        or parsedAudience.password is not None
        or parsedAudience.fragment
    ):
        raise ValueError("audience must be an absolute credential-free HTTPS URL")
    if maximumLifetimeSeconds < 1 or maximumLifetimeSeconds > 3600:
        raise ValueError("maximumLifetimeSeconds must be between 1 and 3600")

    current = now or datetime.datetime.now(datetime.timezone.utc)
    if current.tzinfo is None or current.utcoffset() is None:
        raise ValueError("now must include a UTC offset")
    current = current.astimezone(datetime.timezone.utc)
    try:
        token = await transport.async_generateIdToken(
            sourceCredentials=sourceCredentials,
            targetServiceAccount=targetServiceAccount,
            audience=audience,
            delegates=(),
            includeEmail=False,
        )
    except Exception:
        raise IdentityTokenMintError("IAM identity-token minting failed") from None
    if not token:
        raise IdentityTokenMintError("IAM identity-token minting returned no token")

    decodedExpiry = _decodeUntrustedExpiry(token)
    requestedLimit = current + datetime.timedelta(seconds=maximumLifetimeSeconds)
    usableUntil = min(decodedExpiry, requestedLimit) if decodedExpiry else requestedLimit
    return MintedIdentityToken(
        _value=token,
        expiresAt=decodedExpiry,
        usableUntil=usableUntil,
    )


def _decodeUntrustedExpiry(token: str) -> datetime.datetime | None:
    parts = token.split(".")
    if len(parts) != 3:
        return None
    try:
        padding = "=" * (-len(parts[1]) % 4)
        payload = json.loads(
            base64.urlsafe_b64decode(f"{parts[1]}{padding}").decode("utf-8")
        )
    except (ValueError, UnicodeDecodeError, json.JSONDecodeError):
        return None
    expiry = payload.get("exp") if isinstance(payload, dict) else None
    if not isinstance(expiry, (int, float)) or isinstance(expiry, bool):
        return None
    try:
        return datetime.datetime.fromtimestamp(
            float(expiry),
            tz=datetime.timezone.utc,
        )
    except (OverflowError, OSError, ValueError):
        return None
