from __future__ import annotations

import datetime
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Protocol


class AccessTokenInfoError(RuntimeError):
    pass


class AccessTokenInfoTransport(Protocol):
    async def async_probe(self, accessToken: str) -> Mapping[str, object]: ...


@dataclass(frozen=True, slots=True)
class AccessTokenInfo:
    principal: str | None
    expiry: datetime.datetime | None
    scopes: tuple[str, ...]


async def async_probeAccessToken(
    accessToken: str,
    *,
    transport: AccessTokenInfoTransport,
) -> AccessTokenInfo:
    if not accessToken:
        raise ValueError("access token must not be empty")
    try:
        response = await transport.async_probe(accessToken)
    except Exception:
        raise AccessTokenInfoError("access token probe failed") from None

    principal = _optionalString(response.get("email"))
    if principal is None:
        principal = _optionalString(response.get("principal"))
    expiry = _parseExpiry(response)
    scopes = _parseScopes(response.get("scope"))
    return AccessTokenInfo(
        principal=principal,
        expiry=expiry,
        scopes=scopes,
    )


def _parseExpiry(response: Mapping[str, object]) -> datetime.datetime | None:
    expiresAt = response.get("expires_at")
    if isinstance(expiresAt, (int, float)) and not isinstance(expiresAt, bool):
        return datetime.datetime.fromtimestamp(
            float(expiresAt),
            tz=datetime.timezone.utc,
        )
    return None


def _parseScopes(value: object) -> tuple[str, ...]:
    if isinstance(value, str):
        return tuple(sorted(set(value.split())))
    if isinstance(value, list) and all(isinstance(item, str) for item in value):
        return tuple(sorted(set(value)))
    return ()


def _optionalString(value: object) -> str | None:
    return value if isinstance(value, str) and value else None
