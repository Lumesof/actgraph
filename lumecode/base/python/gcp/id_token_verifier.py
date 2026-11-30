from __future__ import annotations

import asyncio
from collections.abc import Callable, Mapping
from typing import Protocol


# Google's own issuers for identity tokens. Checked explicitly rather than trusted
# from the token, because the issuer is what decides whose signing keys apply.
_GOOGLE_ISSUERS = ("https://accounts.google.com", "accounts.google.com")


class IdTokenVerifier(Protocol):
    async def async_verify(self, token: str, audience: str) -> Mapping: ...


def _verifyWithGoogle(token: str, audience: str) -> Mapping:
    # Imported here so the module imports without google-auth installed.
    import google.auth.transport.requests
    import google.oauth2.id_token

    request = google.auth.transport.requests.Request()
    return google.oauth2.id_token.verify_oauth2_token(token, request, audience)


class GoogleIdTokenVerifier:
    """Verifies a Google-issued OIDC identity token: signature, issuer, expiry, audience.

    `verify_oauth2_token` fetches Google's signing certificates on every call
    (google-auth does not cache them) and raises on a bad signature, a wrong
    audience, an expired token, or a failed fetch (`TransportError`, not a
    `ValueError`); callers catch `Exception`. It is blocking, so it runs off the
    event loop.

    `verify` is the blocking `(token, audience) -> claims` call that checks
    signature, expiry, and audience; it defaults to Google's library and is
    injectable so tests need not patch it. The issuer check always applies.
    """

    def __init__(self, *, verify: Callable[[str, str], Mapping] | None = None) -> None:
        self._verify = verify or _verifyWithGoogle

    async def async_verify(self, token: str, audience: str) -> Mapping:
        claims = await asyncio.to_thread(self._verify, token, audience)
        if claims.get("iss") not in _GOOGLE_ISSUERS:
            raise ValueError(f"unexpected issuer {claims.get('iss')!r}")
        return claims
