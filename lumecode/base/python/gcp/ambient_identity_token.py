"""Mints a Cloud Run identity token for the caller's own ambient identity.

Distinct from identity_token_minter.py, which impersonates a *different*
target service account via IAM. This module answers "prove I am the service
account this process is already running as" -- the standard pattern for one
Cloud Run service calling another that is exposure: internal, where the
caller's own runtime identity is the one granted roles/run.invoker on the
callee.
"""

from __future__ import annotations

import asyncio
import base64
import binascii
import json
import time
from collections.abc import Callable
from typing import Protocol

import google.auth.transport.requests
import google.oauth2.id_token


class IdTokenProvider(Protocol):
    async def async_getToken(self, audience: str) -> str: ...


class GoogleIdTokenProvider:
    """Mints identity tokens for a Cloud Run audience, cached until expiry."""

    def __init__(
        self,
        *,
        clock: Callable[[], float] = time.time,
        safetyMarginSeconds: float = 60.0,
    ) -> None:
        self._clock = clock
        self._safetyMarginSeconds = safetyMarginSeconds
        self._cachedTokens: dict[str, tuple[str, float]] = {}
        self._lock = asyncio.Lock()

    async def async_getToken(self, audience: str) -> str:
        async with self._lock:
            cachedToken = self._cachedTokens.get(audience)
            if cachedToken is not None and self._clock() < cachedToken[1] - self._safetyMarginSeconds:
                return cachedToken[0]
            request = google.auth.transport.requests.Request()
            token = await asyncio.to_thread(google.oauth2.id_token.fetch_id_token, request, audience)
            expiry = self._decodeExpiry(token)
            if expiry is not None:
                self._cachedTokens[audience] = (token, expiry)
            else:
                self._cachedTokens.pop(audience, None)
            return token

    @staticmethod
    def _decodeExpiry(token: str) -> float | None:
        try:
            payloadPart = token.split(".", 2)[1]
            padding = "=" * (-len(payloadPart) % 4)
            payload = json.loads(base64.urlsafe_b64decode(f"{payloadPart}{padding}"))
            expiry = payload.get("exp")
            return float(expiry) if expiry is not None else None
        except (IndexError, TypeError, ValueError, binascii.Error):
            return None
