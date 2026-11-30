"""The cluster's LORe `image-puller` token, held once and shared.

Security Controller design §8.3: "The image pull credential" ("The token",
"Rotation") and "Job artifact fetch" ("The LORe token"). Two readers need the
same token: the pull Secret writer (`pull_credential.py`), which writes it into
the LORe entry, and the job artifact fetch (`job_artifact_fetch.py`), which
sends it to LORe as a bearer. One provider holds it so the process mints one
token per rotation, not one per reader.

The rotation is the pull Secret's, unchanged by the move: a held token is
answered until it passes `renew_at_fraction` of its lifetime (the midpoint by
default), then a new one is minted. A failed mint keeps a held token until its
expiry and drops it at that expiry, whatever the mint does. Each transition
between failure states is logged once.

What this module never logs: the token. Log lines carry the cause's type and
the token's `jti`.
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from datetime import datetime

from lumecode.base.python.logging import lumesof_logging
from lumecode.actgraph.security_controller.custody.store import IdentityMissing
from lumecode.actgraph.security_controller.flow_server_identity import (
    ImagePullerNotCertified,
)
from lumecode.actgraph.security_controller.health_report import MintedAccessToken

__all__ = [
    "PULL_LORE_MINT_FAILED_EVENT",
    "LoreTokenProvider",
    "TokenSource",
]

PULL_LORE_MINT_FAILED_EVENT = "lumesof.security_controller.pull_lore_mint_failed"

#: The `image-puller` manager's `async_mintAccessToken`.
TokenSource = Callable[[], Awaitable[MintedAccessToken]]

#: The two exceptions that manager raises before `image-puller` is certified:
#: no key row yet, or a key with no delegation certificate. Only these are
#: "not yet certified"; any other mint failure is a failure.
_UNCERTIFIED_MINT_ERRORS: tuple[type[Exception], ...] = (
    IdentityMissing,
    ImagePullerNotCertified,
)

structuredLogger = lumesof_logging.getLogger(__name__)


class LoreTokenProvider:
    """The held `image-puller` token, renewed past its midpoint."""

    def __init__(
        self,
        *,
        token_source: TokenSource,
        clock: Callable[[], datetime],
        renew_at_fraction: float = 0.5,
    ) -> None:
        if not 0.0 < renew_at_fraction <= 1.0:
            raise ValueError("renew_at_fraction must be in (0, 1]")
        self._tokenSource = token_source
        self._clock = clock
        self._renewAtFraction = float(renew_at_fraction)
        # Dropped once it reaches its expiry, never answered after that.
        self._held: MintedAccessToken | None = None
        self._everHeldToken = False
        self._mintFailure: str | None = None
        # One mint at a time. The mint awaits between the renewal check and
        # the store, and two readers (the pull Secret pass and a fetch) share
        # this provider: without the lock both would mint past the midpoint,
        # and a failed mint could report `kept` for a token the other reader
        # had just minted.
        self._mintLock = asyncio.Lock()

    async def async_token(self) -> MintedAccessToken | None:
        """The token to use now, or `None` when none is held and none minted.

        Mints when nothing is held or the held token is past its renewal
        point. A failed mint answers the held token while it is unexpired.
        """
        nowUnix = int(self._clock().timestamp())
        held = self._held
        if held is not None and nowUnix >= held.expires_at_unix:
            # Dropped at its expiry, whatever the mint below does.
            self._held = None
            held = None
        if held is not None and not self._isPastMidpoint(held, nowUnix):
            return held
        async with self._mintLock:
            # Re-read under the lock: a reader that waited here may find the
            # token another reader just minted, and must not mint again.
            nowUnix = int(self._clock().timestamp())
            held = self._held
            if held is not None and nowUnix >= held.expires_at_unix:
                self._held = None
                held = None
            if held is not None and not self._isPastMidpoint(held, nowUnix):
                return held
            try:
                minted = await self._tokenSource()
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001 - each reader fails alone
                # The mint awaited: re-read the clock, so a hold that expired
                # while it ran is dropped, never answered.
                nowUnix = int(self._clock().timestamp())
                if held is not None and nowUnix >= held.expires_at_unix:
                    self._held = None
                    held = None
                self._reportMintFailure(exc, held=held, nowUnix=nowUnix)
                return held
            if self._mintFailure is not None:
                structuredLogger.info(
                    "minted the image-puller token for the LORe pull entry again",
                    event=PULL_LORE_MINT_FAILED_EVENT,
                    attrs={"state": "recovered", "token_jti": str(minted.token_id)},
                )
            self._mintFailure = None
            self._held = minted
            self._everHeldToken = True
            return minted

    def _isPastMidpoint(self, token: MintedAccessToken, nowUnix: int) -> bool:
        lifetime = token.expires_at_unix - token.issued_at_unix
        return nowUnix >= token.issued_at_unix + self._renewAtFraction * lifetime

    def _reportMintFailure(
        self, exc: Exception, *, held: MintedAccessToken | None, nowUnix: int
    ) -> None:
        """One line per transition between failure states.

        `uncertified` is only the two exceptions the manager raises before
        `image-puller` holds a certificate, and only while this process has
        never held a token; any other failure with no token ever held is
        `failed`, a WARNING, because a store outage or an unwrap failure after
        a restart must not read as a bootstrap step.
        """
        if held is not None:
            state = "kept"
        elif self._everHeldToken:
            state = "dropped"
        elif isinstance(exc, _UNCERTIFIED_MINT_ERRORS):
            state = "uncertified"
        else:
            state = "failed"
        if state == self._mintFailure:
            return
        self._mintFailure = state
        # The exception's type only: its message is not ours to vouch for.
        cause = type(exc).__name__
        attrs = {"state": state, "cause": cause}
        if state == "uncertified":
            structuredLogger.info(
                f"no LORe pull entry yet: the image-puller token cannot be "
                f"minted, image-puller is not yet certified ({cause})",
                event=PULL_LORE_MINT_FAILED_EVENT,
                attrs=attrs,
            )
        elif state == "failed":
            structuredLogger.warning(
                f"could not mint the image-puller token ({cause}) and none is "
                f"held; the LORe pull entry is left out until a mint succeeds",
                event=PULL_LORE_MINT_FAILED_EVENT,
                attrs=attrs,
            )
        elif state == "kept":
            assert held is not None
            structuredLogger.warning(
                f"could not mint a new image-puller token ({cause}); the held "
                f"token stays in the LORe pull entry until it expires in "
                f"{held.expires_at_unix - nowUnix}s",
                event=PULL_LORE_MINT_FAILED_EVENT,
                attrs={**attrs, "token_jti": str(held.token_id)},
            )
        else:
            structuredLogger.error(
                f"could not mint a new image-puller token ({cause}) and the held "
                f"one has expired; the LORe pull entry is dropped",
                event=PULL_LORE_MINT_FAILED_EVENT,
                attrs=attrs,
            )
