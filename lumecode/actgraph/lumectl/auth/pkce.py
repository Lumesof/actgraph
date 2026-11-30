"""PKCE (RFC 7636) for `lumectl auth login`.

The verifier never leaves this process except in the `POST /cli/exchange` body.
The browser, and anything that sees its address bar, only ever carries the S256
challenge, so a sign-in code captured on the way back is useless without it.
"""

from __future__ import annotations

import base64
from dataclasses import dataclass
import hashlib
import secrets

__all__ = ["PkcePair", "buildChallenge", "newPkcePair"]

# 32 random bytes encode to 43 base64url characters, the RFC 7636 minimum
# verifier length and exactly the challenge length the server accepts.
_VERIFIER_RANDOM_BYTES = 32


@dataclass(frozen=True)
class PkcePair:
    verifier: str
    challenge: str

    def __repr__(self) -> str:
        # The verifier is the secret half; keep it out of any traceback.
        return f"PkcePair(challenge={self.challenge!r})"


def buildChallenge(verifier: str) -> str:
    """`BASE64URL(SHA-256(ASCII(verifier)))` without padding (RFC 7636 S256)."""
    digest = hashlib.sha256(verifier.encode("ascii")).digest()
    return base64.urlsafe_b64encode(digest).rstrip(b"=").decode("ascii")


def newPkcePair() -> PkcePair:
    verifier = secrets.token_urlsafe(_VERIFIER_RANDOM_BYTES)
    return PkcePair(verifier=verifier, challenge=buildChallenge(verifier))
