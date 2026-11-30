"""Dispatch a token to the verifier for its `typ`, with no fallback.

A service that accepts more than one credential must not try each verifier in
turn: a token is exactly one kind, its kind is stated in the header, and
"try the next one" turns a rejected token into an attacker-chosen retry. So the
untrusted `typ` selects one verifier, and an unrecognised `typ` fails outright.
Reading `typ` before verification is safe because nothing is trusted on the
strength of it -- it only picks who does the trusting.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from typing import TypeVar

from lumecode.iam.common.token_contract import (
    InvalidTokenError,
    VerificationFailureReason,
    VerifiedToken,
    parseUntrustedTokenType,
)

__all__ = ["verifyAnyAcceptedToken"]

T = TypeVar("T", bound=VerifiedToken)


def verifyAnyAcceptedToken(
    token: str,
    *,
    verifiers: Mapping[str, Callable[[str], T]],
) -> T:
    """Verify `token` with the verifier registered for its `typ`.

    `verifiers` maps a token type to the verifier that accepts it. The return
    type is the union of the mapping's verifier return types, so a caller that
    registers one verifier gets that verifier's concrete result back and a
    caller that registers three gets the union -- rather than the bare `object`
    this returned before, which erased the result of every successful
    verification.

    Raises `InvalidTokenError(INVALID_HEADER)` when no verifier is registered
    for the token's type. Anything the selected verifier raises propagates
    unchanged, so callers still see the concrete per-library error.
    """
    tokenType = parseUntrustedTokenType(token)
    verifier = verifiers.get(tokenType)
    if verifier is None:
        raise InvalidTokenError(VerificationFailureReason.INVALID_HEADER)
    return verifier(token)
