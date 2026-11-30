"""Strict JOSE segment decoding shared by the Lumesof token libraries.

These helpers were once private to the user token verifier. They are shared
because every token library must decode JOSE segments with byte-for-byte the
same strictness: duplicate JSON members are rejected, the JSON constants `NaN`,
`Infinity`, and `-Infinity` are rejected, and base64url is accepted only in its
canonical unpadded form. A library that was one notch laxer here would accept
tokens the others reject, which is exactly the kind of divergence an attacker
looks for.

This module knows nothing about tokens. It takes a `failureReason` it never
interprets and the exception class to raise, and every caller passes its own:
`InvalidUserTokenError`, `InvalidServiceTokenError`,
`InvalidCapabilityTokenError`, or the shared `InvalidTokenError` base inside
`token_contract.py`. The default, `JoseCodecError`, belongs to this module, so
nothing here imports the token vocabulary and `token_contract.py` is free to
import this module at the top of the file.
"""

from __future__ import annotations

from collections.abc import Callable
import base64
import binascii
import json
import re
from typing import Any, TypeVar

__all__ = [
    "DuplicateJsonMemberError",
    "JoseCodecError",
    "decodeBase64url",
    "decodeJsonObject",
    "encodeBase64url",
    "rejectDuplicateMembers",
    "rejectJsonConstant",
]

_BASE64URL_RE = re.compile(r"^[A-Za-z0-9_-]+$")

# The reason a caller wants reported back. This module never reads it -- it
# only hands it to `error_type` -- so it is generic rather than tied to the
# token libraries' `VerificationFailureReason`.
ReasonT = TypeVar("ReasonT")


class JoseCodecError(Exception):
    """Raised when a caller passes no error type of its own.

    Every token library passes one, so this is the fallback for a caller that
    just wants strict JOSE decoding. It exists here rather than in
    `token_contract.py` so this module has no dependency on the token
    vocabulary at all.
    """


class DuplicateJsonMemberError(ValueError):
    """A JOSE JSON object repeated a member name, or used a JSON constant."""


def decodeJsonObject(
    segment: str,
    failureReason: ReasonT,
    error_type: Callable[[ReasonT], Exception] = JoseCodecError,
) -> dict[str, Any]:
    encodedJson = decodeBase64url(segment, failureReason, error_type)
    try:
        parsedValue = json.loads(
            encodedJson.decode("utf-8"),
            object_pairs_hook=rejectDuplicateMembers,
            parse_constant=rejectJsonConstant,
        )
    # Bare `ValueError` covers the int-conversion size limit
    # (`sys.set_int_max_str_digits`) and `RecursionError` covers pathological
    # nesting; both must become the caller's `error_type`, never escape raw.
    except (UnicodeDecodeError, ValueError, RecursionError):
        raise error_type(failureReason) from None
    if not isinstance(parsedValue, dict):
        raise error_type(failureReason)
    return parsedValue


def rejectDuplicateMembers(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for name, value in pairs:
        if name in result:
            raise DuplicateJsonMemberError
        result[name] = value
    return result


def rejectJsonConstant(_rawValue: str) -> None:
    raise DuplicateJsonMemberError


def decodeBase64url(
    segment: str,
    failureReason: ReasonT,
    error_type: Callable[[ReasonT], Exception] = JoseCodecError,
) -> bytes:
    if not isinstance(segment, str) or _BASE64URL_RE.fullmatch(segment) is None:
        raise error_type(failureReason)
    padding = "=" * (-len(segment) % 4)
    try:
        decoded = base64.b64decode(
            f"{segment}{padding}",
            altchars=b"-_",
            validate=True,
        )
    except (ValueError, binascii.Error):
        raise error_type(failureReason) from None
    if encodeBase64url(decoded) != segment:
        raise error_type(failureReason)
    return decoded


def encodeBase64url(value: bytes) -> str:
    return base64.urlsafe_b64encode(value).rstrip(b"=").decode("ascii")
