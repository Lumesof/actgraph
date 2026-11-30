"""The strict parser for `Authorization: Basic base64("_token:" + token)`.

Every Lumesof-owned FastAPI route that takes a Lumesof-issued token as the
caller credential reads it through `extractBasicToken`
(`lumecode/iam/HTTP_TOKEN_TRANSPORT_DESIGN.md` §2). The username `_token` is a
protocol marker, never an identity: the caller is known only once the returned
token is verified, which this module does not do.

The module is pure. It imports no HTTP framework and performs no I/O apart
from the one compatibility log line `acceptAnyUsername` emits. Nothing it
raises, logs, or returns besides the token itself carries any part of the
header.
"""

from __future__ import annotations

from enum import Enum
from typing import Sequence
import base64
import binascii
import logging
import math
import re

from lumecode.iam.common.token_contract import MAX_TOKEN_BYTES

__all__ = [
    "BASIC_TOKEN_USERNAME",
    "MAX_ENCODED_CREDENTIAL_CHARS",
    "TokenAuthorizationError",
    "TokenAuthorizationFailure",
    "extractBasicToken",
]

_LOGGER = logging.getLogger(__name__)

BASIC_TOKEN_USERNAME = "_token"

# The base64 length of `_token:` followed by a token at `MAX_TOKEN_BYTES`.
# A credential longer than this cannot hold an acceptable token, so it is
# refused before any decoding work is spent on it. The bound is exact for the
# username `_token`; under `acceptAnyUsername` a longer username leaves less
# room for the token.
MAX_ENCODED_CREDENTIAL_CHARS = 4 * math.ceil(
    (len(f"{BASIC_TOKEN_USERNAME}:") + MAX_TOKEN_BYTES) / 3
)

# `<scheme> <credential>`: one ASCII space, nothing before, nothing after, and
# no whitespace of any kind inside either part.
_HEADER_PATTERN = re.compile(r"(\S+) (\S+)")

# Visible ASCII. Every token verifier already requires an ASCII token, so this
# refuses no valid token; it keeps control characters, whitespace, and
# non-ASCII out of whatever the caller does with the result.
_TOKEN_PATTERN = re.compile(r"[\x21-\x7e]+")


class TokenAuthorizationFailure(str, Enum):
    """Why an `Authorization` header did not yield a token."""

    MISSING_HEADER = "missing_header"
    DUPLICATE_HEADER = "duplicate_header"
    WRONG_SCHEME = "wrong_scheme"
    CREDENTIAL_TOO_LONG = "credential_too_long"
    MALFORMED_BASE64 = "malformed_base64"
    NOT_UTF8 = "not_utf8"
    MISSING_COLON = "missing_colon"
    WRONG_USERNAME = "wrong_username"
    EMPTY_TOKEN = "empty_token"
    INVALID_TOKEN_CHARACTER = "invalid_token_character"
    TOKEN_TOO_LARGE = "token_too_large"


class TokenAuthorizationError(Exception):
    """The request carries no usable `_token` Basic credential.

    It names only the reason. No header byte, username, or token fragment is
    ever stored on it, so neither `str()` nor `repr()` can leak one into a log
    or an error body.
    """

    def __init__(self, reason: TokenAuthorizationFailure) -> None:
        super().__init__(reason.value)
        self.reason = reason

    def __str__(self) -> str:
        return f"Authorization refused: {self.reason.value}"

    def __repr__(self) -> str:
        return f"TokenAuthorizationError({self.reason.value})"

    def __reduce__(self) -> tuple[type, tuple[TokenAuthorizationFailure]]:
        # `Exception.__reduce__` rebuilds from `args`, which hold the reason's
        # value rather than the member `__init__` takes.
        return (type(self), (self.reason,))


def extractBasicToken(
    authorizationHeaders: Sequence[str],
    *,
    acceptAnyUsername: bool = False,
) -> str:
    """Return the token from the request's `Authorization` header values.

    `authorizationHeaders` is every `Authorization` value the request carried,
    in the order sent. Exactly one is accepted. Raises
    `TokenAuthorizationError` for any refusal (design §2), and `TypeError` when
    passed a bare `str`, `bytes`, or `bytearray`, or when the header value is
    not a `str`.

    `acceptAnyUsername` admits a Basic username other than `_token` for the
    compatibility window of design §9 only, and logs that it did once the
    token is otherwise accepted.
    """
    if isinstance(authorizationHeaders, (str, bytes, bytearray)):
        # A `str` satisfies `Sequence[str]` as a sequence of its characters, so
        # a single header value passed directly would be read as one header per
        # character and refused as a duplicate; `bytes` and `bytearray` are the
        # same mistake one decode earlier. That is a call-site bug, not a
        # verdict on a request, so it is not dressed as a refusal.
        raise TypeError(
            "authorizationHeaders must be a sequence of header values, not a"
            " single string or bytes"
        )
    if len(authorizationHeaders) == 0:
        raise TokenAuthorizationError(TokenAuthorizationFailure.MISSING_HEADER)
    if len(authorizationHeaders) > 1:
        raise TokenAuthorizationError(TokenAuthorizationFailure.DUPLICATE_HEADER)

    header = authorizationHeaders[0]
    if not isinstance(header, str):
        # The type only: the value may be the credential itself.
        raise TypeError(
            f"an Authorization header value must be a str, not {type(header).__name__}"
        )
    match = _HEADER_PATTERN.fullmatch(header)
    if match is None or match.group(1).lower() != "basic":
        raise TokenAuthorizationError(TokenAuthorizationFailure.WRONG_SCHEME)
    credential = match.group(2)

    if len(credential) > MAX_ENCODED_CREDENTIAL_CHARS:
        raise TokenAuthorizationError(TokenAuthorizationFailure.CREDENTIAL_TOO_LONG)
    decoded = _decodeCredential(credential)

    username, separator, token = decoded.partition(":")
    if not separator:
        raise TokenAuthorizationError(TokenAuthorizationFailure.MISSING_COLON)
    otherUsername = username != BASIC_TOKEN_USERNAME
    if otherUsername and not acceptAnyUsername:
        raise TokenAuthorizationError(TokenAuthorizationFailure.WRONG_USERNAME)
    if not token:
        raise TokenAuthorizationError(TokenAuthorizationFailure.EMPTY_TOKEN)
    if _TOKEN_PATTERN.fullmatch(token) is None:
        raise TokenAuthorizationError(TokenAuthorizationFailure.INVALID_TOKEN_CHARACTER)
    if len(token.encode("utf-8")) > MAX_TOKEN_BYTES:
        raise TokenAuthorizationError(TokenAuthorizationFailure.TOKEN_TOO_LARGE)
    if otherUsername:
        # Logged only for a credential that is accepted, and the fact only: the
        # username may itself be a secret mistyped into the wrong field, so it
        # is never logged.
        _LOGGER.info("Basic credential used a username other than _token")
    return token


def _decodeCredential(credential: str) -> str:
    """Strict standard-alphabet base64, then strict UTF-8.

    No refusal is raised inside an `except` block: the decoder's exception
    holds the credential's bytes, and an exception raised while handling it
    would carry it on `__context__` into any traceback that is logged.
    """
    if len(credential) % 4 != 0:
        raise TokenAuthorizationError(TokenAuthorizationFailure.MALFORMED_BASE64)
    raw: bytes | None = None
    try:
        raw = base64.b64decode(credential, validate=True)
    except (binascii.Error, ValueError):
        pass
    if raw is None:
        raise TokenAuthorizationError(TokenAuthorizationFailure.MALFORMED_BASE64)
    # `validate=True` still accepts a whole quantum of `====` after complete
    # data and nonzero bits in a final padded quantum (RFC 4648 §3.5). Every
    # encoder emits the canonical form, so anything that does not round-trip
    # is refused.
    if base64.b64encode(raw).decode("ascii") != credential:
        raise TokenAuthorizationError(TokenAuthorizationFailure.MALFORMED_BASE64)
    decoded: str | None = None
    try:
        decoded = raw.decode("utf-8", errors="strict")
    except UnicodeDecodeError:
        pass
    if decoded is None:
        raise TokenAuthorizationError(TokenAuthorizationFailure.NOT_UTF8)
    return decoded
