"""FastAPI wiring for `ServiceTokenCallerAuthenticator`.

The service-token counterpart of `//lumecode/iam/user_tokens/fastapi_adapter.py`,
and separate from the authenticator for the same reason: the authenticator is
what every consumer of this package may import, and only a server should
acquire FastAPI. No route inspects an `Authorization` header itself; it
declares `Depends(requireServiceCaller(...))` and receives the verified
principal, or `Depends(requireAuthenticatedServiceCaller(...))` when it must
also forward the token it was called with.

The header is read here, not by the authenticator, which takes the bare token.
It is `_token` Basic, parsed by the shared `extractBasicToken` (HTTP token
transport design §2), or, until step 4 of that design's rollout, strict
`Bearer`. Exactly one `Authorization` header is accepted.

Refusal bodies are SIM design §12's, `{"code": "<CODE>", "message": "<detail>"}`:
`401 UNAUTHORIZED` when no service caller was established, `403 FORBIDDEN` when
a genuine token's scope does not admit it on the route (the bootstrap scope on
a route other than enroll), `503 UNAVAILABLE` when the server's
`anchors_source` raises `TrustAnchorsUnavailableError` or its certificate-validity
cache cannot reach SIM on a miss (`CertificateStatusUnavailableError`, a
subclass, answered with its own message so an operator is not sent looking at
anchors that are fresh): nothing was verified, so the caller should retry, not
discard its token. A revoked certificate is the `401`. The message is generic.
The verifier's reason is logged at `DEBUG` by the authenticator and never
returned, and no
`WWW-Authenticate` header is sent, so a caller cannot use the response to probe
which check its token failed.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
import re

from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import JSONResponse

from lumecode.iam.http_token_transport.basic_token import (
    TokenAuthorizationError,
    extractBasicToken,
)
from lumecode.iam.service_identity_tokens.caller_authenticator import (
    CertificateStatusUnavailableError,
    ServiceTokenAuthenticationError,
    ServiceTokenCallerAuthenticator,
    ServiceTokenScopeError,
    TrustAnchorsUnavailableError,
    requireScope,
)
from lumecode.iam.service_identity_tokens.contract import VerifiedServicePrincipal

__all__ = [
    "AuthenticatedServiceCaller",
    "ServiceCallerHttpError",
    "async_serviceCallerErrorHandler",
    "installServiceCallerErrorHandler",
    "requireAuthenticatedServiceCaller",
    "requireServiceCaller",
]

_UNAUTHORIZED_MESSAGE = "a valid service access token is required"
_ANCHORS_UNAVAILABLE_MESSAGE = "trust anchors are not available; retry"
_CERTIFICATE_STATUS_UNAVAILABLE_MESSAGE = "certificate status is not available; retry"

# Exactly `Bearer`, exactly one space, and a non-empty token with no whitespace
# or comma in it -- the same shape `user_tokens/verifier.py`'s
# `extractBearerToken` accepts. A lowercase scheme, two spaces, or a trailing
# space is refused rather than normalized: the sender chose the bytes. Legacy:
# HTTP token transport design §9 step 4 deletes it.
_BEARER_RE = re.compile(r"Bearer ([^\s,]+)")


@dataclass(frozen=True)
class AuthenticatedServiceCaller:
    """A verified service caller and the token it presented.

    For a route that forwards the caller's own token downstream, as the SIM
    frontend forwards it to the backend as `bearer_token`. The token is kept
    out of `repr` so that logging the caller cannot log its credential.
    """

    principal: VerifiedServicePrincipal
    token: str = field(repr=False)


class ServiceCallerHttpError(HTTPException):
    """A refusal that carries the SIM design §12 code beside its message.

    A subclass with its own handler rather than `HTTPException(detail={...})`,
    for the reason `user_tokens/fastapi_adapter.py` measured: FastAPI's handler
    serializes `{"detail": exc.detail}`, so a dict detail would arrive as
    `{"detail": {"code": ...}}`, one level below where §12 puts it.
    """

    def __init__(self, *, status_code: int, code: str, message: str) -> None:
        super().__init__(status_code=status_code, detail=message)
        self.code = code
        self.message = message


async def async_serviceCallerErrorHandler(
    _request: Request,
    error: ServiceCallerHttpError,
) -> JSONResponse:
    """Render the flat `{"code": ..., "message": ...}` body."""
    return JSONResponse(
        status_code=error.status_code,
        content={"code": error.code, "message": error.message},
    )


def installServiceCallerErrorHandler(app: FastAPI) -> None:
    """Register the handler. Required on every app using `requireServiceCaller`.

    Without it FastAPI's own `HTTPException` handler answers the refusal as
    `{"detail": "<message>"}`: the status survives, the §12 `code` does not.
    Starlette snapshots the handlers when the app first handles an ASGI call --
    its first request or its lifespan startup -- so a handler registered after
    that never runs. That is refused here rather than left to degrade silently.
    """
    if app.middleware_stack is not None:
        raise RuntimeError(
            "installServiceCallerErrorHandler must run before the app serves "
            "its first request or starts its lifespan; a handler registered "
            "now would never run"
        )
    app.add_exception_handler(
        ServiceCallerHttpError,
        async_serviceCallerErrorHandler,
    )


def requireServiceCaller(
    authenticator: ServiceTokenCallerAuthenticator,
    *,
    allow_bootstrap: bool = False,
) -> Callable[[Request], Awaitable[VerifiedServicePrincipal]]:
    """The dependency that admits a service caller to one route.

    `allow_bootstrap=True` is for the enroll route alone (SIM design §8); every
    other route keeps the default and refuses a bootstrap token with `403`.
    """
    requireCaller = requireAuthenticatedServiceCaller(
        authenticator,
        allow_bootstrap=allow_bootstrap,
    )

    async def async_requireServiceCaller(
        request: Request,
    ) -> VerifiedServicePrincipal:
        caller = await requireCaller(request)
        return caller.principal

    return async_requireServiceCaller


def requireAuthenticatedServiceCaller(
    authenticator: ServiceTokenCallerAuthenticator,
    *,
    allow_bootstrap: bool = False,
) -> Callable[[Request], Awaitable[AuthenticatedServiceCaller]]:
    """`requireServiceCaller`, also returning the token the caller presented.

    The refusals are `requireServiceCaller`'s: `401`, `403` and `503` as the
    module docstring states.
    """

    async def async_requireAuthenticatedServiceCaller(
        request: Request,
    ) -> AuthenticatedServiceCaller:
        # `getlist`, not `get`: Starlette's `get` returns the first match, so
        # a second `Authorization` header would be silently ignored. Two
        # headers have no correct winner, and the request is refused.
        token = _extractServiceToken(request.headers.getlist("authorization"))
        try:
            verified = await authenticator.async_authenticate(token)
        except ServiceTokenAuthenticationError:
            raise _unauthorized() from None
        except CertificateStatusUnavailableError:
            # Before its base: the anchors are held, SIM's
            # `GetCertificateStatus` did not answer. The cache logs the serial.
            raise ServiceCallerHttpError(
                status_code=503,
                code="UNAVAILABLE",
                message=_CERTIFICATE_STATUS_UNAVAILABLE_MESSAGE,
            ) from None
        except TrustAnchorsUnavailableError:
            # Not a verdict on the token, which was never examined: a
            # retriable 503. The bearer is not logged; `anchors_source` logs
            # its own state.
            raise ServiceCallerHttpError(
                status_code=503,
                code="UNAVAILABLE",
                message=_ANCHORS_UNAVAILABLE_MESSAGE,
            ) from None
        try:
            requireScope(verified, allow_bootstrap=allow_bootstrap)
        except ServiceTokenScopeError as error:
            raise ServiceCallerHttpError(
                status_code=403,
                code="FORBIDDEN",
                message=str(error),
            ) from None
        return AuthenticatedServiceCaller(principal=verified, token=token)

    return async_requireAuthenticatedServiceCaller


def _extractServiceToken(authorizationHeaders: list[str]) -> str | None:
    """The token from the request's `Authorization` headers, or `None` if none.

    A header that is present but unusable is refused with `401` here, never
    treated as absent.
    """
    if not authorizationHeaders:
        return None
    if len(authorizationHeaders) > 1:
        raise _unauthorized()
    header = authorizationHeaders[0]
    if header[:6].lower() == "basic ":
        try:
            return extractBasicToken([header])
        except TokenAuthorizationError:
            raise _unauthorized() from None
    token = _extractBearerToken(header)
    if token is None:
        raise _unauthorized()
    return token


def _extractBearerToken(authorization_header: str) -> str | None:
    match = _BEARER_RE.fullmatch(authorization_header)
    if match is None:
        return None
    return match.group(1)


def _unauthorized() -> ServiceCallerHttpError:
    return ServiceCallerHttpError(
        status_code=401,
        code="UNAUTHORIZED",
        message=_UNAUTHORIZED_MESSAGE,
    )
