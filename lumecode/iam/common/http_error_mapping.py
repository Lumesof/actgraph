"""A backend's gRPC failure as an HTTPS frontend's answer (SIM design §12).

The rule is implemented once, here, and used by two frontends: `auth-simapi`,
which maps `auth-sim` failures (SIM design §12), and `auth-ctsapi`, which maps
`auth-cts` failures (CTS design §8, §10). Each frontend describes its backend
with a `BackendSpec`; nothing in this module names either one.

Every non-2xx body a frontend answers -- its own bearer refusals, a body it
cannot read, a route that does not exist, and every backend failure -- is
`{"code": "<CODE>", "message": "<detail>"}`, rendered by the handlers
`installErrorHandlers` registers.

`PERMISSION_DENIED`, `INVALID_ARGUMENT`, `NOT_FOUND` and `ALREADY_EXISTS` map
one to one to `403`, `400`, `404` and `409`, with the backend's detail. A
`PERMISSION_DENIED` whose `<CODE>:` prefix the backend lists in
`permissionDeniedCodes` is `403 <CODE>` instead of `403 FORBIDDEN` (SIM design
§12: `sim-api` passes `WORKLOAD_NOT_ACTIVE` through, as the `409` codes are);
every other stays `403 FORBIDDEN`. A
`FAILED_PRECONDITION` is told apart by the `<CODE>:` prefix of the backend's
message: a code the backend lists is `409 <CODE>`; any other, and any status
the table does not map, is `500 INTERNAL` with no gRPC detail.
`UNAUTHENTICATED` is `401` with a generic message, never the verifier reason the
backend's message names. `UNAVAILABLE`, `DEADLINE_EXCEEDED` and a transport
failure are a retryable `503 UNAVAILABLE`.

`CALLER_UNAUTHENTICATED` and `CALLER_FORBIDDEN` are the backend refusing *the
frontend's own* identity token, not the end caller's bearer: a deployment
fault, so `503 UNAVAILABLE` with the generic message. The backend's detail
names the frontend's service account and is written only to this process's
ERROR log. An `UNAUTHENTICATED` or `PERMISSION_DENIED` with no `<CODE>:` prefix
is the same answer: every refusal the backend's handler raises carries a code,
so a codeless one is Cloud Run in front of the backend refusing the frontend.

Statuses are compared by name (`error.code.name`), so this module does not
depend on the gRPC library the backend client uses.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import Protocol

from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import JSONResponse
from starlette.exceptions import HTTPException as StarletteHTTPException

__all__ = [
    "BackendHttpError",
    "BackendSpec",
    "httpErrorForBackendFailure",
    "installErrorHandlers",
]

_LOG = logging.getLogger(__name__)

_DIRECT = {
    "PERMISSION_DENIED": (403, "FORBIDDEN"),
    "INVALID_ARGUMENT": (400, "BAD_REQUEST"),
    "NOT_FOUND": (404, "NOT_FOUND"),
    "ALREADY_EXISTS": (409, "ALREADY_EXISTS"),
}
_UNAVAILABLE_STATUS_NAMES = frozenset({"UNAVAILABLE", "DEADLINE_EXCEEDED"})
# The backend's verdict on the frontend's own identity token (SIM design §12).
_OWN_CALLER_CODES = frozenset({"CALLER_UNAUTHENTICATED", "CALLER_FORBIDDEN"})
# A refusal status; with no `<CODE>:` prefix it came from in front of the backend.
_REFUSAL_STATUS_NAMES = frozenset({"UNAUTHENTICATED", "PERMISSION_DENIED"})
_UNAUTHORIZED_MESSAGE = "the bearer was refused"

# The code of a status a frontend answers for itself (no route, wrong
# method), so even FastAPI's own refusals carry the §12 body shape.
_CODE_BY_STATUS = {
    400: "BAD_REQUEST",
    401: "UNAUTHORIZED",
    403: "FORBIDDEN",
    404: "NOT_FOUND",
    405: "METHOD_NOT_ALLOWED",
    409: "CONFLICT",
    503: "UNAVAILABLE",
}


class _Status(Protocol):
    @property
    def name(self) -> str: ...


class _ClientError(Protocol):
    """What a backend client's error carries: a gRPC status, its message and code prefix."""

    code: _Status
    message: str

    @property
    def domainCode(self) -> str | None: ...


@dataclass(frozen=True)
class BackendSpec:
    """The backend a frontend maps failures from.

    `name` is how log lines name it (`auth-sim`); `display` is how the `503`
    and `500` bodies name it (`the Service Identity Manager`).
    `failedPreconditionCodes` are the `FAILED_PRECONDITION` domain codes
    answered as `409 <CODE>`; `permissionDeniedCodes` the `PERMISSION_DENIED`
    domain codes answered as `403 <CODE>` rather than `403 FORBIDDEN`, none
    unless given. `clientErrorTypes` are the client's error types,
    each carrying `code` (a status with a `name`), `message` and `domainCode`.
    `transportErrorTypes` are the failures below the client that are not a
    status: the call may never have reached the backend, so the answer is a
    retryable `503`.
    """

    name: str
    display: str
    failedPreconditionCodes: frozenset[str]
    clientErrorTypes: tuple[type[BaseException], ...]
    transportErrorTypes: tuple[type[BaseException], ...]
    permissionDeniedCodes: frozenset[str] = frozenset()

    def __post_init__(self) -> None:
        if not self.name.strip():
            raise ValueError("BackendSpec.name must not be blank")
        if not self.display.strip():
            raise ValueError("BackendSpec.display must not be blank")
        if not self.clientErrorTypes:
            raise ValueError("BackendSpec.clientErrorTypes must not be empty")
        for field, types in (
            ("clientErrorTypes", self.clientErrorTypes),
            ("transportErrorTypes", self.transportErrorTypes),
        ):
            for entry in types:
                if not (isinstance(entry, type) and issubclass(entry, BaseException)):
                    raise ValueError(
                        f"BackendSpec.{field} entry {entry!r} is not an exception type"
                    )
        overlap = set(self.clientErrorTypes) & set(self.transportErrorTypes)
        if overlap:
            names = sorted(entry.__name__ for entry in overlap)
            raise ValueError(
                f"BackendSpec.clientErrorTypes and transportErrorTypes share {names}"
            )
        for field, codes in (
            ("failedPreconditionCodes", self.failedPreconditionCodes),
            ("permissionDeniedCodes", self.permissionDeniedCodes),
        ):
            ownCodes = codes & _OWN_CALLER_CODES
            if ownCodes:
                raise ValueError(
                    f"BackendSpec.{field} must not list {sorted(ownCodes)}: "
                    "they refuse the frontend's own identity and are answered as 503"
                )


class BackendHttpError(HTTPException):
    """A refusal carrying its §12 code beside its message.

    A subclass with its own handler, as `ServiceCallerHttpError` is, because
    FastAPI's default handler would answer `{"detail": ...}`.
    """

    def __init__(self, *, status_code: int, code: str, message: str) -> None:
        super().__init__(status_code=status_code, detail=message)
        self.code = code
        self.message = message


def httpErrorForBackendFailure(
    error: BaseException, *, backend: BackendSpec
) -> BackendHttpError:
    """The HTTP answer for one failed call to `backend`."""
    unavailableMessage = f"{backend.display} is unavailable"
    internalMessage = f"{backend.display} request failed"
    if not isinstance(error, backend.clientErrorTypes):
        if isinstance(error, backend.transportErrorTypes):
            _LOG.warning(f"{backend.name} transport failure: {type(error).__name__}")
            return BackendHttpError(
                status_code=503, code="UNAVAILABLE", message=unavailableMessage
            )
        _LOG.error(f"{backend.name} call failed unexpectedly: {type(error).__name__}")
        return BackendHttpError(status_code=500, code="INTERNAL", message=internalMessage)
    if _refusesOwnIdentity(error):
        _LOG.error(f"{backend.name} refused the frontend's identity: {error.message}")
        return BackendHttpError(status_code=503, code="UNAVAILABLE", message=unavailableMessage)
    statusName = error.code.name
    if statusName in _UNAVAILABLE_STATUS_NAMES:
        return BackendHttpError(status_code=503, code="UNAVAILABLE", message=unavailableMessage)
    if statusName == "UNAUTHENTICATED":
        # The backend's message names the verifier's reason; the frontend
        # never tells a caller which check its bearer failed.
        return BackendHttpError(
            status_code=401, code="UNAUTHORIZED", message=_UNAUTHORIZED_MESSAGE
        )
    if statusName == "PERMISSION_DENIED" and error.domainCode in backend.permissionDeniedCodes:
        return BackendHttpError(status_code=403, code=error.domainCode, message=_detail(error))
    direct = _DIRECT.get(statusName)
    if direct is not None:
        status, code = direct
        return BackendHttpError(status_code=status, code=code, message=_detail(error))
    if statusName == "FAILED_PRECONDITION":
        domainCode = error.domainCode
        if domainCode in backend.failedPreconditionCodes:
            return BackendHttpError(status_code=409, code=domainCode, message=_detail(error))
        _LOG.error(f"{backend.name} FAILED_PRECONDITION with an unmapped code {domainCode!r}")
    else:
        _LOG.error(f"{backend.name} answered unmapped status {statusName}")
    return BackendHttpError(status_code=500, code="INTERNAL", message=internalMessage)


def _refusesOwnIdentity(error: _ClientError) -> bool:
    """Whether the failure refuses the frontend's identity, not the end caller's bearer.

    The backend raises `CALLER_*` for its own refusal of the frontend. Every
    refusal the backend's handler raises carries a `<CODE>:` prefix (§12), so an
    `UNAUTHENTICATED`/`PERMISSION_DENIED` with none came from Cloud Run in front
    of the backend -- its invoker check or an audience mismatch -- which the gRPC client
    reports as `Received :status = '401'`/`'403'`. Such a refusal must never
    reach a caller's body as a 401/403.
    """
    domainCode = error.domainCode
    if domainCode in _OWN_CALLER_CODES:
        return True
    return domainCode is None and error.code.name in _REFUSAL_STATUS_NAMES


def _detail(error: _ClientError) -> str:
    """The backend's message without its `<CODE>: ` prefix, which the body's `code` carries."""
    domainCode = error.domainCode
    if domainCode is None:
        return error.message
    return error.message[len(domainCode) + 2 :]


async def _async_backendHttpErrorHandler(
    _request: Request, error: BackendHttpError
) -> JSONResponse:
    return JSONResponse(
        status_code=error.status_code, content={"code": error.code, "message": error.message}
    )


async def _async_httpExceptionHandler(
    _request: Request, error: StarletteHTTPException
) -> JSONResponse:
    code = _CODE_BY_STATUS.get(error.status_code, "INTERNAL")
    return JSONResponse(
        status_code=error.status_code,
        content={"code": code, "message": str(error.detail)},
        headers=getattr(error, "headers", None),
    )


def installErrorHandlers(app: FastAPI, *, service_name: str) -> None:
    """Register the §12 body renderers. Must run before the app's first request."""

    async def _async_unhandledErrorHandler(_request: Request, error: Exception) -> JSONResponse:
        _LOG.error(f"{service_name} request failed: {type(error).__name__}")
        return JSONResponse(
            status_code=500, content={"code": "INTERNAL", "message": "internal error"}
        )

    app.add_exception_handler(BackendHttpError, _async_backendHttpErrorHandler)
    app.add_exception_handler(StarletteHTTPException, _async_httpExceptionHandler)
    app.add_exception_handler(Exception, _async_unhandledErrorHandler)
