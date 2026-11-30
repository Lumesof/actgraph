"""The gateway's single error envelope (managed cluster API boundary design §9).

Every error the gateway answers has this body, whatever produced it:

    {"error": {"code": "...", "message": "...", "request_id": "...", "retryable": false}}

An error may also carry `"reason"`, an upper-snake refinement of `code` a
client can branch on; it is present only when set. Today only a keyed invoke
whose reply was too large to retain sets one (`REPLY_TOO_LARGE_REASON`, §11).

`code` is an upper-snake string from §9; the data-plane routes add
`JOB_NOT_FOUND` (404: no active job holds the app id) and `JOB_NOT_STARTED`
(409, retryable: the app's job is submitted but not started), and a keyed
invoke still running at the request ceiling answers `CALL_IN_PROGRESS` with
HTTP 202, retryable (§9, §11; `callInProgressError`), the only envelope that
also carries `"job_pin"`: an opaque pin of the job the call runs on
(`idempotency.deriveJobPin`, never the job id), which the client sends back as
`expected_job_pin` on its resends. `installErrorHandlers` makes FastAPI
render `ApiError`, request validation failures and Starlette's own HTTP errors
(404, 405) this way; `request_context.RequestContextMiddleware` renders an
unhandled exception as `INTERNAL`.

FastAPI turns any exception raised while it reads a typed route's body into
a 400 chained `from` it (`fastapi/routing.py`, 0.162.0, line 499). Two such
causes are not that 400, and the handler re-raises them so the middleware
handles them as it does when a route reads its own body:

- a `ClientDisconnect` is not answered at all;
- a `RequestBodyTooLarge` (the middleware's body count passed
  `max_request_body_bytes`) is answered `PAYLOAD_TOO_LARGE` (413).
"""

from __future__ import annotations

from http import HTTPStatus
from typing import Any

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from starlette.exceptions import HTTPException as StarletteHTTPException
from starlette.requests import ClientDisconnect

__all__ = [
    "CALL_IN_PROGRESS",
    "ERROR_CODE_STATE",
    "JOB_ID_STATE",
    "REPLY_TOO_LARGE_REASON",
    "REQUEST_ARRIVAL_UNIX_MS_STATE",
    "REQUEST_ID_STATE",
    "TRACE_ID_STATE",
    "ApiError",
    "RequestBodyTooLarge",
    "envelopeResponse",
    "internalError",
    "installErrorHandlers",
    "jobNotFoundError",
    "jobNotStartedError",
    "callInProgressError",
    "outcomeUnknownError",
    "renderErrorEnvelope",
    "requestBodyTooLargeError",
    "requestHoldReachedBeforeSendError",
]

#: `request.state` attributes: the request's ID, set by the middleware, the
#: envelope code of an error response, the job a job route served and the
#: OpNet trace ID an inject generated, all read back by the access log.
REQUEST_ID_STATE = "request_id"
#: The request's arrival on the gateway's wall clock in unix ms, set by the
#: middleware before any of the body is received: the instant the data-plane
#: routes measure the request ceiling and the `timeout_ms` deadline from.
REQUEST_ARRIVAL_UNIX_MS_STATE = "request_arrival_unix_ms"
ERROR_CODE_STATE = "error_code"
JOB_ID_STATE = "job_id"
TRACE_ID_STATE = "trace_id"

_INTERNAL = "INTERNAL"
#: The envelope's `reason` on a keyed invoke that ran but whose reply is too
#: large to retain for its idempotency key (design §11). The SDK names the same
#: string; it cannot import this module across the externalization boundary.
REPLY_TOO_LARGE_REASON = "IDEMPOTENT_REPLY_TOO_LARGE"
_INVALID_ARGUMENT = "INVALID_ARGUMENT"
#: A keyed invoke still running when its request reached the ceiling (§9, §11).
#: The SDK names the same string; it cannot import this module.
CALL_IN_PROGRESS = "CALL_IN_PROGRESS"

#: Starlette's own HTTP errors by status. A status not listed renders as
#: `INTERNAL` (5xx) or `INVALID_ARGUMENT` (4xx).
_HTTP_EXCEPTION_CODES: dict[int, str] = {
    400: _INVALID_ARGUMENT,
    401: "UNAUTHENTICATED",
    403: "PERMISSION_DENIED",
    404: "NOT_FOUND",
    405: "METHOD_NOT_ALLOWED",
    409: "FAILED_PRECONDITION",
    429: "RESOURCE_EXHAUSTED",
    503: "UNAVAILABLE",
}


class ApiError(Exception):
    """A refusal the gateway answers with the envelope and `http_status`.

    `reason`, when given, is rendered as the envelope's `reason`, and
    `jobPin`, when given (only `callInProgressError` gives one), as its
    `job_pin`.

    `sent` is internal and never rendered: True when the call that failed
    may have reached the substrate (a keyed invoke's create or scatter was
    attempted), so the route must not resend it on a fresh app resolution.
    """

    def __init__(
        self,
        *,
        code: str,
        message: str,
        http_status: int,
        retryable: bool,
        reason: str | None = None,
        sent: bool = False,
        jobPin: str | None = None,
    ) -> None:
        super().__init__(message)
        self.code = code
        self.message = message
        self.http_status = http_status
        self.retryable = retryable
        self.reason = reason
        self.sent = sent
        self.jobPin = jobPin


class RequestBodyTooLarge(Exception):
    """A request body passed the gateway's cap while it was being received."""


def requestBodyTooLargeError(maxBytes: int) -> ApiError:
    """The envelope for a request body over `max_request_body_bytes`."""
    return ApiError(
        code="PAYLOAD_TOO_LARGE",
        message=f"the request body exceeds {maxBytes} bytes",
        http_status=413,
        retryable=False,
    )


def outcomeUnknownError(message: str) -> ApiError:
    """A data-plane call that may have been delivered: 504 `OUTCOME_UNKNOWN`, not retryable.

    Design §9: a deadline that expires after the message was sent stays
    `OUTCOME_UNKNOWN`; retrying could deliver it twice. The invoke and inject
    adapters both answer it through here.
    """
    return ApiError(code="OUTCOME_UNKNOWN", message=message, http_status=504, retryable=False)


def callInProgressError(jobPin: str) -> ApiError:
    """A keyed invoke still running at the request ceiling, before its deadline (§9, §11).

    HTTP 202 with the envelope, retryable, carrying `jobPin`, the opaque pin
    of the job the call runs on, as `job_pin`: the call goes on, and a resend
    with the same idempotency key and that pin as `expected_job_pin` awaits it
    again under its own ceiling, and is never sent to another job of the app. `sent`: the call was scattered, so the route
    never resends it.
    """
    return ApiError(
        code=CALL_IN_PROGRESS,
        message="the call is still running; resend with the same idempotency_key",
        http_status=202,
        retryable=True,
        sent=True,
        jobPin=jobPin,
    )


def requestHoldReachedBeforeSendError(*, keyed: bool) -> ApiError:
    """The request ceiling reached before an invoke or inject was sent (§9).

    Nothing was sent. Keyed: 503 `UNAVAILABLE`, retryable, since a resend with
    the same key and deadline is safe. Unkeyed: 504 `DEADLINE_EXCEEDED`,
    retryable, as a deadline that passes before the send.
    """
    if keyed:
        return ApiError(
            code="UNAVAILABLE",
            message=(
                "the request reached the cluster API's ceiling before the call was sent; "
                "nothing was sent; resend it with the same idempotency_key"
            ),
            http_status=503,
            retryable=True,
        )
    return ApiError(
        code="DEADLINE_EXCEEDED",
        message="the request reached the cluster API's ceiling before the call was sent",
        http_status=504,
        retryable=True,
    )


def renderErrorEnvelope(
    *,
    code: str,
    message: str,
    request_id: str,
    retryable: bool,
    reason: str | None = None,
    job_pin: str | None = None,
) -> dict[str, Any]:
    error: dict[str, Any] = {
        "code": code,
        "message": message,
        "request_id": request_id,
        "retryable": retryable,
    }
    if reason is not None:
        error["reason"] = reason
    if job_pin is not None:
        error["job_pin"] = job_pin
    return {"error": error}


def envelopeResponse(
    request: Request,
    error: ApiError,
    *,
    headers: dict[str, str] | None = None,
) -> JSONResponse:
    """`error` as the envelope, carrying the request's ID, recorded for the access log."""
    setattr(request.state, ERROR_CODE_STATE, error.code)
    return JSONResponse(
        status_code=error.http_status,
        content=renderErrorEnvelope(
            code=error.code,
            message=error.message,
            request_id=getattr(request.state, REQUEST_ID_STATE, ""),
            retryable=error.retryable,
            reason=error.reason,
            job_pin=error.jobPin,
        ),
        headers=headers,
    )


def _apiErrorForHttpStatus(status: int) -> ApiError:
    code = _HTTP_EXCEPTION_CODES.get(status, _INTERNAL if status >= 500 else _INVALID_ARGUMENT)
    try:
        message = HTTPStatus(status).phrase.lower()
    except ValueError:
        message = "request failed"
    return ApiError(code=code, message=message, http_status=status, retryable=status == 503)


def _validationMessage(error: RequestValidationError) -> str:
    """Where and what kind of check failed, never the rejected value.

    Pydantic puts the rejected input in each error's `input` (and sometimes
    its `msg`); both can be request-body bytes, so only `loc` and `type` are
    used. `loc` is not free of client data: for an unknown key or a dict
    field it carries the key name the client sent, so the rendered location
    may too. The rejected values never appear, and the envelope goes only to
    the client that sent the request.
    """
    problems = []
    for item in error.errors():
        location = ".".join(str(part) for part in item.get("loc", ()))
        problems.append(f"{location} ({item.get('type', 'invalid')})")
    if not problems:
        return "invalid request"
    return f"invalid request: {'; '.join(problems)}"


def _reRaisedCauseBehind(error: StarletteHTTPException) -> Exception | None:
    """The `ClientDisconnect` or `RequestBodyTooLarge` a 400 was raised from, if it was."""
    if error.status_code != 400:
        return None
    for cause in (error.__cause__, error.__context__):
        if isinstance(cause, (ClientDisconnect, RequestBodyTooLarge)):
            return cause
    return None


def installErrorHandlers(app: FastAPI) -> None:
    """Register the envelope renderers. Must run before the app's first request."""

    @app.exception_handler(ApiError)
    async def async_handleApiError(request: Request, error: ApiError) -> JSONResponse:
        return envelopeResponse(request, error)

    @app.exception_handler(RequestValidationError)
    async def async_handleValidationError(
        request: Request, error: RequestValidationError
    ) -> JSONResponse:
        return envelopeResponse(
            request,
            ApiError(
                code=_INVALID_ARGUMENT,
                message=_validationMessage(error),
                http_status=400,
                retryable=False,
            ),
        )

    @app.exception_handler(StarletteHTTPException)
    async def async_handleHttpException(
        request: Request, error: StarletteHTTPException
    ) -> JSONResponse:
        cause = _reRaisedCauseBehind(error)
        if cause is not None:
            # A disconnect: nobody is left to read an envelope, the
            # middleware records 499. A body over the cap: the middleware
            # answers 413.
            raise cause
        # The `Allow` header of a 405 survives; the detail does not, it is
        # replaced by the fixed phrase for the status.
        return envelopeResponse(
            request, _apiErrorForHttpStatus(error.status_code), headers=error.headers
        )


def jobNotFoundError() -> ApiError:
    """No active job holds the app id a data-plane route names (design §9)."""
    return ApiError(
        code="JOB_NOT_FOUND",
        message="no active job for this app",
        http_status=404,
        retryable=False,
    )


def jobNotStartedError() -> ApiError:
    """The app's job is submitted but not started yet (design §9, §12).

    Retryable: the caller retries it within its own wait budget.
    """
    return ApiError(
        code="JOB_NOT_STARTED",
        message="the app's job is not started yet",
        http_status=409,
        retryable=True,
    )


def internalError() -> ApiError:
    """The envelope for an unhandled exception: nothing about its cause."""
    return ApiError(code=_INTERNAL, message="internal error", http_status=500, retryable=False)
