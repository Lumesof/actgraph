"""Request ID, access log and span for every request (design §9, §15).

`RequestContextMiddleware` is the gateway's outermost own middleware. Per HTTP
request it

- generates a request ID (a uuid4 string), stores it on `request.state` and
  returns it in `X-Request-Id` on every response, success or error. An inbound
  `X-Request-Id` is never read: a caller cannot choose the ID its request is
  logged under;
- records the request's arrival, on the wall clock in unix ms, on
  `request.state` (`REQUEST_ARRIVAL_UNIX_MS_STATE`) at ASGI entry, before any
  of its body is received: the data-plane routes measure the request ceiling
  and the caller's `timeout_ms` from it, so receiving and parsing the body
  counts against both (design §9);
- renders an exception nothing else handled as the `INTERNAL` envelope, after
  logging its traceback at ERROR with the request ID and nothing from the
  request;
- treats Starlette's `ClientDisconnect` (the client went away before its body
  arrived), whether a route read the body itself or FastAPI read it for a
  typed body parameter (`errors.py` re-raises that one), as no error of the
  gateway's: one INFO line with the request ID,
  no traceback, no response, and an access record with status
  `CLIENT_DISCONNECTED_STATUS` (499, the nginx convention) and `error_code`
  `CLIENT_DISCONNECTED`;
- writes one INFO access record whose structured attributes are exactly
  `ACCESS_LOG_FIELDS` (`error_code` only on an envelope response or a client
  disconnect, `job_id` only once a job route has parsed or learned a job's
  ID, `trace_id` only once the inject route has generated one, a uuid4
  string);
  `cluster_id` is the canonical UUID of the cluster served, and
  `listener` is `origin` for a request that arrived on the public origin
  listener (`ORIGIN_STATE` set in its scope state) and `internal` for one on
  the in-cluster listener. The raw
  URL, query string, headers, cookies and body never reach a log record;
- caps every request body at `max_request_body_bytes` before any route reads
  it. A declared `Content-Length` above the cap is answered 413
  `PAYLOAD_TOO_LARGE` at once, the app never called and the body never read;
  no route has matched yet, so its access record's route is `<unmatched>`.
  A body without a usable `Content-Length` (chunked) is counted as it is
  received: once the count passes the cap, `receive` raises
  `RequestBodyTooLarge` instead of reading on, and the same 413 is answered
  if the response has not started. Every such 413 carries `Connection:
  close`, so the server closes the connection after it instead of reading on
  through the refused body. In both of those cases the access record carries
  413 and `PAYLOAD_TOO_LARGE`. A response that had already started when the
  count passed the cap is dropped instead; its access record keeps the status
  already sent, with `error_code` `PAYLOAD_TOO_LARGE`. The routes' own caps
  on decoded fields (an inject's payload) still apply under this one;
- opens one OpenTelemetry span named by the route template with the same
  allowlist as attributes. Only `opentelemetry-api` is a dependency: with no
  SDK configured the span is a no-op.

The route is the matched route's template (`/v1/info`, `/v1/jobs/{job_id}`,
with any path convertor name dropped), never the request path, so a path
parameter or a probing URL cannot carry data into a log record; a request no
route matched is `<unmatched>`.
"""

from __future__ import annotations

import time
from typing import Any
import uuid

from opentelemetry import trace
from starlette.datastructures import MutableHeaders
from starlette.requests import ClientDisconnect
from starlette.responses import JSONResponse
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from lumecode.base.python.logging import lumesof_logging
from lumecode.actgraph.runtime.v1.cluster_api.errors import (
    ERROR_CODE_STATE,
    JOB_ID_STATE,
    REQUEST_ARRIVAL_UNIX_MS_STATE,
    REQUEST_ID_STATE,
    TRACE_ID_STATE,
    ApiError,
    RequestBodyTooLarge,
    internalError,
    renderErrorEnvelope,
    requestBodyTooLargeError,
)

__all__ = [
    "ACCESS_LOG_FIELDS",
    "CLIENT_DISCONNECTED",
    "CLIENT_DISCONNECTED_STATUS",
    "LISTENER_INTERNAL",
    "LISTENER_ORIGIN",
    "ORIGIN_STATE",
    "REQUEST_ARRIVAL_UNIX_MS_STATE",
    "REQUEST_ID_HEADER",
    "TRACER_NAME",
    "UNMATCHED_ROUTE",
    "RequestContextMiddleware",
    "routeTemplate",
]

REQUEST_ID_HEADER = "X-Request-Id"
#: Set True in a request's scope state (`request.state.origin`) by the origin
#: listener (`cluster_api_main`); absent on the internal listener.
ORIGIN_STATE = "origin"
LISTENER_ORIGIN = "origin"
LISTENER_INTERNAL = "internal"
UNMATCHED_ROUTE = "<unmatched>"
TRACER_NAME = "lumecode.actgraph.runtime.v1.cluster_api"
#: Every structured attribute an access record may carry (`error_code` only
#: when the response is an envelope or a client disconnect, `job_id` only
#: when a job route knows it, `trace_id` only when the inject route does).
ACCESS_LOG_FIELDS = (
    "request_id",
    "cluster_id",
    "method",
    "route",
    "status",
    "duration_ms",
    "listener",
    "error_code",
    "job_id",
    "trace_id",
)
#: The access record of a request whose client went away first. No response
#: is sent; 499 is nginx's "client closed request".
CLIENT_DISCONNECTED = "CLIENT_DISCONNECTED"
CLIENT_DISCONNECTED_STATUS = 499

_LOG = lumesof_logging.getLogger(__name__)
_TRACER = trace.get_tracer(TRACER_NAME)


def routeTemplate(scope: Scope) -> str:
    """The template of the route the router matched in `scope`, or `<unmatched>`."""
    route = scope.get("route")
    # `path_format` is the template without convertor names
    # (`/v1/jobs/{job_id}` for `/v1/jobs/{job_id:job_id}`).
    path = getattr(route, "path_format", None) or getattr(route, "path", None)
    return path if isinstance(path, str) and path else UNMATCHED_ROUTE


def _declaredContentLength(scope: Scope) -> int | None:
    """The request's `Content-Length`, or None when it has no usable one."""
    for name, value in scope.get("headers", ()):
        if name.lower() == b"content-length":
            try:
                return int(value)
            except ValueError:
                return None
    return None


class RequestContextMiddleware:
    def __init__(self, app: ASGIApp, *, clusterId: str, maxRequestBodyBytes: int) -> None:
        if maxRequestBodyBytes < 1:
            raise ValueError("maxRequestBodyBytes must be at least 1")
        self.app = app
        self.clusterId = clusterId
        self.maxRequestBodyBytes = maxRequestBodyBytes

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return
        # Before anything else, and before any of the body is received.
        arrivalUnixMs = int(time.time() * 1000)
        requestId = str(uuid.uuid4())
        state = scope.setdefault("state", {})
        state[REQUEST_ID_STATE] = requestId
        state[REQUEST_ARRIVAL_UNIX_MS_STATE] = arrivalUnixMs
        method = str(scope.get("method", ""))
        started = time.monotonic()
        response: dict[str, Any] = {"status": None}
        disconnected = False

        async def _async_send(message: Message) -> None:
            if message["type"] == "http.response.start":
                response["status"] = message["status"]
                # Replaces any `X-Request-Id` a handler may have set.
                MutableHeaders(scope=message)[REQUEST_ID_HEADER] = requestId
            await send(message)

        received = 0

        async def _async_receive() -> Message:
            nonlocal received
            message = await receive()
            if message["type"] == "http.request":
                received += len(message.get("body", b""))
                if received > self.maxRequestBodyBytes:
                    raise RequestBodyTooLarge()
            return message

        with _TRACER.start_as_current_span("HTTP", kind=trace.SpanKind.SERVER) as span:
            try:
                declared = _declaredContentLength(scope)
                if declared is not None and declared > self.maxRequestBodyBytes:
                    raise RequestBodyTooLarge()
                await self.app(scope, _async_receive, _async_send)
            except RequestBodyTooLarge:
                _LOG.info(
                    "request body over the cap refused", attrs={"request_id": requestId}
                )
                if response["status"] is None:
                    await self._async_sendError(
                        scope,
                        receive,
                        _async_send,
                        requestId,
                        requestBodyTooLargeError(self.maxRequestBodyBytes),
                        # Without it the server keeps reading the refused body
                        # off the connection after the response.
                        headers={"Connection": "close"},
                    )
                else:
                    # The response already started; all that is left is to drop it.
                    state[ERROR_CODE_STATE] = requestBodyTooLargeError(
                        self.maxRequestBodyBytes
                    ).code
                    raise
            except ClientDisconnect:
                # Nobody is left to answer; uvicorn sends nothing either.
                disconnected = True
                state[ERROR_CODE_STATE] = CLIENT_DISCONNECTED
                _LOG.info("client disconnected", attrs={"request_id": requestId})
            except Exception:
                # The traceback, under the request ID; nothing from the request.
                _LOG.exception(
                    f"unhandled exception serving request {requestId}",
                    attrs={"request_id": requestId},
                )
                if response["status"] is not None:
                    # The response already started; all that is left is to drop it.
                    raise
                await self._async_sendError(
                    scope, receive, _async_send, requestId, internalError()
                )
            finally:
                route = routeTemplate(scope)
                if disconnected:
                    status = CLIENT_DISCONNECTED_STATUS
                elif response["status"] is not None:
                    status = response["status"]
                else:
                    status = 500
                attrs: dict[str, Any] = {
                    "request_id": requestId,
                    "cluster_id": self.clusterId,
                    "method": method,
                    "route": route,
                    "status": status,
                    "duration_ms": round((time.monotonic() - started) * 1000.0, 3),
                    "listener": (
                        LISTENER_ORIGIN if state.get(ORIGIN_STATE) is True else LISTENER_INTERNAL
                    ),
                }
                errorCode = state.get(ERROR_CODE_STATE)
                if errorCode is not None:
                    attrs["error_code"] = errorCode
                jobId = state.get(JOB_ID_STATE)
                if jobId is not None:
                    attrs["job_id"] = jobId
                traceId = state.get(TRACE_ID_STATE)
                if traceId is not None:
                    attrs["trace_id"] = traceId
                span.update_name(route)
                span.set_attributes(
                    {
                        "request_id": requestId,
                        "cluster_id": self.clusterId,
                        "http.method": method,
                        "http.route": route,
                        "http.status_code": status,
                    }
                )
                _LOG.info(f"{method} {route} {status}", attrs=attrs)

    @staticmethod
    async def _async_sendError(
        scope: Scope,
        receive: Receive,
        send: Send,
        requestId: str,
        error: ApiError,
        *,
        headers: dict[str, str] | None = None,
    ) -> None:
        scope["state"][ERROR_CODE_STATE] = error.code
        response = JSONResponse(
            status_code=error.http_status,
            content=renderErrorEnvelope(
                code=error.code,
                message=error.message,
                request_id=requestId,
                retryable=error.retryable,
            ),
            headers=headers,
        )
        await response(scope, receive, send)
