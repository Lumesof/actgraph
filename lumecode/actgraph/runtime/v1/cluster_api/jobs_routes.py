"""The job routes (managed cluster API boundary design §9, §9.2, §10.1, §10.2).

The lifecycle routes are one Flow Server RPC each; the gateway runs no
lifecycle loop, so a caller submits, polls and starts (design §9):

- `POST /v1/jobs`: submit (`SubmitJob`), once. The body is §9's submission;
  the job capability token comes only from the `X-Lumesof-Capability-Token`
  header (the bare token, no scheme), and a request without one is refused
  `UNAUTHENTICATED` before Flow Server is called. `Authorization` is not read:
  it is reserved for the customer's own AuthZ (design §10.1). The DAG bytes
  are decoded from base64 and forwarded unchanged: the token's submission
  hash covers exactly those bytes. Or the body names a job in LORe
  (`job_artifact`, §9 "Submit by reference"), forwarded as Flow Server's
  `job_artifact` for the cluster to fetch; exactly one of the two, else 400
  `INVALID_ARGUMENT` before Flow Server is called. The cluster is the
  gateway's own; the body cannot name one. The answer is `{"job_id",
  "state"}` with `state` `SUBMITTED`: the job is not started, and becomes
  startable once Flow Server's create loop makes it `CREATED`. An identical
  retry is answered with the same job (Flow Server's), so its `state` is
  only the submission's; `GET /v1/jobs/{job_id}` reads the job's status.
- `POST /v1/jobs/{job_id}:start`: `StartJob`. The optional body is
  `StartJobBody`: `debug_hold_seconds` (§9.2; absent means none, 0
  indefinite) is set on the request only when given, beside `enable_debug`.
  The answer is `{"job_id"}`.
- `GET /v1/jobs`: the cluster's jobs, without the internal topology Flow
  Server reports (controller, substrate, injector link): it does not cross
  the boundary (§3, §13).
- `GET /v1/jobs/{job_id}`: one job's status.
- `POST /v1/jobs/{job_id}:cancel`: request cancellation. The answer is
  `{"job_id"}` only, not a status: cancellation is asynchronous, and a status
  the gateway did not read back would be a guess. The job's row is kept.
- `POST /v1/jobs/{job_id}:delete`: `DeleteJob`, which destroys the job's
  resources, debug-held or not, and removes its row. Flow Server refuses a
  job that is not terminal; that is the usual 409 `FAILED_PRECONDITION`. The
  answer is `{"job_id"}`.

List and get require the reusable cluster capability with `jobs.read`, and
start, cancel and delete with `jobs.cancel`, in `X-Lumesof-Capability-Token`
(design §10.2; `capability_gate.py`): missing or unverifiable is 401
`UNAUTHENTICATED`, verified without the action 403 `PERMISSION_DENIED`, keys
unavailable 503. On a `fake` cluster they are open. Submit keeps only its
presence check: the Security Controller verifies the launch token.

Every lifecycle route reads the optional `X-Lumesof-Timeout-Ms` header, a
positive integer of milliseconds, at most `MAX_UNKEYED_TIMEOUT_MS` (90 000,
the request ceiling, design §9), as the deadline of its Flow Server call
(anything else is refused `INVALID_ARGUMENT` before Flow Server is called);
without it the deadline is the ceiling, `REQUEST_HOLD_SECONDS`, so the route
answers at it exactly as at an expiring header. A deadline that expires is 504
`DEADLINE_EXCEEDED`, retryable; on submit, start, cancel and delete the call
was sent and may still complete (`flow_adapter.py`).

**The request ceiling** (design §9, Inv. 12): the gateway holds every request
at most `REQUEST_HOLD_SECONDS` from its arrival (`createApp`'s
`requestHoldSeconds`, a test seam; the binary keeps the default). On the
data-plane routes it is measured, as the deadline is, from the arrival the
request context middleware recorded before any of the body was received
(`REQUEST_ARRIVAL_UNIX_MS_STATE`), so receiving and parsing the body count
against both, and handed to the adapters beside the deadline; it also bounds
the wait for the app's resolution. Reached before anything is sent, a keyed call answers 503
`UNAVAILABLE` and an unkeyed one 504 `DEADLINE_EXCEEDED`, both retryable. An
unkeyed invoke or inject whose `timeout_ms` is above `MAX_UNKEYED_TIMEOUT_MS`
is refused 400 `INVALID_ARGUMENT` (`UNKEYED_TIMEOUT_REFUSAL`) before the app
is resolved: only a keyed call may outlive one request, by being resent.

The data-plane routes are keyed by app id, as the pre-gateway SDK and lumectl
were (design §9); their answers never name the job (a keyed invoke's 202
carries only an opaque pin of it, below), and there is no app -> job lookup
route. The `app_id` path segment must match
`^[A-Za-z0-9._-]{1,128}$` (the submit body's pattern), else `INVALID_ARGUMENT`
before Flow Server is called. The `AppResolver` (`app_resolver.py`) resolves
the app to its active job, cached under §9's rule: no active job is 404
`JOB_NOT_FOUND`; a job submitted but not started is 409 `JOB_NOT_STARTED`,
retryable; a job of the other type is 409 `FAILED_PRECONDITION`. A failure that
means nothing was sent and the app's job may have changed invalidates a
cached resolution and is retried once on a fresh one. Each route's deadline
is the body's `timeout_ms` from the request's arrival, and bounds its wait for
the resolution too (the shared read itself has the gateway's own bound).

- `POST /v1/apps/{app_id}:inject`: hand one message to the app's running
  asynchronous job's injector link through the inject adapter
  (`inject_adapter.py`, design §12). The body is `InjectMessageBody`, exactly
  invoke's: no context or trace field. `payload_base64` is decoded, bounded
  only by the request body limit. The gateway generates the message's trace
  ID (a uuid4 string), logs it and answers it back: `{"accepted": true,
  "trace_id"}` means OpNet accepted the message, not that operators processed
  it. Its optional `timeout_ms` is the call's, taken as invoke's is, at most
  90 000 without a key; absent, keyed or not, the message has no deadline
  (invoke's 60 s default does not apply), and the request ends at the ceiling:
  unanswered then, a keyed inject is 503 `UNAVAILABLE`, retryable, an unkeyed
  one 504 `OUTCOME_UNKNOWN`. A
  failure is retried on a fresh resolution only when OpNet accepted nothing
  (`Result(ok=False)`) or the inject was refused before it was sent. Bridge
  link refs are never taken from the client. An optional `idempotency_key`
  (1 to 256 bytes of UTF-8; anything else `INVALID_ARGUMENT`) makes the
  message's id one derived from the key and the job the app resolves to
  (`idempotency.py`, design §12): a repeat to the same job is stored once and
  answered 200 again, the first write winning. With a key the trace id is
  derived too (tagged apart from the message id), so every repeat's 200 names
  the stored message's trace. Open, like sync invoke (§9): no credential
  is read.
- `POST /v1/apps/{app_id}:invoke`: one synchronous call to the app's running
  synchronous job, through the sync adapter (`sync_adapter.py`, design §11),
  which keys its sessions by the resolved job id. The body is `InvokeBody`;
  `payload_base64` is decoded, bounded only by the request body limit. Its
  `timeout_ms` is the call's, and the only deadline a caller sends: an
  absolute one would depend on the caller's clock, so a body carrying
  `deadline_unix_ms` is refused like any unknown field (design §9). Absent, it
  is 60 s (`DEFAULT_INVOKE_TIMEOUT_MS`); without a key it is at most 90 000. The
  route takes the absolute deadline, arrival plus `timeout_ms` on the
  gateway's clock, before resolving the app, and a retry on a fresh
  resolution keeps it; its `le=` bound is a sanity bound on a keyed call's
  `timeout_ms` that keeps the deadline arithmetic finite. A keyed call still
  running when its request reaches the ceiling, before its deadline, answers
  202 `CALL_IN_PROGRESS`, retryable, its envelope carrying `job_pin`, an
  opaque pin of the job (`idempotency.deriveJobPin`, never the job id): the
  client resends the key with the time left (`sync_adapter.py`, design §11)
  and that pin as `expected_job_pin`. A keyed invoke whose `expected_job_pin`
  is not the pin of the app's started synchronous job -- the app resolves to
  another job (a cached resolution is read again once first), to none, or to
  one not started -- is sent nowhere and answered 504 `OUTCOME_UNKNOWN`, not
  retryable: the call's outcome on the earlier job is not known, and it is not
  a new call on another (`app_resolver.py`); `expected_job_pin` without a key,
  or not 32 lowercase hex characters, is 400 `INVALID_ARGUMENT`. The
  answer is `{"payload_base64", "payload_type_url",
  "payload_serialization_format"}`: the job's response bytes exactly as the
  substrate returned them, the type URL the reply carried (empty when the
  reply named none), and the reply's serialization format as its
  `OpNetPayloadType.SerializationFormat` name (`PROTO`, `JSON`, `CUSTOM`, or
  `SERIALIZATION_FORMAT_UNSPECIFIED` for a reply that named none), so a caller
  can decode it (additive `/v1` fields, §9.1); no trace id, because the
  session does not expose the one it generated. A failure is retried on a
  fresh resolution only when nothing was sent (`FAILED_PRECONDITION`,
  `NOT_FOUND`, `UNAVAILABLE`); an unknown outcome never is, nor a keyed
  invoke's `UNAVAILABLE`, which may follow a committed scatter and goes to the
  client: resending the same key to the same job is safe; if the
  app's job has been replaced, a resend is a new call on the new job. An
  optional `idempotency_key`, bounded as inject's, makes the scatter's master
  message id and
  the call's trace id ones derived from the key and the resolved job (design
  §9, §11): every request with the key, first or repeat, the first finished or
  still running, gets the first call's reply, which the gateway replays from
  the substrate (`sync_adapter.py`). Open (§9): no credential is read.

A job ID is a UUID (the flow database generates `tab_flow_jobs.id` as one and
Flow Server parses every incoming `job_id` with `uuid.UUID`); anything else is
refused `INVALID_ARGUMENT` before Flow Server is called. The `job_id` path
segment stops at `:`, so `/v1/jobs/{id}:cancel` can only reach the cancel
route, never `GET /v1/jobs/{id}` with `id:cancel` as its ID.

Logging: the access record gains `job_id` once a route knows it (on the
data-plane routes, once the app is resolved), and an inject's `trace_id`. Nothing here logs the token, the body, the DAG or a
payload.
"""

from __future__ import annotations

import asyncio
import base64
import binascii
from collections.abc import Awaitable, Callable
import dataclasses
import functools
import time
from typing import Annotated, Any, Literal, TypeVar
import uuid

from fastapi import Depends, FastAPI, Request
from fastapi.responses import JSONResponse
from google.protobuf import json_format
from google.protobuf.timestamp_pb2 import Timestamp
from pydantic import (
    AfterValidator,
    BaseModel,
    ConfigDict,
    Field,
    StrictBool,
    StrictInt,
    StrictStr,
    model_validator,
)
from starlette.convertors import Convertor, register_url_convertor

from lumecode.actgraph.runtime.v1.cluster_api.app_resolver import (
    APP_ID_PATTERN,
    AppResolver,
    ResolvedJob,
)
from lumecode.iam.job_capability_tokens.contract import JOBS_CANCEL, JOBS_READ
from lumecode.actgraph.runtime.v1.cluster_api.capability_gate import (
    CAPABILITY_TOKEN_HEADER,
    CapabilityGate,
)
from lumecode.actgraph.runtime.v1.cluster_api.deadlines import (
    MAX_UNKEYED_TIMEOUT_MS,
    REQUEST_HOLD_SECONDS,
    UNKEYED_TIMEOUT_REFUSAL,
)
from lumecode.actgraph.runtime.v1.cluster_api.errors import (
    JOB_ID_STATE,
    REQUEST_ARRIVAL_UNIX_MS_STATE,
    TRACE_ID_STATE,
    ApiError,
    outcomeUnknownError,
    requestHoldReachedBeforeSendError,
)
from lumecode.actgraph.runtime.v1.cluster_api.flow_adapter import (
    FlowAdapter,
    jobStatusName,
)
from lumecode.actgraph.runtime.v1.cluster_api.idempotency import (
    JOB_PIN_PATTERN,
    MAX_IDEMPOTENCY_KEY_BYTES,
    deriveJobPin,
    deriveMessageId,
    deriveTraceId,
)
from lumecode.actgraph.runtime.v1.cluster_api.inject_adapter import (
    ASYNCHRONOUS_JOB_TYPE,
    InjectAdapter,
    InjectedMessage,
)
from lumecode.actgraph.runtime.v1.cluster_api.sync_adapter import (
    SYNCHRONOUS_JOB_TYPE,
    SyncAdapter,
    SyncInvocation,
    deadlinePassedBeforeSend,
)
from lumecode.actgraph.runtime.v1.flow_server import flow_server_pb2
from lumecode.actgraph.runtime.v1.opnet import opnet_types_pb2

__all__ = [
    "CAPABILITY_TOKEN_HEADER",
    "JOB_PATH",
    "JOBS_PATH",
    "CANCEL_JOB_PATH",
    "DEFAULT_INVOKE_TIMEOUT_MS",
    "DELETE_JOB_PATH",
    "INJECT_APP_PATH",
    "INVOKE_APP_PATH",
    "START_JOB_PATH",
    "TIMEOUT_HEADER",
    "CancelJobBody",
    "InjectMessageBody",
    "InvokeBody",
    "JobArtifactBody",
    "StartJobBody",
    "SubmitJobBody",
    "async_callerTimeoutSeconds",
    "async_requireCapabilityToken",
    "buildInjectedMessage",
    "buildSubmitJobRequest",
    "buildSyncInvocation",
    "installJobRoutes",
]


class _JobIdConvertor(Convertor[str]):
    """A path segment up to `/` or `:`; whether it is a UUID (or an app id) is the route's check.

    Starlette's default `str` convertor runs to the next `/`, so
    `/v1/jobs/{id}:cancel` would also match `/v1/jobs/{job_id}`.
    """

    regex = "[^/:]+"

    def convert(self, value: str) -> str:
        return value

    def to_string(self, value: str) -> str:
        return value


register_url_convertor("job_id", _JobIdConvertor())
register_url_convertor("app_id", _JobIdConvertor())

JOBS_PATH = "/v1/jobs"
JOB_PATH = "/v1/jobs/{job_id:job_id}"
CANCEL_JOB_PATH = "/v1/jobs/{job_id:job_id}:cancel"
START_JOB_PATH = "/v1/jobs/{job_id:job_id}:start"
DELETE_JOB_PATH = "/v1/jobs/{job_id:job_id}:delete"
INJECT_APP_PATH = "/v1/apps/{app_id:app_id}:inject"
INVOKE_APP_PATH = "/v1/apps/{app_id:app_id}:invoke"

# `CAPABILITY_TOKEN_HEADER` (imported from `capability_gate.py`, re-exported
# here) carries the job capability token on `POST /v1/jobs` (design §10.1) and
# the reusable cluster capability on the protected routes (§10.2).
# `Authorization` is the customer's. The SDK spells the same name in
# `lumesof/_actgraph_sdk.py` (`_CAPABILITY_TOKEN_HEADER`); it cannot import
# this module across the externalization boundary.
#: The caller's deadline for a lifecycle route's Flow Server call (design §9).
TIMEOUT_HEADER = "X-Lumesof-Timeout-Ms"
#: Past this many digits the header is refused before `int` reads it.
_MAX_TIMEOUT_DIGITS = 12
#: The data-plane bodies' absolute bound, which only a keyed call can reach
#: (an unkeyed one stops at `MAX_UNKEYED_TIMEOUT_MS`): well past any real
#: value (over 31 years; past the year 33000), and small enough that the
#: deadline arithmetic stays a float. A larger value is 400.
_MAX_TIMEOUT_MS = 10**12
#: `app.state` attribute: the request ceiling in seconds (`installJobRoutes`).
REQUEST_HOLD_STATE = "request_hold_seconds"
#: The state a submission answers with: Flow Server's first status.
_SUBMITTED_STATE = "SUBMITTED"


class JobArtifactBody(BaseModel, extra="forbid"):
    """§9's "Submit by reference": a job stored in LORe, named by manifest digest.

    Flow Server checks the shape (a digest, never a tag) and has the cluster
    fetch it; unknown fields are refused here.
    """

    lore_instance: str
    job_name: str
    manifest_digest: str


class SubmitJobBody(BaseModel):
    """§9's submit body. Unknown fields are refused.

    Exactly one of `serialized_dag_base64` and `job_artifact` is set; an empty
    or whitespace-only `serialized_dag_base64` counts as absent. Both or
    neither is the gateway's own 400 `INVALID_ARGUMENT`, raised from the
    validator as an `ApiError` (pydantic passes any exception other than a
    `ValueError` through), so it is that message rather than a field error,
    and Flow Server is not called.
    """

    model_config = ConfigDict(extra="forbid")

    owner: str
    #: Required: the job's handle, unique among the cluster's active jobs
    #: (design §9, Inv. 13). Flow Server applies the same pattern.
    app_id: str = Field(pattern=r"^[A-Za-z0-9._-]{1,128}$")
    #: The job's bytes, standard base64 (by value).
    serialized_dag_base64: str | None = None
    #: The job in LORe (by reference), which the cluster fetches itself.
    job_artifact: JobArtifactBody | None = None

    @model_validator(mode="after")
    def _exactlyOneJob(self) -> SubmitJobBody:
        hasDag = bool(self.serialized_dag_base64 and self.serialized_dag_base64.strip())
        if hasDag == (self.job_artifact is not None):
            raise _invalidArgument(
                "exactly one of serialized_dag_base64 and job_artifact is required"
            )
        return self
    #: Operator name to an `OperatorInitArgs` in its proto JSON form.
    operator_init_args_overrides: dict[str, dict[str, Any]] = Field(default_factory=dict)
    #: A `StartupPolicy` in its proto JSON form.
    startup_policy: dict[str, Any] = Field(default_factory=dict)


class StartJobBody(BaseModel):
    """§9's start body, §9.2's debug hold. Unknown fields are refused."""

    model_config = ConfigDict(extra="forbid")

    #: Absent (or null): no hold beyond what `enable_debug` asks for. 0 holds
    #: a failed job's resources until `:delete`; N > 0 holds them N seconds.
    debug_hold_seconds: StrictInt | None = Field(default=None, ge=0)
    #: Alone, an indefinite hold (Flow Server's reading of an older client).
    enable_debug: StrictBool = False


class CancelJobBody(BaseModel):
    model_config = ConfigDict(extra="forbid")

    reason: str = ""


def _checkIdempotencyKey(value: str) -> str:
    """1 to `MAX_IDEMPOTENCY_KEY_BYTES` bytes of UTF-8; the refusal never echoes the key."""
    try:
        size = len(value.encode("utf-8"))
    except UnicodeEncodeError:
        # A lone surrogate (`"\ud800"` in the JSON) has no UTF-8 encoding.
        raise ValueError("idempotency_key must be valid UTF-8") from None
    if not 1 <= size <= MAX_IDEMPOTENCY_KEY_BYTES:
        raise ValueError(f"idempotency_key must be 1 to {MAX_IDEMPOTENCY_KEY_BYTES} bytes of UTF-8")
    return value


#: An optional caller-chosen key (design §9): a string of 1 to 256 bytes of
#: UTF-8, compared byte for byte. Anything else (empty, longer, not a string)
#: is 400 `INVALID_ARGUMENT` naming the field.
IdempotencyKey = Annotated[StrictStr, AfterValidator(_checkIdempotencyKey)]


def _checkJobPin(value: str) -> str:
    """32 lowercase hex characters; the refusal never echoes the value."""
    if not JOB_PIN_PATTERN.fullmatch(value):
        raise ValueError("expected_job_pin must be 32 lowercase hex characters")
    return value


#: The opaque job pin a keyed invoke's 202 carried (design §11).
ExpectedJobPin = Annotated[StrictStr, AfterValidator(_checkJobPin)]


class InjectMessageBody(BaseModel):
    """§9's async inject body, invoke's fields with no context or trace field.

    Unknown fields (a `trace_id` among them) are refused.
    """

    model_config = ConfigDict(extra="forbid")

    #: The payload bytes, standard base64; an empty payload is allowed.
    payload_base64: str
    payload_type_url: str = Field(min_length=1, max_length=512)
    payload_serialization_format: Literal["PROTO", "JSON", "CUSTOM"] = "PROTO"
    #: The call's timeout, the only deadline a caller sends: absolute
    #: deadlines would depend on the caller's clock (design §9). Absent (or
    #: null), the message has no deadline (the pre-gateway inject had none),
    #: keyed or not, and the request ends at the ceiling. Without a key, at
    #: most `MAX_UNKEYED_TIMEOUT_MS` (`buildInjectedMessage` refuses more);
    #: the `le=` bound is a keyed call's sanity bound that keeps the deadline
    #: arithmetic finite.
    timeout_ms: StrictInt | None = Field(default=None, ge=1, le=_MAX_TIMEOUT_MS)
    #: Absent (or null): the message gets a random id. Given: its id is
    #: derived from the key and the job the app resolves to (design §12), so
    #: a repeat to the same job is stored once and answered 200 again.
    idempotency_key: IdempotencyKey | None = None


#: An invoke's timeout when its body gives no `timeout_ms` (design §9). An
#: inject without one has no deadline.
DEFAULT_INVOKE_TIMEOUT_MS = 60000


class InvokeBody(BaseModel):
    """§9's sync invoke body. Unknown fields are refused."""

    model_config = ConfigDict(extra="forbid")

    #: The payload bytes, standard base64; an empty payload is allowed.
    payload_base64: str
    payload_type_url: str = Field(min_length=1, max_length=512)
    payload_serialization_format: Literal["PROTO", "JSON", "CUSTOM"] = "PROTO"
    #: The call's timeout, the only deadline a caller sends: absolute
    #: deadlines would depend on the caller's clock (design §9). Absent (or
    #: null), `DEFAULT_INVOKE_TIMEOUT_MS`. Without a key, at most
    #: `MAX_UNKEYED_TIMEOUT_MS` (`buildSyncInvocation` refuses more); the
    #: `le=` bound is a keyed call's sanity bound that keeps the deadline
    #: arithmetic finite.
    timeout_ms: StrictInt | None = Field(default=None, ge=1, le=_MAX_TIMEOUT_MS)
    #: Absent (or null): the call's ids are random. Given: the scatter's master
    #: id and the trace id are derived from the key and the job the app
    #: resolves to, and every repeat gets the first call's reply (design §9,
    #: §11).
    idempotency_key: IdempotencyKey | None = None
    #: Only with `idempotency_key`: the `job_pin` a 202 `CALL_IN_PROGRESS`
    #: carried. A resend whose app no longer resolves to that started job is
    #: sent nowhere and answered 504 `OUTCOME_UNKNOWN` (design §11). Without a
    #: key, 400.
    expected_job_pin: ExpectedJobPin | None = None

    @model_validator(mode="after")
    def _expectedJobPinNeedsAKey(self) -> InvokeBody:
        if self.expected_job_pin is not None and self.idempotency_key is None:
            raise _invalidArgument("expected_job_pin requires an idempotency_key")
        return self


def _invalidArgument(message: str) -> ApiError:
    return ApiError(code="INVALID_ARGUMENT", message=message, http_status=400, retryable=False)


#: What a data-plane call may fail with, nothing sent, when the app's job may
#: have changed: retried once on a fresh resolution when the failed call used a
#: cached one. Not inject's `UNAVAILABLE`: OpNet may have accepted a message
#: whose connection was lost mid-call.
_INJECT_RETRY_ON = frozenset({"FAILED_PRECONDITION", "NOT_FOUND"})
#: The sync adapter answers an unkeyed invoke `UNAVAILABLE` only for a call it
#: never sent.
_INVOKE_RETRY_ON = frozenset({"FAILED_PRECONDITION", "NOT_FOUND", "UNAVAILABLE"})
#: Not `UNAVAILABLE` for a keyed invoke: its 503 may follow a scatter that
#: committed, and a fresh resolution may name a job that replaced the app's,
#: where the resend would be a new call. The 503 goes to the client, which
#: decides: resending the same key and deadline to the same job is safe; if
#: the app's job has been replaced, a resend is a new call on the new job.
_KEYED_INVOKE_RETRY_ON = frozenset({"FAILED_PRECONDITION", "NOT_FOUND"})
#: A keyed resend whose `expected_job_pin` is not the app's started job (design §11).
_JOB_CHANGED_MESSAGE = (
    "the app's job changed while this keyed call was running; its outcome on the "
    "earlier job is not known and it was not sent again"
)
_NOT_RUNNING_ASYNC = "job is not a running asynchronous job"
_NOT_RUNNING_SYNC = "job is not a running synchronous job"

_T = TypeVar("_T")


def _injectDeadlinePassed(*, keyed: bool) -> ApiError:
    """Not retryable for a keyed inject: the client's window for the key has
    closed, and only the client can decide to open a new one (design §9)."""
    return ApiError(
        code="DEADLINE_EXCEEDED",
        message="the deadline passed before the message was sent",
        http_status=504,
        retryable=not keyed,
    )


def _parseAppId(raw: str) -> str:
    """The path's app id; `INVALID_ARGUMENT` unless it matches the submit pattern."""
    if not APP_ID_PATTERN.fullmatch(raw):
        raise _invalidArgument("app_id must be 1 to 128 characters from [A-Za-z0-9._-]")
    return raw


def _refuseUnkeyedTimeoutPastTheCeiling(timeoutMs: int | None, idempotencyKey: str | None) -> None:
    """`INVALID_ARGUMENT` for an unkeyed `timeout_ms` above `MAX_UNKEYED_TIMEOUT_MS` (design §9)."""
    if idempotencyKey is None and timeoutMs is not None and timeoutMs > MAX_UNKEYED_TIMEOUT_MS:
        raise _invalidArgument(UNKEYED_TIMEOUT_REFUSAL)


@dataclasses.dataclass(frozen=True)
class _Arrival:
    """A data-plane request's bounds, measured from its arrival on this gateway's clock (design §9).

    `deadlineMs` is arrival plus `timeout_ms` in unix ms, 0 with no
    `timeout_ms` (an inject that gave none); `holdMs` is arrival plus the
    ceiling; `loopBound` is the earlier of the two on the loop's clock.
    """

    deadlineMs: int
    holdMs: int
    loopBound: float

    def beforeSendError(self, *, keyed: bool, deadlineError: Callable[[], ApiError]) -> ApiError:
        """The refusal when the wait for the app's resolution ended: nothing was sent.

        `deadlineError()` when the caller's deadline has passed or is the
        earlier bound; the ceiling's otherwise.
        """
        if self.deadlineMs > 0 and (
            self.deadlineMs <= self.holdMs or self.deadlineMs <= int(time.time() * 1000)
        ):
            return deadlineError()
        return requestHoldReachedBeforeSendError(keyed=keyed)


def _arrival(request: Request, timeoutMs: int | None) -> _Arrival:
    """The request's bounds from the arrival `RequestContextMiddleware` recorded.

    That arrival precedes the body's receipt and parsing, so both count
    against the ceiling and the deadline. The routes always run under the
    middleware: an arrival missing is a programming error, raised.
    """
    arrivalMs = getattr(request.state, REQUEST_ARRIVAL_UNIX_MS_STATE, None)
    if not isinstance(arrivalMs, int):
        raise RuntimeError(
            "the request has no recorded arrival: RequestContextMiddleware is missing"
        )
    nowMs = int(time.time() * 1000)
    holdMs = arrivalMs + int(_requestHoldSeconds(request) * 1000)
    deadlineMs = 0 if timeoutMs is None else arrivalMs + timeoutMs
    boundMs = holdMs if deadlineMs == 0 else min(deadlineMs, holdMs)
    return _Arrival(
        deadlineMs=deadlineMs,
        holdMs=holdMs,
        loopBound=asyncio.get_running_loop().time() + (boundMs - nowMs) / 1000.0,
    )


async def async_requireCapabilityToken(request: Request) -> str:
    """The job capability token from `X-Lumesof-Capability-Token`, or `UNAUTHENTICATED`.

    Header names are case-insensitive (Starlette's `Headers`). `Authorization`
    is never read: a token sent only there is refused.
    """
    token = request.headers.get(CAPABILITY_TOKEN_HEADER, "").strip()
    if not token:
        raise ApiError(
            code="UNAUTHENTICATED",
            message=f"a job capability token is required in the {CAPABILITY_TOKEN_HEADER} header",
            http_status=401,
            retryable=False,
        )
    return token


def _requestHoldSeconds(request: Request) -> float:
    return float(getattr(request.app.state, REQUEST_HOLD_STATE, REQUEST_HOLD_SECONDS))


async def async_callerTimeoutSeconds(request: Request) -> float:
    """`X-Lumesof-Timeout-Ms` in seconds, never past the request ceiling.

    Absent, the ceiling (`REQUEST_HOLD_SECONDS`): the route answers at it as
    at an expiring header. `INVALID_ARGUMENT` for anything but a positive
    integer of at most `MAX_UNKEYED_TIMEOUT_MS`.
    """
    holdSeconds = _requestHoldSeconds(request)
    raw = request.headers.get(TIMEOUT_HEADER)
    if raw is None:
        return holdSeconds
    text = raw.strip()
    # ASCII digits only: `int` would also take "+5", "5_000" or other scripts'
    # digits. At most 12 (over 31 years): a longer value would make `int` or
    # the division raise rather than be refused.
    if (
        not (text.isascii() and text.isdigit())
        or len(text) > _MAX_TIMEOUT_DIGITS
        or int(text) <= 0
    ):
        raise _invalidArgument(f"{TIMEOUT_HEADER} must be a positive integer of milliseconds")
    if int(text) > MAX_UNKEYED_TIMEOUT_MS:
        raise _invalidArgument(
            f"{TIMEOUT_HEADER} must be at most {MAX_UNKEYED_TIMEOUT_MS}: "
            "a request is held at most 90 s"
        )
    return min(int(text) / 1000.0, holdSeconds)


def _parseJobId(request: Request, raw: str) -> uuid.UUID:
    try:
        jobId = uuid.UUID(raw)
    except ValueError:
        raise _invalidArgument("job_id must be a UUID") from None
    setattr(request.state, JOB_ID_STATE, str(jobId))
    return jobId


def buildSubmitJobRequest(body: SubmitJobBody, token: str) -> flow_server_pb2.SubmitJobRequest:
    """The `SubmitJobRequest` for `body`, without a cluster (the adapter sets it).

    Refusals name the field, never its value.
    """
    request = flow_server_pb2.SubmitJobRequest(
        owner=body.owner,
        app_id=body.app_id,
        capability_token=token,
    )
    # The validator admitted exactly one; an empty `serialized_dag_base64`
    # beside a reference is absent, so the reference is what is sent.
    if body.job_artifact is not None:
        request.job_artifact.CopyFrom(
            flow_server_pb2.JobArtifactRef(
                lore_instance=body.job_artifact.lore_instance,
                job_name=body.job_artifact.job_name,
                manifest_digest=body.job_artifact.manifest_digest,
            )
        )
    else:
        try:
            request.serialized_dag = base64.b64decode(body.serialized_dag_base64, validate=True)
        except (binascii.Error, ValueError):
            raise _invalidArgument("serialized_dag_base64 is not valid base64") from None
    for operatorName, initArgs in body.operator_init_args_overrides.items():
        try:
            json_format.ParseDict(initArgs, request.operator_init_args_overrides[operatorName])
        except (json_format.ParseError, TypeError, ValueError, AttributeError):
            raise _invalidArgument(
                "operator_init_args_overrides values must be OperatorInitArgs objects"
            ) from None
    if body.startup_policy:
        try:
            json_format.ParseDict(body.startup_policy, request.startup_policy)
        except (json_format.ParseError, TypeError, ValueError, AttributeError):
            raise _invalidArgument("startup_policy is not a valid StartupPolicy") from None
    return request


def _decodePayload(payloadBase64: str) -> bytes:
    """`payload_base64` decoded; `INVALID_ARGUMENT` when not base64.

    Its size is bounded by the request body limit alone (design §9).
    """
    try:
        return base64.b64decode(payloadBase64, validate=True)
    except (binascii.Error, ValueError):
        raise _invalidArgument("payload_base64 is not valid base64") from None


def buildInjectedMessage(body: InjectMessageBody) -> InjectedMessage:
    """The message `body` describes; refusals name the field, never its value.

    Its `timeout_ms` is the body's; absent, the message has no deadline,
    keyed or not. The route turns a given one into the absolute
    `deadline_unix_ms`, measured from the request's arrival. An unkeyed one above
    `MAX_UNKEYED_TIMEOUT_MS` is refused.
    """
    _refuseUnkeyedTimeoutPastTheCeiling(body.timeout_ms, body.idempotency_key)
    if not body.payload_type_url.strip():
        raise _invalidArgument("payload_type_url must not be blank")
    payload = _decodePayload(body.payload_base64)
    return InjectedMessage(
        payload=payload,
        payload_type_url=body.payload_type_url,
        payload_serialization_format=body.payload_serialization_format,
        trace_id=str(uuid.uuid4()),
        # Once per HTTP request, before the route's resolve-and-retry loop: a
        # retry on a fresh resolution resends this same id (design §12). With
        # a key the adapter derives the id per resolved job instead.
        message_id=str(uuid.uuid4()),
        idempotency_key=body.idempotency_key,
        timeout_ms=body.timeout_ms,
    )


def buildSyncInvocation(body: InvokeBody) -> SyncInvocation:
    """The invocation `body` describes; refusals name the field, never its value.

    Its `timeout_ms` is the body's, or `DEFAULT_INVOKE_TIMEOUT_MS`; the route
    turns it into the absolute `deadline_unix_ms`, measured from the request's
    arrival. An unkeyed one above `MAX_UNKEYED_TIMEOUT_MS` is refused.
    """
    _refuseUnkeyedTimeoutPastTheCeiling(body.timeout_ms, body.idempotency_key)
    if not body.payload_type_url.strip():
        raise _invalidArgument("payload_type_url must not be blank")
    payload = _decodePayload(body.payload_base64)
    return SyncInvocation(
        payload=payload,
        payload_type_url=body.payload_type_url,
        payload_serialization_format=body.payload_serialization_format,
        deadline_unix_ms=0,
        timeout_ms=DEFAULT_INVOKE_TIMEOUT_MS if body.timeout_ms is None else body.timeout_ms,
        idempotency_key=body.idempotency_key,
    )


def _serializationFormatName(value: int) -> str:
    """`value`'s `OpNetPayloadType.SerializationFormat` name; a value this
    gateway's proto does not know is answered unspecified, never a number."""
    formats = opnet_types_pb2.OpNetPayloadType.SerializationFormat
    try:
        return formats.Name(value)
    except ValueError:
        return formats.Name(opnet_types_pb2.OpNetPayloadType.SERIALIZATION_FORMAT_UNSPECIFIED)


def _timestamp(message: Any, field: str) -> str | None:
    if not message.HasField(field):
        return None
    value: Timestamp = getattr(message, field)
    return value.ToJsonString()


def _renderJob(job: flow_server_pb2.ActiveJob) -> dict[str, Any]:
    # `controller_id`, `substrate` and `injector_link_ref` are deliberately
    # absent: internal topology does not cross the boundary.
    return {
        "job_id": job.job_id,
        "status": jobStatusName(job.status),
        "owner": job.owner,
        "app_id": job.app_id,
        "job_type": job.job_type,
        "created_at": _timestamp(job, "created_at"),
        "updated_at": _timestamp(job, "updated_at"),
    }


def installJobRoutes(
    app: FastAPI,
    adapter: FlowAdapter,
    injectAdapter: InjectAdapter,
    syncAdapter: SyncAdapter,
    resolver: AppResolver,
    gate: CapabilityGate,
    *,
    requestHoldSeconds: float = REQUEST_HOLD_SECONDS,
) -> None:
    if not requestHoldSeconds > 0:
        raise ValueError("requestHoldSeconds must be above 0")
    # Read by `async_callerTimeoutSeconds` and the data-plane routes.
    setattr(app.state, REQUEST_HOLD_STATE, requestHoldSeconds)
    # Design §10.2: list and get need `jobs.read`; start, cancel and delete
    # `jobs.cancel`. Each runs before the route reads its path, body or Flow
    # Server, and is open on a `fake` cluster.
    requireRead = [Depends(gate.requireAction(JOBS_READ))]
    requireCancel = [Depends(gate.requireAction(JOBS_CANCEL))]

    @app.post(JOBS_PATH)
    async def async_submitJob(
        request: Request,
        body: SubmitJobBody,
        token: str = Depends(async_requireCapabilityToken),
        timeoutSeconds: float = Depends(async_callerTimeoutSeconds),
    ) -> JSONResponse:
        response = await adapter.async_submitJob(
            buildSubmitJobRequest(body, token), timeoutSeconds=timeoutSeconds
        )
        setattr(request.state, JOB_ID_STATE, response.job_id)
        return JSONResponse(
            status_code=200, content={"job_id": response.job_id, "state": _SUBMITTED_STATE}
        )

    @app.post(START_JOB_PATH, dependencies=requireCancel)
    async def async_startJob(
        request: Request,
        job_id: str,
        body: StartJobBody | None = None,
        timeoutSeconds: float = Depends(async_callerTimeoutSeconds),
    ) -> JSONResponse:
        jobId = _parseJobId(request, job_id)
        start = body if body is not None else StartJobBody()
        response = await adapter.async_startJob(
            jobId,
            debugHoldSeconds=start.debug_hold_seconds,
            enableDebug=start.enable_debug,
            timeoutSeconds=timeoutSeconds,
        )
        return JSONResponse(status_code=200, content={"job_id": response.job_id or str(jobId)})

    @app.get(JOBS_PATH, dependencies=requireRead)
    async def async_listJobs(
        include_terminal: bool = False,
        timeoutSeconds: float = Depends(async_callerTimeoutSeconds),
    ) -> JSONResponse:
        response = await adapter.async_listJobs(
            includeTerminal=include_terminal, timeoutSeconds=timeoutSeconds
        )
        return JSONResponse(
            status_code=200, content={"jobs": [_renderJob(job) for job in response.jobs]}
        )

    @app.get(JOB_PATH, dependencies=requireRead)
    async def async_getJob(
        request: Request,
        job_id: str,
        timeoutSeconds: float = Depends(async_callerTimeoutSeconds),
    ) -> JSONResponse:
        jobId = _parseJobId(request, job_id)
        response = await adapter.async_getJobStatus(jobId, timeoutSeconds=timeoutSeconds)
        return JSONResponse(
            status_code=200,
            content={
                "job_id": response.job_id or str(jobId),
                "status": jobStatusName(response.status),
                "message": response.message,
                "updated_at": _timestamp(response, "updated_at"),
            },
        )

    @app.post(CANCEL_JOB_PATH, dependencies=requireCancel)
    async def async_cancelJob(
        request: Request,
        job_id: str,
        body: CancelJobBody | None = None,
        timeoutSeconds: float = Depends(async_callerTimeoutSeconds),
    ) -> JSONResponse:
        jobId = _parseJobId(request, job_id)
        response = await adapter.async_cancelJob(
            jobId, reason=body.reason if body is not None else "", timeoutSeconds=timeoutSeconds
        )
        return JSONResponse(status_code=200, content={"job_id": response.job_id or str(jobId)})

    @app.post(DELETE_JOB_PATH, dependencies=requireCancel)
    async def async_deleteJob(
        request: Request,
        job_id: str,
        timeoutSeconds: float = Depends(async_callerTimeoutSeconds),
    ) -> JSONResponse:
        jobId = _parseJobId(request, job_id)
        response = await adapter.async_deleteJob(jobId, timeoutSeconds=timeoutSeconds)
        return JSONResponse(status_code=200, content={"job_id": response.job_id or str(jobId)})

    async def _async_onActiveJob(
        request: Request,
        appId: str,
        call: Callable[[ResolvedJob], Awaitable[_T]],
        **kwargs: Any,
    ) -> _T:
        async def async_callRecorded(job: ResolvedJob) -> _T:
            # For the access record only: the data plane's answers never name
            # the job (a keyed invoke's 202 carries only its opaque pin).
            setattr(request.state, JOB_ID_STATE, str(job.job_id))
            return await call(job)

        return await resolver.async_callForActiveJob(appId, async_callRecorded, **kwargs)

    # Open (design §9: "Open, or configured customer JWT"); no credential is read.
    @app.post(INJECT_APP_PATH)
    async def async_injectMessage(
        request: Request, app_id: str, body: InjectMessageBody
    ) -> JSONResponse:
        appId = _parseAppId(app_id)
        message = buildInjectedMessage(body)
        # The request's own random trace, so a refused request still logs one.
        # On a 200 the record's trace becomes the one the message was sent
        # with (a keyed inject's derived one); a refusal or an unknown outcome
        # keeps the request's own trace.
        setattr(request.state, TRACE_ID_STATE, message.trace_id)
        keyed = message.idempotency_key is not None
        # The deadline and the ceiling, from the request's arrival: a retry on
        # a fresh resolution keeps both.
        arrival = _arrival(request, message.timeout_ms)
        deadlineError = functools.partial(
            arrival.beforeSendError,
            keyed=keyed,
            deadlineError=functools.partial(_injectDeadlinePassed, keyed=keyed),
        )
        message = dataclasses.replace(message, deadline_unix_ms=arrival.deadlineMs)

        async def async_send(job: ResolvedJob) -> str:
            return await injectAdapter.async_inject(job, message, holdUnixMs=arrival.holdMs)

        traceId = await _async_onActiveJob(
            request,
            appId,
            async_send,
            jobType=ASYNCHRONOUS_JOB_TYPE,
            wrongTypeMessage=_NOT_RUNNING_ASYNC,
            retryOn=_INJECT_RETRY_ON,
            loopDeadline=arrival.loopBound,
            deadlineError=deadlineError,
        )
        setattr(request.state, TRACE_ID_STATE, traceId)
        return JSONResponse(status_code=200, content={"accepted": True, "trace_id": traceId})

    # Open (design §9: "Open, or configured customer JWT"); no credential is read.
    @app.post(INVOKE_APP_PATH)
    async def async_invokeJob(request: Request, app_id: str, body: InvokeBody) -> JSONResponse:
        appId = _parseAppId(app_id)
        invocation = buildSyncInvocation(body)
        keyed = invocation.idempotency_key is not None
        # The deadline and the ceiling, from the request's arrival: a retry on
        # a fresh resolution keeps both.
        arrival = _arrival(request, invocation.timeout_ms)
        expectedJobPin = body.expected_job_pin
        pinKwargs: dict[str, Any] = {}
        if expectedJobPin is not None:
            # A resend after a 202: only the started job the pin names may get
            # it; sending it to another job of the app would run the call a
            # second time (design §11). `app_resolver.py` answers 504 then,
            # nothing sent, never retried on a fresh resolution.
            pinKwargs = {
                "matchesPin": lambda job: (
                    deriveJobPin(clusterId=job.cluster_id, jobId=str(job.job_id))
                    == expectedJobPin
                ),
                "pinMissedError": functools.partial(outcomeUnknownError, _JOB_CHANGED_MESSAGE),
            }
        deadlineError = functools.partial(
            arrival.beforeSendError,
            keyed=keyed,
            deadlineError=functools.partial(deadlinePassedBeforeSend, keyed=keyed),
        )
        invocation = dataclasses.replace(invocation, deadline_unix_ms=arrival.deadlineMs)

        async def async_call(job: ResolvedJob):
            # Derived per resolved job: a retry on a fresh resolution that
            # reaches a new job of the app is a new call (design §11).
            if invocation.idempotency_key is None:
                return await syncAdapter.async_invoke(
                    job.job_id, invocation, holdUnixMs=arrival.holdMs
                )
            ids = {
                "clusterId": job.cluster_id,
                "jobId": str(job.job_id),
                "idempotencyKey": invocation.idempotency_key,
            }
            return await syncAdapter.async_invoke(
                job.job_id,
                invocation,
                holdUnixMs=arrival.holdMs,
                masterMessageId=deriveMessageId(**ids),
                traceId=deriveTraceId(**ids),
                jobPin=deriveJobPin(clusterId=job.cluster_id, jobId=str(job.job_id)),
            )

        reply = await _async_onActiveJob(
            request,
            appId,
            async_call,
            jobType=SYNCHRONOUS_JOB_TYPE,
            wrongTypeMessage=_NOT_RUNNING_SYNC,
            retryOn=(
                _INVOKE_RETRY_ON if invocation.idempotency_key is None else _KEYED_INVOKE_RETRY_ON
            ),
            loopDeadline=arrival.loopBound,
            deadlineError=deadlineError,
            **pinKwargs,
        )
        return JSONResponse(
            status_code=200,
            content={
                "payload_base64": base64.b64encode(reply.payload).decode("ascii"),
                "payload_type_url": reply.payloadTypeUrl,
                "payload_serialization_format": _serializationFormatName(
                    reply.payloadSerializationFormat
                ),
            },
        )
