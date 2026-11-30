"""The caller's deadline for an invoke or an inject (managed cluster API boundary design §9).

A caller sends only `timeout_ms` (an absolute deadline would depend on the
caller's clock); the route turns it into an absolute deadline on arrival, on
the gateway's clock, and hands that on as the call's internal
`deadline_unix_ms`. The adapters compute the deadline they enforce here from
those internal fields, the same way.

`SHARED_READ_SECONDS` is the gateway's own bound on work several callers share
(a sync session's creation, an inject's metadata read): never a caller's
deadline, so one caller's short or absent deadline neither fails that work for
the others nor leaves it unbounded.

`REQUEST_HOLD_SECONDS` is the request ceiling (design §9, Inv. 12): the gateway
holds one HTTP request at most that long from its arrival, whatever its
deadline. `MAX_UNKEYED_TIMEOUT_MS` is the same ceiling as the largest
`timeout_ms` an unkeyed invoke or inject, and the largest
`X-Lumesof-Timeout-Ms` a lifecycle route, accepts; a keyed call's `timeout_ms`
is its deadline and replay window and is not capped. The SDK keeps its own
copy of 90 000 ms: it cannot import the gateway.
"""

from __future__ import annotations

__all__ = [
    "MAX_UNKEYED_TIMEOUT_MS",
    "REQUEST_HOLD_SECONDS",
    "SHARED_READ_SECONDS",
    "UNKEYED_TIMEOUT_REFUSAL",
    "callerDeadlineMs",
]

#: How long a read or creation that several callers share may take. Each
#: caller waits for it under its own deadline only.
SHARED_READ_SECONDS = 30.0
#: The longest the gateway holds one HTTP request, from its arrival: under the
#: roughly 100 s read timeout of a Cloudflare proxy in front of the origin
#: (design §9 "Request ceiling", §22).
REQUEST_HOLD_SECONDS = 90.0
#: The largest `timeout_ms` without an `idempotency_key`, and the largest
#: `X-Lumesof-Timeout-Ms`: the ceiling in milliseconds.
MAX_UNKEYED_TIMEOUT_MS = 90_000
#: The refusal of an unkeyed `timeout_ms` above `MAX_UNKEYED_TIMEOUT_MS`.
UNKEYED_TIMEOUT_REFUSAL = (
    f"timeout_ms above {MAX_UNKEYED_TIMEOUT_MS} needs an idempotency_key: "
    "a request is held at most 90 s"
)


def callerDeadlineMs(*, nowMs: int, deadlineUnixMs: int, timeoutMs: int | None) -> int | None:
    """The call's absolute deadline in unix milliseconds, or None for no bound.

    The earlier of `deadlineUnixMs` (when above 0) and `nowMs + timeoutMs`
    (when `timeoutMs` is given); None when neither is.
    """
    deadlines = []
    if timeoutMs is not None:
        deadlines.append(nowMs + timeoutMs)
    if deadlineUnixMs > 0:
        deadlines.append(deadlineUnixMs)
    return min(deadlines) if deadlines else None
