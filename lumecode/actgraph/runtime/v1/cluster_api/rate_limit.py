"""The origin listener's per-source-IP request rate limit (managed cluster API boundary design §9).

A public origin faces the internet with no DDoS shield until phase 2 (§16).
Beside the gateway's other caps (the request body, invokes in flight, sync
sessions), every request that arrived on the origin listener (`ORIGIN_STATE`
set in its scope state by `cluster_api_main`) takes one token from its source
IP's bucket: `ratePerSecond` tokens a second refill it, up to `burst`. A
request finding the bucket empty is answered 429 `RESOURCE_EXHAUSTED`,
retryable, with `Retry-After` in whole seconds (at least 1), before routing
and before its body is read. Requests on the in-cluster listener are never
limited.

The source IP is the ASGI `client` host: the TCP peer. The origin listener
reads no `X-Forwarded-For` (`proxy_headers=False`): there is no proxy in
front of it, and `cluster-api-origin`'s `externalTrafficPolicy: Local` keeps
the client's address through the load balancer. A request with no `client`
(a UDS listener) shares one bucket.

The buckets are bounded: at most `maxSources` IPs, least recently seen first
out. An evicted bucket would have refilled anyway once idle, so a returning
source starts full, as it would have after waiting.

`OriginRateLimitMiddleware` runs inside `RequestContextMiddleware`
(`createApp`), so the 429 carries `X-Request-Id`, its access record and, when
CORS is on, the CORS headers; it renders the error envelope itself and sets
`ERROR_CODE_STATE`. A CORS preflight is answered by `CORSMiddleware`, outside
it, and never limited.
"""

from __future__ import annotations

from collections import OrderedDict
from collections.abc import Callable
from dataclasses import dataclass
import math
import time

from starlette.responses import JSONResponse
from starlette.types import ASGIApp, Receive, Scope, Send

from lumecode.actgraph.runtime.v1.cluster_api.errors import (
    ERROR_CODE_STATE,
    REQUEST_ID_STATE,
    renderErrorEnvelope,
)
from lumecode.actgraph.runtime.v1.cluster_api.request_context import ORIGIN_STATE

__all__ = [
    "DEFAULT_MAX_SOURCES",
    "RATE_LIMITED_CODE",
    "OriginRateLimitMiddleware",
    "PerSourceRateLimiter",
]

#: How many source IPs keep a bucket at once.
DEFAULT_MAX_SOURCES = 65_536
RATE_LIMITED_CODE = "RESOURCE_EXHAUSTED"
_RATE_LIMITED_MESSAGE = "too many requests from this address"


@dataclass
class _Bucket:
    tokens: float
    updatedAt: float


class PerSourceRateLimiter:
    """A token bucket per source, `ratePerSecond` refill up to `burst`, LRU-bounded.

    `clock` is monotonic seconds, injected so tests control time.
    """

    def __init__(
        self,
        *,
        ratePerSecond: float,
        burst: int,
        maxSources: int = DEFAULT_MAX_SOURCES,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        if not (math.isfinite(ratePerSecond) and ratePerSecond > 0):
            raise ValueError("ratePerSecond must be a finite number above 0")
        if burst < 1:
            raise ValueError("burst must be at least 1")
        if maxSources < 1:
            raise ValueError("maxSources must be at least 1")
        self._rate = float(ratePerSecond)
        self._burst = float(burst)
        self._maxSources = maxSources
        self._clock = clock
        self._buckets: OrderedDict[str, _Bucket] = OrderedDict()

    def sourceCount(self) -> int:
        return len(self._buckets)

    def tryAcquire(self, source: str) -> int:
        """0 when `source` may send now (a token is taken), else the whole seconds to wait (>= 1)."""
        now = self._clock()
        bucket = self._buckets.get(source)
        if bucket is None:
            bucket = _Bucket(tokens=self._burst, updatedAt=now)
            self._buckets[source] = bucket
            while len(self._buckets) > self._maxSources:
                self._buckets.popitem(last=False)
        else:
            self._buckets.move_to_end(source)
            elapsed = max(now - bucket.updatedAt, 0.0)
            bucket.tokens = min(self._burst, bucket.tokens + elapsed * self._rate)
            bucket.updatedAt = now
        if bucket.tokens >= 1.0:
            bucket.tokens -= 1.0
            return 0
        return max(math.ceil((1.0 - bucket.tokens) / self._rate), 1)


class OriginRateLimitMiddleware:
    """Answers an origin request over its source's rate 429 `RESOURCE_EXHAUSTED` with `Retry-After`.

    `limiter` None (a rate of 0) limits nothing.
    """

    def __init__(self, app: ASGIApp, *, limiter: PerSourceRateLimiter | None) -> None:
        self.app = app
        self._limiter = limiter

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        state = scope.get("state") or {}
        if (
            self._limiter is None
            or scope["type"] != "http"
            or state.get(ORIGIN_STATE) is not True
        ):
            await self.app(scope, receive, send)
            return
        client = scope.get("client")
        source = str(client[0]) if client else ""
        retryAfter = self._limiter.tryAcquire(source)
        if retryAfter == 0:
            await self.app(scope, receive, send)
            return
        state[ERROR_CODE_STATE] = RATE_LIMITED_CODE
        response = JSONResponse(
            status_code=429,
            content=renderErrorEnvelope(
                code=RATE_LIMITED_CODE,
                message=_RATE_LIMITED_MESSAGE,
                request_id=str(state.get(REQUEST_ID_STATE, "")),
                retryable=True,
            ),
            headers={"Retry-After": str(retryAfter)},
        )
        await response(scope, receive, send)
