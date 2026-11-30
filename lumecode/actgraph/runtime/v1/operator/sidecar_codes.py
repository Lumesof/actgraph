"""The google.rpc codes in a sidecar answer that report infrastructure, not an outcome.

The operator's Promise and KV calls go through the sidecar, which forwards
them over one substrate stream and puts any failure in the answer's `error`.
Some codes there say the stream or the sidecar failed, never what the Promise
or KV operation decided: retrying the delivery is the remedy (ActGraph
dataflow model section 7.4), so a service handler or task that lets one escape
nacks its delivery instead of failing its call.
"""

from __future__ import annotations

GOOGLE_RPC_CODE_CANCELLED = 1
GOOGLE_RPC_CODE_UNKNOWN = 2
GOOGLE_RPC_CODE_DEADLINE_EXCEEDED = 4
GOOGLE_RPC_CODE_ABORTED = 10
GOOGLE_RPC_CODE_INTERNAL = 13
GOOGLE_RPC_CODE_UNAVAILABLE = 14

# The same set the sidecar retries a Promise result on
# (`SidecarRuntime::_isRetryablePromiseFailure`, less RESOURCE_EXHAUSTED, a
# quota the operator handles itself):
# - CANCELLED, UNKNOWN, ABORTED: only the gRPC transport between sidecar and
#   substrate produces them ("multiplexed stream finished: CANCELLED"), or the
#   sidecar closing its session; the substrate's result codes include none.
# - DEADLINE_EXCEEDED: a data-plane call that timed out. The substrate answers
#   it only for an expired gather child, never for a Promise or KV operation.
# - UNAVAILABLE: no leader, a lost quorum, or the substrate unreachable.
# - INTERNAL: a stream that finished INTERNAL, a substrate result code the
#   sidecar folds into INTERNAL (`resultCodeFromStatusCode`), a braft error, or
#   an exception in the sidecar's handler. An INTERNAL that repeats on every
#   attempt is redelivered until the substrate's attempt cap drops the
#   delivery, which fails its call or task as DROPPED.
# A call whose outcome is cancelled or deadlocked is not one of these: it
# arrives as the root's node state and outcome, not as an answer's error.
SIDECAR_TRANSPORT_CODES = frozenset(
    {
        GOOGLE_RPC_CODE_CANCELLED,
        GOOGLE_RPC_CODE_UNKNOWN,
        GOOGLE_RPC_CODE_DEADLINE_EXCEEDED,
        GOOGLE_RPC_CODE_ABORTED,
        GOOGLE_RPC_CODE_INTERNAL,
        GOOGLE_RPC_CODE_UNAVAILABLE,
    }
)
