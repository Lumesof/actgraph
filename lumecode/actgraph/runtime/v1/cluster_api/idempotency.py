"""A caller's idempotency key to a message id and a trace id (managed cluster API boundary design §9, §11, §12).

`POST /v1/apps/{app_id}:inject` and `:invoke` take an optional
`idempotency_key`. The gateway turns it into the id the substrate deduplicates
by: an inject's `message_id`, an invoke's master `message_id`. The id is

    sha256(cluster_id ‖ job_id ‖ idempotency_key)[:16]

formatted as 8-4-4-4-12 lowercase hex, where `cluster_id` and `job_id` are
their canonical 36-character UUID strings (fixed length, so the concatenation
is unambiguous) and the key is its UTF-8 bytes. No version or variant bits are
set: braft checks only the shape (`validateUuidField`). `job_id` is the job the
app resolves to when the call is sent, so the same key on a new job of the same
app is a new message.

A keyed call's trace id (an inject's, and an invoke's master trace) is derived
the same way from the same inputs behind the ASCII tag `trace:`,

    sha256("trace:" ‖ cluster_id ‖ job_id ‖ idempotency_key)[:16]

so every repeat names the first call's trace; the tag keeps the trace id
distinct from the message id. An unkeyed call keeps a random trace id.

A keyed invoke's job pin (design §11) names the job its call runs on without
revealing the job id, which only the capability-gated routes reveal (§9):

    sha256("job-pin:" ‖ cluster_id ‖ job_id)[:16]

as 32 lowercase hex characters. The 202 `CALL_IN_PROGRESS` carries it as
`job_pin` and the client's resends return it as `expected_job_pin`; the
gateway derives it again for the job the app resolves to and compares.
"""

from __future__ import annotations

import hashlib
import re
import uuid

__all__ = [
    "JOB_PIN_PATTERN",
    "MAX_IDEMPOTENCY_KEY_BYTES",
    "deriveJobPin",
    "deriveMessageId",
    "deriveTraceId",
]

#: An `idempotency_key` is 1 to this many bytes of UTF-8.
MAX_IDEMPOTENCY_KEY_BYTES = 256

#: Prefixed to the hashed bytes of a trace id, never to a message id's.
_TRACE_TAG = b"trace:"
#: Prefixed to the hashed bytes of a job pin.
_JOB_PIN_TAG = b"job-pin:"
#: A job pin's shape: 32 lowercase hex characters.
JOB_PIN_PATTERN = re.compile(r"^[0-9a-f]{32}$")


def _canonicalUuid(name: str, value: str) -> str:
    """`value` as its canonical lowercase 36-character UUID string; `ValueError` otherwise."""
    try:
        parsed = uuid.UUID(value)
    except (TypeError, ValueError, AttributeError):
        raise ValueError(f"{name} must be a UUID string") from None
    return str(parsed)


def _derive(*, tag: bytes, clusterId: str, jobId: str, idempotencyKey: str) -> str:
    """The first 16 bytes of `sha256(tag ‖ cluster_id ‖ job_id ‖ key)` as 8-4-4-4-12 lowercase hex."""
    canonicalClusterId = _canonicalUuid("clusterId", clusterId)
    canonicalJobId = _canonicalUuid("jobId", jobId)
    digest = hashlib.sha256(
        tag
        + canonicalClusterId.encode("ascii")
        + canonicalJobId.encode("ascii")
        + idempotencyKey.encode("utf-8")
    ).digest()[:16]
    hexDigits = digest.hex()
    return (
        f"{hexDigits[0:8]}-{hexDigits[8:12]}-{hexDigits[12:16]}-"
        f"{hexDigits[16:20]}-{hexDigits[20:32]}"
    )


def deriveMessageId(*, clusterId: str, jobId: str, idempotencyKey: str) -> str:
    """The message id `idempotencyKey` names for the job `jobId` of cluster `clusterId`.

    `clusterId` and `jobId` are normalized through `uuid.UUID`; either one not
    a UUID is `ValueError`, which the gateway answers `INTERNAL`: both come
    from Flow Server, never from the client.
    """
    return _derive(tag=b"", clusterId=clusterId, jobId=jobId, idempotencyKey=idempotencyKey)


def deriveTraceId(*, clusterId: str, jobId: str, idempotencyKey: str) -> str:
    """The trace id of a keyed call: `deriveMessageId`'s derivation behind the `trace:` tag.

    The same inputs and the same `ValueError` as `deriveMessageId`.
    """
    return _derive(
        tag=_TRACE_TAG, clusterId=clusterId, jobId=jobId, idempotencyKey=idempotencyKey
    )


def deriveJobPin(*, clusterId: str, jobId: str) -> str:
    """The opaque pin of the job `jobId` of cluster `clusterId`: 32 lowercase hex characters.

    Deterministic per cluster and job, and reveals neither. The same
    `ValueError` as `deriveMessageId` for an input that is not a UUID.
    """
    canonicalClusterId = _canonicalUuid("clusterId", clusterId)
    canonicalJobId = _canonicalUuid("jobId", jobId)
    digest = hashlib.sha256(
        _JOB_PIN_TAG + canonicalClusterId.encode("ascii") + canonicalJobId.encode("ascii")
    ).digest()[:16]
    return digest.hex()
