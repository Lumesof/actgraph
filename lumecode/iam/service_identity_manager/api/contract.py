"""The Service Identity Manager API surface, as its callers see it.

This module lives beside the Service Identity Manager rather than inside any
one caller: it is the contract the Service Identity Manager owner implements
and every consumer codes against. The Security Controller is the first such
consumer, so the wording below describes what it sends and expects back. See
`//lumecode/iam/IDENTITY_FEDERATION_DESIGN.md` sections 6.2, 7, 10.4, 10.5 and
10.6. There is deliberately no network code here.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Protocol
import enum
import uuid

# The frontend's cluster routes. Here, not in `client.py`, so the frontend
# that serves them shares them without depending on `httpx`; `client.py`
# re-exports them.
ENROLL_PATH = "/v1/security-controller/enroll"
ROTATE_PATH = "/v1/security-controller/rotate"
CERTIFY_INFRASTRUCTURE_PATH = "/v1/infrastructure-keys/certify"
CERTIFY_WORKLOAD_PATH = "/v1/workload-keys/certify"
# Outside `/v1/workload-identities`, so the browser CORS grant never covers it
# (SIM design §5).
RESOLVE_WORKLOAD_INCARNATIONS_PATH = "/v1/workload-incarnations/resolve"


@dataclass(frozen=True)
class EnrollSecurityControllerRequest:
    """Initial enrollment of a cluster's Security Controller identity."""

    cluster_id: uuid.UUID
    csr_der: bytes  # exact bytes; the Service Identity Manager hashes these


@dataclass(frozen=True)
class RotateSecurityControllerRequest:
    """Renewal of an already enrolled Security Controller identity."""

    cluster_id: uuid.UUID
    csr_der: bytes


@dataclass(frozen=True)
class CertifyInfrastructureKeyRequest:
    """Certification of an in-cluster infrastructure key, e.g. Flow Server."""

    target_principal: str  # service:flow-server@<cluster-uuid>-cluster.lumesof.dev
    csr_der: bytes
    idempotency_key: str  # opaque; 1–256 characters


@dataclass(frozen=True)
class CertifyWorkloadKeyRequest:
    """Certification of a workload key for one service identity on this cluster.

    Workload identity is granted per Lumesof service identity on a cluster, not
    per job (identity design §8, §10.6): two jobs naming the same identity share
    one certificate, so nothing about a job reaches the Service Identity
    Manager. The user's deployment-time authorization is a capability token the
    Security Controller consumes at job admission and never forwards.
    """

    workload_principal: str  # service:<name>@<org-uuid>-workloads.lumesof.dev
    csr_der: bytes
    idempotency_key: str  # opaque; 1–256 characters
    # The incarnation selector (identity design §10.3, §10.6): the identity
    # UUID the cluster pinned for the principal. Set, the live incarnation
    # must hold it, else `WorkloadIncarnationEnded`; it only refuses, and the
    # UUID certified is always the one the Service Identity Manager resolves.
    # `None` sends nothing, the request of a caller that predates pinning.
    expected_identity_uuid: uuid.UUID | None = None


@dataclass(frozen=True)
class ResolveWorkloadIncarnationsRequest:
    """The incarnations of the workload principals a job names (identity
    design §8 step 3, §10.3; Security Controller design §8.3).

    The Security Controller asks at admission and pins each `LIVE` answer's
    identity UUID. Authorized as `CertifyWorkloadKeyRequest`: one principal
    the cluster may not mint tokens for refuses the whole request
    (`Unauthorized`), and nothing is answered.
    """

    workload_principals: tuple[str, ...]  # non-empty; each a WORKLOAD principal

    def __post_init__(self) -> None:
        # A frozen request; any sequence of principals is kept as a tuple.
        object.__setattr__(self, "workload_principals", tuple(self.workload_principals))


class WorkloadIncarnationState(enum.Enum):
    """What the Service Identity Manager resolves one workload name to (SIM
    design §6, §8). The value is the state's wire string."""

    #: The name has a live incarnation, whose identity UUID is answered.
    LIVE = "LIVE"
    #: The name never existed in the principal's organization.
    NOT_FOUND = "NOT_FOUND"
    #: Every incarnation of the name is deleted.
    NOT_ACTIVE = "NOT_ACTIVE"


@dataclass(frozen=True)
class WorkloadIncarnation:
    """One principal's answer to `async_resolveWorkloadIncarnations`."""

    workload_principal: str
    state: WorkloadIncarnationState
    # The live incarnation's identity UUID: set exactly when `state` is `LIVE`.
    identity_uuid: uuid.UUID | None = None


@dataclass(frozen=True)
class IssuedCertificate:
    """A delegation certificate returned by the Service Identity Manager."""

    certificate_der: bytes
    issued_at: datetime  # tz-aware UTC
    expires_at: datetime  # tz-aware UTC


class SimApiError(Exception):
    """Base for every failure the API frontend can return."""


class AlreadyCertifiedDifferentCsr(SimApiError):
    """Cluster UUID is committed to another key. Terminal; do not retry."""


class KeyAlreadyCertified(SimApiError):
    """The CSR's public key has been certified before (SIM design §11, §12).

    A key is certified exactly once, so every renewal must bring a freshly
    generated key. An idempotent retry of the request that certified the key is
    not this error: it returns the same certificate.
    """


class NotEnrolled(SimApiError):
    """Rotation or certification before an initial certificate exists."""


class Unauthorized(SimApiError):
    """Bearer token rejected. Terminal for this token.

    `status` is the HTTP status the refusal came with (SIM design §12), where
    the raiser knows it: `401` when the bearer itself was refused -- absent,
    failing verification, the wrong kind, or not for the `services` audience --
    and `403` when a valid bearer was refused by policy. The two mean different
    things to a caller: a `401` is about the caller's own credential, a `403`
    about what it asked for. `None` when the raiser does not say.
    """

    def __init__(self, message: str = "", *, status: int | None = None) -> None:
        super().__init__(message)
        self.status = status


class WorkloadIncarnationEnded(SimApiError):
    """`CertifyWorkloadKey` refused the incarnation, not the token (SIM design §12).

    One error for two answers of the workload certify route, on either of
    which the Security Controller ends the identity's pinned row: the resolved
    or recorded incarnation is `DELETED` (`403 WORKLOAD_NOT_ACTIVE`), or the
    live incarnation is not `expected_identity_uuid` (`409
    IDENTITY_UUID_MISMATCH`). `code` is which, and `detail` the Service
    Identity Manager's message, which names the incarnation it refused.
    """

    WORKLOAD_NOT_ACTIVE = "WORKLOAD_NOT_ACTIVE"
    IDENTITY_UUID_MISMATCH = "IDENTITY_UUID_MISMATCH"

    def __init__(self, code: str, detail: str) -> None:
        if code not in (self.WORKLOAD_NOT_ACTIVE, self.IDENTITY_UUID_MISMATCH):
            raise ValueError(f"WorkloadIncarnationEnded has no code {code!r}")
        super().__init__(f"{code}: {detail}")
        self.code = code
        self.detail = detail


class TransientSimApiError(SimApiError):
    """Timeouts, 5xx, 408, 429, connection failures. Retry with backoff."""


class SimApi(Protocol):
    """The subset of the Service Identity Manager API frontend we call."""

    async def async_enrollSecurityController(
        self, *, bearer_token: str, request: EnrollSecurityControllerRequest
    ) -> IssuedCertificate: ...

    async def async_rotateSecurityController(
        self, *, bearer_token: str, request: RotateSecurityControllerRequest
    ) -> IssuedCertificate: ...

    async def async_certifyInfrastructureKey(
        self, *, bearer_token: str, request: CertifyInfrastructureKeyRequest
    ) -> IssuedCertificate: ...

    async def async_certifyWorkloadKey(
        self, *, bearer_token: str, request: CertifyWorkloadKeyRequest
    ) -> IssuedCertificate: ...

    async def async_resolveWorkloadIncarnations(
        self, *, bearer_token: str, request: ResolveWorkloadIncarnationsRequest
    ) -> list[WorkloadIncarnation]:
        """One `WorkloadIncarnation` per requested principal, in request order;
        a principal requested twice is answered twice."""
        ...
