"""Enumerations and constants SIM's core and storage share.

String values are the ones the `service_identity_manager` schema stores, so a
member's `.value` is what a repository writes.
"""

from __future__ import annotations

import enum


class CertificateClass(enum.Enum):
    """Issuance class of a row in `tab_issued_certificates`."""

    SECURITY_CONTROLLER = "security_controller"
    BOOTSTRAP = "bootstrap"
    INFRASTRUCTURE = "infrastructure"
    WORKLOAD = "workload"
    WORKLOAD_CENTRAL = "workload_central"
    #: A customer-held workload identity key (unified design §7.1): no cluster,
    #: and not central -- the customer holds the key, so a violation revokes it.
    WORKLOAD_KEY = "workload_key"


class WorkloadIdentityState(enum.Enum):
    """Derived from `deleted_at`; not a column (SIM design §11)."""

    ACTIVE = "ACTIVE"
    DELETED = "DELETED"


class WorkloadIncarnationState(enum.Enum):
    """What `ResolveWorkloadIncarnations` answers for one principal (SIM
    design §8): the incarnation SIM design §6's read rule resolves the name
    to is live, there is none, or every one is deleted."""

    LIVE = "LIVE"
    NOT_FOUND = "NOT_FOUND"
    NOT_ACTIVE = "NOT_ACTIVE"


class WorkloadKeyState(enum.Enum):
    """A workload identity key's state (unified design §7.1), derived, not a
    column, in this precedence: `DELETED` from the key's `deleted_at`,
    `REVOKED` from its certificate's `revoked_at`, `EXPIRED` from
    `expires_at`, else `ACTIVE`."""

    ACTIVE = "ACTIVE"
    EXPIRED = "EXPIRED"
    REVOKED = "REVOKED"
    DELETED = "DELETED"


class ConnectionIdentityState(enum.Enum):
    """Lifecycle state of a connection identity (SIM design §7)."""

    REGISTERED = "REGISTERED"
    ACTIVE = "ACTIVE"
    DISABLED = "DISABLED"
    RETIRED = "RETIRED"


# The legal (from, to) pairs of SIM design §7. RETIRED is terminal, and
# Register on an existing row is not a transition: it returns the row unchanged.
LEGAL_CONNECTION_TRANSITIONS: frozenset[
    tuple[ConnectionIdentityState, ConnectionIdentityState]
] = frozenset(
    {
        (ConnectionIdentityState.REGISTERED, ConnectionIdentityState.ACTIVE),
        (ConnectionIdentityState.ACTIVE, ConnectionIdentityState.DISABLED),
        (ConnectionIdentityState.DISABLED, ConnectionIdentityState.ACTIVE),
        (ConnectionIdentityState.REGISTERED, ConnectionIdentityState.RETIRED),
        (ConnectionIdentityState.ACTIVE, ConnectionIdentityState.RETIRED),
        (ConnectionIdentityState.DISABLED, ConnectionIdentityState.RETIRED),
    }
)


class CallerClass(enum.Enum):
    """The caller classes of SIM design §2 and §4."""

    CLUSTER_MANAGER = "CLUSTER_MANAGER"
    FRONTEND = "FRONTEND"
    CLOUD_CONNECTION_MANAGER = "CLOUD_CONNECTION_MANAGER"
    OIDC = "OIDC"
    CTS = "CTS"
    TRUST_READER = "TRUST_READER"
    LORE = "LORE"


class CertificateStatus(enum.Enum):
    """A certificate serial's answer to `GetCertificateStatus` (SIM design §8).

    Expiry is not a status: the verifier judges it from the certificate.
    """

    VALID = "VALID"
    REVOKED = "REVOKED"
    UNKNOWN = "UNKNOWN"


class PolicyViolationOutcome(enum.Enum):
    """What `ReportPolicyViolation` did with a reported token (SIM design §8)."""

    NOT_A_VIOLATION = "NOT_A_VIOLATION"
    REVOKED = "REVOKED"
    ALERTED = "ALERTED"


# The issuance classes whose key SIM generated itself and dropped: a token
# signed by one comes from a central issuer (unified design §10.8), and a
# violation it commits raises an alert rather than a revocation.
CENTRAL_CERTIFICATE_CLASSES: frozenset[CertificateClass] = frozenset(
    {CertificateClass.WORKLOAD_CENTRAL, CertificateClass.BOOTSTRAP}
)


#: Unified design §7.1: a workload identity key's lifetime, default and
#: maximum, 180 days -- the longest certificate SIM's root signs, and so the
#: age gate of a root rotation (SIM design §10, `tools/sim_secrets.py`).
MAX_WORKLOAD_KEY_LIFETIME_SECONDS = 180 * 24 * 60 * 60

DEFAULT_WORKLOAD_IDENTITY_NAME = "default-wp"
SYSTEM_CREATED_BY = "system"
