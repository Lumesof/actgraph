"""An in-process Service Identity Manager that enforces the real state machine.

`FakeSimApi` is the test fixture every caller of the Service Identity Manager
builds against until the Service Identity Manager itself exists. It is not a
mock: it parses real CSRs, verifies proof of possession, issues real X.509
certificates with `cryptography`, and enforces the authorization state machine
from `//lumecode/iam/IDENTITY_FEDERATION_DESIGN.md` sections 6.2, 10.4 and
10.5.

Time is injected: every lifetime and expiry check is evaluated against the
`clock` passed to the constructor, so tests advance time rather than sleep.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Callable
import base64
import binascii
import hashlib
import itertools
import logging
import uuid

from cryptography import x509
from cryptography.hazmat.primitives.asymmetric import ed25519
from cryptography.hazmat.primitives.serialization import Encoding

from lumecode.iam.common.jose_codec import JoseCodecError, decodeJsonObject

from lumecode.iam.service_identity_manager.api.contract import (
    AlreadyCertifiedDifferentCsr,
    CertifyInfrastructureKeyRequest,
    CertifyWorkloadKeyRequest,
    EnrollSecurityControllerRequest,
    IssuedCertificate,
    KeyAlreadyCertified,
    NotEnrolled,
    ResolveWorkloadIncarnationsRequest,
    RotateSecurityControllerRequest,
    SimApiError,
    TransientSimApiError,
    Unauthorized,
    WorkloadIncarnation,
    WorkloadIncarnationEnded,
    WorkloadIncarnationState,
)
# `BOOTSTRAP_TOKEN_LIFETIME` is the library's, re-exported under the name this
# module always exported it by: the fake keeps no lifetime of its own for a
# credential the library mints.
from lumecode.iam.service_identity_tokens.bootstrap import (
    BOOTSTRAP_TOKEN_LIFETIME,
    mintBootstrapSecurityControllerToken,
)
from lumecode.iam.common.token_env import TokenEnv
from lumecode.iam.service_identity_tokens.contract import (
    AudiencePolicy,
    BOOTSTRAP_SCOPE,
    SECURITY_CONTROLLER_PRINCIPAL_TEMPLATE,
    CertifiedIdentity,
    InvalidServiceTokenError,
    NamespaceKind,
    ServicePrincipal,
    ServiceTokenVerifierConfig,
    parseServicePrincipal,
)
from lumecode.iam.service_identity_tokens.delegation import (
    issueDelegationCertificate,
    parseDelegationCertificate,
)
from lumecode.iam.service_identity_tokens.verifier import verifyServiceAccessToken

OPERATIONAL_TOKEN_LIFETIME = timedelta(hours=72)
INFRASTRUCTURE_CERTIFICATE_LIFETIME = timedelta(hours=72)
SERVICE_CERTIFICATE_LIFETIME = timedelta(hours=6)

# The CLUSTER names CertifyInfrastructureKey admits (SIM design §8, the
# infrastructure-name allowlist). The real service's copy is
# `core.service_token_principal.INFRASTRUCTURE_PRINCIPAL_NAMES`; the fake does
# not import core, and the conformance scenarios keep the two equal.
INFRASTRUCTURE_PRINCIPAL_NAMES: frozenset[str] = frozenset({"flow-server", "image-puller"})

# The most principals one `ResolveWorkloadIncarnations` request names (SIM
# design §4, §8). The real service's copy is
# `core.certification.MAX_RESOLVE_WORKLOAD_PRINCIPALS`; as with the names
# above, the fake does not import core, and the conformance suite keeps the two
# equal.
MAX_RESOLVE_WORKLOAD_PRINCIPALS = 64

BOOTSTRAP_TOKEN = "bootstrap"
OPERATIONAL_TOKEN = "operational"

logger = logging.getLogger(__name__)


class AlreadyCertified(Exception):
    """`MintBootstrapSecurityControllerToken` refused: the cluster is certified.

    This models the Cluster Manager-facing gRPC result of identity design
    section 6.2. It is never returned to the Security Controller, which is why
    it is not a `SimApiError` and does not live in the client contract.
    """


def securityControllerPrincipal(cluster_id: uuid.UUID) -> str:
    """The principal a cluster's Security Controller authenticates as.

    Formatted from the token stack's own template rather than from a literal
    here. `contract.py` owns that template because everything that has to agree
    on this spelling sits above it -- the bootstrap minter's subject, the
    capability token audience, the Security Controller's CSR subject -- and a
    fake that agreed by coincidence would keep agreeing right up to the moment
    the real one changed.
    """
    return SECURITY_CONTROLLER_PRINCIPAL_TEMPLATE.format(cluster_id=cluster_id)


def clusterIdentityDomain(cluster_id: uuid.UUID) -> str:
    """The identity domain owned by one cluster."""
    return f"{cluster_id}-cluster.lumesof.dev"


@dataclass
class _Token:
    principal: str
    kind: str
    expires_at: datetime
    # The identity UUID the token's root-signed certificate certifies, for a
    # real token minted under the OIDC design §16.4 profile; `None` for the
    # opaque table tokens and for a certificate without the profile.
    identity_uuid: uuid.UUID | None = None


@dataclass
class _ClusterState:
    cluster_id: uuid.UUID
    organization_id: uuid.UUID
    csr_hash: bytes | None = None
    certificate: IssuedCertificate | None = None
    # The hash of the CSR the current Security Controller certificate was
    # issued for: the enrollment's, then each rotation's. A rotation that
    # sends it again is the lost-response retry and is answered with the
    # current certificate, as SIM's `current_csr_hash` answers it.
    current_csr_hash: bytes | None = None
    infrastructure_certificates: dict[str, IssuedCertificate] = field(default_factory=dict)
    # What each idempotency key was first used for, across both certify routes:
    # (route, target principal, SHA-256 of the CSR). SIM keys
    # `tab_idempotency_keys` by (caller, key), and the caller of both routes is
    # this cluster's Security Controller.
    idempotency_uses: dict[str, tuple[str, str, bytes]] = field(default_factory=dict)
    service_certificates: dict[str, IssuedCertificate] = field(default_factory=dict)


class FakeSimApi:
    """A `SimApi` implementation backed by in-memory state."""

    def __init__(
        self,
        *,
        clock: Callable[[], datetime],
        issuer_key: ed25519.Ed25519PrivateKey | None = None,
        recover_enrollment_from_operational_tokens: bool = False,
        token_env: TokenEnv,
    ) -> None:
        """Build a fake frontend, optionally over a caller-held issuer key.

        `issuer_key` exists for the fake identity authority binary
        (`//lumecode/iam/service_identity_manager/fake_authority`), whose root
        key is a file on disk so that the anchors a cluster pins survive a
        restart of the process. A generated key would make every restart a new
        identity authority, and the trust material written at deploy time would
        stop verifying anything the fake issued afterwards. Every in-process
        caller leaves it unset and gets the fresh key it always got.

        `recover_enrollment_from_operational_tokens` exists for that same
        served binary, and only for it. This fake keeps its clusters in memory,
        so a restart of the pod forgets every certificate it issued while the
        Security Controller on the other side keeps the one it persisted. The
        real Service Identity Manager does not forget, and no production
        component re-enrolls: `enrollment.py` short-circuits to
        `ALREADY_ENROLLED` once a certificate is on disk, and renewal treats
        `NotEnrolled` as a reason to wait. A restarted authority with strict
        semantics therefore answers `NOT_ENROLLED` to every rotate and certify
        for ever, which bricks identity on a `fake`-mode cluster until someone
        wipes it. With this flag set, an operational token this authority
        itself minted -- signed under this root, over a delegation certificate
        this root issued -- is taken as proof that the cluster was enrolled
        before the restart, and the enrollment is restored from the
        certificate the token carries, including the identity UUID it
        certifies (OIDC design §16.4). The flag also makes a workload the
        Security Controller has pinned keep its UUID across the restart: a
        `CertifyWorkloadKey` whose selector names a UUID for a principal this
        process holds none for adopts it (`_requireSelectedIncarnation`)
        rather than answering `IDENTITY_UUID_MISMATCH`, which would end the
        row for good. Every other principal's identity UUID is per process by
        design: a restarted authority is a new ephemeral registry, and nothing
        durable in a `fake`-mode cluster depends on those UUIDs
        (`fake_authority/README.md`, Restart semantics). It is off by default
        so the in-process fixture keeps the strict Service Identity Manager
        semantics the Security Controller's own tests assert against: no
        recovered enrollment, and a selector for a principal it holds no UUID
        for is the mismatch, as on SIM.

        `token_env` is what the real frontend reads (unified design §4.5):
        `simIssuer`, `LUMESOF_SIM_ISSUER`, the `iss` of
        `mintBootstrapAccessToken`'s token and the one `iss` a bearer may
        carry; `servicesAudience`, `LUMESOF_SERVICES_AUDIENCE`, the audience the
        five cluster routes verify (SIM design §5; unified design §4.4) and the
        `aud` of that bootstrap token, as it is for the real backend (§8); and
        `ordinaryAudience`, `LUMESOF_ORDINARY_AUDIENCE`, the ordinary row of
        its audience table. A minted token carrying any other audience -- the
        ordinary and identity audiences included -- or any other issuer is
        `Unauthorized`.
        """
        if not isinstance(token_env, TokenEnv):
            raise ValueError("token_env must be a TokenEnv")
        for name in ("simIssuer", "ordinaryAudience", "servicesAudience"):
            if not getattr(token_env, name):
                raise ValueError(f"token_env.{name} must be provided")
        self._clock = clock
        self._issuer = token_env.simIssuer
        self._audience = token_env.servicesAudience
        self._ordinaryAudience = token_env.ordinaryAudience
        self._recoverEnrollmentFromOperationalTokens = (
            recover_enrollment_from_operational_tokens
        )
        self._clusters: dict[uuid.UUID, _ClusterState] = {}
        self._tokens: dict[str, _Token] = {}
        self._tokenSerial = itertools.count(1)
        self._certificateSerial = itertools.count(1)
        # The identity UUID of each principal this fake has certified (OIDC
        # design §16.4, I18). Generated on first certification and remembered,
        # so re-certifying a principal certifies the same UUID and no two
        # principals ever share one; never derived from the name. The Security
        # Controller's is adopted at enrollment from a root-signed bootstrap
        # certificate that carries one (`_adoptBootstrapIdentityUuid`). With
        # `recover_enrollment_from_operational_tokens` set, a workload
        # principal this process holds none for adopts the
        # `expected_identity_uuid` its first selector-carrying certification
        # names, unless another principal holds that UUID
        # (`_requireSelectedIncarnation`). A test may seed a principal's UUID
        # before the fake draws one (`seedWorkloadIdentityUuid`). In memory: a
        # restart of the served authority keeps the Security Controller's UUID
        # because the enrollment recovery below reads it back out of the
        # recovered certificate (see
        # `_recoverEnrollmentFromToken`), and a pinned workload's because the
        # Security Controller names it again at its next renewal; every other
        # UUID is per process by design (`fake_authority/README.md`, Restart
        # semantics).
        self._identityUuids: dict[str, uuid.UUID] = {}
        # The raw public key of every key this fake has certified, on any
        # route. SIM certifies a key exactly once (SIM design §11,
        # `key_thumbprint`), so `_issueCertificate` refuses one already here
        # with `KeyAlreadyCertified`; the idempotent replays return before it
        # is reached, as SIM's do.
        self._certifiedPublicKeys: set[bytes] = set()
        self._issuerKey = (
            issuer_key
            if issuer_key is not None
            else ed25519.Ed25519PrivateKey.generate()
        )
        # When true, `async_enrollSecurityController` commits the certificate
        # and then fails, modelling "persisted but never returned".
        self.crashAfterPersist = False
        # When true, `_issueCertificate` omits the leaf profile of identity
        # design §4.1 -- no `BasicConstraints`, no `KeyUsage`. Test-only, and
        # the only way to model a Service Identity Manager that does not meet
        # SIM design §8: the fake issues through the shared library
        # precisely so it cannot drift from the profile, which means it cannot
        # produce a non-conforming certificate without being asked to.
        self.issueWithoutLeafProfile = False
        # Every `CertifyWorkloadKey` request the fake has accepted, in order.
        self.certified_workload_keys: list[CertifyWorkloadKeyRequest] = []
        # Every `RotateSecurityController` request the fake has accepted, in
        # order. Renewal has no other observable output on the wire, and the
        # design's "the request carries no second credential" is an assertion
        # about exactly these bytes.
        self.rotate_requests: list[RotateSecurityControllerRequest] = []
        # Every `CertifyInfrastructureKey` request the fake has accepted, in
        # order, including the ones an idempotency key deduplicated. The
        # target principal and the idempotency key are the whole observable
        # contract of Flow Server certification, so they are asserted on these
        # recorded requests rather than inferred from the certificate.
        self.certified_infrastructure_keys: list[CertifyInfrastructureKeyRequest] = []

    # ---------------------------------------------------------------- test-only

    @property
    def issuerPublicKey(self) -> ed25519.Ed25519PublicKey:
        """The public half of the key this fake signs certificates with.

        A verifier pins Service Identity Manager trust anchors, so a test that
        verifies a token minted under a certificate this fake issued needs this
        key as its anchor. Read-only on purpose: the private half never leaves
        the fake, exactly as the real backend's never leaves the backend.
        """
        return self._issuerKey.public_key()

    def registerCluster(self, cluster_id: uuid.UUID, organization_id: uuid.UUID) -> None:
        """Model `RegisterCluster`, which only Cluster Manager may call."""
        if cluster_id in self._clusters:
            raise ValueError(f"cluster {cluster_id} is already registered")
        self._clusters[cluster_id] = _ClusterState(
            cluster_id=cluster_id, organization_id=organization_id
        )

    def seedWorkloadIdentityUuid(self, principal: str, identity_uuid: uuid.UUID) -> None:
        """Record `identity_uuid` as the live incarnation of a WORKLOAD principal.

        Test-only. The fake then holds this UUID as if it had drawn it: resolve
        answers it, a certification with or without the selector certifies
        it, and any other selector is `IDENTITY_UUID_MISMATCH`. It lets a test
        whose identity UUIDs come from a real `auth-sim` (a CTS-minted launch
        token) run a Security Controller on this strict fake with the same
        UUIDs.

        Raises `ValueError` for a principal that is not a canonical WORKLOAD
        principal, for one the fake already holds a different UUID for, and
        for a UUID another principal holds: the fake never gives two
        principals one UUID (I18). Seeding the UUID already held is a no-op.
        """
        try:
            parsed = parseServicePrincipal(principal)
        except InvalidServiceTokenError:
            raise ValueError(f"{principal!r} is not a canonical service principal") from None
        if parsed.namespaceKind is not NamespaceKind.WORKLOAD:
            raise ValueError(f"{principal!r} is a {parsed.namespaceKind.value} principal")
        canonical = str(parsed)
        held = self._identityUuids.get(canonical)
        if held == identity_uuid:
            return
        if held is not None:
            raise ValueError(f"{canonical} already holds identity UUID {held}")
        if identity_uuid in self._identityUuids.values():
            raise ValueError(f"identity UUID {identity_uuid} is another principal's")
        self._identityUuids[canonical] = identity_uuid

    def mintBootstrapToken(self, cluster_id: uuid.UUID) -> str:
        """Model `MintBootstrapSecurityControllerToken`. Test-only.

        Raises `AlreadyCertified` once an initial certificate exists, which is
        permanent for that cluster UUID.
        """
        cluster = self._lookupCluster(cluster_id)
        if cluster.certificate is not None:
            raise AlreadyCertified(
                f"cluster {cluster_id} already has an initial Security Controller certificate"
            )
        return self._issueToken(
            principal=securityControllerPrincipal(cluster_id),
            kind=BOOTSTRAP_TOKEN,
            lifetime=BOOTSTRAP_TOKEN_LIFETIME,
        )

    def mintBootstrapAccessToken(self, cluster_id: uuid.UUID) -> str:
        """Model `MintBootstrapSecurityControllerToken` for real. Test-only.

        `mintBootstrapToken` hands back an opaque string this fake looks up in
        a table; this mints what identity design §6.2 actually specifies, so a
        caller can be exercised against the production credential shape: a
        fresh ephemeral Ed25519 key, a delegation certificate under this fake's
        root for the cluster's Security Controller principal, and a two-hour
        service access token carrying `BOOTSTRAP_SCOPE` alone, minted under
        that key. It is `mintBootstrapSecurityControllerToken`, the library's
        one implementation of that sequence (tokens design §6), called with
        this fake's root and its next certificate serial -- not a copy of it.
        The private half is discarded inside the library, so the returned
        token is the only thing that survives the call and no test can
        accidentally mint a second token from the same key.

        Because it does not pass through `_issueCertificate`,
        `issueWithoutLeafProfile` does not apply: a bootstrap token always
        carries the full leaf profile, as a real one does.

        Test-only, like every other minting helper on this fake: in production
        Cluster Manager calls the backend for this, and the Security Controller
        never sees the call.
        """
        cluster = self._lookupCluster(cluster_id)
        if cluster.certificate is not None:
            raise AlreadyCertified(
                f"cluster {cluster_id} already has an initial Security Controller certificate"
            )
        return mintBootstrapSecurityControllerToken(
            root_key=self._issuerKey,
            cluster_id=cluster_id,
            issuer_common_name="fake-service-identity-manager",
            audience=self._audience,
            now=self._now(),
            serial_number=next(self._certificateSerial),
            # The certified-identity profile of OIDC design §16.4, as every
            # certificate this fake issues carries: the identity UUID it holds
            # for the Security Controller and the cluster's organization.
            certified_identity=CertifiedIdentity(
                identityUuid=self._resolveIdentityUuid(
                    securityControllerPrincipal(cluster_id)
                ),
                organizationId=cluster.organization_id,
            ),
            issuer=self._issuer,
        )

    def issueOperationalToken(self, cluster_id: uuid.UUID) -> str:
        """Hand a test an operational access token. Test-only.

        In production the Security Controller mints its own token from its
        operational key and certificate (`health_report.py`); this shortcut
        exists so a test can exercise the fake's own authorization rules
        without minting.
        """
        self._lookupCluster(cluster_id)
        return self._issueToken(
            principal=securityControllerPrincipal(cluster_id),
            kind=OPERATIONAL_TOKEN,
            lifetime=OPERATIONAL_TOKEN_LIFETIME,
        )

    # ------------------------------------------------------------------ SimApi

    async def async_enrollSecurityController(
        self, *, bearer_token: str, request: EnrollSecurityControllerRequest
    ) -> IssuedCertificate:
        principal = securityControllerPrincipal(request.cluster_id)
        token = self._authenticate(
            bearer_token=bearer_token,
            principal=principal,
            kinds=(BOOTSTRAP_TOKEN, OPERATIONAL_TOKEN),
        )
        cluster = self._lookupCluster(request.cluster_id)
        self._adoptBootstrapIdentityUuid(token, principal)
        csr = self._loadVerifiedCsr(request.csr_der)
        csrHash = hashlib.sha256(request.csr_der).digest()

        if cluster.certificate is not None:
            if cluster.csr_hash == csrHash:
                return cluster.certificate
            if cluster.csr_hash is None and self._csrCertifiesTheStoredKey(
                csr_der=csr, certificate_der=cluster.certificate.certificate_der
            ):
                # A recovered enrollment has the certificate but not the hash
                # of the CSR that produced it, so a byte-identical replay would
                # otherwise be refused. The key the certificate carries answers
                # the same question the hash does: this CSR asks for the key
                # the cluster is already committed to, so this is the
                # idempotent replay, not a second key.
                cluster.csr_hash = csrHash
                return cluster.certificate
            raise AlreadyCertifiedDifferentCsr(
                f"cluster {request.cluster_id} is already committed to another key"
            )

        certificate = self._issueCertificate(
            csr_der=csr,
            principal=principal,
            organization_id=cluster.organization_id,
            lifetime=INFRASTRUCTURE_CERTIFICATE_LIFETIME,
        )
        cluster.csr_hash = csrHash
        cluster.current_csr_hash = csrHash
        cluster.certificate = certificate
        if self.crashAfterPersist:
            raise TransientSimApiError(
                "certificate committed but the response was never delivered"
            )
        return certificate

    async def async_rotateSecurityController(
        self, *, bearer_token: str, request: RotateSecurityControllerRequest
    ) -> IssuedCertificate:
        principal = securityControllerPrincipal(request.cluster_id)
        self._authenticate(
            bearer_token=bearer_token, principal=principal, kinds=(OPERATIONAL_TOKEN,)
        )
        cluster = self._lookupCluster(request.cluster_id)
        if cluster.certificate is None:
            raise NotEnrolled(f"cluster {request.cluster_id} has no initial certificate")
        self.rotate_requests.append(request)
        csr = self._loadVerifiedCsr(request.csr_der)
        csrHash = hashlib.sha256(request.csr_der).digest()
        if cluster.current_csr_hash == csrHash:
            # The lost-response retry: the current certificate, not a second
            # certification of the same key.
            return cluster.certificate
        certificate = self._issueCertificate(
            csr_der=csr,
            principal=principal,
            organization_id=cluster.organization_id,
            lifetime=INFRASTRUCTURE_CERTIFICATE_LIFETIME,
        )
        cluster.certificate = certificate
        cluster.current_csr_hash = csrHash
        return certificate

    async def async_certifyInfrastructureKey(
        self, *, bearer_token: str, request: CertifyInfrastructureKeyRequest
    ) -> IssuedCertificate:
        token = self._authenticateAnyCluster(
            bearer_token=bearer_token, kinds=(OPERATIONAL_TOKEN,)
        )
        cluster = self._clusterForPrincipal(token.principal)
        # The kind is invalid input, checked before ownership (SIM design §8,
        # §12): a workload principal is a 400, never a 401 for "not yours".
        self._requirePrincipalOfKind(
            request.target_principal, NamespaceKind.CLUSTER
        )
        domain = clusterIdentityDomain(cluster.cluster_id)
        if not request.target_principal.endswith(f"@{domain}"):
            # SIM design §12: a valid bearer, refused by policy.
            raise Unauthorized(
                f"target principal {request.target_principal} does not belong to cluster "
                f"{cluster.cluster_id}",
                status=403,
            )
        # SIM design §8: the cluster's own Security Controller is reserved;
        # RotateSecurityController owns its certificate. Invalid input (400).
        if request.target_principal == securityControllerPrincipal(cluster.cluster_id):
            raise SimApiError(
                "security-controller is reserved in the cluster namespace; "
                "RotateSecurityController owns its certificate"
            )
        # SIM design §8: only the allowlisted infrastructure names are
        # certified; any other is invalid input (400), like the reserved name.
        targetName = parseServicePrincipal(request.target_principal).name
        if targetName not in INFRASTRUCTURE_PRINCIPAL_NAMES:
            raise SimApiError(
                f"{targetName} is not an infrastructure principal name; "
                f"CertifyInfrastructureKey admits {sorted(INFRASTRUCTURE_PRINCIPAL_NAMES)}"
            )
        if cluster.certificate is None:
            raise NotEnrolled(
                f"cluster {cluster.cluster_id} has no initial certificate"
            )
        self._requireIdempotencyKeyFor(
            cluster,
            idempotency_key=request.idempotency_key,
            route="infrastructure",
            target=request.target_principal,
            csr_der=request.csr_der,
        )
        existing = cluster.infrastructure_certificates.get(request.idempotency_key)
        if existing is not None:
            self.certified_infrastructure_keys.append(request)
            return existing
        csr = self._loadVerifiedCsr(request.csr_der)
        certificate = self._issueCertificate(
            csr_der=csr,
            principal=request.target_principal,
            organization_id=cluster.organization_id,
            lifetime=INFRASTRUCTURE_CERTIFICATE_LIFETIME,
        )
        cluster.infrastructure_certificates[request.idempotency_key] = certificate
        self._recordIdempotencyKeyUse(
            cluster,
            idempotency_key=request.idempotency_key,
            route="infrastructure",
            target=request.target_principal,
            csr_der=request.csr_der,
        )
        self.certified_infrastructure_keys.append(request)
        return certificate

    async def async_certifyWorkloadKey(
        self, *, bearer_token: str, request: CertifyWorkloadKeyRequest
    ) -> IssuedCertificate:
        token = self._authenticateAnyCluster(
            bearer_token=bearer_token, kinds=(OPERATIONAL_TOKEN,)
        )
        cluster = self._clusterForPrincipal(token.principal)
        # Kind before enrollment state, as on the infrastructure route and in
        # SIM design §8: a wrong-kind principal is invalid input (400) whatever
        # the cluster's state.
        self._requirePrincipalOfKind(
            request.workload_principal, NamespaceKind.WORKLOAD
        )
        # The incarnation selector (SIM design §8), before enrollment state and
        # the idempotent replay, where SIM checks it. This fake deletes
        # nothing, so every principal has one live incarnation, the UUID it
        # certifies the principal with: another is the mismatch, and nothing
        # is recorded. In the served authority, a principal this process holds
        # no UUID for adopts the selector's (`_requireSelectedIncarnation`).
        # Absent, the request certifies as it always did.
        if request.expected_identity_uuid is not None:
            self._requireSelectedIncarnation(
                request.workload_principal, request.expected_identity_uuid
            )
        if cluster.certificate is None:
            raise NotEnrolled(
                f"cluster {cluster.cluster_id} has no initial certificate"
            )
        self._requireIdempotencyKeyFor(
            cluster,
            idempotency_key=request.idempotency_key,
            route="workload",
            target=request.workload_principal,
            csr_der=request.csr_der,
        )
        existing = cluster.service_certificates.get(request.idempotency_key)
        if existing is not None:
            self.certified_workload_keys.append(request)
            return existing
        csr = self._loadVerifiedCsr(request.csr_der)
        certificate = self._issueCertificate(
            csr_der=csr,
            principal=request.workload_principal,
            # A WORKLOAD namespace is its owning organization (OIDC design
            # §3.1), so the principal names the organization it belongs to.
            organization_id=parseServicePrincipal(
                request.workload_principal
            ).namespaceId,
            lifetime=SERVICE_CERTIFICATE_LIFETIME,
            identity_uuid=request.expected_identity_uuid,
        )
        if (
            request.expected_identity_uuid is not None
            and self._recoverEnrollmentFromOperationalTokens
        ):
            # The adoption, recorded once the certificate is issued, so a
            # refused request adopts nothing; a UUID already held is kept (and
            # equal, by the selector check above).
            self._identityUuids.setdefault(
                str(parseServicePrincipal(request.workload_principal)),
                request.expected_identity_uuid,
            )
        cluster.service_certificates[request.idempotency_key] = certificate
        self._recordIdempotencyKeyUse(
            cluster,
            idempotency_key=request.idempotency_key,
            route="workload",
            target=request.workload_principal,
            csr_der=request.csr_der,
        )
        self.certified_workload_keys.append(request)
        return certificate

    async def async_resolveWorkloadIncarnations(
        self, *, bearer_token: str, request: ResolveWorkloadIncarnationsRequest
    ) -> list[WorkloadIncarnation]:
        """SIM design §8's resolve, as far as this fake models it.

        The caller and input checks are the workload certify route's, in its
        order: an operational token of a known cluster; then at least one and
        at most `MAX_RESOLVE_WORKLOAD_PRINCIPALS` principals, each of kind
        WORKLOAD (all a 400); then enrollment. This fake deletes nothing and
        trusts every principal -- it evaluates no `workload.mintTokens` policy
        and keeps no registry of names -- so every canonical WORKLOAD principal
        is `LIVE`, never `NOT_FOUND` or `NOT_ACTIVE`, with the identity UUID
        `_resolveIdentityUuid` gives it: the one it holds, adopted from a
        certification's selector included, or a fresh one. That records the
        UUID, so a later certification of the principal certifies the same
        one.
        """
        token = self._authenticateAnyCluster(
            bearer_token=bearer_token, kinds=(OPERATIONAL_TOKEN,)
        )
        cluster = self._clusterForPrincipal(token.principal)
        if not request.workload_principals:
            raise SimApiError("workload_principals must name at least one principal")
        if len(request.workload_principals) > MAX_RESOLVE_WORKLOAD_PRINCIPALS:
            raise SimApiError(
                f"workload_principals names {len(request.workload_principals)} principals; "
                f"at most {MAX_RESOLVE_WORKLOAD_PRINCIPALS} are resolved at once"
            )
        for principal in request.workload_principals:
            self._requirePrincipalOfKind(principal, NamespaceKind.WORKLOAD)
        if cluster.certificate is None:
            raise NotEnrolled(
                f"cluster {cluster.cluster_id} has no initial certificate"
            )
        return [
            WorkloadIncarnation(
                workload_principal=principal,
                state=WorkloadIncarnationState.LIVE,
                identity_uuid=self._resolveIdentityUuid(principal),
            )
            for principal in request.workload_principals
        ]

    # ----------------------------------------------------------------- private

    def _requireIdempotencyKeyFor(
        self,
        cluster: _ClusterState,
        *,
        idempotency_key: str,
        route: str,
        target: str,
        csr_der: bytes,
    ) -> None:
        """Refuse a key already used for another CSR, target or route.

        SIM's rule (`core/certification.py`): a stored `(caller, key)` whose CSR
        hash differs, or whose certificate names another target or class, is
        `IDEMPOTENCY_KEY_REUSED` (409, `FAILED_PRECONDITION`), which the client
        contract has no class for and so surfaces as the base `SimApiError`.
        Replaying the stored certificate instead would hand back a certificate
        over a key the caller did not ask about. A first use is recorded only
        once its certificate is issued (`_recordIdempotencyKeyUse`).
        """
        used = cluster.idempotency_uses.get(idempotency_key)
        if used is None:
            return
        if used != (route, target, hashlib.sha256(csr_der).digest()):
            raise SimApiError(
                "IDEMPOTENCY_KEY_REUSED: the idempotency key was already used "
                "with a different CSR or for a different target"
            )

    @staticmethod
    def _recordIdempotencyKeyUse(
        cluster: _ClusterState,
        *,
        idempotency_key: str,
        route: str,
        target: str,
        csr_der: bytes,
    ) -> None:
        cluster.idempotency_uses[idempotency_key] = (
            route,
            target,
            hashlib.sha256(csr_der).digest(),
        )

    def _now(self) -> datetime:
        return self._clock().astimezone(timezone.utc).replace(microsecond=0)

    def _lookupCluster(self, cluster_id: uuid.UUID) -> _ClusterState:
        cluster = self._clusters.get(cluster_id)
        if cluster is None:
            raise LookupError(f"cluster {cluster_id} is not registered")
        return cluster

    def _clusterForPrincipal(self, principal: str) -> _ClusterState:
        for cluster in self._clusters.values():
            if securityControllerPrincipal(cluster.cluster_id) == principal:
                return cluster
        # SIM design §12: the bearer verified, so this is not a `401`; a
        # route called for an unregistered or deregistered cluster, or by a
        # verified subject that is no cluster's Security Controller, is `403`.
        raise Unauthorized(
            f"principal {principal} is not a known Security Controller", status=403
        )

    def _issueToken(self, *, principal: str, kind: str, lifetime: timedelta) -> str:
        token = f"fake-{kind}-token-{next(self._tokenSerial)}"
        self._tokens[token] = _Token(
            principal=principal, kind=kind, expires_at=self._now() + lifetime
        )
        return token

    def _authenticateAnyCluster(
        self, *, bearer_token: str, kinds: tuple[str, ...]
    ) -> _Token:
        token = self._tokens.get(bearer_token)
        wasMinted = token is None
        if token is None:
            token = self._verifyMintedToken(bearer_token)
        if self._now() >= token.expires_at:
            raise Unauthorized("bearer token has expired", status=401)
        if token.kind not in kinds:
            # SIM design §12: "bootstrap scope on a route other than enroll"
            # is a policy refusal of a valid bearer, `403`. The only kinds
            # here are bootstrap and operational, and every route accepts
            # operational.
            raise Unauthorized(
                f"a {token.kind} token may not be used for this operation",
                status=403,
            )
        if wasMinted:
            self._recoverEnrollmentFromToken(token, bearer_token)
        return token

    def _recoverEnrollmentFromToken(self, token: _Token, bearer_token: str) -> None:
        """Restore a forgotten enrollment from a token this fake minted.

        An operational token for a cluster's Security Controller principal
        under this issuer key substitutes for `enroll`, because obtaining one
        requires a delegation certificate this key issued for that principal --
        strictly harder to come by than the bootstrap token `enroll` itself
        accepts. It is therefore evidence of an enrollment whether or not this
        process remembers performing one.

        Only reached when `recover_enrollment_from_operational_tokens` is set,
        which only the served fake identity authority binary does; see the
        constructor for why. The token has already been verified against this
        fake's own issuer key by `_verifyMintedToken`, so its `x5c` leaf is a
        delegation certificate *this* root issued -- a foreign root never gets
        here, it is rejected as `Unauthorized` before this runs. Reading the
        certificate back out of the header and installing it as the cluster's
        enrollment is therefore not trusting the caller: it is this authority
        recovering a record of what it did itself.

        A bootstrap token is excluded because a bootstrap token is precisely
        the credential that has *not* yet enrolled anything; it must still go
        through `enroll`. After recovery the cluster is committed to the key in
        that certificate: a later `enroll` for that same key is the idempotent
        replay and returns the stored certificate, and one for a different key
        hits the existing `AlreadyCertifiedDifferentCsr` branch, which is
        right, because the cluster really is certified.
        """
        if not self._recoverEnrollmentFromOperationalTokens:
            return
        if token.kind != OPERATIONAL_TOKEN:
            return
        cluster = self._clusters.get(self._clusterIdForPrincipal(token.principal))
        if cluster is None or cluster.certificate is not None:
            return
        certificate = parseDelegationCertificate(
            self._readLeafCertificateDer(bearer_token)
        )
        cluster.certificate = IssuedCertificate(
            certificate_der=certificate.der,
            issued_at=datetime.fromtimestamp(
                certificate.notBeforeUnix, tz=timezone.utc
            ),
            expires_at=datetime.fromtimestamp(
                certificate.notAfterUnix, tz=timezone.utc
            ),
        )
        # The CSR that produced it is not in the token, so there is no hash to
        # restore and none is invented. `enroll` reads the unset hash as "this
        # enrollment was recovered" and falls back to comparing the CSR's
        # public key against the one this certificate carries, which keeps the
        # idempotent replay working without a hash to compare.
        cluster.csr_hash = None
        cluster.current_csr_hash = None
        # The recovered key was certified by this authority before the
        # restart, so it is certified once already.
        self._certifiedPublicKeys.add(certificate.publicKey.public_bytes_raw())
        # The certificate also carries the identity UUID this authority
        # assigned the Security Controller before the restart. A live principal
        # keeps its UUID (OIDC design §16.4), so the recovered value is
        # remembered rather than a fresh one drawn at the next rotation.
        if certificate.certifiedIdentity is not None:
            self._identityUuids.setdefault(
                str(certificate.principal),
                certificate.certifiedIdentity.identityUuid,
            )
        logger.info(
            "recovered enrollment of cluster %s from an operational token after "
            "restart",
            cluster.cluster_id,
        )

    def _clusterIdForPrincipal(self, principal: str) -> uuid.UUID | None:
        for cluster in self._clusters.values():
            if securityControllerPrincipal(cluster.cluster_id) == principal:
                return cluster.cluster_id
        return None

    def _readLeafCertificateDer(self, bearer_token: str) -> bytes:
        """The `x5c` leaf DER of an already-verified service access token.

        Decoded with the same strict JOSE helper the verifier itself uses, and
        with the same RFC 7515 §4.1.6 rule that `x5c` entries are standard
        base64 rather than base64url. Nothing here re-decides trust: the token
        reached this point only by verifying, which parsed this very header and
        checked the leaf against this fake's anchor.
        """
        headerSegment = bearer_token.split(".")[0]
        try:
            header = decodeJsonObject(headerSegment, "invalid header")
            chain = header["x5c"]
            return base64.b64decode(chain[0], validate=True)
        except (JoseCodecError, KeyError, IndexError, TypeError, ValueError,
                binascii.Error) as error:
            raise Unauthorized(
                f"bearer token is not recognised: {error}", status=401
            ) from error

    def _authenticate(
        self, *, bearer_token: str, principal: str, kinds: tuple[str, ...]
    ) -> _Token:
        token = self._authenticateAnyCluster(bearer_token=bearer_token, kinds=kinds)
        if token.principal != principal:
            # SIM design §12: enroll or rotate for a cluster that is not the
            # token's is a policy refusal of a valid bearer.
            raise Unauthorized(
                f"token for {token.principal} may not act as {principal}",
                status=403,
            )
        return token

    def _verifyMintedToken(self, bearer_token: str) -> _Token:
        """Authenticate a real access token the caller minted for itself.

        Anything not handed out by `mintBootstrapToken` or
        `issueOperationalToken` must be a token minted locally under a
        delegation certificate this fake issued -- which is what the Security
        Controller actually presents once it is enrolled (design §4). It is
        verified the way the real frontend verifies it: full signature and
        claim verification against this fake's issuer key as the trust anchor.
        Accepting it on its shape instead would let a token signed by the wrong
        key, or carrying another principal's subject, pass a test that exists
        to prove it does not.

        The verified scope set, not a table of strings this fake handed out, is
        what tells a bootstrap token from an operational one: identity design
        §4 makes `BOOTSTRAP_SCOPE` the whole of that distinction, so a
        real token minted anywhere is classified the same way the backend would
        classify it.
        """
        try:
            verified = verifyServiceAccessToken(
                bearer_token,
                trust_anchors=[self._issuerKey.public_key()],
                nowUnix=int(self._now().timestamp()),
                config=ServiceTokenVerifierConfig(
                    audience=self._audience,
                    # Unified design §4.4: the `services` row, unless a test
                    # configured the ordinary audience here.
                    audience_policy=(
                        AudiencePolicy(ordinary=self._ordinaryAudience)
                        if self._audience == self._ordinaryAudience
                        else AudiencePolicy(
                            ordinary=self._ordinaryAudience, services=self._audience
                        )
                    ),
                    issuer=self._issuer,
                ),
            )
        except (InvalidServiceTokenError, ValueError) as error:
            raise Unauthorized(
                f"bearer token is not recognised: {error}", status=401
            ) from error
        kind = (
            BOOTSTRAP_TOKEN if BOOTSTRAP_SCOPE in verified.scopes else OPERATIONAL_TOKEN
        )
        return _Token(
            principal=str(verified.principal),
            kind=kind,
            expires_at=datetime.fromtimestamp(verified.expiresAtUnix, tz=timezone.utc),
            identity_uuid=(
                verified.certifiedIdentity.identityUuid
                if verified.certifiedIdentity is not None
                else None
            ),
        )

    def _adoptBootstrapIdentityUuid(self, token: _Token, principal: str) -> None:
        """Keep the Security Controller's UUID from its bootstrap certificate.

        In `fake` mode the bootstrap token is minted by the deploy path with
        this authority's own root (`deploy_orchestration.py`), and that path
        draws the Security Controller's identity UUID. The token reached here
        only by verifying against this root, so its certificate is a record of
        this authority's, never a caller's value -- the same reasoning as
        `_recoverEnrollmentFromToken`. Adopting it gives the Security
        Controller one identity UUID from bootstrap through every rotation
        (OIDC design §16.4: a live principal keeps its UUID). A UUID this
        process already holds for the principal is kept.
        """
        if token.kind != BOOTSTRAP_TOKEN or token.identity_uuid is None:
            return
        self._identityUuids.setdefault(principal, token.identity_uuid)

    def _requireCanonicalPrincipal(self, principal: str) -> ServicePrincipal:
        """Refuse a principal the certificate profile could not carry.

        `issueDelegationCertificate` raises `ValueError` for a principal that
        is not canonical, but every caller of this API catches `SimApiError`
        only, so an uncanonical principal has to arrive as a 400-class refusal
        rather than as an unhandled exception. Canonical is the shared
        parser's rule, which the issuer applies too: it now also refuses a
        CONNECTION principal whose name is not `impersonator`.
        """
        try:
            return parseServicePrincipal(principal)
        except InvalidServiceTokenError:
            raise SimApiError(
                f"{principal!r} is not a canonical service principal"
            ) from None

    def _requirePrincipalOfKind(
        self, principal: str, kind: NamespaceKind
    ) -> None:
        """Refuse a canonical principal from the wrong namespace (SIM design §8).

        Each certify route serves exactly one namespace kind: infrastructure
        CLUSTER, workload WORKLOAD. A principal of another kind is invalid
        input, so it is the same plain `SimApiError` (400 `BAD_REQUEST`) as an
        uncanonical one, never `Unauthorized` (SIM design §12).
        """
        parsed = self._requireCanonicalPrincipal(principal)
        if parsed.namespaceKind is not kind:
            raise SimApiError(
                f"{principal!r} is a {parsed.namespaceKind.value} principal; "
                f"this route certifies only {kind.value} principals"
            )

    def _csrCertifiesTheStoredKey(
        self, *, csr_der: bytes, certificate_der: bytes
    ) -> bool:
        """Does this CSR ask for the key the stored certificate already carries?

        Only consulted when the cluster has a certificate but no CSR hash,
        which is what a recovered enrollment looks like: the certificate came
        back out of an operational token, and the CSR that produced it was
        never in that token. The certificate names the public key it certified,
        so comparing the CSR's key to it decides the same thing the hash
        decides -- same key, therefore the idempotent replay -- without
        inventing a hash. The CSR has already been through `_loadVerifiedCsr`,
        so its key is a verified Ed25519 key that signed the request.
        """
        csrKey = x509.load_der_x509_csr(csr_der).public_key()
        if not isinstance(csrKey, ed25519.Ed25519PublicKey):
            return False
        certificateKey = parseDelegationCertificate(certificate_der).publicKey
        return csrKey.public_bytes_raw() == certificateKey.public_bytes_raw()

    def _loadVerifiedCsr(self, csr_der: bytes) -> bytes:
        """Reject a CSR the way the backend does, and hand back its DER.

        `issueDelegationCertificate` re-parses the DER, re-checks proof of
        possession and re-checks the key type itself; this exists so the fake
        keeps reporting a bad request as `SimApiError`, which is what the
        client contract says the backend returns, rather than the library's
        `ValueError`.
        """
        try:
            csr = x509.load_der_x509_csr(csr_der)
        except ValueError as error:
            raise SimApiError(f"certificate signing request is not valid DER: {error}")
        if not csr.is_signature_valid:
            raise SimApiError(
                "certificate signing request failed proof of possession: bad signature"
            )
        if not isinstance(csr.public_key(), ed25519.Ed25519PublicKey):
            raise SimApiError("certificate signing request key must be Ed25519")
        return csr_der

    def _issueCertificate(
        self,
        *,
        csr_der: bytes,
        principal: str,
        organization_id: uuid.UUID,
        lifetime: timedelta,
        identity_uuid: uuid.UUID | None = None,
    ) -> IssuedCertificate:
        """Issue through the shared library, as the real backend is to.

        SIM design §8 says the backend issues delegation certificates with
        `//lumecode/iam/service_identity_tokens`, so this fake does too rather
        than building a second certificate profile that drifts from it. Every
        certificate therefore carries the full profile of identity design §4.1,
        including the critical `BasicConstraints(ca=False)` and signing-only
        `KeyUsage` that `loadDelegationCertificate` requires, and the
        certified-identity profile of OIDC design §16.4: the identity UUID this
        fake resolved for `principal` itself, `organization_id`, and the
        `delegated` binding with no Grant. The request names the readable
        principal only. `identity_uuid` is the one exception, and only the
        workload route passes it: the selector it already checked with
        `_requireSelectedIncarnation`, which is the UUID this fake holds for
        the principal or, in the served authority, one it is adopting for a
        principal it holds none for.
        """
        publicKey = x509.load_der_x509_csr(csr_der).public_key()
        assert isinstance(publicKey, ed25519.Ed25519PublicKey)  # _loadVerifiedCsr
        publicKeyRaw = publicKey.public_bytes_raw()
        if publicKeyRaw in self._certifiedPublicKeys:
            # SIM design §11, §12: a key is certified exactly once.
            raise KeyAlreadyCertified(
                f"the public key of this request for {principal} has been "
                f"certified before; certify a freshly generated key"
            )
        certificate = self._issueCertificateOnce(
            csr_der=csr_der,
            principal=principal,
            organization_id=organization_id,
            lifetime=lifetime,
            identity_uuid=identity_uuid,
        )
        self._certifiedPublicKeys.add(publicKeyRaw)
        return certificate

    def _issueCertificateOnce(
        self,
        *,
        csr_der: bytes,
        principal: str,
        organization_id: uuid.UUID,
        lifetime: timedelta,
        identity_uuid: uuid.UUID | None,
    ) -> IssuedCertificate:
        """`_issueCertificate` after the once-per-key check."""
        issuedAt = self._now()
        expiresAt = issuedAt + lifetime
        if self.issueWithoutLeafProfile:
            return IssuedCertificate(
                certificate_der=self._issueWithoutLeafProfile(
                    csr_der=csr_der,
                    principal=principal,
                    issued_at=issuedAt,
                    lifetime=lifetime,
                ),
                issued_at=issuedAt,
                expires_at=expiresAt,
            )
        try:
            certificateDer = issueDelegationCertificate(
                csr_der=csr_der,
                principal=principal,
                issuer_private_key=self._issuerKey,
                issuer_common_name="fake-service-identity-manager",
                not_before=issuedAt,
                lifetime=lifetime,
                serial_number=next(self._certificateSerial),
                certified_identity=CertifiedIdentity(
                    identityUuid=(
                        identity_uuid
                        if identity_uuid is not None
                        else self._resolveIdentityUuid(principal)
                    ),
                    organizationId=organization_id,
                ),
            )
        except ValueError as error:
            # The issuing library treats its caller as trusted and reports
            # every violation as `ValueError`; the API frontend it stands in
            # for answers callers with `SimApiError`, so anything that reaches
            # here is a bad request, not a crash.
            raise SimApiError(f"certificate could not be issued: {error}") from None
        return IssuedCertificate(
            certificate_der=certificateDer,
            issued_at=issuedAt,
            expires_at=expiresAt,
        )

    def _resolveIdentityUuid(self, principal: str) -> uuid.UUID:
        """The identity UUID of `principal`, generated once and remembered.

        Keyed on the canonical spelling, so two spellings of one principal
        cannot be given two UUIDs; an uncanonical principal is refused by the
        issuer right after, so recording one here would only leave an entry no
        certificate ever carries -- it is not recorded.
        """
        try:
            canonical = str(parseServicePrincipal(principal))
        except InvalidServiceTokenError:
            return uuid.uuid4()
        identityUuid = self._identityUuids.get(canonical)
        if identityUuid is None:
            identityUuid = uuid.uuid4()
            self._identityUuids[canonical] = identityUuid
        return identityUuid

    def _requireSelectedIncarnation(
        self, principal: str, expected_identity_uuid: uuid.UUID
    ) -> None:
        """Refuse a selector this fake's one live incarnation does not hold.

        A principal this process holds a UUID for has that one live
        incarnation, and any other selector is `IDENTITY_UUID_MISMATCH`, as on
        SIM. A principal it holds none for is one it has not seen since it
        started: the served authority forgets every workload UUID when its pod
        restarts, while the Security Controller keeps the UUID it pinned for
        each running job and names it on every certification (Security
        Controller design §8.3, *Pin*). Drawing a fresh UUID there would be a
        mismatch, which ends the row for good (*End*), so one restart would
        cut every running job off its identity. The served authority, which
        sets `recover_enrollment_from_operational_tokens`, therefore adopts
        the selector as that principal's UUID, and the workload route
        certifies and records it. Without the flag -- every in-process caller
        -- the fake keeps SIM's strict rule: a selector for a principal it
        holds no UUID for is the mismatch.

        A selector that is another principal's UUID is still the mismatch:
        it is not this principal's live incarnation on SIM either, and
        adopting it would give two principals one UUID. The principal is
        canonical here; the kind check ran first.
        """
        canonical = str(parseServicePrincipal(principal))
        held = self._identityUuids.get(canonical)
        if held == expected_identity_uuid:
            return
        if (
            held is None
            and self._recoverEnrollmentFromOperationalTokens
            and expected_identity_uuid not in self._identityUuids.values()
        ):
            return
        raise WorkloadIncarnationEnded(
            WorkloadIncarnationEnded.IDENTITY_UUID_MISMATCH,
            f"the live incarnation of workload identity "
            f"{principal} is not {expected_identity_uuid}",
        )

    def _issueWithoutLeafProfile(
        self,
        *,
        csr_der: bytes,
        principal: str,
        issued_at: datetime,
        lifetime: timedelta,
    ) -> bytes:
        """A certificate with the SAN and nothing else. Test-only.

        Built by hand rather than through `issueDelegationCertificate`, because
        that function always emits the leaf profile -- which is the property
        under test. Everything else matches a real issue: the same issuer key,
        the same empty subject, the same critical URI SAN, the same validity, so
        the only thing wrong with it is the missing `BasicConstraints` and
        `KeyUsage`.
        """
        publicKey = x509.load_der_x509_csr(csr_der).public_key()
        return (
            x509.CertificateBuilder()
            .subject_name(x509.Name([]))
            .issuer_name(
                x509.Name(
                    [
                        x509.NameAttribute(
                            x509.oid.NameOID.COMMON_NAME,
                            "fake-service-identity-manager",
                        )
                    ]
                )
            )
            .add_extension(
                x509.SubjectAlternativeName(
                    [x509.UniformResourceIdentifier(principal)]
                ),
                critical=True,
            )
            .public_key(publicKey)
            .serial_number(next(self._certificateSerial))
            .not_valid_before(issued_at)
            .not_valid_after(issued_at + lifetime)
            .sign(self._issuerKey, None)
            .public_bytes(Encoding.DER)
        )
