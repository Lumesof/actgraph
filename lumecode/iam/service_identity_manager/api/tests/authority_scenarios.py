"""The Service Identity Manager frontend scenarios, written once.

Two things implement the frontend contract of `client.py`: `FakeSimApi`
in-process, and the fake identity authority binary
(`//lumecode/iam/service_identity_manager/fake_authority`) serving that same
fake over HTTP. The binary exists so a `fake`-mode cluster gets the behaviour
the Security Controller's tests already rely on, which is only true if the two
answer identically -- including the status codes, since the client turns a
status into the exception a caller branches on.

So every scenario here runs against a `SimApiScenarioHarness` rather than
against one implementation, and both suites run all of them: the in-process
suite in `test_contract.py`, the served suite in the binary's
`fake_authority_test.py`. A scenario that passed one way and not the other is
exactly the drift this module exists to catch.

Two constraints follow from being runnable over HTTP, and shape everything
below:

- **No injected clock.** The served fake reads real time, so a scenario asserts
  a certificate *lifetime* (`expires_at - issued_at`) rather than an absolute
  instant, and never advances a clock. The absolute-time and expiry cases stay
  in `test_contract.py`, where the clock is injectable.

The fakes delete nothing, so every scenario that needs a `DELETED` or
recreated incarnation (SIM design §8, *Certify workload pins an
incarnation*) runs through the harness's `delete_workload` and
`insert_live_incarnation` hooks, which only the real SIM's suites (gRPC and
over HTTP) provide; against the fakes those scenarios skip, saying why. The
fakes trust every principal too -- they evaluate no `workload.mintTokens`
policy and answer every WORKLOAD principal `LIVE` -- so the resolve scenarios
that need a principal the policy denies or a name that never existed are
gated on the same hooks and skip there with their own reasons.
- **No opaque tokens.** `mintBootstrapToken` and `issueOperationalToken` hand
  back strings the fake looks up in an in-process table; nothing over the wire
  can produce one. Every credential here is instead a real access token minted
  under a delegation certificate the authority's root key issued -- which is
  what a real Security Controller presents anyway -- so the two harnesses
  authenticate through the same code path.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Awaitable, Callable, Sequence
import itertools
import unittest
import uuid

from cryptography import x509
from cryptography.hazmat.primitives.asymmetric import ed25519
from cryptography.hazmat.primitives.serialization import Encoding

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
    SimApi,
    SimApiError,
    TransientSimApiError,
    Unauthorized,
    WorkloadIncarnation,
    WorkloadIncarnationEnded,
    WorkloadIncarnationState,
)
from lumecode.iam.service_identity_manager.api.fake import (
    securityControllerPrincipal,
)
from lumecode.iam.service_identity_tokens.bootstrap import (
    BOOTSTRAP_TOKEN_LIFETIME,
)
from lumecode.iam.service_identity_tokens.contract import (
    BOOTSTRAP_SCOPE,
    DEFAULT_SCOPE,
    CertifiedIdentity,
)
from lumecode.iam.service_identity_tokens.bootstrap import (
    mintSelfIssuedServiceAccessToken,
)
from lumecode.iam.service_identity_tokens.delegation import (
    parseDelegationCertificate,
)
from lumecode.iam.common.testing.token_env_fixture import TEST_AUDIENCE, TEST_ISSUER

__all__ = [
    "SCENARIOS",
    "SimApiScenarioHarness",
    "buildCsr",
    "certificatePrincipal",
    "certifiedIdentityUuid",
    "corruptSignature",
    "mintAuthorityAccessToken",
    "securityControllerIdentityUuid",
]

SEVENTY_TWO_HOURS = timedelta(hours=72)
SIX_HOURS = timedelta(hours=6)
#: The library's cap for a bootstrap-scoped token, read from it rather than
#: restated: a helper that minted a longer one would be rejected by the real
#: minter, and a shorter one would test a credential no deploy produces.
_BOOTSTRAP_LIFETIME = BOOTSTRAP_TOKEN_LIFETIME
_TOKEN_LIFETIME = timedelta(hours=1)

# Serial numbers for the ephemeral certificates the token helper issues. They
# only have to be positive and distinct within one issuer, and nothing verifies
# against them, so a process-wide counter is enough.
_serials = itertools.count(1)

# The identity UUID the root holder certifies for each cluster's Security
# Controller. Drawn once per cluster for the process, as the deploy path draws
# it once and the authority adopts it at enrollment (OIDC design §16.4), so a
# scenario's bootstrap and operational tokens name one continuous identity.
_securityControllerIdentities: dict[uuid.UUID, uuid.UUID] = {}


def securityControllerIdentityUuid(cluster_id: uuid.UUID) -> uuid.UUID:
    """The stable identity UUID this helper certifies for `cluster_id`'s
    Security Controller."""
    return _securityControllerIdentities.setdefault(cluster_id, uuid.uuid4())

#: The common name on the certificates this helper issues. Nothing verifies it
#: -- the anchor is the root public key -- so it exists to say, in a
#: certificate an engineer is reading, which authority issued it.
AUTHORITY_ISSUER_COMMON_NAME = "fake-service-identity-manager"



def buildCsr(key: ed25519.Ed25519PrivateKey, principal: str) -> bytes:
    """Build the DER PKCS#10 CSR the Security Controller sends.

    A Lumesof principal exceeds the 64-byte common-name limit, so it travels
    in a subject alternative name URI, as it does in the issued certificate.
    """
    return (
        x509.CertificateSigningRequestBuilder()
        .subject_name(x509.Name([]))
        .add_extension(
            x509.SubjectAlternativeName([x509.UniformResourceIdentifier(principal)]),
            critical=True,
        )
        .sign(key, None)
        .public_bytes(Encoding.DER)
    )


def certificatePrincipal(certificate_der: bytes) -> str:
    """The readable principal a certificate issued by the authority names.

    Read through the library's own parser, which knows both SAN shapes: the
    single URI of a certificate without the OIDC design §16.4 profile, and the
    email entry of one with it, whose URI names the identity UUID instead.
    """
    return str(parseDelegationCertificate(certificate_der).principal)


def certifiedPublicKeyRaw(certificate_der: bytes) -> bytes:
    """The raw Ed25519 public key a certificate certifies."""
    publicKey = x509.load_der_x509_certificate(certificate_der).public_key()
    assert isinstance(publicKey, ed25519.Ed25519PublicKey)
    return publicKey.public_bytes_raw()


def corruptSignature(csr_der: bytes) -> bytes:
    """Flip a bit in the trailing Ed25519 signature so the CSR stops verifying."""
    mutable = bytearray(csr_der)
    mutable[-1] ^= 0x01
    return bytes(mutable)


def mintAuthorityAccessToken(
    *,
    root_key: ed25519.Ed25519PrivateKey,
    cluster_id: uuid.UUID,
    organization_id: uuid.UUID,
    now: datetime,
    audience: str,
    scopes: Sequence[str] = (DEFAULT_SCOPE,),
    lifetime: timedelta | None = None,
    issuer: str = TEST_ISSUER,
) -> str:
    """Mint a service access token the way whoever holds the root key does.

    `issuer` is the token's `iss`: the authority's configured SIM issuer
    (unified design §4.5), the shared test environment's unless given.

    This is identity design §6.2 spelled out: generate an ephemeral Ed25519
    key, issue a delegation certificate for the cluster's Security Controller
    principal under the identity authority's root key, mint an access token
    with the two, and discard the private half so the token is the only thing
    that survives. In `fake` mode `lumectl` does exactly this to produce the
    bootstrap token it injects (Security Controller design §8.7); with
    `DEFAULT_SCOPE` it produces the operational credential the Security
    Controller would otherwise mint for itself after enrolling.

    It takes the root key rather than a `FakeSimApi` on purpose: it is the only
    way a test on the far side of an HTTP connection can produce a credential
    the served authority accepts, and it is what the non-test caller will hold.

    The sequence itself is not written here any more: it is
    `//lumecode/iam/service_identity_tokens:bootstrap`, the library the deploy
    path and Service Identity Manager both use. This wrapper is only the
    scope-and-lifetime defaulting scenarios want, and
    `test_theHelperAndTheLibraryAgreeOnScopeAndLifetime` pins that its
    bootstrap case is the library's bootstrap case.

    `audience` is required, as the library's is: the cluster routes verify the
    authority's identity audience, so a scenario names the one the authority
    under test was configured with (`SimApiScenarioHarness.audience`).

    The certificate always carries the identity profile (OIDC design §16.4),
    as the deploy path's does: the Security Controller's stable UUID from
    `securityControllerIdentityUuid` and `organization_id`, the cluster's
    organization, so the token carries the certified claims and the
    identity-UUID subject.
    """
    resolvedLifetime = (
        lifetime
        if lifetime is not None
        else (
            _BOOTSTRAP_LIFETIME
            if tuple(scopes) == (BOOTSTRAP_SCOPE,)
            else _TOKEN_LIFETIME
        )
    )
    return mintSelfIssuedServiceAccessToken(
        root_key=root_key,
        principal=securityControllerPrincipal(cluster_id),
        issuer_common_name=AUTHORITY_ISSUER_COMMON_NAME,
        audience=audience,
        scopes=scopes,
        lifetime=resolvedLifetime,
        now=now,
        serial_number=next(_serials),
        certified_identity=CertifiedIdentity(
            identityUuid=securityControllerIdentityUuid(cluster_id),
            organizationId=organization_id,
        ),
        issuer=issuer,
    ).token


@dataclass
class SimApiScenarioHarness:
    """One Service Identity Manager frontend, plus what it takes to call it.

    `api` is the frontend under test: the `FakeSimApi` itself in the in-process
    suite, a real `HttpxSimApiClient` pointed at the served binary in the other.
    `root_key` is the authority's delegation issuer key, which both suites hold
    because both build the authority from a key the test generated -- that is
    what makes one credential helper serve both.

    `recovers_enrollment_from_operational_tokens` says which of the two
    authorities is on the other end, and exists because one scenario family
    genuinely cannot answer the same way for both. The served fake identity
    authority sets `FakeSimApi`'s
    `recover_enrollment_from_operational_tokens` so a pod reschedule does not
    brick a `fake`-mode cluster, and the consequence is exact: an operational
    token minted under the authority's root, over a delegation certificate that
    root issued, *is* the evidence of a prior enrollment. `accessToken()` mints
    precisely such a token. So "rotate before enrolling" and the served
    authority's "rotate after a restart" are the same bytes, and no
    implementation can answer `NOT_ENROLLED` to one and succeed on the other.
    The flag makes that divergence a stated property of the authority under
    test rather than three scenarios quietly dropped from the served suite; the
    in-process fake leaves it false and still proves `NOT_ENROLLED`, which is
    what the Security Controller's own tests rely on.

    `audience` is the identity audience the authority under test verifies on
    its cluster routes (SIM design §5); `accessToken()` mints with it. It has no
    default, so every suite states which authority configuration it drives.

    `record_root_minted` is how a token minted here with the root stands in
    for the authority's own issuance where the authority keeps a record of
    every certificate it issued: the real SIM refuses a certificate it has no
    row for (unified design §10.8), so its suites pass the harness's
    `async_recordRootMinted`, which writes the certificate as SIM's issuance
    would. The scenarios mint through `async_accessToken()` and
    `async_bootstrapToken()`, which call it; the fakes keep no such record and
    leave it None. Nothing is recorded on the send path, so a certificate the
    authority itself issued is only ever recorded by the authority.

    `delete_workload` and `insert_live_incarnation` are the real SIM's
    incarnation hooks (SIM design §6, §8): the first deletes the named
    workload identity's live incarnation through the authority's own Delete;
    the second inserts a new live incarnation of a name whose incarnations are
    all deleted and returns its identity UUID. It writes the row straight into
    the database, the row Create now inserts for a deleted name (SIM design
    §11): a direct insert is cheaper than a Create, which needs a user token,
    and these scenarios test certification and resolution, not Create; Create
    of a deleted name is tested end to end in
    `frontend/tests/test_workload_identities_end_to_end.py`. The fakes delete
    nothing and leave both None, and the scenarios that need them skip there.
    """

    api: SimApi
    root_key: ed25519.Ed25519PrivateKey
    cluster_id: uuid.UUID
    organization_id: uuid.UUID
    now: Callable[[], datetime]
    audience: str
    recovers_enrollment_from_operational_tokens: bool = False
    record_root_minted: Callable[[str], Awaitable[object]] | None = None
    delete_workload: Callable[[str], Awaitable[object]] | None = None
    insert_live_incarnation: Callable[[str], Awaitable[uuid.UUID]] | None = None

    async def async_recorded(self, token: str) -> str:
        """`token`, minted with the root, recorded as the authority's own
        issuance when the harness records (class docstring)."""
        if self.record_root_minted is not None:
            await self.record_root_minted(token)
        return token

    async def async_accessToken(
        self,
        *,
        scopes: Sequence[str] = (DEFAULT_SCOPE,),
        cluster_id: uuid.UUID | None = None,
    ) -> str:
        """`accessToken()`, recorded (class docstring)."""
        return await self.async_recorded(
            self.accessToken(scopes=scopes, cluster_id=cluster_id)
        )

    async def async_bootstrapToken(self, *, cluster_id: uuid.UUID | None = None) -> str:
        """`bootstrapToken()`, recorded (class docstring)."""
        return await self.async_recorded(self.bootstrapToken(cluster_id=cluster_id))

    def accessToken(
        self,
        *,
        scopes: Sequence[str] = (DEFAULT_SCOPE,),
        cluster_id: uuid.UUID | None = None,
    ) -> str:
        return mintAuthorityAccessToken(
            root_key=self.root_key,
            cluster_id=self.cluster_id if cluster_id is None else cluster_id,
            organization_id=self.organization_id,
            now=self.now(),
            audience=self.audience,
            scopes=scopes,
        )

    def bootstrapToken(self, *, cluster_id: uuid.UUID | None = None) -> str:
        return self.accessToken(scopes=(BOOTSTRAP_SCOPE,), cluster_id=cluster_id)

    @property
    def principal(self) -> str:
        return securityControllerPrincipal(self.cluster_id)

    def servicePrincipal(self, name: str) -> str:
        return f"service:{name}@{self.organization_id}-workloads.lumesof.dev"

    def infrastructurePrincipal(self, name: str) -> str:
        return f"service:{name}@{self.cluster_id}-cluster.lumesof.dev"

    async def async_enroll(
        self, *, token: str, csr_der: bytes
    ) -> IssuedCertificate:
        return await self.api.async_enrollSecurityController(
            bearer_token=token,
            request=EnrollSecurityControllerRequest(
                cluster_id=self.cluster_id, csr_der=csr_der
            ),
        )

    async def async_enrollThisCluster(self) -> ed25519.Ed25519PrivateKey:
        """Bring the cluster to the enrolled state the certify routes need."""
        key = ed25519.Ed25519PrivateKey.generate()
        await self.async_enroll(
            token=await self.async_bootstrapToken(), csr_der=buildCsr(key, self.principal)
        )
        return key


def _assertLifetime(
    test: unittest.TestCase, issued: IssuedCertificate, expected: timedelta
) -> None:
    """Assert a certificate's lifetime without pinning an absolute instant.

    The served authority reads the wall clock, so `issued_at` is whatever the
    server thought the time was. The lifetime is the thing the design fixes,
    and it is asserted both on the `IssuedCertificate` envelope and on the
    X.509 validity window, because a frontend that reported one lifetime and
    certified another would renew on the wrong schedule.
    """
    test.assertEqual(issued.expires_at - issued.issued_at, expected)
    test.assertIsNotNone(issued.issued_at.tzinfo)
    test.assertIsNotNone(issued.expires_at.tzinfo)
    certificate = x509.load_der_x509_certificate(issued.certificate_der)
    notBefore = certificate.not_valid_before_utc
    notAfter = certificate.not_valid_after_utc
    test.assertEqual(notAfter - notBefore, expected)
    test.assertEqual(notBefore, issued.issued_at.astimezone(timezone.utc))


# --------------------------------------------------------------------- enroll


async def async_freshEnrollCertifiesTheCsrKeyForSeventyTwoHours(
    test: unittest.TestCase, harness: SimApiScenarioHarness
) -> None:
    key = ed25519.Ed25519PrivateKey.generate()

    issued = await harness.async_enroll(
        token=await harness.async_bootstrapToken(), csr_der=buildCsr(key, harness.principal)
    )

    test.assertEqual(
        certifiedPublicKeyRaw(issued.certificate_der),
        key.public_key().public_bytes_raw(),
    )
    test.assertEqual(certificatePrincipal(issued.certificate_der), harness.principal)
    _assertLifetime(test, issued, SEVENTY_TWO_HOURS)


async def async_sameCsrReplayReturnsByteIdenticalCertificate(
    test: unittest.TestCase, harness: SimApiScenarioHarness
) -> None:
    key = ed25519.Ed25519PrivateKey.generate()
    csrDer = buildCsr(key, harness.principal)

    first = await harness.async_enroll(token=await harness.async_bootstrapToken(), csr_der=csrDer)
    second = await harness.async_enroll(token=await harness.async_bootstrapToken(), csr_der=csrDer)

    test.assertEqual(first.certificate_der, second.certificate_der)
    test.assertEqual(first.issued_at, second.issued_at)
    test.assertEqual(first.expires_at, second.expires_at)


async def async_differentCsrIsRejectedAndLeavesTheStoredCertificate(
    test: unittest.TestCase, harness: SimApiScenarioHarness
) -> None:
    firstKey = ed25519.Ed25519PrivateKey.generate()
    secondKey = ed25519.Ed25519PrivateKey.generate()
    firstCsr = buildCsr(firstKey, harness.principal)
    issued = await harness.async_enroll(
        token=await harness.async_bootstrapToken(), csr_der=firstCsr
    )

    with test.assertRaises(AlreadyCertifiedDifferentCsr):
        await harness.async_enroll(
            token=await harness.async_bootstrapToken(),
            csr_der=buildCsr(secondKey, harness.principal),
        )

    replayed = await harness.async_enroll(
        token=await harness.async_bootstrapToken(), csr_der=firstCsr
    )
    test.assertEqual(replayed.certificate_der, issued.certificate_der)


async def async_csrWithBadSignatureIsAPlainBadRequest(
    test: unittest.TestCase, harness: SimApiScenarioHarness
) -> None:
    key = ed25519.Ed25519PrivateKey.generate()
    corrupted = corruptSignature(buildCsr(key, harness.principal))
    test.assertFalse(x509.load_der_x509_csr(corrupted).is_signature_valid)

    with test.assertRaises(SimApiError) as caught:
        await harness.async_enroll(token=await harness.async_bootstrapToken(), csr_der=corrupted)
    # Every named subclass means something a caller acts on: retry, stop,
    # re-enroll. A rejected CSR is none of those, so it must arrive as the base
    # class, which is what makes 400 rather than 409 or 5xx the right status.
    test.assertNotIsInstance(
        caught.exception,
        (
            AlreadyCertifiedDifferentCsr,
            NotEnrolled,
            TransientSimApiError,
            Unauthorized,
        ),
    )

    # Nothing was committed: the next valid enrollment is a fresh issue.
    issued = await harness.async_enroll(
        token=await harness.async_bootstrapToken(), csr_der=buildCsr(key, harness.principal)
    )
    test.assertEqual(
        certifiedPublicKeyRaw(issued.certificate_der),
        key.public_key().public_bytes_raw(),
    )


async def async_aTokenForAnotherClusterCannotEnrollThisOne(
    test: unittest.TestCase, harness: SimApiScenarioHarness
) -> None:
    key = ed25519.Ed25519PrivateKey.generate()
    foreignToken = await harness.async_bootstrapToken(cluster_id=uuid.uuid4())

    with test.assertRaises(Unauthorized):
        await harness.async_enroll(
            token=foreignToken, csr_der=buildCsr(key, harness.principal)
        )


async def async_enrollWithNoCredentialIsUnauthorized(
    test: unittest.TestCase, harness: SimApiScenarioHarness
) -> None:
    key = ed25519.Ed25519PrivateKey.generate()

    with test.assertRaises(Unauthorized):
        await harness.async_enroll(
            token="not-a-token", csr_der=buildCsr(key, harness.principal)
        )


# --------------------------------------------------------------------- rotate


async def async_rotationBeforeEnrollmentRaisesNotEnrolled(
    test: unittest.TestCase, harness: SimApiScenarioHarness
) -> None:
    """Rotation needs an enrollment -- unless the authority can recover one.

    An authority that recovers enrollment from its own operational tokens
    cannot refuse here: the credential presented is exactly the one a restarted
    fake identity authority is required to accept. See the harness docstring;
    the assertion swaps rather than the scenario being skipped, so the served
    suite still drives this request over HTTP and still fails if the status
    mapping breaks.
    """
    key = ed25519.Ed25519PrivateKey.generate()
    request = RotateSecurityControllerRequest(
        cluster_id=harness.cluster_id,
        csr_der=buildCsr(key, harness.principal),
    )

    if harness.recovers_enrollment_from_operational_tokens:
        rotated = await harness.api.async_rotateSecurityController(
            bearer_token=await harness.async_accessToken(), request=request
        )
        test.assertEqual(
            certificatePrincipal(rotated.certificate_der), harness.principal
        )
        test.assertEqual(
            certifiedPublicKeyRaw(rotated.certificate_der),
            key.public_key().public_bytes_raw(),
        )
        return

    with test.assertRaises(NotEnrolled):
        await harness.api.async_rotateSecurityController(
            bearer_token=await harness.async_accessToken(), request=request
        )


async def async_rotationWithABootstrapScopedTokenIsUnauthorized(
    test: unittest.TestCase, harness: SimApiScenarioHarness
) -> None:
    await harness.async_enrollThisCluster()
    replacementKey = ed25519.Ed25519PrivateKey.generate()
    request = RotateSecurityControllerRequest(
        cluster_id=harness.cluster_id,
        csr_der=buildCsr(replacementKey, harness.principal),
    )

    with test.assertRaises(Unauthorized):
        await harness.api.async_rotateSecurityController(
            bearer_token=await harness.async_bootstrapToken(), request=request
        )

    # The same shape and the same signer, differing only in the scope claim, is
    # accepted: it is `BOOTSTRAP_SCOPE` that is refused, not the credential.
    rotated = await harness.api.async_rotateSecurityController(
        bearer_token=await harness.async_accessToken(), request=request
    )
    test.assertEqual(
        certificatePrincipal(rotated.certificate_der), harness.principal
    )


async def async_rotationAfterEnrollmentCertifiesTheNewKey(
    test: unittest.TestCase, harness: SimApiScenarioHarness
) -> None:
    await harness.async_enrollThisCluster()
    replacementKey = ed25519.Ed25519PrivateKey.generate()

    rotated = await harness.api.async_rotateSecurityController(
        bearer_token=await harness.async_accessToken(),
        request=RotateSecurityControllerRequest(
            cluster_id=harness.cluster_id,
            csr_der=buildCsr(replacementKey, harness.principal),
        ),
    )

    test.assertEqual(
        certifiedPublicKeyRaw(rotated.certificate_der),
        replacementKey.public_key().public_bytes_raw(),
    )
    _assertLifetime(test, rotated, SEVENTY_TWO_HOURS)


# -------------------------------------------------------------------- certify


async def async_certifyWorkloadKeyIsIdempotentAndSixHours(
    test: unittest.TestCase, harness: SimApiScenarioHarness
) -> None:
    await harness.async_enrollThisCluster()
    operational = await harness.async_accessToken()
    key = ed25519.Ed25519PrivateKey.generate()
    servicePrincipal = harness.servicePrincipal("reporting")
    request = CertifyWorkloadKeyRequest(
        workload_principal=servicePrincipal,
        csr_der=buildCsr(key, servicePrincipal),
        idempotency_key="reporting-generation-1",
    )

    first = await harness.api.async_certifyWorkloadKey(
        bearer_token=operational, request=request
    )
    second = await harness.api.async_certifyWorkloadKey(
        bearer_token=operational, request=request
    )

    test.assertEqual(first.certificate_der, second.certificate_der)
    test.assertEqual(
        certificatePrincipal(first.certificate_der), servicePrincipal
    )
    _assertLifetime(test, first, SIX_HOURS)


async def async_certifyWorkloadKeyBeforeEnrollmentRaisesNotEnrolled(
    test: unittest.TestCase, harness: SimApiScenarioHarness
) -> None:
    key = ed25519.Ed25519PrivateKey.generate()
    servicePrincipal = harness.servicePrincipal("reporting")
    request = CertifyWorkloadKeyRequest(
        workload_principal=servicePrincipal,
        csr_der=buildCsr(key, servicePrincipal),
        idempotency_key="reporting-generation-1",
    )

    if harness.recovers_enrollment_from_operational_tokens:
        # See the harness docstring: this token is proof of enrollment to a
        # restarted fake identity authority, so it certifies straight away.
        recovered = await harness.api.async_certifyWorkloadKey(
            bearer_token=await harness.async_accessToken(), request=request
        )
        _assertLifetime(test, recovered, SIX_HOURS)
        test.assertEqual(
            certificatePrincipal(recovered.certificate_der), servicePrincipal
        )
        return

    with test.assertRaises(NotEnrolled):
        await harness.api.async_certifyWorkloadKey(
            bearer_token=await harness.async_accessToken(), request=request
        )

    # Nothing was recorded, so the same idempotency key issues fresh once the
    # cluster is enrolled.
    await harness.async_enrollThisCluster()
    issued = await harness.api.async_certifyWorkloadKey(
        bearer_token=await harness.async_accessToken(), request=request
    )
    _assertLifetime(test, issued, SIX_HOURS)


async def async_certifyWorkloadKeyRefusesABootstrapScopedToken(
    test: unittest.TestCase, harness: SimApiScenarioHarness
) -> None:
    await harness.async_enrollThisCluster()
    servicePrincipal = harness.servicePrincipal("reporting")
    key = ed25519.Ed25519PrivateKey.generate()
    request = CertifyWorkloadKeyRequest(
        workload_principal=servicePrincipal,
        csr_der=buildCsr(key, servicePrincipal),
        idempotency_key="reporting-generation-1",
    )

    with test.assertRaises(Unauthorized) as refused:
        await harness.api.async_certifyWorkloadKey(
            bearer_token=await harness.async_bootstrapToken(), request=request
        )
    # A valid bearer of the wrong scope, refused by policy (SIM design §12).
    test.assertEqual(refused.exception.status, 403)

    issued = await harness.api.async_certifyWorkloadKey(
        bearer_token=await harness.async_accessToken(), request=request
    )
    test.assertEqual(
        certificatePrincipal(issued.certificate_der), servicePrincipal
    )


async def async_certifyWorkloadKeyRefusesANonWorkloadPrincipal(
    test: unittest.TestCase, harness: SimApiScenarioHarness
) -> None:
    """The workload route certifies WORKLOAD principals only (SIM design §8).

    A cluster principal and the connection impersonator are both canonical,
    so only the kind rule refuses them. They share the idempotency key the
    workload principal then certifies under, so the refusals are also shown to
    have recorded nothing: a stored refusal would replay here.
    """
    await harness.async_enrollThisCluster()
    operational = await harness.async_accessToken()
    key = ed25519.Ed25519PrivateKey.generate()
    refused = (
        harness.infrastructurePrincipal("reporting"),
        f"service:impersonator@{uuid.uuid4()}-connection.lumesof.dev",
    )

    for principal in refused:
        with test.subTest(principal=principal):
            with test.assertRaises(SimApiError) as caught:
                await harness.api.async_certifyWorkloadKey(
                    bearer_token=operational,
                    request=CertifyWorkloadKeyRequest(
                        workload_principal=principal,
                        csr_der=buildCsr(key, principal),
                        idempotency_key="reporting-generation-1",
                    ),
                )
            _assertPlainBadRequest(test, caught.exception)

    workloadPrincipal = (
        f"service:reporting@{harness.organization_id}-workloads.lumesof.dev"
    )
    issued = await harness.api.async_certifyWorkloadKey(
        bearer_token=operational,
        request=CertifyWorkloadKeyRequest(
            workload_principal=workloadPrincipal,
            csr_der=buildCsr(key, workloadPrincipal),
            idempotency_key="reporting-generation-1",
        ),
    )
    test.assertEqual(certificatePrincipal(issued.certificate_der), workloadPrincipal)
    _assertLifetime(test, issued, SIX_HOURS)


def _assertPlainBadRequest(test: unittest.TestCase, error: SimApiError) -> None:
    """A refusal that is invalid input arrives as the base class (400).

    Every named subclass means something a caller acts on -- retry, stop,
    re-enroll, re-authenticate -- and a principal of the wrong kind is none of
    those (SIM design §12), so it must be neither `Unauthorized` nor a
    conflict.
    """
    test.assertNotIsInstance(
        error,
        (
            AlreadyCertifiedDifferentCsr,
            NotEnrolled,
            TransientSimApiError,
            Unauthorized,
            WorkloadIncarnationEnded,
        ),
    )


async def async_certifyInfrastructureKeyRejectsAForeignPrincipal(
    test: unittest.TestCase, harness: SimApiScenarioHarness
) -> None:
    await harness.async_enrollThisCluster()
    operational = await harness.async_accessToken()
    key = ed25519.Ed25519PrivateKey.generate()
    foreignPrincipal = f"service:flow-server@{uuid.uuid4()}-cluster.lumesof.dev"

    with test.assertRaises(Unauthorized) as refused:
        await harness.api.async_certifyInfrastructureKey(
            bearer_token=operational,
            request=CertifyInfrastructureKeyRequest(
                target_principal=foreignPrincipal,
                csr_der=buildCsr(key, foreignPrincipal),
                idempotency_key="flow-server-1",
            ),
        )
    # The bearer is valid; the target is another cluster's (SIM design §12).
    test.assertEqual(refused.exception.status, 403)

    localPrincipal = harness.infrastructurePrincipal("flow-server")
    issued = await harness.api.async_certifyInfrastructureKey(
        bearer_token=operational,
        request=CertifyInfrastructureKeyRequest(
            target_principal=localPrincipal,
            csr_der=buildCsr(key, localPrincipal),
            idempotency_key="flow-server-1",
        ),
    )
    test.assertEqual(certificatePrincipal(issued.certificate_der), localPrincipal)
    _assertLifetime(test, issued, SEVENTY_TWO_HOURS)


async def async_certifyInfrastructureKeyBeforeEnrollmentRaisesNotEnrolled(
    test: unittest.TestCase, harness: SimApiScenarioHarness
) -> None:
    key = ed25519.Ed25519PrivateKey.generate()
    localPrincipal = harness.infrastructurePrincipal("flow-server")
    request = CertifyInfrastructureKeyRequest(
        target_principal=localPrincipal,
        csr_der=buildCsr(key, localPrincipal),
        idempotency_key="flow-server-1",
    )

    if harness.recovers_enrollment_from_operational_tokens:
        # See the harness docstring.
        recovered = await harness.api.async_certifyInfrastructureKey(
            bearer_token=await harness.async_accessToken(), request=request
        )
        test.assertEqual(
            certificatePrincipal(recovered.certificate_der), localPrincipal
        )
        return

    with test.assertRaises(NotEnrolled):
        await harness.api.async_certifyInfrastructureKey(
            bearer_token=await harness.async_accessToken(), request=request
        )

    await harness.async_enrollThisCluster()
    issued = await harness.api.async_certifyInfrastructureKey(
        bearer_token=await harness.async_accessToken(), request=request
    )
    test.assertEqual(certificatePrincipal(issued.certificate_der), localPrincipal)


async def async_certifyInfrastructureKeyRefusesABootstrapScopedToken(
    test: unittest.TestCase, harness: SimApiScenarioHarness
) -> None:
    await harness.async_enrollThisCluster()
    localPrincipal = harness.infrastructurePrincipal("flow-server")
    key = ed25519.Ed25519PrivateKey.generate()
    request = CertifyInfrastructureKeyRequest(
        target_principal=localPrincipal,
        csr_der=buildCsr(key, localPrincipal),
        idempotency_key="flow-server-1",
    )

    with test.assertRaises(Unauthorized) as refused:
        await harness.api.async_certifyInfrastructureKey(
            bearer_token=await harness.async_bootstrapToken(), request=request
        )
    test.assertEqual(refused.exception.status, 403)

    issued = await harness.api.async_certifyInfrastructureKey(
        bearer_token=await harness.async_accessToken(), request=request
    )
    test.assertEqual(certificatePrincipal(issued.certificate_der), localPrincipal)


async def async_certifyInfrastructureKeyRefusesANonClusterPrincipal(
    test: unittest.TestCase, harness: SimApiScenarioHarness
) -> None:
    """The infrastructure route certifies CLUSTER principals only (SIM design §8).

    A workload principal is invalid input, so it is a 400 rather than the
    `Unauthorized` a foreign cluster's principal gets: the kind is checked
    before ownership.
    """
    await harness.async_enrollThisCluster()
    operational = await harness.async_accessToken()
    key = ed25519.Ed25519PrivateKey.generate()
    workloadPrincipal = (
        f"service:flow-server@{harness.organization_id}-workloads.lumesof.dev"
    )

    with test.assertRaises(SimApiError) as caught:
        await harness.api.async_certifyInfrastructureKey(
            bearer_token=operational,
            request=CertifyInfrastructureKeyRequest(
                target_principal=workloadPrincipal,
                csr_der=buildCsr(key, workloadPrincipal),
                idempotency_key="flow-server-1",
            ),
        )
    _assertPlainBadRequest(test, caught.exception)

    localPrincipal = harness.infrastructurePrincipal("flow-server")
    issued = await harness.api.async_certifyInfrastructureKey(
        bearer_token=operational,
        request=CertifyInfrastructureKeyRequest(
            target_principal=localPrincipal,
            csr_der=buildCsr(key, localPrincipal),
            idempotency_key="flow-server-1",
        ),
    )
    test.assertEqual(certificatePrincipal(issued.certificate_der), localPrincipal)


async def async_certifyInfrastructureKeyRefusesTheClustersOwnSecurityController(
    test: unittest.TestCase, harness: SimApiScenarioHarness
) -> None:
    """Infra certify of the cluster's own security-controller is a bad request.

    `security-controller` is reserved in the cluster namespace:
    `RotateSecurityController` owns that certificate (SIM design §8), so a
    second one minted here would be an SC credential the enrollment never saw.
    The refusal is invalid input (400), not `Unauthorized`, which the Security
    Controller treats as terminal for its token. The same idempotency key then
    certifies a real infrastructure principal, so the refusal recorded nothing.
    """
    await harness.async_enrollThisCluster()
    operational = await harness.async_accessToken()
    key = ed25519.Ed25519PrivateKey.generate()
    reserved = securityControllerPrincipal(harness.cluster_id)
    test.assertEqual(reserved, harness.infrastructurePrincipal("security-controller"))

    with test.assertRaises(SimApiError) as caught:
        await harness.api.async_certifyInfrastructureKey(
            bearer_token=operational,
            request=CertifyInfrastructureKeyRequest(
                target_principal=reserved,
                csr_der=buildCsr(key, reserved),
                idempotency_key="flow-server-1",
            ),
        )
    _assertPlainBadRequest(test, caught.exception)

    localPrincipal = harness.infrastructurePrincipal("flow-server")
    issued = await harness.api.async_certifyInfrastructureKey(
        bearer_token=operational,
        request=CertifyInfrastructureKeyRequest(
            target_principal=localPrincipal,
            csr_der=buildCsr(key, localPrincipal),
            idempotency_key="flow-server-1",
        ),
    )
    test.assertEqual(certificatePrincipal(issued.certificate_der), localPrincipal)


async def async_certifyInfrastructureKeyAdmitsOnlyNamedPrincipals(
    test: unittest.TestCase, harness: SimApiScenarioHarness
) -> None:
    """Infra certify admits only the allowlisted names (SIM design §8).

    `flow-server` and `image-puller` are certified; any other CLUSTER name in
    the caller's own cluster is invalid input (400), not `Unauthorized`. The
    refused name's idempotency key then certifies an allowlisted principal, so
    the refusal recorded nothing.
    """
    await harness.async_enrollThisCluster()
    operational = await harness.async_accessToken()
    for name in ("flow-server", "image-puller"):
        with test.subTest(name=name):
            key = ed25519.Ed25519PrivateKey.generate()
            principal = harness.infrastructurePrincipal(name)
            issued = await harness.api.async_certifyInfrastructureKey(
                bearer_token=operational,
                request=CertifyInfrastructureKeyRequest(
                    target_principal=principal,
                    csr_der=buildCsr(key, principal),
                    idempotency_key=f"{name}-1",
                ),
            )
            test.assertEqual(certificatePrincipal(issued.certificate_der), principal)
            _assertLifetime(test, issued, SEVENTY_TWO_HOURS)

    key = ed25519.Ed25519PrivateKey.generate()
    refused = harness.infrastructurePrincipal("scheduler")
    with test.assertRaises(SimApiError) as caught:
        await harness.api.async_certifyInfrastructureKey(
            bearer_token=operational,
            request=CertifyInfrastructureKeyRequest(
                target_principal=refused,
                csr_der=buildCsr(key, refused),
                idempotency_key="scheduler-1",
            ),
        )
    _assertPlainBadRequest(test, caught.exception)

    localPrincipal = harness.infrastructurePrincipal("image-puller")
    issued = await harness.api.async_certifyInfrastructureKey(
        bearer_token=operational,
        request=CertifyInfrastructureKeyRequest(
            target_principal=localPrincipal,
            csr_der=buildCsr(key, localPrincipal),
            idempotency_key="scheduler-1",
        ),
    )
    test.assertEqual(certificatePrincipal(issued.certificate_der), localPrincipal)


# ------------------------------------------------------------------- audience


async def async_fleetAudienceTokenIsRefusedOnEveryClusterRoute(
    test: unittest.TestCase, harness: SimApiScenarioHarness
) -> None:
    """A `TEST_AUDIENCE` token is refused by all four certificate routes (SIM §5).

    Every other credential here is genuine -- the harness cluster's Security
    Controller principal, under the authority's root, with the scope the route
    admits -- so the audience is the one thing that differs from a token the
    route accepts. This is the replay the identity audience closes: any service
    holding a fleet token could otherwise present it at a certify route.

    Nothing the refused calls asked for may exist afterwards. Each route is
    then driven with the harness audience and answers as it does for a first
    request: enroll issues for a fresh key (not a replay of an earlier
    certificate), and each certify route issues for the CSR key under the same
    idempotency key, which a recorded refusal would have bound. An authority
    that recorded the refused enrollment would answer
    `AlreadyCertifiedDifferentCsr` to the fresh key's enroll.
    """
    if harness.audience == TEST_AUDIENCE:
        test.fail(
            "the harness verifies TEST_AUDIENCE, so this scenario cannot tell "
            "the two audiences apart"
        )

    # Recorded, so the audience is what the authority refuses, not an
    # unrecorded certificate.
    async def async_fleetToken(scopes: Sequence[str]) -> str:
        return await harness.async_recorded(
            mintAuthorityAccessToken(
                root_key=harness.root_key,
                cluster_id=harness.cluster_id,
                organization_id=harness.organization_id,
                now=harness.now(),
                audience=TEST_AUDIENCE,
                scopes=scopes,
            )
        )

    enrollKey = ed25519.Ed25519PrivateKey.generate()
    enrollCsr = buildCsr(enrollKey, harness.principal)
    with test.assertRaises(Unauthorized):
        await harness.async_enroll(
            token=await async_fleetToken((BOOTSTRAP_SCOPE,)), csr_der=enrollCsr
        )
    # The operational scope is admitted by enroll too; the audience still is not.
    with test.assertRaises(Unauthorized):
        await harness.async_enroll(
            token=await async_fleetToken((DEFAULT_SCOPE,)), csr_der=enrollCsr
        )

    rotateKey = ed25519.Ed25519PrivateKey.generate()
    rotateRequest = RotateSecurityControllerRequest(
        cluster_id=harness.cluster_id,
        csr_der=buildCsr(rotateKey, harness.principal),
    )
    workloadPrincipal = harness.servicePrincipal("reporting")
    workloadKey = ed25519.Ed25519PrivateKey.generate()
    workloadRequest = CertifyWorkloadKeyRequest(
        workload_principal=workloadPrincipal,
        csr_der=buildCsr(workloadKey, workloadPrincipal),
        idempotency_key="audience-reporting-1",
    )
    infrastructurePrincipal = harness.infrastructurePrincipal("flow-server")
    infrastructureKey = ed25519.Ed25519PrivateKey.generate()
    infrastructureRequest = CertifyInfrastructureKeyRequest(
        target_principal=infrastructurePrincipal,
        csr_der=buildCsr(infrastructureKey, infrastructurePrincipal),
        idempotency_key="audience-flow-server-1",
    )
    operationalFleetToken = await async_fleetToken((DEFAULT_SCOPE,))
    with test.assertRaises(Unauthorized):
        await harness.api.async_rotateSecurityController(
            bearer_token=operationalFleetToken, request=rotateRequest
        )
    with test.assertRaises(Unauthorized):
        await harness.api.async_certifyWorkloadKey(
            bearer_token=operationalFleetToken, request=workloadRequest
        )
    with test.assertRaises(Unauthorized):
        await harness.api.async_certifyInfrastructureKey(
            bearer_token=operationalFleetToken, request=infrastructureRequest
        )

    # Not enrolled by any of the above: the bootstrap token of the right
    # audience enrolls a fresh key, for the full 72 hours. A different CSR is
    # what tells a recorded refusal apart -- the refused CSR would replay.
    freshEnrollKey = ed25519.Ed25519PrivateKey.generate()
    enrolled = await harness.async_enroll(
        token=await harness.async_bootstrapToken(),
        csr_der=buildCsr(freshEnrollKey, harness.principal),
    )
    test.assertEqual(
        certifiedPublicKeyRaw(enrolled.certificate_der),
        freshEnrollKey.public_key().public_bytes_raw(),
    )
    _assertLifetime(test, enrolled, SEVENTY_TWO_HOURS)

    operational = await harness.async_accessToken()
    rotated = await harness.api.async_rotateSecurityController(
        bearer_token=operational, request=rotateRequest
    )
    test.assertEqual(
        certifiedPublicKeyRaw(rotated.certificate_der),
        rotateKey.public_key().public_bytes_raw(),
    )
    workload = await harness.api.async_certifyWorkloadKey(
        bearer_token=operational, request=workloadRequest
    )
    test.assertEqual(certificatePrincipal(workload.certificate_der), workloadPrincipal)
    test.assertEqual(
        certifiedPublicKeyRaw(workload.certificate_der),
        workloadKey.public_key().public_bytes_raw(),
    )
    infrastructure = await harness.api.async_certifyInfrastructureKey(
        bearer_token=operational, request=infrastructureRequest
    )
    test.assertEqual(
        certificatePrincipal(infrastructure.certificate_der), infrastructurePrincipal
    )
    test.assertEqual(
        certifiedPublicKeyRaw(infrastructure.certificate_der),
        infrastructureKey.public_key().public_bytes_raw(),
    )


# ------------------------------------------------------- a key certified once


async def async_aKeyCertifiedOnceIsRefusedUnderANewIdempotencyKey(
    test: unittest.TestCase, harness: SimApiScenarioHarness
) -> None:
    """SIM design §11, §12: a key is certified exactly once, on any route.

    The exact retry -- same caller, same CSR, same idempotency key -- is the
    one way a key is answered twice, and it answers with the same certificate.
    """
    await harness.async_enrollThisCluster()
    operational = await harness.async_accessToken()
    key = ed25519.Ed25519PrivateKey.generate()
    servicePrincipal = harness.servicePrincipal("reporting")
    request = CertifyWorkloadKeyRequest(
        workload_principal=servicePrincipal,
        csr_der=buildCsr(key, servicePrincipal),
        idempotency_key="reporting-generation-1",
    )
    first = await harness.api.async_certifyWorkloadKey(
        bearer_token=operational, request=request
    )

    with test.assertRaises(KeyAlreadyCertified):
        await harness.api.async_certifyWorkloadKey(
            bearer_token=operational,
            request=CertifyWorkloadKeyRequest(
                workload_principal=servicePrincipal,
                csr_der=request.csr_der,
                idempotency_key="reporting-generation-2",
            ),
        )
    # The same key under another principal and another route is the same key.
    infrastructurePrincipal = harness.infrastructurePrincipal("flow-server")
    with test.assertRaises(KeyAlreadyCertified):
        await harness.api.async_certifyInfrastructureKey(
            bearer_token=operational,
            request=CertifyInfrastructureKeyRequest(
                target_principal=infrastructurePrincipal,
                csr_der=buildCsr(key, infrastructurePrincipal),
                idempotency_key="flow-server-generation-1",
            ),
        )

    retried = await harness.api.async_certifyWorkloadKey(
        bearer_token=operational, request=request
    )
    test.assertEqual(retried.certificate_der, first.certificate_der)

    # A fresh key under the refused idempotency key is a new certification.
    freshKey = ed25519.Ed25519PrivateKey.generate()
    renewed = await harness.api.async_certifyWorkloadKey(
        bearer_token=operational,
        request=CertifyWorkloadKeyRequest(
            workload_principal=servicePrincipal,
            csr_der=buildCsr(freshKey, servicePrincipal),
            idempotency_key="reporting-generation-2",
        ),
    )
    test.assertEqual(
        certifiedPublicKeyRaw(renewed.certificate_der),
        freshKey.public_key().public_bytes_raw(),
    )


async def async_rotationRefusesAKeyCertifiedBefore(
    test: unittest.TestCase, harness: SimApiScenarioHarness
) -> None:
    """Rotation certifies a fresh key; its lost-response retry still answers."""
    enrolledKey = await harness.async_enrollThisCluster()
    replacementKey = ed25519.Ed25519PrivateKey.generate()
    replacementCsr = buildCsr(replacementKey, harness.principal)

    rotated = await harness.api.async_rotateSecurityController(
        bearer_token=await harness.async_accessToken(),
        request=RotateSecurityControllerRequest(
            cluster_id=harness.cluster_id, csr_der=replacementCsr
        ),
    )
    retried = await harness.api.async_rotateSecurityController(
        bearer_token=await harness.async_accessToken(),
        request=RotateSecurityControllerRequest(
            cluster_id=harness.cluster_id, csr_der=replacementCsr
        ),
    )
    test.assertEqual(retried.certificate_der, rotated.certificate_der)

    # Rotating back onto the enrolled key would re-certify it.
    with test.assertRaises(KeyAlreadyCertified):
        await harness.api.async_rotateSecurityController(
            bearer_token=await harness.async_accessToken(),
            request=RotateSecurityControllerRequest(
                cluster_id=harness.cluster_id,
                csr_der=buildCsr(enrolledKey, harness.principal),
            ),
        )

    # So would rotating onto a key certified on another route.
    workloadKey = ed25519.Ed25519PrivateKey.generate()
    servicePrincipal = harness.servicePrincipal("reporting")
    await harness.api.async_certifyWorkloadKey(
        bearer_token=await harness.async_accessToken(),
        request=CertifyWorkloadKeyRequest(
            workload_principal=servicePrincipal,
            csr_der=buildCsr(workloadKey, servicePrincipal),
            idempotency_key="reporting-generation-1",
        ),
    )
    with test.assertRaises(KeyAlreadyCertified):
        await harness.api.async_rotateSecurityController(
            bearer_token=await harness.async_accessToken(),
            request=RotateSecurityControllerRequest(
                cluster_id=harness.cluster_id,
                csr_der=buildCsr(workloadKey, harness.principal),
            ),
        )


async def async_anIdempotencyKeyReusedWithADifferentCsrIsRefused(
    test: unittest.TestCase, harness: SimApiScenarioHarness
) -> None:
    """SIM design §8, §12: `(caller, idempotency_key)` names one request.

    The same key with a different CSR, or on the other certify route, is
    `IDEMPOTENCY_KEY_REUSED`, which the client contract surfaces as the base
    `SimApiError`; it never replays the certificate issued for the first CSR.
    The first request still replays.
    """
    await harness.async_enrollThisCluster()
    operational = await harness.async_accessToken()
    servicePrincipal = harness.servicePrincipal("reporting")
    first = CertifyWorkloadKeyRequest(
        workload_principal=servicePrincipal,
        csr_der=buildCsr(ed25519.Ed25519PrivateKey.generate(), servicePrincipal),
        idempotency_key="reporting-generation-1",
    )
    issued = await harness.api.async_certifyWorkloadKey(
        bearer_token=operational, request=first
    )

    otherKey = ed25519.Ed25519PrivateKey.generate()
    with test.assertRaises(SimApiError) as differentCsr:
        await harness.api.async_certifyWorkloadKey(
            bearer_token=operational,
            request=CertifyWorkloadKeyRequest(
                workload_principal=servicePrincipal,
                csr_der=buildCsr(otherKey, servicePrincipal),
                idempotency_key=first.idempotency_key,
            ),
        )
    _assertPlainBadRequest(test, differentCsr.exception)
    test.assertNotIsInstance(differentCsr.exception, KeyAlreadyCertified)

    infrastructurePrincipal = harness.infrastructurePrincipal("flow-server")
    with test.assertRaises(SimApiError) as otherRoute:
        await harness.api.async_certifyInfrastructureKey(
            bearer_token=operational,
            request=CertifyInfrastructureKeyRequest(
                target_principal=infrastructurePrincipal,
                csr_der=buildCsr(otherKey, infrastructurePrincipal),
                idempotency_key=first.idempotency_key,
            ),
        )
    _assertPlainBadRequest(test, otherRoute.exception)
    test.assertNotIsInstance(otherRoute.exception, KeyAlreadyCertified)

    replayed = await harness.api.async_certifyWorkloadKey(
        bearer_token=operational, request=first
    )
    test.assertEqual(replayed.certificate_der, issued.certificate_der)


# ------------------------------------------------- certify: incarnation pinning
#
# SIM design §8, *Certify workload pins an incarnation*; unified §10.3. The
# UUID a scenario expects is read from a certificate the authority issued
# (OIDC design §16.4), never invented, so the same scenario runs against an
# authority that assigns UUIDs at Create (SIM) and one that assigns them at
# first certification (the fakes).

_INCARNATION_WORKLOAD = "reporting"
_NO_DELETION = (
    "the fakes delete nothing (SIM design §8), so they have no DELETED or "
    "recreated incarnation; the real SIM's suites run this"
)


def certifiedIdentityUuid(certificate_der: bytes) -> uuid.UUID:
    """The identity UUID a certificate the authority issued certifies."""
    identity = parseDelegationCertificate(certificate_der).certifiedIdentity
    assert identity is not None, "the authority's certificates carry the §16.4 profile"
    return identity.identityUuid


def _requireIncarnationHooks(
    test: unittest.TestCase, harness: SimApiScenarioHarness
) -> None:
    if harness.delete_workload is None or harness.insert_live_incarnation is None:
        test.skipTest(_NO_DELETION)


def _workloadRequest(
    harness: SimApiScenarioHarness,
    *,
    idempotency_key: str,
    key: ed25519.Ed25519PrivateKey | None = None,
    expected_identity_uuid: uuid.UUID | None = None,
) -> CertifyWorkloadKeyRequest:
    principal = harness.servicePrincipal(_INCARNATION_WORKLOAD)
    return CertifyWorkloadKeyRequest(
        workload_principal=principal,
        csr_der=buildCsr(
            key if key is not None else ed25519.Ed25519PrivateKey.generate(), principal
        ),
        idempotency_key=idempotency_key,
        expected_identity_uuid=expected_identity_uuid,
    )


def _deletedDetail(harness: SimApiScenarioHarness, identityUuid: uuid.UUID) -> str:
    """SIM design §12's detail of the deleted refusal, naming the incarnation."""
    principal = harness.servicePrincipal(_INCARNATION_WORKLOAD)
    return f"workload identity {principal} incarnation {identityUuid} is DELETED"


async def async_certifyWorkloadKeyNamingItsIncarnationCertifiesIt(
    test: unittest.TestCase, harness: SimApiScenarioHarness
) -> None:
    """A selector naming the live incarnation certifies it, and only refuses:
    the certificate names the UUID the authority holds. Its replay returns the
    same certificate."""
    await harness.async_enrollThisCluster()
    operational = await harness.async_accessToken()
    first = await harness.api.async_certifyWorkloadKey(
        bearer_token=operational,
        request=_workloadRequest(harness, idempotency_key="pinned-generation-1"),
    )
    identityUuid = certifiedIdentityUuid(first.certificate_der)

    pinned = _workloadRequest(
        harness, idempotency_key="pinned-generation-2", expected_identity_uuid=identityUuid
    )
    issued = await harness.api.async_certifyWorkloadKey(
        bearer_token=operational, request=pinned
    )

    test.assertEqual(certifiedIdentityUuid(issued.certificate_der), identityUuid)
    test.assertEqual(certificatePrincipal(issued.certificate_der), pinned.workload_principal)
    _assertLifetime(test, issued, SIX_HOURS)
    replayed = await harness.api.async_certifyWorkloadKey(
        bearer_token=operational, request=pinned
    )
    test.assertEqual(replayed.certificate_der, issued.certificate_der)


async def async_certifyWorkloadKeyNamingAnotherIncarnationIsAMismatchAndRecordsNothing(
    test: unittest.TestCase, harness: SimApiScenarioHarness
) -> None:
    """A selector the live incarnation does not hold is `IDENTITY_UUID_MISMATCH`
    (`WorkloadIncarnationEnded`, never `Unauthorized`), and nothing is recorded:
    neither the key nor the idempotency key. The name is certified once first,
    so the authority holds its live incarnation: the served fake authority
    (built with `recover_enrollment_from_operational_tokens`) adopts the
    selector of a principal it holds no UUID for (SIM design §5), which a fake
    restarted under a running cluster relies on. The in-process fixture,
    built without that flag, refuses such a selector with
    `IDENTITY_UUID_MISMATCH`."""
    await harness.async_enrollThisCluster()
    operational = await harness.async_accessToken()
    live = await _async_certifiedIncarnation(harness, operational, "mismatch-0")
    key = ed25519.Ed25519PrivateKey.generate()
    other = uuid.uuid4()
    test.assertNotEqual(other, live)

    with test.assertRaises(WorkloadIncarnationEnded) as caught:
        await harness.api.async_certifyWorkloadKey(
            bearer_token=operational,
            request=_workloadRequest(
                harness, idempotency_key="mismatch-1", key=key, expected_identity_uuid=other
            ),
        )
    test.assertEqual(caught.exception.code, WorkloadIncarnationEnded.IDENTITY_UUID_MISMATCH)
    test.assertIn(str(other), caught.exception.detail)

    # The key was not certified: a new idempotency key certifies it now.
    issued = await harness.api.async_certifyWorkloadKey(
        bearer_token=operational,
        request=_workloadRequest(harness, idempotency_key="mismatch-2", key=key),
    )
    test.assertEqual(
        certifiedPublicKeyRaw(issued.certificate_der), key.public_key().public_bytes_raw()
    )
    # And the refused idempotency key was not recorded: it does not replay,
    # it asks for a key now certified under another one.
    with test.assertRaises(KeyAlreadyCertified):
        await harness.api.async_certifyWorkloadKey(
            bearer_token=operational,
            request=_workloadRequest(harness, idempotency_key="mismatch-1", key=key),
        )


async def async_certifyWorkloadKeyWithoutASelectorCertifiesANeverRecreatedName(
    test: unittest.TestCase, harness: SimApiScenarioHarness
) -> None:
    """The old request shape, for a name with one incarnation, certifies
    exactly as before pinning: every certificate names the same incarnation,
    and a replay is byte-identical."""
    await harness.async_enrollThisCluster()
    operational = await harness.async_accessToken()
    first = _workloadRequest(harness, idempotency_key="legacy-generation-1")
    test.assertIsNone(first.expected_identity_uuid)

    issued = await harness.api.async_certifyWorkloadKey(
        bearer_token=operational, request=first
    )
    renewed = await harness.api.async_certifyWorkloadKey(
        bearer_token=operational,
        request=_workloadRequest(harness, idempotency_key="legacy-generation-2"),
    )
    replayed = await harness.api.async_certifyWorkloadKey(
        bearer_token=operational, request=first
    )

    test.assertEqual(
        certifiedIdentityUuid(renewed.certificate_der),
        certifiedIdentityUuid(issued.certificate_der),
    )
    test.assertEqual(replayed.certificate_der, issued.certificate_der)
    _assertLifetime(test, renewed, SIX_HOURS)


async def async_certifyWorkloadKeyForADeletedIncarnationIsWorkloadNotActive(
    test: unittest.TestCase, harness: SimApiScenarioHarness
) -> None:
    """A name that resolves to a `DELETED` incarnation is refused
    `WORKLOAD_NOT_ACTIVE` (`PERMISSION_DENIED` on gRPC, `403` with that body
    code over HTTP) naming the incarnation, with or without a selector, and
    whichever UUID the selector names."""
    _requireIncarnationHooks(test, harness)
    await harness.async_enrollThisCluster()
    operational = await harness.async_accessToken()
    issued = await harness.api.async_certifyWorkloadKey(
        bearer_token=operational,
        request=_workloadRequest(harness, idempotency_key="deleted-generation-1"),
    )
    deletedUuid = certifiedIdentityUuid(issued.certificate_der)
    await harness.delete_workload(_INCARNATION_WORKLOAD)

    # Any selector -- none, the deleted incarnation's, or another UUID -- gets
    # the deleted refusal: the resolved row is DELETED before any selector is
    # compared, and the refusal names that row.
    for selector in (None, deletedUuid, uuid.uuid4()):
        with test.subTest(expected_identity_uuid=selector):
            with test.assertRaises(WorkloadIncarnationEnded) as caught:
                await harness.api.async_certifyWorkloadKey(
                    bearer_token=operational,
                    request=_workloadRequest(
                        harness,
                        idempotency_key=f"deleted-{selector}",
                        expected_identity_uuid=selector,
                    ),
                )
            test.assertEqual(
                caught.exception.code, WorkloadIncarnationEnded.WORKLOAD_NOT_ACTIVE
            )
            test.assertEqual(caught.exception.detail, _deletedDetail(harness, deletedUuid))


async def async_aLiveIncarnationAfterADeletedOneMustBeNamed(
    test: unittest.TestCase, harness: SimApiScenarioHarness
) -> None:
    """A live incarnation that follows a deleted one: without a selector the
    legacy rule refuses `IDENTITY_UUID_REQUIRED` (a plain `SimApiError`); the
    deleted incarnation's UUID is `IDENTITY_UUID_MISMATCH`, since the name
    resolves to the live row; the live row's UUID certifies it. Neither
    refusal records the key."""
    _requireIncarnationHooks(test, harness)
    await harness.async_enrollThisCluster()
    operational = await harness.async_accessToken()
    issued = await harness.api.async_certifyWorkloadKey(
        bearer_token=operational,
        request=_workloadRequest(harness, idempotency_key="recreated-generation-1"),
    )
    deletedUuid = certifiedIdentityUuid(issued.certificate_der)
    await harness.delete_workload(_INCARNATION_WORKLOAD)
    liveUuid = await harness.insert_live_incarnation(_INCARNATION_WORKLOAD)
    test.assertNotEqual(liveUuid, deletedUuid)
    key = ed25519.Ed25519PrivateKey.generate()

    with test.assertRaises(SimApiError) as required:
        await harness.api.async_certifyWorkloadKey(
            bearer_token=operational,
            request=_workloadRequest(harness, idempotency_key="recreated-legacy", key=key),
        )
    _assertPlainBadRequest(test, required.exception)
    test.assertNotIsInstance(required.exception, KeyAlreadyCertified)
    test.assertIn("IDENTITY_UUID_REQUIRED", str(required.exception))

    with test.assertRaises(WorkloadIncarnationEnded) as mismatch:
        await harness.api.async_certifyWorkloadKey(
            bearer_token=operational,
            request=_workloadRequest(
                harness,
                idempotency_key="recreated-old",
                key=key,
                expected_identity_uuid=deletedUuid,
            ),
        )
    test.assertEqual(mismatch.exception.code, WorkloadIncarnationEnded.IDENTITY_UUID_MISMATCH)

    certified = await harness.api.async_certifyWorkloadKey(
        bearer_token=operational,
        request=_workloadRequest(
            harness, idempotency_key="recreated-live", key=key, expected_identity_uuid=liveUuid
        ),
    )
    test.assertEqual(certifiedIdentityUuid(certified.certificate_der), liveUuid)
    test.assertEqual(
        certifiedPublicKeyRaw(certified.certificate_der), key.public_key().public_bytes_raw()
    )


async def async_aReplayOfAnEndedIncarnationsCertificateIsWorkloadNotActive(
    test: unittest.TestCase, harness: SimApiScenarioHarness
) -> None:
    """A replay returns its certificate only for the incarnation the request
    resolves to: once a new incarnation is live, replaying the old one's
    request -- now naming the live UUID -- is `WORKLOAD_NOT_ACTIVE` naming the
    recorded, deleted incarnation, not the old certificate."""
    _requireIncarnationHooks(test, harness)
    await harness.async_enrollThisCluster()
    operational = await harness.async_accessToken()
    key = ed25519.Ed25519PrivateKey.generate()
    old = _workloadRequest(harness, idempotency_key="replayed-generation-1", key=key)
    issued = await harness.api.async_certifyWorkloadKey(bearer_token=operational, request=old)
    deletedUuid = certifiedIdentityUuid(issued.certificate_der)
    await harness.delete_workload(_INCARNATION_WORKLOAD)
    liveUuid = await harness.insert_live_incarnation(_INCARNATION_WORKLOAD)

    with test.assertRaises(WorkloadIncarnationEnded) as caught:
        await harness.api.async_certifyWorkloadKey(
            bearer_token=operational,
            request=CertifyWorkloadKeyRequest(
                workload_principal=old.workload_principal,
                csr_der=old.csr_der,
                idempotency_key=old.idempotency_key,
                expected_identity_uuid=liveUuid,
            ),
        )
    test.assertEqual(caught.exception.code, WorkloadIncarnationEnded.WORKLOAD_NOT_ACTIVE)
    test.assertEqual(caught.exception.detail, _deletedDetail(harness, deletedUuid))

    # The live incarnation certifies under a new generation.
    renewed = await harness.api.async_certifyWorkloadKey(
        bearer_token=operational,
        request=_workloadRequest(
            harness, idempotency_key="replayed-generation-2", expected_identity_uuid=liveUuid
        ),
    )
    test.assertEqual(certifiedIdentityUuid(renewed.certificate_der), liveUuid)


# ------------------------------------------- resolve workload incarnations
#
# SIM design §8, *Resolve workload incarnations*; unified §10.3. As above, the
# UUID a `LIVE` answer must carry is read from a certificate the authority
# issued for the principal, so the fakes (which assign it at first resolve or
# certification) and SIM (at Create) are held to the same answer. The fakes
# delete nothing and trust every principal: any canonical WORKLOAD principal
# is `LIVE` there, so the not-found, not-active and another-organization
# scenarios run against the real SIM only.

_NEVER_CREATED_WORKLOAD = "never-created"
_NO_POLICY = (
    "the fakes evaluate no workload.mintTokens policy (SIM design §8), so they "
    "refuse no principal of another organization; the real SIM's suites run this"
)
_TRUSTS_EVERY_PRINCIPAL = (
    "the fakes trust every principal (SIM design §5), so none is NOT_FOUND "
    "there; the real SIM's suites run this"
)


def _requireRealSim(test: unittest.TestCase, harness: SimApiScenarioHarness, reason: str) -> None:
    """Skip on the fakes, giving `reason`. The incarnation hooks are what
    tells the real SIM's suites from theirs (class docstring of
    `SimApiScenarioHarness`)."""
    if harness.delete_workload is None or harness.insert_live_incarnation is None:
        test.skipTest(reason)


async def _async_certifiedIdentityUuidOf(
    harness: SimApiScenarioHarness, operational: str, name: str, idempotency_key: str
) -> uuid.UUID:
    """Certify `name` once; the identity UUID the certificate carries."""
    principal = harness.servicePrincipal(name)
    issued = await harness.api.async_certifyWorkloadKey(
        bearer_token=operational,
        request=CertifyWorkloadKeyRequest(
            workload_principal=principal,
            csr_der=buildCsr(ed25519.Ed25519PrivateKey.generate(), principal),
            idempotency_key=idempotency_key,
        ),
    )
    return certifiedIdentityUuid(issued.certificate_der)


async def _async_certifiedIncarnation(
    harness: SimApiScenarioHarness, operational: str, idempotency_key: str
) -> uuid.UUID:
    """Certify `_INCARNATION_WORKLOAD` once; the identity UUID it certifies."""
    issued = await harness.api.async_certifyWorkloadKey(
        bearer_token=operational,
        request=_workloadRequest(harness, idempotency_key=idempotency_key),
    )
    return certifiedIdentityUuid(issued.certificate_der)


async def _async_resolve(
    harness: SimApiScenarioHarness, token: str, *principals: str
) -> list[WorkloadIncarnation]:
    return await harness.api.async_resolveWorkloadIncarnations(
        bearer_token=token,
        request=ResolveWorkloadIncarnationsRequest(workload_principals=principals),
    )


def _live(principal: str, identityUuid: uuid.UUID) -> WorkloadIncarnation:
    return WorkloadIncarnation(
        workload_principal=principal,
        state=WorkloadIncarnationState.LIVE,
        identity_uuid=identityUuid,
    )


def _notFound(principal: str) -> WorkloadIncarnation:
    return WorkloadIncarnation(
        workload_principal=principal, state=WorkloadIncarnationState.NOT_FOUND
    )


async def async_resolveWorkloadIncarnationsAnswersTheLiveIncarnation(
    test: unittest.TestCase, harness: SimApiScenarioHarness
) -> None:
    """A live name is `LIVE` with the identity UUID its certificates carry."""
    await harness.async_enrollThisCluster()
    operational = await harness.async_accessToken()
    identityUuid = await _async_certifiedIncarnation(harness, operational, "resolve-live")
    principal = harness.servicePrincipal(_INCARNATION_WORKLOAD)

    answered = await _async_resolve(harness, operational, principal)

    test.assertEqual(answered, [_live(principal, identityUuid)])


async def async_resolveWorkloadIncarnationsAnswersNotFoundForANameThatNeverExisted(
    test: unittest.TestCase, harness: SimApiScenarioHarness
) -> None:
    """A name that never existed in the organization is `NOT_FOUND`, with no
    identity UUID, and resolving it creates nothing: it stays `NOT_FOUND`."""
    _requireRealSim(test, harness, _TRUSTS_EVERY_PRINCIPAL)
    await harness.async_enrollThisCluster()
    operational = await harness.async_accessToken()
    principal = harness.servicePrincipal(_NEVER_CREATED_WORKLOAD)

    first = await _async_resolve(harness, operational, principal)
    again = await _async_resolve(harness, operational, principal)

    test.assertEqual(first, [_notFound(principal)])
    test.assertIsNone(first[0].identity_uuid)
    test.assertEqual(again, first)


async def async_resolveWorkloadIncarnationsAnswersEachPrincipalInRequestOrder(
    test: unittest.TestCase, harness: SimApiScenarioHarness
) -> None:
    """One answer per requested principal, in request order: a principal
    named twice is answered twice. Two live names -- the scenario workload and
    `default-wp`, which cluster registration creates -- each carry their own
    identity UUID."""
    await harness.async_enrollThisCluster()
    operational = await harness.async_accessToken()
    reportingUuid = await _async_certifiedIdentityUuidOf(
        harness, operational, _INCARNATION_WORKLOAD, "resolve-order-reporting"
    )
    defaultUuid = await _async_certifiedIdentityUuidOf(
        harness, operational, "default-wp", "resolve-order-default"
    )
    test.assertNotEqual(reportingUuid, defaultUuid)
    reporting = harness.servicePrincipal(_INCARNATION_WORKLOAD)
    default = harness.servicePrincipal("default-wp")

    answered = await _async_resolve(harness, operational, default, reporting, default, reporting)

    test.assertEqual(
        answered,
        [
            _live(default, defaultUuid),
            _live(reporting, reportingUuid),
            _live(default, defaultUuid),
            _live(reporting, reportingUuid),
        ],
    )


async def async_resolveWorkloadIncarnationsRefusesANonWorkloadPrincipal(
    test: unittest.TestCase, harness: SimApiScenarioHarness
) -> None:
    """Every principal must be a WORKLOAD one: one of another kind beside a
    good one is invalid input (400), answering nothing for either."""
    await harness.async_enrollThisCluster()
    operational = await harness.async_accessToken()
    live = harness.servicePrincipal(_INCARNATION_WORKLOAD)
    for refused in (
        harness.infrastructurePrincipal("flow-server"),
        f"service:impersonator@{uuid.uuid4()}-connection.lumesof.dev",
        "not-a-principal",
    ):
        with test.subTest(principal=refused):
            with test.assertRaises(SimApiError) as caught:
                await _async_resolve(harness, operational, live, refused)
            _assertPlainBadRequest(test, caught.exception)


async def async_resolveWorkloadIncarnationsRefusesAnEmptyOrOversizedList(
    test: unittest.TestCase, harness: SimApiScenarioHarness
) -> None:
    """No principal, or more than 64 (`MAX_RESOLVE_WORKLOAD_PRINCIPALS`, SIM
    design §4), is invalid input (400), answering none; 64 are answered."""
    await harness.async_enrollThisCluster()
    operational = await harness.async_accessToken()
    principals = [harness.servicePrincipal(f"resolved-{index}") for index in range(65)]

    for refused in ((), principals):
        with test.subTest(principals=len(refused)):
            with test.assertRaises(SimApiError) as caught:
                await _async_resolve(harness, operational, *refused)
            _assertPlainBadRequest(test, caught.exception)

    answered = await _async_resolve(harness, operational, *principals[:64])
    test.assertEqual(
        [incarnation.workload_principal for incarnation in answered], principals[:64]
    )


async def async_resolveWorkloadIncarnationsRefusesABootstrapScopedToken(
    test: unittest.TestCase, harness: SimApiScenarioHarness
) -> None:
    """Only the operational token resolves, as only it certifies."""
    await harness.async_enrollThisCluster()
    operational = await harness.async_accessToken()
    identityUuid = await _async_certifiedIncarnation(harness, operational, "resolve-bootstrap")
    principal = harness.servicePrincipal(_INCARNATION_WORKLOAD)

    with test.assertRaises(Unauthorized) as refused:
        await _async_resolve(harness, await harness.async_bootstrapToken(), principal)
    # A 403, which the Security Controller's resolver reads as a refusal of
    # the principals; a 401 would be read as its own credential refused.
    test.assertEqual(refused.exception.status, 403)

    answered = await _async_resolve(harness, operational, principal)
    test.assertEqual(answered, [_live(principal, identityUuid)])


async def async_resolveWorkloadIncarnationsThenCertifyNamesOneIncarnation(
    test: unittest.TestCase, harness: SimApiScenarioHarness
) -> None:
    """The order admission uses: resolve first, then certify pinned to the
    answer. The certificate carries the resolved identity UUID -- on the
    fakes too, which record the UUID they resolve a principal to."""
    await harness.async_enrollThisCluster()
    operational = await harness.async_accessToken()
    principal = harness.servicePrincipal(_INCARNATION_WORKLOAD)

    (resolved,) = await _async_resolve(harness, operational, principal)
    test.assertIs(resolved.state, WorkloadIncarnationState.LIVE)
    test.assertIsNotNone(resolved.identity_uuid)

    issued = await harness.api.async_certifyWorkloadKey(
        bearer_token=operational,
        request=_workloadRequest(
            harness,
            idempotency_key="resolve-then-certify",
            expected_identity_uuid=resolved.identity_uuid,
        ),
    )
    test.assertEqual(certifiedIdentityUuid(issued.certificate_der), resolved.identity_uuid)
    test.assertEqual(await _async_resolve(harness, operational, principal), [resolved])


async def async_resolveWorkloadIncarnationsAnswersNotActiveForADeletedName(
    test: unittest.TestCase, harness: SimApiScenarioHarness
) -> None:
    """A name whose every incarnation is deleted is `NOT_ACTIVE`, with no
    identity UUID; once a new incarnation is live, it is `LIVE` with the new
    incarnation's UUID, not the deleted one's."""
    _requireIncarnationHooks(test, harness)
    await harness.async_enrollThisCluster()
    operational = await harness.async_accessToken()
    deletedUuid = await _async_certifiedIncarnation(harness, operational, "resolve-deleted")
    principal = harness.servicePrincipal(_INCARNATION_WORKLOAD)
    await harness.delete_workload(_INCARNATION_WORKLOAD)

    deleted = await _async_resolve(harness, operational, principal)

    test.assertEqual(
        deleted,
        [
            WorkloadIncarnation(
                workload_principal=principal, state=WorkloadIncarnationState.NOT_ACTIVE
            )
        ],
    )
    liveUuid = await harness.insert_live_incarnation(_INCARNATION_WORKLOAD)
    test.assertNotEqual(liveUuid, deletedUuid)
    test.assertEqual(
        await _async_resolve(harness, operational, principal), [_live(principal, liveUuid)]
    )


async def async_resolveWorkloadIncarnationsRefusesTheWholeRequestForAnotherOrganization(
    test: unittest.TestCase, harness: SimApiScenarioHarness
) -> None:
    """`workload.mintTokens` is checked on every principal before any is
    answered: one in another organization, which the initial policy denies,
    refuses the request (`PERMISSION_DENIED` on gRPC, `403` over HTTP, both
    `Unauthorized`) and the live principal beside it is not answered either."""
    _requireRealSim(test, harness, _NO_POLICY)
    await harness.async_enrollThisCluster()
    operational = await harness.async_accessToken()
    identityUuid = await _async_certifiedIncarnation(harness, operational, "resolve-foreign")
    live = harness.servicePrincipal(_INCARNATION_WORKLOAD)
    foreign = f"service:{_INCARNATION_WORKLOAD}@{uuid.uuid4()}-workloads.lumesof.dev"

    for principals in ((live, foreign), (foreign, live), (foreign,)):
        with test.subTest(principals=principals):
            with test.assertRaises(Unauthorized) as refused:
                await _async_resolve(harness, operational, *principals)
            test.assertEqual(refused.exception.status, 403)

    # The control: the same token answers for its own organization.
    test.assertEqual(
        await _async_resolve(harness, operational, live), [_live(live, identityUuid)]
    )


#: Every scenario, by the name both suites give the test method that runs it.
#: The suites assert they define one method per entry, so a scenario added here
#: and wired into only one of them fails rather than silently covering half of
#: what this module exists to compare.
SCENARIOS: tuple[tuple[str, Callable], ...] = (
    ("freshEnrollCertifiesTheCsrKeyForSeventyTwoHours",
     async_freshEnrollCertifiesTheCsrKeyForSeventyTwoHours),
    ("sameCsrReplayReturnsByteIdenticalCertificate",
     async_sameCsrReplayReturnsByteIdenticalCertificate),
    ("differentCsrIsRejectedAndLeavesTheStoredCertificate",
     async_differentCsrIsRejectedAndLeavesTheStoredCertificate),
    ("csrWithBadSignatureIsAPlainBadRequest",
     async_csrWithBadSignatureIsAPlainBadRequest),
    ("aTokenForAnotherClusterCannotEnrollThisOne",
     async_aTokenForAnotherClusterCannotEnrollThisOne),
    ("enrollWithNoCredentialIsUnauthorized",
     async_enrollWithNoCredentialIsUnauthorized),
    ("rotationBeforeEnrollmentRaisesNotEnrolled",
     async_rotationBeforeEnrollmentRaisesNotEnrolled),
    ("rotationWithABootstrapScopedTokenIsUnauthorized",
     async_rotationWithABootstrapScopedTokenIsUnauthorized),
    ("rotationAfterEnrollmentCertifiesTheNewKey",
     async_rotationAfterEnrollmentCertifiesTheNewKey),
    ("certifyWorkloadKeyIsIdempotentAndSixHours",
     async_certifyWorkloadKeyIsIdempotentAndSixHours),
    ("certifyWorkloadKeyBeforeEnrollmentRaisesNotEnrolled",
     async_certifyWorkloadKeyBeforeEnrollmentRaisesNotEnrolled),
    ("certifyWorkloadKeyRefusesABootstrapScopedToken",
     async_certifyWorkloadKeyRefusesABootstrapScopedToken),
    ("certifyWorkloadKeyRefusesANonWorkloadPrincipal",
     async_certifyWorkloadKeyRefusesANonWorkloadPrincipal),
    ("certifyInfrastructureKeyRejectsAForeignPrincipal",
     async_certifyInfrastructureKeyRejectsAForeignPrincipal),
    ("certifyInfrastructureKeyBeforeEnrollmentRaisesNotEnrolled",
     async_certifyInfrastructureKeyBeforeEnrollmentRaisesNotEnrolled),
    ("certifyInfrastructureKeyRefusesABootstrapScopedToken",
     async_certifyInfrastructureKeyRefusesABootstrapScopedToken),
    ("certifyInfrastructureKeyRefusesANonClusterPrincipal",
     async_certifyInfrastructureKeyRefusesANonClusterPrincipal),
    ("certifyInfrastructureKeyRefusesTheClustersOwnSecurityController",
     async_certifyInfrastructureKeyRefusesTheClustersOwnSecurityController),
    ("certifyInfrastructureKeyAdmitsOnlyNamedPrincipals",
     async_certifyInfrastructureKeyAdmitsOnlyNamedPrincipals),
    ("fleetAudienceTokenIsRefusedOnEveryClusterRoute",
     async_fleetAudienceTokenIsRefusedOnEveryClusterRoute),
    ("aKeyCertifiedOnceIsRefusedUnderANewIdempotencyKey",
     async_aKeyCertifiedOnceIsRefusedUnderANewIdempotencyKey),
    ("rotationRefusesAKeyCertifiedBefore",
     async_rotationRefusesAKeyCertifiedBefore),
    ("anIdempotencyKeyReusedWithADifferentCsrIsRefused",
     async_anIdempotencyKeyReusedWithADifferentCsrIsRefused),
    ("certifyWorkloadKeyNamingItsIncarnationCertifiesIt",
     async_certifyWorkloadKeyNamingItsIncarnationCertifiesIt),
    ("certifyWorkloadKeyNamingAnotherIncarnationIsAMismatchAndRecordsNothing",
     async_certifyWorkloadKeyNamingAnotherIncarnationIsAMismatchAndRecordsNothing),
    ("certifyWorkloadKeyWithoutASelectorCertifiesANeverRecreatedName",
     async_certifyWorkloadKeyWithoutASelectorCertifiesANeverRecreatedName),
    ("certifyWorkloadKeyForADeletedIncarnationIsWorkloadNotActive",
     async_certifyWorkloadKeyForADeletedIncarnationIsWorkloadNotActive),
    ("aLiveIncarnationAfterADeletedOneMustBeNamed",
     async_aLiveIncarnationAfterADeletedOneMustBeNamed),
    ("aReplayOfAnEndedIncarnationsCertificateIsWorkloadNotActive",
     async_aReplayOfAnEndedIncarnationsCertificateIsWorkloadNotActive),
    ("resolveWorkloadIncarnationsAnswersTheLiveIncarnation",
     async_resolveWorkloadIncarnationsAnswersTheLiveIncarnation),
    ("resolveWorkloadIncarnationsAnswersNotFoundForANameThatNeverExisted",
     async_resolveWorkloadIncarnationsAnswersNotFoundForANameThatNeverExisted),
    ("resolveWorkloadIncarnationsAnswersEachPrincipalInRequestOrder",
     async_resolveWorkloadIncarnationsAnswersEachPrincipalInRequestOrder),
    ("resolveWorkloadIncarnationsRefusesANonWorkloadPrincipal",
     async_resolveWorkloadIncarnationsRefusesANonWorkloadPrincipal),
    ("resolveWorkloadIncarnationsRefusesAnEmptyOrOversizedList",
     async_resolveWorkloadIncarnationsRefusesAnEmptyOrOversizedList),
    ("resolveWorkloadIncarnationsRefusesABootstrapScopedToken",
     async_resolveWorkloadIncarnationsRefusesABootstrapScopedToken),
    ("resolveWorkloadIncarnationsThenCertifyNamesOneIncarnation",
     async_resolveWorkloadIncarnationsThenCertifyNamesOneIncarnation),
    ("resolveWorkloadIncarnationsAnswersNotActiveForADeletedName",
     async_resolveWorkloadIncarnationsAnswersNotActiveForADeletedName),
    ("resolveWorkloadIncarnationsRefusesTheWholeRequestForAnotherOrganization",
     async_resolveWorkloadIncarnationsRefusesTheWholeRequestForAnotherOrganization),
)
