"""Contract tests for `FakeSimApi`.

Everything here is real: real Ed25519 keys, real PKCS#10 CSRs built the way the
Security Controller will build them, real X.509 parsing of what comes back, and
the real fake enforcing the state machine. Only the clock is injected.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from unittest import IsolatedAsyncioTestCase
import dataclasses
import logging
import uuid

from cryptography import x509
from cryptography.hazmat.primitives.asymmetric import ed25519
from cryptography.hazmat.primitives.asymmetric.rsa import generate_private_key
from cryptography.hazmat.primitives.hashes import SHA256
from cryptography.hazmat.primitives.serialization import Encoding

from lumecode.iam.service_identity_manager.api.contract import (
    AlreadyCertifiedDifferentCsr,
    CertifyInfrastructureKeyRequest,
    CertifyWorkloadKeyRequest,
    EnrollSecurityControllerRequest,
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
from lumecode.iam.service_identity_manager.api.fake import (
    AlreadyCertified,
    FakeSimApi,
    securityControllerPrincipal,
)
from lumecode.iam.service_identity_tokens.bootstrap import (
    mintBootstrapSecurityControllerToken,
)
from lumecode.iam.service_identity_tokens.contract import (
    BOOTSTRAP_SCOPE,
    BOOTSTRAP_TOKEN_MAX_LIFETIME_SECONDS,
    DEFAULT_SCOPE,
    CertifiedIdentity,
    InvalidServiceTokenError,
    AudiencePolicy,
    ServiceTokenVerifierConfig,
    VerificationFailureReason,
)
from lumecode.iam.service_identity_tokens.delegation import (
    parseDelegationCertificate,
)
from lumecode.iam.service_identity_tokens.minter import mintServiceAccessToken
from lumecode.iam.service_identity_tokens.verifier import verifyServiceAccessToken
from lumecode.iam.service_identity_manager.api.tests import authority_scenarios
from lumecode.iam.service_identity_manager.api.tests.identity_audience_fixture import (
    TEST_IDENTITY_AUDIENCE,
    TEST_SERVICES_AUDIENCE,
)
from lumecode.iam.common.testing.token_env_fixture import (
    TEST_AUDIENCE,
    TEST_ISSUER,
    TEST_ORDINARY_AUDIENCE,
    testTokenEnv,
)

#: The shared test environment the fake verifies under (unified design §4.5).
_TOKEN_ENV = testTokenEnv()

_START = datetime(2026, 9, 6, 12, 0, 0, tzinfo=timezone.utc)
_SEVENTY_TWO_HOURS = timedelta(hours=72)
_SIX_HOURS = timedelta(hours=6)


class _MutableClock:
    """A clock a test moves by hand."""

    def __init__(self, now: datetime) -> None:
        self.now = now

    def __call__(self) -> datetime:
        return self.now

    def advance(self, delta: timedelta) -> None:
        self.now = self.now + delta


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


def corruptSignature(csr_der: bytes) -> bytes:
    """Flip a bit in the trailing Ed25519 signature so the CSR stops verifying."""
    mutable = bytearray(csr_der)
    mutable[-1] ^= 0x01
    return bytes(mutable)


class FakeSimApiTests(IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        logging.basicConfig(level=logging.INFO)
        self.clock = _MutableClock(_START)
        self.sim = FakeSimApi(clock=self.clock, token_env=_TOKEN_ENV)
        self.clusterId = uuid.UUID("11111111-2222-3333-4444-555555555555")
        self.organizationId = uuid.UUID("99999999-8888-7777-6666-555555555555")
        self.sim.registerCluster(self.clusterId, self.organizationId)
        self.principal = securityControllerPrincipal(self.clusterId)

    async def _async_enroll(self, *, token: str, csr_der: bytes):
        return await self.sim.async_enrollSecurityController(
            bearer_token=token,
            request=EnrollSecurityControllerRequest(
                cluster_id=self.clusterId, csr_der=csr_der
            ),
        )

    async def _async_enrollThisCluster(self) -> None:
        """Bring the cluster to the enrolled state a real certify call needs."""
        await self._async_enrollAndKeepKey()

    async def _async_enrollAndKeepKey(self):
        """Enroll, and hand the test the key and certificate it can mint with.

        This is what the Security Controller holds after enrollment: its own
        Ed25519 key and the delegation certificate the backend issued for it.
        A token minted under those two is the real credential the frontend
        sees, so the tests below present one rather than an opaque string.
        """
        key = ed25519.Ed25519PrivateKey.generate()
        token = self.sim.mintBootstrapToken(self.clusterId)
        certificate = await self._async_enroll(
            token=token, csr_der=buildCsr(key, self.principal)
        )
        return key, certificate

    def _mintToken(self, key, certificate, *, scopes) -> str:
        """Mint a real service access token the way the Security Controller does."""
        return mintServiceAccessToken(
            private_key=key,
            certificate_der=certificate.certificate_der,
            subject=self.principal,
            audience=TEST_SERVICES_AUDIENCE,
            now_unix=int(self.clock.now.timestamp()),
            scopes=scopes,
            issuer=TEST_ISSUER,
        )

    async def test_freshEnrollIssuesSeventyTwoHourCertificateForTheCsrKey(self) -> None:
        key = ed25519.Ed25519PrivateKey.generate()
        token = self.sim.mintBootstrapToken(self.clusterId)

        issued = await self._async_enroll(token=token, csr_der=buildCsr(key, self.principal))

        certificate = x509.load_der_x509_certificate(issued.certificate_der)
        self.assertEqual(
            certificate.public_key().public_bytes_raw(),
            key.public_key().public_bytes_raw(),
        )
        self.assertEqual(certificatePrincipal(issued.certificate_der), self.principal)
        self.assertEqual(issued.issued_at, _START)
        self.assertEqual(issued.expires_at, _START + _SEVENTY_TWO_HOURS)
        self.assertEqual(certificate.not_valid_before_utc, _START)
        self.assertEqual(certificate.not_valid_after_utc, _START + _SEVENTY_TWO_HOURS)

    async def test_sameCsrReplayReturnsByteIdenticalCertificate(self) -> None:
        key = ed25519.Ed25519PrivateKey.generate()
        csrDer = buildCsr(key, self.principal)
        token = self.sim.mintBootstrapToken(self.clusterId)

        first = await self._async_enroll(token=token, csr_der=csrDer)
        self.clock.advance(timedelta(minutes=30))
        second = await self._async_enroll(token=token, csr_der=csrDer)

        self.assertEqual(first.certificate_der, second.certificate_der)
        self.assertEqual(first.issued_at, second.issued_at)
        self.assertEqual(first.expires_at, second.expires_at)

    async def test_differentCsrIsRejectedAndLeavesTheStoredCertificate(self) -> None:
        firstKey = ed25519.Ed25519PrivateKey.generate()
        secondKey = ed25519.Ed25519PrivateKey.generate()
        token = self.sim.mintBootstrapToken(self.clusterId)
        firstCsr = buildCsr(firstKey, self.principal)
        issued = await self._async_enroll(token=token, csr_der=firstCsr)

        with self.assertRaises(AlreadyCertifiedDifferentCsr):
            await self._async_enroll(
                token=token, csr_der=buildCsr(secondKey, self.principal)
            )

        replayed = await self._async_enroll(token=token, csr_der=firstCsr)
        self.assertEqual(replayed.certificate_der, issued.certificate_der)

    async def test_csrWithBadSignatureIsRejectedBeforeAnyStateChange(self) -> None:
        key = ed25519.Ed25519PrivateKey.generate()
        token = self.sim.mintBootstrapToken(self.clusterId)
        corrupted = corruptSignature(buildCsr(key, self.principal))
        self.assertFalse(x509.load_der_x509_csr(corrupted).is_signature_valid)

        with self.assertRaises(SimApiError) as caught:
            await self._async_enroll(token=token, csr_der=corrupted)
        self.assertNotIsInstance(caught.exception, AlreadyCertifiedDifferentCsr)

        # Nothing was committed: bootstrap minting still works and the next
        # valid enrollment is a fresh issue rather than a replay.
        secondToken = self.sim.mintBootstrapToken(self.clusterId)
        issued = await self._async_enroll(
            token=secondToken, csr_der=buildCsr(key, self.principal)
        )
        certificate = x509.load_der_x509_certificate(issued.certificate_der)
        self.assertEqual(
            certificate.public_key().public_bytes_raw(),
            key.public_key().public_bytes_raw(),
        )

    async def test_bootstrapTokenIsAcceptedBeforeTwoHoursAndRejectedAfter(self) -> None:
        key = ed25519.Ed25519PrivateKey.generate()
        token = self.sim.mintBootstrapToken(self.clusterId)
        self.clock.advance(timedelta(hours=1, minutes=59))

        issued = await self._async_enroll(token=token, csr_der=buildCsr(key, self.principal))
        self.assertTrue(issued.certificate_der)

        otherCluster = uuid.uuid4()
        self.sim.registerCluster(otherCluster, self.organizationId)
        expiringToken = self.sim.mintBootstrapToken(otherCluster)
        self.clock.advance(timedelta(hours=2))
        otherKey = ed25519.Ed25519PrivateKey.generate()
        with self.assertRaises(Unauthorized) as caught:
            await self.sim.async_enrollSecurityController(
                bearer_token=expiringToken,
                request=EnrollSecurityControllerRequest(
                    cluster_id=otherCluster,
                    csr_der=buildCsr(
                        otherKey, securityControllerPrincipal(otherCluster)
                    ),
                ),
            )
        # SIM design §12: a bearer that fails verification is a 401.
        self.assertEqual(caught.exception.status, 401)

    async def test_mintBootstrapTokenIsRefusedOnceCertified(self) -> None:
        key = ed25519.Ed25519PrivateKey.generate()
        token = self.sim.mintBootstrapToken(self.clusterId)
        await self._async_enroll(token=token, csr_der=buildCsr(key, self.principal))

        with self.assertRaises(AlreadyCertified):
            self.sim.mintBootstrapToken(self.clusterId)

    async def test_rotationBeforeEnrollmentRaisesNotEnrolled(self) -> None:
        key = ed25519.Ed25519PrivateKey.generate()
        operational = self.sim.issueOperationalToken(self.clusterId)

        with self.assertRaises(NotEnrolled):
            await self.sim.async_rotateSecurityController(
                bearer_token=operational,
                request=RotateSecurityControllerRequest(
                    cluster_id=self.clusterId,
                    csr_der=buildCsr(key, self.principal),
                ),
            )

    async def test_rotationWithABootstrapTokenIsUnauthorized(self) -> None:
        key = ed25519.Ed25519PrivateKey.generate()
        bootstrap = self.sim.mintBootstrapToken(self.clusterId)
        await self._async_enroll(token=bootstrap, csr_der=buildCsr(key, self.principal))

        replacementKey = ed25519.Ed25519PrivateKey.generate()
        with self.assertRaises(Unauthorized) as caught:
            await self.sim.async_rotateSecurityController(
                bearer_token=bootstrap,
                request=RotateSecurityControllerRequest(
                    cluster_id=self.clusterId,
                    csr_der=buildCsr(replacementKey, self.principal),
                ),
            )
        # SIM design §12: bootstrap scope on a route other than enroll is a
        # policy refusal of a valid bearer.
        self.assertEqual(caught.exception.status, 403)

    async def test_rotationAfterEnrollmentIssuesACertificateForTheNewKey(self) -> None:
        key = ed25519.Ed25519PrivateKey.generate()
        bootstrap = self.sim.mintBootstrapToken(self.clusterId)
        initial = await self._async_enroll(
            token=bootstrap, csr_der=buildCsr(key, self.principal)
        )

        operational = self.sim.issueOperationalToken(self.clusterId)
        self.clock.advance(timedelta(hours=36))
        replacementKey = ed25519.Ed25519PrivateKey.generate()
        rotated = await self.sim.async_rotateSecurityController(
            bearer_token=operational,
            request=RotateSecurityControllerRequest(
                cluster_id=self.clusterId,
                csr_der=buildCsr(replacementKey, self.principal),
            ),
        )

        self.assertNotEqual(rotated.certificate_der, initial.certificate_der)
        certificate = x509.load_der_x509_certificate(rotated.certificate_der)
        self.assertEqual(
            certificate.public_key().public_bytes_raw(),
            replacementKey.public_key().public_bytes_raw(),
        )
        self.assertEqual(rotated.issued_at, _START + timedelta(hours=36))
        self.assertEqual(
            rotated.expires_at, _START + timedelta(hours=36) + _SEVENTY_TWO_HOURS
        )

    async def test_crashAfterPersistRetryReturnsTheCommittedCertificate(self) -> None:
        key = ed25519.Ed25519PrivateKey.generate()
        csrDer = buildCsr(key, self.principal)
        token = self.sim.mintBootstrapToken(self.clusterId)

        self.sim.crashAfterPersist = True
        with self.assertRaises(TransientSimApiError):
            await self._async_enroll(token=token, csr_der=csrDer)

        self.sim.crashAfterPersist = False
        self.clock.advance(timedelta(minutes=5))
        recovered = await self._async_enroll(token=token, csr_der=csrDer)
        self.assertEqual(recovered.issued_at, _START)
        self.assertEqual(recovered.expires_at, _START + _SEVENTY_TWO_HOURS)
        certificate = x509.load_der_x509_certificate(recovered.certificate_der)
        self.assertEqual(
            certificate.public_key().public_bytes_raw(),
            key.public_key().public_bytes_raw(),
        )

    async def test_tokenForOneClusterCannotEnrollAnother(self) -> None:
        otherCluster = uuid.uuid4()
        self.sim.registerCluster(otherCluster, self.organizationId)
        tokenForThisCluster = self.sim.mintBootstrapToken(self.clusterId)
        key = ed25519.Ed25519PrivateKey.generate()

        with self.assertRaises(Unauthorized) as caught:
            await self.sim.async_enrollSecurityController(
                bearer_token=tokenForThisCluster,
                request=EnrollSecurityControllerRequest(
                    cluster_id=otherCluster,
                    csr_der=buildCsr(key, securityControllerPrincipal(otherCluster)),
                ),
            )
        # SIM design §12: enroll for a cluster that is not the token's.
        self.assertEqual(caught.exception.status, 403)

    async def test_enrollRefusesAKeyAnotherClusterWasCertifiedWith(self) -> None:
        """SIM design §11: a key certified for one cluster enrolls no other."""
        key, _ = await self._async_enrollAndKeepKey()
        otherCluster = uuid.uuid4()
        self.sim.registerCluster(otherCluster, self.organizationId)
        otherPrincipal = securityControllerPrincipal(otherCluster)

        with self.assertRaises(KeyAlreadyCertified):
            await self.sim.async_enrollSecurityController(
                bearer_token=self.sim.mintBootstrapToken(otherCluster),
                request=EnrollSecurityControllerRequest(
                    cluster_id=otherCluster, csr_der=buildCsr(key, otherPrincipal)
                ),
            )

        # Nothing was committed for the other cluster: a fresh key enrolls it.
        freshKey = ed25519.Ed25519PrivateKey.generate()
        issued = await self.sim.async_enrollSecurityController(
            bearer_token=self.sim.mintBootstrapToken(otherCluster),
            request=EnrollSecurityControllerRequest(
                cluster_id=otherCluster, csr_der=buildCsr(freshKey, otherPrincipal)
            ),
        )
        self.assertEqual(
            x509.load_der_x509_certificate(issued.certificate_der)
            .public_key()
            .public_bytes_raw(),
            freshKey.public_key().public_bytes_raw(),
        )

    async def test_certifyWorkloadKeyIsIdempotentAndRecordsTheRequest(self) -> None:
        await self._async_enrollThisCluster()
        operational = self.sim.issueOperationalToken(self.clusterId)
        key = ed25519.Ed25519PrivateKey.generate()
        servicePrincipal = (
            f"service:reporting@{self.organizationId}-workloads.lumesof.dev"
        )
        request = CertifyWorkloadKeyRequest(
            workload_principal=servicePrincipal,
            csr_der=buildCsr(key, servicePrincipal),
            idempotency_key="reporting-generation-1",
        )

        first = await self.sim.async_certifyWorkloadKey(
            bearer_token=operational, request=request
        )
        self.clock.advance(timedelta(minutes=10))
        second = await self.sim.async_certifyWorkloadKey(
            bearer_token=operational, request=request
        )

        self.assertEqual(first.certificate_der, second.certificate_der)
        self.assertEqual(first.expires_at, _START + _SIX_HOURS)
        self.assertEqual(self.sim.certified_workload_keys, [request, request])

    async def test_certifyWorkloadKeyRefusesANonCanonicalPrincipal(self) -> None:
        # The issuing library treats its caller as trusted and raises
        # `ValueError` for a principal it cannot put in a SAN. Every caller of
        # this API catches `SimApiError` only, so the refusal has to arrive as
        # one and no certificate may be recorded.
        await self._async_enrollThisCluster()
        operational = self.sim.issueOperationalToken(self.clusterId)
        key = ed25519.Ed25519PrivateKey.generate()
        request = CertifyWorkloadKeyRequest(
            workload_principal="reporting",
            csr_der=buildCsr(key, "reporting"),
            idempotency_key="reporting-generation-1",
        )

        with self.assertRaises(SimApiError) as errorContext:
            await self.sim.async_certifyWorkloadKey(
                bearer_token=operational, request=request
            )

        # The refusal has to come from `_requireCanonicalPrincipal`, before the
        # request ever reaches the issuer. `_issueCertificate` already maps the
        # library's `ValueError` onto `SimApiError`, so asserting the type alone
        # would pass with the guard deleted; the guard's own message is what
        # distinguishes "refused up front" from "the issuer refused it".
        self.assertEqual(
            str(errorContext.exception),
            "'reporting' is not a canonical service principal",
        )
        self.assertNotIn("certificate could not be issued", str(errorContext.exception))
        self.assertEqual(self.sim.certified_workload_keys, [])

    async def test_certifyWorkloadKeyRefusesANonEd25519CsrKey(self) -> None:
        # An RSA CSR verifies its own signature, so it gets past proof of
        # possession and only the key-type check stands between it and the
        # issuing library's `ValueError`.
        await self._async_enrollThisCluster()
        operational = self.sim.issueOperationalToken(self.clusterId)
        servicePrincipal = (
            f"service:reporting@{self.organizationId}-workloads.lumesof.dev"
        )
        rsaKey = generate_private_key(public_exponent=65537, key_size=2048)
        csrDer = (
            x509.CertificateSigningRequestBuilder()
            .subject_name(x509.Name([]))
            .add_extension(
                x509.SubjectAlternativeName(
                    [x509.UniformResourceIdentifier(servicePrincipal)]
                ),
                critical=True,
            )
            .sign(rsaKey, SHA256())
            .public_bytes(Encoding.DER)
        )
        request = CertifyWorkloadKeyRequest(
            workload_principal=servicePrincipal,
            csr_der=csrDer,
            idempotency_key="reporting-generation-1",
        )

        with self.assertRaises(SimApiError) as errorContext:
            await self.sim.async_certifyWorkloadKey(
                bearer_token=operational, request=request
            )

        # Same reasoning as above: the key-type check in `_loadVerifiedCsr` has
        # to be what refuses, not the issuing library reached through it.
        self.assertEqual(
            str(errorContext.exception),
            "certificate signing request key must be Ed25519",
        )
        self.assertNotIn("certificate could not be issued", str(errorContext.exception))
        self.assertEqual(self.sim.certified_workload_keys, [])

    async def test_certifyInfrastructureKeyRejectsAForeignPrincipal(self) -> None:
        await self._async_enrollThisCluster()
        operational = self.sim.issueOperationalToken(self.clusterId)
        key = ed25519.Ed25519PrivateKey.generate()
        foreignCluster = uuid.uuid4()
        foreignPrincipal = (
            f"service:flow-server@{foreignCluster}-cluster.lumesof.dev"
        )

        with self.assertRaises(Unauthorized) as caught:
            await self.sim.async_certifyInfrastructureKey(
                bearer_token=operational,
                request=CertifyInfrastructureKeyRequest(
                    target_principal=foreignPrincipal,
                    csr_der=buildCsr(key, foreignPrincipal),
                    idempotency_key="flow-server-1",
                ),
            )
        # SIM design §12: an `infra.register` target outside the caller's
        # cluster.
        self.assertEqual(caught.exception.status, 403)

        localPrincipal = f"service:flow-server@{self.clusterId}-cluster.lumesof.dev"
        issued = await self.sim.async_certifyInfrastructureKey(
            bearer_token=operational,
            request=CertifyInfrastructureKeyRequest(
                target_principal=localPrincipal,
                csr_der=buildCsr(key, localPrincipal),
                idempotency_key="flow-server-1",
            ),
        )
        self.assertEqual(
            certificatePrincipal(issued.certificate_der), localPrincipal
        )
        self.assertEqual(issued.expires_at, _START + _SEVENTY_TWO_HOURS)

    async def test_certifyInfrastructureKeyBeforeEnrollmentRaisesNotEnrolled(
        self,
    ) -> None:
        operational = self.sim.issueOperationalToken(self.clusterId)
        key = ed25519.Ed25519PrivateKey.generate()
        localPrincipal = f"service:flow-server@{self.clusterId}-cluster.lumesof.dev"

        with self.assertRaises(NotEnrolled):
            await self.sim.async_certifyInfrastructureKey(
                bearer_token=operational,
                request=CertifyInfrastructureKeyRequest(
                    target_principal=localPrincipal,
                    csr_der=buildCsr(key, localPrincipal),
                    idempotency_key="flow-server-1",
                ),
            )

        # Nothing was recorded, so the same idempotency key issues fresh once
        # the cluster is enrolled.
        await self._async_enrollThisCluster()
        issued = await self.sim.async_certifyInfrastructureKey(
            bearer_token=operational,
            request=CertifyInfrastructureKeyRequest(
                target_principal=localPrincipal,
                csr_der=buildCsr(key, localPrincipal),
                idempotency_key="flow-server-1",
            ),
        )
        self.assertEqual(certificatePrincipal(issued.certificate_der), localPrincipal)

    async def test_certifyWorkloadKeyBeforeEnrollmentRaisesNotEnrolled(self) -> None:
        operational = self.sim.issueOperationalToken(self.clusterId)
        key = ed25519.Ed25519PrivateKey.generate()
        servicePrincipal = (
            f"service:reporting@{self.organizationId}-workloads.lumesof.dev"
        )
        request = CertifyWorkloadKeyRequest(
            workload_principal=servicePrincipal,
            csr_der=buildCsr(key, servicePrincipal),
            idempotency_key="reporting-generation-1",
        )

        with self.assertRaises(NotEnrolled):
            await self.sim.async_certifyWorkloadKey(
                bearer_token=operational, request=request
            )
        self.assertEqual(self.sim.certified_workload_keys, [])

        await self._async_enrollThisCluster()
        issued = await self.sim.async_certifyWorkloadKey(
            bearer_token=operational, request=request
        )
        self.assertEqual(issued.expires_at, _START + _SIX_HOURS)
        self.assertEqual(self.sim.certified_workload_keys, [request])

    # ---------------------------------------- bootstrap scope on a minted token

    async def test_enrollAcceptsARealBootstrapTokenAndRefusesAnotherClusters(
        self,
    ) -> None:
        """Enrollment against the production bootstrap credential of §6.2.

        Not the fake's opaque string: an Ed25519-signed two-hour access token
        carrying `BOOTSTRAP_SCOPE`, minted under an ephemeral delegation
        certificate, verified by the fake exactly as the API frontend verifies
        it. The second half proves the token is bound to its cluster, so a
        leaked bootstrap token cannot enroll a different one.
        """
        key = ed25519.Ed25519PrivateKey.generate()
        bootstrap = self.sim.mintBootstrapAccessToken(self.clusterId)

        issued = await self._async_enroll(
            token=bootstrap, csr_der=buildCsr(key, self.principal)
        )

        self.assertEqual(certificatePrincipal(issued.certificate_der), self.principal)
        self.assertEqual(issued.expires_at, _START + _SEVENTY_TWO_HOURS)

        otherCluster = uuid.uuid4()
        self.sim.registerCluster(otherCluster, self.organizationId)
        otherPrincipal = securityControllerPrincipal(otherCluster)
        otherBootstrap = self.sim.mintBootstrapAccessToken(otherCluster)
        otherKey = ed25519.Ed25519PrivateKey.generate()

        with self.assertRaises(Unauthorized):
            await self.sim.async_enrollSecurityController(
                bearer_token=otherBootstrap,
                request=EnrollSecurityControllerRequest(
                    cluster_id=self.clusterId,
                    csr_der=buildCsr(otherKey, self.principal),
                ),
            )

        # And it does enroll the cluster it was minted for.
        issuedOther = await self.sim.async_enrollSecurityController(
            bearer_token=otherBootstrap,
            request=EnrollSecurityControllerRequest(
                cluster_id=otherCluster,
                csr_der=buildCsr(otherKey, otherPrincipal),
            ),
        )
        self.assertEqual(
            certificatePrincipal(issuedOther.certificate_der), otherPrincipal
        )

    def test_aRealBootstrapTokenIsTheLibrarysUnderTheFakesRoot(self) -> None:
        """Pins the bootstrap credential's shape under the fake's root.

        It checks anchor, principal, scope, lifetime, and certificate expiry;
        it does not distinguish which code minted it.

        Read back through the verifier rather than the fake: it verifies
        against this fake's root and no other key, names the cluster's Security
        Controller, carries `BOOTSTRAP_SCOPE` alone, and lives exactly the
        library's 7200 seconds from the fake's clock.
        """
        bootstrap = self.sim.mintBootstrapAccessToken(self.clusterId)

        verified = verifyServiceAccessToken(
            bootstrap,
            trust_anchors=[self.sim.issuerPublicKey],
            nowUnix=int(_START.timestamp()),
            config=ServiceTokenVerifierConfig(
                audience=TEST_SERVICES_AUDIENCE,
                audience_policy=AudiencePolicy(
                    ordinary=TEST_AUDIENCE,
                    services=TEST_SERVICES_AUDIENCE,
                ),
                issuer=TEST_ISSUER,
            ),
        )

        self.assertEqual(str(verified.principal), self.principal)
        self.assertEqual(verified.scopes, frozenset({BOOTSTRAP_SCOPE}))
        self.assertEqual(verified.issuedAtUnix, int(_START.timestamp()))
        self.assertEqual(
            verified.expiresAtUnix - verified.issuedAtUnix,
            BOOTSTRAP_TOKEN_MAX_LIFETIME_SECONDS,
        )
        self.assertEqual(BOOTSTRAP_TOKEN_MAX_LIFETIME_SECONDS, 7200)
        self.assertEqual(verified.certificateExpiresAtUnix, verified.expiresAtUnix)
        with self.assertRaises(InvalidServiceTokenError) as raised:
            verifyServiceAccessToken(
                bootstrap,
                trust_anchors=[ed25519.Ed25519PrivateKey.generate().public_key()],
                nowUnix=int(_START.timestamp()),
                config=ServiceTokenVerifierConfig(
                    issuer=TEST_ISSUER,
                    audience=TEST_AUDIENCE,
                    audience_policy=AudiencePolicy(ordinary=TEST_AUDIENCE),
                ),
            )
        self.assertIs(raised.exception.reason, VerificationFailureReason.UNKNOWN_KEY)

    async def test_aRealBootstrapTokenExpiresAfterTwoHours(self) -> None:
        """The two-hour lifetime of §6.2 is carried by the token itself."""
        otherCluster = uuid.uuid4()
        self.sim.registerCluster(otherCluster, self.organizationId)
        bootstrap = self.sim.mintBootstrapAccessToken(otherCluster)
        key = ed25519.Ed25519PrivateKey.generate()
        request = EnrollSecurityControllerRequest(
            cluster_id=otherCluster,
            csr_der=buildCsr(key, securityControllerPrincipal(otherCluster)),
        )

        self.clock.advance(timedelta(hours=1, minutes=59))
        issued = await self.sim.async_enrollSecurityController(
            bearer_token=bootstrap, request=request
        )
        self.assertTrue(issued.certificate_der)

        thirdCluster = uuid.uuid4()
        self.sim.registerCluster(thirdCluster, self.organizationId)
        expiring = self.sim.mintBootstrapAccessToken(thirdCluster)
        thirdKey = ed25519.Ed25519PrivateKey.generate()
        self.clock.advance(timedelta(hours=2, minutes=2))
        with self.assertRaises(Unauthorized):
            await self.sim.async_enrollSecurityController(
                bearer_token=expiring,
                request=EnrollSecurityControllerRequest(
                    cluster_id=thirdCluster,
                    csr_der=buildCsr(
                        thirdKey, securityControllerPrincipal(thirdCluster)
                    ),
                ),
            )

    async def test_rotationWithAMintedBootstrapScopedTokenIsUnauthorized(self) -> None:
        key, certificate = await self._async_enrollAndKeepKey()
        bootstrapScoped = self._mintToken(
            key, certificate, scopes=(BOOTSTRAP_SCOPE,)
        )
        replacementKey = ed25519.Ed25519PrivateKey.generate()
        request = RotateSecurityControllerRequest(
            cluster_id=self.clusterId,
            csr_der=buildCsr(replacementKey, self.principal),
        )

        with self.assertRaises(Unauthorized):
            await self.sim.async_rotateSecurityController(
                bearer_token=bootstrapScoped, request=request
            )

        # The same key and certificate, differing only in the scope claim, are
        # accepted: it is `BOOTSTRAP_SCOPE` that is refused, not the token
        # shape or the signer.
        operational = self._mintToken(key, certificate, scopes=(DEFAULT_SCOPE,))
        rotated = await self.sim.async_rotateSecurityController(
            bearer_token=operational, request=request
        )
        self.assertEqual(
            certificatePrincipal(rotated.certificate_der), self.principal
        )

    async def test_certifyWorkloadKeyRefusesABootstrapScopedTokenAndAcceptsOperational(
        self,
    ) -> None:
        key, certificate = await self._async_enrollAndKeepKey()
        servicePrincipal = (
            f"service:reporting@{self.organizationId}-workloads.lumesof.dev"
        )
        serviceKey = ed25519.Ed25519PrivateKey.generate()
        request = CertifyWorkloadKeyRequest(
            workload_principal=servicePrincipal,
            csr_der=buildCsr(serviceKey, servicePrincipal),
            idempotency_key="reporting-generation-1",
        )

        with self.assertRaises(Unauthorized):
            await self.sim.async_certifyWorkloadKey(
                bearer_token=self._mintToken(
                    key, certificate, scopes=(BOOTSTRAP_SCOPE,)
                ),
                request=request,
            )
        self.assertEqual(self.sim.certified_workload_keys, [])

        issued = await self.sim.async_certifyWorkloadKey(
            bearer_token=self._mintToken(key, certificate, scopes=(DEFAULT_SCOPE,)),
            request=request,
        )
        self.assertEqual(
            certificatePrincipal(issued.certificate_der), servicePrincipal
        )
        self.assertEqual(issued.expires_at, _START + _SIX_HOURS)
        self.assertEqual(self.sim.certified_workload_keys, [request])

    async def test_certifyInfrastructureKeyRefusesABootstrapScopedToken(self) -> None:
        key, certificate = await self._async_enrollAndKeepKey()
        flowServerPrincipal = (
            f"service:flow-server@{self.clusterId}-cluster.lumesof.dev"
        )
        flowServerKey = ed25519.Ed25519PrivateKey.generate()
        request = CertifyInfrastructureKeyRequest(
            target_principal=flowServerPrincipal,
            csr_der=buildCsr(flowServerKey, flowServerPrincipal),
            idempotency_key="flow-server-1",
        )

        with self.assertRaises(Unauthorized):
            await self.sim.async_certifyInfrastructureKey(
                bearer_token=self._mintToken(
                    key, certificate, scopes=(BOOTSTRAP_SCOPE,)
                ),
                request=request,
            )
        self.assertEqual(self.sim.certified_infrastructure_keys, [])

        issued = await self.sim.async_certifyInfrastructureKey(
            bearer_token=self._mintToken(key, certificate, scopes=(DEFAULT_SCOPE,)),
            request=request,
        )
        self.assertEqual(
            certificatePrincipal(issued.certificate_der), flowServerPrincipal
        )

    def test_registeringTheSameClusterTwiceIsRejected(self) -> None:
        with self.assertRaises(ValueError):
            self.sim.registerCluster(self.clusterId, self.organizationId)

    def test_mintingForAnUnregisteredClusterIsRejected(self) -> None:
        with self.assertRaises(LookupError):
            self.sim.mintBootstrapToken(uuid.uuid4())
        with self.assertRaises(LookupError):
            self.sim.issueOperationalToken(uuid.uuid4())



class SharedAuthorityScenarioTests(IsolatedAsyncioTestCase):
    """Every shared scenario of `authority_scenarios`, run in process.

    The same scenarios run over HTTP against the served fake in
    `//lumecode/iam/service_identity_manager/fake_authority`. Running both is
    the point: the binary is only useful if a cluster talking to it sees what
    a test talking to `FakeSimApi` sees, down to the exception each failure
    arrives as.

    The fake is built over a key this test generates, which is also what the
    binary does with its root key file, so the credential helper the scenarios
    use works identically on both sides.
    """

    def setUp(self) -> None:
        logging.basicConfig(level=logging.INFO)
        self.clock = _MutableClock(_START)
        self.rootKey = ed25519.Ed25519PrivateKey.generate()
        self.sim = FakeSimApi(
            clock=self.clock, issuer_key=self.rootKey, token_env=_TOKEN_ENV
        )
        self.clusterId = uuid.uuid4()
        self.organizationId = uuid.uuid4()
        self.sim.registerCluster(self.clusterId, self.organizationId)

    def _harness(self) -> authority_scenarios.SimApiScenarioHarness:
        return authority_scenarios.SimApiScenarioHarness(
            api=self.sim,
            root_key=self.rootKey,
            cluster_id=self.clusterId,
            organization_id=self.organizationId,
            now=lambda: self.clock.now,
            audience=TEST_SERVICES_AUDIENCE,
        )

    def test_everySharedScenarioHasAMethodHere(self) -> None:
        """A scenario nobody runs is a scenario that proves nothing."""
        expected = {f"test_{name}" for name, _ in authority_scenarios.SCENARIOS}
        self.assertTrue(expected)
        self.assertEqual(expected - set(dir(self)), set())

    async def test_freshEnrollCertifiesTheCsrKeyForSeventyTwoHours(self) -> None:
        await authority_scenarios.async_freshEnrollCertifiesTheCsrKeyForSeventyTwoHours(self, self._harness())

    async def test_sameCsrReplayReturnsByteIdenticalCertificate(self) -> None:
        await authority_scenarios.async_sameCsrReplayReturnsByteIdenticalCertificate(self, self._harness())

    async def test_differentCsrIsRejectedAndLeavesTheStoredCertificate(self) -> None:
        await authority_scenarios.async_differentCsrIsRejectedAndLeavesTheStoredCertificate(self, self._harness())

    async def test_csrWithBadSignatureIsAPlainBadRequest(self) -> None:
        await authority_scenarios.async_csrWithBadSignatureIsAPlainBadRequest(self, self._harness())

    async def test_aTokenForAnotherClusterCannotEnrollThisOne(self) -> None:
        await authority_scenarios.async_aTokenForAnotherClusterCannotEnrollThisOne(self, self._harness())

    async def test_enrollWithNoCredentialIsUnauthorized(self) -> None:
        await authority_scenarios.async_enrollWithNoCredentialIsUnauthorized(self, self._harness())

    async def test_rotationBeforeEnrollmentRaisesNotEnrolled(self) -> None:
        await authority_scenarios.async_rotationBeforeEnrollmentRaisesNotEnrolled(self, self._harness())

    async def test_rotationWithABootstrapScopedTokenIsUnauthorized(self) -> None:
        await authority_scenarios.async_rotationWithABootstrapScopedTokenIsUnauthorized(self, self._harness())

    async def test_rotationAfterEnrollmentCertifiesTheNewKey(self) -> None:
        await authority_scenarios.async_rotationAfterEnrollmentCertifiesTheNewKey(self, self._harness())

    async def test_certifyWorkloadKeyIsIdempotentAndSixHours(self) -> None:
        await authority_scenarios.async_certifyWorkloadKeyIsIdempotentAndSixHours(self, self._harness())

    async def test_certifyWorkloadKeyBeforeEnrollmentRaisesNotEnrolled(self) -> None:
        await authority_scenarios.async_certifyWorkloadKeyBeforeEnrollmentRaisesNotEnrolled(self, self._harness())

    async def test_certifyWorkloadKeyRefusesABootstrapScopedToken(self) -> None:
        await authority_scenarios.async_certifyWorkloadKeyRefusesABootstrapScopedToken(self, self._harness())

    async def test_certifyWorkloadKeyRefusesANonWorkloadPrincipal(self) -> None:
        await authority_scenarios.async_certifyWorkloadKeyRefusesANonWorkloadPrincipal(self, self._harness())

    async def test_certifyInfrastructureKeyRejectsAForeignPrincipal(self) -> None:
        await authority_scenarios.async_certifyInfrastructureKeyRejectsAForeignPrincipal(self, self._harness())

    async def test_certifyInfrastructureKeyBeforeEnrollmentRaisesNotEnrolled(self) -> None:
        await authority_scenarios.async_certifyInfrastructureKeyBeforeEnrollmentRaisesNotEnrolled(self, self._harness())

    async def test_certifyInfrastructureKeyRefusesABootstrapScopedToken(self) -> None:
        await authority_scenarios.async_certifyInfrastructureKeyRefusesABootstrapScopedToken(self, self._harness())

    async def test_certifyInfrastructureKeyRefusesANonClusterPrincipal(self) -> None:
        await authority_scenarios.async_certifyInfrastructureKeyRefusesANonClusterPrincipal(self, self._harness())

    async def test_certifyInfrastructureKeyRefusesTheClustersOwnSecurityController(self) -> None:
        await authority_scenarios.async_certifyInfrastructureKeyRefusesTheClustersOwnSecurityController(self, self._harness())

    async def test_certifyInfrastructureKeyAdmitsOnlyNamedPrincipals(self) -> None:
        await authority_scenarios.async_certifyInfrastructureKeyAdmitsOnlyNamedPrincipals(self, self._harness())

    async def test_fleetAudienceTokenIsRefusedOnEveryClusterRoute(self) -> None:
        await authority_scenarios.async_fleetAudienceTokenIsRefusedOnEveryClusterRoute(self, self._harness())

    async def test_aKeyCertifiedOnceIsRefusedUnderANewIdempotencyKey(self) -> None:
        await authority_scenarios.async_aKeyCertifiedOnceIsRefusedUnderANewIdempotencyKey(self, self._harness())

    async def test_rotationRefusesAKeyCertifiedBefore(self) -> None:
        await authority_scenarios.async_rotationRefusesAKeyCertifiedBefore(self, self._harness())

    async def test_anIdempotencyKeyReusedWithADifferentCsrIsRefused(self) -> None:
        await authority_scenarios.async_anIdempotencyKeyReusedWithADifferentCsrIsRefused(self, self._harness())

    async def test_certifyWorkloadKeyNamingItsIncarnationCertifiesIt(self) -> None:
        await authority_scenarios.async_certifyWorkloadKeyNamingItsIncarnationCertifiesIt(
            self, self._harness()
        )

    async def test_certifyWorkloadKeyNamingAnotherIncarnationIsAMismatchAndRecordsNothing(self) -> None:
        await authority_scenarios.async_certifyWorkloadKeyNamingAnotherIncarnationIsAMismatchAndRecordsNothing(
            self, self._harness()
        )

    async def test_certifyWorkloadKeyWithoutASelectorCertifiesANeverRecreatedName(self) -> None:
        await authority_scenarios.async_certifyWorkloadKeyWithoutASelectorCertifiesANeverRecreatedName(
            self, self._harness()
        )

    async def test_certifyWorkloadKeyForADeletedIncarnationIsWorkloadNotActive(self) -> None:
        await authority_scenarios.async_certifyWorkloadKeyForADeletedIncarnationIsWorkloadNotActive(
            self, self._harness()
        )

    async def test_aLiveIncarnationAfterADeletedOneMustBeNamed(self) -> None:
        await authority_scenarios.async_aLiveIncarnationAfterADeletedOneMustBeNamed(
            self, self._harness()
        )

    async def test_aReplayOfAnEndedIncarnationsCertificateIsWorkloadNotActive(self) -> None:
        await authority_scenarios.async_aReplayOfAnEndedIncarnationsCertificateIsWorkloadNotActive(
            self, self._harness()
        )

    async def test_resolveWorkloadIncarnationsAnswersTheLiveIncarnation(self) -> None:
        await authority_scenarios.async_resolveWorkloadIncarnationsAnswersTheLiveIncarnation(
            self, self._harness()
        )

    async def test_resolveWorkloadIncarnationsAnswersNotFoundForANameThatNeverExisted(self) -> None:
        await authority_scenarios.async_resolveWorkloadIncarnationsAnswersNotFoundForANameThatNeverExisted(
            self, self._harness()
        )

    async def test_resolveWorkloadIncarnationsAnswersEachPrincipalInRequestOrder(self) -> None:
        await authority_scenarios.async_resolveWorkloadIncarnationsAnswersEachPrincipalInRequestOrder(
            self, self._harness()
        )

    async def test_resolveWorkloadIncarnationsRefusesANonWorkloadPrincipal(self) -> None:
        await authority_scenarios.async_resolveWorkloadIncarnationsRefusesANonWorkloadPrincipal(
            self, self._harness()
        )

    async def test_resolveWorkloadIncarnationsRefusesAnEmptyOrOversizedList(self) -> None:
        await authority_scenarios.async_resolveWorkloadIncarnationsRefusesAnEmptyOrOversizedList(
            self, self._harness()
        )

    async def test_resolveWorkloadIncarnationsThenCertifyNamesOneIncarnation(self) -> None:
        await authority_scenarios.async_resolveWorkloadIncarnationsThenCertifyNamesOneIncarnation(
            self, self._harness()
        )

    async def test_resolveWorkloadIncarnationsRefusesABootstrapScopedToken(self) -> None:
        await authority_scenarios.async_resolveWorkloadIncarnationsRefusesABootstrapScopedToken(
            self, self._harness()
        )

    async def test_resolveWorkloadIncarnationsAnswersNotActiveForADeletedName(self) -> None:
        await authority_scenarios.async_resolveWorkloadIncarnationsAnswersNotActiveForADeletedName(
            self, self._harness()
        )

    async def test_resolveWorkloadIncarnationsRefusesTheWholeRequestForAnotherOrganization(self) -> None:
        await authority_scenarios.async_resolveWorkloadIncarnationsRefusesTheWholeRequestForAnotherOrganization(
            self, self._harness()
        )



class FakeResolveWorkloadIncarnationsTests(IsolatedAsyncioTestCase):
    """What the shared resolve scenarios cannot show of `FakeSimApi`: its
    strict enrollment rule, that it trusts every principal and records the
    UUID it answers, and the request's own shape."""

    def setUp(self) -> None:
        logging.basicConfig(level=logging.INFO)
        self.clock = _MutableClock(_START)
        self.rootKey = ed25519.Ed25519PrivateKey.generate()
        self.sim = FakeSimApi(clock=self.clock, issuer_key=self.rootKey, token_env=_TOKEN_ENV)
        self.clusterId, self.organizationId = uuid.uuid4(), uuid.uuid4()
        self.sim.registerCluster(self.clusterId, self.organizationId)
        self.harness = authority_scenarios.SimApiScenarioHarness(
            api=self.sim,
            root_key=self.rootKey,
            cluster_id=self.clusterId,
            organization_id=self.organizationId,
            now=lambda: self.clock.now,
            audience=TEST_SERVICES_AUDIENCE,
        )

    def test_theRequestKeepsItsPrincipalsAsATuple(self) -> None:
        principals = [self.harness.servicePrincipal("a"), self.harness.servicePrincipal("b")]
        request = ResolveWorkloadIncarnationsRequest(workload_principals=principals)
        principals.append(self.harness.servicePrincipal("c"))
        self.assertEqual(
            request.workload_principals,
            (self.harness.servicePrincipal("a"), self.harness.servicePrincipal("b")),
        )

    async def test_eachRefusalOfTheBearerCarriesTheStatusSimAnswers(self) -> None:
        """SIM design §12: `401` for a bearer that does not verify, `403` for a
        valid one refused by policy. The Security Controller's resolver turns
        the first into a retry and the second into a refusal of the job, so
        the fake must not answer one where SIM answers the other."""
        await self.harness.async_enrollThisCluster()
        expiring = self.sim.issueOperationalToken(self.clusterId)
        otherRoot = authority_scenarios.SimApiScenarioHarness(
            api=self.sim,
            root_key=ed25519.Ed25519PrivateKey.generate(),
            cluster_id=self.clusterId,
            organization_id=self.organizationId,
            now=lambda: self.clock.now,
            audience=TEST_SERVICES_AUDIENCE,
        )
        cases = (
            ("unparseable", lambda: "not-a-token", 401),
            ("another root", otherRoot.accessToken, 401),
            ("expired", lambda: expiring, 401),
            ("bootstrap scope", self.harness.bootstrapToken, 403),
            (
                "an unregistered cluster",
                lambda: self.harness.accessToken(cluster_id=uuid.uuid4()),
                403,
            ),
        )
        request = ResolveWorkloadIncarnationsRequest(
            workload_principals=(self.harness.servicePrincipal("reporting"),)
        )
        for label, bearer, status in cases:
            with self.subTest(case=label):
                if label == "expired":
                    self.clock.advance(timedelta(days=30))
                with self.assertRaises(Unauthorized) as caught:
                    await self.sim.async_resolveWorkloadIncarnations(
                        bearer_token=bearer(), request=request
                    )
                self.assertEqual(caught.exception.status, status)
                if label == "expired":
                    self.clock.advance(timedelta(days=-30))

    async def test_beforeEnrollmentItIsNotEnrolledAfterTheKindCheck(self) -> None:
        operational = self.harness.accessToken()
        with self.assertRaises(SimApiError) as caught:
            await self.sim.async_resolveWorkloadIncarnations(
                bearer_token=operational,
                request=ResolveWorkloadIncarnationsRequest(
                    workload_principals=(self.harness.infrastructurePrincipal("flow-server"),)
                ),
            )
        self.assertIs(type(caught.exception), SimApiError)
        principal = self.harness.servicePrincipal("reporting")
        with self.assertRaises(NotEnrolled):
            await self.sim.async_resolveWorkloadIncarnations(
                bearer_token=operational,
                request=ResolveWorkloadIncarnationsRequest(workload_principals=(principal,)),
            )

        await self.harness.async_enrollThisCluster()
        (resolved,) = await self.sim.async_resolveWorkloadIncarnations(
            bearer_token=self.harness.accessToken(),
            request=ResolveWorkloadIncarnationsRequest(workload_principals=(principal,)),
        )
        self.assertEqual(resolved.state, WorkloadIncarnationState.LIVE)

    async def test_everyPrincipalIsLiveAndCertifiedWithTheResolvedUuid(self) -> None:
        """The fake trusts every principal (SIM design §5): a name nothing ever
        certified is `LIVE`, and the UUID it answers is recorded, so the next
        resolve and a later certification -- with or without the selector --
        carry it."""
        await self.harness.async_enrollThisCluster()
        operational = self.harness.accessToken()
        principal = self.harness.servicePrincipal("never-certified")
        request = ResolveWorkloadIncarnationsRequest(workload_principals=(principal,))

        (resolved,) = await self.sim.async_resolveWorkloadIncarnations(
            bearer_token=operational, request=request
        )
        again = await self.sim.async_resolveWorkloadIncarnations(
            bearer_token=operational, request=request
        )

        self.assertEqual(resolved.state, WorkloadIncarnationState.LIVE)
        self.assertIsNotNone(resolved.identity_uuid)
        self.assertEqual(again, [resolved])
        for selector in (None, resolved.identity_uuid):
            with self.subTest(expected_identity_uuid=selector):
                issued = await self.sim.async_certifyWorkloadKey(
                    bearer_token=operational,
                    request=CertifyWorkloadKeyRequest(
                        workload_principal=principal,
                        csr_der=buildCsr(ed25519.Ed25519PrivateKey.generate(), principal),
                        idempotency_key=f"after-resolve-{selector}",
                        expected_identity_uuid=selector,
                    ),
                )
                self.assertEqual(
                    authority_scenarios.certifiedIdentityUuid(issued.certificate_der),
                    resolved.identity_uuid,
                )

    async def test_aSeededIdentityUuidIsResolvedAndCertifiedByTheStrictFake(self) -> None:
        """`seedWorkloadIdentityUuid` makes the strict fake (no
        `recover_enrollment_from_operational_tokens`) hold a UUID drawn
        elsewhere: resolve answers it and a certification selecting it
        succeeds; a second, different seed is refused."""
        await self.harness.async_enrollThisCluster()
        operational = self.harness.accessToken()
        principal = self.harness.servicePrincipal("reporting")
        seeded = uuid.uuid4()

        self.sim.seedWorkloadIdentityUuid(principal, seeded)

        self.assertEqual(
            await self.sim.async_resolveWorkloadIncarnations(
                bearer_token=operational,
                request=ResolveWorkloadIncarnationsRequest(workload_principals=(principal,)),
            ),
            [
                WorkloadIncarnation(
                    workload_principal=principal,
                    state=WorkloadIncarnationState.LIVE,
                    identity_uuid=seeded,
                )
            ],
        )
        issued = await self.sim.async_certifyWorkloadKey(
            bearer_token=operational,
            request=CertifyWorkloadKeyRequest(
                workload_principal=principal,
                csr_der=buildCsr(ed25519.Ed25519PrivateKey.generate(), principal),
                idempotency_key="seeded",
                expected_identity_uuid=seeded,
            ),
        )
        self.assertEqual(authority_scenarios.certifiedIdentityUuid(issued.certificate_der), seeded)
        self.assertEqual(certificatePrincipal(issued.certificate_der), principal)
        # Re-seeding the held UUID is a no-op; another is refused, as is the
        # held UUID for a second principal.
        self.sim.seedWorkloadIdentityUuid(principal, seeded)
        with self.assertRaises(ValueError):
            self.sim.seedWorkloadIdentityUuid(principal, uuid.uuid4())
        with self.assertRaises(ValueError):
            self.sim.seedWorkloadIdentityUuid(self.harness.servicePrincipal("ingest"), seeded)


class FakeAdoptsASelectedIdentityUuidTests(IsolatedAsyncioTestCase):
    """The served fake identity authority (built with
    `recover_enrollment_from_operational_tokens`) adopts the selector's UUID
    for a workload it holds none for; the in-process fixture, built without
    it, refuses that selector with `IDENTITY_UUID_MISMATCH`.

    The served fake identity authority keeps workload UUIDs in memory, while
    the Security Controller keeps the UUID it pinned for each running job and
    names it on every renewal (Security Controller design §8.3, *Pin*). A
    restart is a fresh `FakeSimApi` over the same root key, which is what
    `createApp` builds; the first is the authority before the restart.
    """

    def setUp(self) -> None:
        logging.basicConfig(level=logging.INFO)
        self.clock = _MutableClock(_START)
        self.rootKey = ed25519.Ed25519PrivateKey.generate()
        self.clusterId, self.organizationId = uuid.uuid4(), uuid.uuid4()
        self.sim = self._build()
        self.harness = self._harness(self.sim)

    def _build(self) -> FakeSimApi:
        sim = FakeSimApi(
            clock=self.clock,
            issuer_key=self.rootKey,
            # As the served binary builds it, so the restarted fake recovers
            # the enrollment from the pre-restart operational token.
            recover_enrollment_from_operational_tokens=True,
            token_env=_TOKEN_ENV,
        )
        sim.registerCluster(self.clusterId, self.organizationId)
        return sim

    def _harness(self, sim: FakeSimApi) -> authority_scenarios.SimApiScenarioHarness:
        return authority_scenarios.SimApiScenarioHarness(
            api=sim,
            root_key=self.rootKey,
            cluster_id=self.clusterId,
            organization_id=self.organizationId,
            now=lambda: self.clock.now,
            audience=TEST_SERVICES_AUDIENCE,
            recovers_enrollment_from_operational_tokens=True,
        )

    async def _async_certify(
        self,
        sim: FakeSimApi,
        *,
        token: str,
        principal: str,
        idempotency_key: str,
        expected_identity_uuid: uuid.UUID | None,
        key: ed25519.Ed25519PrivateKey | None = None,
    ):
        return await sim.async_certifyWorkloadKey(
            bearer_token=token,
            request=CertifyWorkloadKeyRequest(
                workload_principal=principal,
                csr_der=buildCsr(
                    key if key is not None else ed25519.Ed25519PrivateKey.generate(),
                    principal,
                ),
                idempotency_key=idempotency_key,
                expected_identity_uuid=expected_identity_uuid,
            ),
        )

    async def test_aRestartedFakeKeepsAPinnedWorkloadsIdentityUuid(self) -> None:
        await self.harness.async_enrollThisCluster()
        operational = self.harness.accessToken()
        principal = self.harness.servicePrincipal("reporting")
        before = await self._async_certify(
            self.sim,
            token=operational,
            principal=principal,
            idempotency_key="reporting-generation-1",
            expected_identity_uuid=None,
        )
        pinned = authority_scenarios.certifiedIdentityUuid(before.certificate_der)

        restarted = self._build()
        renewed = await self._async_certify(
            restarted,
            token=operational,
            principal=principal,
            idempotency_key="reporting-generation-2",
            expected_identity_uuid=pinned,
        )

        self.assertEqual(authority_scenarios.certifiedIdentityUuid(renewed.certificate_der), pinned)
        self.assertEqual(certificatePrincipal(renewed.certificate_der), principal)
        # Adopted, not merely accepted once: another UUID is now the mismatch.
        with self.assertRaises(WorkloadIncarnationEnded) as caught:
            await self._async_certify(
                restarted,
                token=operational,
                principal=principal,
                idempotency_key="reporting-generation-3",
                expected_identity_uuid=uuid.uuid4(),
            )
        self.assertEqual(caught.exception.code, WorkloadIncarnationEnded.IDENTITY_UUID_MISMATCH)
        self.assertEqual(
            await restarted.async_resolveWorkloadIncarnations(
                bearer_token=operational,
                request=ResolveWorkloadIncarnationsRequest(workload_principals=(principal,)),
            ),
            [
                WorkloadIncarnation(
                    workload_principal=principal,
                    state=WorkloadIncarnationState.LIVE,
                    identity_uuid=pinned,
                )
            ],
        )
        # And a certification without the selector certifies it too.
        unselected = await self._async_certify(
            restarted,
            token=operational,
            principal=principal,
            idempotency_key="reporting-generation-4",
            expected_identity_uuid=None,
        )
        self.assertEqual(
            authority_scenarios.certifiedIdentityUuid(unselected.certificate_der), pinned
        )

    async def test_anotherPrincipalsUuidIsAMismatchAndNotAdopted(self) -> None:
        """Adoption never gives two principals one UUID (I18)."""
        await self.harness.async_enrollThisCluster()
        operational = self.harness.accessToken()
        first = self.harness.servicePrincipal("reporting")
        second = self.harness.servicePrincipal("ingest")
        firstUuid = authority_scenarios.certifiedIdentityUuid(
            (
                await self._async_certify(
                    self.sim,
                    token=operational,
                    principal=first,
                    idempotency_key="first",
                    expected_identity_uuid=None,
                )
            ).certificate_der
        )

        with self.assertRaises(WorkloadIncarnationEnded) as caught:
            await self._async_certify(
                self.sim,
                token=operational,
                principal=second,
                idempotency_key="second",
                expected_identity_uuid=firstUuid,
            )

        self.assertEqual(caught.exception.code, WorkloadIncarnationEnded.IDENTITY_UUID_MISMATCH)
        (resolved,) = await self.sim.async_resolveWorkloadIncarnations(
            bearer_token=operational,
            request=ResolveWorkloadIncarnationsRequest(workload_principals=(second,)),
        )
        self.assertNotEqual(resolved.identity_uuid, firstUuid)

    async def test_aRefusedCertificationAdoptsNothing(self) -> None:
        """The selector is recorded only with the certificate it certifies."""
        await self.harness.async_enrollThisCluster()
        operational = self.harness.accessToken()
        principal = self.harness.servicePrincipal("reporting")
        # A key certified before, for another principal, is refused
        # `KEY_ALREADY_CERTIFIED` after the selector check passed.
        reusedKey = ed25519.Ed25519PrivateKey.generate()
        await self._async_certify(
            self.sim,
            token=operational,
            principal=self.harness.servicePrincipal("other"),
            idempotency_key="other",
            expected_identity_uuid=None,
            key=reusedKey,
        )
        refusedSelector = uuid.uuid4()
        with self.assertRaises(KeyAlreadyCertified):
            await self._async_certify(
                self.sim,
                token=operational,
                principal=principal,
                idempotency_key="refused",
                expected_identity_uuid=refusedSelector,
                key=reusedKey,
            )

        adopted = uuid.uuid4()
        issued = await self._async_certify(
            self.sim,
            token=operational,
            principal=principal,
            idempotency_key="adopted",
            expected_identity_uuid=adopted,
        )

        self.assertEqual(authority_scenarios.certifiedIdentityUuid(issued.certificate_der), adopted)

    async def test_theStrictFixtureRefusesAnUnseenPrincipalsSelector(self) -> None:
        """Adoption is the served authority's alone: the in-process fixture,
        built without `recover_enrollment_from_operational_tokens`, keeps SIM's
        rule that a selector the live incarnation does not hold is the
        mismatch, and records nothing for it."""
        strict = FakeSimApi(clock=self.clock, issuer_key=self.rootKey, token_env=_TOKEN_ENV)
        strict.registerCluster(self.clusterId, self.organizationId)
        harness = authority_scenarios.SimApiScenarioHarness(
            api=strict,
            root_key=self.rootKey,
            cluster_id=self.clusterId,
            organization_id=self.organizationId,
            now=lambda: self.clock.now,
            audience=TEST_SERVICES_AUDIENCE,
        )
        await harness.async_enrollThisCluster()
        operational = harness.accessToken()
        principal = harness.servicePrincipal("reporting")
        selector = uuid.uuid4()

        with self.assertRaises(WorkloadIncarnationEnded) as caught:
            await self._async_certify(
                strict,
                token=operational,
                principal=principal,
                idempotency_key="strict",
                expected_identity_uuid=selector,
            )

        self.assertEqual(caught.exception.code, WorkloadIncarnationEnded.IDENTITY_UUID_MISMATCH)
        # Not adopted: the principal resolves to a UUID of the fake's own.
        (resolved,) = await strict.async_resolveWorkloadIncarnations(
            bearer_token=operational,
            request=ResolveWorkloadIncarnationsRequest(workload_principals=(principal,)),
        )
        self.assertNotEqual(resolved.identity_uuid, selector)


class SharedIssuerKeyTests(IsolatedAsyncioTestCase):
    """`FakeSimApi(issuer_key=...)`: the authority survives its own process.

    The fake identity authority reads its delegation root from a file so that
    a restarted pod is the same identity authority as before. This is that
    property stated as a test: two independently built fakes over one key issue
    certificates that verify against one anchor, so a token minted under a
    certificate the first one issued is accepted by a verifier pinned to the
    second's anchor.
    """

    def setUp(self) -> None:
        logging.basicConfig(level=logging.INFO)
        self.clock = _MutableClock(_START)
        self.rootKey = ed25519.Ed25519PrivateKey.generate()
        self.clusterId = uuid.uuid4()
        self.organizationId = uuid.uuid4()
        self.principal = securityControllerPrincipal(self.clusterId)

    def _build(self) -> FakeSimApi:
        sim = FakeSimApi(
            clock=self.clock, issuer_key=self.rootKey, token_env=_TOKEN_ENV
        )
        sim.registerCluster(self.clusterId, self.organizationId)
        return sim

    async def test_twoFakesOverOneKeyShareOneTrustAnchor(self) -> None:
        first = self._build()
        second = self._build()

        self.assertEqual(
            first.issuerPublicKey.public_bytes_raw(),
            self.rootKey.public_key().public_bytes_raw(),
        )
        self.assertEqual(
            second.issuerPublicKey.public_bytes_raw(),
            first.issuerPublicKey.public_bytes_raw(),
        )

        key = ed25519.Ed25519PrivateKey.generate()
        issued = await first.async_enrollSecurityController(
            bearer_token=first.mintBootstrapAccessToken(self.clusterId),
            request=EnrollSecurityControllerRequest(
                cluster_id=self.clusterId,
                csr_der=buildCsr(key, self.principal),
            ),
        )

        token = mintServiceAccessToken(
            private_key=key,
            certificate_der=issued.certificate_der,
            subject=self.principal,
            now_unix=int(self.clock.now.timestamp()),
            scopes=(DEFAULT_SCOPE,),
            audience=TEST_AUDIENCE,
            issuer=TEST_ISSUER,
        )
        verified = verifyServiceAccessToken(
            token,
            trust_anchors=[second.issuerPublicKey],
            nowUnix=int(self.clock.now.timestamp()),
            config=ServiceTokenVerifierConfig(
                issuer=TEST_ISSUER,
                audience=TEST_AUDIENCE,
                audience_policy=AudiencePolicy(ordinary=TEST_AUDIENCE),
            ),
        )
        self.assertEqual(str(verified.principal), self.principal)

    async def test_aGeneratedIssuerKeyIsNotTheCallersKey(self) -> None:
        """The default is unchanged: no `issuer_key`, no shared anchor."""
        generated = FakeSimApi(clock=self.clock, token_env=_TOKEN_ENV)
        self.assertNotEqual(
            generated.issuerPublicKey.public_bytes_raw(),
            self.rootKey.public_key().public_bytes_raw(),
        )


class BootstrapHelperAgreesWithTheLibraryTests(IsolatedAsyncioTestCase):
    """The test helper and the production library mint the same credential.

    `authority_scenarios.mintAuthorityAccessToken` and
    `service_identity_tokens.bootstrap.mintBootstrapSecurityControllerToken`
    are the same §6.2 sequence with different defaulting, and this is what says
    so: if the helper's bootstrap case drifted -- a different scope, a longer
    life, a different subject -- every scenario below would keep passing while
    testing a credential no deploy ever produces.
    """

    def test_theHelperAndTheLibraryAgreeOnScopeAndLifetime(self) -> None:
        rootKey = ed25519.Ed25519PrivateKey.generate()
        clusterId = uuid.uuid4()
        organizationId = uuid.uuid4()
        now = datetime(2026, 9, 8, 12, 0, 0, tzinfo=timezone.utc)

        fromHelper = verifyServiceAccessToken(
            authority_scenarios.mintAuthorityAccessToken(
                root_key=rootKey,
                cluster_id=clusterId,
                organization_id=organizationId,
                now=now,
                audience=TEST_SERVICES_AUDIENCE,
                scopes=(BOOTSTRAP_SCOPE,),
            ),
            trust_anchors=[rootKey.public_key()],
            nowUnix=int(now.timestamp()),
            config=ServiceTokenVerifierConfig(
                audience=TEST_SERVICES_AUDIENCE,
                audience_policy=AudiencePolicy(
                    ordinary=TEST_AUDIENCE,
                    services=TEST_SERVICES_AUDIENCE,
                ),
                issuer=TEST_ISSUER,
            ),
        )
        fromLibrary = verifyServiceAccessToken(
            mintBootstrapSecurityControllerToken(
                root_key=rootKey,
                cluster_id=clusterId,
                issuer_common_name=(
                    authority_scenarios.AUTHORITY_ISSUER_COMMON_NAME
                ),
                audience=TEST_SERVICES_AUDIENCE,
                now=now,
                # The identity the helper certifies, so the two mints differ
                # only where the helper might.
                certified_identity=CertifiedIdentity(
                    identityUuid=authority_scenarios.securityControllerIdentityUuid(clusterId),
                    organizationId=organizationId,
                ),
                issuer=TEST_ISSUER,
            ),
            trust_anchors=[rootKey.public_key()],
            nowUnix=int(now.timestamp()),
            config=ServiceTokenVerifierConfig(
                audience=TEST_SERVICES_AUDIENCE,
                audience_policy=AudiencePolicy(
                    ordinary=TEST_AUDIENCE,
                    services=TEST_SERVICES_AUDIENCE,
                ),
                issuer=TEST_ISSUER,
            ),
        )

        self.assertEqual(fromHelper.scopes, frozenset({BOOTSTRAP_SCOPE}))
        self.assertEqual(fromHelper.scopes, fromLibrary.scopes)
        self.assertEqual(
            fromLibrary.expiresAtUnix - fromLibrary.issuedAtUnix,
            BOOTSTRAP_TOKEN_MAX_LIFETIME_SECONDS,
        )
        self.assertEqual(
            fromHelper.expiresAtUnix - fromHelper.issuedAtUnix,
            fromLibrary.expiresAtUnix - fromLibrary.issuedAtUnix,
        )
        self.assertEqual(str(fromHelper.principal), str(fromLibrary.principal))
        self.assertEqual(fromHelper.audience, fromLibrary.audience)


class FakeTokenEnvTests(IsolatedAsyncioTestCase):
    """`FakeSimApi(token_env=...)`: SIM's issuer and the services audience,
    both ways (SIM §5, §8; unified design §4.5)."""

    def setUp(self) -> None:
        logging.basicConfig(level=logging.INFO)
        self.clock = _MutableClock(_START)
        self.clusterId = uuid.uuid4()

    def _build(self, **kwargs) -> FakeSimApi:
        sim = FakeSimApi(clock=self.clock, **kwargs)
        sim.registerCluster(self.clusterId, uuid.uuid4())
        return sim

    def test_theBootstrapTokenCarriesTheFakesIssuerAndAudience(self) -> None:
        sim = self._build(token_env=_TOKEN_ENV)

        verified = verifyServiceAccessToken(
            sim.mintBootstrapAccessToken(self.clusterId),
            trust_anchors=[sim.issuerPublicKey],
            nowUnix=int(self.clock.now.timestamp()),
            config=ServiceTokenVerifierConfig(
                audience=TEST_SERVICES_AUDIENCE,
                audience_policy=AudiencePolicy(
                    ordinary=TEST_ORDINARY_AUDIENCE,
                    services=TEST_SERVICES_AUDIENCE,
                ),
                issuer=_TOKEN_ENV.simIssuer,
            ),
        )
        self.assertEqual(verified.audience, frozenset({TEST_SERVICES_AUDIENCE}))
        self.assertEqual(verified.issuer, _TOKEN_ENV.simIssuer)

    def test_theTokenEnvironmentIsRequired(self) -> None:
        """No default: every caller names the issuer and audiences its routes verify."""
        with self.assertRaises(TypeError):
            FakeSimApi(clock=self.clock)  # type: ignore[call-arg]
        for missing in ("simIssuer", "ordinaryAudience", "servicesAudience"):
            with self.subTest(missing=missing):
                with self.assertRaises(ValueError):
                    FakeSimApi(clock=self.clock, token_env=dataclasses.replace(_TOKEN_ENV, **{missing: None}))

    async def test_aBootstrapTokenOfAnotherAudienceOrIssuerDoesNotEnroll(self) -> None:
        """The fake's own bootstrap token, from a fake of another audience over
        the same root -- the ordinary audience, or the identity audience, which
        is for federation only (unified design §4.4) -- or of another issuer,
        User Manager's or the retired single one (§4.5), is refused: only `aud`
        or `iss` differs."""
        rootKey = ed25519.Ed25519PrivateKey.generate()
        servicesSim = self._build(issuer_key=rootKey, token_env=_TOKEN_ENV)
        key = ed25519.Ed25519PrivateKey.generate()
        request = EnrollSecurityControllerRequest(
            cluster_id=self.clusterId,
            csr_der=buildCsr(key, securityControllerPrincipal(self.clusterId)),
        )

        for change in (
            {"servicesAudience": TEST_ORDINARY_AUDIENCE},
            {"servicesAudience": TEST_IDENTITY_AUDIENCE},
            {"simIssuer": _TOKEN_ENV.userIssuer},
            {"simIssuer": "https://identity.lumesof.dev"},
        ):
            with self.subTest(**change):
                otherSim = self._build(
                    issuer_key=rootKey, token_env=dataclasses.replace(_TOKEN_ENV, **change)
                )
                with self.assertRaises(Unauthorized):
                    await servicesSim.async_enrollSecurityController(
                        bearer_token=otherSim.mintBootstrapAccessToken(self.clusterId),
                        request=request,
                    )
        issued = await servicesSim.async_enrollSecurityController(
            bearer_token=servicesSim.mintBootstrapAccessToken(self.clusterId),
            request=request,
        )
        self.assertEqual(
            x509.load_der_x509_certificate(issued.certificate_der)
            .public_key()
            .public_bytes_raw(),
            key.public_key().public_bytes_raw(),
        )


if __name__ == "__main__":
    import unittest

    unittest.main()
