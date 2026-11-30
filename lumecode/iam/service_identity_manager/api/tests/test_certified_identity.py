"""`FakeSimApi` certifies the OIDC design §16.4 identity profile.

The fake is driven through its real routes with real CSRs and real tokens:
the cluster enrolls on a bootstrap token, presents an operational token it
minted itself, and the certificates that come back are minted with and
verified against the fake's own issuer key. What is asserted is what a
Security Controller and a downstream verifier actually see: the certificate
profile, and the certified claims of a token minted under it.
"""

from __future__ import annotations

import base64
from datetime import datetime, timezone
import json
import logging
from unittest import IsolatedAsyncioTestCase
import unittest
import uuid

from cryptography import x509
from cryptography.hazmat.primitives.asymmetric import ed25519
from cryptography.hazmat.primitives.serialization import Encoding

from lumecode.iam.service_identity_manager.api.contract import (
    CertifyInfrastructureKeyRequest,
    CertifyWorkloadKeyRequest,
    EnrollSecurityControllerRequest,
    RotateSecurityControllerRequest,
)
from lumecode.iam.service_identity_manager.api.fake import (
    FakeSimApi,
    securityControllerPrincipal,
)
from lumecode.iam.service_identity_manager.api.tests.identity_audience_fixture import (
    TEST_SERVICES_AUDIENCE,
)
from lumecode.iam.service_identity_tokens.bootstrap import (
    mintBootstrapSecurityControllerToken,
)
from lumecode.iam.service_identity_tokens.contract import (
    CERTIFIED_IDENTITY_EXTENSION_OID,
    CERTIFIED_TOKEN_CLAIM_NAMES,
    DEFAULT_SCOPE,
    CertifiedIdentity,
    AudiencePolicy,
    ServiceTokenVerifierConfig,
    TokenBinding,
)
from lumecode.iam.service_identity_tokens.delegation import (
    parseDelegationCertificate,
)
from lumecode.iam.service_identity_tokens.minter import mintServiceAccessToken
from lumecode.iam.service_identity_tokens.verifier import verifyServiceAccessToken
from lumecode.iam.common.testing.token_env_fixture import TEST_AUDIENCE, TEST_ISSUER, testTokenEnv

#: The shared test environment the fake verifies under (unified design §4.5).
_TOKEN_ENV = testTokenEnv()

_START = datetime(2026, 10, 21, 12, 0, 0, tzinfo=timezone.utc)
_OID = x509.ObjectIdentifier(CERTIFIED_IDENTITY_EXTENSION_OID)


def buildCsr(key: ed25519.Ed25519PrivateKey, principal: str) -> bytes:
    """The CSR a Security Controller sends: the readable principal, nothing else."""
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


class FakeSimApiCertifiedIdentityTests(IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        logging.basicConfig(level=logging.INFO)
        self.sim = FakeSimApi(clock=lambda: _START, token_env=_TOKEN_ENV)
        self.clusterId = uuid.UUID("11111111-2222-3333-4444-555555555555")
        self.organizationId = uuid.UUID("99999999-8888-7777-6666-555555555555")
        self.sim.registerCluster(self.clusterId, self.organizationId)
        self.principal = securityControllerPrincipal(self.clusterId)
        # Same organization as the cluster: SIM design §9 evaluates
        # `workload.mintTokens` under the same-organization policy, so this is
        # the only workload certification production allows.
        self.workloadOrganizationId = self.organizationId
        self.workloadPrincipal = (
            f"service:reporting@{self.workloadOrganizationId}-workloads.lumesof.dev"
        )

    # ---------------------------------------------------------------- helpers

    async def _async_enroll(self):
        key = ed25519.Ed25519PrivateKey.generate()
        issued = await self.sim.async_enrollSecurityController(
            bearer_token=self.sim.mintBootstrapToken(self.clusterId),
            request=EnrollSecurityControllerRequest(
                cluster_id=self.clusterId, csr_der=buildCsr(key, self.principal)
            ),
        )
        return key, issued.certificate_der

    def _mint(
        self, key, certificateDer: bytes, subject: str, audience: str = TEST_AUDIENCE
    ) -> str:
        return mintServiceAccessToken(
            private_key=key,
            certificate_der=certificateDer,
            subject=subject,
            now_unix=int(_START.timestamp()),
            scopes=(DEFAULT_SCOPE,),
            audience=audience,
            issuer=TEST_ISSUER,
        )

    def _operational(self, key, certificateDer: bytes) -> str:
        """The Security Controller's token for the fake's cluster routes, which
        verify the services audience (SIM design §5)."""
        return self._mint(key, certificateDer, self.principal, audience=TEST_SERVICES_AUDIENCE)

    def _verify(self, token: str, audience: str = TEST_AUDIENCE):
        return verifyServiceAccessToken(
            token,
            trust_anchors=[self.sim.issuerPublicKey],
            nowUnix=int(_START.timestamp()),
            config=ServiceTokenVerifierConfig(
                audience=audience,
                audience_policy=(
                    AudiencePolicy(ordinary=TEST_AUDIENCE)
                    if audience == TEST_AUDIENCE
                    else AudiencePolicy(ordinary=TEST_AUDIENCE, services=audience)
                ),
                issuer=TEST_ISSUER,
            ),
        )

    async def _async_certifyWorkload(
        self, operationalToken: str, principal: str, idempotencyKey: str
    ):
        key = ed25519.Ed25519PrivateKey.generate()
        issued = await self.sim.async_certifyWorkloadKey(
            bearer_token=operationalToken,
            request=CertifyWorkloadKeyRequest(
                workload_principal=principal,
                csr_der=buildCsr(key, principal),
                idempotency_key=idempotencyKey,
            ),
        )
        return key, issued.certificate_der

    # ------------------------------------------------------------------ tests

    async def test_enrollmentCertificateCarriesTheProfile(self) -> None:
        _, certificateDer = await self._async_enroll()

        certificate = x509.load_der_x509_certificate(certificateDer)
        san = certificate.extensions.get_extension_for_class(x509.SubjectAlternativeName)
        self.assertEqual(len(san.value), 2)
        self.assertEqual(
            san.value.get_values_for_type(x509.RFC822Name),
            [self.principal.removeprefix("service:")],
        )
        self.assertTrue(certificate.extensions.get_extension_for_oid(_OID).critical)
        parsed = parseDelegationCertificate(certificateDer)
        self.assertEqual(str(parsed.principal), self.principal)
        self.assertEqual(
            san.value.get_values_for_type(x509.UniformResourceIdentifier),
            [f"service:{parsed.certifiedIdentity.identityUuid}"],
        )
        # A CLUSTER principal belongs to the organization the cluster was
        # registered under.
        self.assertEqual(parsed.certifiedIdentity.organizationId, self.organizationId)
        self.assertIs(parsed.certifiedIdentity.binding, TokenBinding.DELEGATED)
        self.assertIsNone(parsed.certifiedIdentity.grantId)

    async def test_aTokenMintedUnderAFakeCertificateCarriesVerifiedClaims(self) -> None:
        key, certificateDer = await self._async_enroll()
        token = self._mint(key, certificateDer, self.principal)

        segment = token.split(".")[1]
        claims = json.loads(base64.urlsafe_b64decode(segment + "=" * (-len(segment) % 4)))
        self.assertEqual(set(claims), CERTIFIED_TOKEN_CLAIM_NAMES)
        # The subject is the certified identity UUID; the readable principal
        # travels only in `email` (OIDC design §16.4).
        self.assertEqual(
            claims["sub"],
            f"service:{parseDelegationCertificate(certificateDer).certifiedIdentity.identityUuid}",
        )
        self.assertEqual(claims["email"], self.principal.removeprefix("service:"))
        self.assertEqual(claims["organization_id"], str(self.organizationId))
        self.assertEqual(claims["binding"], "delegated")
        self.assertIsNone(claims["grant_id"])

        verified = self._verify(token)
        self.assertEqual(
            verified.certifiedIdentity,
            parseDelegationCertificate(certificateDer).certifiedIdentity,
        )

    async def test_workloadCertificateNamesItsOwnOrganization(self) -> None:
        key, certificateDer = await self._async_enroll()
        operational = self._operational(key, certificateDer)

        workloadKey, workloadDer = await self._async_certifyWorkload(
            operational, self.workloadPrincipal, "reporting-1"
        )

        verified = self._verify(self._mint(workloadKey, workloadDer, self.workloadPrincipal))
        self.assertEqual(str(verified.principal), self.workloadPrincipal)
        self.assertEqual(
            verified.certifiedIdentity.organizationId, self.workloadOrganizationId
        )

    async def test_identityUuidIsStablePerPrincipalAndDistinctAcrossPrincipals(
        self,
    ) -> None:
        key, certificateDer = await self._async_enroll()
        operational = self._operational(key, certificateDer)
        otherPrincipal = (
            f"service:billing@{self.workloadOrganizationId}-workloads.lumesof.dev"
        )

        _, first = await self._async_certifyWorkload(
            operational, self.workloadPrincipal, "reporting-1"
        )
        _, second = await self._async_certifyWorkload(
            operational, self.workloadPrincipal, "reporting-2"
        )
        _, other = await self._async_certifyWorkload(
            operational, otherPrincipal, "billing-1"
        )

        firstUuid = parseDelegationCertificate(first).certifiedIdentity.identityUuid
        self.assertNotEqual(first, second)
        self.assertEqual(
            parseDelegationCertificate(second).certifiedIdentity.identityUuid, firstUuid
        )
        otherUuid = parseDelegationCertificate(other).certifiedIdentity.identityUuid
        enrolledUuid = parseDelegationCertificate(certificateDer).certifiedIdentity.identityUuid
        self.assertEqual(len({firstUuid, otherUuid, enrolledUuid}), 3)

    async def test_identityUuidIsNeverDerivedFromTheName(self) -> None:
        """Two authorities certifying one principal assign unrelated UUIDs."""
        _, certificateDer = await self._async_enroll()
        secondSim = FakeSimApi(clock=lambda: _START, token_env=_TOKEN_ENV)
        secondSim.registerCluster(self.clusterId, self.organizationId)
        key = ed25519.Ed25519PrivateKey.generate()
        issued = await secondSim.async_enrollSecurityController(
            bearer_token=secondSim.mintBootstrapToken(self.clusterId),
            request=EnrollSecurityControllerRequest(
                cluster_id=self.clusterId, csr_der=buildCsr(key, self.principal)
            ),
        )

        self.assertNotEqual(
            parseDelegationCertificate(certificateDer).certifiedIdentity.identityUuid,
            parseDelegationCertificate(issued.certificate_der).certifiedIdentity.identityUuid,
        )

    async def test_aRestartedAuthorityKeepsTheRecoveredSecurityControllerUuid(
        self,
    ) -> None:
        """The served authority's restart: recovery restores the UUID too.

        Two `FakeSimApi` instances over one root key, as the served binary is
        across a pod reschedule. The second learns of the enrollment only from
        the Security Controller's operational token, and the certificate it
        issues at the next rotation must name the pre-restart identity UUID.
        """
        rootKey = ed25519.Ed25519PrivateKey.generate()
        before = FakeSimApi(
            clock=lambda: _START,
            issuer_key=rootKey,
            recover_enrollment_from_operational_tokens=True,
            token_env=_TOKEN_ENV,
        )
        before.registerCluster(self.clusterId, self.organizationId)
        key = ed25519.Ed25519PrivateKey.generate()
        enrolled = await before.async_enrollSecurityController(
            bearer_token=before.mintBootstrapToken(self.clusterId),
            request=EnrollSecurityControllerRequest(
                cluster_id=self.clusterId, csr_der=buildCsr(key, self.principal)
            ),
        )
        uuidBefore = parseDelegationCertificate(
            enrolled.certificate_der
        ).certifiedIdentity.identityUuid

        after = FakeSimApi(
            clock=lambda: _START,
            issuer_key=rootKey,
            recover_enrollment_from_operational_tokens=True,
            token_env=_TOKEN_ENV,
        )
        after.registerCluster(self.clusterId, self.organizationId)
        rotatedKey = ed25519.Ed25519PrivateKey.generate()
        rotated = await after.async_rotateSecurityController(
            bearer_token=self._operational(key, enrolled.certificate_der),
            request=RotateSecurityControllerRequest(
                cluster_id=self.clusterId,
                csr_der=buildCsr(rotatedKey, self.principal),
            ),
        )

        self.assertEqual(
            parseDelegationCertificate(
                rotated.certificate_der
            ).certifiedIdentity.identityUuid,
            uuidBefore,
        )

    async def test_infrastructureCertificateCarriesTheProfile(self) -> None:
        key, certificateDer = await self._async_enroll()
        operational = self._operational(key, certificateDer)
        flowServerPrincipal = f"service:flow-server@{self.clusterId}-cluster.lumesof.dev"
        flowServerKey = ed25519.Ed25519PrivateKey.generate()

        issued = await self.sim.async_certifyInfrastructureKey(
            bearer_token=operational,
            request=CertifyInfrastructureKeyRequest(
                target_principal=flowServerPrincipal,
                csr_der=buildCsr(flowServerKey, flowServerPrincipal),
                idempotency_key="flow-server-1",
            ),
        )

        verified = self._verify(
            self._mint(flowServerKey, issued.certificate_der, flowServerPrincipal)
        )
        self.assertEqual(str(verified.principal), flowServerPrincipal)
        self.assertEqual(verified.certifiedIdentity.organizationId, self.organizationId)


    async def test_theSecurityControllerKeepsItsBootstrapUuidThroughRotationAndRestart(
        self,
    ) -> None:
        """`fake` mode: the root holder draws the UUID; the authority adopts it.

        The deploy path mints the bootstrap token under the authority's own
        root with a UUID it drew (`deploy_orchestration.py`). Enrollment,
        rotation, and rotation after a restart of the served authority all
        certify that same UUID: one continuous Security Controller identity.
        """
        rootKey = ed25519.Ed25519PrivateKey.generate()
        bootstrapUuid = uuid.uuid4()
        sim = FakeSimApi(
            clock=lambda: _START,
            issuer_key=rootKey,
            recover_enrollment_from_operational_tokens=True,
            token_env=_TOKEN_ENV,
        )
        sim.registerCluster(self.clusterId, self.organizationId)
        bootstrapToken = mintBootstrapSecurityControllerToken(
            root_key=rootKey,
            cluster_id=self.clusterId,
            issuer_common_name="fake-service-identity-manager",
            # Enroll is a cluster route: the services audience (SIM design §8).
            audience=TEST_SERVICES_AUDIENCE,
            now=_START,
            certified_identity=CertifiedIdentity(
                identityUuid=bootstrapUuid, organizationId=self.organizationId
            ),
            issuer=TEST_ISSUER,
        )
        key = ed25519.Ed25519PrivateKey.generate()
        enrolled = await sim.async_enrollSecurityController(
            bearer_token=bootstrapToken,
            request=EnrollSecurityControllerRequest(
                cluster_id=self.clusterId, csr_der=buildCsr(key, self.principal)
            ),
        )
        rotatedKey = ed25519.Ed25519PrivateKey.generate()
        rotated = await sim.async_rotateSecurityController(
            bearer_token=self._operational(key, enrolled.certificate_der),
            request=RotateSecurityControllerRequest(
                cluster_id=self.clusterId,
                csr_der=buildCsr(rotatedKey, self.principal),
            ),
        )
        restarted = FakeSimApi(
            clock=lambda: _START,
            issuer_key=rootKey,
            recover_enrollment_from_operational_tokens=True,
            token_env=_TOKEN_ENV,
        )
        restarted.registerCluster(self.clusterId, self.organizationId)
        afterRestart = await restarted.async_rotateSecurityController(
            bearer_token=self._operational(rotatedKey, rotated.certificate_der),
            request=RotateSecurityControllerRequest(
                cluster_id=self.clusterId,
                csr_der=buildCsr(ed25519.Ed25519PrivateKey.generate(), self.principal),
            ),
        )

        for label, certificateDer in (
            ("enrolled", enrolled.certificate_der),
            ("rotated", rotated.certificate_der),
            ("after restart", afterRestart.certificate_der),
        ):
            with self.subTest(certificate=label):
                self.assertEqual(
                    parseDelegationCertificate(
                        certificateDer
                    ).certifiedIdentity.identityUuid,
                    bootstrapUuid,
                )
        # The operational token names the same identity in its subject.
        operational = self._mint(key, enrolled.certificate_der, self.principal)
        segment = operational.split(".")[1]
        claims = json.loads(base64.urlsafe_b64decode(segment + "=" * (-len(segment) % 4)))
        self.assertEqual(claims["sub"], f"service:{bootstrapUuid}")

    async def test_bootstrapAccessTokenCarriesTheCertifiedClaims(self) -> None:
        """The fake's bootstrap token, minted through the library's sequence
        with the identity it holds for the Security Controller (OIDC design
        §16.4): the UUID subject, and the same UUID enrollment certifies."""
        token = self.sim.mintBootstrapAccessToken(self.clusterId)
        # Minted for enroll, a cluster route: the services audience (SIM design §8).
        verified = self._verify(token, audience=TEST_SERVICES_AUDIENCE)

        self.assertEqual(str(verified.principal), self.principal)
        self.assertEqual(verified.certifiedIdentity.organizationId, self.organizationId)
        self.assertIs(verified.certifiedIdentity.binding, TokenBinding.DELEGATED)
        segment = token.split(".")[1]
        claims = json.loads(base64.urlsafe_b64decode(segment + "=" * (-len(segment) % 4)))
        self.assertEqual(
            claims["sub"], f"service:{verified.certifiedIdentity.identityUuid}"
        )
        key = ed25519.Ed25519PrivateKey.generate()
        enrolled = await self.sim.async_enrollSecurityController(
            bearer_token=token,
            request=EnrollSecurityControllerRequest(
                cluster_id=self.clusterId, csr_der=buildCsr(key, self.principal)
            ),
        )
        self.assertEqual(
            parseDelegationCertificate(
                enrolled.certificate_der
            ).certifiedIdentity.identityUuid,
            verified.certifiedIdentity.identityUuid,
        )

if __name__ == "__main__":
    unittest.main()
