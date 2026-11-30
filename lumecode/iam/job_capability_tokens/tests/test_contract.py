from __future__ import annotations

import logging
import unittest
import uuid

from lumecode.iam.job_capability_tokens.contract import (
    DEFAULT_LIFETIME,
    JOB_CAPABILITY_TOKEN_TYPE,
    MAX_CLOCK_SKEW_SECONDS,
    MAX_TOKEN_BYTES,
    MAX_TOKEN_LIFETIME_SECONDS,
    REQUIRED_CLAIM_NAMES,
    REQUIRED_HEADER_NAMES,
    CapabilityTokenVerifierConfig,
    InvalidCapabilityTokenError,
    ServicePrincipal,
    VerificationFailureReason,
    VerifiedJobCapability,
    parseServicePrincipal,
    securityControllerPrincipal,
)
from lumecode.iam.service_identity_tokens import contract as service_contract
from lumecode.iam.common import token_contract as common_contract
from lumecode.iam.common.testing.token_env_fixture import TEST_ISSUER

_CLUSTER_ID = uuid.UUID("0d1f9a1c-3a24-4f4c-9a1b-5c7a2b4d6e8f")


class JobCapabilityContractTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        logging.basicConfig(level=logging.INFO)

    def test_pinnedConstantsMatchTheDesign(self) -> None:
        self.assertEqual(JOB_CAPABILITY_TOKEN_TYPE, "lumesof-job-capability+jwt")
        self.assertEqual(int(DEFAULT_LIFETIME.total_seconds()), 900)
        self.assertEqual(REQUIRED_HEADER_NAMES, frozenset(("alg", "typ", "kid")))
        self.assertEqual(
            REQUIRED_CLAIM_NAMES,
            frozenset(
                (
                    "iss",
                    "aud",
                    "sub",
                    "cluster_id",
                    "submission_hash",
                    "service_principals",
                    "actions",
                    "iat",
                    "exp",
                    "jti",
                )
            ),
        )

    def test_limitsAndPrincipalsAreTheSiblingLibrariesNotCopies(self) -> None:
        self.assertIs(MAX_TOKEN_BYTES, common_contract.MAX_TOKEN_BYTES)
        self.assertIs(
            MAX_TOKEN_LIFETIME_SECONDS, common_contract.MAX_TOKEN_LIFETIME_SECONDS
        )
        self.assertIs(MAX_CLOCK_SKEW_SECONDS, common_contract.MAX_CLOCK_SKEW_SECONDS)
        self.assertIs(
            VerificationFailureReason, common_contract.VerificationFailureReason
        )
        self.assertIs(ServicePrincipal, service_contract.ServicePrincipal)
        self.assertIs(parseServicePrincipal, service_contract.parseServicePrincipal)

    def test_securityControllerPrincipalMatchesTheCustodySpelling(self) -> None:
        # The same string
        # `//lumecode/actgraph/security_controller/custody/keys.py`
        # `securityControllerPrincipal` produces. Spelled as a literal here
        # rather than imported because an IAM library must not depend on
        # Lumeflow; if that sibling ever changes its template, this fails.
        self.assertEqual(
            securityControllerPrincipal(_CLUSTER_ID),
            "service:security-controller@"
            "0d1f9a1c-3a24-4f4c-9a1b-5c7a2b4d6e8f-cluster.lumesof.dev",
        )
        principal = parseServicePrincipal(securityControllerPrincipal(_CLUSTER_ID))
        self.assertEqual(principal.name, "security-controller")
        self.assertEqual(principal.domain, f"{_CLUSTER_ID}-cluster.lumesof.dev")

    def test_securityControllerPrincipalRejectsANonUuidCluster(self) -> None:
        for clusterId in (str(_CLUSTER_ID), None, 1):
            with self.subTest(clusterId=clusterId):
                with self.assertRaises(ValueError):
                    securityControllerPrincipal(clusterId)

    def test_verifierConfigHasNoDefaultIssuer(self) -> None:
        # Unified design §4.5: the issuer is configured, never defaulted.
        with self.assertRaises(TypeError):
            CapabilityTokenVerifierConfig(expected_cluster_id=_CLUSTER_ID)

    def test_verifierConfigRejectsAnEmptyIssuer(self) -> None:
        config = CapabilityTokenVerifierConfig(
            expected_cluster_id=_CLUSTER_ID,
            issuer=TEST_ISSUER,
        )
        self.assertEqual(config.issuer, TEST_ISSUER)
        with self.assertRaises(ValueError):
            CapabilityTokenVerifierConfig(
                expected_cluster_id=_CLUSTER_ID, issuer=""
            )

    def test_verifierConfigDerivesTheAudienceFromItsClusterId(self) -> None:
        config = CapabilityTokenVerifierConfig(
            expected_cluster_id=_CLUSTER_ID,
            issuer=TEST_ISSUER,
        )

        self.assertEqual(
            config.expected_audience, securityControllerPrincipal(_CLUSTER_ID)
        )

    def test_verifierConfigRejectsAnotherClustersAudience(self) -> None:
        otherClusterId = uuid.UUID("4d2a5f8b-1c3e-4a6d-8b9f-0e1d2c3b4a59")

        with self.assertRaises(ValueError):
            CapabilityTokenVerifierConfig(
                expected_cluster_id=_CLUSTER_ID,
                expected_audience=securityControllerPrincipal(otherClusterId),
                issuer=TEST_ISSUER,
            )

    def test_verifierConfigRejectsANonUuidClusterId(self) -> None:
        with self.assertRaises(ValueError):
            CapabilityTokenVerifierConfig(
                expected_cluster_id=str(_CLUSTER_ID),
                issuer=TEST_ISSUER,
            )

    def test_invalidCapabilityTokenErrorCarriesTheReason(self) -> None:
        error = InvalidCapabilityTokenError(VerificationFailureReason.UNKNOWN_KEY)
        self.assertEqual(error.reason, VerificationFailureReason.UNKNOWN_KEY)
        self.assertEqual(str(error), "job capability token is not valid")


    def test_aVerifiedJobCapabilityCarriesExactlyOneEntryForm(self) -> None:
        # Unified design §4.2: a launch token's entries are all readable or all
        # identity UUIDs, so the verified result holds exactly one form.
        readable = frozenset(
            (parseServicePrincipal(f"service:trainer@{uuid.uuid4()}-workloads.lumesof.dev"),)
        )
        identityUuids = frozenset((uuid.uuid4(),))
        for principals, uuids in ((frozenset(), frozenset()), (readable, identityUuids)):
            with self.subTest(principals=principals, uuids=uuids):
                with self.assertRaises(ValueError):
                    self._verifiedJobCapability(principals, uuids)
        self.assertEqual(
            self._verifiedJobCapability(readable, frozenset()).service_principals, readable
        )
        self.assertEqual(
            self._verifiedJobCapability(frozenset(), identityUuids).service_identity_uuids,
            identityUuids,
        )

    def _verifiedJobCapability(
        self,
        principals: frozenset[ServicePrincipal],
        identityUuids: frozenset[uuid.UUID],
    ) -> VerifiedJobCapability:
        return VerifiedJobCapability(
            user_id=uuid.uuid4(),
            cluster_id=_CLUSTER_ID,
            submission_hash="0" * 64,
            service_principals=principals,
            issuer=TEST_ISSUER,
            audience=frozenset((securityControllerPrincipal(_CLUSTER_ID),)),
            issuedAtUnix=1_800_000_000,
            expiresAtUnix=1_800_000_900,
            tokenId=uuid.uuid4(),
            keyId="k" * 43,
            service_identity_uuids=identityUuids,
        )


if __name__ == "__main__":
    unittest.main()
