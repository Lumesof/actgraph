"""The identity-UUID subject, the one subject form (OIDC design §16.4).

A token minted under a certificate carrying the certified-identity profile has
`sub = service:<identity UUID>`, and the verifier hands back the readable
principal from the certified `email`. A UUID-form subject is refused unless
the profile and all four certified claims back it. A readable subject is
refused in every form -- over a profile-less certificate, and over a profiled
one with or without the certified claims (SCP design §6.5 SIM-side gate S12);
the minter still writes it for a profile-less certificate, and nothing accepts
it.

Everything is real: certificates are issued and signed with `cryptography`,
tokens are minted by `mintServiceAccessToken` and verified by
`verifyServiceAccessToken`. The hand-signed tokens are what a conforming
minter never writes; each is signed with the certified key, so the only thing
wrong with it is the property under test.
"""

from __future__ import annotations

import base64
from datetime import datetime, timedelta, timezone
import json
import logging
import unittest
import uuid

from cryptography import x509
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from cryptography.hazmat.primitives.serialization import Encoding

from lumecode.iam.common.jose_codec import encodeBase64url
from lumecode.iam.common.token_contract import (
    deriveEd25519KeyId,
    AudiencePolicy,
)
from lumecode.iam.service_identity_tokens.bootstrap import (
    mintBootstrapSecurityControllerToken,
    mintSelfIssuedServiceAccessToken,
)
from lumecode.iam.service_identity_tokens.contract import (
    BOOTSTRAP_SCOPE,
    DEFAULT_SCOPE,
    SERVICE_ACCESS_TOKEN_TYPE,
    CertifiedIdentity,
    InvalidServiceTokenError,
    NamespaceKind,
    VerificationFailureReason,
    ServiceTokenVerifierConfig,
)
from lumecode.iam.service_identity_tokens.delegation import (
    issueDelegationCertificate,
)
from lumecode.iam.service_identity_tokens.minter import mintServiceAccessToken
from lumecode.iam.service_identity_tokens.verifier import verifyServiceAccessToken
from lumecode.iam.common.testing.token_env_fixture import TEST_AUDIENCE, TEST_ISSUER

_ORGANIZATION_ID = uuid.UUID("8ac4df1e-6977-40b8-8ff0-cc9e8f413b53")
_IDENTITY_UUID = uuid.UUID("3f2a9c1e-5b7d-4e8f-9a0b-1c2d3e4f5a6b")
_CLUSTER_ID = uuid.UUID("5d0c7a2e-91f4-4b6a-8e3d-2c1b0a9f8e7d")
_PRINCIPAL = f"service:billing@{_ORGANIZATION_ID}-workloads.lumesof.dev"
_EMAIL = f"billing@{_ORGANIZATION_ID}-workloads.lumesof.dev"
_UUID_SUBJECT = f"service:{_IDENTITY_UUID}"
_NOT_BEFORE = datetime(2026, 10, 21, 12, 0, 0, tzinfo=timezone.utc)
_NOW_UNIX = int(_NOT_BEFORE.timestamp())
_LIFETIME = timedelta(hours=6)


def _buildCsr(*, private_key: Ed25519PrivateKey, principal: str) -> bytes:
    return (
        x509.CertificateSigningRequestBuilder()
        .subject_name(x509.Name([]))
        .add_extension(
            x509.SubjectAlternativeName([x509.UniformResourceIdentifier(principal)]),
            critical=True,
        )
        .sign(private_key, None)
        .public_bytes(Encoding.DER)
    )


def _payload(token: str) -> dict[str, object]:
    segment = token.split(".")[1]
    return json.loads(base64.urlsafe_b64decode(segment + "=" * (-len(segment) % 4)))


def _canonicalJson(value: dict[str, object]) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":")).encode("utf-8")


class UuidSubjectTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        logging.basicConfig(level=logging.INFO)

    def setUp(self) -> None:
        self._issuerKey = Ed25519PrivateKey.generate()
        self._anchors = (self._issuerKey.public_key(),)
        self._delegatedKey = Ed25519PrivateKey.generate()

    # ---------------------------------------------------------------- helpers

    def _issue(self, certifiedIdentity: CertifiedIdentity | None) -> bytes:
        return issueDelegationCertificate(
            csr_der=_buildCsr(private_key=self._delegatedKey, principal=_PRINCIPAL),
            principal=_PRINCIPAL,
            issuer_private_key=self._issuerKey,
            issuer_common_name="test-service-identity-manager",
            not_before=_NOT_BEFORE,
            lifetime=_LIFETIME,
            serial_number=7,
            certified_identity=certifiedIdentity,
        )

    def _profiled(self) -> bytes:
        return self._issue(
            CertifiedIdentity(identityUuid=_IDENTITY_UUID, organizationId=_ORGANIZATION_ID)
        )

    def _mint(self, certificateDer: bytes) -> str:
        return mintServiceAccessToken(
            private_key=self._delegatedKey,
            certificate_der=certificateDer,
            subject=_PRINCIPAL,
            now_unix=_NOW_UNIX,
            audience=TEST_AUDIENCE,
            issuer=TEST_ISSUER,
        )

    def _verify(self, token: str):
        return verifyServiceAccessToken(
            token, trust_anchors=self._anchors, nowUnix=_NOW_UNIX,
            config=ServiceTokenVerifierConfig(
                issuer=TEST_ISSUER,
                audience=TEST_AUDIENCE,
                audience_policy=AudiencePolicy(ordinary=TEST_AUDIENCE),
            ),
        )

    def _signedToken(self, certificateDer: bytes, claims: dict[str, object]) -> str:
        """A token signed by the certified key over `claims`, as a minter would."""
        header = {
            "alg": "EdDSA",
            "typ": SERVICE_ACCESS_TOKEN_TYPE,
            "kid": deriveEd25519KeyId(
                encodeBase64url(self._delegatedKey.public_key().public_bytes_raw())
            ),
            "x5c": [base64.b64encode(certificateDer).decode("ascii")],
        }
        headerSegment = encodeBase64url(_canonicalJson(header))
        payloadSegment = encodeBase64url(_canonicalJson(claims))
        signature = self._delegatedKey.sign(
            f"{headerSegment}.{payloadSegment}".encode("ascii")
        )
        return f"{headerSegment}.{payloadSegment}.{encodeBase64url(signature)}"

    def _baseClaims(self, subject: str) -> dict[str, object]:
        return {
            "iss": TEST_ISSUER,
            "aud": TEST_AUDIENCE,
            "sub": subject,
            "iat": _NOW_UNIX,
            "exp": _NOW_UNIX + 3600,
            "jti": str(uuid.uuid4()),
            "scope": DEFAULT_SCOPE,
        }

    def _certifiedClaims(self, subject: str = _UUID_SUBJECT) -> dict[str, object]:
        return {
            **self._baseClaims(subject),
            "email": _EMAIL,
            "organization_id": str(_ORGANIZATION_ID),
            "binding": "delegated",
            "grant_id": None,
        }

    def _assertInvalidClaims(self, token: str) -> None:
        with self.assertRaises(InvalidServiceTokenError) as errorContext:
            self._verify(token)
        self.assertEqual(
            errorContext.exception.reason, VerificationFailureReason.INVALID_CLAIMS
        )

    # ---------------------------------------------------------------- minting

    def test_aProfiledMintCarriesTheIdentityUuidSubject(self) -> None:
        claims = _payload(self._mint(self._profiled()))

        self.assertEqual(claims["sub"], _UUID_SUBJECT)
        self.assertEqual(claims["email"], _EMAIL)

    def test_aProfileLessMintKeepsTheReadableSubject(self) -> None:
        claims = _payload(self._mint(self._issue(None)))

        self.assertEqual(claims["sub"], _PRINCIPAL)
        self.assertNotIn("email", claims)

    def test_theMinterStillRefusesASubjectOtherThanTheCertificatePrincipal(self) -> None:
        with self.assertRaises(ValueError):
            mintServiceAccessToken(
                private_key=self._delegatedKey,
                certificate_der=self._profiled(),
                subject=f"service:payroll@{_ORGANIZATION_ID}-workloads.lumesof.dev",
                now_unix=_NOW_UNIX,
                audience=TEST_AUDIENCE,
                issuer=TEST_ISSUER,
            )

    # ----------------------------------------------------------- verification

    def test_aUuidSubjectVerifiesToTheReadablePrincipalFromEmail(self) -> None:
        verified = self._verify(self._mint(self._profiled()))

        self.assertEqual(str(verified.principal), _PRINCIPAL)
        self.assertIs(verified.principal.namespaceKind, NamespaceKind.WORKLOAD)
        self.assertEqual(verified.principal.namespaceId, _ORGANIZATION_ID)
        self.assertEqual(verified.certifiedIdentity.identityUuid, _IDENTITY_UUID)

    def test_aUuidSubjectWithoutTheProfileIsRefused(self) -> None:
        """No profile, nothing to name the principal: refused with or without claims."""
        der = self._issue(None)

        self._assertInvalidClaims(self._signedToken(der, self._certifiedClaims()))
        self._assertInvalidClaims(self._signedToken(der, self._baseClaims(_UUID_SUBJECT)))

    def test_aUuidSubjectWithoutTheCertifiedClaimsIsRefused(self) -> None:
        self._assertInvalidClaims(
            self._signedToken(self._profiled(), self._baseClaims(_UUID_SUBJECT))
        )

    def test_aUuidSubjectOtherThanTheCertifiedOneIsRefused(self) -> None:
        der = self._profiled()
        # Sanity: the unaltered claims verify, so each refusal is the subject.
        self._verify(self._signedToken(der, self._certifiedClaims()))
        for subject in (
            f"service:{uuid.uuid4()}",
            f"service:{str(_IDENTITY_UUID).upper()}",
            f"service:{_IDENTITY_UUID.hex}",
            str(_IDENTITY_UUID),
        ):
            with self.subTest(subject=subject):
                self._assertInvalidClaims(
                    self._signedToken(der, self._certifiedClaims(subject))
                )

    def test_theEmailClaimMustEqualTheCertifiedEmailUnderAUuidSubject(self) -> None:
        claims = {
            **self._certifiedClaims(),
            "email": f"payroll@{_ORGANIZATION_ID}-workloads.lumesof.dev",
        }

        self._assertInvalidClaims(self._signedToken(self._profiled(), claims))

    # --------------------------------------------- the readable transition form

    # The readable subject is refused in every form (SCP design §6.5
    # SIM-side gate S12): there is one token format.

    def test_aReadableSubjectOverAProfileLessCertificateIsRefused(self) -> None:
        token = self._mint(self._issue(None))

        self.assertEqual(_payload(token)["sub"], _PRINCIPAL)
        self._assertInvalidClaims(token)

    def test_aReadableSubjectWithoutTheClaimsOverAProfiledCertificateIsRefused(
        self,
    ) -> None:
        self._assertInvalidClaims(
            self._signedToken(self._profiled(), self._baseClaims(_PRINCIPAL))
        )

    def test_aReadableSubjectWithTheClaimsOverAProfiledCertificateIsRefused(
        self,
    ) -> None:
        """The downgrade form: every certified claim correct, the subject
        readable."""
        self._assertInvalidClaims(
            self._signedToken(self._profiled(), self._certifiedClaims(_PRINCIPAL))
        )

    # ------------------------------------------------------------- bootstrap

    def test_aSelfIssuedTokenWithACertifiedIdentityHasTheUuidSubject(self) -> None:
        identity = CertifiedIdentity(
            identityUuid=_IDENTITY_UUID, organizationId=_ORGANIZATION_ID
        )
        minted = mintSelfIssuedServiceAccessToken(
            root_key=self._issuerKey,
            principal=_PRINCIPAL,
            issuer_common_name="test-service-identity-manager",
            audience=TEST_AUDIENCE,
            scopes=(DEFAULT_SCOPE,),
            lifetime=timedelta(hours=1),
            now=_NOT_BEFORE,
            certified_identity=identity,
            issuer=TEST_ISSUER,
        )

        self.assertEqual(_payload(minted.token)["sub"], _UUID_SUBJECT)
        verified = self._verify(minted.token)
        self.assertEqual(str(verified.principal), _PRINCIPAL)
        self.assertEqual(verified.certifiedIdentity, identity)

    def test_aBootstrapTokenWithACertifiedIdentityVerifiesToTheSecurityController(
        self,
    ) -> None:
        token = mintBootstrapSecurityControllerToken(
            root_key=self._issuerKey,
            cluster_id=_CLUSTER_ID,
            issuer_common_name="test-service-identity-manager",
            audience=TEST_AUDIENCE,
            now=_NOT_BEFORE,
            certified_identity=CertifiedIdentity(
                identityUuid=_IDENTITY_UUID, organizationId=_ORGANIZATION_ID
            ),
            issuer=TEST_ISSUER,
        )

        self.assertEqual(_payload(token)["sub"], _UUID_SUBJECT)
        verified = self._verify(token)
        self.assertEqual(
            str(verified.principal),
            f"service:security-controller@{_CLUSTER_ID}-cluster.lumesof.dev",
        )
        self.assertEqual(verified.scopes, frozenset({BOOTSTRAP_SCOPE}))

    def test_aBootstrapTokenWithoutACertifiedIdentityIsRefused(
        self,
    ) -> None:
        """The library still mints the readable form for a profile-less
        certificate; no verifier accepts it."""
        token = mintBootstrapSecurityControllerToken(
            root_key=self._issuerKey,
            cluster_id=_CLUSTER_ID,
            issuer_common_name="test-service-identity-manager",
            audience=TEST_AUDIENCE,
            now=_NOT_BEFORE,
            issuer=TEST_ISSUER,
        )

        self.assertEqual(
            _payload(token)["sub"],
            f"service:security-controller@{_CLUSTER_ID}-cluster.lumesof.dev",
        )
        self._assertInvalidClaims(token)


if __name__ == "__main__":
    unittest.main()
