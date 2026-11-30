"""The certified service-token claims and certificate profile (OIDC §16.4).

Everything here is real: certificates are issued and signed with
`cryptography`, tokens are minted by `mintServiceAccessToken` and verified by
`verifyServiceAccessToken` against the issuer's public key. The only
hand-built artifacts are the certificates and payloads a conforming issuer or
minter would never produce, which is what the refusal tests need; they are
signed with the same keys, so the only thing wrong with each is the property
under test.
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
from cryptography.x509.oid import NameOID

from lumecode.iam.common.jose_codec import encodeBase64url
from lumecode.iam.common.token_contract import deriveEd25519KeyId
from lumecode.iam.service_identity_tokens.contract import (
    CERTIFIED_IDENTITY_EXTENSION_OID,
    CERTIFIED_TOKEN_CLAIM_NAMES,
    DEFAULT_SCOPE,
    PERMIT_CLAIM_NAMES,
    REQUIRED_CLAIM_NAMES,
    SECURITY_CONTROLLER_PRINCIPAL_TEMPLATE,
    SERVICE_ACCESS_TOKEN_TYPE,
    AudienceHolder,
    AudiencePolicy,
    CertifiedIdentity,
    InvalidServiceTokenError,
    NamespaceKind,
    ServiceTokenVerifierConfig,
    TokenBinding,
    VerificationFailureReason,
    audienceHolderOf,
    parseServicePrincipal,
)
from lumecode.iam.service_identity_tokens.caller_authenticator import (
    ServiceTokenAuthenticationError,
    ServiceTokenCallerAuthenticator,
)
from lumecode.iam.service_identity_tokens.delegation import (
    issueDelegationCertificate,
    loadDelegationCertificate,
    parseDelegationCertificate,
)
from lumecode.iam.service_identity_tokens.minter import mintServiceAccessToken
from lumecode.iam.service_identity_tokens.verifier import verifyServiceAccessToken
from lumecode.iam.common.testing.token_env_fixture import TEST_AUDIENCE, TEST_ISSUER

_ORGANIZATION_ID = uuid.UUID("8ac4df1e-6977-40b8-8ff0-cc9e8f413b53")
_OTHER_ORGANIZATION_ID = uuid.UUID("0b9c2f4e-1d3a-4e5b-8c7d-6f5e4d3c2b1a")
_IDENTITY_UUID = uuid.UUID("3f2a9c1e-5b7d-4e8f-9a0b-1c2d3e4f5a6b")
_GRANT_ID = uuid.UUID("c4d5e6f7-0819-4a2b-bc3d-4e5f60718293")
_PRINCIPAL = f"service:billing@{_ORGANIZATION_ID}-workloads.lumesof.dev"
_EMAIL = f"billing@{_ORGANIZATION_ID}-workloads.lumesof.dev"
_OTHER_EMAIL = f"payroll@{_ORGANIZATION_ID}-workloads.lumesof.dev"
_NOT_BEFORE = datetime(2026, 10, 21, 12, 0, 0, tzinfo=timezone.utc)
_NOW_UNIX = int(_NOT_BEFORE.timestamp())
_LIFETIME = timedelta(hours=6)
_OID = x509.ObjectIdentifier(CERTIFIED_IDENTITY_EXTENSION_OID)
_ACTOR = "gsa:lore-api@example-project.iam.gserviceaccount.com"
_OTHER_ACTOR = "gsa:cmgr-grpc@example-project.iam.gserviceaccount.com"
_CLUSTER_ID = uuid.UUID("5d1e7a3c-2b4f-4c6d-8e9f-0a1b2c3d4e5f")
_SECURITY_CONTROLLER = SECURITY_CONTROLLER_PRINCIPAL_TEMPLATE.format(cluster_id=_CLUSTER_ID)
_FLOW_SERVER = f"service:flow-server@{_CLUSTER_ID}-cluster.lumesof.dev"
_IMAGE_PULLER = f"service:image-puller@{_CLUSTER_ID}-cluster.lumesof.dev"
_IDENTITY_AUDIENCE = "identity.lumesof-staging.dev"
_SERVICES_AUDIENCE = "services.lumesof-staging.dev"
_POLICY = AudiencePolicy(
    ordinary=TEST_AUDIENCE,
    identity=_IDENTITY_AUDIENCE,
    services=_SERVICES_AUDIENCE,
)


def buildCsr(*, private_key: Ed25519PrivateKey, principal: str) -> bytes:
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


def _utf8(value: str) -> bytes:
    encoded = value.encode("utf-8")
    return bytes((0x0C, len(encoded))) + encoded


def _sequence(content: bytes) -> bytes:
    return bytes((0x30, len(content))) + content


_NULL = bytes((0x05, 0x00))


def _extensionValue(
    organization: str = str(_ORGANIZATION_ID),
    binding: str = "delegated",
    grant: bytes = _NULL,
    trailing: bytes = b"",
) -> bytes:
    """The certified-identity extension value, built independently of the library."""
    return _sequence(_utf8(organization) + _utf8(binding) + grant + trailing)


def _integer(content: bytes) -> bytes:
    return bytes((0x02, len(content))) + content


def _permitMembers(actor: str = _ACTOR, chain: bytes = b"\x02") -> bytes:
    """The two optional trailing members a PERMIT certificate carries."""
    return _utf8(actor) + _integer(chain)


class CertifiedClaimsTest(unittest.TestCase):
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
            csr_der=buildCsr(private_key=self._delegatedKey, principal=_PRINCIPAL),
            principal=_PRINCIPAL,
            issuer_private_key=self._issuerKey,
            issuer_common_name="test-service-identity-manager",
            not_before=_NOT_BEFORE,
            lifetime=_LIFETIME,
            serial_number=7,
            certified_identity=certifiedIdentity,
        )

    def _delegated(self) -> CertifiedIdentity:
        return CertifiedIdentity(
            identityUuid=_IDENTITY_UUID, organizationId=_ORGANIZATION_ID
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

    def _baseClaims(self) -> dict[str, object]:
        return {
            "iss": TEST_ISSUER,
            "aud": TEST_AUDIENCE,
            "sub": _PRINCIPAL,
            "iat": _NOW_UNIX,
            "exp": _NOW_UNIX + 3600,
            "jti": str(uuid.uuid4()),
            "scope": DEFAULT_SCOPE,
        }

    def _certifiedClaims(self) -> dict[str, object]:
        return {
            **self._baseClaims(),
            "sub": f"service:{_IDENTITY_UUID}",
            "email": _EMAIL,
            "organization_id": str(_ORGANIZATION_ID),
            "binding": "delegated",
            "grant_id": None,
        }

    def _handBuiltCertificate(
        self,
        *,
        sanEntries: list[x509.GeneralName],
        extension: tuple[bytes, bool] | None,
    ) -> bytes:
        """A certificate with the leaf profile and the given SAN and extension."""
        builder = (
            x509.CertificateBuilder()
            .subject_name(x509.Name([]))
            .issuer_name(
                x509.Name(
                    [x509.NameAttribute(NameOID.COMMON_NAME, "test-service-identity-manager")]
                )
            )
            .add_extension(x509.SubjectAlternativeName(sanEntries), critical=True)
            .add_extension(x509.BasicConstraints(ca=False, path_length=None), critical=True)
            .add_extension(
                x509.KeyUsage(
                    digital_signature=True,
                    content_commitment=False,
                    key_encipherment=False,
                    data_encipherment=False,
                    key_agreement=False,
                    key_cert_sign=False,
                    crl_sign=False,
                    encipher_only=False,
                    decipher_only=False,
                ),
                critical=True,
            )
        )
        if extension is not None:
            value, critical = extension
            builder = builder.add_extension(
                x509.UnrecognizedExtension(_OID, value), critical=critical
            )
        return (
            builder.public_key(self._delegatedKey.public_key())
            .serial_number(9)
            .not_valid_before(_NOT_BEFORE)
            .not_valid_after(_NOT_BEFORE + _LIFETIME)
            .sign(self._issuerKey, None)
            .public_bytes(Encoding.DER)
        )

    def _profileSan(self) -> list[x509.GeneralName]:
        return [
            x509.UniformResourceIdentifier(f"service:{_IDENTITY_UUID}"),
            x509.RFC822Name(_EMAIL),
        ]

    def _assertRefused(self, reason: VerificationFailureReason, call) -> None:
        with self.assertRaises(InvalidServiceTokenError) as errorContext:
            call()
        self.assertEqual(errorContext.exception.reason, reason)

    # ------------------------------------------------------ certificate profile

    def test_profiledCertificateCarriesExactlyTwoSanEntries(self) -> None:
        certificate = x509.load_der_x509_certificate(self._issue(self._delegated()))

        san = certificate.extensions.get_extension_for_class(x509.SubjectAlternativeName)
        self.assertTrue(san.critical)
        self.assertEqual(len(san.value), 2)
        self.assertEqual(
            san.value.get_values_for_type(x509.UniformResourceIdentifier),
            [f"service:{_IDENTITY_UUID}"],
        )
        self.assertEqual(san.value.get_values_for_type(x509.RFC822Name), [_EMAIL])

    def test_profiledCertificateCarriesTheCriticalIdentityExtension(self) -> None:
        certificate = x509.load_der_x509_certificate(self._issue(self._delegated()))

        extension = certificate.extensions.get_extension_for_oid(_OID)
        self.assertTrue(extension.critical)
        self.assertTrue(CERTIFIED_IDENTITY_EXTENSION_OID.startswith("2.25."))
        self.assertEqual(extension.value.value, _extensionValue())

    def test_federatedProfileCarriesTheGrant(self) -> None:
        identity = CertifiedIdentity(
            identityUuid=_IDENTITY_UUID,
            organizationId=_ORGANIZATION_ID,
            binding=TokenBinding.FEDERATED,
            grantId=_GRANT_ID,
        )
        der = self._issue(identity)

        extension = x509.load_der_x509_certificate(der).extensions.get_extension_for_oid(_OID)
        self.assertEqual(
            extension.value.value,
            _extensionValue(binding="federated", grant=_utf8(str(_GRANT_ID))),
        )
        self.assertEqual(parseDelegationCertificate(der).certifiedIdentity, identity)

    def test_parseReadsTheReadablePrincipalAndEveryCertifiedField(self) -> None:
        parsed = loadDelegationCertificate(
            self._issue(self._delegated()),
            trust_anchors=self._anchors,
            nowUnix=_NOW_UNIX,
        )

        self.assertEqual(str(parsed.principal), _PRINCIPAL)
        self.assertEqual(parsed.certifiedIdentity.identityUuid, _IDENTITY_UUID)
        self.assertEqual(parsed.certifiedIdentity.organizationId, _ORGANIZATION_ID)
        self.assertIs(parsed.certifiedIdentity.binding, TokenBinding.DELEGATED)
        self.assertIsNone(parsed.certifiedIdentity.grantId)

    def test_profileLessCertificateStillParses(self) -> None:
        parsed = parseDelegationCertificate(self._issue(None))

        self.assertEqual(str(parsed.principal), _PRINCIPAL)
        self.assertIsNone(parsed.certifiedIdentity)

    # ------------------------------------------------------------- minting

    def test_mintedTokenCarriesEachCertifiedClaim(self) -> None:
        claims = _payload(self._mint(self._issue(self._delegated())))

        self.assertEqual(set(claims), CERTIFIED_TOKEN_CLAIM_NAMES)
        self.assertEqual(claims["sub"], f"service:{_IDENTITY_UUID}")
        self.assertEqual(claims["email"], _EMAIL)
        self.assertEqual(claims["organization_id"], str(_ORGANIZATION_ID))
        self.assertEqual(claims["binding"], "delegated")
        self.assertIn("grant_id", claims)
        self.assertIsNone(claims["grant_id"])

    def test_mintedFederatedTokenCarriesTheGrant(self) -> None:
        der = self._issue(
            CertifiedIdentity(
                identityUuid=_IDENTITY_UUID,
                organizationId=_ORGANIZATION_ID,
                binding=TokenBinding.FEDERATED,
                grantId=_GRANT_ID,
            )
        )
        claims = _payload(self._mint(der))

        self.assertEqual(claims["binding"], "federated")
        self.assertEqual(claims["grant_id"], str(_GRANT_ID))
        self.assertIs(
            self._verify(self._mint(der)).certifiedIdentity.binding,
            TokenBinding.FEDERATED,
        )

    def test_profileLessMintKeepsTheBaseClaimSet(self) -> None:
        claims = _payload(self._mint(self._issue(None)))

        self.assertEqual(set(claims), REQUIRED_CLAIM_NAMES)

    # ------------------------------------------------------------ verification

    def test_verifierReturnsTheCertifiedIdentity(self) -> None:
        verified = self._verify(self._mint(self._issue(self._delegated())))

        self.assertEqual(str(verified.principal), _PRINCIPAL)
        self.assertEqual(verified.certifiedIdentity, self._delegated())

    def test_profileLessCertificateIsRefused(self) -> None:
        """Its token can only carry the readable subject, which no verifier
        accepts (SCP design §6.5 SIM-side gate S12)."""
        self._assertRefused(
            VerificationFailureReason.INVALID_CLAIMS,
            lambda: self._verify(self._mint(self._issue(None))),
        )

    def test_tokenWithoutTheClaimsOverAProfiledCertificateIsRefused(self) -> None:
        der = self._issue(self._delegated())

        self._assertRefused(
            VerificationFailureReason.INVALID_CLAIMS,
            lambda: self._verify(self._signedToken(der, self._baseClaims())),
        )

    def test_eachCertifiedClaimMustEqualTheCertificate(self) -> None:
        der = self._issue(self._delegated())
        # Sanity: the unaltered claims verify, so each refusal below is the
        # one altered claim and nothing else.
        self._verify(self._signedToken(der, self._certifiedClaims()))
        cases = {
            "email": _OTHER_EMAIL,
            "organization_id": str(_OTHER_ORGANIZATION_ID),
            "binding": "federated",
            "grant_id": str(_GRANT_ID),
        }
        for name, value in cases.items():
            with self.subTest(claim=name):
                claims = {**self._certifiedClaims(), name: value}
                self._assertRefused(
                    VerificationFailureReason.INVALID_CLAIMS,
                    lambda: self._verify(self._signedToken(der, claims)),
                )

    def test_federatedGrantIdMustEqualTheCertificate(self) -> None:
        der = self._issue(
            CertifiedIdentity(
                identityUuid=_IDENTITY_UUID,
                organizationId=_ORGANIZATION_ID,
                binding=TokenBinding.FEDERATED,
                grantId=_GRANT_ID,
            )
        )
        good = {
            **self._certifiedClaims(),
            "binding": "federated",
            "grant_id": str(_GRANT_ID),
        }
        self._verify(self._signedToken(der, good))
        for value in (None, str(uuid.uuid4()), str(_GRANT_ID).upper()):
            with self.subTest(grant_id=value):
                claims = {**good, "grant_id": value}
                self._assertRefused(
                    VerificationFailureReason.INVALID_CLAIMS,
                    lambda: self._verify(self._signedToken(der, claims)),
                )

    def test_certifiedClaimInAnotherSpellingOrJsonTypeIsRefused(self) -> None:
        """Equality alone decides these: every certified value is a str or None."""
        der = self._issue(self._delegated())
        for name, value in (
            ("grant_id", ""),
            ("email", None),
            ("organization_id", str(_ORGANIZATION_ID).upper()),
        ):
            with self.subTest(claim=name, value=value):
                claims = {**self._certifiedClaims(), name: value}
                self._assertRefused(
                    VerificationFailureReason.INVALID_CLAIMS,
                    lambda: self._verify(self._signedToken(der, claims)),
                )

    def test_certifiedClaimsOverAProfileLessCertificateAreRefused(self) -> None:
        der = self._issue(None)

        self._assertRefused(
            VerificationFailureReason.INVALID_CLAIMS,
            lambda: self._verify(self._signedToken(der, self._certifiedClaims())),
        )

    def test_aPartialCertifiedClaimSetIsRefused(self) -> None:
        der = self._issue(self._delegated())
        for missing in ("email", "organization_id", "binding", "grant_id"):
            with self.subTest(missing=missing):
                claims = self._certifiedClaims()
                del claims[missing]
                self._assertRefused(
                    VerificationFailureReason.INVALID_CLAIMS,
                    lambda: self._verify(self._signedToken(der, claims)),
                )

    # ------------------------------------------------------- profile refusals

    def test_aNonCriticalIdentityExtensionIsRefused(self) -> None:
        der = self._handBuiltCertificate(
            sanEntries=self._profileSan(), extension=(_extensionValue(), False)
        )

        self._assertRefused(
            VerificationFailureReason.INVALID_HEADER,
            lambda: parseDelegationCertificate(der),
        )

    def test_theHandBuiltProfileMatchesTheIssuedOne(self) -> None:
        """The refusal fixtures differ from a valid certificate only where named."""
        der = self._handBuiltCertificate(
            sanEntries=self._profileSan(), extension=(_extensionValue(), True)
        )

        self.assertEqual(parseDelegationCertificate(der).certifiedIdentity, self._delegated())

    def test_theProfileSanWithoutTheExtensionIsRefused(self) -> None:
        der = self._handBuiltCertificate(sanEntries=self._profileSan(), extension=None)

        self._assertRefused(
            VerificationFailureReason.INVALID_HEADER,
            lambda: parseDelegationCertificate(der),
        )

    def test_theExtensionBesideASingleUriSanIsRefused(self) -> None:
        der = self._handBuiltCertificate(
            sanEntries=[x509.UniformResourceIdentifier(_PRINCIPAL)],
            extension=(_extensionValue(), True),
        )

        self._assertRefused(
            VerificationFailureReason.INVALID_HEADER,
            lambda: parseDelegationCertificate(der),
        )

    def test_eachMalformedSanIsRefused(self) -> None:
        cases = {
            "uri is the readable principal": [
                x509.UniformResourceIdentifier(_PRINCIPAL),
                x509.RFC822Name(_EMAIL),
            ],
            "uri is not canonical": [
                x509.UniformResourceIdentifier(f"service:{str(_IDENTITY_UUID).upper()}"),
                x509.RFC822Name(_EMAIL),
            ],
            "uri lacks the service prefix": [
                x509.UniformResourceIdentifier(f"urn:uuid:{_IDENTITY_UUID}"),
                x509.RFC822Name(_EMAIL),
            ],
            "email is not a principal": [
                x509.UniformResourceIdentifier(f"service:{_IDENTITY_UUID}"),
                x509.RFC822Name("billing@example.com"),
            ],
            "two uris": [
                x509.UniformResourceIdentifier(f"service:{_IDENTITY_UUID}"),
                x509.UniformResourceIdentifier(f"service:{uuid.uuid4()}"),
            ],
            "a third entry": [
                *self._profileSan(),
                x509.RFC822Name(_OTHER_EMAIL),
            ],
            "email only": [x509.RFC822Name(_EMAIL)],
        }
        for label, sanEntries in cases.items():
            with self.subTest(case=label):
                der = self._handBuiltCertificate(
                    sanEntries=sanEntries, extension=(_extensionValue(), True)
                )
                self._assertRefused(
                    VerificationFailureReason.INVALID_HEADER,
                    lambda: parseDelegationCertificate(der),
                )

    def test_eachMalformedExtensionValueIsRefused(self) -> None:
        cases = {
            "unknown binding": _extensionValue(binding="bootstrap"),
            "federated without a grant": _extensionValue(binding="federated"),
            "delegated with a grant": _extensionValue(grant=_utf8(str(_GRANT_ID))),
            "organization not canonical": _extensionValue(
                organization=str(_ORGANIZATION_ID).upper()
            ),
            "grant not a uuid": _extensionValue(binding="federated", grant=_utf8("g-1")),
            "two members": _sequence(_utf8(str(_ORGANIZATION_ID)) + _utf8("delegated")),
            "four members": _sequence(
                _utf8(str(_ORGANIZATION_ID)) + _utf8("delegated") + _NULL + _NULL
            ),
            "trailing byte": _extensionValue() + b"\x00",
            "not a sequence": _utf8(str(_ORGANIZATION_ID)),
            "non-minimal length": bytes((0x30, 0x81, len(_extensionValue()) - 2))
            + _extensionValue()[2:],
            "truncated": _extensionValue()[:-3],
            "empty": b"",
        }
        for label, value in cases.items():
            with self.subTest(case=label):
                der = self._handBuiltCertificate(
                    sanEntries=self._profileSan(), extension=(value, True)
                )
                self._assertRefused(
                    VerificationFailureReason.INVALID_HEADER,
                    lambda: parseDelegationCertificate(der),
                )

    # ------------------------------------------------------------ issue side

    def test_certifiedIdentityRefusesAnInconsistentBinding(self) -> None:
        with self.assertRaises(ValueError):
            CertifiedIdentity(
                identityUuid=_IDENTITY_UUID,
                organizationId=_ORGANIZATION_ID,
                binding=TokenBinding.FEDERATED,
            )
        with self.assertRaises(ValueError):
            CertifiedIdentity(
                identityUuid=_IDENTITY_UUID,
                organizationId=_ORGANIZATION_ID,
                grantId=_GRANT_ID,
            )
        with self.assertRaises(ValueError):
            CertifiedIdentity(
                identityUuid=str(_IDENTITY_UUID),
                organizationId=_ORGANIZATION_ID,
            )

    def test_issueRefusesAnOrganizationOtherThanTheWorkloadNamespace(self) -> None:
        with self.assertRaises(ValueError):
            self._issue(
                CertifiedIdentity(
                    identityUuid=_IDENTITY_UUID,
                    organizationId=_OTHER_ORGANIZATION_ID,
                )
            )

    def test_issueRefusesACertifiedIdentityOfTheWrongType(self) -> None:
        with self.assertRaises(ValueError):
            self._issue({"identityUuid": _IDENTITY_UUID})

    # ------------------------------------------------- PERMIT and KEY bindings

    def _permit(self, actor: str = _ACTOR, chainLength: int = 2) -> CertifiedIdentity:
        return CertifiedIdentity(
            identityUuid=_IDENTITY_UUID,
            organizationId=_ORGANIZATION_ID,
            binding=TokenBinding.PERMIT,
            actor=actor,
            chainLength=chainLength,
        )

    def _permitClaims(self) -> dict[str, object]:
        return {
            **self._certifiedClaims(),
            "binding": "permit",
            "actor": _ACTOR,
            "chain_length": 2,
        }

    def test_permitAndKeyBindingsRoundTripIssueMintAndVerify(self) -> None:
        key = CertifiedIdentity(
            identityUuid=_IDENTITY_UUID,
            organizationId=_ORGANIZATION_ID,
            binding=TokenBinding.KEY,
        )
        for identity in (self._permit(), key):
            with self.subTest(binding=identity.binding):
                der = self._issue(identity)
                self.assertEqual(parseDelegationCertificate(der).certifiedIdentity, identity)
                token = self._mint(der)
                claims = _payload(token)
                verified = self._verify(token)

                self.assertEqual(claims["binding"], identity.binding.value)
                self.assertIs(verified.binding, identity.binding)
                self.assertIsNone(verified.grantId)
                self.assertEqual(verified.certifiedIdentity, identity)
                if identity.binding is TokenBinding.PERMIT:
                    self.assertEqual(
                        set(claims), CERTIFIED_TOKEN_CLAIM_NAMES | PERMIT_CLAIM_NAMES
                    )
                    self.assertEqual(claims["actor"], _ACTOR)
                    self.assertEqual(claims["chain_length"], 2)
                    self.assertEqual(verified.actor, _ACTOR)
                    self.assertEqual(verified.chainLength, 2)
                else:
                    self.assertEqual(set(claims), CERTIFIED_TOKEN_CLAIM_NAMES)
                    self.assertIsNone(verified.actor)
                    self.assertIsNone(verified.chainLength)

    def test_aPermitActorOfExactly320CharactersIsAccepted(self) -> None:
        actor = f"gsa:{'a' * (320 - len('@example.com'))}@example.com"

        self.assertEqual(self._permit(actor=actor).actor, actor)

    def test_aPermitCertificateCarriesTheTwoTrailingMembers(self) -> None:
        der = self._issue(self._permit())

        extension = x509.load_der_x509_certificate(der).extensions.get_extension_for_oid(_OID)
        self.assertEqual(
            extension.value.value,
            _extensionValue(binding="permit", trailing=_permitMembers()),
        )

    def test_aLargeChainLengthEncodesAsAMinimalPositiveInteger(self) -> None:
        der = self._issue(self._permit(chainLength=128))

        extension = x509.load_der_x509_certificate(der).extensions.get_extension_for_oid(_OID)
        self.assertEqual(
            extension.value.value,
            _extensionValue(binding="permit", trailing=_permitMembers(chain=b"\x00\x80")),
        )
        self.assertEqual(self._verify(self._mint(der)).chainLength, 128)

    def test_todaysThreeMemberEncodingStillParsesAndItsTokensVerify(self) -> None:
        """A certificate written before the permit members existed is unchanged."""
        der = self._handBuiltCertificate(
            sanEntries=self._profileSan(), extension=(_extensionValue(), True)
        )
        token = self._mint(der)

        self.assertEqual(set(_payload(token)), CERTIFIED_TOKEN_CLAIM_NAMES)
        verified = self._verify(token)
        self.assertIs(verified.binding, TokenBinding.DELEGATED)
        self.assertIsNone(verified.actor)
        self.assertIsNone(verified.chainLength)

    def test_aHandBuiltPermitCertificateVerifiesItsClaims(self) -> None:
        der = self._handBuiltCertificate(
            sanEntries=self._profileSan(),
            extension=(_extensionValue(binding="permit", trailing=_permitMembers()), True),
        )

        verified = self._verify(self._signedToken(der, self._permitClaims()))

        self.assertEqual(verified.actor, _ACTOR)
        self.assertEqual(verified.chainLength, 2)

    def test_aPermitTokenWhoseActorOrChainDiffersIsRefused(self) -> None:
        der = self._issue(self._permit())
        for name, value in (
            ("actor", _OTHER_ACTOR),
            ("actor", None),
            ("chain_length", 1),
            ("chain_length", True),
            ("chain_length", 2.0),
            ("chain_length", "2"),
        ):
            with self.subTest(claim=name, value=value):
                claims = {**self._permitClaims(), name: value}
                self._assertRefused(
                    VerificationFailureReason.INVALID_CLAIMS,
                    lambda: self._verify(self._signedToken(der, claims)),
                )

    def test_aPermitTokenMissingActorOrChainLengthIsRefused(self) -> None:
        der = self._issue(self._permit())
        self._verify(self._signedToken(der, self._permitClaims()))
        for missing in ("actor", "chain_length"):
            with self.subTest(missing=missing):
                claims = self._permitClaims()
                del claims[missing]
                self._assertRefused(
                    VerificationFailureReason.INVALID_CLAIMS,
                    lambda: self._verify(self._signedToken(der, claims)),
                )

    def test_aNonPermitTokenCarryingActorIsRefused(self) -> None:
        der = self._issue(self._delegated())
        for extra in (
            {"actor": _ACTOR, "chain_length": 2},
            {"actor": _ACTOR},
            {"chain_length": 1},
        ):
            with self.subTest(extra=extra):
                claims = {**self._certifiedClaims(), **extra}
                self._assertRefused(
                    VerificationFailureReason.INVALID_CLAIMS,
                    lambda: self._verify(self._signedToken(der, claims)),
                )

    def test_certifiedIdentityRequiresActorAndChainExactlyForPermit(self) -> None:
        cases = {
            "permit without actor": dict(binding=TokenBinding.PERMIT, chainLength=1),
            "permit without chain": dict(binding=TokenBinding.PERMIT, actor=_ACTOR),
            "permit with a bare email actor": dict(
                binding=TokenBinding.PERMIT, actor="lore@example.com", chainLength=1
            ),
            "permit with a zero chain": dict(
                binding=TokenBinding.PERMIT, actor=_ACTOR, chainLength=0
            ),
            "permit with a boolean chain": dict(
                binding=TokenBinding.PERMIT, actor=_ACTOR, chainLength=True
            ),
            "permit with an undotted actor domain": dict(
                binding=TokenBinding.PERMIT, actor="gsa:a@b", chainLength=1
            ),
            "permit with a 321-character actor email": dict(
                binding=TokenBinding.PERMIT,
                actor=f"gsa:{'a' * (321 - len('@example.com'))}@example.com",
                chainLength=1,
            ),
            "permit with a grant": dict(
                binding=TokenBinding.PERMIT,
                actor=_ACTOR,
                chainLength=1,
                grantId=_GRANT_ID,
            ),
            "key with a grant": dict(binding=TokenBinding.KEY, grantId=_GRANT_ID),
            "delegated with actor": dict(actor=_ACTOR, chainLength=1),
            "delegated with chain": dict(chainLength=1),
            "key with actor": dict(binding=TokenBinding.KEY, actor=_ACTOR),
            "federated with chain": dict(
                binding=TokenBinding.FEDERATED, grantId=_GRANT_ID, chainLength=1
            ),
        }
        for label, kwargs in cases.items():
            with self.subTest(case=label):
                with self.assertRaises(ValueError):
                    CertifiedIdentity(
                        identityUuid=_IDENTITY_UUID,
                        organizationId=_ORGANIZATION_ID,
                        **kwargs,
                    )

    def test_eachMalformedPermitExtensionIsRefused(self) -> None:
        cases = {
            "permit without its members": _extensionValue(binding="permit"),
            "delegated with permit members": _extensionValue(trailing=_permitMembers()),
            "key with permit members": _extensionValue(
                binding="key", trailing=_permitMembers()
            ),
            "permit with actor only": _extensionValue(
                binding="permit", trailing=_utf8(_ACTOR)
            ),
            "chain not an integer": _extensionValue(
                binding="permit", trailing=_utf8(_ACTOR) + _utf8("2")
            ),
            "actor not a string": _extensionValue(
                binding="permit", trailing=_integer(b"\x02") + _integer(b"\x02")
            ),
            "non-minimal chain": _extensionValue(
                binding="permit", trailing=_permitMembers(chain=b"\x00\x02")
            ),
            "negative chain": _extensionValue(
                binding="permit", trailing=_permitMembers(chain=b"\xff")
            ),
            "zero chain": _extensionValue(
                binding="permit", trailing=_permitMembers(chain=b"\x00")
            ),
            "empty chain": _extensionValue(
                binding="permit", trailing=_utf8(_ACTOR) + bytes((0x02, 0x00))
            ),
            "actor not gsa": _extensionValue(
                binding="permit", trailing=_permitMembers(actor="user:someone@example.com")
            ),
            "six members": _extensionValue(
                binding="permit", trailing=_permitMembers() + _NULL
            ),
        }
        for label, value in cases.items():
            with self.subTest(case=label):
                der = self._handBuiltCertificate(
                    sanEntries=self._profileSan(), extension=(value, True)
                )
                self._assertRefused(
                    VerificationFailureReason.INVALID_HEADER,
                    lambda: parseDelegationCertificate(der),
                )


class AudienceTableTest(unittest.TestCase):
    """Unified design §4.4 (D14), through issue, mint and verify.

    Every token is minted by `mintServiceAccessToken` under a certificate
    `issueDelegationCertificate` signed, and verified by the real verifier: the
    only variable is the principal and the audience it carries.
    """

    @classmethod
    def setUpClass(cls) -> None:
        logging.basicConfig(level=logging.INFO)

    def setUp(self) -> None:
        self._issuerKey = Ed25519PrivateKey.generate()
        self._anchors = (self._issuerKey.public_key(),)

    def _mintAs(self, principal: str, audience: str) -> str:
        delegatedKey = Ed25519PrivateKey.generate()
        parsed = parseServicePrincipal(principal)
        der = issueDelegationCertificate(
            csr_der=buildCsr(private_key=delegatedKey, principal=principal),
            principal=principal,
            issuer_private_key=self._issuerKey,
            issuer_common_name="test-service-identity-manager",
            not_before=_NOT_BEFORE,
            lifetime=_LIFETIME,
            serial_number=11,
            certified_identity=CertifiedIdentity(
                identityUuid=uuid.uuid4(),
                organizationId=(
                    parsed.namespaceId
                    if parsed.namespaceKind is NamespaceKind.WORKLOAD
                    else _ORGANIZATION_ID
                ),
            ),
        )
        return mintServiceAccessToken(
            private_key=delegatedKey,
            certificate_der=der,
            subject=principal,
            audience=audience,
            now_unix=_NOW_UNIX,
            issuer=TEST_ISSUER,
        )

    def _verify(self, token: str, audience: str):
        return verifyServiceAccessToken(
            token,
            trust_anchors=self._anchors,
            nowUnix=_NOW_UNIX,
            config=ServiceTokenVerifierConfig(
                audience=audience,
                audience_policy=_POLICY,
                issuer=TEST_ISSUER,
            ),
        )

    def _assertRefused(self, token: str, audience: str) -> None:
        with self.assertRaises(InvalidServiceTokenError) as refused:
            self._verify(token, audience)
        self.assertIs(refused.exception.reason, VerificationFailureReason.INVALID_CLAIMS)

    def test_holdersAreDerivedFromTheVerifiedPrincipal(self) -> None:
        for principal, holder in (
            (_PRINCIPAL, AudienceHolder.WORKLOAD),
            (_SECURITY_CONTROLLER, AudienceHolder.SECURITY_CONTROLLER),
            (_FLOW_SERVER, AudienceHolder.OTHER_CLUSTER),
            (_IMAGE_PULLER, AudienceHolder.OTHER_CLUSTER),
            (
                f"service:security-controller@{_ORGANIZATION_ID}-workloads.lumesof.dev",
                AudienceHolder.WORKLOAD,
            ),
        ):
            with self.subTest(principal=principal):
                self.assertIs(audienceHolderOf(parseServicePrincipal(principal)), holder)

    def test_aWorkloadTokenCarryingServicesIsRefused(self) -> None:
        self._assertRefused(self._mintAs(_PRINCIPAL, _SERVICES_AUDIENCE), _SERVICES_AUDIENCE)

    def test_aWorkloadNamedSecurityControllerCarryingServicesIsRefused(self) -> None:
        """`services` names the Security Controller principal, not a name."""
        principal = f"service:security-controller@{_ORGANIZATION_ID}-workloads.lumesof.dev"
        self._assertRefused(self._mintAs(principal, _SERVICES_AUDIENCE), _SERVICES_AUDIENCE)

    def test_flowServerAndImagePullerTokensCarryingServicesAreRefused(self) -> None:
        for principal in (_FLOW_SERVER, _IMAGE_PULLER):
            with self.subTest(principal=principal):
                self._assertRefused(
                    self._mintAs(principal, _SERVICES_AUDIENCE), _SERVICES_AUDIENCE
                )

    def test_aSecurityControllerTokenCarryingServicesVerifies(self) -> None:
        verified = self._verify(
            self._mintAs(_SECURITY_CONTROLLER, _SERVICES_AUDIENCE), _SERVICES_AUDIENCE
        )

        self.assertEqual(str(verified.principal), _SECURITY_CONTROLLER)
        self.assertEqual(verified.audience, frozenset({_SERVICES_AUDIENCE}))

    def test_identityTokensVerifyForAWorkloadOnly(self) -> None:
        """The identity audience is for federation only (unified design §4.4,
        D13): a WORKLOAD may hold it; no CLUSTER principal may, the Security
        Controller included."""
        verified = self._verify(
            self._mintAs(_PRINCIPAL, _IDENTITY_AUDIENCE), _IDENTITY_AUDIENCE
        )
        self.assertEqual(str(verified.principal), _PRINCIPAL)
        for principal in (_SECURITY_CONTROLLER, _FLOW_SERVER, _IMAGE_PULLER):
            with self.subTest(principal=principal):
                self._assertRefused(
                    self._mintAs(principal, _IDENTITY_AUDIENCE), _IDENTITY_AUDIENCE
                )

    def test_ordinaryTokensOfEveryKindVerify(self) -> None:
        for principal in (_PRINCIPAL, _SECURITY_CONTROLLER, _FLOW_SERVER, _IMAGE_PULLER):
            with self.subTest(principal=principal):
                verified = self._verify(
                    self._mintAs(principal, TEST_AUDIENCE), TEST_AUDIENCE
                )
                self.assertEqual(str(verified.principal), principal)

    def test_theCallerAuthenticatorEnforcesTheTable(self) -> None:
        authenticator = ServiceTokenCallerAuthenticator(
            anchors_source=lambda: self._anchors,
            clock=lambda: _NOW_UNIX,
            config=ServiceTokenVerifierConfig(
                audience=_SERVICES_AUDIENCE, audience_policy=_POLICY,
                issuer=TEST_ISSUER,
            ),
            certificate_validity=None,
        )
        workload = self._mintAs(_PRINCIPAL, _SERVICES_AUDIENCE)
        securityController = self._mintAs(_SECURITY_CONTROLLER, _SERVICES_AUDIENCE)

        with self.assertRaises(ServiceTokenAuthenticationError) as refused:
            authenticator.authenticate(workload)
        self.assertIs(refused.exception.reason, VerificationFailureReason.INVALID_CLAIMS)
        self.assertEqual(
            str(authenticator.authenticate(securityController).principal),
            _SECURITY_CONTROLLER,
        )

    def test_aConfigForAnAudienceThePolicyDoesNotNameIsRefused(self) -> None:
        for audience, policy in (
            (_IDENTITY_AUDIENCE, AudiencePolicy(ordinary=TEST_AUDIENCE)),
            (_SERVICES_AUDIENCE, AudiencePolicy(
                ordinary=TEST_AUDIENCE,
                identity=_IDENTITY_AUDIENCE,
            )),
            ("lumesof-staging.dev", _POLICY),
        ):
            with self.subTest(audience=audience):
                with self.assertRaisesRegex(ValueError, "not named by the audience policy"):
                    ServiceTokenVerifierConfig(
                        audience=audience,
                        audience_policy=policy,
                        issuer=TEST_ISSUER,
                    )


def _payload(token: str) -> dict[str, object]:
    segment = token.split(".")[1]
    return json.loads(base64.urlsafe_b64decode(segment + "=" * (-len(segment) % 4)))


def _canonicalJson(value: dict[str, object]) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":")).encode("utf-8")


if __name__ == "__main__":
    unittest.main()
