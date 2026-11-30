"""The identity design §6.2 sequence, tested where it lives (tokens design §6).

Everything is real: the root key, the ephemeral key the sequence generates,
the certificate it issues, and the verifier that checks the token. Nothing here
is a stand-in for the library under test.
"""

from __future__ import annotations

import base64
import dataclasses
from datetime import datetime, timedelta, timezone
import json
import logging
import unittest
import uuid

from cryptography import x509
from cryptography.hazmat.primitives.asymmetric.ed25519 import (
    Ed25519PrivateKey,
    Ed25519PublicKey,
)

from lumecode.iam.service_identity_tokens.bootstrap import (
    BOOTSTRAP_TOKEN_LIFETIME,
    SelfIssuedServiceAccessToken,
    mintBootstrapSecurityControllerToken,
    mintSelfIssuedServiceAccessToken,
    securityControllerPrincipal,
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
    loadDelegationCertificate,
)
from lumecode.iam.service_identity_tokens.verifier import verifyServiceAccessToken
from lumecode.iam.common.testing.token_env_fixture import TEST_AUDIENCE, TEST_ISSUER

_CLUSTER_ID = uuid.UUID("0d1f9a1c-3a24-4f4c-9a1b-5c7a2b4d6e8f")
_WORKLOAD_PRINCIPAL = (
    f"service:pipeline@{uuid.UUID('7b0c1d2e-3f40-4a5b-8c6d-7e8f9a0b1c2d')}"
    f"-workloads.lumesof.dev"
)
_CONNECTION_PRINCIPAL = (
    f"service:impersonator@{uuid.UUID('1a2b3c4d-5e6f-4a7b-8c9d-0e1f2a3b4c5d')}"
    f"-connection.lumesof.dev"
)
_ISSUER_COMMON_NAME = "test-identity-authority"
# The identity profile the root holder certifies (OIDC design §16.4): the only
# token form a verifier accepts. The workload's organization is its namespace.
_ORGANIZATION_ID = uuid.UUID("7b0c1d2e-3f40-4a5b-8c6d-7e8f9a0b1c2d")
_WORKLOAD_IDENTITY = CertifiedIdentity(
    identityUuid=uuid.UUID("5e1d2c3b-4a59-4687-9a1b-2c3d4e5f6a7b"),
    organizationId=_ORGANIZATION_ID,
)
_SECURITY_CONTROLLER_IDENTITY = CertifiedIdentity(
    identityUuid=uuid.UUID("9c8b7a69-5847-4362-8150-4f3e2d1c0b0a"),
    organizationId=_ORGANIZATION_ID,
)
# The identity audience a workload's token may carry (unified design §4.4).
# Not `TEST_AUDIENCE`, so a helper that dropped `audience` would show here.
_IDENTITY_AUDIENCE = "identity.test.lumesof.dev"
_IDENTITY_CONFIG = ServiceTokenVerifierConfig(
    audience=_IDENTITY_AUDIENCE,
    audience_policy=AudiencePolicy(ordinary=TEST_AUDIENCE, identity=_IDENTITY_AUDIENCE),
    issuer=TEST_ISSUER,
)
# The services audience SIM's cluster routes verify, and so the bootstrap
# token's (tokens design §4, §6; unified design §4.4).
_SERVICES_AUDIENCE = "services.test.lumesof.dev"
_SERVICES_CONFIG = ServiceTokenVerifierConfig(
    audience=_SERVICES_AUDIENCE,
    audience_policy=AudiencePolicy(ordinary=TEST_AUDIENCE, services=_SERVICES_AUDIENCE),
    issuer=TEST_ISSUER,
)
_NOW = datetime(2026, 10, 5, 12, 0, 0, tzinfo=timezone.utc)
_NOW_UNIX = int(_NOW.timestamp())


def _readX5c(token: str) -> bytes:
    headerSegment = token.split(".")[0]
    padded = headerSegment + "=" * (-len(headerSegment) % 4)
    header = json.loads(base64.urlsafe_b64decode(padded))
    (entry,) = header["x5c"]
    return base64.b64decode(entry)


class MintSelfIssuedServiceAccessTokenTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        logging.basicConfig(level=logging.INFO)

    def setUp(self) -> None:
        self._rootKey = Ed25519PrivateKey.generate()

    def _mint(self, **overrides) -> SelfIssuedServiceAccessToken:
        arguments = dict(
            root_key=self._rootKey,
            principal=_WORKLOAD_PRINCIPAL,
            issuer_common_name=_ISSUER_COMMON_NAME,
            issuer=TEST_ISSUER,
            audience=_IDENTITY_AUDIENCE,
            scopes=(DEFAULT_SCOPE,),
            lifetime=timedelta(hours=1),
            now=_NOW,
            serial_number=0x1234_5678_9ABC_DEF0_0FED_CBA9_8765_4321,
            certified_identity=_WORKLOAD_IDENTITY,
        )
        arguments.update(overrides)
        return mintSelfIssuedServiceAccessToken(**arguments)

    def test_theIssuerHasNoDefault(self) -> None:
        # Unified design §4.5: the issuer is configured, never defaulted.
        arguments = dict(
            root_key=self._rootKey,
            principal=_WORKLOAD_PRINCIPAL,
            issuer_common_name=_ISSUER_COMMON_NAME,
            audience=_IDENTITY_AUDIENCE,
            scopes=(DEFAULT_SCOPE,),
            lifetime=timedelta(hours=1),
        )
        with self.assertRaises(TypeError):
            mintSelfIssuedServiceAccessToken(**arguments)

    def test_theTokenVerifiesAgainstTheRootAndNothingElse(self) -> None:
        minted = self._mint()

        verified = verifyServiceAccessToken(
            minted.token,
            trust_anchors=[self._rootKey.public_key()],
            nowUnix=_NOW_UNIX + 60,
            config=_IDENTITY_CONFIG,
        )
        self.assertEqual(str(verified.principal), _WORKLOAD_PRINCIPAL)
        self.assertEqual(verified.scopes, frozenset({DEFAULT_SCOPE}))

        with self.assertRaises(InvalidServiceTokenError) as refused:
            verifyServiceAccessToken(
                minted.token,
                trust_anchors=[Ed25519PrivateKey.generate().public_key()],
                nowUnix=_NOW_UNIX + 60,
                config=_IDENTITY_CONFIG,
            )
        self.assertIs(refused.exception.reason, VerificationFailureReason.UNKNOWN_KEY)

    def test_theReturnedCertificateIsTheOneTheTokenCarries(self) -> None:
        minted = self._mint()

        self.assertEqual(minted.certificate_der, _readX5c(minted.token))
        certificate = loadDelegationCertificate(
            minted.certificate_der,
            trust_anchors=[self._rootKey.public_key()],
            nowUnix=_NOW_UNIX,
        )
        self.assertEqual(str(certificate.principal), _WORKLOAD_PRINCIPAL)
        issuer = x509.load_der_x509_certificate(minted.certificate_der).issuer
        self.assertEqual(issuer.rfc4514_string(), f"CN={_ISSUER_COMMON_NAME}")

    def test_theSerialNumberRoundTrips(self) -> None:
        serial = (1 << 127) | 0xBEEF
        minted = self._mint(serial_number=serial)

        self.assertEqual(minted.serial_number, serial)
        self.assertEqual(
            x509.load_der_x509_certificate(minted.certificate_der).serial_number,
            serial,
        )
        verified = verifyServiceAccessToken(
            minted.token,
            trust_anchors=[self._rootKey.public_key()],
            nowUnix=_NOW_UNIX,
            config=_IDENTITY_CONFIG,
        )
        self.assertEqual(verified.certificateSerial, serial)

    def test_aDefaultSerialIsPositiveAndReported(self) -> None:
        minted = self._mint(serial_number=None)

        self.assertGreater(minted.serial_number, 0)
        self.assertEqual(
            x509.load_der_x509_certificate(minted.certificate_der).serial_number,
            minted.serial_number,
        )

    def test_theExpiryIsTheTokensAndTheCertificatesOwn(self) -> None:
        minted = self._mint(lifetime=timedelta(minutes=20))

        verified = verifyServiceAccessToken(
            minted.token,
            trust_anchors=[self._rootKey.public_key()],
            nowUnix=_NOW_UNIX,
            config=_IDENTITY_CONFIG,
        )
        self.assertEqual(minted.expires_at_unix, _NOW_UNIX + 20 * 60)
        self.assertEqual(verified.expiresAtUnix, minted.expires_at_unix)
        self.assertEqual(verified.certificateExpiresAtUnix, minted.expires_at_unix)

    def test_thePrivateHalfIsNotInTheResult(self) -> None:
        minted = self._mint()

        self.assertEqual(
            {field.name for field in dataclasses.fields(minted)},
            {"token", "certificate_der", "serial_number", "expires_at_unix"},
        )
        for field in dataclasses.fields(minted):
            self.assertNotIsInstance(getattr(minted, field.name), Ed25519PrivateKey)
        self.assertNotIn("PRIVATE KEY", minted.token)
        # The certified key is a fresh one, not the root: the root never signs a
        # token, and the key that did is gone.
        certifiedKey = x509.load_der_x509_certificate(
            minted.certificate_der
        ).public_key()
        self.assertIsInstance(certifiedKey, Ed25519PublicKey)
        self.assertNotEqual(
            certifiedKey.public_bytes_raw(),
            self._rootKey.public_key().public_bytes_raw(),
        )
        with self.assertRaises(dataclasses.FrozenInstanceError):
            minted.token = "replaced"  # type: ignore[misc]

    def test_eachCallCertifiesADifferentEphemeralKey(self) -> None:
        first = self._mint(serial_number=1)
        second = self._mint(serial_number=2)

        self.assertNotEqual(
            x509.load_der_x509_certificate(first.certificate_der)
            .public_key()
            .public_bytes_raw(),
            x509.load_der_x509_certificate(second.certificate_der)
            .public_key()
            .public_bytes_raw(),
        )

    def test_theTokenCarriesTheAudienceItWasMintedFor(self) -> None:
        """`aud` is the caller's, and only a verifier configured for it accepts.

        Both directions, so a helper that ignored `audience` and wrote either
        audience unconditionally fails one of them.
        """
        for audience, otherAudience in (
            (_IDENTITY_AUDIENCE, TEST_AUDIENCE),
            (TEST_AUDIENCE, _IDENTITY_AUDIENCE),
        ):
            with self.subTest(audience=audience):
                minted = self._mint(audience=audience)

                verified = verifyServiceAccessToken(
                    minted.token,
                    trust_anchors=[self._rootKey.public_key()],
                    nowUnix=_NOW_UNIX,
                    config=ServiceTokenVerifierConfig(
                        audience=audience,
                        audience_policy=(
                            AudiencePolicy(ordinary=TEST_AUDIENCE)
                            if audience == TEST_AUDIENCE
                            else AudiencePolicy(ordinary=TEST_AUDIENCE, identity=audience)
                        ),
                        issuer=TEST_ISSUER,
                    ),
                )
                self.assertEqual(verified.audience, frozenset({audience}))
                with self.assertRaises(InvalidServiceTokenError) as refused:
                    verifyServiceAccessToken(
                        minted.token,
                        trust_anchors=[self._rootKey.public_key()],
                        nowUnix=_NOW_UNIX,
                        config=ServiceTokenVerifierConfig(
                            audience=otherAudience,
                            audience_policy=(
                                AudiencePolicy(ordinary=TEST_AUDIENCE)
                                if otherAudience == TEST_AUDIENCE
                                else AudiencePolicy(
                                    ordinary=TEST_AUDIENCE,
                                    identity=otherAudience,
                                )
                            ),
                            issuer=TEST_ISSUER,
                        ),
                    )
                self.assertIs(
                    refused.exception.reason, VerificationFailureReason.INVALID_CLAIMS
                )

    def test_aConnectionPrincipalIsRefusedByTheIssuerInside(self) -> None:
        with self.assertRaisesRegex(ValueError, "CONNECTION"):
            self._mint(principal=_CONNECTION_PRINCIPAL)


class MintBootstrapSecurityControllerTokenTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        logging.basicConfig(level=logging.INFO)

    def setUp(self) -> None:
        self._rootKey = Ed25519PrivateKey.generate()

    def test_theBootstrapTokenCarriesTheBootstrapScopeForTwoHours(self) -> None:
        token = mintBootstrapSecurityControllerToken(
            root_key=self._rootKey,
            cluster_id=_CLUSTER_ID,
            issuer_common_name=_ISSUER_COMMON_NAME,
            certified_identity=_SECURITY_CONTROLLER_IDENTITY,
            audience=_SERVICES_AUDIENCE,
            now=_NOW,
            serial_number=77,
            issuer=TEST_ISSUER,
        )

        self.assertIsInstance(token, str)
        verified = verifyServiceAccessToken(
            token,
            trust_anchors=[self._rootKey.public_key()],
            nowUnix=_NOW_UNIX,
            config=_SERVICES_CONFIG,
        )
        self.assertEqual(
            str(verified.principal), securityControllerPrincipal(_CLUSTER_ID)
        )
        self.assertEqual(verified.scopes, frozenset({BOOTSTRAP_SCOPE}))
        self.assertEqual(
            verified.expiresAtUnix - verified.issuedAtUnix,
            BOOTSTRAP_TOKEN_MAX_LIFETIME_SECONDS,
        )
        self.assertEqual(BOOTSTRAP_TOKEN_LIFETIME, timedelta(hours=2))
        self.assertEqual(verified.certificateSerial, 77)

    def test_aBootstrapTokenLongerThanTheCapIsRefused(self) -> None:
        with self.assertRaisesRegex(ValueError, "lifetime"):
            mintBootstrapSecurityControllerToken(
                root_key=self._rootKey,
                cluster_id=_CLUSTER_ID,
                issuer_common_name=_ISSUER_COMMON_NAME,
                certified_identity=_SECURITY_CONTROLLER_IDENTITY,
                audience=_SERVICES_AUDIENCE,
                lifetime=BOOTSTRAP_TOKEN_LIFETIME + timedelta(seconds=1),
                now=_NOW,
                issuer=TEST_ISSUER,
            )

    def test_anOperationalTokenLongerThanAnHourIsRefused(self) -> None:
        with self.assertRaisesRegex(ValueError, "lifetime"):
            mintSelfIssuedServiceAccessToken(
                root_key=self._rootKey,
                principal=securityControllerPrincipal(_CLUSTER_ID),
                issuer_common_name=_ISSUER_COMMON_NAME,
                audience=_SERVICES_AUDIENCE,
                scopes=(DEFAULT_SCOPE,),
                lifetime=timedelta(hours=2),
                now=_NOW,
                issuer=TEST_ISSUER,
            )

    def test_theBootstrapTokenCarriesTheAudienceItWasMintedFor(self) -> None:
        """SIM design §8: the bootstrap token is minted for the enroll route's
        audience, and a verifier configured for any other refuses it."""
        for audience, otherAudience in (
            (_SERVICES_AUDIENCE, TEST_AUDIENCE),
            (TEST_AUDIENCE, _SERVICES_AUDIENCE),
        ):
            with self.subTest(audience=audience):
                token = mintBootstrapSecurityControllerToken(
                    root_key=self._rootKey,
                    cluster_id=_CLUSTER_ID,
                    issuer_common_name=_ISSUER_COMMON_NAME,
                    certified_identity=_SECURITY_CONTROLLER_IDENTITY,
                    audience=audience,
                    now=_NOW,
                    issuer=TEST_ISSUER,
                )

                verified = verifyServiceAccessToken(
                    token,
                    trust_anchors=[self._rootKey.public_key()],
                    nowUnix=_NOW_UNIX,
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
                self.assertEqual(verified.audience, frozenset({audience}))
                self.assertEqual(verified.scopes, frozenset({BOOTSTRAP_SCOPE}))
                with self.assertRaises(InvalidServiceTokenError) as refused:
                    verifyServiceAccessToken(
                        token,
                        trust_anchors=[self._rootKey.public_key()],
                        nowUnix=_NOW_UNIX,
                        config=ServiceTokenVerifierConfig(
                            audience=otherAudience,
                            audience_policy=(
                                AudiencePolicy(ordinary=TEST_AUDIENCE)
                                if otherAudience == TEST_AUDIENCE
                                else AudiencePolicy(
                                    ordinary=TEST_AUDIENCE,
                                    services=otherAudience,
                                )
                            ),
                            issuer=TEST_ISSUER,
                        ),
                    )
                self.assertIs(
                    refused.exception.reason, VerificationFailureReason.INVALID_CLAIMS
                )

    def test_theClusterIdMayBeText(self) -> None:
        token = mintBootstrapSecurityControllerToken(
            root_key=self._rootKey,
            cluster_id=str(_CLUSTER_ID),
            issuer_common_name=_ISSUER_COMMON_NAME,
            certified_identity=_SECURITY_CONTROLLER_IDENTITY,
            audience=_SERVICES_AUDIENCE,
            now=_NOW,
            issuer=TEST_ISSUER,
        )
        verified = verifyServiceAccessToken(
            token,
            trust_anchors=[self._rootKey.public_key()],
            nowUnix=_NOW_UNIX,
            config=_SERVICES_CONFIG,
        )
        self.assertEqual(verified.principal.namespaceId, _CLUSTER_ID)



class BootstrapNoDefaultTest(unittest.TestCase):
    """Unified design §4.5: the bootstrap token's issuer is SIM's, configured."""

    def _assertRequires(self, call, name: str) -> None:
        # The call binds every other argument, so the only TypeError possible
        # is the missing one: a default would let it run on.
        with self.assertRaises(TypeError) as caught:
            call()
        self.assertIn(f"'{name}'", str(caught.exception))

    def test_mintBootstrapSecurityControllerTokenHasNoDefaultIssuer(self) -> None:
        from lumecode.iam.service_identity_tokens.bootstrap import mintBootstrapSecurityControllerToken

        self._assertRequires(
            lambda: mintBootstrapSecurityControllerToken(
                root_key=None,
                cluster_id="00000000-0000-0000-0000-000000000001",
                issuer_common_name="service-identity-manager",
                audience="services.lumesof-staging.dev",
            ),
            "issuer",
        )


if __name__ == "__main__":
    unittest.main()
