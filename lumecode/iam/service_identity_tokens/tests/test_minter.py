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

from lumecode.iam.service_identity_tokens.contract import (
    BOOTSTRAP_SCOPE,
    BOOTSTRAP_TOKEN_MAX_LIFETIME_SECONDS,
    DEFAULT_SCOPE,
    SCOPE_PREFIX,
    SERVICE_ACCESS_TOKEN_TYPE,
)
from lumecode.iam.service_identity_tokens.delegation import issueDelegationCertificate
from lumecode.iam.service_identity_tokens.minter import mintServiceAccessToken
from lumecode.iam.common.testing.token_env_fixture import TEST_AUDIENCE, TEST_ISSUER

_CLUSTER_ID = "0d1f9a1c-3a24-4f4c-9a1b-5c7a2b4d6e8f"
_PRINCIPAL = f"service:security-controller@{_CLUSTER_ID}-cluster.lumesof.dev"
_OTHER_PRINCIPAL = f"service:flow-server@{_CLUSTER_ID}-cluster.lumesof.dev"
_CONNECTION_ID = "5b0c7e4a-2f61-4d8e-9a3c-1e2f3a4b5c6d"
_CONNECTION_PRINCIPAL = (
    f"service:impersonator@{_CONNECTION_ID}-connection.lumesof.dev"
)
_NOT_BEFORE = datetime(2026, 9, 6, 12, 0, 0, tzinfo=timezone.utc)
_NOW_UNIX = int(_NOT_BEFORE.timestamp())
_CERTIFICATE_LIFETIME = timedelta(hours=72)
_TOKEN_ID = uuid.UUID("374de926-cb35-4ba1-94db-ec50f1be7c7d")


def buildCsr(*, private_key: Ed25519PrivateKey, subject_principal: str) -> bytes:
    return (
        x509.CertificateSigningRequestBuilder()
        .subject_name(x509.Name([]))
        .add_extension(
            x509.SubjectAlternativeName(
                [x509.UniformResourceIdentifier(subject_principal)]
            ),
            critical=True,
        )
        .sign(private_key, None)
        .public_bytes(Encoding.DER)
    )


class ServiceAccessTokenMinterTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        logging.basicConfig(level=logging.INFO)

    def setUp(self) -> None:
        self._issuerKey = Ed25519PrivateKey.generate()
        self._privateKey = Ed25519PrivateKey.generate()
        self._certificateDer = self._issue(principal=_PRINCIPAL, key=self._privateKey)

    def test_mintedTokenCarriesTheExactHeaderAndClaims(self) -> None:
        token = self._mint()

        headerSegment, payloadSegment, signatureSegment = token.split(".")
        header = _decodeSegment(headerSegment)
        claims = _decodeSegment(payloadSegment)

        self.assertEqual(
            set(header),
            {"alg", "typ", "kid", "x5c"},
        )
        self.assertEqual(header["alg"], "EdDSA")
        self.assertEqual(header["typ"], SERVICE_ACCESS_TOKEN_TYPE)
        self.assertEqual(len(header["kid"]), 43)
        self.assertEqual(
            base64.b64decode(header["x5c"][0], validate=True),
            self._certificateDer,
        )
        self.assertEqual(
            claims,
            {
                "iss": TEST_ISSUER,
                "aud": TEST_AUDIENCE,
                "sub": _PRINCIPAL,
                "iat": _NOW_UNIX,
                "exp": _NOW_UNIX + 3600,
                "jti": str(_TOKEN_ID),
                "scope": DEFAULT_SCOPE,
            },
        )
        self._privateKey.public_key().verify(
            _decodeRaw(signatureSegment),
            f"{headerSegment}.{payloadSegment}".encode("ascii"),
        )

    def test_issuerAndAudienceHaveNoDefault(self) -> None:
        # Unified design §4.5: the issuer and audience are configured, never
        # defaulted, so leaving either out does not mint.
        for missing in ("issuer", "audience"):
            with self.subTest(missing=missing):
                arguments = {
                    "private_key": self._privateKey,
                    "certificate_der": self._certificateDer,
                    "subject": _PRINCIPAL,
                    "now_unix": _NOW_UNIX,
                    "issuer": TEST_ISSUER,
                    "audience": TEST_AUDIENCE,
                }
                del arguments[missing]
                with self.assertRaises(TypeError):
                    mintServiceAccessToken(**arguments)

    def test_theTokenCarriesTheIssuerAndAudienceItIsGiven(self) -> None:
        claims = _decodeSegment(
            self._mint(
                issuer="https://sim.api.lumesof-staging.dev",
                audience="lumesof-staging.dev",
            ).split(".")[1]
        )

        self.assertEqual(claims["iss"], "https://sim.api.lumesof-staging.dev")
        self.assertEqual(claims["aud"], "lumesof-staging.dev")

    def test_serialisationIsCanonicalAndDeterministic(self) -> None:
        first = self._mint()
        second = self._mint()

        self.assertEqual(first, second)
        headerSegment, payloadSegment, _ = first.split(".")
        for segment in (headerSegment, payloadSegment):
            raw = _decodeRaw(segment).decode("utf-8")
            self.assertEqual(
                raw,
                json.dumps(
                    json.loads(raw), sort_keys=True, separators=(",", ":")
                ),
            )
            self.assertNotIn("=", segment)

    def test_bootstrapScopeMixedWithAnotherScopeIsRejected(self) -> None:
        """Identity design §4: the two scopes never combine.

        The vocabulary has exactly two values and a bootstrap token carries
        `BOOTSTRAP_SCOPE` alone, so the only multi-scope request the
        library can be handed is the illegal one -- and it is refused whatever
        the lifetime, so the mixture can never buy the bootstrap class's extra
        hour for an operational token.
        """
        for lifetime in (
            timedelta(hours=1),
            timedelta(seconds=BOOTSTRAP_TOKEN_MAX_LIFETIME_SECONDS),
        ):
            with self.subTest(lifetime=lifetime):
                with self.assertRaises(ValueError) as errorContext:
                    self._mint(
                        scopes=(DEFAULT_SCOPE, BOOTSTRAP_SCOPE), lifetime=lifetime
                    )
                self.assertIn("must be the only scope", str(errorContext.exception))

    def test_bootstrapOnlyTokenMayRunTwoHoursAndNoLonger(self) -> None:
        """The per-class cap of identity design §4.1, minting side.

        A bootstrap token is two hours because a cluster gets one attempt at
        enrolling inside it (§6.2); nothing else may ask for more than an hour,
        and the scope set is what tells the two apart.
        """
        token = self._mint(
            scopes=(BOOTSTRAP_SCOPE,),
            lifetime=timedelta(seconds=BOOTSTRAP_TOKEN_MAX_LIFETIME_SECONDS),
        )

        claims = _decodeSegment(token.split(".")[1])
        self.assertEqual(claims["scope"], BOOTSTRAP_SCOPE)
        self.assertEqual(
            claims["exp"], _NOW_UNIX + BOOTSTRAP_TOKEN_MAX_LIFETIME_SECONDS
        )

        with self.assertRaises(ValueError) as errorContext:
            self._mint(
                scopes=(BOOTSTRAP_SCOPE,),
                lifetime=timedelta(
                    seconds=BOOTSTRAP_TOKEN_MAX_LIFETIME_SECONDS + 1
                ),
            )
        self.assertIn(
            f"(0, {BOOTSTRAP_TOKEN_MAX_LIFETIME_SECONDS}]",
            str(errorContext.exception),
        )

        # The allowance is the bootstrap class's alone.
        with self.assertRaises(ValueError) as errorContext:
            self._mint(
                scopes=(DEFAULT_SCOPE,),
                lifetime=timedelta(
                    seconds=BOOTSTRAP_TOKEN_MAX_LIFETIME_SECONDS
                ),
            )
        self.assertIn("(0, 3600]", str(errorContext.exception))

    def test_randomTokenIdIsCanonicalAndUnique(self) -> None:
        firstId = _decodeSegment(self._mint(token_id=None).split(".")[1])["jti"]
        secondId = _decodeSegment(self._mint(token_id=None).split(".")[1])["jti"]

        self.assertNotEqual(firstId, secondId)
        self.assertEqual(str(uuid.UUID(firstId)), firstId)

    def test_subjectThatIsNotTheCertificatePrincipalIsRejected(self) -> None:
        with self.assertRaises(ValueError) as errorContext:
            self._mint(subject=_OTHER_PRINCIPAL)

        self.assertIn("is not the certificate principal", str(errorContext.exception))

    def test_malformedSubjectIsRejected(self) -> None:
        for subject in ("security-controller", f"user:{_CLUSTER_ID}", ""):
            with self.subTest(subject=subject):
                with self.assertRaises(ValueError):
                    self._mint(subject=subject)

    def test_mintRefusesAConnectionSubject(self) -> None:
        # The issuer refuses to certify a CONNECTION principal, so the
        # fixture's own certificate is presented; the minter's kind check runs
        # right after the subject parses, before any certificate comparison.
        with self.assertRaises(ValueError) as errorContext:
            self._mint(subject=_CONNECTION_PRINCIPAL)

        self.assertIn("CONNECTION", str(errorContext.exception))

    def test_keyThatTheCertificateDoesNotCertifyIsRejected(self) -> None:
        otherKey = Ed25519PrivateKey.generate()

        with self.assertRaises(ValueError) as errorContext:
            self._mint(private_key=otherKey)

        self.assertIn(
            "is not the key the certificate certifies", str(errorContext.exception)
        )

    def test_lifetimePastCertificateExpiryIsRejected(self) -> None:
        certificateDer = self._issue(
            principal=_PRINCIPAL,
            key=self._privateKey,
            lifetime=timedelta(seconds=1800),
        )

        with self.assertRaises(ValueError) as errorContext:
            self._mint(certificate_der=certificateDer, lifetime=timedelta(hours=1))

        self.assertIn("would outlive the delegation certificate", str(errorContext.exception))

        # One second inside the certificate is fine.
        token = self._mint(
            certificate_der=certificateDer, lifetime=timedelta(seconds=1800)
        )
        self.assertEqual(
            _decodeSegment(token.split(".")[1])["exp"], _NOW_UNIX + 1800
        )

    def test_nowOutsideCertificateValidityIsRejected(self) -> None:
        certificateExpiry = _NOW_UNIX + int(_CERTIFICATE_LIFETIME.total_seconds())
        for nowUnix in (_NOW_UNIX - 1, certificateExpiry + 1):
            with self.subTest(nowUnix=nowUnix):
                with self.assertRaises(ValueError) as errorContext:
                    self._mint(now_unix=nowUnix, lifetime=timedelta(seconds=1))
                self.assertIn(
                    "outside the delegation certificate validity",
                    str(errorContext.exception),
                )

    def test_invalidLifetimesAreRejected(self) -> None:
        for lifetime in (
            timedelta(0),
            timedelta(seconds=-1),
            timedelta(seconds=3601),
            timedelta(milliseconds=1500),
        ):
            with self.subTest(lifetime=lifetime):
                with self.assertRaises(ValueError):
                    self._mint(lifetime=lifetime)

    def test_invalidScopesAreRejected(self) -> None:
        for scopes in (
            (),
            ("",),
            (DEFAULT_SCOPE, DEFAULT_SCOPE),
            (f"{SCOPE_PREFIX}All",),
            (f"{SCOPE_PREFIX}flow jobs",),
            (f"{SCOPE_PREFIX}flow.*",),
            (f"{SCOPE_PREFIX}flow..jobs",),
            (1,),
            DEFAULT_SCOPE,
        ):
            with self.subTest(scopes=scopes):
                with self.assertRaises(ValueError):
                    self._mint(scopes=scopes)

    def test_retiredFlatScopeSpellingsAreRejected(self) -> None:
        # The old vocabulary was `lumesof:<word>`. Scopes are now hierarchical
        # URLs under `SCOPE_PREFIX` (identity design §4), and the syntax check
        # is what stops a caller minting the retired spelling; without it a
        # stale caller would keep issuing tokens no verifier should honour.
        for scope in ("lumesof:all", "lumesof:sc-bootstrap", "lumesof:read"):
            with self.subTest(scope=scope):
                with self.assertRaises(ValueError):
                    self._mint(scopes=(scope,))

    def test_scopeOutsideTheLumesofPrefixIsRejected(self) -> None:
        # A URL-shaped scope is not enough: it has to be in our namespace, or
        # an external authorization server's scope would mint as one of ours.
        for scope in (
            "https://accounts.example.com/auth/all",
            "https://lumesof.dev.example.com/auth/all",
            "http://lumesof.dev/auth/all",
            "https://lumesof.dev/scopes/all",
        ):
            with self.subTest(scope=scope):
                with self.assertRaises(ValueError):
                    self._mint(scopes=(scope,))

    def test_scopesOutsideTheVocabularyAreRejected(self) -> None:
        # In the namespace, well formed, and still refused: the hierarchy is
        # open but identity design §4 fixes the vocabulary at two values, so a
        # scope nobody has defined yet is a caller bug rather than a new grant.
        for scopes in (
            (f"{SCOPE_PREFIX}unknown",),
            (f"{SCOPE_PREFIX}flow.jobs.read",),
            (DEFAULT_SCOPE, f"{SCOPE_PREFIX}flow.jobs.read"),
        ):
            with self.subTest(scopes=scopes):
                with self.assertRaises(ValueError) as errorContext:
                    self._mint(scopes=scopes)
                self.assertIn(
                    "is not in the scope vocabulary", str(errorContext.exception)
                )

    def test_defaultScopeAndBootstrapScopeMint(self) -> None:
        default = _decodeSegment(self._mint().split(".")[1])
        bootstrap = _decodeSegment(
            self._mint(scopes=(BOOTSTRAP_SCOPE,)).split(".")[1]
        )

        self.assertEqual(default["scope"], "https://lumesof.dev/auth/all")
        self.assertEqual(
            bootstrap["scope"],
            "https://lumesof.dev/auth/security-controller.bootstrap",
        )

    def test_invalidIssuerAudienceAndClockAreRejected(self) -> None:
        with self.assertRaises(ValueError):
            self._mint(issuer="")
        with self.assertRaises(ValueError):
            self._mint(audience="")
        for nowUnix in (True, 1.5, "1800000000"):
            with self.subTest(nowUnix=nowUnix):
                with self.assertRaises(ValueError):
                    self._mint(now_unix=nowUnix)

    def test_certificateBytesThatAreNotACertificateAreRejected(self) -> None:
        with self.assertRaises(ValueError) as errorContext:
            self._mint(certificate_der=b"not-a-certificate")

        self.assertIn("not a usable delegation certificate", str(errorContext.exception))

    def test_nonEd25519PrivateKeyIsRejected(self) -> None:
        with self.assertRaises(ValueError):
            self._mint(private_key=object())

    def _issue(
        self,
        *,
        principal: str,
        key: Ed25519PrivateKey,
        lifetime: timedelta = _CERTIFICATE_LIFETIME,
        serial_number: int = 7,
    ) -> bytes:
        return issueDelegationCertificate(
            csr_der=buildCsr(private_key=key, subject_principal=principal),
            principal=principal,
            issuer_private_key=self._issuerKey,
            issuer_common_name="test-service-identity-manager",
            not_before=_NOT_BEFORE,
            lifetime=lifetime,
            serial_number=serial_number,
        )

    def _mint(self, **overrides) -> str:
        arguments = {
            "private_key": self._privateKey,
            "certificate_der": self._certificateDer,
            "subject": _PRINCIPAL,
            "now_unix": _NOW_UNIX,
            "token_id": _TOKEN_ID,
            "issuer": TEST_ISSUER,
            "audience": TEST_AUDIENCE,
        }
        arguments.update(overrides)
        return mintServiceAccessToken(**arguments)


def _decodeRaw(segment: str) -> bytes:
    return base64.urlsafe_b64decode(f"{segment}{'=' * (-len(segment) % 4)}")


def _decodeSegment(segment: str) -> dict:
    return json.loads(_decodeRaw(segment).decode("utf-8"))


if __name__ == "__main__":
    unittest.main()
