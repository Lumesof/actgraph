"""The shared error, the shared limits, and the two shared parsers."""

from __future__ import annotations

import json
import logging
import unittest
import uuid

from lumecode.iam.common import token_contract
from lumecode.iam.common.jose_codec import encodeBase64url
from lumecode.iam.common.testing.token_env_fixture import TEST_AUDIENCE, TEST_ISSUER
from lumecode.iam.common.token_contract import (
    MAX_CLOCK_SKEW_SECONDS,
    MAX_TOKEN_BYTES,
    MAX_TOKEN_LIFETIME_SECONDS,
    AudienceHolder,
    AudiencePolicy,
    InvalidTokenError,
    VerificationFailureReason,
    VerifiedToken,
    deriveEd25519KeyId,
    parseUntrustedTokenType,
)


def _segment(value: dict[str, object]) -> str:
    return encodeBase64url(
        json.dumps(value, sort_keys=True, separators=(",", ":")).encode("utf-8")
    )


def _token(header: dict[str, object]) -> str:
    return f"{_segment(header)}.{_segment({'iss': 'x'})}.{encodeBase64url(b'sig')}"


class _MinimalVerifiedToken:
    """A verified result with exactly the attributes the protocol names."""

    def __init__(self) -> None:
        self.issuer = TEST_ISSUER
        self.audience = frozenset((TEST_AUDIENCE,))
        self.issuedAtUnix = 1
        self.expiresAtUnix = 2
        self.tokenId = uuid.uuid4()
        self.keyId = "kid"


class TokenContractTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        logging.basicConfig(level=logging.INFO)

    def test_pinnedLimitsMatchTheDesign(self) -> None:
        self.assertEqual(MAX_TOKEN_BYTES, 8192)
        self.assertEqual(MAX_TOKEN_LIFETIME_SECONDS, 3600)
        self.assertEqual(MAX_CLOCK_SKEW_SECONDS, 60)

    def test_invalidTokenErrorCarriesItsReasonAndAGenericMessage(self) -> None:
        error = InvalidTokenError(VerificationFailureReason.UNKNOWN_KEY)

        self.assertEqual(error.reason, VerificationFailureReason.UNKNOWN_KEY)
        self.assertEqual(str(error), "token is not valid")

    def test_invalidTokenErrorLetsASubclassNameItsCredential(self) -> None:
        class _JobError(InvalidTokenError):
            def __init__(self, reason: VerificationFailureReason) -> None:
                super().__init__(reason, "job token is not valid")

        error = _JobError(VerificationFailureReason.INVALID_TIME)

        self.assertIsInstance(error, InvalidTokenError)
        self.assertEqual(str(error), "job token is not valid")
        self.assertEqual(error.reason, VerificationFailureReason.INVALID_TIME)

    def test_verifiedTokenProtocolAcceptsTheSharedAttributes(self) -> None:
        self.assertIsInstance(_MinimalVerifiedToken(), VerifiedToken)

    def test_verifiedTokenProtocolRejectsAnIncompleteResult(self) -> None:
        incomplete = _MinimalVerifiedToken()
        del incomplete.tokenId

        self.assertNotIsInstance(incomplete, VerifiedToken)

    def test_jwkThumbprintMatchesFixedVector(self) -> None:
        publicX = "AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8"

        self.assertEqual(
            deriveEd25519KeyId(publicX),
            "P7IdLIpiTZiFaIoOSqbX3JrSyps3hvZ4Y2SieP96XIY",
        )

    def test_jwkThumbprintRejectsAnythingButThirtyTwoCanonicalBytes(self) -> None:
        rejected = (
            encodeBase64url(b"short"),
            encodeBase64url(bytes(33)),
            "AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8=",
            "not base64url!",
            "",
        )
        for publicX in rejected:
            with self.subTest(publicX=publicX):
                with self.assertRaises(InvalidTokenError) as errorContext:
                    deriveEd25519KeyId(publicX)
                self.assertEqual(
                    errorContext.exception.reason,
                    VerificationFailureReason.INVALID_HEADER,
                )

    def test_parseUntrustedTokenTypeReadsTheHeaderType(self) -> None:
        token = _token({"alg": "EdDSA", "typ": "lumesof-service-access+jwt"})

        self.assertEqual(parseUntrustedTokenType(token), "lumesof-service-access+jwt")

    def test_parseUntrustedTokenTypeRejectsMalformedTokens(self) -> None:
        header = _segment({"alg": "EdDSA", "typ": "t"})
        cases = (
            (None, VerificationFailureReason.MALFORMED_TOKEN),
            (b"a.b.c", VerificationFailureReason.MALFORMED_TOKEN),
            ("a.b", VerificationFailureReason.MALFORMED_TOKEN),
            ("a.b.c.d", VerificationFailureReason.MALFORMED_TOKEN),
            ("a..c", VerificationFailureReason.MALFORMED_TOKEN),
            ("a.b.é", VerificationFailureReason.MALFORMED_TOKEN),
            (f"{'a' * (MAX_TOKEN_BYTES + 1)}.b.c",
             VerificationFailureReason.TOKEN_TOO_LARGE),
            ("!!.b.c", VerificationFailureReason.INVALID_HEADER),
            (f"{_segment({'alg': 'EdDSA'})}.b.c",
             VerificationFailureReason.INVALID_HEADER),
            (f"{_segment({'typ': 7})}.b.c", VerificationFailureReason.INVALID_HEADER),
        )
        for token, reason in cases:
            with self.subTest(token=token):
                with self.assertRaises(InvalidTokenError) as errorContext:
                    parseUntrustedTokenType(token)
                self.assertEqual(errorContext.exception.reason, reason)

        # The size limit is applied before the header is decoded, so an
        # oversized token never reaches the JSON parser.
        self.assertEqual(
            parseUntrustedTokenType(f"{header}.b.c"),
            "t",
        )


_IDENTITY = "identity.lumesof-staging.dev"
_SERVICES = "services.lumesof-staging.dev"


class AudiencePolicyTest(unittest.TestCase):
    """The audience table of unified design §4.4, cell by cell."""

    @classmethod
    def setUpClass(cls) -> None:
        logging.basicConfig(level=logging.INFO)

    def test_everyCellOfTheTable(self) -> None:
        policy = AudiencePolicy(ordinary=TEST_AUDIENCE, identity=_IDENTITY, services=_SERVICES)
        H = AudienceHolder
        expected = {
            # Ordinary: every holder.
            (TEST_AUDIENCE, H.USER): True,
            (TEST_AUDIENCE, H.WORKLOAD): True,
            (TEST_AUDIENCE, H.SECURITY_CONTROLLER): True,
            (TEST_AUDIENCE, H.OTHER_CLUSTER): True,
            # Identity: federation only, so a workload and nobody else.
            (_IDENTITY, H.USER): False,
            (_IDENTITY, H.WORKLOAD): True,
            (_IDENTITY, H.SECURITY_CONTROLLER): False,
            (_IDENTITY, H.OTHER_CLUSTER): False,
            # Services: a user and exactly the Security Controller.
            (_SERVICES, H.USER): True,
            (_SERVICES, H.WORKLOAD): False,
            (_SERVICES, H.SECURITY_CONTROLLER): True,
            (_SERVICES, H.OTHER_CLUSTER): False,
        }
        self.assertEqual(len(expected), 3 * len(AudienceHolder))
        for (audience, holder), allowed in expected.items():
            with self.subTest(audience=audience, holder=holder):
                self.assertIs(policy.mayHold(audience, holder), allowed)

    def test_anAudienceThePolicyDoesNotNameIsHeldByNobody(self) -> None:
        policy = AudiencePolicy(ordinary=TEST_AUDIENCE, identity=_IDENTITY)
        for audience in (_SERVICES, "lumesof-staging.dev", "accounts.lumesof.dev", ""):
            for holder in AudienceHolder:
                with self.subTest(audience=audience, holder=holder):
                    self.assertFalse(policy.mayHold(audience, holder))
                    self.assertFalse(policy.names(audience))

    def test_theOrdinaryAudienceHasNoDefault(self) -> None:
        # Unified design §4.5: every audience is configured, none defaulted.
        for kwargs in ({}, {"identity": _IDENTITY}, {"services": _SERVICES}):
            with self.subTest(**kwargs):
                with self.assertRaises(TypeError):
                    AudiencePolicy(**kwargs)

    def test_anOrdinaryOnlyPolicyNamesOnlyTheOrdinaryAudience(self) -> None:
        policy = AudiencePolicy(ordinary=TEST_AUDIENCE)

        self.assertEqual(policy.ordinary, TEST_AUDIENCE)
        self.assertTrue(policy.names(TEST_AUDIENCE))
        self.assertFalse(policy.names(_IDENTITY))
        self.assertFalse(policy.mayHold(_IDENTITY, AudienceHolder.WORKLOAD))

    def test_aConfiguredOrdinaryAudienceIsTheOrdinaryRow(self) -> None:
        policy = AudiencePolicy(ordinary="lumesof-staging.dev")

        self.assertTrue(policy.mayHold("lumesof-staging.dev", AudienceHolder.OTHER_CLUSTER))
        self.assertFalse(policy.mayHold(TEST_AUDIENCE, AudienceHolder.USER))

    def test_collidingValuesAreRefused(self) -> None:
        for kwargs in (
            {"identity": _IDENTITY, "services": _IDENTITY},
            {"identity": TEST_AUDIENCE},
            {"services": TEST_AUDIENCE},
            {"ordinary": _SERVICES, "services": _SERVICES},
        ):
            with self.subTest(**kwargs):
                with self.assertRaisesRegex(ValueError, "distinct"):
                    AudiencePolicy(**{"ordinary": TEST_AUDIENCE, **kwargs})

    def test_emptyValuesAreRefused(self) -> None:
        for kwargs in ({"ordinary": ""}, {"identity": ""}, {"services": ""}):
            with self.subTest(**kwargs):
                with self.assertRaises(ValueError):
                    AudiencePolicy(**{"ordinary": TEST_AUDIENCE, **kwargs})

    def test_aHolderMustBeAnAudienceHolder(self) -> None:
        with self.assertRaises(ValueError):
            AudiencePolicy(ordinary=TEST_AUDIENCE).mayHold(TEST_AUDIENCE, "USER")


class NoEnvironmentValueTest(unittest.TestCase):
    """Unified design §4.5: no issuer or audience is a code constant, and no
    audience is derived from another; every value is read through
    `readTokenEnv`."""

    @classmethod
    def setUpClass(cls) -> None:
        logging.basicConfig(level=logging.INFO)

    def test_noIssuerAudienceOrDerivationIsLeft(self) -> None:
        for name in (
            "DEFAULT_ISSUER",
            "DEFAULT_AUDIENCE",
            "ordinaryAudienceOf",
            "servicesAudienceOf",
            "validateServicesAudience",
        ):
            with self.subTest(name=name):
                self.assertFalse(hasattr(token_contract, name))
                self.assertNotIn(name, token_contract.__all__)


if __name__ == "__main__":
    unittest.main()
