"""The shared work permit format, with real Ed25519 keys and real JWS bytes."""

from __future__ import annotations

import base64
import json
import logging
import unittest
import uuid

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

from lumecode.iam.common.token_contract import VerificationFailureReason
from lumecode.iam.common.work_permit_format import (
    WORK_PERMIT_MAX_LIFETIME_SECONDS,
    WORK_PERMIT_TOKEN_TYPE,
    InvalidWorkPermitError,
    WorkPermitSigningError,
    decodeWorkPermit,
    encodeWorkPermit,
    parseCanonicalUuid,
    validatePermitTimes,
)

_NOW = 1_800_000_000
_HEADER_NAMES = frozenset(("alg", "typ", "kid"))
_KID = "k" * 43


def _segment(value: dict) -> str:
    return base64.urlsafe_b64encode(json.dumps(value).encode()).rstrip(b"=").decode()


def _header(token: str) -> dict:
    segment = token.split(".")[0]
    return json.loads(base64.urlsafe_b64decode(segment + "=" * (-len(segment) % 4)))


class WorkPermitFormatTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        logging.basicConfig(level=logging.INFO)

    def setUp(self) -> None:
        self.key = Ed25519PrivateKey.generate()
        self.claims = {"sub": "service:x", "iat": _NOW, "exp": _NOW + 3600}

    def _select(self, header: dict):
        return self.key.public_key() if header["kid"] == _KID else None

    def _decode(self, token: str):
        return decodeWorkPermit(
            token, requiredHeaderNames=_HEADER_NAMES, selectKey=self._select
        )

    def _assertReason(self, reason: VerificationFailureReason, call) -> None:
        with self.assertRaises(InvalidWorkPermitError) as caught:
            call()
        self.assertIs(caught.exception.reason, reason)

    def test_encodeThenDecodeRoundTripsUnderThePermitType(self) -> None:
        token = encodeWorkPermit(self.claims, self.key, keyHeaders={"kid": _KID})

        self.assertEqual(
            _header(token), {"alg": "EdDSA", "typ": WORK_PERMIT_TOKEN_TYPE, "kid": _KID}
        )
        decoded = self._decode(token)
        self.assertEqual(decoded.claims, self.claims)
        self.assertEqual(decoded.header["kid"], _KID)

    def test_keyHeadersCannotOverrideAlgOrTyp(self) -> None:
        for override in ({"typ": "lumesof-service-access+jwt"}, {"alg": "none"}):
            with self.subTest(override=override):
                with self.assertRaises(WorkPermitSigningError):
                    encodeWorkPermit(self.claims, self.key, keyHeaders={"kid": _KID, **override})

    def test_anotherTypIsInvalidHeader(self) -> None:
        token = encodeWorkPermit(self.claims, self.key, keyHeaders={"kid": _KID})
        _, payload, signature = token.split(".")
        forged = ".".join(
            (
                _segment({"alg": "EdDSA", "typ": "lumesof-service-access+jwt", "kid": _KID}),
                payload,
                signature,
            )
        )
        self._assertReason(VerificationFailureReason.INVALID_HEADER, lambda: self._decode(forged))

    def test_aHeaderMemberSetOtherThanTheIssuersIsInvalidHeader(self) -> None:
        token = encodeWorkPermit(
            self.claims, self.key, keyHeaders={"kid": _KID, "key_version": "1"}
        )
        self._assertReason(VerificationFailureReason.INVALID_HEADER, lambda: self._decode(token))

    def test_aKeyTheCallerDoesNotSelectIsUnknownKey(self) -> None:
        token = encodeWorkPermit(self.claims, self.key, keyHeaders={"kid": "z" * 43})
        self._assertReason(VerificationFailureReason.UNKNOWN_KEY, lambda: self._decode(token))

    def test_anotherKeysSignatureIsInvalidSignature(self) -> None:
        token = encodeWorkPermit(
            self.claims, Ed25519PrivateKey.generate(), keyHeaders={"kid": _KID}
        )
        self._assertReason(
            VerificationFailureReason.INVALID_SIGNATURE, lambda: self._decode(token)
        )

    def test_malformedTokensAreRefusedBeforeAnyKeyIsSelected(self) -> None:
        for token in ("", "a.b", "a..c", "é.b.c"):
            with self.subTest(token=token):
                self._assertReason(
                    VerificationFailureReason.MALFORMED_TOKEN, lambda: self._decode(token)
                )
        self._assertReason(
            VerificationFailureReason.TOKEN_TOO_LARGE, lambda: self._decode("a." * 5000 + "b")
        )

    def test_timesAreJudgedWithSkewAndTheDayCap(self) -> None:
        self.assertEqual(
            validatePermitTimes({"iat": _NOW, "exp": _NOW + 60}, nowUnix=_NOW), (_NOW, _NOW + 60)
        )
        # Within the 60-second skew on both sides.
        validatePermitTimes({"iat": _NOW + 60, "exp": _NOW + 120}, nowUnix=_NOW)
        validatePermitTimes({"iat": _NOW - 120, "exp": _NOW - 60}, nowUnix=_NOW)
        for label, iat, exp in (
            ("expired", _NOW - 200, _NOW - 61),
            ("future", _NOW + 61, _NOW + 120),
            ("over a day", _NOW, _NOW + WORK_PERMIT_MAX_LIFETIME_SECONDS + 1),
            ("empty window", _NOW, _NOW),
        ):
            with self.subTest(case=label):
                self._assertReason(
                    VerificationFailureReason.INVALID_TIME,
                    lambda: validatePermitTimes({"iat": iat, "exp": exp}, nowUnix=_NOW),
                )
        for label, iat, exp in (("bool", True, _NOW), ("string", str(_NOW), _NOW + 1)):
            with self.subTest(case=label):
                self._assertReason(
                    VerificationFailureReason.INVALID_CLAIMS,
                    lambda: validatePermitTimes({"iat": iat, "exp": exp}, nowUnix=_NOW),
                )

    def test_uuidClaimsMustBeCanonical(self) -> None:
        value = uuid.uuid4()
        self.assertEqual(parseCanonicalUuid(str(value)), value)
        for raw in (str(value).upper(), f"{{{value}}}", "nope"):
            with self.subTest(raw=raw):
                self._assertReason(
                    VerificationFailureReason.INVALID_CLAIMS, lambda: parseCanonicalUuid(raw)
                )


if __name__ == "__main__":
    unittest.main()
