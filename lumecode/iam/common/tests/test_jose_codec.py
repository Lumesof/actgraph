"""Strictness rules the JOSE codec enforces for every token library.

These cases moved here with the code. They were written against the user token
library but never depended on it: every one is about how a JOSE segment is
decoded, which is exactly what this package now owns.
"""

from __future__ import annotations

import base64
import logging
import unittest

from lumecode.iam.common.jose_codec import (
    JoseCodecError,
    decodeBase64url,
    decodeJsonObject,
    encodeBase64url,
)
from lumecode.iam.common.token_contract import (
    InvalidTokenError,
    VerificationFailureReason,
)

# The codec never reads the reason and never names an error class of its own
# unless the caller declines to. Every real caller passes both, so the tests do
# too: `InvalidTokenError` here stands for what a token library passes.
_REASON = VerificationFailureReason.INVALID_HEADER
_ERROR = InvalidTokenError


class _NarrowerTokenError(InvalidTokenError):
    """Stands in for a library's own error class, which is what callers pass."""


class JoseCodecTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        logging.basicConfig(level=logging.INFO)

    def test_base64urlRoundTripsEveryByteValue(self) -> None:
        for length in range(1, 32):
            value = bytes(range(length))
            with self.subTest(length=length):
                encoded = encodeBase64url(value)
                self.assertNotIn("=", encoded)
                self.assertEqual(decodeBase64url(encoded, _REASON, _ERROR), value)

    def test_base64urlRejectsNonCanonicalForms(self) -> None:
        canonical = encodeBase64url(b"\x00\x01\x02\x03")
        padded = base64.urlsafe_b64encode(b"\x00\x01\x02\x03").decode("ascii")
        self.assertNotEqual(padded, canonical)

        rejected = (
            padded,
            f"{canonical} ",
            "a+b/c",
            "",
            "AQ==",
            # Trailing bits that are not zero: `AQJ` decodes to the same two
            # bytes as the canonical `AQI`, so two distinct strings would name
            # one key. Re-encoding catches it.
            "AQJ",
        )
        for segment in rejected:
            with self.subTest(segment=segment):
                with self.assertRaises(InvalidTokenError) as errorContext:
                    decodeBase64url(segment, _REASON, _ERROR)
                self.assertEqual(errorContext.exception.reason, _REASON)

    def test_base64urlRejectsSomethingThatIsNotAString(self) -> None:
        for segment in (None, b"AQID", 7):
            with self.subTest(segment=segment):
                with self.assertRaises(InvalidTokenError):
                    decodeBase64url(segment, _REASON, _ERROR)

    def test_jsonObjectRejectsDuplicateMembers(self) -> None:
        segment = encodeBase64url(b'{"typ":"a","typ":"b"}')

        with self.assertRaises(InvalidTokenError) as errorContext:
            decodeJsonObject(segment, _REASON, _ERROR)

        self.assertEqual(errorContext.exception.reason, _REASON)

    def test_jsonObjectRejectsJsonConstants(self) -> None:
        for constant in ("NaN", "Infinity", "-Infinity"):
            segment = encodeBase64url(f'{{"exp":{constant}}}'.encode("ascii"))
            with self.subTest(constant=constant):
                with self.assertRaises(InvalidTokenError):
                    decodeJsonObject(segment, _REASON, _ERROR)

    def test_jsonObjectRejectsAnythingThatIsNotAnObject(self) -> None:
        for payload in (b"[1,2]", b'"text"', b"7", b"null", b"not json"):
            segment = encodeBase64url(payload)
            with self.subTest(payload=payload):
                with self.assertRaises(InvalidTokenError):
                    decodeJsonObject(segment, _REASON, _ERROR)

    def test_jsonObjectRejectsInvalidUtf8(self) -> None:
        segment = encodeBase64url(b'{"typ":"\xff"}')

        with self.assertRaises(InvalidTokenError):
            decodeJsonObject(segment, _REASON, _ERROR)

    def test_jsonObjectRejectsAnIntegerPastTheDigitLimit(self) -> None:
        """Python refuses to convert an over-long integer with a bare `ValueError`.

        That limit (`sys.set_int_max_str_digits`, 4300 by default) is reached
        from untrusted input, so it must surface as the caller's own error.
        """
        # Wrapped in an object so that if the interpreter ever stops raising
        # here, the test fails rather than passing through the non-dict check.
        segment = encodeBase64url(f'{{"a":{"9" * 5001}}}'.encode("ascii"))

        with self.assertRaises(_NarrowerTokenError) as errorContext:
            decodeJsonObject(segment, _REASON, _NarrowerTokenError)

        self.assertEqual(errorContext.exception.reason, _REASON)
        self.assertIsNone(errorContext.exception.__cause__)

    def test_jsonObjectRejectsPathologicalNesting(self) -> None:
        """Deep nesting exhausts the recursion limit inside the JSON scanner."""
        # Object-wrapped for the same reason as the digit-limit test above.
        depth = 3000
        segment = encodeBase64url(
            f'{{"a":{"[" * depth}{"]" * depth}}}'.encode("ascii")
        )

        with self.assertRaises(_NarrowerTokenError) as errorContext:
            decodeJsonObject(segment, _REASON, _NarrowerTokenError)

        self.assertEqual(errorContext.exception.reason, _REASON)
        self.assertIsNone(errorContext.exception.__cause__)

    def test_jsonObjectAcceptsAWellFormedHeader(self) -> None:
        segment = encodeBase64url(b'{"alg":"EdDSA","typ":"lumesof-user-identity+jwt"}')

        self.assertEqual(
            decodeJsonObject(segment, _REASON, _ERROR),
            {"alg": "EdDSA", "typ": "lumesof-user-identity+jwt"},
        )

    def test_callersErrorTypeIsRaisedInsteadOfTheDefault(self) -> None:
        """Each library passes its own error class; the codec must honour it."""
        with self.assertRaises(_NarrowerTokenError) as errorContext:
            decodeBase64url("a+b", _REASON, _NarrowerTokenError)
        self.assertEqual(errorContext.exception.reason, _REASON)

        with self.assertRaises(_NarrowerTokenError):
            decodeJsonObject(encodeBase64url(b"[]"), _REASON, _NarrowerTokenError)

    def test_theDefaultErrorBelongsToThisModuleNotTheTokenVocabulary(self) -> None:
        """No `error_type` means `JoseCodecError`, which is not a token error.

        The default is what lets `token_contract.py` import this module at the
        top of the file: the codec names no token error, so there is no cycle.
        A caller that reaches this default has not said which credential it was
        decoding, so the failure must not claim to be one.
        """
        with self.assertRaises(JoseCodecError) as errorContext:
            decodeBase64url("a+b", _REASON)
        self.assertNotIsInstance(errorContext.exception, InvalidTokenError)
        self.assertEqual(errorContext.exception.args, (_REASON,))

        with self.assertRaises(JoseCodecError):
            decodeJsonObject(encodeBase64url(b"[]"), _REASON)


if __name__ == "__main__":
    unittest.main()
