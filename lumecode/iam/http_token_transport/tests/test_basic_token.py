"""The strict `_token` Basic parser against every row of design §2."""

from __future__ import annotations

import base64
import copy
import logging
import pickle
import unittest

from lumecode.iam.common.token_contract import MAX_TOKEN_BYTES
from lumecode.iam.http_token_transport.basic_token import (
    BASIC_TOKEN_USERNAME,
    MAX_ENCODED_CREDENTIAL_CHARS,
    TokenAuthorizationError,
    TokenAuthorizationFailure,
    extractBasicToken,
)

_LOGGER_NAME = "lumecode.iam.http_token_transport.basic_token"


def _credential(raw: bytes) -> str:
    return base64.b64encode(raw).decode("ascii")


def _basic(username: str, token: str, scheme: str = "Basic") -> str:
    return f"{scheme} {_credential(f'{username}:{token}'.encode('utf-8'))}"


class ExtractBasicTokenTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        logging.basicConfig(level=logging.INFO)

    def _assertRefused(
        self,
        headers: list[str],
        reason: TokenAuthorizationFailure,
        *,
        acceptAnyUsername: bool = False,
    ) -> TokenAuthorizationError:
        with self.assertRaises(TokenAuthorizationError) as caught:
            extractBasicToken(headers, acceptAnyUsername=acceptAnyUsername)
        self.assertIs(caught.exception.reason, reason)
        return caught.exception

    # Accepted forms.

    def test_acceptsTokenUsername(self) -> None:
        self.assertEqual(extractBasicToken([_basic("_token", "abc.def.ghi")]), "abc.def.ghi")

    def test_schemeIsCaseInsensitive(self) -> None:
        for scheme in ("basic", "BASIC", "bAsIc"):
            with self.subTest(scheme=scheme):
                self.assertEqual(
                    extractBasicToken([_basic("_token", "tok", scheme=scheme)]), "tok"
                )

    def test_tokenContainingColonsIsReturnedWhole(self) -> None:
        self.assertEqual(extractBasicToken([_basic("_token", "a:b::c:")]), "a:b::c:")

    def test_acceptsTupleOfHeaders(self) -> None:
        # Starlette's `request.headers.getlist` returns a list; a tuple is the
        # other sequence a caller may hand over.
        self.assertEqual(extractBasicToken((_basic("_token", "tok"),)), "tok")

    # Header count.

    def test_refusesNoHeader(self) -> None:
        self._assertRefused([], TokenAuthorizationFailure.MISSING_HEADER)

    def test_refusesTwoHeaders(self) -> None:
        self._assertRefused(
            [_basic("_token", "one"), _basic("_token", "two")],
            TokenAuthorizationFailure.DUPLICATE_HEADER,
        )

    def test_refusesTwoEqualHeaders(self) -> None:
        header = _basic("_token", "same")
        self._assertRefused([header, header], TokenAuthorizationFailure.DUPLICATE_HEADER)

    def test_bareStringIsATypeError(self) -> None:
        with self.assertRaises(TypeError):
            extractBasicToken(_basic("_token", "tok"))  # type: ignore[arg-type]

    def test_bytesArgumentIsATypeError(self) -> None:
        for headers in (b"Basic x", bytearray(b"Basic x")):
            with self.subTest(headers=type(headers).__name__):
                with self.assertRaises(TypeError):
                    extractBasicToken(headers)  # type: ignore[arg-type]

    def test_nonStrHeaderValueIsATypeError(self) -> None:
        for headers in ([b"Basic x"], [None], [_basic("_token", "tok").encode("ascii")]):
            with self.subTest(headers=repr(headers)[:16]):
                with self.assertRaises(TypeError) as caught:
                    extractBasicToken(headers)  # type: ignore[arg-type]
                # The parser's own check, not `re` failing on a bytes or None
                # subject, which would also be a `TypeError`.
                self.assertIn("must be a str", str(caught.exception))
                self.assertNotIn("Basic", str(caught.exception))

    # Scheme and header shape.

    def test_refusesBearer(self) -> None:
        self._assertRefused(["Bearer tok"], TokenAuthorizationFailure.WRONG_SCHEME)

    def test_refusesBearerCarryingAValidBasicCredential(self) -> None:
        credential = _credential(b"_token:tok")
        self._assertRefused(
            [f"Bearer {credential}"], TokenAuthorizationFailure.WRONG_SCHEME
        )

    def test_refusesBareToken(self) -> None:
        self._assertRefused(["abc.def.ghi"], TokenAuthorizationFailure.WRONG_SCHEME)

    def test_refusesBareCredential(self) -> None:
        self._assertRefused(
            [_credential(b"_token:tok")], TokenAuthorizationFailure.WRONG_SCHEME
        )

    def test_refusesEmptyHeader(self) -> None:
        self._assertRefused([""], TokenAuthorizationFailure.WRONG_SCHEME)

    def test_refusesSchemeWithoutCredential(self) -> None:
        for header in ("Basic", "Basic "):
            with self.subTest(header=header):
                self._assertRefused([header], TokenAuthorizationFailure.WRONG_SCHEME)

    def test_refusesWhitespaceVariants(self) -> None:
        credential = _credential(b"_token:tok")
        for header in (
            f"Basic  {credential}",
            f" Basic {credential}",
            f"Basic {credential} ",
            f"Basic\t{credential}",
            f"Basic {credential}\n",
            f"Basic {credential[:4]} {credential[4:]}",
        ):
            with self.subTest(header=header):
                self._assertRefused([header], TokenAuthorizationFailure.WRONG_SCHEME)

    # Encoded credential.

    def test_maxEncodedCredentialCharsIsDerivedFromTheTokenBound(self) -> None:
        self.assertEqual(MAX_ENCODED_CREDENTIAL_CHARS, 10932)
        longest = _credential(f"_token:{'a' * MAX_TOKEN_BYTES}".encode("utf-8"))
        self.assertEqual(len(longest), MAX_ENCODED_CREDENTIAL_CHARS)

    def test_refusesOverlongCredentialBeforeDecoding(self) -> None:
        # `!` is outside the base64 alphabet: had the parser decoded first,
        # the reason would be MALFORMED_BASE64, not the length one.
        credential = "!" * (MAX_ENCODED_CREDENTIAL_CHARS + 1)
        self._assertRefused(
            [f"Basic {credential}"], TokenAuthorizationFailure.CREDENTIAL_TOO_LONG
        )

    def test_refusesUrlSafeAlphabet(self) -> None:
        raw = b"_token:>>>???"
        standard = base64.b64encode(raw).decode("ascii")
        urlSafe = base64.urlsafe_b64encode(raw).decode("ascii")
        # Precondition: the two alphabets really differ for this input.
        self.assertIn("+", standard)
        self.assertIn("/", standard)
        self.assertIn("-", urlSafe)
        self.assertIn("_", urlSafe)
        self.assertEqual(extractBasicToken([f"Basic {standard}"]), ">>>???")
        self._assertRefused(
            [f"Basic {urlSafe}"], TokenAuthorizationFailure.MALFORMED_BASE64
        )

    def test_refusesBadPadding(self) -> None:
        standard = _credential(b"_token:abc")
        self.assertTrue(standard.endswith("=="))
        self.assertEqual(standard, "X3Rva2VuOmFiYw==")
        for credential in (
            f"{standard[:-2]}=A",  # Discontinuous padding.
            f"{standard[:-4]}=w==",  # Padding before data.
            f"{standard}YQ==",  # Data after padding.
            # The next two pass `b64decode(validate=True)`; only the
            # round-trip check refuses them.
            f"{standard[:-4]}====",  # A whole quantum of padding.
            f"{standard[:-3]}x==",  # Nonzero bits under the padding.
        ):
            with self.subTest(credential=credential):
                self.assertEqual(len(credential) % 4, 0)
                self._assertRefused(
                    [f"Basic {credential}"], TokenAuthorizationFailure.MALFORMED_BASE64
                )

    def test_refusesLengthNotAMultipleOfFour(self) -> None:
        standard = _credential(b"_token:abc")
        for credential in (standard.rstrip("="), standard[:-1], f"{standard}A"):
            with self.subTest(credential=credential):
                self.assertNotEqual(len(credential) % 4, 0)
                self._assertRefused(
                    [f"Basic {credential}"], TokenAuthorizationFailure.MALFORMED_BASE64
                )

    def test_refusesNonAsciiCredential(self) -> None:
        self._assertRefused(["Basic X3Rva2Vuén5+"], TokenAuthorizationFailure.MALFORMED_BASE64)

    def test_refusesInvalidUtf8(self) -> None:
        credential = _credential(b"_token:\xff")
        self._assertRefused([f"Basic {credential}"], TokenAuthorizationFailure.NOT_UTF8)

    # Decoded credential.

    def test_refusesMissingColon(self) -> None:
        self._assertRefused(
            [f"Basic {_credential(b'_tokenabc')}"], TokenAuthorizationFailure.MISSING_COLON
        )

    def test_refusesOtherUsernames(self) -> None:
        for username in ("token", "", "_TOKEN", "_token ", "x_token"):
            with self.subTest(username=username):
                self._assertRefused(
                    [_basic(username, "tok")], TokenAuthorizationFailure.WRONG_USERNAME
                )

    def test_refusesEmptyToken(self) -> None:
        self._assertRefused([_basic("_token", "")], TokenAuthorizationFailure.EMPTY_TOKEN)

    def test_acceptsTokenAtTheByteBound(self) -> None:
        token = "a" * MAX_TOKEN_BYTES
        self.assertEqual(len(token.encode("utf-8")), 8192)
        self.assertEqual(extractBasicToken([_basic("_token", token)]), token)

    def test_refusesTokenOneByteOverTheBound(self) -> None:
        # With the `_token` username a token of 8193 bytes cannot fit in
        # MAX_ENCODED_CREDENTIAL_CHARS, so the length check refuses it first.
        token = "a" * (MAX_TOKEN_BYTES + 1)
        header = _basic("_token", token)
        self.assertGreater(len(header) - len("Basic "), MAX_ENCODED_CREDENTIAL_CHARS)
        self._assertRefused([header], TokenAuthorizationFailure.CREDENTIAL_TOO_LONG)

    def test_refusesTokenOverTheByteBoundAfterDecoding(self) -> None:
        # A shorter username leaves room within the encoded bound for a token
        # of 8193 bytes; only the decoded size check can refuse it. That needs
        # the compatibility path, the only one admitting another username.
        token = "a" * (MAX_TOKEN_BYTES + 1)
        header = _basic("t", token)
        self.assertLessEqual(len(header) - len("Basic "), MAX_ENCODED_CREDENTIAL_CHARS)
        self._assertRefused(
            [header], TokenAuthorizationFailure.TOKEN_TOO_LARGE, acceptAnyUsername=True
        )

    def test_characterCheckPrecedesTheSizeCheck(self) -> None:
        # 4097 two-byte characters: 8194 UTF-8 bytes, over the bound, but the
        # non-ASCII character is the reason given.
        token = "é" * (MAX_TOKEN_BYTES // 2 + 1)
        self._assertRefused(
            [_basic("t", token)],
            TokenAuthorizationFailure.INVALID_TOKEN_CHARACTER,
            acceptAnyUsername=True,
        )

    # Token characters.

    def test_refusesTokenWithCharactersOutsideVisibleAscii(self) -> None:
        for token in (
            "abc\r\ndef",
            "abc\ndef",
            "abc\rdef",
            "abc\x00def",
            "abc def",
            "abc\tdef",
            "abcédef",
            "abc\x7fdef",
            " abc",
            "abc ",
        ):
            with self.subTest(token=repr(token)):
                self._assertRefused(
                    [_basic("_token", token)],
                    TokenAuthorizationFailure.INVALID_TOKEN_CHARACTER,
                )

    def test_emptyTokenIsRefusedBeforeTheCharacterCheck(self) -> None:
        self._assertRefused([_basic("_token", "")], TokenAuthorizationFailure.EMPTY_TOKEN)

    def test_acceptsEveryVisibleAsciiCharacter(self) -> None:
        token = "".join(chr(code) for code in range(0x21, 0x7F))
        self.assertEqual(len(token), 94)
        self.assertIn(":", token)
        self.assertIn(",", token)
        self.assertEqual(extractBasicToken([_basic("_token", token)]), token)

    # Compatibility window.

    def test_acceptAnyUsernameLogsTheFactOnly(self) -> None:
        token = "SECRETSECRET"
        username = "tokenUSERNAME"
        with self.assertLogs(_LOGGER_NAME, level=logging.INFO) as logs:
            self.assertEqual(
                extractBasicToken([_basic(username, token)], acceptAnyUsername=True),
                token,
            )
        self.assertEqual(len(logs.records), 1)
        record = logs.records[0]
        self.assertEqual(record.levelno, logging.INFO)
        rendered = f"{record.getMessage()} {record.msg} {record.args!r}"
        for secret in (username, token, "SECRET", "USERNAME"):
            self.assertNotIn(secret, rendered)

    def test_acceptAnyUsernameWithTokenUsernameDoesNotLog(self) -> None:
        with self.assertNoLogs(_LOGGER_NAME, level=logging.DEBUG):
            self.assertEqual(
                extractBasicToken([_basic(BASIC_TOKEN_USERNAME, "tok")], acceptAnyUsername=True),
                "tok",
            )

    def test_strictModeRefusesOtherUsernameWithoutLogging(self) -> None:
        with self.assertNoLogs(_LOGGER_NAME, level=logging.DEBUG):
            self._assertRefused([_basic("token", "tok")], TokenAuthorizationFailure.WRONG_USERNAME)

    def test_acceptAnyUsernameLogsNothingForARefusal(self) -> None:
        for token, reason in (
            ("", TokenAuthorizationFailure.EMPTY_TOKEN),
            ("a b", TokenAuthorizationFailure.INVALID_TOKEN_CHARACTER),
            ("a" * (MAX_TOKEN_BYTES + 1), TokenAuthorizationFailure.TOKEN_TOO_LARGE),
        ):
            with self.subTest(reason=reason.value):
                with self.assertNoLogs(_LOGGER_NAME, level=logging.DEBUG):
                    self._assertRefused(
                        [_basic("t", token)], reason, acceptAnyUsername=True
                    )

    def test_acceptAnyUsernameStillRefusesEveryOtherRow(self) -> None:
        self._assertRefused(
            ["Bearer tok"], TokenAuthorizationFailure.WRONG_SCHEME, acceptAnyUsername=True
        )
        self._assertRefused(
            [_basic("token", "")], TokenAuthorizationFailure.EMPTY_TOKEN, acceptAnyUsername=True
        )

    # The error carries nothing from the request.

    def test_errorTextCarriesNoPartOfTheHeader(self) -> None:
        token = "SECRETSECRET"
        notUtf8 = _credential(b"_token:p\xe4ssw0rd-SECRET")
        # Standard base64 of `_token:SECRET` with its last character replaced
        # by one outside the alphabet: `b64decode` refuses it, and its
        # exception must not ride along on the refusal.
        badBase64 = f"{_credential(b'_token:SECRET')[:-1]}!"
        cases = [
            ([_basic("token", token)], False, TokenAuthorizationFailure.WRONG_USERNAME),
            ([f"Bearer {token}"], False, TokenAuthorizationFailure.WRONG_SCHEME),
            (
                [_basic("_token", token), _basic("_token", token)],
                False,
                TokenAuthorizationFailure.DUPLICATE_HEADER,
            ),
            (
                [f"Basic {_credential(f'_token{token}'.encode('utf-8'))}"],
                False,
                TokenAuthorizationFailure.MISSING_COLON,
            ),
            ([_basic("t", token * 1000)], True, TokenAuthorizationFailure.CREDENTIAL_TOO_LONG),
            ([f"Basic {notUtf8}"], False, TokenAuthorizationFailure.NOT_UTF8),
            ([f"Basic {badBase64}"], False, TokenAuthorizationFailure.MALFORMED_BASE64),
            (
                [_basic("_token", f"{token} {token}")],
                False,
                TokenAuthorizationFailure.INVALID_TOKEN_CHARACTER,
            ),
        ]
        for headers, acceptAnyUsername, reason in cases:
            with self.subTest(reason=reason.value):
                with self.assertRaises(TokenAuthorizationError) as caught:
                    extractBasicToken(headers, acceptAnyUsername=acceptAnyUsername)
                exc = caught.exception
                self.assertIs(exc.reason, reason)
                credential = headers[0].split(" ", 1)[-1]
                for text in (str(exc), repr(exc), repr(exc.args)):
                    self.assertIn(exc.reason.value, text)
                    self.assertNotIn("SECRET", text)
                    self.assertNotIn(credential[:8], text)
                    self.assertNotIn("token:", text)
                self.assertIsNone(exc.__cause__)
                self.assertIsNone(exc.__context__)

    def test_errorSurvivesCopyAndPickle(self) -> None:
        for reason in TokenAuthorizationFailure:
            with self.subTest(reason=reason.value):
                original = TokenAuthorizationError(reason)
                for clone in (copy.copy(original), pickle.loads(pickle.dumps(original))):
                    self.assertIsInstance(clone, TokenAuthorizationError)
                    self.assertIs(clone.reason, reason)
                    self.assertEqual(str(clone), str(original))


if __name__ == "__main__":
    unittest.main()
