"""`typ`-keyed dispatch: one verifier, chosen once, with no fallback.

The verifiers here are plain functions because that is exactly what the real
callers pass -- `verifiers` is the injection seam of this API, not a stand-in
for one. The results they return are the shared `VerifiedToken` shape. The
libraries' own end-to-end dispatch over real minted tokens lives with those
libraries, which depend on this package rather than the other way round.
"""

from __future__ import annotations

from dataclasses import dataclass
import json
import logging
import unittest
import uuid

from lumecode.iam.common.dispatch import verifyAnyAcceptedToken
from lumecode.iam.common.jose_codec import encodeBase64url
from lumecode.iam.common.token_contract import (
    InvalidTokenError,
    VerificationFailureReason,
    VerifiedToken,
)
from lumecode.iam.common.testing.token_env_fixture import TEST_AUDIENCE, TEST_ISSUER

_USER_TYPE = "lumesof-user-identity+jwt"
_SERVICE_TYPE = "lumesof-service-access+jwt"
_JOB_TYPE = "lumesof-job-capability+jwt"


@dataclass(frozen=True)
class _VerifiedThing:
    kind: str
    issuer: str
    audience: frozenset[str]
    issuedAtUnix: int
    expiresAtUnix: int
    tokenId: uuid.UUID
    keyId: str


class _VerifiedUser(_VerifiedThing):
    pass


class _VerifiedService(_VerifiedThing):
    pass


class _VerifiedJob(_VerifiedThing):
    pass


class _LibraryError(InvalidTokenError):
    def __init__(self, reason: VerificationFailureReason) -> None:
        super().__init__(reason, "library token is not valid")


def _token(tokenType: object) -> str:
    header = encodeBase64url(
        json.dumps(
            {"alg": "EdDSA", "typ": tokenType},
            sort_keys=True,
            separators=(",", ":"),
        ).encode("utf-8")
    )
    return f"{header}.{encodeBase64url(b'{}')}.{encodeBase64url(b'sig')}"


def _verified(factory, kind: str):
    def _verify(_token: str):
        return factory(
            kind=kind,
            issuer=TEST_ISSUER,
            audience=frozenset((TEST_AUDIENCE,)),
            issuedAtUnix=1_757_000_000,
            expiresAtUnix=1_757_003_600,
            tokenId=uuid.UUID("374de926-cb35-4ba1-94db-ec50f1be7c7d"),
            keyId="kid",
        )

    return _verify


class DispatchTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        logging.basicConfig(level=logging.INFO)

    def setUp(self) -> None:
        self._calls: list[tuple[str, str]] = []
        self._verifiers = {
            _USER_TYPE: self._recording(_USER_TYPE, _VerifiedUser),
            _SERVICE_TYPE: self._recording(_SERVICE_TYPE, _VerifiedService),
            _JOB_TYPE: self._recording(_JOB_TYPE, _VerifiedJob),
        }

    def _recording(self, tokenType: str, factory):
        verify = _verified(factory, tokenType)

        def _verify(token: str):
            self._calls.append((tokenType, token))
            return verify(token)

        return _verify

    def test_eachTokenTypeReachesOnlyItsOwnVerifier(self) -> None:
        expected = (
            (_USER_TYPE, _VerifiedUser),
            (_SERVICE_TYPE, _VerifiedService),
            (_JOB_TYPE, _VerifiedJob),
        )
        for tokenType, expectedType in expected:
            with self.subTest(tokenType=tokenType):
                self._calls.clear()
                token = _token(tokenType)

                verified = verifyAnyAcceptedToken(token, verifiers=self._verifiers)

                self.assertIsInstance(verified, expectedType)
                self.assertIsInstance(verified, VerifiedToken)
                self.assertEqual(verified.kind, tokenType)
                self.assertEqual(self._calls, [(tokenType, token)])

    def test_anUnregisteredTypeReachesNoVerifier(self) -> None:
        unregistered = (
            "lumesof-unknown+jwt",
            "JWT",
            "",
            _USER_TYPE.upper(),
        )
        for tokenType in unregistered:
            with self.subTest(tokenType=tokenType):
                with self.assertRaises(InvalidTokenError) as errorContext:
                    verifyAnyAcceptedToken(
                        _token(tokenType), verifiers=self._verifiers
                    )
                self.assertEqual(
                    errorContext.exception.reason,
                    VerificationFailureReason.INVALID_HEADER,
                )
        self.assertEqual(self._calls, [])

    def test_aTypeNotOfferedByThisCallerIsRejectedNotTried(self) -> None:
        """Narrowing the mapping narrows what the caller accepts.

        A caller that registers only the user verifier must reject a service
        token outright rather than hand it to the one verifier it has.
        """
        with self.assertRaises(InvalidTokenError):
            verifyAnyAcceptedToken(
                _token(_SERVICE_TYPE),
                verifiers={_USER_TYPE: self._verifiers[_USER_TYPE]},
            )

        self.assertEqual(self._calls, [])

    def test_aHeaderWithoutAUsableTypeIsRejected(self) -> None:
        for header in (7, None, ["a"]):
            with self.subTest(header=header):
                with self.assertRaises(InvalidTokenError) as errorContext:
                    verifyAnyAcceptedToken(
                        _token(header), verifiers=self._verifiers
                    )
                self.assertEqual(
                    errorContext.exception.reason,
                    VerificationFailureReason.INVALID_HEADER,
                )
        self.assertEqual(self._calls, [])

    def test_aVerifiersOwnFailurePropagatesUnchanged(self) -> None:
        """The dispatcher must not relabel a library's verdict as its own."""

        def _reject(_token: str):
            raise _LibraryError(VerificationFailureReason.INVALID_SIGNATURE)

        with self.assertRaises(_LibraryError) as errorContext:
            verifyAnyAcceptedToken(
                _token(_SERVICE_TYPE), verifiers={_SERVICE_TYPE: _reject}
            )

        self.assertEqual(
            errorContext.exception.reason,
            VerificationFailureReason.INVALID_SIGNATURE,
        )
        self.assertEqual(str(errorContext.exception), "library token is not valid")

    def test_anEmptyMappingAcceptsNothing(self) -> None:
        with self.assertRaises(InvalidTokenError):
            verifyAnyAcceptedToken(_token(_USER_TYPE), verifiers={})


if __name__ == "__main__":
    unittest.main()
