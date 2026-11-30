"""The reusable cluster capability (identity design §4.2): mint, then verify.

Every token is signed by the real minter with a real Ed25519 key and checked by
the real verifier. Tokens the minter refuses to produce -- a `jobs.submit`
action, a duplicate, a launch claim beside `actions` -- are signed here with the
same key over hand-written claims, so the verifier's own refusal is what each
test observes rather than the minter's.
"""

from __future__ import annotations

import base64
import json
import logging
import unittest
import uuid

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

from lumecode.iam.common.token_contract import deriveEd25519KeyId
from lumecode.iam.common.testing.token_env_fixture import TEST_ISSUER
from lumecode.iam.job_capability_tokens.contract import (
    CLUSTER_READ,
    JOB_CAPABILITY_TOKEN_TYPE,
    JOBS_CANCEL,
    JOBS_READ,
    JOBS_SUBMIT,
    MAX_CLOCK_SKEW_SECONDS,
    REUSABLE_ACTIONS,
    REUSABLE_CLAIM_NAMES,
    REUSABLE_LIFETIME,
    CapabilityTokenVerifierConfig,
    InvalidCapabilityTokenError,
    VerificationFailureReason,
    jobSubmissionHashHex,
    securityControllerPrincipal,
)
from lumecode.iam.job_capability_tokens.minter import (
    mintClusterCapabilityToken,
    mintJobCapabilityToken,
)
from lumecode.iam.job_capability_tokens.verifier import (
    verifyClusterCapabilityToken,
    verifyJobCapabilityToken,
)

_CLUSTER_ID = uuid.UUID("0d1f9a1c-3a24-4f4c-9a1b-5c7a2b4d6e8f")
_OTHER_CLUSTER_ID = uuid.UUID("4d2a5f8b-1c3e-4a6d-8b9f-0e1d2c3b4a59")
_ORGANIZATION_ID = uuid.UUID("8ac4df1e-6977-40b8-8ff0-cc9e8f413b53")
_USER_ID = uuid.UUID("e7b43f3e-bb4d-4c9f-8965-72af781334ad")
_TOKEN_ID = uuid.UUID("374de926-cb35-4ba1-94db-ec50f1be7c7d")
_NOW_UNIX = 1_900_000_000
_HOUR = 3600
# A presented user token with a full hour left: the cap does not bind.
_USER_TOKEN_EXP = _NOW_UNIX + 2 * _HOUR
#: A capability issuer that is not the one these tests verify under.
_FOREIGN_ISSUER = "https://cts.example.com"


def _b64(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii")


def _decodeSegment(segment: str) -> dict:
    return json.loads(base64.urlsafe_b64decode(segment + "=" * (-len(segment) % 4)))


class ClusterCapabilityTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        logging.basicConfig(level=logging.INFO)

    def setUp(self) -> None:
        self.signingKey = Ed25519PrivateKey.generate()
        self.keyId = deriveEd25519KeyId(_b64(self.signingKey.public_key().public_bytes_raw()))
        self.keys = {self.keyId: self.signingKey.public_key()}

    # Helpers. -------------------------------------------------------------

    def _mint(self, **overrides):
        request = {
            "signing_key": self.signingKey,
            "user_id": _USER_ID,
            "cluster_id": _CLUSTER_ID,
            "actions": [JOBS_READ, CLUSTER_READ],
            "now_unix": _NOW_UNIX,
            "not_after_unix": _USER_TOKEN_EXP,
            "token_id": _TOKEN_ID,
            "issuer": TEST_ISSUER,
        }
        request.update(overrides)
        return mintClusterCapabilityToken(**request)

    def _verify(self, token: str, **overrides):
        request = {
            "verification_keys": self.keys,
            "expected_cluster_id": _CLUSTER_ID,
            "required_action": JOBS_READ,
            "now_unix": _NOW_UNIX + 1,
            "issuer": TEST_ISSUER,
        }
        request.update(overrides)
        return verifyClusterCapabilityToken(token, **request)

    def _assertRefused(self, token: str, reason: VerificationFailureReason, **overrides):
        with self.assertRaises(InvalidCapabilityTokenError) as raised:
            self._verify(token, **overrides)
        self.assertEqual(raised.exception.reason, reason)
        return raised.exception

    def _claims(self, **overrides) -> dict:
        claims = {
            "iss": TEST_ISSUER,
            "aud": securityControllerPrincipal(_CLUSTER_ID),
            "sub": f"user:{_USER_ID}",
            "cluster_id": str(_CLUSTER_ID),
            "actions": [CLUSTER_READ, JOBS_READ],
            "iat": _NOW_UNIX,
            "exp": _NOW_UNIX + _HOUR,
            "jti": str(_TOKEN_ID),
        }
        claims.update(overrides)
        return claims

    def _signClaims(self, claims: dict) -> str:
        """A token signed with the real key over `claims`, in the minter's encoding."""
        header = {"alg": "EdDSA", "typ": JOB_CAPABILITY_TOKEN_TYPE, "kid": self.keyId}
        canonical = lambda value: json.dumps(  # noqa: E731
            value, sort_keys=True, separators=(",", ":")
        ).encode("utf-8")
        signingInput = f"{_b64(canonical(header))}.{_b64(canonical(claims))}"
        return f"{signingInput}.{_b64(self.signingKey.sign(signingInput.encode('ascii')))}"

    # The contract. --------------------------------------------------------

    def test_theReusableConstantsAreTheDesignsValues(self) -> None:
        self.assertEqual(
            (JOBS_SUBMIT, JOBS_READ, JOBS_CANCEL, CLUSTER_READ),
            ("jobs.submit", "jobs.read", "jobs.cancel", "cluster.read"),
        )
        self.assertEqual(REUSABLE_ACTIONS, frozenset({"jobs.read", "jobs.cancel", "cluster.read"}))
        self.assertEqual(
            REUSABLE_CLAIM_NAMES,
            frozenset({"iss", "aud", "sub", "cluster_id", "actions", "iat", "exp", "jti"}),
        )
        self.assertEqual(REUSABLE_LIFETIME.total_seconds(), 3600)

    # Mint, then verify. ---------------------------------------------------

    def test_aMintedTokenVerifiesToItsFactsWithSortedActions(self) -> None:
        minted = self._mint(actions=[JOBS_READ, JOBS_CANCEL, CLUSTER_READ])
        header, payload, _ = minted.token.split(".")
        self.assertEqual(
            _decodeSegment(header),
            {"alg": "EdDSA", "typ": JOB_CAPABILITY_TOKEN_TYPE, "kid": self.keyId},
        )
        claims = _decodeSegment(payload)
        self.assertEqual(set(claims), REUSABLE_CLAIM_NAMES)
        self.assertEqual(claims["actions"], ["cluster.read", "jobs.cancel", "jobs.read"])
        self.assertEqual(claims["aud"], securityControllerPrincipal(_CLUSTER_ID))
        self.assertEqual(claims["sub"], f"user:{_USER_ID}")
        self.assertEqual(claims["exp"] - claims["iat"], _HOUR)
        self.assertEqual(minted.token_id, _TOKEN_ID)
        self.assertEqual(minted.issued_at_unix, _NOW_UNIX)
        self.assertEqual(minted.expires_at_unix, _NOW_UNIX + _HOUR)

        for action in (JOBS_READ, JOBS_CANCEL, CLUSTER_READ):
            with self.subTest(action=action):
                verified = self._verify(minted.token, required_action=action)
                self.assertEqual(verified.user_id, _USER_ID)
                self.assertEqual(verified.cluster_id, _CLUSTER_ID)
                self.assertEqual(verified.actions, REUSABLE_ACTIONS)
                self.assertEqual(verified.token_id, _TOKEN_ID)
                self.assertEqual(verified.issued_at_unix, _NOW_UNIX)
                self.assertEqual(verified.expires_at_unix, _NOW_UNIX + _HOUR)
                self.assertEqual(verified.key_id, self.keyId)

    def test_theTokenLivesUntilExpiryPlusSkewAndNoLonger(self) -> None:
        minted = self._mint()
        exp = minted.expires_at_unix
        self._verify(minted.token, now_unix=exp + MAX_CLOCK_SKEW_SECONDS)
        error = self._assertRefused(
            minted.token,
            VerificationFailureReason.INVALID_TIME,
            now_unix=exp + MAX_CLOCK_SKEW_SECONDS + 1,
        )
        self.assertEqual(error.token_id, _TOKEN_ID)

    # The lifetime cap. ----------------------------------------------------

    def test_expiryIsCappedByThePresentedUserTokensExpiry(self) -> None:
        for remaining in (1, 600, _HOUR - 1, _HOUR, _HOUR + 1, 10 * _HOUR):
            with self.subTest(remaining=remaining):
                minted = self._mint(not_after_unix=_NOW_UNIX + remaining)
                self.assertEqual(minted.expires_at_unix, _NOW_UNIX + min(remaining, _HOUR))
                verified = self._verify(minted.token)
                self.assertEqual(verified.expires_at_unix, minted.expires_at_unix)
        # A token capped at ten minutes is dead after them, though an hour has not passed.
        capped = self._mint(not_after_unix=_NOW_UNIX + 600)
        self._assertRefused(
            capped.token,
            VerificationFailureReason.INVALID_TIME,
            now_unix=_NOW_UNIX + 600 + MAX_CLOCK_SKEW_SECONDS + 1,
        )

    def test_aUserTokenWithNoLifetimeLeftMintsNothing(self) -> None:
        for notAfter in (_NOW_UNIX, _NOW_UNIX - 1):
            with self.subTest(not_after_unix=notAfter):
                with self.assertRaisesRegex(ValueError, "not_after_unix"):
                    self._mint(not_after_unix=notAfter)

    # Minter refusals. -----------------------------------------------------

    def test_eachActionsRefusalIsAValueError(self) -> None:
        cases = {
            "empty": [],
            "duplicate": [JOBS_READ, JOBS_READ],
            "unknown": [JOBS_READ, "jobs.write"],
            "the launch action": [JOBS_SUBMIT],
            "the launch action beside reusable ones": [JOBS_READ, JOBS_SUBMIT],
            "a bare string": "jobs.read",
            "a non-string": [JOBS_READ, 7],
        }
        for label, actions in cases.items():
            with self.subTest(case=label):
                with self.assertRaises(ValueError):
                    self._mint(actions=actions)

    def test_identifiersAndTimesAreTypeChecked(self) -> None:
        for overrides in (
            {"user_id": str(_USER_ID)},
            {"cluster_id": str(_CLUSTER_ID)},
            {"now_unix": True},
            {"not_after_unix": float(_USER_TOKEN_EXP)},
            {"token_id": str(_TOKEN_ID)},
            {"issuer": ""},
        ):
            with self.subTest(overrides=overrides):
                with self.assertRaises(ValueError):
                    self._mint(**overrides)

    # Verifier refusals. ---------------------------------------------------

    def test_aMissingRequiredActionHasItsOwnReason(self) -> None:
        minted = self._mint(actions=[CLUSTER_READ])
        self._assertRefused(
            minted.token,
            VerificationFailureReason.ACTION_NOT_GRANTED,
            required_action=JOBS_READ,
        )
        self._assertRefused(
            minted.token,
            VerificationFailureReason.ACTION_NOT_GRANTED,
            required_action=JOBS_CANCEL,
        )
        self.assertEqual(self._verify(minted.token, required_action=CLUSTER_READ).actions,
                         frozenset({CLUSTER_READ}))

    def test_anUnverifiableTokenIsNeverReportedAsAMissingAction(self) -> None:
        minted = self._mint(actions=[CLUSTER_READ])
        # Expired, another cluster's, and tampered: each lacks `jobs.read` too.
        self._assertRefused(
            minted.token,
            VerificationFailureReason.INVALID_TIME,
            now_unix=_NOW_UNIX + 2 * _HOUR,
        )
        self._assertRefused(
            minted.token,
            VerificationFailureReason.INVALID_CLAIMS,
            expected_cluster_id=_OTHER_CLUSTER_ID,
        )
        header, payload, signature = minted.token.split(".")
        flipped = ("A" if signature[0] != "A" else "B") + signature[1:]
        self._assertRefused(
            f"{header}.{payload}.{flipped}", VerificationFailureReason.INVALID_SIGNATURE
        )

    def test_aTokenForAnotherClusterIsRefused(self) -> None:
        minted = self._mint(cluster_id=_OTHER_CLUSTER_ID)
        self._assertRefused(minted.token, VerificationFailureReason.INVALID_CLAIMS)
        # Its two spellings of the cluster disagreeing is refused under either.
        mixed = self._signClaims(self._claims(aud=securityControllerPrincipal(_OTHER_CLUSTER_ID)))
        self._assertRefused(mixed, VerificationFailureReason.INVALID_CLAIMS)
        self._assertRefused(
            mixed, VerificationFailureReason.INVALID_CLAIMS, expected_cluster_id=_OTHER_CLUSTER_ID
        )

    def test_aTamperedSignatureOrPayloadIsRefused(self) -> None:
        minted = self._mint()
        header, payload, signature = minted.token.split(".")
        flipped = ("A" if signature[0] != "A" else "B") + signature[1:]
        self._assertRefused(
            f"{header}.{payload}.{flipped}", VerificationFailureReason.INVALID_SIGNATURE
        )
        widened = _b64(
            json.dumps(
                {**_decodeSegment(payload), "actions": sorted(REUSABLE_ACTIONS)},
                sort_keys=True,
                separators=(",", ":"),
            ).encode("utf-8")
        )
        self._assertRefused(
            f"{header}.{widened}.{signature}", VerificationFailureReason.INVALID_SIGNATURE
        )
        otherKey = Ed25519PrivateKey.generate()
        self._assertRefused(
            minted.token,
            VerificationFailureReason.UNKNOWN_KEY,
            verification_keys={"x" * 43: otherKey.public_key()},
        )

    def test_aLaunchTokenIsRefusedAndAReusableOneDoesNotLaunch(self) -> None:
        launch = mintJobCapabilityToken(
            signing_key=self.signingKey,
            user_id=_USER_ID,
            cluster_id=_CLUSTER_ID,
            submission_hash=jobSubmissionHashHex(serialized_dag=b"dag"),
            service_principals=[f"service:default-wp@{_ORGANIZATION_ID}-workloads.lumesof.dev"],
            now_unix=_NOW_UNIX,
            issuer=TEST_ISSUER,
        )
        self._assertRefused(launch.token, VerificationFailureReason.INVALID_CLAIMS)
        with self.assertRaises(InvalidCapabilityTokenError) as raised:
            verifyJobCapabilityToken(
                self._mint().token,
                verification_keys=self.keys,
                nowUnix=_NOW_UNIX + 1,
                config=CapabilityTokenVerifierConfig(
                    expected_cluster_id=_CLUSTER_ID, issuer=TEST_ISSUER
                ),
            )
        self.assertEqual(raised.exception.reason, VerificationFailureReason.INVALID_CLAIMS)

    def test_theExactClaimSetIsRequired(self) -> None:
        withSubmission = self._signClaims(
            self._claims(submission_hash=jobSubmissionHashHex(serialized_dag=b"dag"))
        )
        self._assertRefused(withSubmission, VerificationFailureReason.INVALID_CLAIMS)
        withoutActions = self._claims()
        del withoutActions["actions"]
        self._assertRefused(self._signClaims(withoutActions), VerificationFailureReason.INVALID_CLAIMS)
        # The control: the hand-signed baseline itself verifies.
        self.assertEqual(self._verify(self._signClaims(self._claims())).token_id, _TOKEN_ID)

    def test_malformedActionsAreUnverifiableNotMissing(self) -> None:
        cases = {
            "not a list": "jobs.read",
            "empty": [],
            "duplicate": [JOBS_READ, JOBS_READ],
            "the launch action": [JOBS_READ, JOBS_SUBMIT],
            "unknown": [JOBS_READ, "jobs.write"],
            "a non-string": [JOBS_READ, 1],
        }
        for label, actions in cases.items():
            with self.subTest(case=label):
                self._assertRefused(
                    self._signClaims(self._claims(actions=actions)),
                    VerificationFailureReason.INVALID_CLAIMS,
                )

    def test_aRequiredActionOutsideTheReusableSetIsACallerBug(self) -> None:
        minted = self._mint()
        for action in (JOBS_SUBMIT, "jobs.write", ""):
            with self.subTest(action=action):
                with self.assertRaises(ValueError):
                    self._verify(minted.token, required_action=action)
        with self.assertRaises(ValueError):
            self._verify(minted.token, now_unix=float(_NOW_UNIX))
        with self.assertRaises(ValueError):
            self._verify(minted.token, expected_cluster_id=str(_CLUSTER_ID))


    # The issuer (unified design §4.5): configured, never defaulted. --------

    def test_theClusterMinterHasNoIssuerDefault(self) -> None:
        request = {
            "signing_key": self.signingKey,
            "user_id": _USER_ID,
            "cluster_id": _CLUSTER_ID,
            "actions": [JOBS_READ],
            "now_unix": _NOW_UNIX,
            "not_after_unix": _USER_TOKEN_EXP,
        }
        with self.assertRaises(TypeError):
            mintClusterCapabilityToken(**request)

    def test_theClusterVerifierHasNoIssuerDefault(self) -> None:
        minted = self._mint()
        with self.assertRaises(TypeError):
            verifyClusterCapabilityToken(
                minted.token,
                verification_keys=self.keys,
                expected_cluster_id=_CLUSTER_ID,
                required_action=JOBS_READ,
                now_unix=_NOW_UNIX + 1,
            )

    def test_aReusableTokenWithAForeignIssIsRefused(self) -> None:
        foreign = self._mint(issuer=_FOREIGN_ISSUER)
        self._assertRefused(foreign.token, VerificationFailureReason.INVALID_CLAIMS)

    def test_aVerifierExpectingAnotherIssuerRefusesTheToken(self) -> None:
        minted = self._mint()
        self._assertRefused(
            minted.token, VerificationFailureReason.INVALID_CLAIMS, issuer=_FOREIGN_ISSUER
        )


if __name__ == "__main__":
    unittest.main()
