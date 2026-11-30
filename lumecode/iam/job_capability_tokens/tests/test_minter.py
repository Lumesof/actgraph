from __future__ import annotations

import base64
from datetime import timedelta
import json
import logging
import unittest
import uuid

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

from lumecode.iam.job_capability_tokens.contract import (
    JOB_CAPABILITY_TOKEN_TYPE,
    MAX_TOKEN_LIFETIME_SECONDS,
    jobSubmissionHashHex,
    securityControllerPrincipal,
)
from lumecode.iam.job_capability_tokens.minter import mintJobCapabilityToken
from lumecode.iam.common.testing.token_env_fixture import TEST_ISSUER

_CLUSTER_ID = uuid.UUID("0d1f9a1c-3a24-4f4c-9a1b-5c7a2b4d6e8f")
_ORGANIZATION_ID = uuid.UUID("8ac4df1e-6977-40b8-8ff0-cc9e8f413b53")
_USER_ID = uuid.UUID("e7b43f3e-bb4d-4c9f-8965-72af781334ad")
_DAG_BYTES = b"\x0a\x07trainer\x12\x08reporter"
_SUBMISSION_HASH = jobSubmissionHashHex(serialized_dag=_DAG_BYTES)
_TOKEN_ID = uuid.UUID("374de926-cb35-4ba1-94db-ec50f1be7c7d")
_NOW_UNIX = 1_800_000_000
_PRINCIPAL = f"service:trainer@{_ORGANIZATION_ID}-workloads.lumesof.dev"
_OTHER_PRINCIPAL = f"service:reporter@{_ORGANIZATION_ID}-workloads.lumesof.dev"


class JobCapabilityTokenMinterTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        logging.basicConfig(level=logging.INFO)

    def setUp(self) -> None:
        self._signingKey = Ed25519PrivateKey.generate()

    def test_theIssuerHasNoDefault(self) -> None:
        # Unified design §4.5: the issuer is configured, never defaulted.
        with self.assertRaises(TypeError):
            mintJobCapabilityToken(
                signing_key=self._signingKey,
                user_id=_USER_ID,
                cluster_id=_CLUSTER_ID,
                submission_hash=_SUBMISSION_HASH,
                service_principals=(_PRINCIPAL,),
                now_unix=_NOW_UNIX,
            )

    def test_mintedTokenCarriesTheExactHeaderAndClaims(self) -> None:
        minted = self._mint()

        headerSegment, payloadSegment, signatureSegment = minted.token.split(".")
        header = _decodeSegment(headerSegment)
        claims = _decodeSegment(payloadSegment)

        self.assertEqual(set(header), {"alg", "typ", "kid"})
        self.assertEqual(header["alg"], "EdDSA")
        self.assertEqual(header["typ"], JOB_CAPABILITY_TOKEN_TYPE)
        self.assertEqual(len(header["kid"]), 43)
        self.assertEqual(
            claims,
            {
                "iss": TEST_ISSUER,
                "aud": securityControllerPrincipal(_CLUSTER_ID),
                "sub": f"user:{_USER_ID}",
                "cluster_id": str(_CLUSTER_ID),
                "submission_hash": _SUBMISSION_HASH,
                "service_principals": [_PRINCIPAL, _OTHER_PRINCIPAL],
                "actions": ["jobs.submit"],
                "iat": _NOW_UNIX,
                "exp": _NOW_UNIX + 900,
                "jti": str(_TOKEN_ID),
            },
        )
        self.assertEqual(minted.token_id, _TOKEN_ID)
        self.assertEqual(minted.issued_at_unix, _NOW_UNIX)
        self.assertEqual(minted.expires_at_unix, _NOW_UNIX + 900)

    def test_signatureIsOverTheSigningInputWithTheSigningKey(self) -> None:
        minted = self._mint()
        headerSegment, payloadSegment, signatureSegment = minted.token.split(".")

        self._signingKey.public_key().verify(
            _decodeRaw(signatureSegment),
            f"{headerSegment}.{payloadSegment}".encode("ascii"),
        )

    def test_segmentsAreCanonicalCompactJson(self) -> None:
        minted = self._mint()
        headerSegment, payloadSegment, _ = minted.token.split(".")

        for segment in (headerSegment, payloadSegment):
            raw = _decodeRaw(segment).decode("utf-8")
            self.assertNotIn(" ", raw)
            parsed = json.loads(raw)
            self.assertEqual(
                raw,
                json.dumps(parsed, sort_keys=True, separators=(",", ":")),
            )

    def test_audienceIsDerivedFromTheClusterIdClaim(self) -> None:
        otherCluster = uuid.UUID("4d2a5f8b-1c3e-4a6d-8b9f-0e1d2c3b4a59")
        claims = _decodeSegment(self._mint(cluster_id=otherCluster).token.split(".")[1])

        self.assertEqual(claims["cluster_id"], str(otherCluster))
        self.assertEqual(claims["aud"], securityControllerPrincipal(otherCluster))
        self.assertNotEqual(claims["aud"], securityControllerPrincipal(_CLUSTER_ID))

    def test_defaultTokenIdIsRandomAndReported(self) -> None:
        first = self._mint(token_id=None)
        second = self._mint(token_id=None)

        self.assertNotEqual(first.token_id, second.token_id)
        self.assertEqual(
            _decodeSegment(first.token.split(".")[1])["jti"], str(first.token_id)
        )

    def test_zeroOrNegativeLifetimeIsRejected(self) -> None:
        for lifetime in (timedelta(0), timedelta(seconds=-1)):
            with self.subTest(lifetime=lifetime):
                with self.assertRaises(ValueError):
                    self._mint(lifetime=lifetime)

    def test_lifetimeOverOneHourIsRejected(self) -> None:
        with self.assertRaises(ValueError):
            self._mint(lifetime=timedelta(seconds=MAX_TOKEN_LIFETIME_SECONDS + 1))

        atTheLimit = self._mint(lifetime=timedelta(seconds=MAX_TOKEN_LIFETIME_SECONDS))
        self.assertEqual(
            atTheLimit.expires_at_unix, _NOW_UNIX + MAX_TOKEN_LIFETIME_SECONDS
        )

    def test_fractionalLifetimeIsRejected(self) -> None:
        with self.assertRaises(ValueError):
            self._mint(lifetime=timedelta(milliseconds=1500))

    def test_emptyServicePrincipalsIsRejected(self) -> None:
        with self.assertRaises(ValueError):
            self._mint(service_principals=())

    def test_duplicateServicePrincipalIsRejected(self) -> None:
        with self.assertRaises(ValueError):
            self._mint(service_principals=(_PRINCIPAL, _PRINCIPAL))

    def test_malformedServicePrincipalIsRejected(self) -> None:
        for principal in (
            "trainer",
            f"user:{_USER_ID}",
            f"service:trainer@{_ORGANIZATION_ID}-workloads.lumesof.com",
            f"service:Trainer@{_ORGANIZATION_ID}-workloads.lumesof.dev",
            f"service:trainer@{_ORGANIZATION_ID}-groups.lumesof.dev",
        ):
            with self.subTest(principal=principal):
                with self.assertRaises(ValueError):
                    self._mint(service_principals=(principal,))

    def test_identityUuidEntriesAreCarriedVerbatim(self) -> None:
        # Unified design §4.2: `service:<identity UUID>`, the form a
        # WORKLOAD's `sub` uses, in the same JSON array of strings.
        entries = [f"service:{uuid.uuid4()}", f"service:{uuid.uuid4()}"]
        minted = self._mint(service_principals=entries)
        claims = _decodeSegment(minted.token.split(".")[1])
        self.assertEqual(claims["service_principals"], entries)

    def test_aMixOfReadableAndIdentityUuidEntriesIsRejected(self) -> None:
        with self.assertRaises(ValueError):
            self._mint(service_principals=(_PRINCIPAL, f"service:{uuid.uuid4()}"))

    def test_aStringOfPrincipalsIsNotASequenceOfPrincipals(self) -> None:
        with self.assertRaises(ValueError):
            self._mint(service_principals=_PRINCIPAL)

    def test_nonUuidIdentifiersAreRejected(self) -> None:
        for override in (
            {"user_id": str(_USER_ID)},
            {"cluster_id": str(_CLUSTER_ID)},
            {"token_id": str(_TOKEN_ID)},
        ):
            with self.subTest(override=override):
                with self.assertRaises(ValueError):
                    self._mint(**override)

    def test_aGraphHashThatIsNotLowercaseSha256HexIsRejected(self) -> None:
        for submissionHash in (
            "",
            _SUBMISSION_HASH.upper(),
            _SUBMISSION_HASH[:-1],
            f"{_SUBMISSION_HASH}0",
            f"sha256:{_SUBMISSION_HASH}",
            _SUBMISSION_HASH.replace(_SUBMISSION_HASH[0], "z", 1),
            bytes.fromhex(_SUBMISSION_HASH),
        ):
            with self.subTest(submission_hash=submissionHash):
                with self.assertRaises(ValueError):
                    self._mint(submission_hash=submissionHash)

    def test_nonIntegerNowAndEmptyIssuerAreRejected(self) -> None:
        with self.assertRaises(ValueError):
            self._mint(now_unix=True)
        with self.assertRaises(ValueError):
            self._mint(now_unix=float(_NOW_UNIX))
        with self.assertRaises(ValueError):
            self._mint(issuer="")

    def test_nonEd25519SigningKeyIsRejected(self) -> None:
        with self.assertRaises(ValueError):
            self._mint(signing_key=self._signingKey.public_key())

    def _mint(self, **overrides):
        arguments = {
            "signing_key": self._signingKey,
            "user_id": _USER_ID,
            "cluster_id": _CLUSTER_ID,
            "submission_hash": _SUBMISSION_HASH,
            "service_principals": (_PRINCIPAL, _OTHER_PRINCIPAL),
            "now_unix": _NOW_UNIX,
            "token_id": _TOKEN_ID,
            "issuer": TEST_ISSUER,
        }
        arguments.update(overrides)
        return mintJobCapabilityToken(**arguments)


def _decodeRaw(segment: str) -> bytes:
    return base64.urlsafe_b64decode(f"{segment}{'=' * (-len(segment) % 4)}")


def _decodeSegment(segment: str) -> dict:
    return json.loads(_decodeRaw(segment).decode("utf-8"))


if __name__ == "__main__":
    unittest.main()
