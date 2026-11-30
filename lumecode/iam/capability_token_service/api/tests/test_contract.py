"""Tests for the CTS API contract: the §8 bodies and the JWKS reader.

The JWKS fixtures are rendered by `keys/jwks.py` from real Ed25519 keys, the
same renderer `auth-cts` publishes with, so a drift between the two fails here.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import json
import logging
import unittest
import uuid

from cryptography.hazmat.primitives.asymmetric.ed25519 import (
    Ed25519PrivateKey,
    Ed25519PublicKey,
)

from lumecode.iam.capability_token_service.api.contract import (
    HEALTH_PATH,
    JWKS_PATH,
    MINT_PATH,
    MintJobCapabilityTokenRequest,
    MintedJobCapabilityToken,
    parseJsonObject,
    parseMintedJobCapabilityToken,
    parseVerificationKeys,
)
from lumecode.iam.capability_token_service.keys.jwks import (
    createCapabilityPublicJwk,
    renderCapabilityJwks,
)

_CLUSTER_ID = uuid.UUID("0d1f9a1c-3a24-4f4c-9a1b-5c7a2b4d6e8f")
_TOKEN_ID = uuid.UUID("374de926-cb35-4ba1-94db-ec50f1be7c7d")
_ORGANIZATION_ID = uuid.UUID("8ac4df1e-6977-40b8-8ff0-cc9e8f413b53")
_PRINCIPAL = f"service:default-wp@{_ORGANIZATION_ID}-workloads.lumesof.dev"
_SUBMISSION_HASH = "ab" * 32


def _mintBody(**overrides: object) -> dict[str, object]:
    body: dict[str, object] = {
        "token": "header.payload.signature",
        "token_id": str(_TOKEN_ID),
        "expires_at": "2026-10-08T12:15:00+00:00",
    }
    body.update(overrides)
    return body


class ContractTest(unittest.TestCase):
    def test_routePathsAreTheDesignRoutes(self) -> None:
        self.assertEqual(MINT_PATH, "/v1/job-capability-tokens")
        self.assertEqual(JWKS_PATH, "/v1/jwks")
        self.assertEqual(HEALTH_PATH, "/health")

    def test_requestToJsonIsTheSection8Body(self) -> None:
        request = MintJobCapabilityTokenRequest(
            cluster_id=_CLUSTER_ID,
            submission_hash=_SUBMISSION_HASH,
            service_principals=(_PRINCIPAL,),
        )
        body = request.toJson()
        self.assertEqual(
            body,
            {
                "cluster_id": str(_CLUSTER_ID),
                "submission_hash": _SUBMISSION_HASH,
                "service_principals": [_PRINCIPAL],
            },
        )
        # It is what goes on the wire: JSON-serialisable as is.
        self.assertEqual(json.loads(json.dumps(body)), body)

    def test_parseMintedAcceptsTheSection8Body(self) -> None:
        minted = parseMintedJobCapabilityToken(_mintBody())
        self.assertEqual(
            minted,
            MintedJobCapabilityToken(
                token="header.payload.signature",
                token_id=_TOKEN_ID,
                expires_at=datetime(2026, 10, 8, 12, 15, tzinfo=timezone.utc),
            ),
        )
        self.assertIsInstance(minted.token_id, uuid.UUID)
        self.assertEqual(minted.expires_at.utcoffset(), timedelta(0))
        self.assertNotIn("header.payload.signature", repr(minted))

    def test_parseMintedRefusesAMissingKey(self) -> None:
        for missing in ("token", "token_id", "expires_at"):
            body = _mintBody()
            del body[missing]
            with self.subTest(missing=missing):
                with self.assertRaises(ValueError):
                    parseMintedJobCapabilityToken(body)

    def test_parseMintedRefusesAnExtraKey(self) -> None:
        with self.assertRaises(ValueError):
            parseMintedJobCapabilityToken(_mintBody(issued_at="x"))

    def test_parseMintedRefusesANaiveTimestamp(self) -> None:
        with self.assertRaisesRegex(ValueError, "offset"):
            parseMintedJobCapabilityToken(
                _mintBody(expires_at="2026-10-08T12:15:00")
            )

    def test_parseMintedRefusesANonUuidTokenId(self) -> None:
        for tokenId in ("not-a-uuid", str(_TOKEN_ID).upper(), _TOKEN_ID.hex, 7):
            with self.subTest(token_id=tokenId):
                with self.assertRaises(ValueError):
                    parseMintedJobCapabilityToken(_mintBody(token_id=tokenId))


class ParseJsonObjectTest(unittest.TestCase):
    def test_returnsTheObject(self) -> None:
        text = json.dumps(_mintBody())
        self.assertEqual(parseJsonObject(text), _mintBody())
        # Composes with the mint reader, as the client uses it.
        self.assertEqual(
            parseMintedJobCapabilityToken(parseJsonObject(text)).token_id, _TOKEN_ID
        )

    def test_refusesARepeatedMember(self) -> None:
        with self.assertRaises(ValueError):
            parseJsonObject('{"token": "a", "token": "b"}')

    def test_refusesJsonConstants(self) -> None:
        for constant in ("NaN", "Infinity", "-Infinity"):
            with self.subTest(constant=constant):
                with self.assertRaises(ValueError):
                    parseJsonObject(f'{{"token": {constant}}}')

    def test_refusesANonObject(self) -> None:
        for text in ("[]", '"token"', "7", "null", "<html>", ""):
            with self.subTest(text=text):
                with self.assertRaises(ValueError):
                    parseJsonObject(text)


class ParseVerificationKeysTest(unittest.TestCase):
    def test_returnsOneKeyPerKid(self) -> None:
        privateKeys = [Ed25519PrivateKey.generate() for _ in range(3)]
        jwks = [createCapabilityPublicJwk(key.public_key()) for key in privateKeys]
        keys = parseVerificationKeys(renderCapabilityJwks(jwks))
        self.assertEqual(set(keys), {jwk.keyId for jwk in jwks})
        for privateKey, jwk in zip(privateKeys, jwks):
            publicKey = keys[jwk.keyId]
            self.assertIsInstance(publicKey, Ed25519PublicKey)
            # The parsed key verifies what the private half signs.
            publicKey.verify(privateKey.sign(b"message"), b"message")

    def test_refusesAKidThatIsNotTheThumbprint(self) -> None:
        good = createCapabilityPublicJwk(Ed25519PrivateKey.generate().public_key())
        other = createCapabilityPublicJwk(Ed25519PrivateKey.generate().public_key())
        entry = good.toDictionary()
        entry["kid"] = other.keyId
        with self.assertRaises(ValueError):
            parseVerificationKeys(json.dumps({"keys": [entry]}))

    def test_refusesADuplicateKid(self) -> None:
        jwk = createCapabilityPublicJwk(Ed25519PrivateKey.generate().public_key())
        raw = json.dumps({"keys": [jwk.toDictionary(), jwk.toDictionary()]})
        with self.assertRaisesRegex(ValueError, "repeats kid"):
            parseVerificationKeys(raw)

    def test_refusesAnEmptySet(self) -> None:
        with self.assertRaisesRegex(ValueError, "no keys"):
            parseVerificationKeys(renderCapabilityJwks([]))

    def test_refusesNonJson(self) -> None:
        with self.assertRaises(ValueError):
            parseVerificationKeys("<html>bad gateway</html>")


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    unittest.main()
