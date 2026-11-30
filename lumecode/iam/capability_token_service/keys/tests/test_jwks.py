"""The CTS JWK shape, and the cluster end of it.

Keys are real `cryptography` Ed25519 keys. The round-trip test loads a rendered
JWKS through the CTS client's `parseVerificationKeys`, the reader the Security
Controller's key cache is fed by when it discovers the keys through the CTS
client (CTS design §9).
"""

from __future__ import annotations

import json
import logging
import unittest

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

from lumecode.iam.capability_token_service.api.contract import parseVerificationKeys
from lumecode.iam.capability_token_service.keys.jwks import (
    CapabilityPublicJwk,
    createCapabilityPublicJwk,
    parseCapabilityJwks,
    parseCapabilityPublicJwk,
    renderCapabilityJwks,
)
from lumecode.iam.common.jose_codec import encodeBase64url


def _newJwk() -> CapabilityPublicJwk:
    return createCapabilityPublicJwk(Ed25519PrivateKey.generate().public_key())


class CapabilityJwksTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        logging.basicConfig(level=logging.INFO)

    def test_createdJwkRoundTripsThroughParse(self) -> None:
        privateKey = Ed25519PrivateKey.generate()
        jwk = createCapabilityPublicJwk(privateKey.public_key())

        self.assertEqual(
            jwk.publicX, encodeBase64url(privateKey.public_key().public_bytes_raw())
        )
        self.assertEqual(len(jwk.keyId), 43)
        self.assertEqual(
            jwk.toDictionary(),
            {
                "alg": "EdDSA",
                "crv": "Ed25519",
                "kid": jwk.keyId,
                "kty": "OKP",
                "use": "sig",
                "x": jwk.publicX,
            },
        )
        self.assertEqual(parseCapabilityPublicJwk(jwk.toDictionary()), jwk)
        self.assertEqual(parseCapabilityJwks(renderCapabilityJwks([jwk])), [jwk])

    def test_wrongMemberSetsAndValuesAreRefused(self) -> None:
        good = _newJwk().toDictionary()
        cases = {
            "key_version": {**good, "key_version": "1"},
            "missing use": {k: v for k, v in good.items() if k != "use"},
            "missing alg": {k: v for k, v in good.items() if k != "alg"},
            "extra kid-like": {**good, "kid2": good["kid"]},
            "alg": {**good, "alg": "ES256"},
            "crv": {**good, "crv": "X25519"},
            "kty": {**good, "kty": "EC"},
            "use": {**good, "use": "enc"},
            "non-string x": {**good, "x": 1},
            "non-string kid": {**good, "kid": None},
            "non-string alg": {**good, "alg": ["EdDSA"]},
        }
        for label, raw in cases.items():
            with self.subTest(label):
                with self.assertRaises(ValueError):
                    parseCapabilityPublicJwk(raw)
        with self.assertRaises(ValueError):
            parseCapabilityPublicJwk(["not", "a", "mapping"])  # type: ignore[arg-type]

    def test_badKeyMaterialIsRefused(self) -> None:
        good = _newJwk()
        other = _newJwk()
        thirtyOneBytes = encodeBase64url(bytes(range(31)))
        cases = {
            # Padding is not canonical base64url.
            "padded x": {**good.toDictionary(), "x": f"{good.publicX}="},
            # Standard alphabet is not base64url.
            "standard alphabet": {
                **good.toDictionary(),
                "x": good.publicX.replace("-", "+").replace("_", "/") + "+",
            },
            # A spelling that decodes but does not re-encode to itself.
            "non-canonical x": {
                **good.toDictionary(),
                "x": _nonCanonical(good.publicX),
            },
            "31-byte x": {**good.toDictionary(), "x": thirtyOneBytes},
            "kid not the thumbprint": {**good.toDictionary(), "kid": other.keyId},
        }
        for label, raw in cases.items():
            with self.subTest(label):
                with self.assertRaises(ValueError):
                    parseCapabilityPublicJwk(raw)

    def test_jwksDocumentShapeIsStrict(self) -> None:
        jwk = _newJwk()
        entry = json.dumps(jwk.toDictionary())
        cases = {
            "repeated kid": f'{{"keys":[{entry},{entry}]}}',
            "duplicate member": (
                f'{{"keys":[{entry[:-1]},"use":"sig"}}]}}'
            ),
            "duplicate keys member": f'{{"keys":[],"keys":[{entry}]}}',
            "NaN": f'{{"keys":[{entry}],"n":NaN}}',
            "NaN entry": '{"keys":[NaN]}',
            "extra top-level member": f'{{"keys":[{entry}],"extra":1}}',
            "keys not a list": f'{{"keys":{entry}}}',
            "top level a list": f"[{entry}]",
            "entry not an object": '{"keys":["x"]}',
            "not JSON": "{",
        }
        for label, raw in cases.items():
            with self.subTest(label):
                with self.assertRaises(ValueError):
                    parseCapabilityJwks(raw)
        self.assertEqual(parseCapabilityJwks('{"keys":[]}'), [])

    def test_renderIsSortedCompactAndCarriesNoKeyVersion(self) -> None:
        jwks = [_newJwk() for _ in range(4)]

        rendered = renderCapabilityJwks(jwks)

        self.assertNotIn(" ", rendered)
        self.assertNotIn("key_version", rendered)
        document = json.loads(rendered)
        self.assertEqual(
            [entry["kid"] for entry in document["keys"]],
            sorted(jwk.keyId for jwk in jwks),
        )
        self.assertEqual(
            rendered,
            json.dumps(document, sort_keys=True, separators=(",", ":")),
        )
        for entry in document["keys"]:
            self.assertEqual(
                set(entry), {"alg", "crv", "kid", "kty", "use", "x"}
            )
        # Order of the input does not matter.
        self.assertEqual(renderCapabilityJwks(list(reversed(jwks))), rendered)

    def test_renderedJwksLoadsThroughTheCtsClientReader(self) -> None:
        # `parseVerificationKeys` is what the CTS client hands the Security
        # Controller's key cache: the cluster end of this JWKS.
        privateKeys = [Ed25519PrivateKey.generate() for _ in range(3)]
        jwks = [createCapabilityPublicJwk(key.public_key()) for key in privateKeys]

        loaded = parseVerificationKeys(renderCapabilityJwks(jwks))

        self.assertEqual(set(loaded), {jwk.keyId for jwk in jwks})
        message = b"capability token signing input"
        for privateKey, jwk in zip(privateKeys, jwks):
            # The key the cluster resolves for `kid` verifies what the matching
            # private key signs.
            loaded[jwk.keyId].verify(privateKey.sign(message), message)
            self.assertEqual(
                loaded[jwk.keyId].public_bytes_raw(),
                privateKey.public_key().public_bytes_raw(),
            )


def _nonCanonical(publicX: str) -> str:
    """`publicX` with the unused low bits of its last character set.

    32 bytes is 43 base64url characters whose last carries 2 unused bits, so
    flipping one gives a string that decodes to the same bytes but is not the
    canonical spelling.
    """
    alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_"
    lastIndex = alphabet.index(publicX[-1])
    return publicX[:-1] + alphabet[lastIndex ^ 1]


if __name__ == "__main__":
    unittest.main()
