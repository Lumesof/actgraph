"""The trust-anchor PEM format, read and written by one module (tokens §7)."""

from __future__ import annotations

import logging
import unittest

from cryptography.hazmat.primitives.asymmetric import ec, rsa
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from cryptography.hazmat.primitives.serialization import (
    Encoding,
    NoEncryption,
    PrivateFormat,
    PublicFormat,
)

from lumecode.iam.service_identity_tokens.anchors import (
    parsePemPublicKeys,
    renderPemPublicKeys,
)

# RFC 8410 §10.1's example Ed25519 public key: a literal PEM block of the exact
# shape the Security Controller's trust fixtures write
# (`issuerPublicKey.public_bytes(Encoding.PEM, SubjectPublicKeyInfo)` in
# `security_controller/tests/token_exchange_test.py::writeTrustDir`).
_RFC8410_PUBLIC_KEY_PEM = (
    "-----BEGIN PUBLIC KEY-----\n"
    "MCowBQYDK2VwAyEAGb9ECWmEzf6FQbrBZ9w7lshQhqowtrbLDFw4rXAxZuE=\n"
    "-----END PUBLIC KEY-----\n"
)
_RFC8410_PUBLIC_KEY_RAW = bytes.fromhex(
    "19bf44096984cdfe8541bac167dc3b96c85086aa30b6b6cb0c5c38ad703166e1"
)


def _raw(key) -> bytes:
    return key.public_bytes_raw()


def _spkiPem(publicKey) -> str:
    return publicKey.public_bytes(
        Encoding.PEM, PublicFormat.SubjectPublicKeyInfo
    ).decode("ascii")


class AnchorsTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        logging.basicConfig(level=logging.INFO)

    def test_renderThenParseRoundTripsInOrder(self) -> None:
        keys = [Ed25519PrivateKey.generate().public_key() for _ in range(3)]

        rendered = renderPemPublicKeys(keys)

        self.assertTrue(rendered.endswith("-----END PUBLIC KEY-----\n"))
        self.assertEqual(rendered.count("-----BEGIN PUBLIC KEY-----"), 3)
        self.assertEqual(
            [_raw(key) for key in parsePemPublicKeys(rendered)],
            [_raw(key) for key in keys],
        )

    def test_aSingleKeyRendersAsCryptographyWritesIt(self) -> None:
        key = Ed25519PrivateKey.generate().public_key()

        self.assertEqual(renderPemPublicKeys([key]), _spkiPem(key))

    def test_duplicatesAreKept(self) -> None:
        key = Ed25519PrivateKey.generate().public_key()

        parsed = parsePemPublicKeys(renderPemPublicKeys([key, key]))

        self.assertEqual([_raw(entry) for entry in parsed], [_raw(key)] * 2)

    def test_theSecurityControllerFixtureShapeParses(self) -> None:
        (parsed,) = parsePemPublicKeys(_RFC8410_PUBLIC_KEY_PEM)

        self.assertEqual(_raw(parsed), _RFC8410_PUBLIC_KEY_RAW)
        self.assertEqual(renderPemPublicKeys([parsed]), _RFC8410_PUBLIC_KEY_PEM)

    def test_textOutsideTheBlocksIsIgnored(self) -> None:
        second = Ed25519PrivateKey.generate().public_key()
        text = (
            "# prepublished for the 2026-10 rotation\n"
            f"{_RFC8410_PUBLIC_KEY_PEM}\n\n"
            f"retiring:\n{_spkiPem(second)}trailing"
        )

        parsed = parsePemPublicKeys(text)

        self.assertEqual(
            [_raw(key) for key in parsed], [_RFC8410_PUBLIC_KEY_RAW, _raw(second)]
        )

    def test_noBlockIsAnEmptySet(self) -> None:
        self.assertEqual(parsePemPublicKeys(""), ())
        self.assertEqual(parsePemPublicKeys("no keys here\n"), ())
        self.assertEqual(renderPemPublicKeys([]), "")

    def test_aBlockWithNoEndIsRefused(self) -> None:
        truncated = _RFC8410_PUBLIC_KEY_PEM.replace("-----END PUBLIC KEY-----\n", "")

        with self.assertRaisesRegex(ValueError, "END PUBLIC KEY"):
            parsePemPublicKeys(_RFC8410_PUBLIC_KEY_PEM + truncated)

    def test_aMalformedBlockIsRefused(self) -> None:
        corrupted = _RFC8410_PUBLIC_KEY_PEM.replace("MCowBQYDK2Vw", "MCowBQYDK2Vx")

        with self.assertRaisesRegex(ValueError, "not a readable public key"):
            parsePemPublicKeys(corrupted)
        with self.assertRaisesRegex(ValueError, "not a readable public key"):
            parsePemPublicKeys(
                "-----BEGIN PUBLIC KEY-----\nnot base64!\n-----END PUBLIC KEY-----\n"
            )

    def test_aNonEd25519KeyIsRefused(self) -> None:
        for name, publicKey in (
            ("rsa", rsa.generate_private_key(65537, 2048).public_key()),
            ("ec", ec.generate_private_key(ec.SECP256R1()).public_key()),
        ):
            with self.subTest(name=name):
                with self.assertRaisesRegex(ValueError, "Ed25519"):
                    parsePemPublicKeys(
                        _RFC8410_PUBLIC_KEY_PEM + _spkiPem(publicKey)
                    )
                with self.assertRaisesRegex(ValueError, "Ed25519"):
                    renderPemPublicKeys([publicKey])

    def test_aPrivateKeyBlockIsNotAnAnchor(self) -> None:
        privatePem = (
            Ed25519PrivateKey.generate()
            .private_bytes(Encoding.PEM, PrivateFormat.PKCS8, NoEncryption())
            .decode("ascii")
        )

        self.assertEqual(parsePemPublicKeys(privatePem), ())

    def test_renderRefusesAStringInsteadOfASequence(self) -> None:
        with self.assertRaises(ValueError):
            renderPemPublicKeys(_RFC8410_PUBLIC_KEY_PEM)  # type: ignore[arg-type]


if __name__ == "__main__":
    unittest.main()
