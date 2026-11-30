from __future__ import annotations

from datetime import datetime, timedelta, timezone
import logging
import random
import unittest

from cryptography import x509
from cryptography.exceptions import UnsupportedAlgorithm
from cryptography.hazmat.primitives.asymmetric.ed25519 import (
    Ed25519PrivateKey,
    Ed25519PublicKey,
)
from cryptography.hazmat.primitives.asymmetric.rsa import generate_private_key
from cryptography.hazmat.primitives.hashes import SHA256
from cryptography.hazmat.primitives.serialization import Encoding
from cryptography.x509.oid import ExtensionOID, NameOID

from lumecode.iam.service_identity_tokens.contract import (
    MAX_CLOCK_SKEW_SECONDS,
    InvalidServiceTokenError,
    VerificationFailureReason,
    parseServicePrincipal,
)
from lumecode.iam.service_identity_tokens.delegation import (
    issueDelegationCertificate,
    loadDelegationCertificate,
    parseDelegationCertificate,
)

logger = logging.getLogger(__name__)

_CLUSTER_ID = "0d1f9a1c-3a24-4f4c-9a1b-5c7a2b4d6e8f"
_PRINCIPAL = f"service:security-controller@{_CLUSTER_ID}-cluster.lumesof.dev"
_NOT_BEFORE = datetime(2026, 9, 6, 12, 0, 0, tzinfo=timezone.utc)
_NOW_UNIX = int(_NOT_BEFORE.timestamp())
_LIFETIME = timedelta(hours=72)


def _keyUsage(
    *,
    digital_signature: bool = True,
    content_commitment: bool = False,
    key_encipherment: bool = False,
    data_encipherment: bool = False,
    key_agreement: bool = False,
    key_cert_sign: bool = False,
    crl_sign: bool = False,
    encipher_only: bool = False,
    decipher_only: bool = False,
) -> x509.KeyUsage:
    """The issued `KeyUsage`, with one bit varied per test."""
    return x509.KeyUsage(
        digital_signature=digital_signature,
        content_commitment=content_commitment,
        key_encipherment=key_encipherment,
        data_encipherment=data_encipherment,
        key_agreement=key_agreement,
        key_cert_sign=key_cert_sign,
        crl_sign=crl_sign,
        encipher_only=encipher_only,
        decipher_only=decipher_only,
    )


_LEAF_BASIC_CONSTRAINTS = x509.BasicConstraints(ca=False, path_length=None)
_LEAF_KEY_USAGE = _keyUsage()


def buildCsr(*, private_key: Ed25519PrivateKey, subject_principal: str) -> bytes:
    """The CSR shape `//lumecode/actgraph/security_controller/custody/keys.py`
    produces: empty subject, critical SAN URI, self-signed proof of possession.

    Rebuilt here rather than imported so this library keeps no dependency on
    the Security Controller package.
    """
    return (
        x509.CertificateSigningRequestBuilder()
        .subject_name(x509.Name([]))
        .add_extension(
            x509.SubjectAlternativeName(
                [x509.UniformResourceIdentifier(subject_principal)]
            ),
            critical=True,
        )
        .sign(private_key, None)
        .public_bytes(Encoding.DER)
    )


# --------------------------------------------------------------------- DER

# Two of the tests below need a certificate `cryptography`'s own builder will
# not produce: one with the SAN extension present twice, and one whose SAN
# names an `x400Address`. Both are things a real attacker can put in an `x5c`
# header, and both round-trip DER byte-for-byte, so they get past
# `parseDelegationCertificate`'s byte-identity check and reach the extension
# parse. They are built here out of real DER rather than hard-coded as a hex
# blob, so what makes each one malformed is readable.

_SAN_EXTENSION_OID_DER = bytes.fromhex("0603551d11")


def _derLength(length: int) -> bytes:
    if length < 0x80:
        return bytes([length])
    encoded = length.to_bytes((length.bit_length() + 7) // 8, "big")
    return bytes([0x80 | len(encoded)]) + encoded


def _derTlv(tag: int, content: bytes) -> bytes:
    return bytes([tag]) + _derLength(len(content)) + content


def _readTlv(data: bytes, offset: int) -> tuple[int, int, int, int]:
    """`(tag, start, contentStart, end)` for the element at `offset`."""
    tag = data[offset]
    cursor = offset + 1
    length = data[cursor]
    cursor += 1
    if length & 0x80:
        lengthBytes = length & 0x7F
        length = int.from_bytes(data[cursor : cursor + lengthBytes], "big")
        cursor += lengthBytes
    return tag, offset, cursor, cursor + length


def _derChildren(data: bytes, contentStart: int, end: int) -> list[tuple[int, int, int, int]]:
    children = []
    cursor = contentStart
    while cursor < end:
        element = _readTlv(data, cursor)
        children.append(element)
        cursor = element[3]
    return children


def _spliceDuplicateSanExtension(der: bytes) -> bytes:
    """The same certificate with its SAN extension repeated.

    The Extension element is copied verbatim and the four enclosing lengths --
    the extensions `SEQUENCE`, its `[3]` wrapper, the `TBSCertificate` and the
    outer `Certificate` -- are re-encoded, so the result is well-formed DER that
    re-encodes to itself. The signature no longer covers the new
    `TBSCertificate`, which does not matter: the extension parse this test is
    about happens in `parseDelegationCertificate`, long before any anchor is
    consulted.
    """
    _, _, certificateContent, certificateEnd = _readTlv(der, 0)
    certificateChildren = _derChildren(der, certificateContent, certificateEnd)
    _, tbsStart, tbsContent, tbsEnd = certificateChildren[0]
    signatureSuffix = der[certificateChildren[1][1] : certificateEnd]

    extensionsWrapper = next(
        child for child in _derChildren(der, tbsContent, tbsEnd) if child[0] == 0xA3
    )
    extensionsSequence = _derChildren(
        der, extensionsWrapper[2], extensionsWrapper[3]
    )[0]
    extensions = _derChildren(der, extensionsSequence[2], extensionsSequence[3])
    sanExtension = next(
        extension
        for extension in extensions
        if der[extension[2] : extension[2] + len(_SAN_EXTENSION_OID_DER)]
        == _SAN_EXTENSION_OID_DER
    )

    duplicated = der[extensionsSequence[2] : extensionsSequence[3]] + der[
        sanExtension[1] : sanExtension[3]
    ]
    rebuiltWrapper = _derTlv(0xA3, _derTlv(0x30, duplicated))
    rebuiltTbs = _derTlv(
        0x30,
        der[tbsContent : extensionsWrapper[1]]
        + rebuiltWrapper
        + der[extensionsWrapper[3] : tbsEnd],
    )
    del tbsStart
    return _derTlv(0x30, rebuiltTbs + signatureSuffix)


def _sanWithX400Address(uri: str) -> x509.UnrecognizedExtension:
    """A `GeneralNames` holding a URI and an `x400Address`, as raw bytes.

    `x400Address` is `GeneralName` choice `[3]`, an `ORAddress` SEQUENCE.
    `cryptography` has no representation for it and refuses the whole extension
    set rather than skipping the name, so the URI beside it is never reached.
    Emitted through `UnrecognizedExtension` so the builder writes these bytes
    verbatim under the SAN OID and signs a genuine certificate around them.
    """
    x400Address = _derTlv(0xA3, _derTlv(0x30, b""))
    uniformResourceIdentifier = _derTlv(0x86, uri.encode("ascii"))
    return x509.UnrecognizedExtension(
        ExtensionOID.SUBJECT_ALTERNATIVE_NAME,
        _derTlv(0x30, uniformResourceIdentifier + x400Address),
    )


_ED25519_ALGORITHM_IDENTIFIER = bytes.fromhex("06032b6570")
#: `2b 65 7f` is inside the Ed25519 arc and assigned to nothing, so
#: `cryptography` parses the OID and then has no implementation for it.
_UNKNOWN_ALGORITHM_IDENTIFIER = bytes.fromhex("06032b657f")


def _withVersionByte(der: bytes, version: int) -> bytes:
    """The certificate with its `[0] version` INTEGER set to `version`.

    `A0 03 02 01 02` is the explicit `[0]` tag wrapping `INTEGER 2` (v3), and it
    is the first such sequence in a certificate. Only the value byte moves, so
    every length in the encoding stays correct and the mutation is exactly the
    one field.
    """
    marker = bytes.fromhex("a003020102")
    index = der.index(marker)
    return der[: index + 4] + bytes([version]) + der[index + 5 :]


def _withUnknownSubjectKeyAlgorithm(der: bytes) -> bytes:
    """The certificate with its *subject public key* OID made unknown.

    The Ed25519 algorithm identifier appears three times: `tbsCertificate
    .signature`, the subject public key info, and the outer `signatureAlgorithm`.
    The second is the one this rewrites, so `signature_algorithm_oid` still
    reads as Ed25519 and the certificate gets all the way to `public_key()`.
    """
    first = der.index(_ED25519_ALGORITHM_IDENTIFIER)
    second = der.index(_ED25519_ALGORITHM_IDENTIFIER, first + 1)
    return (
        der[:second]
        + _UNKNOWN_ALGORITHM_IDENTIFIER
        + der[second + len(_ED25519_ALGORITHM_IDENTIFIER) :]
    )


class DelegationCertificateTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        logging.basicConfig(level=logging.INFO)

    def setUp(self) -> None:
        self._issuerKey = Ed25519PrivateKey.generate()
        self._anchors = (self._issuerKey.public_key(),)
        self._subjectKey = Ed25519PrivateKey.generate()
        self._csrDer = buildCsr(
            private_key=self._subjectKey, subject_principal=_PRINCIPAL
        )
        self._der = self._issue()

    def test_issuedCertificateCarriesThePinnedProfile(self) -> None:
        certificate = x509.load_der_x509_certificate(self._der)

        self.assertEqual(certificate.subject, x509.Name([]))
        self.assertEqual(
            certificate.issuer.get_attributes_for_oid(NameOID.COMMON_NAME)[0].value,
            "test-service-identity-manager",
        )
        sanExtension = certificate.extensions.get_extension_for_class(
            x509.SubjectAlternativeName
        )
        self.assertTrue(sanExtension.critical)
        self.assertEqual(
            sanExtension.value.get_values_for_type(x509.UniformResourceIdentifier),
            [_PRINCIPAL],
        )
        basicConstraints = certificate.extensions.get_extension_for_class(
            x509.BasicConstraints
        )
        self.assertTrue(basicConstraints.critical)
        self.assertFalse(basicConstraints.value.ca)
        keyUsage = certificate.extensions.get_extension_for_class(x509.KeyUsage)
        self.assertTrue(keyUsage.critical)
        self.assertTrue(keyUsage.value.digital_signature)
        self.assertFalse(keyUsage.value.key_cert_sign)
        self.assertEqual(
            certificate.public_key().public_bytes_raw(),
            self._subjectKey.public_key().public_bytes_raw(),
        )
        self.assertEqual(certificate.serial_number, 7)
        self._issuerKey.public_key().verify(
            certificate.signature, certificate.tbs_certificate_bytes
        )

    def test_loadDelegationCertificateReturnsTheIssuedFacts(self) -> None:
        certificate = self._load()

        self.assertEqual(certificate.principal, parseServicePrincipal(_PRINCIPAL))
        self.assertEqual(
            certificate.publicKey.public_bytes_raw(),
            self._subjectKey.public_key().public_bytes_raw(),
        )
        self.assertEqual(certificate.serialNumber, 7)
        self.assertEqual(certificate.notBeforeUnix, _NOW_UNIX)
        self.assertEqual(
            certificate.notAfterUnix, _NOW_UNIX + int(_LIFETIME.total_seconds())
        )
        self.assertEqual(certificate.der, self._der)
        self.assertEqual(len(certificate.keyId), 43)

    def test_certificateFromAnUnknownIssuerIsUnknownKey(self) -> None:
        otherAnchor = Ed25519PrivateKey.generate().public_key()

        self._assertInvalid(
            trust_anchors=(otherAnchor,),
            reason=VerificationFailureReason.UNKNOWN_KEY,
        )
        self._assertInvalid(
            trust_anchors=(),
            reason=VerificationFailureReason.UNKNOWN_KEY,
        )

    def test_multipleAnchorsAcceptTheMatchingOne(self) -> None:
        otherAnchor = Ed25519PrivateKey.generate().public_key()

        certificate = self._load(
            trust_anchors=(otherAnchor, self._issuerKey.public_key())
        )

        self.assertEqual(certificate.serialNumber, 7)

    def test_tamperedCertificateBytesFailAnchorVerification(self) -> None:
        tampered = bytearray(self._der)
        tampered[-1] ^= 0x01

        self._assertInvalid(
            der=bytes(tampered),
            reason=VerificationFailureReason.UNKNOWN_KEY,
        )

    def test_expiredAndNotYetValidCertificatesFail(self) -> None:
        notAfterUnix = _NOW_UNIX + int(_LIFETIME.total_seconds())
        for nowUnix in (
            _NOW_UNIX - MAX_CLOCK_SKEW_SECONDS - 1,
            notAfterUnix + MAX_CLOCK_SKEW_SECONDS + 1,
        ):
            with self.subTest(nowUnix=nowUnix):
                self._assertInvalid(
                    nowUnix=nowUnix,
                    reason=VerificationFailureReason.INVALID_TIME,
                )

    def test_clockSkewBoundariesAreAccepted(self) -> None:
        notAfterUnix = _NOW_UNIX + int(_LIFETIME.total_seconds())
        for nowUnix in (
            _NOW_UNIX - MAX_CLOCK_SKEW_SECONDS,
            notAfterUnix + MAX_CLOCK_SKEW_SECONDS,
        ):
            with self.subTest(nowUnix=nowUnix):
                self.assertEqual(self._load(nowUnix=nowUnix).serialNumber, 7)

    def test_bytesThatAreNotACertificateFail(self) -> None:
        for der in (b"", b"not-a-certificate", self._csrDer):
            with self.subTest(der=der[:16]):
                self._assertInvalid(
                    der=der,
                    reason=VerificationFailureReason.INVALID_HEADER,
                )

    def test_certificateWithoutAServicePrincipalSanFails(self) -> None:
        invalidSans = (
            x509.SubjectAlternativeName([]),
            x509.SubjectAlternativeName(
                [
                    x509.UniformResourceIdentifier(_PRINCIPAL),
                    x509.UniformResourceIdentifier(
                        f"service:flow-server@{_CLUSTER_ID}-cluster.lumesof.dev"
                    ),
                ]
            ),
            x509.SubjectAlternativeName([x509.DNSName("example.test")]),
            x509.SubjectAlternativeName(
                [x509.UniformResourceIdentifier("user:someone@example.test")]
            ),
            x509.SubjectAlternativeName(
                [
                    x509.UniformResourceIdentifier(_PRINCIPAL),
                    x509.DNSName("example.test"),
                ]
            ),
        )
        for san in invalidSans:
            with self.subTest(san=san):
                self._assertInvalid(
                    der=self._issueWithSan(san),
                    reason=VerificationFailureReason.INVALID_HEADER,
                )

    def test_certificateWithoutAnySanFails(self) -> None:
        der = (
            x509.CertificateBuilder()
            .subject_name(x509.Name([]))
            .issuer_name(
                x509.Name(
                    [x509.NameAttribute(NameOID.COMMON_NAME, "test-sim")]
                )
            )
            .public_key(self._subjectKey.public_key())
            .serial_number(11)
            .not_valid_before(_NOT_BEFORE)
            .not_valid_after(_NOT_BEFORE + _LIFETIME)
            .sign(self._issuerKey, None)
            .public_bytes(Encoding.DER)
        )

        self._assertInvalid(der=der, reason=VerificationFailureReason.INVALID_HEADER)

    def test_nonEd25519SubjectKeyIsRejected(self) -> None:
        rsaKey = generate_private_key(public_exponent=65537, key_size=2048)
        der = (
            x509.CertificateBuilder()
            .subject_name(x509.Name([]))
            .issuer_name(
                x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "test-sim")])
            )
            .add_extension(
                x509.SubjectAlternativeName(
                    [x509.UniformResourceIdentifier(_PRINCIPAL)]
                ),
                critical=True,
            )
            .public_key(rsaKey.public_key())
            .serial_number(12)
            .not_valid_before(_NOT_BEFORE)
            .not_valid_after(_NOT_BEFORE + _LIFETIME)
            .sign(self._issuerKey, None)
            .public_bytes(Encoding.DER)
        )

        self._assertInvalid(der=der, reason=VerificationFailureReason.INVALID_HEADER)

    def test_nonEd25519IssuerSignatureIsRejected(self) -> None:
        rsaIssuer = generate_private_key(public_exponent=65537, key_size=2048)
        der = (
            x509.CertificateBuilder()
            .subject_name(x509.Name([]))
            .issuer_name(
                x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "test-sim")])
            )
            .add_extension(
                x509.SubjectAlternativeName(
                    [x509.UniformResourceIdentifier(_PRINCIPAL)]
                ),
                critical=True,
            )
            .public_key(self._subjectKey.public_key())
            .serial_number(13)
            .not_valid_before(_NOT_BEFORE)
            .not_valid_after(_NOT_BEFORE + _LIFETIME)
            .sign(rsaIssuer, SHA256())
            .public_bytes(Encoding.DER)
        )

        self._assertInvalid(der=der, reason=VerificationFailureReason.INVALID_HEADER)

    def test_trailingBytesAfterTheCertificateAreRejected(self) -> None:
        self._assertInvalid(
            der=self._der + b"\x00",
            reason=VerificationFailureReason.INVALID_HEADER,
        )

    def test_issueRejectsAnInvalidCsrOrPrincipal(self) -> None:
        otherKey = Ed25519PrivateKey.generate()
        tamperedCsr = bytearray(self._csrDer)
        tamperedCsr[-1] ^= 0x01
        rsaKey = generate_private_key(public_exponent=65537, key_size=2048)
        rsaCsr = (
            x509.CertificateSigningRequestBuilder()
            .subject_name(x509.Name([]))
            .add_extension(
                x509.SubjectAlternativeName(
                    [x509.UniformResourceIdentifier(_PRINCIPAL)]
                ),
                critical=True,
            )
            .sign(rsaKey, SHA256())
            .public_bytes(Encoding.DER)
        )

        with self.assertRaises(ValueError):
            self._issue(csr_der=b"not-a-csr")
        with self.assertRaises(ValueError):
            self._issue(csr_der=bytes(tamperedCsr))
        with self.assertRaises(ValueError):
            self._issue(csr_der=rsaCsr)
        with self.assertRaises(ValueError):
            self._issue(principal="security-controller")
        with self.assertRaises(ValueError):
            self._issue(lifetime=timedelta(0))
        with self.assertRaises(ValueError):
            self._issue(serial_number=0)
        with self.assertRaises(ValueError):
            self._issue(issuer_common_name="")
        del otherKey

    def test_issueRefusesAConnectionPrincipal(self) -> None:
        connectionPrincipal = (
            "service:impersonator@5b0c7e4a-2f61-4d8e-9a3c-1e2f3a4b5c6d"
            "-connection.lumesof.dev"
        )
        # A valid CSR, so the only thing refused is the principal's kind.
        connectionCsr = buildCsr(
            private_key=self._subjectKey, subject_principal=connectionPrincipal
        )

        with self.assertRaises(ValueError) as errorContext:
            self._issue(csr_der=connectionCsr, principal=connectionPrincipal)

        self.assertIn("CONNECTION", str(errorContext.exception))

    def test_nowUnixMustBeAnInteger(self) -> None:
        for nowUnix in (True, 1.5, "1800000000", None):
            with self.subTest(nowUnix=nowUnix):
                with self.assertRaises(ValueError):
                    loadDelegationCertificate(
                        self._der, trust_anchors=self._anchors, nowUnix=nowUnix
                    )

    def test_parseDelegationCertificateSkipsAnchorsAndTime(self) -> None:
        certificate = parseDelegationCertificate(self._der)

        self.assertEqual(certificate.serialNumber, 7)
        self.assertEqual(certificate.principal, parseServicePrincipal(_PRINCIPAL))

    def test_aCertificateFromTheIssuerIsAccepted(self) -> None:
        # The positive half of the profile checks below: everything the issuer
        # emits satisfies them, so a rejection is a real difference and not the
        # checks being unsatisfiable.
        certificate = self._load(der=self._issue(serial_number=21))

        self.assertEqual(certificate.serialNumber, 21)
        self.assertEqual(certificate.principal, parseServicePrincipal(_PRINCIPAL))

    def test_certificateAuthorityIsNotADelegationLeaf(self) -> None:
        self._assertInvalid(
            der=self._buildLeaf(
                basic_constraints=x509.BasicConstraints(ca=True, path_length=None)
            ),
            reason=VerificationFailureReason.INVALID_HEADER,
        )

    def test_missingBasicConstraintsIsRejected(self) -> None:
        self._assertInvalid(
            der=self._buildLeaf(basic_constraints=None),
            reason=VerificationFailureReason.INVALID_HEADER,
        )

    def test_missingKeyUsageIsRejected(self) -> None:
        self._assertInvalid(
            der=self._buildLeaf(key_usage=None),
            reason=VerificationFailureReason.INVALID_HEADER,
        )

    def test_nonCriticalConstraintExtensionsAreRejected(self) -> None:
        # A non-critical extension is advisory: a consumer is free to ignore
        # it, so accepting one would make the check strippable.
        for label, kwargs in (
            ("basic constraints", {"basic_constraints_critical": False}),
            ("key usage", {"key_usage_critical": False}),
        ):
            with self.subTest(extension=label):
                self._assertInvalid(
                    der=self._buildLeaf(**kwargs),
                    reason=VerificationFailureReason.INVALID_HEADER,
                )

    def test_signingUsageIsRequiredAndCertSigningIsRefused(self) -> None:
        for label, usage in (
            ("no digital signature", _keyUsage(digital_signature=False)),
            ("certificate signing", _keyUsage(key_cert_sign=True)),
            ("crl signing", _keyUsage(crl_sign=True)),
        ):
            with self.subTest(usage=label):
                self._assertInvalid(
                    der=self._buildLeaf(key_usage=usage),
                    reason=VerificationFailureReason.INVALID_HEADER,
                )

    def test_anyUsageBeyondDigitalSignatureIsRefused(self) -> None:
        # The profile is signing-only, so `digital_signature` must be the only
        # bit asserted. A certificate issued for encryption or key agreement is
        # not a delegation leaf even though it also happens to allow signing.
        for label, usage in (
            ("content commitment", _keyUsage(content_commitment=True)),
            ("key encipherment", _keyUsage(key_encipherment=True)),
            ("data encipherment", _keyUsage(data_encipherment=True)),
            ("key agreement", _keyUsage(key_agreement=True)),
            (
                "key agreement with encipher only",
                _keyUsage(key_agreement=True, encipher_only=True),
            ),
            (
                "key agreement with decipher only",
                _keyUsage(key_agreement=True, decipher_only=True),
            ),
        ):
            with self.subTest(usage=label):
                self._assertInvalid(
                    der=self._buildLeaf(key_usage=usage),
                    reason=VerificationFailureReason.INVALID_HEADER,
                )

    def test_malformedKeyUsageIsRefusedRatherThanRaised(self) -> None:
        # `encipherOnly` is only defined under `keyAgreement`, so a KeyUsage
        # BIT STRING that sets it (0x81: digitalSignature + encipherOnly) with
        # `keyAgreement` clear cannot be parsed at all: `cryptography` raises
        # `ValueError` the first time the extension set is read, which is
        # before any profile check runs. Callers of the verifier catch
        # `InvalidServiceTokenError` only, so a crafted bearer credential like
        # this has to come back as `INVALID_HEADER`, not as an unhandled
        # exception that becomes a 500.
        malformedKeyUsage = x509.UnrecognizedExtension(
            ExtensionOID.KEY_USAGE, b"\x03\x02\x00\x81"
        )

        self._assertInvalid(
            der=self._buildLeaf(key_usage=malformedKeyUsage),
            reason=VerificationFailureReason.INVALID_HEADER,
        )
        with self.assertRaises(InvalidServiceTokenError) as errorContext:
            parseDelegationCertificate(self._buildLeaf(key_usage=malformedKeyUsage))

        self.assertEqual(
            errorContext.exception.reason, VerificationFailureReason.INVALID_HEADER
        )

    def test_digitalSignatureAloneIsAccepted(self) -> None:
        # The negative cases above only mean something if the same certificate
        # with nothing but `digital_signature` still loads.
        certificate = self._load(der=self._buildLeaf(key_usage=_keyUsage()))

        self.assertEqual(certificate.principal, parseServicePrincipal(_PRINCIPAL))

    def test_parseDelegationCertificateAlsoRequiresTheLeafProfile(self) -> None:
        # The minting side calls `parseDelegationCertificate` directly, so the
        # structural half of the profile has to hold there too.
        with self.assertRaises(InvalidServiceTokenError) as errorContext:
            parseDelegationCertificate(
                self._buildLeaf(
                    basic_constraints=x509.BasicConstraints(ca=True, path_length=None)
                )
            )

        self.assertEqual(
            errorContext.exception.reason, VerificationFailureReason.INVALID_HEADER
        )

    def test_aDuplicateSanExtensionIsRefusedRatherThanRaised(self) -> None:
        # `DuplicateExtension` derives from `Exception`, not `ValueError`, so
        # the old `except ValueError` guard let it through. The certificate
        # re-encodes to exactly the bytes handed in, so the byte-identity check
        # in `parseDelegationCertificate` does not stop it either: without
        # `_parseExtensions` this reaches `flow_server_api.py` as an unhandled
        # exception and the caller sees `UNKNOWN`.
        der = _spliceDuplicateSanExtension(self._buildLeaf())
        self.assertEqual(
            x509.load_der_x509_certificate(der).public_bytes(Encoding.DER),
            der,
            "the repro must round-trip DER, or it never reaches the extension parse",
        )
        with self.assertRaises(x509.DuplicateExtension):
            x509.load_der_x509_certificate(der).extensions

        self._assertInvalid(
            der=der, reason=VerificationFailureReason.INVALID_HEADER
        )
        with self.assertRaises(InvalidServiceTokenError) as errorContext:
            parseDelegationCertificate(der)
        self.assertEqual(
            errorContext.exception.reason, VerificationFailureReason.INVALID_HEADER
        )

    def test_aSanNamingAnX400AddressIsRefusedRatherThanRaised(self) -> None:
        # The other `Exception`-derived escape: `UnsupportedGeneralNameType`.
        # A certificate signed by the real issuer, whose SAN carries a perfectly
        # good URI next to a general name `cryptography` will not represent.
        der = self._issueWithSan(_sanWithX400Address(_PRINCIPAL))
        self.assertEqual(
            x509.load_der_x509_certificate(der).public_bytes(Encoding.DER),
            der,
            "the repro must round-trip DER, or it never reaches the extension parse",
        )
        with self.assertRaises(x509.UnsupportedGeneralNameType):
            x509.load_der_x509_certificate(der).extensions

        self._assertInvalid(
            der=der, reason=VerificationFailureReason.INVALID_HEADER
        )
        with self.assertRaises(InvalidServiceTokenError) as errorContext:
            parseDelegationCertificate(der)
        self.assertEqual(
            errorContext.exception.reason, VerificationFailureReason.INVALID_HEADER
        )

    def _buildLeaf(
        self,
        *,
        basic_constraints: x509.BasicConstraints | None = _LEAF_BASIC_CONSTRAINTS,
        basic_constraints_critical: bool = True,
        key_usage: x509.ExtensionType | None = _LEAF_KEY_USAGE,
        key_usage_critical: bool = True,
    ) -> bytes:
        """A certificate built by hand, so a single extension can be varied.

        Everything else matches what `issueDelegationCertificate` emits and is
        signed by the same real issuer key, so the only thing under test is the
        extension the caller changed.
        """
        builder = (
            x509.CertificateBuilder()
            .subject_name(x509.Name([]))
            .issuer_name(
                x509.Name(
                    [x509.NameAttribute(NameOID.COMMON_NAME, "test-sim")]
                )
            )
            .add_extension(
                x509.SubjectAlternativeName(
                    [x509.UniformResourceIdentifier(_PRINCIPAL)]
                ),
                critical=True,
            )
            .public_key(self._subjectKey.public_key())
            .serial_number(13)
            .not_valid_before(_NOT_BEFORE)
            .not_valid_after(_NOT_BEFORE + _LIFETIME)
        )
        if basic_constraints is not None:
            builder = builder.add_extension(
                basic_constraints, critical=basic_constraints_critical
            )
        if key_usage is not None:
            builder = builder.add_extension(key_usage, critical=key_usage_critical)
        return builder.sign(self._issuerKey, None).public_bytes(Encoding.DER)

    # ------------------------------------------- the untrusted-bytes guard

    def test_anUnparseableVersionIsRefusedRatherThanRaised(self) -> None:
        """`InvalidVersion`, out of `load_der_x509_certificate` itself.

        It derives from `Exception`, not from `ValueError`, so the `except
        ValueError` that used to wrap the load let it straight through. The
        bytes are attacker-supplied `x5c`, so this reached `AdmitJob` as an
        `UNKNOWN` status.
        """
        der = _withVersionByte(self._der, 7)
        # The escape is real, not assumed: the library raises it here.
        with self.assertRaises(x509.InvalidVersion):
            x509.load_der_x509_certificate(der)

        with self.assertRaises(InvalidServiceTokenError) as errorContext:
            parseDelegationCertificate(der)
        self.assertEqual(
            errorContext.exception.reason, VerificationFailureReason.INVALID_HEADER
        )

    def test_anUnknownSubjectKeyAlgorithmIsRefusedRatherThanRaised(self) -> None:
        """`UnsupportedAlgorithm`, out of `certificate.public_key()`.

        The second escape, and from a different layer: the certificate loads,
        its signature algorithm is still Ed25519, and it is the *subject public
        key* algorithm that names an OID `cryptography` has no implementation
        for. Nothing before `public_key()` notices, so no earlier check can
        stand in for the guard.
        """
        der = _withUnknownSubjectKeyAlgorithm(self._der)
        certificate = x509.load_der_x509_certificate(der)
        with self.assertRaises(UnsupportedAlgorithm):
            certificate.public_key()

        with self.assertRaises(InvalidServiceTokenError) as errorContext:
            parseDelegationCertificate(der)
        self.assertEqual(
            errorContext.exception.reason, VerificationFailureReason.INVALID_HEADER
        )

    def test_everySingleByteMutationIsEitherParsedOrRefused(self) -> None:
        """The property the two repros above are instances of.

        Enumerating the exceptions a DER parser can raise is what failed twice;
        this asserts the invariant instead. Two thousand single-byte mutations
        of a genuinely issued certificate, each fed to the parser: the only two
        acceptable outcomes are a `DelegationCertificate` and an
        `InvalidServiceTokenError`. Anything else -- any exception type at all
        -- is a byte sequence that an unauthenticated caller can turn into a 500
        by putting it in an `x5c` header.

        Seeded with `random.Random(0)` so the corpus is the same on every run:
        a flaky fuzz test is one that gets disabled. The seed is not a
        limitation of the property, only of what one run can cover; the two
        named repros above pin the two escapes that were actually found.
        """
        rng = random.Random(0)
        original = self._der
        parsed = 0
        refused = 0
        for _ in range(2000):
            index = rng.randrange(len(original))
            replacement = rng.randrange(256)
            if replacement == original[index]:
                replacement = (replacement + 1) % 256
            mutated = (
                original[:index]
                + bytes([replacement])
                + original[index + 1 :]
            )
            try:
                parseDelegationCertificate(mutated)
            except InvalidServiceTokenError as error:
                self.assertEqual(
                    error.reason, VerificationFailureReason.INVALID_HEADER
                )
                refused += 1
            except Exception as error:  # noqa: BLE001 - that is the assertion
                self.fail(
                    f"a one-byte mutation at offset {index} raised "
                    f"{type(error).__name__}: {error}"
                )
            else:
                parsed += 1
        # Both outcomes must actually occur, or the loop proves nothing: an all
        # -refused run would also pass with the parser replaced by `raise`.
        self.assertGreater(refused, 0)
        self.assertGreater(parsed, 0)
        logger.info(
            "single-byte mutation corpus parsed=%d refused=%d", parsed, refused
        )

    def _issue(
        self,
        *,
        csr_der: bytes | None = None,
        principal: str = _PRINCIPAL,
        issuer_common_name: str = "test-service-identity-manager",
        lifetime: timedelta = _LIFETIME,
        serial_number: int = 7,
    ) -> bytes:
        return issueDelegationCertificate(
            csr_der=self._csrDer if csr_der is None else csr_der,
            principal=principal,
            issuer_private_key=self._issuerKey,
            issuer_common_name=issuer_common_name,
            not_before=_NOT_BEFORE,
            lifetime=lifetime,
            serial_number=serial_number,
        )

    def _issueWithSan(self, san: x509.ExtensionType) -> bytes:
        """A leaf that differs from a good one *only* in its SAN.

        The two leaf extensions are added deliberately. Without them every
        certificate this helper builds fails `_requireLeafProfile` whatever its
        SAN is, so a SAN assertion made against it would still pass with the SAN
        check deleted -- it would be pinning the profile check twice.
        """
        return (
            x509.CertificateBuilder()
            .subject_name(x509.Name([]))
            .issuer_name(
                x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "test-sim")])
            )
            .add_extension(san, critical=True)
            .add_extension(_LEAF_BASIC_CONSTRAINTS, critical=True)
            .add_extension(_LEAF_KEY_USAGE, critical=True)
            .public_key(self._subjectKey.public_key())
            .serial_number(9)
            .not_valid_before(_NOT_BEFORE)
            .not_valid_after(_NOT_BEFORE + _LIFETIME)
            .sign(self._issuerKey, None)
            .public_bytes(Encoding.DER)
        )

    def _load(
        self,
        *,
        der: bytes | None = None,
        trust_anchors: tuple[Ed25519PublicKey, ...] | None = None,
        nowUnix: int = _NOW_UNIX,
    ):
        return loadDelegationCertificate(
            self._der if der is None else der,
            trust_anchors=self._anchors if trust_anchors is None else trust_anchors,
            nowUnix=nowUnix,
        )

    def _assertInvalid(
        self,
        *,
        der: bytes | None = None,
        trust_anchors: tuple[Ed25519PublicKey, ...] | None = None,
        nowUnix: int = _NOW_UNIX,
        reason: VerificationFailureReason,
    ) -> None:
        with self.assertRaises(InvalidServiceTokenError) as errorContext:
            self._load(der=der, trust_anchors=trust_anchors, nowUnix=nowUnix)
        self.assertEqual(errorContext.exception.reason, reason)
        self.assertEqual(str(errorContext.exception), "service token is not valid")


if __name__ == "__main__":
    unittest.main()
