"""Tests for Security Controller key generation, CSRs, and key wrapping.

Everything here is real: real Ed25519 keys, real PKCS#10 DER parsed back with
`cryptography`, real AES-GCM, and the real `FakeSimApi` issuing real X.509
certificates when a certificate is needed. There is no mocking.
"""

from __future__ import annotations

from datetime import datetime, timezone
import asyncio
import base64
import logging
import unittest
import uuid

from cryptography import x509
from cryptography.hazmat.primitives import hashes
from cryptography.hazmat.primitives.asymmetric import ec, ed25519
from cryptography.hazmat.primitives.serialization import Encoding
from cryptography.x509.oid import NameOID

from lumecode.iam.service_identity_manager.api.contract import (
    EnrollSecurityControllerRequest,
)
from lumecode.iam.service_identity_manager.api.fake import FakeSimApi
from lumecode.iam.service_identity_manager.api.fake import (
    securityControllerPrincipal as fakeSecurityControllerPrincipal,
)
from lumecode.iam.service_identity_tokens.delegation import (
    parseDelegationCertificate,
)
from lumecode.actgraph.cluster.fake_authority_bootstrap import (
    FAKE_AUTHORITY_SERVICES_AUDIENCE,
)
from lumecode.actgraph.cluster.fake_authority_identity import FAKE_TOKEN_ENV
from lumecode.actgraph.security_controller.custody.keys import (
    ClusterSecretKeyWrapper,
    KeyUnwrapError,
    WrapSchemeMismatchError,
    buildCsr,
    certificateMatchesKey,
    csrMatchesKey,
    flowServerPrincipal,
    generateOperationalKey,
    securityControllerPrincipal,
    unwrapPkcs8Record,
    unwrapRecord,
)

_NOW = datetime(2026, 9, 6, 12, 0, 0, tzinfo=timezone.utc)
_CLUSTER_SECRET = b"a-sixteen-byte-or-longer-cluster-secret"


class _CollectingHandler(logging.Handler):
    """A handler that keeps every record it is given, formatted."""

    def __init__(self) -> None:
        super().__init__(level=logging.INFO)
        self.lines: list[str] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.lines.append(self.format(record))


def certificatePrincipal(certificate_der: bytes) -> str:
    """The readable principal a delegation certificate certifies.

    Read through the token library's parser, which knows both SAN shapes: a
    single principal URI, or the OIDC design §16.4 profile whose URI names the
    identity UUID and whose email entry names the principal.
    """
    return str(parseDelegationCertificate(certificate_der).principal)


class KeyCustodyTest(unittest.TestCase):
    def setUp(self) -> None:
        logging.basicConfig(
            level=logging.INFO,
            format="%(asctime)s %(levelname)s %(name)s %(message)s",
        )

    # ------------------------------------------------------------- principals

    def test_principalsMatchTheServiceIdentityManagerForm(self) -> None:
        clusterId = uuid.uuid4()
        self.assertEqual(
            securityControllerPrincipal(clusterId),
            f"service:security-controller@{clusterId}-cluster.lumesof.dev",
        )
        # The Service Identity Manager derives the same string independently;
        # if the two ever diverge every enrollment is rejected as unauthorized.
        self.assertEqual(
            securityControllerPrincipal(clusterId),
            fakeSecurityControllerPrincipal(clusterId),
        )
        self.assertEqual(
            flowServerPrincipal(clusterId),
            f"service:flow-server@{clusterId}-cluster.lumesof.dev",
        )

    # -------------------------------------------------------------------- CSR

    def test_buildCsrCarriesThePrincipalAndProvesPossession(self) -> None:
        clusterId = uuid.uuid4()
        key = generateOperationalKey()
        principal = securityControllerPrincipal(clusterId)

        csrDer = buildCsr(private_key=key, subject_principal=principal)
        csr = x509.load_der_x509_csr(csrDer)

        self.assertTrue(csr.is_signature_valid)
        self.assertEqual(
            csr.public_key().public_bytes_raw(), key.public_key().public_bytes_raw()
        )
        self.assertEqual(list(csr.subject), [])
        sanExtension = csr.extensions.get_extension_for_class(
            x509.SubjectAlternativeName
        )
        self.assertTrue(sanExtension.critical)
        self.assertEqual(
            sanExtension.value.get_values_for_type(x509.UniformResourceIdentifier),
            [principal],
        )

    def test_buildCsrIsAcceptedByTheServiceIdentityManager(self) -> None:
        """The CSR production builds is the CSR the backend certifies."""
        clusterId = uuid.uuid4()
        key = generateOperationalKey()
        csrDer = buildCsr(
            private_key=key, subject_principal=securityControllerPrincipal(clusterId)
        )

        certificateDer = self._issueCertificate(cluster_id=clusterId, csr_der=csrDer)

        self.assertEqual(
            certificatePrincipal(certificateDer),
            securityControllerPrincipal(clusterId),
        )
        self.assertTrue(
            certificateMatchesKey(certificate_der=certificateDer, private_key=key)
        )

    # --------------------------------------------------- certificateMatchesKey

    def test_certificateMatchesKeyRejectsACertificateOverAnotherRealKey(self) -> None:
        clusterId = uuid.uuid4()
        ourKey = generateOperationalKey()
        someoneElsesKey = generateOperationalKey()
        self.assertNotEqual(
            ourKey.private_bytes_raw(), someoneElsesKey.private_bytes_raw()
        )

        certificateDer = self._issueCertificate(
            cluster_id=clusterId,
            csr_der=buildCsr(
                private_key=someoneElsesKey,
                subject_principal=securityControllerPrincipal(clusterId),
            ),
        )

        self.assertTrue(
            certificateMatchesKey(
                certificate_der=certificateDer, private_key=someoneElsesKey
            )
        )
        self.assertFalse(
            certificateMatchesKey(certificate_der=certificateDer, private_key=ourKey)
        )

    def test_certificateMatchesKeyRejectsANonEd25519Certificate(self) -> None:
        ourKey = generateOperationalKey()
        otherAlgorithmKey = ec.generate_private_key(ec.SECP256R1())
        certificate = (
            x509.CertificateBuilder()
            .subject_name(x509.Name([]))
            .issuer_name(
                x509.Name(
                    [x509.NameAttribute(NameOID.COMMON_NAME, "some-other-issuer")]
                )
            )
            .public_key(otherAlgorithmKey.public_key())
            .serial_number(1)
            .not_valid_before(_NOW)
            .not_valid_after(_NOW.replace(year=2027))
            .sign(otherAlgorithmKey, hashes.SHA256())
        )

        self.assertFalse(
            certificateMatchesKey(
                certificate_der=certificate.public_bytes(Encoding.DER),
                private_key=ourKey,
            )
        )

    def test_certificateMatchesKeyRaisesOnBytesThatAreNotACertificate(self) -> None:
        with self.assertRaises(ValueError):
            certificateMatchesKey(
                certificate_der=b"not a certificate",
                private_key=generateOperationalKey(),
            )

    # ------------------------------------------------------------ csrMatchesKey

    def test_csrMatchesKeyAcceptsTheCsrItsOwnKeySigned(self) -> None:
        clusterId = uuid.uuid4()
        key = generateOperationalKey()
        csrDer = buildCsr(
            private_key=key,
            subject_principal=securityControllerPrincipal(clusterId),
        )

        self.assertTrue(csrMatchesKey(csr_der=csrDer, private_key=key))

    def test_csrMatchesKeyRejectsACsrOverAnotherKey(self) -> None:
        clusterId = uuid.uuid4()
        ourKey = generateOperationalKey()
        someoneElsesKey = generateOperationalKey()
        csrDer = buildCsr(
            private_key=someoneElsesKey,
            subject_principal=securityControllerPrincipal(clusterId),
        )

        self.assertTrue(csrMatchesKey(csr_der=csrDer, private_key=someoneElsesKey))
        self.assertFalse(csrMatchesKey(csr_der=csrDer, private_key=ourKey))

    def test_csrMatchesKeyRejectsBytesThatAreNotACsr(self) -> None:
        """Unlike `certificateMatchesKey`, junk is `False`, not an exception.

        These bytes come off a database column that recovery must be able to
        classify as corrupt; raising here would just move the crash.
        """
        self.assertFalse(
            csrMatchesKey(
                csr_der=b"not a certificate signing request",
                private_key=generateOperationalKey(),
            )
        )
        self.assertFalse(
            csrMatchesKey(csr_der=b"", private_key=generateOperationalKey())
        )

    def test_csrMatchesKeyRejectsACsrWithATamperedSignedBody(self) -> None:
        """Every byte of a real CSR, flipped one at a time, is rejected.

        This is the corruption the enrollment recovery path exists for, and it
        is checked exhaustively rather than at one convenient offset: whichever
        byte the database damaged, the answer has to be `False`.
        """
        clusterId = uuid.uuid4()
        key = generateOperationalKey()
        csrDer = buildCsr(
            private_key=key,
            subject_principal=securityControllerPrincipal(clusterId),
        )

        for index in range(len(csrDer)):
            mutated = bytearray(csrDer)
            mutated[index] ^= 0xFF
            with self.subTest(index=index):
                self.assertFalse(
                    csrMatchesKey(csr_der=bytes(mutated), private_key=key)
                )

    def test_csrMatchesKeyRejectsANonEd25519Csr(self) -> None:
        otherAlgorithmKey = ec.generate_private_key(ec.SECP256R1())
        csr = (
            x509.CertificateSigningRequestBuilder()
            .subject_name(x509.Name([]))
            .add_extension(
                x509.SubjectAlternativeName(
                    [x509.UniformResourceIdentifier("service:someone@example.test")]
                ),
                critical=True,
            )
            .sign(otherAlgorithmKey, hashes.SHA256())
        )

        self.assertFalse(
            csrMatchesKey(
                csr_der=csr.public_bytes(Encoding.DER),
                private_key=generateOperationalKey(),
            )
        )

    # --------------------------------------------------------------- wrapping

    def test_wrapUnwrapRoundTripsTheKey(self) -> None:
        wrapper = ClusterSecretKeyWrapper(cluster_secret=_CLUSTER_SECRET)
        key = generateOperationalKey()

        wrapped = wrapper.wrap(key)
        self.assertNotIn(key.private_bytes_raw(), wrapped)

        recovered = wrapper.unwrap(wrapped)
        self.assertEqual(recovered.private_bytes_raw(), key.private_bytes_raw())
        # Round-tripped keys must still sign a CSR the backend accepts.
        self.assertEqual(
            buildCsr(private_key=recovered, subject_principal="service:x@y"),
            buildCsr(private_key=key, subject_principal="service:x@y"),
        )

    def test_wrapUsesAFreshNoncePerCall(self) -> None:
        wrapper = ClusterSecretKeyWrapper(cluster_secret=_CLUSTER_SECRET)
        key = generateOperationalKey()
        self.assertNotEqual(wrapper.wrap(key), wrapper.wrap(key))

    def test_unwrapUnderADifferentClusterSecretRaises(self) -> None:
        wrapped = ClusterSecretKeyWrapper(cluster_secret=_CLUSTER_SECRET).wrap(
            generateOperationalKey()
        )
        otherWrapper = ClusterSecretKeyWrapper(
            cluster_secret=b"a-completely-different-cluster-secret"
        )

        with self.assertRaises(KeyUnwrapError):
            otherWrapper.unwrap(wrapped)

    def test_unwrapOfTruncatedCiphertextRaises(self) -> None:
        wrapper = ClusterSecretKeyWrapper(cluster_secret=_CLUSTER_SECRET)
        wrapped = wrapper.wrap(generateOperationalKey())

        with self.assertRaises(KeyUnwrapError):
            wrapper.unwrap(wrapped[:-1])
        with self.assertRaises(KeyUnwrapError):
            wrapper.unwrap(wrapped[:20])
        with self.assertRaises(KeyUnwrapError):
            wrapper.unwrap(b"")

    def test_unwrapOfACorruptedCiphertextRaises(self) -> None:
        wrapper = ClusterSecretKeyWrapper(cluster_secret=_CLUSTER_SECRET)
        wrapped = bytearray(wrapper.wrap(generateOperationalKey()))
        wrapped[-1] ^= 0xFF

        with self.assertRaises(KeyUnwrapError):
            wrapper.unwrap(bytes(wrapped))

    def test_shortClusterSecretIsRejected(self) -> None:
        with self.assertRaises(ValueError):
            ClusterSecretKeyWrapper(cluster_secret=b"too-short")

    def test_wrapSchemeIsTheValueTheSchemaAccepts(self) -> None:
        self.assertEqual(
            ClusterSecretKeyWrapper(cluster_secret=_CLUSTER_SECRET).scheme,
            "cluster-secret-aes256gcm-v1",
        )

    # ------------------------------------------------------- row wrap scheme

    def test_unwrapRecordUnderTheMatchingSchemeReturnsTheKey(self) -> None:
        wrapper = ClusterSecretKeyWrapper(cluster_secret=_CLUSTER_SECRET)
        key = generateOperationalKey()

        recovered = unwrapRecord(
            wrapper,
            wrapped_private_key=wrapper.wrap(key),
            wrap_scheme=wrapper.scheme,
        )

        self.assertEqual(recovered.private_bytes_raw(), key.private_bytes_raw())

    def test_unwrapRecordRefusesAnUnknownSchemeBeforeDecrypting(self) -> None:
        # The bytes are not a wrapped key at all: if the comparison did not
        # come first, AES-GCM would answer with `KeyUnwrapError` instead, which
        # is the wrong diagnosis and the reason this guard exists.
        wrapper = ClusterSecretKeyWrapper(cluster_secret=_CLUSTER_SECRET)

        with self.assertRaises(WrapSchemeMismatchError) as caught:
            unwrapRecord(
                wrapper,
                wrapped_private_key=b"not a wrapped key, and never decrypted",
                wrap_scheme="cluster-secret-aes256gcm-v0",
            )

        self.assertEqual(caught.exception.found, "cluster-secret-aes256gcm-v0")
        self.assertEqual(caught.exception.expected, "cluster-secret-aes256gcm-v1")
        self.assertNotIsInstance(caught.exception, KeyUnwrapError)
        message = str(caught.exception)
        self.assertIn("cluster-secret-aes256gcm-v0", message)
        self.assertIn("cluster-secret-aes256gcm-v1", message)

    def test_unwrapRecordRefusesAnUnknownSchemeEvenForAKeyItCouldUnwrap(
        self,
    ) -> None:
        # The wrapped bytes are genuinely this wrapper's. Only the recorded
        # scheme name disagrees, and that alone is enough: a row that claims
        # another scheme is another binary's to read.
        wrapper = ClusterSecretKeyWrapper(cluster_secret=_CLUSTER_SECRET)
        wrapped = wrapper.wrap(generateOperationalKey())

        with self.assertRaises(WrapSchemeMismatchError):
            unwrapRecord(
                wrapper, wrapped_private_key=wrapped, wrap_scheme="kms-envelope-v1"
            )

    def test_unwrapRecordStillReportsAWrongClusterSecretAsAnUnwrapFailure(
        self,
    ) -> None:
        # The scheme guard must not swallow the failure it was never about.
        wrapped = ClusterSecretKeyWrapper(cluster_secret=_CLUSTER_SECRET).wrap(
            generateOperationalKey()
        )
        otherWrapper = ClusterSecretKeyWrapper(
            cluster_secret=b"a-completely-different-cluster-secret"
        )

        with self.assertRaises(KeyUnwrapError):
            unwrapRecord(
                otherWrapper,
                wrapped_private_key=wrapped,
                wrap_scheme=otherWrapper.scheme,
            )

    # ------------------------------------------- PKCS#8 scheme (origin key)

    def test_thePkcs8SchemeIsTheValueTheSchemaAccepts(self) -> None:
        self.assertEqual(
            ClusterSecretKeyWrapper(cluster_secret=_CLUSTER_SECRET).PKCS8_SCHEME,
            "cluster-secret-aes256gcm-pkcs8-v1",
        )

    def test_pkcs8WrapRoundTripsAnEcP256Key(self) -> None:
        wrapper = ClusterSecretKeyWrapper(cluster_secret=_CLUSTER_SECRET)
        key = ec.generate_private_key(ec.SECP256R1())

        wrapped = wrapper.wrapPkcs8(key)
        recovered = unwrapPkcs8Record(
            wrapper, wrapped_private_key=wrapped, wrap_scheme=wrapper.PKCS8_SCHEME
        )

        self.assertIsInstance(recovered, ec.EllipticCurvePrivateKey)
        self.assertIsInstance(recovered.curve, ec.SECP256R1)
        self.assertEqual(recovered.private_numbers(), key.private_numbers())
        # Fresh nonce per call, and the plaintext is not in the wrapped bytes.
        self.assertNotEqual(wrapper.wrapPkcs8(key), wrapped)
        # A different cluster secret is still an unwrap failure, not a key.
        with self.assertRaises(KeyUnwrapError):
            ClusterSecretKeyWrapper(
                cluster_secret=b"a-completely-different-cluster-secret"
            ).unwrapPkcs8(wrapped)

    def test_v1BytesUnderThePkcs8SchemeAreRefused(self) -> None:
        # The same derived key decrypts them, so only the PKCS#8 parse can tell
        # 32 raw Ed25519 bytes from an EC key; it must refuse, not guess.
        wrapper = ClusterSecretKeyWrapper(cluster_secret=_CLUSTER_SECRET)
        v1Wrapped = wrapper.wrap(generateOperationalKey())

        with self.assertRaises(KeyUnwrapError):
            unwrapPkcs8Record(
                wrapper,
                wrapped_private_key=v1Wrapped,
                wrap_scheme=wrapper.PKCS8_SCHEME,
            )

    def test_aPkcs8RowNamingAnotherSchemeIsRefusedBeforeDecrypting(self) -> None:
        wrapper = ClusterSecretKeyWrapper(cluster_secret=_CLUSTER_SECRET)

        with self.assertRaises(WrapSchemeMismatchError) as caught:
            unwrapPkcs8Record(
                wrapper,
                wrapped_private_key=b"never decrypted",
                wrap_scheme=wrapper.scheme,
            )
        self.assertEqual(caught.exception.expected, "cluster-secret-aes256gcm-pkcs8-v1")
        self.assertEqual(caught.exception.found, "cluster-secret-aes256gcm-v1")
        # And the reverse: a PKCS#8 row read through the v1 path is refused too.
        with self.assertRaises(WrapSchemeMismatchError):
            unwrapRecord(
                wrapper,
                wrapped_private_key=wrapper.wrapPkcs8(ec.generate_private_key(ec.SECP256R1())),
                wrap_scheme=wrapper.PKCS8_SCHEME,
            )

    def test_certificateMatchesKeyHoldsForAnEcKey(self) -> None:
        key = ec.generate_private_key(ec.SECP256R1())
        other = ec.generate_private_key(ec.SECP256R1())
        name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "origin")])
        certificateDer = (
            x509.CertificateBuilder()
            .subject_name(name)
            .issuer_name(name)
            .public_key(key.public_key())
            .serial_number(1)
            .not_valid_before(_NOW)
            .not_valid_after(_NOW.replace(year=2027))
            .sign(key, hashes.SHA256())
            .public_bytes(Encoding.DER)
        )
        self.assertTrue(certificateMatchesKey(certificate_der=certificateDer, private_key=key))
        self.assertFalse(certificateMatchesKey(certificate_der=certificateDer, private_key=other))
        self.assertFalse(
            certificateMatchesKey(
                certificate_der=certificateDer, private_key=generateOperationalKey()
            )
        )

    # ------------------------------------------------------------ log secrecy

    def test_wrappingLogsNoKeyMaterial(self) -> None:
        handler = _CollectingHandler()
        handler.setFormatter(logging.Formatter("%(name)s %(levelname)s %(message)s"))
        rootLogger = logging.getLogger()
        previousLevel = rootLogger.level
        rootLogger.addHandler(handler)
        rootLogger.setLevel(logging.INFO)
        try:
            wrapper = ClusterSecretKeyWrapper(cluster_secret=_CLUSTER_SECRET)
            key = generateOperationalKey()
            wrapped = wrapper.wrap(key)
            recovered = wrapper.unwrap(wrapped)
            buildCsr(private_key=recovered, subject_principal="service:x@y")
            try:
                ClusterSecretKeyWrapper(cluster_secret=b"another-cluster-secret!!"
                                        ).unwrap(wrapped)
            except KeyUnwrapError:
                pass
        finally:
            rootLogger.removeHandler(handler)
            rootLogger.setLevel(previousLevel)

        raw = key.private_bytes_raw()
        forbidden = [
            raw.hex(),
            base64.b64encode(raw).decode(),
            wrapped.hex(),
            base64.b64encode(wrapped).decode(),
            _CLUSTER_SECRET.hex(),
        ]
        for line in handler.lines:
            self.assertNotIn(raw, line.encode("utf-8", "replace"))
            for secret in forbidden:
                self.assertNotIn(secret, line)

    # ----------------------------------------------------------------- helper

    def _issueCertificate(self, *, cluster_id: uuid.UUID, csr_der: bytes) -> bytes:
        """Certify a CSR with the real fake Service Identity Manager."""
        sim = FakeSimApi(clock=lambda: _NOW, token_env=FAKE_TOKEN_ENV)
        sim.registerCluster(cluster_id, uuid.uuid4())
        token = sim.mintBootstrapToken(cluster_id)
        issued = _run(
            sim.async_enrollSecurityController(
                bearer_token=token,
                request=EnrollSecurityControllerRequest(
                    cluster_id=cluster_id, csr_der=csr_der
                ),
            )
        )
        return issued.certificate_der


def _run(coroutine):  # type: ignore[no-untyped-def]
    return asyncio.run(coroutine)


if __name__ == "__main__":
    unittest.main()
