"""Issue and load Lumesof delegation certificates.

A delegation certificate is Lumesof-signed proof that one Ed25519 public key
may mint access tokens as one principal for a bounded interval (identity design
§7). It grants no resource permission.

The profile follows the shape the Security Controller's CSR already uses and
the shape Service Identity Manager already issues: an empty X.509 subject, with
the principal in a **critical** subject alternative name holding exactly one
URI, because a Lumesof principal is longer than the 64-byte common-name limit.

A certificate may instead carry the certified-identity profile of OIDC design
§16.4: the SAN holds exactly two entries, a URI `service:<identity UUID>` and
an email equal to the readable principal without `service:`, and one
**critical** extension under `CERTIFIED_IDENTITY_EXTENSION_OID` carries
`organization_id`, `binding` and `grant_id`, and, for a `permit` binding only,
`actor` and `chain_length`. The issuer writes it when it is
handed a `CertifiedIdentity`; `parseDelegationCertificate` reads either shape
and refuses anything between them. The readable principal of a profiled
certificate is the one its email entry names.

`issueDelegationCertificate` additionally emits `BasicConstraints(ca=False)` and
a `KeyUsage` restricted to digital signature, both critical, so an issued
certificate cannot be mistaken for a CA or used for anything but signing. Both
extensions are **required** on load: a certificate that omits either, marks
either non-critical, asserts `ca=True`, or asserts any `KeyUsage` bit other
than `digitalSignature` is not a delegation leaf and is rejected. Without that
check a CA certificate could be presented where a leaf is expected, or a key
issued for some other purpose could sign delegations.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Sequence
import uuid

from cryptography import x509
from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives.asymmetric.ed25519 import (
    Ed25519PrivateKey,
    Ed25519PublicKey,
)
from cryptography.hazmat.primitives.serialization import Encoding
from cryptography.x509.oid import NameOID, SignatureAlgorithmOID

from lumecode.iam.common.jose_codec import encodeBase64url
from lumecode.iam.common.token_contract import deriveEd25519KeyId
from lumecode.iam.service_identity_tokens.contract import (
    CERTIFIED_IDENTITY_EXTENSION_OID,
    MAX_CLOCK_SKEW_SECONDS,
    CertifiedIdentity,
    InvalidServiceTokenError,
    NamespaceKind,
    ServicePrincipal,
    TokenBinding,
    VerificationFailureReason,
    parseServicePrincipal,
)

__all__ = [
    "DelegationCertificate",
    "certifiedClaimsOf",
    "issueDelegationCertificate",
    "loadDelegationCertificate",
    "parseDelegationCertificate",
]


@dataclass(frozen=True)
class DelegationCertificate:
    principal: ServicePrincipal
    publicKey: Ed25519PublicKey
    keyId: str
    serialNumber: int
    notBeforeUnix: int
    notAfterUnix: int
    der: bytes
    # The OIDC design §16.4 profile, when the certificate carries it; `None`
    # for a certificate with the single-URI SAN.
    certifiedIdentity: CertifiedIdentity | None = None


_CERTIFIED_IDENTITY_OID = x509.ObjectIdentifier(CERTIFIED_IDENTITY_EXTENSION_OID)
_SERVICE_URI_PREFIX = "service:"


def certifiedClaimsOf(certificate: DelegationCertificate) -> dict[str, object] | None:
    """The OIDC design §16.4 certified token claims this certificate certifies.

    The one place the claim values are derived from a certificate, so the
    minter that writes them and the verifier that compares them cannot
    disagree. `None` for a certificate without the profile. An absent
    `grant_id` is `None` (a JSON null), never an omitted claim, so the claim
    set stays exact. `actor` and `chain_length` are present exactly when the
    certificate certifies `binding = permit` and absent otherwise.
    """
    identity = certificate.certifiedIdentity
    if identity is None:
        return None
    claims: dict[str, object] = {
        "email": certificate.principal.email,
        "organization_id": str(identity.organizationId),
        "binding": identity.binding.value,
        "grant_id": None if identity.grantId is None else str(identity.grantId),
    }
    if identity.binding is TokenBinding.PERMIT:
        claims["actor"] = identity.actor
        claims["chain_length"] = identity.chainLength
    return claims


def issueDelegationCertificate(
    *,
    csr_der: bytes,
    principal: str,
    issuer_private_key: Ed25519PrivateKey,
    issuer_common_name: str,
    not_before: datetime,
    lifetime: timedelta,
    serial_number: int,
    certified_identity: CertifiedIdentity | None = None,
) -> bytes:
    """Certify the CSR's public key as `principal` for `lifetime`.

    This is the issuer side, so it is the trusted side: every violation is a
    `ValueError`, not a verification failure reason. A CONNECTION principal
    is refused: it never holds a delegated key.

    With `certified_identity` the certificate carries the OIDC design §16.4
    profile: the identity UUID and the readable principal's email in the SAN,
    and the critical extension carrying the rest. `principal` stays the
    readable principal the request named; the identity UUID is whatever the
    issuing authority resolved for it, never a value its caller supplied.
    """
    if lifetime <= timedelta(0):
        raise ValueError("lifetime must be positive")
    if serial_number <= 0:
        raise ValueError("serial_number must be positive")
    if not issuer_common_name:
        raise ValueError("issuer_common_name must be provided")
    if certified_identity is not None and not isinstance(
        certified_identity, CertifiedIdentity
    ):
        raise ValueError("certified_identity must be a CertifiedIdentity")
    parsedPrincipal = _parseIssuedPrincipal(principal)
    if parsedPrincipal.namespaceKind is NamespaceKind.CONNECTION:
        raise ValueError(
            "a CONNECTION principal never holds a delegated key (identity design §3)"
        )
    # A WORKLOAD namespace is its owning organization (OIDC design §3.1), so a
    # certified organization that differs from it would contradict the
    # certificate's own email entry.
    if (
        certified_identity is not None
        and parsedPrincipal.namespaceKind is NamespaceKind.WORKLOAD
        and parsedPrincipal.namespaceId != certified_identity.organizationId
    ):
        raise ValueError(
            f"organization {certified_identity.organizationId} is not the "
            f"namespace of WORKLOAD principal {principal!r}"
        )
    try:
        csr = x509.load_der_x509_csr(csr_der)
    except ValueError as error:
        raise ValueError(f"certificate signing request is not valid DER: {error}")
    if not csr.is_signature_valid:
        raise ValueError(
            "certificate signing request failed proof of possession: bad signature"
        )
    publicKey = csr.public_key()
    if not isinstance(publicKey, Ed25519PublicKey):
        raise ValueError("certificate signing request key must be Ed25519")

    notBefore = _asUtc(not_before)
    builder = (
        x509.CertificateBuilder()
        .subject_name(x509.Name([]))
        .issuer_name(
            x509.Name(
                [x509.NameAttribute(NameOID.COMMON_NAME, issuer_common_name)]
            )
        )
    )
    if certified_identity is None:
        builder = builder.add_extension(
            x509.SubjectAlternativeName(
                [x509.UniformResourceIdentifier(str(parsedPrincipal))]
            ),
            critical=True,
        )
    else:
        builder = builder.add_extension(
            x509.SubjectAlternativeName(
                [
                    x509.UniformResourceIdentifier(
                        f"{_SERVICE_URI_PREFIX}{certified_identity.identityUuid}"
                    ),
                    x509.RFC822Name(parsedPrincipal.email),
                ]
            ),
            critical=True,
        ).add_extension(
            x509.UnrecognizedExtension(
                _CERTIFIED_IDENTITY_OID,
                _encodeCertifiedIdentityExtension(certified_identity),
            ),
            critical=True,
        )
    return (
        builder
        .add_extension(
            x509.BasicConstraints(ca=False, path_length=None),
            critical=True,
        )
        .add_extension(
            x509.KeyUsage(
                digital_signature=True,
                content_commitment=False,
                key_encipherment=False,
                data_encipherment=False,
                key_agreement=False,
                key_cert_sign=False,
                crl_sign=False,
                encipher_only=False,
                decipher_only=False,
            ),
            critical=True,
        )
        .public_key(publicKey)
        .serial_number(serial_number)
        .not_valid_before(notBefore)
        .not_valid_after(notBefore + lifetime)
        .sign(issuer_private_key, None)
        .public_bytes(Encoding.DER)
    )


def parseDelegationCertificate(der: bytes) -> DelegationCertificate:
    """Parse a delegation certificate without checking anchors or validity.

    This exists for the *minting* side, which holds the certificate the backend
    issued to it and needs its principal, key, and expiry, but has no anchor to
    check it against and would fail the anchor test if it invented one. A
    verifier must never call this: use `loadDelegationCertificate`, which is
    this function plus the two checks that make the certificate trustworthy.

    Every *structural* requirement of the profile is enforced here, including
    the critical `BasicConstraints(ca=False)` and digital-signature-only
    `KeyUsage` of identity design §4.1, because whether a certificate is a
    delegation leaf does not depend on who signed it or on what time it is.
    Anything that fails is `INVALID_HEADER`.

    That last sentence is enforced by a guard around the *whole* body rather
    than by naming the exceptions the body can raise, and the broad catch is
    deliberate. Three things make it the right shape here:

    - the input is untrusted bytes. This DER arrives in the `x5c` header of an
      unauthenticated request, so every exception the parse can raise is
      attacker-selected. Callers -- `flow_server_api.py` among them -- catch
      `InvalidServiceTokenError` and nothing else, so anything else escaping is
      a 500, or an `UNKNOWN` gRPC status, chosen by whoever sent the bytes.
    - the body is a pure parser. It reads DER and compares fields; it performs
      no I/O, mutates nothing, and has no failure mode that means anything
      other than "these bytes are not a valid delegation certificate". There is
      no exception it can raise that a caller would want to tell apart.
    - `cryptography`'s parse exceptions share no base class. Enumerating them
      was tried and it is not a set that can be got right: `ValueError`,
      `TypeError`, `x509.DuplicateExtension`, `x509.UnsupportedGeneralNameType`,
      `InvalidVersion` and `UnsupportedAlgorithm` all reach here from different
      layers of the library, the last two from `load_der_x509_certificate` and
      `public_key()` respectively, and both were missed by the enumeration.
      Any list is a list that the next release, or the next unexplored corner
      of the encoding, adds to.

    `InvalidServiceTokenError` is re-raised first so the specific reason each
    check chose survives, and every other exception keeps its `__cause__`, so a
    genuine bug in this module is still fully visible in a traceback rather
    than erased.
    """
    try:
        return _parseDelegationCertificate(der)
    except InvalidServiceTokenError:
        raise
    except Exception as exc:
        raise InvalidServiceTokenError(
            VerificationFailureReason.INVALID_HEADER
        ) from exc


def _parseDelegationCertificate(der: bytes) -> DelegationCertificate:
    """The parse itself. Only ever called through the guard above."""
    certificate = x509.load_der_x509_certificate(der)
    if certificate.public_bytes(Encoding.DER) != der:
        raise InvalidServiceTokenError(VerificationFailureReason.INVALID_HEADER)
    if certificate.signature_algorithm_oid != SignatureAlgorithmOID.ED25519:
        raise InvalidServiceTokenError(VerificationFailureReason.INVALID_HEADER)

    principal, certifiedIdentity = _readSanIdentity(certificate)
    publicKey = certificate.public_key()
    if not isinstance(publicKey, Ed25519PublicKey):
        raise InvalidServiceTokenError(VerificationFailureReason.INVALID_HEADER)
    _requireLeafProfile(certificate)

    return DelegationCertificate(
        principal=principal,
        publicKey=publicKey,
        keyId=deriveEd25519KeyId(encodeBase64url(publicKey.public_bytes_raw())),
        serialNumber=certificate.serial_number,
        notBeforeUnix=int(certificate.not_valid_before_utc.timestamp()),
        notAfterUnix=int(certificate.not_valid_after_utc.timestamp()),
        der=der,
        certifiedIdentity=certifiedIdentity,
    )


def loadDelegationCertificate(
    der: bytes,
    *,
    trust_anchors: Sequence[Ed25519PublicKey],
    nowUnix: int,
) -> DelegationCertificate:
    """Parse and validate a delegation certificate against pinned anchors.

    Failure reasons mirror the token verifier: bytes that are not a usable
    certificate, or one that does not carry the leaf profile of
    `parseDelegationCertificate` (critical `BasicConstraints(ca=False)` and a
    critical signing-only `KeyUsage`), are `INVALID_HEADER`; a certificate no
    anchor signed is `UNKNOWN_KEY`; and a certificate outside its validity
    interval (allowing `MAX_CLOCK_SKEW_SECONDS`) is `INVALID_TIME`.
    """
    if isinstance(nowUnix, bool) or not isinstance(nowUnix, int):
        raise ValueError("nowUnix must be an integer")
    delegationCertificate = parseDelegationCertificate(der)

    _verifyAgainstAnchors(x509.load_der_x509_certificate(der), trust_anchors)

    if (
        delegationCertificate.notAfterUnix <= delegationCertificate.notBeforeUnix
        or delegationCertificate.notBeforeUnix > nowUnix + MAX_CLOCK_SKEW_SECONDS
        or nowUnix > delegationCertificate.notAfterUnix + MAX_CLOCK_SKEW_SECONDS
    ):
        raise InvalidServiceTokenError(VerificationFailureReason.INVALID_TIME)
    return delegationCertificate


def _requireLeafProfile(certificate: x509.Certificate) -> None:
    """Reject anything that is not an end-entity signing certificate.

    A delegation certificate authorizes minting and nothing else. Accepting a
    certificate with `ca=True`, or with any key usage beyond digital signature,
    would let a certificate authority — or a key issued for encryption — be
    presented where a signing leaf is expected; leaving either extension
    optional or advisory would let a caller strip it and get the same result.
    Both must be present and critical.

    The profile is signing-only, so `digital_signature` must be the *only*
    usage asserted: every other bit must be false. A certificate that also
    claims, say, `key_encipherment` was issued for some other purpose, and
    honouring it here would let a key minted for encryption sign delegations.
    """
    extensions = _parseExtensions(certificate)
    try:
        basicConstraints = extensions.get_extension_for_class(x509.BasicConstraints)
        keyUsage = extensions.get_extension_for_class(x509.KeyUsage)
    except x509.ExtensionNotFound:
        raise InvalidServiceTokenError(
            VerificationFailureReason.INVALID_HEADER
        ) from None
    if not basicConstraints.critical or basicConstraints.value.ca:
        raise InvalidServiceTokenError(VerificationFailureReason.INVALID_HEADER)
    if not keyUsage.critical or not keyUsage.value.digital_signature:
        raise InvalidServiceTokenError(VerificationFailureReason.INVALID_HEADER)
    if (
        keyUsage.value.content_commitment
        or keyUsage.value.key_encipherment
        or keyUsage.value.data_encipherment
        or keyUsage.value.key_agreement
        or keyUsage.value.key_cert_sign
        or keyUsage.value.crl_sign
    ):
        raise InvalidServiceTokenError(VerificationFailureReason.INVALID_HEADER)


def _verifyAgainstAnchors(
    certificate: x509.Certificate,
    trust_anchors: Sequence[Ed25519PublicKey],
) -> None:
    if isinstance(trust_anchors, (str, bytes)) or not trust_anchors:
        raise InvalidServiceTokenError(VerificationFailureReason.UNKNOWN_KEY)
    signature = certificate.signature
    signedBytes = certificate.tbs_certificate_bytes
    for anchor in trust_anchors:
        if not isinstance(anchor, Ed25519PublicKey):
            continue
        try:
            anchor.verify(signature, signedBytes)
        except (InvalidSignature, ValueError):
            continue
        return
    raise InvalidServiceTokenError(VerificationFailureReason.UNKNOWN_KEY)


def _parseExtensions(certificate: x509.Certificate) -> x509.Extensions:
    """The certificate's extension set.

    Kept as a named call because `certificate.extensions` parses the *whole*
    extension set on first access, and the two readers below both depend on
    that parse having happened somewhere they can point at. It no longer
    translates anything: `parseDelegationCertificate`'s guard is what turns a
    malformed extension body -- a `KeyUsage` BIT STRING asserting `encipherOnly`
    with `keyAgreement` clear, a duplicated OID, a SAN naming an `x400Address`
    -- into `INVALID_HEADER`, and it does so without a list of exception types
    that has to be kept in step with `cryptography`.
    """
    return certificate.extensions


def _readSanIdentity(
    certificate: x509.Certificate,
) -> tuple[ServicePrincipal, CertifiedIdentity | None]:
    """Read the SAN in one of its two shapes, rejecting anything else.

    Either exactly one URI SAN naming the readable principal, with no
    certified-identity extension; or the OIDC design §16.4 profile: exactly two
    SAN entries, a URI `service:<canonical identity UUID>` and an email that,
    behind `service:`, is a canonical principal, plus the certified-identity
    extension, which must be critical. A SAN of the profile's shape without the
    extension, the extension beside a single-URI SAN, or the extension marked
    non-critical is `INVALID_HEADER`, as is any other SAN.

    This is the first code to touch `certificate.extensions`; `_parseExtensions`
    is what makes that access safe.
    """
    extensions = _parseExtensions(certificate)
    try:
        extension = extensions.get_extension_for_class(x509.SubjectAlternativeName)
    except x509.ExtensionNotFound:
        raise InvalidServiceTokenError(
            VerificationFailureReason.INVALID_HEADER
        ) from None
    try:
        profileExtension = extensions.get_extension_for_oid(_CERTIFIED_IDENTITY_OID)
    except x509.ExtensionNotFound:
        profileExtension = None
    uris = extension.value.get_values_for_type(x509.UniformResourceIdentifier)
    emails = extension.value.get_values_for_type(x509.RFC822Name)

    if profileExtension is None:
        if len(uris) != 1 or len(extension.value) != 1:
            raise InvalidServiceTokenError(VerificationFailureReason.INVALID_HEADER)
        return _parseCertifiedPrincipal(uris[0]), None

    if (
        not profileExtension.critical
        or len(extension.value) != 2
        or len(uris) != 1
        or len(emails) != 1
    ):
        raise InvalidServiceTokenError(VerificationFailureReason.INVALID_HEADER)
    principal = _parseCertifiedPrincipal(f"{_SERVICE_URI_PREFIX}{emails[0]}")
    identityUuid = _parseCanonicalUuid(
        _stripServicePrefix(uris[0]),
    )
    decoded = _decodeCertifiedIdentityExtension(profileExtension.value.value)
    return principal, CertifiedIdentity(
        identityUuid=identityUuid,
        organizationId=decoded.organizationId,
        binding=decoded.binding,
        grantId=decoded.grantId,
        actor=decoded.actor,
        chainLength=decoded.chainLength,
    )


def _parseCertifiedPrincipal(raw: str) -> ServicePrincipal:
    try:
        return parseServicePrincipal(raw)
    except InvalidServiceTokenError:
        raise InvalidServiceTokenError(
            VerificationFailureReason.INVALID_HEADER
        ) from None


def _stripServicePrefix(raw: str) -> str:
    if not raw.startswith(_SERVICE_URI_PREFIX):
        raise InvalidServiceTokenError(VerificationFailureReason.INVALID_HEADER)
    return raw[len(_SERVICE_URI_PREFIX) :]


def _parseCanonicalUuid(raw: str) -> uuid.UUID:
    """A lowercase canonical UUID string, or `INVALID_HEADER`."""
    try:
        parsed = uuid.UUID(raw)
    except ValueError:
        raise InvalidServiceTokenError(
            VerificationFailureReason.INVALID_HEADER
        ) from None
    if str(parsed) != raw:
        raise InvalidServiceTokenError(VerificationFailureReason.INVALID_HEADER)
    return parsed


# DER tags of the certified-identity extension value.
_DER_SEQUENCE = 0x30
_DER_UTF8_STRING = 0x0C
_DER_NULL = 0x05
_DER_INTEGER = 0x02


def _encodeDerLength(length: int) -> bytes:
    if length < 0x80:
        return bytes((length,))
    body = length.to_bytes((length.bit_length() + 7) // 8, "big")
    return bytes((0x80 | len(body),)) + body


def _encodeDer(tag: int, content: bytes) -> bytes:
    return bytes((tag,)) + _encodeDerLength(len(content)) + content


def _encodeDerPositiveInteger(value: int) -> bytes:
    """A minimal two's-complement DER INTEGER for `value >= 1`."""
    return _encodeDer(_DER_INTEGER, value.to_bytes((value.bit_length() + 8) // 8, "big"))


def _encodeCertifiedIdentityExtension(identity: CertifiedIdentity) -> bytes:
    """The extension value: `SEQUENCE { UTF8String, UTF8String, UTF8String | NULL
    [, UTF8String, INTEGER] }`.

    `organization_id` and `grant_id` are canonical UUID strings, exactly as the
    token claims carry them, so equality between claim and certificate is a
    string comparison; an absent `grant_id` is a DER NULL, as it is a JSON null
    in the token. The two optional trailing members, `actor` and
    `chain_length`, are written for a `PERMIT` binding only, so every other
    certificate keeps the three-member encoding it always had.
    """
    grantMember = (
        _encodeDer(_DER_NULL, b"")
        if identity.grantId is None
        else _encodeDer(_DER_UTF8_STRING, str(identity.grantId).encode("utf-8"))
    )
    permitMembers = b""
    if identity.binding is TokenBinding.PERMIT:
        permitMembers = _encodeDer(
            _DER_UTF8_STRING, identity.actor.encode("utf-8")
        ) + _encodeDerPositiveInteger(identity.chainLength)
    return _encodeDer(
        _DER_SEQUENCE,
        _encodeDer(_DER_UTF8_STRING, str(identity.organizationId).encode("utf-8"))
        + _encodeDer(_DER_UTF8_STRING, identity.binding.value.encode("utf-8"))
        + grantMember
        + permitMembers,
    )


def _readDer(data: bytes, offset: int) -> tuple[int, bytes, int]:
    """One TLV at `offset`: `(tag, content, next offset)`, or `INVALID_HEADER`."""
    if offset + 2 > len(data):
        raise InvalidServiceTokenError(VerificationFailureReason.INVALID_HEADER)
    tag = data[offset]
    first = data[offset + 1]
    offset += 2
    if first < 0x80:
        length = first
    else:
        width = first & 0x7F
        if width == 0 or offset + width > len(data):
            raise InvalidServiceTokenError(VerificationFailureReason.INVALID_HEADER)
        length = int.from_bytes(data[offset : offset + width], "big")
        offset += width
    if offset + length > len(data):
        raise InvalidServiceTokenError(VerificationFailureReason.INVALID_HEADER)
    return tag, data[offset : offset + length], offset + length


def _decodeCertifiedIdentityExtension(value: bytes) -> CertifiedIdentity:
    """Read the extension value strictly; anything else is `INVALID_HEADER`.

    Strict means canonical: the parsed members are re-encoded and must equal
    the bytes that arrived, so a non-minimal length, a trailing byte or a
    member of another type is refused without being enumerated. Three members
    is every binding but `PERMIT`; five is `PERMIT`, and `CertifiedIdentity`
    refuses either count paired with the other kind of binding. The returned
    identity's `identityUuid` is a placeholder; the SAN carries the real one.
    """
    tag, body, end = _readDer(value, 0)
    if tag != _DER_SEQUENCE or end != len(value):
        raise InvalidServiceTokenError(VerificationFailureReason.INVALID_HEADER)
    members: list[tuple[int, bytes]] = []
    offset = 0
    while offset < len(body):
        memberTag, memberContent, offset = _readDer(body, offset)
        members.append((memberTag, memberContent))
    if len(members) not in (3, 5):
        raise InvalidServiceTokenError(VerificationFailureReason.INVALID_HEADER)
    (orgTag, orgBytes), (bindingTag, bindingBytes), (grantTag, grantBytes) = members[:3]
    actor: str | None = None
    chainLength: int | None = None
    if len(members) == 5:
        (actorTag, actorBytes), (chainTag, chainBytes) = members[3:]
        if actorTag != _DER_UTF8_STRING or chainTag != _DER_INTEGER or not chainBytes:
            raise InvalidServiceTokenError(VerificationFailureReason.INVALID_HEADER)
        actor = actorBytes.decode("utf-8")
        chainLength = int.from_bytes(chainBytes, "big", signed=True)
    if orgTag != _DER_UTF8_STRING or bindingTag != _DER_UTF8_STRING:
        raise InvalidServiceTokenError(VerificationFailureReason.INVALID_HEADER)
    organizationId = _parseCanonicalUuid(orgBytes.decode("utf-8"))
    try:
        binding = TokenBinding(bindingBytes.decode("utf-8"))
    except ValueError:
        raise InvalidServiceTokenError(
            VerificationFailureReason.INVALID_HEADER
        ) from None
    if grantTag == _DER_NULL and not grantBytes:
        grantId = None
    elif grantTag == _DER_UTF8_STRING:
        grantId = _parseCanonicalUuid(grantBytes.decode("utf-8"))
    else:
        raise InvalidServiceTokenError(VerificationFailureReason.INVALID_HEADER)
    try:
        identity = CertifiedIdentity(
            identityUuid=uuid.UUID(int=0),
            organizationId=organizationId,
            binding=binding,
            grantId=grantId,
            actor=actor,
            chainLength=chainLength,
        )
    except ValueError:
        raise InvalidServiceTokenError(
            VerificationFailureReason.INVALID_HEADER
        ) from None
    if _encodeCertifiedIdentityExtension(identity) != value:
        raise InvalidServiceTokenError(VerificationFailureReason.INVALID_HEADER)
    return identity


def _parseIssuedPrincipal(principal: str) -> ServicePrincipal:
    try:
        return parseServicePrincipal(principal)
    except InvalidServiceTokenError:
        raise ValueError(f"{principal!r} is not a canonical service principal") from None


def _asUtc(value: datetime) -> datetime:
    if value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)
