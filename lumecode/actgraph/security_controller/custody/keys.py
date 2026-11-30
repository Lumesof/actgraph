"""Key generation, CSR construction, and key wrapping for the Security Controller.

This module holds the cryptographic half of key custody described in
`//lumecode/actgraph/security_controller/SECURITY_CONTROLLER_DESIGN.md` §5, and
supports the three invariants of §3: the operational key is generated here, the
exact CSR bytes persisted for retry are produced here, and the check that a
returned certificate really belongs to the persisted private key lives here.

Nothing in this module logs key material. The wrapped form is opaque bytes to
every caller; only `unwrap` turns it back into a key.
"""

from __future__ import annotations

from typing import Callable, Optional, Protocol
import os
import uuid

from cryptography import x509
from cryptography.exceptions import InvalidTag, UnsupportedAlgorithm
from cryptography.hazmat.primitives import hashes
from cryptography.hazmat.primitives.asymmetric import ed25519
from cryptography.hazmat.primitives.asymmetric.types import PrivateKeyTypes
from cryptography.hazmat.primitives.kdf.hkdf import HKDF
from cryptography.hazmat.primitives.ciphers.aead import AESGCM
from cryptography.hazmat.primitives.serialization import (
    Encoding,
    NoEncryption,
    PrivateFormat,
    PublicFormat,
    load_der_private_key,
)

from lumecode.iam.service_identity_tokens.delegation import (
    parseDelegationCertificate,
)

# Imported, not restated. `contract.py` owns these templates precisely because
# modules above it have to agree, and its own comment names this one: "the
# Security Controller's own custody module builds its CSR subject from it". The
# image-puller's is shared with Cluster Manager's image-pull route. Re-exported
# under the same names so every caller that already spells them here keeps
# working, and so there is still exactly one definition of each.
from lumecode.iam.service_identity_tokens.contract import (
    IMAGE_PULLER_PRINCIPAL_TEMPLATE,
    InvalidServiceTokenError,
    SECURITY_CONTROLLER_PRINCIPAL_TEMPLATE,
)

# Flow Server has no such shared owner: nothing in the token stack derives an
# audience or a bootstrap subject from it, so it stays a literal here.
FLOW_SERVER_PRINCIPAL_TEMPLATE = "service:flow-server@{cluster_id}-cluster.lumesof.dev"

# Ed25519 private and public keys are both 32 bytes.
_RAW_PRIVATE_KEY_BYTES = 32
# AES-GCM: 96-bit nonce, 128-bit tag. Both are the library defaults and are
# baked into the wrap scheme name, so a change of either is a new scheme.
_NONCE_BYTES = 12
_TAG_BYTES = 16
_MINIMUM_CLUSTER_SECRET_BYTES = 16
_WRAP_KEY_INFO = b"lumesof-security-controller-key-wrap-v1"


class KeyUnwrapError(Exception):
    """The wrapped key did not decrypt: wrong cluster secret, or corruption.

    Never swallowed and never downgraded to "return some key". An unwrap that
    silently produced the wrong key would enroll a cluster against a key it
    cannot prove possession of.
    """


class WrapSchemeMismatchError(Exception):
    """A stored row names a wrap scheme this wrapper does not implement.

    The row's `wrap_scheme` column says which algorithm produced its
    `wrapped_private_key`, and only the wrapper that implements that scheme can
    reverse it. Handing the bytes to a different wrapper does not fail cleanly:
    AES-GCM answers with `InvalidTag`, which `unwrap` reports as the wrong
    cluster secret or a corrupted row, and an operator would go looking for a
    Secret that is in fact perfectly correct. Comparing the names first is what
    keeps the diagnosis honest once a second scheme exists (design §5).

    Terminal for the row as it stands: no retry re-derives a key the running
    binary cannot produce.
    """

    def __init__(self, *, expected: str, found: str) -> None:
        super().__init__(
            f"the row is wrapped under scheme {found!r}, but this Security "
            f"Controller wraps under {expected!r}; it cannot unwrap the key"
        )
        self.expected = expected
        self.found = found


def securityControllerPrincipal(cluster_id: uuid.UUID) -> str:
    """The principal a cluster's Security Controller authenticates as."""
    return SECURITY_CONTROLLER_PRINCIPAL_TEMPLATE.format(cluster_id=cluster_id)


def flowServerPrincipal(cluster_id: uuid.UUID) -> str:
    """The principal a cluster's Flow Server authenticates as."""
    return FLOW_SERVER_PRINCIPAL_TEMPLATE.format(cluster_id=cluster_id)


def imagePullerPrincipal(cluster_id: uuid.UUID) -> str:
    """The principal a cluster's image pulls authenticate as (design §6)."""
    return IMAGE_PULLER_PRINCIPAL_TEMPLATE.format(cluster_id=cluster_id)


def generateOperationalKey() -> ed25519.Ed25519PrivateKey:
    """Generate a fresh Ed25519 operational key. It never leaves this process."""
    return ed25519.Ed25519PrivateKey.generate()


def buildCsr(
    *, private_key: ed25519.Ed25519PrivateKey, subject_principal: str
) -> bytes:
    """Build the DER PKCS#10 CSR the Service Identity Manager certifies.

    The subject is an empty `x509.Name` and the principal travels in a critical
    subject alternative name holding exactly one URI, because a Lumesof
    principal is longer than the 64-byte X.509 common-name limit. Signing with
    the key itself is the proof of possession the backend verifies.

    The returned bytes are the bytes to persist: enrollment idempotency is
    keyed on their hash, so a retry must send these exact bytes again
    (design §3, invariant 2).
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


def certificateMatchesKey(
    *, certificate_der: bytes, private_key: PrivateKeyTypes
) -> bool:
    """Whether an issued certificate certifies `private_key`'s public key.

    Design §3, invariant 3: verify before trusting. A certificate over any
    other key, or over a key of another algorithm, is not ours; both answer
    `False`. Bytes that are not a certificate at all are a different failure
    and raise `ValueError`.

    The comparison is over the DER `SubjectPublicKeyInfo`, which names the
    algorithm (and, for EC, the curve) as well as the key, so it holds for the
    Ed25519 keys of §3 and §6 and for the EC P-256 origin key of §6.1 alike.
    """
    certificate = x509.load_der_x509_certificate(certificate_der)
    return certificate.public_key().public_bytes(
        Encoding.DER, PublicFormat.SubjectPublicKeyInfo
    ) == private_key.public_key().public_bytes(
        Encoding.DER, PublicFormat.SubjectPublicKeyInfo
    )


#: The refusal `delegationCertificateRefusal` returns for a certificate that
#: parses as a delegation leaf but certifies some other key. The profile
#: reasons it returns otherwise are `VerificationFailureReason` values, so this
#: is deliberately not one of them: they say the bytes are not a leaf, and this
#: says they are a leaf belonging to somebody else.
CERTIFICATE_KEY_MISMATCH_REASON = "key_mismatch"


def delegationCertificateRefusal(
    *, certificate_der: bytes, private_key: ed25519.Ed25519PrivateKey
) -> Optional[str]:
    """Why this certificate must not be persisted, or `None` if it may be.

    The one gate every persist site runs before writing a certificate the
    Service Identity Manager returned: enrollment, renewal, workload
    certification and Flow Server certification. Design §3 invariant 3 says
    verify before storing, and `certificateMatchesKey` alone only verifies half
    of it -- a certificate over the right key that is not a delegation leaf is
    stored happily and then fails at the point of *use*, inside the minter,
    with `ValueError: invalid_header`. That is the wrong place for it to fail:
    the minter runs on a renewal tick, in the token exchange serving a pod, and
    in health reporting, so a certificate SIM should never have issued becomes
    a supervisor restart loop or an `UNKNOWN` to a workload, minutes to hours
    after the write that caused it.

    Two checks, in this order and no others:

    - `parseDelegationCertificate`, the parser the minter itself uses. Not a
      second copy of identity design §4.1's rules -- a second copy is a rule
      set that can disagree with the one that decides. It is also what makes
      the key check below safe, since it establishes the bytes are a
      certificate at all; `certificateMatchesKey` raises `ValueError` on bytes
      that are not.
    - `certificateMatchesKey`, unchanged, and still the invariant-3 check.

    A reason rather than an exception because each site has to answer
    differently: renewal retries, workload certification skips one principal,
    enrollment refuses. Returning the reason leaves that decision where it
    belongs and keeps the rule in one place.
    """
    try:
        parseDelegationCertificate(certificate_der)
    except InvalidServiceTokenError as error:
        return error.reason.value
    if not certificateMatchesKey(
        certificate_der=certificate_der, private_key=private_key
    ):
        return CERTIFICATE_KEY_MISMATCH_REASON
    return None


def csrMatchesKey(
    *, csr_der: bytes, private_key: ed25519.Ed25519PrivateKey
) -> bool:
    """Whether `csr_der` is a well-formed CSR that `private_key` can replay.

    The ways the persisted enrollment bytes can be provably useless are all
    answered here, and all with `False`: the bytes do not parse as a PKCS#10
    CSR in DER, the algorithm identifiers name something `cryptography` will
    not touch, the CSR's self-signature does not verify, or the CSR certifies a
    public key other than this private key's. Nothing else is checked -- the
    subject and extensions are the backend's business.

    This is the local half of the enrollment recovery carve-out in design §3,
    invariant 2. It runs before the first enrollment request precisely so a
    corrupted row is diagnosed here, where the identity can still be replaced,
    rather than as an opaque rejection from the Service Identity Manager that
    no number of retries can clear. That is why it answers `False` rather than
    raising, for every input: a byte flipped inside an algorithm OID makes
    `x509` raise `UnsupportedAlgorithm` from `is_signature_valid`, and letting
    that escape would reinstate exactly the crash loop this check removes.
    """
    try:
        csr = x509.load_der_x509_csr(csr_der)
        if not csr.is_signature_valid:
            return False
        csrPublicKey = csr.public_key()
    except (ValueError, UnsupportedAlgorithm):
        return False
    if not isinstance(csrPublicKey, ed25519.Ed25519PublicKey):
        return False
    return (
        csrPublicKey.public_bytes_raw()
        == private_key.public_key().public_bytes_raw()
    )


class KeyWrapper(Protocol):
    """How an operational private key is protected at rest.

    Envelope encryption against a cloud KMS is the intended successor
    implementation; this interface exists so that change touches neither the
    schema nor any caller (design §5).
    """

    scheme: str  # persisted in the wrap_scheme column
    #: The scheme `wrapPkcs8` writes, for a key that is not Ed25519 (the
    #: origin key of design §6.1). Persisted in the wrap_scheme column too.
    PKCS8_SCHEME: str

    def wrap(self, private_key: ed25519.Ed25519PrivateKey) -> bytes: ...

    def unwrap(self, wrapped: bytes) -> ed25519.Ed25519PrivateKey: ...

    def wrapPkcs8(self, private_key: PrivateKeyTypes) -> bytes: ...

    def unwrapPkcs8(self, wrapped: bytes) -> PrivateKeyTypes: ...


def unwrapRecord(
    wrapper: KeyWrapper, *, wrapped_private_key: bytes, wrap_scheme: str
) -> ed25519.Ed25519PrivateKey:
    """Unwrap a stored row's key, refusing a scheme this wrapper does not own.

    Every read of a `wrapped_private_key` column goes through here rather than
    calling `wrapper.unwrap` directly, so the scheme comparison exists once
    instead of at each of the eleven call sites. The comparison happens
    *before* any decryption is attempted: a mismatch is a fact about the two
    names, and letting the cipher speak first would only turn it into
    `KeyUnwrapError`.
    """
    if wrap_scheme != wrapper.scheme:
        raise WrapSchemeMismatchError(expected=wrapper.scheme, found=wrap_scheme)
    return wrapper.unwrap(wrapped_private_key)


def unwrapPkcs8Record(
    wrapper: KeyWrapper, *, wrapped_private_key: bytes, wrap_scheme: str
) -> PrivateKeyTypes:
    """`unwrapRecord` for a row wrapped with `wrapPkcs8`.

    The same refusal, in the same place: a row naming any scheme other than
    the wrapper's `PKCS8_SCHEME` -- the raw-key v1 scheme included -- raises
    `WrapSchemeMismatchError` before any decryption is attempted.
    """
    if wrap_scheme != wrapper.PKCS8_SCHEME:
        raise WrapSchemeMismatchError(
            expected=wrapper.PKCS8_SCHEME, found=wrap_scheme
        )
    return wrapper.unwrapPkcs8(wrapped_private_key)


#: The sentinel `unwrapInPass` returns instead of a key. `None` rather than a
#: raise, because every caller of `unwrapInPass` is inside a pass that must
#: keep going: an unreadable row is one identity's problem, and letting it
#: escape costs every other identity in the same pass its turn.
BLOCKED_BY_WRAP_SCHEME = None


def unwrapInPass(
    wrapper: KeyWrapper,
    *,
    wrapped_private_key: bytes,
    wrap_scheme: str,
    site: str,
    principal: str,
    damper: set[tuple[str, str]],
    on_blocked: Callable[[WrapSchemeMismatchError], None],
) -> Optional[ed25519.Ed25519PrivateKey]:
    """`unwrapRecord` for a key read inside a repeating pass.

    Every unwrap that happens on a timer -- renewal, Flow Server certification,
    workload issuance and renewal -- goes through here rather than calling
    `unwrapRecord` directly, because all of them need the same three things and
    none of them can afford to get one of the three wrong:

    - **A scheme mismatch must not escape.** These calls sit inside loops that
      the supervisor restarts. Raising means reading the same unreadable row on
      the next tick and raising again, forever, since only a re-wrap migration
      or the peer binary that implements the row's scheme can move it. So the
      failure becomes `BLOCKED_BY_WRAP_SCHEME` and the caller decides what a
      blocked row means for its own pass.
    - **The ERROR must be emitted once, not once per tick.** `damper` holds the
      `(site, principal)` pairs already reported, and `on_blocked` runs only
      for a pair that is not in it. Keying on the pair rather than on the
      principal alone is what keeps two different reads of the *same* key --
      the Security Controller's own key is read by four sites -- from silencing
      each other, so an operator still learns which pass stopped.
    - **`KeyUnwrapError` must still escape.** A key that does not decrypt under
      the right scheme is corruption or the wrong cluster secret, which is not
      what this helper is damping, and swallowing it here would hide it behind
      a "blocked" that names the wrong cause.

    `damper` is owned by the caller -- one set per long-lived component -- so
    the set lives as long as the pass does and is never cleared: the only ways
    out of a scheme mismatch replace the process.
    """
    try:
        return unwrapRecord(
            wrapper,
            wrapped_private_key=wrapped_private_key,
            wrap_scheme=wrap_scheme,
        )
    except WrapSchemeMismatchError as error:
        if (site, principal) not in damper:
            damper.add((site, principal))
            on_blocked(error)
        return BLOCKED_BY_WRAP_SCHEME


class ClusterSecretKeyWrapper:
    """AES-256-GCM wrapping under a key derived from the cluster secret.

    `cluster_secret` is provisioned by Cluster Manager and delivered as a
    Kubernetes Secret in the cluster's control namespace. Whoever can read both
    that Secret and the Security database can unwrap the identity key; design
    §5 states that consequence and §8.2 the isolation it depends on.
    """

    scheme = "cluster-secret-aes256gcm-v1"
    #: Nonce || AES-256-GCM over the key's PKCS#8 DER, under the same derived
    #: key as `scheme`. A second scheme because v1 holds exactly 32 raw bytes,
    #: which is an Ed25519 key and cannot hold an EC one (design §5).
    PKCS8_SCHEME = "cluster-secret-aes256gcm-pkcs8-v1"

    def __init__(self, *, cluster_secret: bytes) -> None:
        if len(cluster_secret) < _MINIMUM_CLUSTER_SECRET_BYTES:
            raise ValueError(
                f"cluster secret must be at least {_MINIMUM_CLUSTER_SECRET_BYTES} "
                f"bytes, got {len(cluster_secret)}"
            )
        derived = HKDF(
            algorithm=hashes.SHA256(),
            length=32,
            salt=None,
            info=_WRAP_KEY_INFO,
        ).derive(cluster_secret)
        self._aead = AESGCM(derived)

    def wrap(self, private_key: ed25519.Ed25519PrivateKey) -> bytes:
        """Nonce || AES-256-GCM(raw 32-byte private key). No associated data."""
        nonce = os.urandom(_NONCE_BYTES)
        ciphertext = self._aead.encrypt(
            nonce, private_key.private_bytes_raw(), None
        )
        return nonce + ciphertext

    def unwrap(self, wrapped: bytes) -> ed25519.Ed25519PrivateKey:
        """Reverse `wrap`. Raises `KeyUnwrapError` rather than returning a key."""
        if len(wrapped) < _NONCE_BYTES + _TAG_BYTES + _RAW_PRIVATE_KEY_BYTES:
            raise KeyUnwrapError(
                f"wrapped key is {len(wrapped)} bytes, too short to be a wrapped "
                f"Ed25519 private key"
            )
        nonce = wrapped[:_NONCE_BYTES]
        ciphertext = wrapped[_NONCE_BYTES:]
        try:
            raw = self._aead.decrypt(nonce, ciphertext, None)
        except InvalidTag as error:
            raise KeyUnwrapError(
                "wrapped key failed authentication: wrong cluster secret or "
                "corrupted ciphertext"
            ) from error
        return ed25519.Ed25519PrivateKey.from_private_bytes(raw)

    def wrapPkcs8(self, private_key: PrivateKeyTypes) -> bytes:
        """Nonce || AES-256-GCM(PKCS#8 DER of the key). No associated data."""
        nonce = os.urandom(_NONCE_BYTES)
        ciphertext = self._aead.encrypt(
            nonce,
            private_key.private_bytes(
                Encoding.DER, PrivateFormat.PKCS8, NoEncryption()
            ),
            None,
        )
        return nonce + ciphertext

    def unwrapPkcs8(self, wrapped: bytes) -> PrivateKeyTypes:
        """Reverse `wrapPkcs8`. Raises `KeyUnwrapError` rather than returning a key.

        Bytes that decrypt but are not PKCS#8 DER -- a v1 row's raw Ed25519
        key, say, handed here under the wrong scheme name -- are refused as
        well: the plaintext must parse as a private key, not merely decrypt.
        """
        if len(wrapped) < _NONCE_BYTES + _TAG_BYTES + 1:
            raise KeyUnwrapError(
                f"wrapped key is {len(wrapped)} bytes, too short to be a wrapped "
                f"PKCS#8 private key"
            )
        nonce = wrapped[:_NONCE_BYTES]
        ciphertext = wrapped[_NONCE_BYTES:]
        try:
            der = self._aead.decrypt(nonce, ciphertext, None)
        except InvalidTag as error:
            raise KeyUnwrapError(
                "wrapped key failed authentication: wrong cluster secret or "
                "corrupted ciphertext"
            ) from error
        try:
            return load_der_private_key(der, password=None)
        except (ValueError, TypeError, UnsupportedAlgorithm) as error:
            raise KeyUnwrapError(
                "wrapped key decrypted but is not a PKCS#8 private key"
            ) from error
