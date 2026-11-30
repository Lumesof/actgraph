"""Minting a service access token from the delegation root key itself.

Identity design §6.2 describes one sequence: whoever holds the delegation root
generates an ephemeral Ed25519 key, issues a delegation certificate for a
principal under the root, mints a service access token with the two, and drops
the private half so the token is the only thing that survives. That is what a
Service Identity Manager does when it answers `EnrollSecurityController`, and
it is what `lumectl` does in `fake` mode when it acts as Cluster Manager and
injects a bootstrap token.

It lived twice: once in the cluster deploy path and once in the Service
Identity Manager API's test scenarios. Two implementations of one credential
format is exactly the drift this library exists to prevent -- the halves would
have to keep agreeing about the certificate profile, the scope, and the
lifetime cap forever, with nothing checking that they did. It lives here now,
in the library Service Identity Manager adopts rather than reimplements
(SIM design §8), and both callers use it.

Nothing here holds state, and nothing here is fake: the root key is the
caller's, and the only reason the cluster's copy of it is self-signed is that
in `fake` mode the cluster's operator *is* the identity authority.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Sequence
import secrets
import uuid

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from cryptography.hazmat.primitives.serialization import Encoding
from cryptography import x509

from lumecode.iam.service_identity_tokens.contract import (
    BOOTSTRAP_SCOPE,
    BOOTSTRAP_TOKEN_MAX_LIFETIME_SECONDS,
    SECURITY_CONTROLLER_PRINCIPAL_TEMPLATE,
    CertifiedIdentity,
)
from lumecode.iam.service_identity_tokens.delegation import (
    issueDelegationCertificate,
)
from lumecode.iam.service_identity_tokens.minter import mintServiceAccessToken

__all__ = [
    "BOOTSTRAP_TOKEN_LIFETIME",
    "SelfIssuedServiceAccessToken",
    "buildServicePrincipalCsr",
    "mintBootstrapSecurityControllerToken",
    "mintSelfIssuedServiceAccessToken",
    "securityControllerPrincipal",
]

#: The bootstrap token's lifetime, as the cap the contract already fixes. A
#: cluster gets one attempt at enrolling inside it, and `mintServiceAccessToken`
#: refuses anything longer for this scope, so this is not a second knob.
BOOTSTRAP_TOKEN_LIFETIME = timedelta(seconds=BOOTSTRAP_TOKEN_MAX_LIFETIME_SECONDS)


@dataclass(frozen=True)
class SelfIssuedServiceAccessToken:
    """What the identity design §6.2 sequence leaves behind.

    The token is the credential. The certificate it carries is returned beside
    it because an issuer that records what it certified -- Service Identity
    Manager's `tab_issued_certificates`, class `workload_central` -- has to
    record the certificate it actually minted, not one it reconstructs. It is
    the same DER as the token's `x5c` entry, and `serial_number` is that
    certificate's serial. `expires_at_unix` is the token's `exp`, which is also
    the certificate's `notAfter`: the two share one lifetime.

    The ephemeral private key is deliberately absent. It is what the sequence
    discards.
    """

    token: str
    certificate_der: bytes
    serial_number: int
    expires_at_unix: int


def securityControllerPrincipal(cluster_id: uuid.UUID | str) -> str:
    """The principal a cluster's Security Controller authenticates as.

    Accepts the string form as well as the UUID, because the cluster deploy
    path carries a cluster id as text; a value that is not a UUID is a
    `ValueError` either way rather than a principal nothing will ever accept.
    """
    if not isinstance(cluster_id, uuid.UUID):
        cluster_id = uuid.UUID(str(cluster_id))
    return SECURITY_CONTROLLER_PRINCIPAL_TEMPLATE.format(cluster_id=cluster_id)


def buildServicePrincipalCsr(
    *, private_key: Ed25519PrivateKey, principal: str
) -> bytes:
    """The DER PKCS#10 CSR a delegation issuer certifies.

    An empty subject with the principal in a critical subject alternative name
    URI, because a Lumesof principal is longer than the 64-byte X.509 common
    name limit. The SAN states what the requester asks for; it is not what gets
    certified. `issueDelegationCertificate` reads only the CSR's key and
    self-signature from it and writes the certificate's SAN from its own
    `principal` argument (tokens design §5), so the issuer, not the CSR,
    decides the principal.
    """
    return (
        x509.CertificateSigningRequestBuilder()
        .subject_name(x509.Name([]))
        .add_extension(
            x509.SubjectAlternativeName(
                [x509.UniformResourceIdentifier(principal)]
            ),
            critical=True,
        )
        .sign(private_key, None)
        .public_bytes(Encoding.DER)
    )


def mintSelfIssuedServiceAccessToken(
    *,
    root_key: Ed25519PrivateKey,
    principal: str,
    issuer_common_name: str,
    issuer: str,
    audience: str,
    scopes: Sequence[str],
    lifetime: timedelta,
    now: datetime | None = None,
    serial_number: int | None = None,
    certified_identity: CertifiedIdentity | None = None,
) -> SelfIssuedServiceAccessToken:
    """The identity design §6.2 sequence, once.

    The ephemeral key is generated here, used to sign one token, and dropped:
    the caller never sees it, so there is nothing for it to store, leak, or
    reuse for a second token. What is left is a credential that verifies
    against `root_key`'s public half and expires on its own.

    `serial_number` is random when not given. Positive and distinct within one
    issuer is the whole requirement and nothing verifies against the value, so
    a caller that runs once -- a deploy -- has no counter to keep. A caller that
    records the certificate passes its own, so its record and the certificate
    agree, and reads it back from the result either way.

    `audience` has no default (tokens design §6): several audiences are in use --
    the environment's ordinary audience for every fleet verifier and its
    `services` audience for Service Identity Manager's cluster routes, among
    others (unified design §4.4) -- and a token minted
    for the wrong one is refused by the verifier it is presented to, so every
    caller names the verifier it mints for. `issuer`, the token's `iss`, has
    none either (unified design §4.5): it is the issuing authority's configured
    issuer.

    `certified_identity`, when given, is written into the certificate as the
    OIDC design §16.4 profile, so the token carries the certified claims and
    the `service:<identity UUID>` subject. It is the issuing authority's own
    record of the identity -- the caller holds the root -- never a value taken
    from a request. Without it the certificate has no profile and the token
    keeps the readable subject, which no verifier accepts (SCP design §6.5
    SIM-side gate S12).
    """
    resolvedNow = now if now is not None else datetime.now(timezone.utc)
    resolvedSerial = (
        serial_number if serial_number is not None else secrets.randbits(64) + 1
    )
    nowUnix = int(resolvedNow.timestamp())
    ephemeralKey = Ed25519PrivateKey.generate()
    certificateDer = issueDelegationCertificate(
        csr_der=buildServicePrincipalCsr(
            private_key=ephemeralKey, principal=principal
        ),
        principal=principal,
        issuer_private_key=root_key,
        issuer_common_name=issuer_common_name,
        not_before=resolvedNow,
        lifetime=lifetime,
        serial_number=resolvedSerial,
        certified_identity=certified_identity,
    )
    token = mintServiceAccessToken(
        private_key=ephemeralKey,
        certificate_der=certificateDer,
        subject=principal,
        lifetime=lifetime,
        now_unix=nowUnix,
        audience=audience,
        issuer=issuer,
        scopes=scopes,
    )
    del ephemeralKey
    return SelfIssuedServiceAccessToken(
        token=token,
        certificate_der=certificateDer,
        serial_number=resolvedSerial,
        # `mintServiceAccessToken` sets `exp` to `now_unix` plus the whole
        # seconds of `lifetime`, and refuses any other lifetime, so this is the
        # token's own expiry rather than an estimate of it.
        expires_at_unix=nowUnix + int(lifetime.total_seconds()),
    )


def mintBootstrapSecurityControllerToken(
    *,
    root_key: Ed25519PrivateKey,
    cluster_id: uuid.UUID | str,
    issuer_common_name: str,
    issuer: str,
    audience: str,
    lifetime: timedelta = BOOTSTRAP_TOKEN_LIFETIME,
    now: datetime | None = None,
    serial_number: int | None = None,
    certified_identity: CertifiedIdentity | None = None,
) -> str:
    """The token a cluster's Security Controller enrolls with (identity §6.2).

    `BOOTSTRAP_SCOPE` alone, deliberately: `EnrollSecurityController` is the
    only route that accepts that scope, so a copy of this token can enroll one
    cluster and do nothing else -- it cannot be presented as the operational
    credential the Security Controller mints for itself afterwards.

    Harmless to mint again on a cluster that is already enrolled: the Security
    Controller reads the token only while it holds no identity, and the
    authority refuses a second enrollment regardless.

    Returns the token string alone: its callers -- the `fake`-mode deploy and
    the API scenarios -- hand it to a Security Controller and record nothing.
    An issuer that records the certificate calls
    `mintSelfIssuedServiceAccessToken` itself.

    `audience` is required (tokens design §6): enroll is a Service Identity
    Manager cluster route, which verifies the `services` audience rather than
    the ordinary one (SIM design §8; unified design §4.4), so the caller
    passes the audience of the authority the Security Controller will enroll
    with.

    `certified_identity` is the Security Controller's identity as the root
    holder records it (see `mintSelfIssuedServiceAccessToken`); its
    `organizationId` is the cluster's organization.
    """
    return mintSelfIssuedServiceAccessToken(
        root_key=root_key,
        principal=securityControllerPrincipal(cluster_id),
        issuer_common_name=issuer_common_name,
        issuer=issuer,
        audience=audience,
        scopes=(BOOTSTRAP_SCOPE,),
        lifetime=lifetime,
        now=now,
        serial_number=serial_number,
        certified_identity=certified_identity,
    ).token
