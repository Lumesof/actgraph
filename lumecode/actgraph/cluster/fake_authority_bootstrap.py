"""What Cluster Manager would provision, done locally for `fake` mode.

Security Controller design §8.1 and §8.7: in `lumesof` mode Cluster Manager
holds the identity authority's keys, mints the Security Controller's bootstrap
token, generates the per-cluster wrapping secret and hands the cluster the trust
material to pin. In `fake` mode there is no Cluster Manager and no managed
backend -- the authority is a pod in the cluster's own control namespace -- so
`lumectl`'s deploy path does all four, and this module is the part of it that
touches keys.

Everything here is deliberately free of Kubernetes and of `DeployRequest`. The
orchestrator decides *when* a key is generated, read back, or applied; this
module only knows how to make one, encode one, and mint the credential
identity design §6.2 describes:

    generate an ephemeral Ed25519 key, issue a delegation certificate for the
    cluster's Security Controller principal under the authority's root key,
    mint an access token with that pair, and discard the private half.

The ephemeral key never leaves the function, which is the whole point: the
token that survives is a bearer credential for two hours with one scope, not a
key the deploy path could accidentally persist.

The §6.2 sequence itself is **not** here. It lives in
`//lumecode/iam/service_identity_tokens:bootstrap`, which is the library
Service Identity Manager adopts, and both this deploy path and the SIM API's
test scenarios call it: two implementations of one credential format would have
to keep agreeing about the certificate profile, the scope and the lifetime cap
forever, with nothing checking that they did. What is left here is the key and
trust-material handling a `fake`-mode deploy needs and nobody else does.
"""

from __future__ import annotations

from dataclasses import dataclass
import base64
import secrets
import uuid

# Re-exported here, beside `FAKE_AUTHORITY_ISSUER_COMMON_NAME`; defined in a
# module of its own so the render path can import it without `cryptography`.
from lumecode.actgraph.cluster.fake_authority_identity import (
    FAKE_AUTHORITY_IDENTITY_AUDIENCE,
    FAKE_AUTHORITY_SERVICES_AUDIENCE,
    FAKE_TOKEN_ENV,
)
from cryptography.hazmat.primitives.asymmetric.ed25519 import (
    Ed25519PrivateKey,
    Ed25519PublicKey,
)
from cryptography.hazmat.primitives.serialization import (
    Encoding,
    NoEncryption,
    PrivateFormat,
    PublicFormat,
    load_pem_private_key,
)

__all__ = [
    "CLUSTER_SECRET_BYTES",
    "FAKE_AUTHORITY_IDENTITY_AUDIENCE",
    "FAKE_AUTHORITY_ISSUER_COMMON_NAME",
    "FAKE_AUTHORITY_SERVICES_AUDIENCE",
    "FAKE_TOKEN_ENV",
    "FAKE_ORGANIZATION_NAMESPACE_URL",
    "FIXED_CAPABILITY_TOKEN_BYTES",
    "FakeAuthorityKeys",
    "buildSimAnchorsPem",
    "defaultFakeOrganizationId",
    "encodePrivateKeyPem",
    "generateClusterSecret",
    "generateFakeAuthorityKeys",
    "generateFixedCapabilityToken",
    "loadPrivateKeyPem",
]

#: The fixed capability token's size before encoding. The same 32 bytes the
#: wrapping secret gets, and for the same reason: it is a bearer credential
#: whose only defence is being unguessable.
FIXED_CAPABILITY_TOKEN_BYTES = 32

#: The wrapping secret's size. `_validateSecurityControllerBootstrapInputs`
#: requires at least 32 decoded bytes; nothing wants more.
CLUSTER_SECRET_BYTES = 32

#: The common name on the delegation certificate the bootstrap token carries.
#: The name is not verified by anything -- the anchor is the root public key --
#: but it is what an operator reads out of a certificate while debugging, and it
#: should say which authority issued it.
FAKE_AUTHORITY_ISSUER_COMMON_NAME = "fake-service-identity-manager"


#: The namespace a `fake`-mode cluster's organization id is derived in when the
#: operator names none. `uuid.NAMESPACE_URL` with a `lumesof.dev` URL, so the id
#: is stable for a cluster across redeploys -- the fake authority registers the
#: cluster under it and refuses a request naming another organization, so a
#: fresh random one on every deploy would be a new tenant every time.
FAKE_ORGANIZATION_NAMESPACE_URL = uuid.NAMESPACE_URL

@dataclass(frozen=True)
class FakeAuthorityKeys:
    """The Ed25519 key the fake identity authority pod runs on.

    `root` issues delegation certificates and is the cluster's SIM anchor. It
    is the only key the authority holds: job capability tokens are not signed
    in `fake` mode at all -- the cluster has one fixed opaque bearer instead
    (design §8.7) -- so there is no second key to keep, publish or rotate.

    It must survive a redeploy. Every certificate the authority ever issued
    chains to it and the cluster pinned its public half at the first deploy, so
    regenerating it turns the pinned anchors into a key that verifies nothing.

    A dataclass around one field rather than a bare key because the deploy path
    reads it back out of a Secret that could grow a second entry, and because
    the read-back, the refusal and the manifest all name `keys.root` today.
    """

    root: Ed25519PrivateKey


def generateFakeAuthorityKeys() -> FakeAuthorityKeys:
    return FakeAuthorityKeys(root=Ed25519PrivateKey.generate())


def encodePrivateKeyPem(key: Ed25519PrivateKey) -> str:
    """PKCS#8 PEM, unencrypted -- what the authority's `--*-key-path` reads.

    Unencrypted because the file lands in a Kubernetes Secret and the pod has
    no passphrase to hand: the protection is the Secret's own access control,
    and a passphrase stored beside the key protects nothing.
    """
    return key.private_bytes(
        Encoding.PEM, PrivateFormat.PKCS8, NoEncryption()
    ).decode("ascii")


def loadPrivateKeyPem(pem: str | bytes) -> Ed25519PrivateKey:
    """Read a key back from a Secret this module wrote.

    Raises:
        ValueError: when the bytes are not a PEM Ed25519 private key. The
            caller treats that as "there is no usable key here" rather than
            silently generating a new root, which would invalidate every
            certificate the cluster already trusts.
    """
    material = pem.encode("ascii") if isinstance(pem, str) else pem
    key = load_pem_private_key(material, password=None)
    if not isinstance(key, Ed25519PrivateKey):
        raise ValueError(
            f"expected an Ed25519 private key, got {type(key).__name__}"
        )
    return key


def buildSimAnchorsPem(public_key: Ed25519PublicKey) -> str:
    """The root public key as the `PUBLIC KEY` PEM block anchors are read from.

    One block, because a `fake`-mode cluster has exactly one issuer and no
    rotation: the bundle format is the managed authority's, and this is the
    degenerate case of it.
    """
    return public_key.public_bytes(
        Encoding.PEM, PublicFormat.SubjectPublicKeyInfo
    ).decode("ascii")


def generateClusterSecret() -> str:
    """A fresh base64 per-cluster wrapping secret.

    Only ever called when the cluster has none. Once the Security Controller
    has wrapped its operational key under one, a new secret makes that row
    unreadable, and the controller cannot decide between "the secret changed"
    and "the row is corrupt".
    """
    return base64.b64encode(secrets.token_bytes(CLUSTER_SECRET_BYTES)).decode("ascii")


def generateFixedCapabilityToken() -> str:
    """The cluster's one job capability token, in `fake` mode (design §8.7).

    Thirty-two random bytes in URL-safe base64, which is a plain ASCII string
    that survives a Kubernetes Secret, a command line it is never put on, and
    a config file without quoting. Not a JWT and deliberately not shaped like
    one: nothing verifies it, the Security Controller compares it to the copy
    it mounted, and a credential that looked signed would invite somebody to
    try to verify it.

    Generated once per cluster and reused on every redeploy, because the
    Security Controller admits with the value it has mounted and a developer's
    `lumectl` submits with the value it stored.
    """
    return base64.urlsafe_b64encode(
        secrets.token_bytes(FIXED_CAPABILITY_TOKEN_BYTES)
    ).decode("ascii")


def defaultFakeWorkloadIdentity(*, organization_id: str) -> str:
    """The workload identity a `fake`-mode cluster falls back to when none was given.

    `default-wp` exists in every organization and is what the Security
    Controller resolves an operator to when nothing names an identity.
    """
    return f"service:default-wp@{organization_id}-workloads.lumesof.dev"


def defaultFakeOrganizationId(*, cluster_id: str) -> str:
    """The organization a `fake`-mode cluster belongs to when none was given.

    Derived rather than random so it is the same on every deploy of the same
    cluster: the authority registers the cluster under this id at startup and
    refuses requests naming another, so a value that changed between deploys
    would make the cluster a stranger to its own authority.
    """
    return str(
        uuid.uuid5(
            FAKE_ORGANIZATION_NAMESPACE_URL,
            f"lumesof.dev/fake-organization/{cluster_id}",
        )
    )

