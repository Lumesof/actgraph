"""The Service Identity Manager anchors the Security Controller pins, read from a file.

Security Controller design §8.6: the anchors reach this process as a file and
are never fetched by it. Whoever acts as Cluster Manager provisions them as the
ConfigMap `security-controller-trust` in the control namespace, and the
Deployment mounts it read-only at `--trust-dir`. The file is read once, at
startup: a rotation rolls the pod through the `lumesof.dev/trust-hash`
annotation, and the new process reads the new file. The file is neither a
secret nor a token, so nothing here is wrapped, and a parse failure is a
deployment fault rather than a security event.

`sim-anchors.pem` holds one or more Service Identity Manager issuer public
keys, each a PEM `PUBLIC KEY` block. More than one is the normal state during a
backend key rotation: the old anchor still has to verify tokens minted under
certificates it issued, so the file carries both until the last of those
expires. They are the trust anchors of the Flow Server authentication in §8.3.

Capability keys are discovered, not provisioned: the Capability Token Service's
keys are read through the CTS client (`--cts-base-url`) by the key cache the
process starts with, never from this directory. Any other file in it is
ignored.
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey
from cryptography.hazmat.primitives.serialization import load_pem_public_key

__all__ = [
    "SIM_ANCHORS_FILE_NAME",
    "TrustMaterial",
    "TrustMaterialError",
    "loadTrustMaterial",
]

SIM_ANCHORS_FILE_NAME = "sim-anchors.pem"

_PEM_BEGIN = "-----BEGIN PUBLIC KEY-----"
_PEM_END = "-----END PUBLIC KEY-----"


class TrustMaterialError(Exception):
    """The mounted trust material is missing, unreadable, or inconsistent.

    Raised on the startup path, before the health server binds, for the same
    reason an unreadable cluster secret is: a Security Controller that cannot
    verify Flow Server's bearer cannot admit anything, and a pod that answers
    health while unable to do its job is worse than one that never came up.
    """


@dataclass(frozen=True)
class TrustMaterial:
    """Everything §8.6 provisions as a file, parsed."""

    #: Service Identity Manager issuer anchors, in file order.
    sim_anchors: tuple[Ed25519PublicKey, ...]


def loadTrustMaterial(trust_dir: Path) -> TrustMaterial:
    """Read and validate `sim-anchors.pem` in the mounted trust directory.

    Only that file is read; any other file in the directory is ignored.
    """
    directory = Path(trust_dir)
    anchors = _loadSimAnchors(directory / SIM_ANCHORS_FILE_NAME)
    return TrustMaterial(sim_anchors=anchors)


def _loadSimAnchors(path: Path) -> tuple[Ed25519PublicKey, ...]:
    text = _readText(path)
    blocks = _splitPemBlocks(text, path=path)
    anchors: list[Ed25519PublicKey] = []
    for block in blocks:
        try:
            key = load_pem_public_key(block.encode("ascii"))
        except (ValueError, TypeError) as error:
            raise TrustMaterialError(
                f"{path} holds a PUBLIC KEY block that is not a readable public key"
            ) from error
        if not isinstance(key, Ed25519PublicKey):
            raise TrustMaterialError(
                f"{path} holds a {type(key).__name__} public key; Service Identity "
                f"Manager anchors are Ed25519"
            )
        anchors.append(key)
    if not anchors:
        raise TrustMaterialError(
            f"{path} holds no {_PEM_BEGIN!r} block; at least one Service Identity "
            f"Manager anchor is required"
        )
    return tuple(anchors)


def _splitPemBlocks(text: str, *, path: Path) -> list[str]:
    """Every `PUBLIC KEY` block in the file, in order.

    `load_pem_public_key` reads exactly one key and ignores whatever follows it,
    so a rotation file carrying the old and the new anchor would silently pin
    only the first. Splitting here is what makes the second one reachable.
    """
    blocks: list[str] = []
    remaining = text
    while True:
        beginIndex = remaining.find(_PEM_BEGIN)
        if beginIndex < 0:
            return blocks
        endIndex = remaining.find(_PEM_END, beginIndex)
        if endIndex < 0:
            raise TrustMaterialError(
                f"{path} holds a PUBLIC KEY block with no {_PEM_END!r} line"
            )
        endIndex += len(_PEM_END)
        blocks.append(remaining[beginIndex:endIndex] + "\n")
        remaining = remaining[endIndex:]


def _readText(path: Path) -> str:
    try:
        return path.read_text(encoding="utf-8")
    except OSError as error:
        raise TrustMaterialError(
            f"the trust material file {path} could not be read: {error}"
        ) from error
