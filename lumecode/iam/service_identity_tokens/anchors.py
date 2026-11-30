"""Service Identity Manager trust anchors as PEM text.

Clusters pin the anchors they verify delegation certificates against as one or
more PEM `PUBLIC KEY` (SubjectPublicKeyInfo) blocks concatenated: the
`sim-anchors.pem` file of Security Controller design §8.6. Service Identity
Manager serves the same text from `GetTrustBundle` and keeps its prepublished
and retiring keys in it (SIM design §10). This module is the one reader and the
one writer of that format, so the authority and the clusters cannot disagree
about it (tokens design §7).

`parsePemPublicKeys` accepts exactly what the Security Controller's
`workload/trust.py` accepts block by block -- its `_splitPemBlocks` followed by
the per-block parse in `_loadSimAnchors`: every `-----BEGIN PUBLIC KEY-----`
through the next `-----END PUBLIC KEY-----`, in order, duplicates kept, text
outside the blocks ignored. A BEGIN line with no END after it, a block that is
not a readable public key, and a key that is not Ed25519 are each a
`ValueError`. Text with no block at all is an empty tuple, not an error: whether
an empty set is acceptable is the caller's question. A cluster's trust file
must hold at least one anchor; Service Identity Manager's additional-keys set
may be empty.
"""

from __future__ import annotations

from typing import Sequence

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey
from cryptography.hazmat.primitives.serialization import (
    Encoding,
    PublicFormat,
    load_pem_public_key,
)

__all__ = [
    "parsePemPublicKeys",
    "renderPemPublicKeys",
]

_PEM_BEGIN = "-----BEGIN PUBLIC KEY-----"
_PEM_END = "-----END PUBLIC KEY-----"


def parsePemPublicKeys(pem: str) -> tuple[Ed25519PublicKey, ...]:
    """Every Ed25519 key in `pem`'s `PUBLIC KEY` blocks, in order.

    `load_pem_public_key` reads exactly one key and ignores whatever follows
    it, so a bundle carrying an old and a new anchor would silently yield only
    the first. Splitting first is what makes the second one reachable.
    """
    if not isinstance(pem, str):
        raise ValueError("pem must be text")
    keys: list[Ed25519PublicKey] = []
    remaining = pem
    while True:
        beginIndex = remaining.find(_PEM_BEGIN)
        if beginIndex < 0:
            return tuple(keys)
        endIndex = remaining.find(_PEM_END, beginIndex)
        if endIndex < 0:
            raise ValueError(f"a PUBLIC KEY block has no {_PEM_END!r} line")
        endIndex += len(_PEM_END)
        block = remaining[beginIndex:endIndex] + "\n"
        remaining = remaining[endIndex:]
        try:
            key = load_pem_public_key(block.encode("ascii"))
        except (ValueError, TypeError) as error:
            raise ValueError(
                "a PUBLIC KEY block is not a readable public key"
            ) from error
        if not isinstance(key, Ed25519PublicKey):
            raise ValueError(
                f"a PUBLIC KEY block holds a {type(key).__name__}; Service "
                f"Identity Manager anchors are Ed25519"
            )
        keys.append(key)


def renderPemPublicKeys(keys: Sequence[Ed25519PublicKey]) -> str:
    """`keys` as concatenated SubjectPublicKeyInfo PEM blocks, in order.

    Each block is newline-terminated, so the result is too, and a single key
    renders byte for byte as `cryptography` writes one -- the form a `fake`-mode
    deploy pins. No de-duplication here: which keys belong in a bundle is the
    caller's decision, and this function writes what it is given.
    """
    if isinstance(keys, (str, bytes)):
        raise ValueError("keys must be a sequence of Ed25519 public keys")
    blocks: list[str] = []
    for key in keys:
        if not isinstance(key, Ed25519PublicKey):
            raise ValueError(
                f"keys must be Ed25519 public keys, got {type(key).__name__}"
            )
        blocks.append(
            key.public_bytes(Encoding.PEM, PublicFormat.SubjectPublicKeyInfo).decode(
                "ascii"
            )
        )
    return "".join(blocks)
