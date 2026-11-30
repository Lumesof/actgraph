"""The published index's objects in GCS: the version manifest and its shards (APP_DESIGN.md section 2.5).

`embed` writes both and `search_tool` reads both, so the format lives here once.

Manifest, `indexes/<index_id>/published.json`:

    {"version": <int>, "shards": [{"shard_id": "<uuid>", "object": "indexes/<index_id>/shards/<shard_id>.json",
                                   "count": <int>}]}

Shard, `indexes/<index_id>/shards/<shard_id>.json`, immutable once sealed:

    {"dim": <int>, "vectors": "<base64 of little-endian float32, count*dim, row-major>",
     "chunks": [{"url": "...", "heading_path": ["..."], "text": "<bounded>"}]}

Row i of `vectors` embeds `chunks[i]`. `embed` L2-normalizes every vector, so
a reader's cosine similarity is a dot product.
"""

from __future__ import annotations

import base64
import json
import struct
from dataclasses import dataclass
from typing import Any, Sequence

FLOAT32_BYTES = 4


class ShardFormatError(ValueError):
    """A manifest or shard object that does not follow this format."""


@dataclass(frozen=True)
class ShardRef:
    shardId: str
    objectName: str
    count: int


@dataclass(frozen=True)
class Manifest:
    version: int
    shards: tuple[ShardRef, ...]


@dataclass(frozen=True)
class Chunk:
    url: str
    headingPath: tuple[str, ...]
    text: str


@dataclass(frozen=True)
class Shard:
    """A decoded shard: `vectors` is the raw little-endian float32 matrix, `len(chunks)` rows of `dim`."""

    dim: int
    vectors: bytes
    chunks: tuple[Chunk, ...]

    def rows(self) -> list[list[float]]:
        """The vectors as Python floats, row by row."""

        values = struct.unpack(f"<{len(self.vectors) // FLOAT32_BYTES}f", self.vectors)
        return [list(values[row * self.dim : (row + 1) * self.dim]) for row in range(len(self.chunks))]


def manifestObjectName(indexId: str) -> str:
    """The manifest's object name for `indexId`."""

    return f"indexes/{indexId}/published.json"


def shardObjectName(indexId: str, shardId: str) -> str:
    """The object name of shard `shardId` of `indexId`."""

    return f"indexes/{indexId}/shards/{shardId}.json"


def encodeManifest(manifest: Manifest) -> bytes:
    return json.dumps(
        {
            "version": manifest.version,
            "shards": [
                {"shard_id": shard.shardId, "object": shard.objectName, "count": shard.count}
                for shard in manifest.shards
            ],
        }
    ).encode("utf-8")


def decodeManifest(data: bytes) -> Manifest:
    document = _loadObject(data, "manifest")
    version = _field(document, "version", int, "manifest")
    if version < 0:
        raise ShardFormatError(f"manifest version {version} is negative")
    shards = []
    for entry in _field(document, "shards", list, "manifest"):
        if not isinstance(entry, dict):
            raise ShardFormatError(f"manifest shard entry is {type(entry).__name__}, not an object")
        count = _field(entry, "count", int, "manifest shard entry")
        if count < 0:
            raise ShardFormatError(f"manifest shard entry count {count} is negative")
        shards.append(
            ShardRef(
                shardId=_field(entry, "shard_id", str, "manifest shard entry"),
                objectName=_field(entry, "object", str, "manifest shard entry"),
                count=count,
            )
        )
    return Manifest(version=version, shards=tuple(shards))


def encodeShard(*, dim: int, vectors: Sequence[Sequence[float]], chunks: Sequence[Chunk]) -> bytes:
    """A shard object of `chunks`, row i of `vectors` embedding `chunks[i]`."""

    if dim <= 0:
        raise ShardFormatError(f"shard dim {dim} is not positive")
    if len(vectors) != len(chunks):
        raise ShardFormatError(f"{len(vectors)} vectors for {len(chunks)} chunks")
    flat: list[float] = []
    for row in vectors:
        if len(row) != dim:
            raise ShardFormatError(f"a vector has {len(row)} values, not dim {dim}")
        flat.extend(row)
    return json.dumps(
        {
            "dim": dim,
            "vectors": base64.b64encode(struct.pack(f"<{len(flat)}f", *flat)).decode("ascii"),
            "chunks": [
                {"url": chunk.url, "heading_path": list(chunk.headingPath), "text": chunk.text} for chunk in chunks
            ],
        }
    ).encode("utf-8")


def decodeShard(data: bytes) -> Shard:
    document = _loadObject(data, "shard")
    dim = _field(document, "dim", int, "shard")
    if dim <= 0:
        raise ShardFormatError(f"shard dim {dim} is not positive")
    try:
        vectors = base64.b64decode(_field(document, "vectors", str, "shard"), validate=True)
    except ValueError as error:
        raise ShardFormatError(f"shard vectors are not base64: {error}") from error
    chunks = []
    for entry in _field(document, "chunks", list, "shard"):
        if not isinstance(entry, dict):
            raise ShardFormatError(f"shard chunk is {type(entry).__name__}, not an object")
        headingPath = _field(entry, "heading_path", list, "shard chunk")
        if not all(isinstance(heading, str) for heading in headingPath):
            raise ShardFormatError("shard chunk heading_path holds a non-string")
        chunks.append(
            Chunk(
                url=_field(entry, "url", str, "shard chunk"),
                headingPath=tuple(headingPath),
                text=_field(entry, "text", str, "shard chunk"),
            )
        )
    expected = len(chunks) * dim * FLOAT32_BYTES
    if len(vectors) != expected:
        raise ShardFormatError(
            f"shard vectors hold {len(vectors)} bytes; {len(chunks)} chunks of dim {dim} need {expected}"
        )
    return Shard(dim=dim, vectors=vectors, chunks=tuple(chunks))


def _loadObject(data: bytes, what: str) -> dict:
    try:
        document = json.loads(data)
    except (UnicodeDecodeError, json.JSONDecodeError) as error:
        raise ShardFormatError(f"{what} is not JSON: {error}") from error
    if not isinstance(document, dict):
        raise ShardFormatError(f"{what} is {type(document).__name__}, not a JSON object")
    return document


def _field(document: dict, key: str, kind: type, what: str) -> Any:
    value = document.get(key)
    # bool is an int subclass; a JSON true is not a count.
    if not isinstance(value, kind) or (kind is int and isinstance(value, bool)):
        raise ShardFormatError(f"{what} field {key!r} is {value!r}, not {kind.__name__}")
    return value
