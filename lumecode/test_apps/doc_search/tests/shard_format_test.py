"""The manifest and shard objects `embed` writes and `search_tool` reads (APP_DESIGN.md section 2.5)."""

from __future__ import annotations

import base64
import json
import logging
import struct
import unittest

from lumecode.test_apps.doc_search import shard_format

_CHUNKS = (
    shard_format.Chunk(url="https://docs.example.com/a", headingPath=("Guide", "Retries"), text="Retry with backoff."),
    shard_format.Chunk(url="https://docs.example.com/b", headingPath=(), text="Tables are never split. é"),
)


class ShardFormatTest(unittest.TestCase):
    def test_aShardRoundTripsItsVectorsAndChunks(self) -> None:
        vectors = [[1.0, 0.0, -0.5], [0.25, 0.5, 0.75]]
        data = shard_format.encodeShard(dim=3, vectors=vectors, chunks=_CHUNKS)
        shard = shard_format.decodeShard(data)
        self.assertEqual(shard.dim, 3)
        self.assertEqual(shard.chunks, _CHUNKS)
        self.assertEqual(shard.rows(), vectors)

    def test_theVectorsAreLittleEndianFloat32RowMajor(self) -> None:
        document = json.loads(shard_format.encodeShard(dim=2, vectors=[[1.0, 2.0], [3.0, 4.0]], chunks=_CHUNKS))
        self.assertEqual(base64.b64decode(document["vectors"]), struct.pack("<4f", 1.0, 2.0, 3.0, 4.0))
        self.assertEqual(document["chunks"][0], {"url": _CHUNKS[0].url, "heading_path": ["Guide", "Retries"], "text": _CHUNKS[0].text})

    def test_aManifestRoundTrips(self) -> None:
        manifest = shard_format.Manifest(
            version=4,
            shards=(
                shard_format.ShardRef(
                    shardId="0b0d", objectName=shard_format.shardObjectName("idx", "0b0d"), count=12
                ),
            ),
        )
        data = shard_format.encodeManifest(manifest)
        self.assertEqual(
            json.loads(data),
            {"version": 4, "shards": [{"shard_id": "0b0d", "object": "indexes/idx/shards/0b0d.json", "count": 12}]},
        )
        self.assertEqual(shard_format.decodeManifest(data), manifest)
        self.assertEqual(shard_format.manifestObjectName("idx"), "indexes/idx/published.json")

    def test_malformedObjectsAreRefused(self) -> None:
        goodShard = json.loads(shard_format.encodeShard(dim=2, vectors=[[1.0, 0.0], [0.0, 1.0]], chunks=_CHUNKS))
        cases = {
            "not json": b"{",
            "a list": b"[]",
            "a short vector blob": json.dumps({**goodShard, "vectors": base64.b64encode(b"\0" * 12).decode()}).encode(),
            "a zero dim": json.dumps({**goodShard, "dim": 0}).encode(),
            "a boolean dim": json.dumps({**goodShard, "dim": True}).encode(),
            "a chunk without text": json.dumps({**goodShard, "chunks": [{"url": "u", "heading_path": []}] * 2}).encode(),
        }
        for name, data in cases.items():
            with self.subTest(name):
                with self.assertRaises(shard_format.ShardFormatError):
                    shard_format.decodeShard(data)
        for name, data in {
            "a missing version": b'{"shards": []}',
            "a negative count": b'{"version": 1, "shards": [{"shard_id": "s", "object": "o", "count": -1}]}',
        }.items():
            with self.subTest(name):
                with self.assertRaises(shard_format.ShardFormatError):
                    shard_format.decodeManifest(data)

    def test_encodingRefusesVectorsThatDoNotMatchTheChunks(self) -> None:
        with self.assertRaises(shard_format.ShardFormatError):
            shard_format.encodeShard(dim=2, vectors=[[1.0, 0.0]], chunks=_CHUNKS)
        with self.assertRaises(shard_format.ShardFormatError):
            shard_format.encodeShard(dim=2, vectors=[[1.0, 0.0], [1.0]], chunks=_CHUNKS)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    unittest.main()
