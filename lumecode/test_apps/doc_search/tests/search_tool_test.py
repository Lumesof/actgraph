"""`search_tool` over a published index (APP_DESIGN.md section 2.5).

Real code end to end: the operator's `search` handler, `IndexSearcher`, the
`GcsReader` on httpx, the token source on a connection-like credential, the
shard format and numpy ranking. The external services are fakes: GCS is an
in-process JSON API behind `httpx.MockTransport`, and Vertex AI is a fake
`google-genai` client returning the library's own response types.
"""

from __future__ import annotations

import asyncio
import logging
import datetime
import math
import re
import threading
import unittest
import urllib.parse
from collections import Counter
from typing import Optional, Sequence

import httpx
import google.auth.credentials
import google.auth.exceptions
from google.genai import types

from lumecode.test_apps.doc_search import doc_search_pb2
from lumecode.test_apps.doc_search import search_index
from lumecode.test_apps.doc_search import shard_format
from lumecode.test_apps.doc_search.search_tool_operator import (
    DEFAULT_MAX_RESPONSE_BYTES,
    MIN_HIT_TEXT_BYTES,
    SearchToolOperator,
    boundedResponse,
)

_BUCKET = "customer-docs"
_INDEX_ID = "5b0c2bd4-8d6e-4c55-9d37-3c43b9d2f9a1"
_TOKEN = "connection-token-1"
_MODEL = "text-embedding-005"


class _FakeGcs:
    """The GCS JSON API over an in-memory bucket: object download (`alt=media`) and listing by `matchGlob`.

    A listing answers `pageSize` objects per page, in name order, each with the
    `updated` time of its last write.
    """

    def __init__(self, bucket: str) -> None:
        self.bucket = bucket
        self.objects: dict[str, bytes] = {}
        self.updated: dict[str, str] = {}
        self.reads: Counter[str] = Counter()
        self.lists = 0
        self.listParams: list[dict[str, str]] = []
        self.pageSize = 2
        self._writes = 0

    def handle(self, request: httpx.Request) -> httpx.Response:
        if request.headers.get("Authorization") != f"Bearer {_TOKEN}":
            return httpx.Response(401, text="missing or wrong bearer")
        rawPath = request.url.raw_path.decode("ascii").split("?", 1)[0]
        if request.method == "GET" and rawPath == f"/storage/v1/b/{self.bucket}/o":
            return self._list(request)
        if request.method != "GET" or request.url.params.get("alt") != "media":
            return httpx.Response(400, text=f"unsupported {request.method} {request.url}")
        prefix = f"/storage/v1/b/{self.bucket}/o/"
        if not rawPath.startswith(prefix):
            return httpx.Response(404, text="no such bucket")
        name = urllib.parse.unquote(rawPath[len(prefix) :])
        if "/" in rawPath[len(prefix) :]:
            return httpx.Response(400, text="object name not URL-encoded")
        self.reads[name] += 1
        if name not in self.objects:
            return httpx.Response(404, text="no such object")
        return httpx.Response(200, content=self.objects[name])

    def _list(self, request: httpx.Request) -> httpx.Response:
        self.lists += 1
        self.listParams.append(dict(request.url.params))
        prefix = request.url.params.get("prefix", "")
        glob = request.url.params.get("matchGlob", "")
        # GCS's `*` matches within one path segment.
        pattern = re.compile("".join("[^/]*" if char == "*" else re.escape(char) for char in glob) + "$")
        names = sorted(name for name in self.objects if name.startswith(prefix) and pattern.match(name))
        start = int(request.url.params.get("pageToken") or 0)
        page: dict = {"items": [{"name": name, "updated": self.updated.get(name, "")} for name in names[start : start + self.pageSize]]}
        if start + self.pageSize < len(names):
            page["nextPageToken"] = str(start + self.pageSize)
        return httpx.Response(200, json=page)

    def put(self, name: str, data: bytes) -> None:
        self._writes += 1
        self.objects[name] = data
        self.updated[name] = f"2026-11-29T10:00:{self._writes:02d}.000Z"

    def publish(self, indexId: str, version: int, shards: Sequence[tuple[str, list[list[float]], list[shard_format.Chunk]]]) -> None:
        refs = []
        for shardId, vectors, chunks in shards:
            objectName = shard_format.shardObjectName(indexId, shardId)
            self.put(objectName, shard_format.encodeShard(dim=len(vectors[0]), vectors=vectors, chunks=chunks))
            refs.append(shard_format.ShardRef(shardId=shardId, objectName=objectName, count=len(chunks)))
        self.put(
            shard_format.manifestObjectName(indexId),
            shard_format.encodeManifest(shard_format.Manifest(version=version, shards=tuple(refs))),
        )

    def requestCount(self) -> int:
        return self.lists + sum(self.reads.values())


class _FakeCredential:
    """The google-auth surface `googleCredentials` returns: `valid`, `token`, a synchronous `refresh`."""

    def __init__(self) -> None:
        self.token: Optional[str] = None
        self.refreshThreads: list[int] = []

    @property
    def valid(self) -> bool:
        return self.token is not None

    def refresh(self, request: object) -> None:
        del request
        self.refreshThreads.append(threading.get_ident())
        self.token = _TOKEN


class _FakeClock:
    def __init__(self) -> None:
        self.now = 1000.0

    def clock(self) -> float:
        return self.now


class _FakeModels:
    def __init__(self, embeddings: dict[str, list[float]]) -> None:
        self._embeddings = embeddings
        self.calls: list[tuple[str, list[str], types.EmbedContentConfig]] = []

    async def embed_content(self, *, model: str, contents: list[str], config: types.EmbedContentConfig) -> types.EmbedContentResponse:
        self.calls.append((model, list(contents), config))
        return types.EmbedContentResponse(
            # The requested dimensionality keeps the leading values, as a Matryoshka embedding does.
            embeddings=[
                types.ContentEmbedding(values=self._embeddings[text][: config.output_dimensionality])
                for text in contents
            ]
        )


class _FakeGenaiClient:
    """`client.aio.models.embed_content`, as `google.genai.Client` exposes it."""

    def __init__(self, embeddings: dict[str, list[float]]) -> None:
        self.models = _FakeModels(embeddings)
        self.aio = self


def _unit(vector: Sequence[float]) -> list[float]:
    norm = math.sqrt(sum(value * value for value in vector))
    return [value / norm for value in vector]


def _chunk(name: str, text: Optional[str] = None) -> shard_format.Chunk:
    return shard_format.Chunk(
        url=f"https://docs.example.com/{name}",
        headingPath=("Guide", name.title()),
        text=text if text is not None else f"About {name}.",
    )


class _RecordingCredential(google.auth.credentials.Credentials):
    """A google-auth credential that records each refresh and the thread it ran on."""

    def __init__(self) -> None:
        super().__init__()
        self.refreshThreads: list[int] = []

    def refresh(self, request: object) -> None:
        del request
        self.refreshThreads.append(threading.get_ident())
        self.token = _TOKEN
        self.expiry = datetime.datetime.now(datetime.timezone.utc).replace(tzinfo=None) + datetime.timedelta(hours=1)


class WarmStartTest(unittest.IsolatedAsyncioTestCase):
    def _operator(self, credentialSource) -> SearchToolOperator:
        return SearchToolOperator(
            connection_id="conn-1",
            project="p",
            location="us-central1",
            bucket=_BUCKET,
            embedding_model=_MODEL,
            credentialSource=credentialSource,
        )

    async def test_theCredentialTokenAndClientsAreObtainedAtStartOffTheLoop(self) -> None:
        credential = _RecordingCredential()
        sources: list[tuple[str, bool]] = []

        def credentialSource(connectionId: str) -> google.auth.credentials.Credentials:
            try:
                asyncio.get_running_loop()
                onLoop = True
            except RuntimeError:
                onLoop = False
            sources.append((connectionId, onLoop))
            return credential

        operator = self._operator(credentialSource)
        await operator.async_onStart()

        self.assertEqual(sources, [("conn-1", False)])
        # The first token was fetched at start, off the loop.
        self.assertEqual(len(credential.refreshThreads), 1)
        self.assertNotEqual(credential.refreshThreads[0], threading.get_ident())
        # The clients built at start are the ones the searches use: no second credential.
        await operator._async_searcher()
        self.assertEqual(len(sources), 1)

    async def test_aFailureAtStartIsLoggedAndTheFirstSearchTriesAgain(self) -> None:
        attempts: list[str] = []

        def credentialSource(connectionId: str) -> google.auth.credentials.Credentials:
            attempts.append(connectionId)
            if len(attempts) == 1:
                raise google.auth.exceptions.RefreshError("creds.api not ready", retryable=True)
            return _RecordingCredential()

        operator = self._operator(credentialSource)
        with self.assertLogs("lumecode.test_apps.doc_search.search_tool_operator", level="WARNING") as logs:
            await operator.async_onStart()
        self.assertIn("could not warm its clients at start", logs.output[0])
        await operator._async_searcher()
        self.assertEqual(attempts, ["conn-1", "conn-1"])

    async def test_theSyntheticSiteNeedsNoStart(self) -> None:
        await SearchToolOperator(synthetic_site=True).async_onStart()


class SearchToolTest(unittest.TestCase):
    def setUp(self) -> None:
        self.gcs = _FakeGcs(_BUCKET)
        self.clock = _FakeClock()
        self.credential = _FakeCredential()
        self.genai = _FakeGenaiClient(
            {
                # Closest to "retries", then "backoff", then "timeouts"; "logging" points away.
                "how do I configure retries?": [0.9, 0.3, 0.1],
                "logging": [0.0, 0.0, 1.0],
            }
        )

    def _operator(
        self,
        *,
        maxHitTextBytes: int = 2048,
        maxCachedIndexes: int = 16,
        manifestTtlSeconds: float = search_index.DEFAULT_MANIFEST_TTL_SECONDS,
    ) -> tuple[SearchToolOperator, search_index.IndexSearcher]:
        searcher = search_index.IndexSearcher(
            reader=search_index.GcsReader(
                bucket=_BUCKET,
                tokenSource=search_index.credentialTokenSource(self.credential, request=object()),
                httpClient=httpx.AsyncClient(transport=httpx.MockTransport(self.gcs.handle)),
            ),
            embedder=search_index.GenaiQueryEmbedder(client=self.genai, model=_MODEL),
            maxCachedIndexes=maxCachedIndexes,
            manifestTtlSeconds=manifestTtlSeconds,
            clock=self.clock.clock,
        )
        return SearchToolOperator(max_hit_text_bytes=maxHitTextBytes, searcher=searcher), searcher

    def _publishVersionOne(self) -> None:
        self.gcs.publish(
            _INDEX_ID,
            1,
            [
                (
                    "shard-a",
                    [_unit([0.0, 0.2, 1.0]), _unit([1.0, 0.0, 0.0])],
                    [_chunk("timeouts"), _chunk("retries")],
                ),
                ("shard-b", [_unit([1.0, 1.0, 0.0])], [_chunk("backoff")]),
            ],
        )

    def test_hitsAreRankedByCosineSimilarity(self) -> None:
        self._publishVersionOne()
        operator, _ = self._operator()
        response = asyncio.run(
            operator.async_search(
                doc_search_pb2.SearchRequest(index_id=_INDEX_ID, query="how do I configure retries?", top_k=2)
            )
        )
        self.assertEqual(response.index_version, 1)
        self.assertEqual([hit.url for hit in response.hits], [_chunk("retries").url, _chunk("backoff").url])
        self.assertEqual(list(response.hits[0].heading_path), ["Guide", "Retries"])
        self.assertEqual(response.hits[0].text, "About retries.")
        query = _unit([0.9, 0.3, 0.1])
        self.assertAlmostEqual(response.hits[0].score, query[0], places=5)
        self.assertAlmostEqual(response.hits[1].score, (query[0] + query[1]) / math.sqrt(2), places=5)
        # A different query ranks the same vectors differently; top_k 0 means the default 3.
        everything = asyncio.run(
            operator.async_search(doc_search_pb2.SearchRequest(index_id=_INDEX_ID, query="logging"))
        )
        self.assertEqual(
            [hit.url for hit in everything.hits],
            [_chunk("timeouts").url, _chunk("retries").url, _chunk("backoff").url],
        )
        # The query is embedded as a retrieval query at the shards' dim, with the configured model.
        model, contents, config = self.genai.models.calls[0]
        self.assertEqual((model, contents), (_MODEL, ["how do I configure retries?"]))
        self.assertEqual((config.task_type, config.output_dimensionality), ("RETRIEVAL_QUERY", 3))

    def test_theCredentialIsRefreshedOffTheEventLoopAndSentAsTheBearer(self) -> None:
        self._publishVersionOne()
        operator, _ = self._operator()

        async def search() -> int:
            await operator.async_search(doc_search_pb2.SearchRequest(index_id=_INDEX_ID, query="logging"))
            return threading.get_ident()

        loopThread = asyncio.run(search())
        self.assertEqual(len(self.credential.refreshThreads), 1)
        self.assertNotEqual(self.credential.refreshThreads[0], loopThread)
        # The fake GCS refuses any other bearer, so the reads below happened with it.
        self.assertEqual(self.gcs.reads[shard_format.manifestObjectName(_INDEX_ID)], 1)

    def test_eachHitsTextIsBounded(self) -> None:
        longText = "é" * 3000
        self.gcs.publish(_INDEX_ID, 1, [("shard-a", [_unit([1.0, 0.0, 0.0])], [_chunk("retries", longText)])])
        operator, _ = self._operator(maxHitTextBytes=101)
        response = asyncio.run(
            operator.async_search(doc_search_pb2.SearchRequest(index_id=_INDEX_ID, query="logging", top_k=1))
        )
        # 101 bytes hold 50 two-byte characters; the cut never splits one.
        self.assertEqual(response.hits[0].text, "é" * 50)
        defaultOperator, _ = self._operator()
        response = asyncio.run(
            defaultOperator.async_search(doc_search_pb2.SearchRequest(index_id=_INDEX_ID, query="logging", top_k=1))
        )
        self.assertEqual(len(response.hits[0].text.encode("utf-8")), 2048)

    def test_theResponseFitsTheInlineCallResponseBudget(self) -> None:
        # Ten chunks of 2 KiB each (1024 two-byte characters), ranked chunk-0 first.
        names = [f"chunk-{rank}" for rank in range(10)]
        texts = {name: chr(0x400 + rank) * 1024 for rank, name in enumerate(names)}
        self.gcs.publish(
            _INDEX_ID,
            1,
            [
                (
                    "shard-a",
                    [_unit([1.0, 0.1 * rank, 0.0]) for rank in range(10)],
                    [_chunk(name, texts[name]) for name in names],
                )
            ],
        )
        self.genai.models._embeddings["closest to chunk 0"] = [1.0, 0.0, 0.0]
        operator, _ = self._operator()
        response = asyncio.run(
            operator.async_search(
                doc_search_pb2.SearchRequest(index_id=_INDEX_ID, query="closest to chunk 0", top_k=10)
            )
        )
        self.assertLessEqual(len(response.SerializeToString()), DEFAULT_MAX_RESPONSE_BYTES)
        kept = [hit.url for hit in response.hits]
        self.assertGreaterEqual(len(kept), 2)
        self.assertLess(len(kept), 10)
        # The top hits, in rank order.
        self.assertEqual(kept, [_chunk(name).url for name in names[: len(kept)]])
        # The first hit is whole; every text is a prefix of its chunk's, cut between characters.
        self.assertEqual(response.hits[0].text, texts[names[0]])
        for name, hit in zip(names, response.hits):
            self.assertTrue(texts[name].startswith(hit.text))
            self.assertEqual(len(hit.text.encode("utf-8")) % 2, 0)
            self.assertGreaterEqual(len(hit.text.encode("utf-8")), MIN_HIT_TEXT_BYTES)

    def test_aHitThatWouldKeepUnderTheMinimumTextIsDropped(self) -> None:
        # Three-byte characters: a cut of 200 bytes keeps 198, one of 203 keeps 201.
        first = doc_search_pb2.SearchHit(url="https://docs.example.com/a", heading_path=["A"], score=0.9, text="a" * 1000)
        second = doc_search_pb2.SearchHit(url="https://docs.example.com/b", heading_path=["B"], score=0.8, text="€" * 1000)
        # The budget that leaves the second hit exactly MIN_HIT_TEXT_BYTES of text.
        sized = doc_search_pb2.SearchResponse(index_version=7, hits=[first, second])
        sized.hits[1].text = "x" * MIN_HIT_TEXT_BYTES
        budget = sized.ByteSize()

        def bounded(maxResponseBytes: int) -> doc_search_pb2.SearchResponse:
            return boundedResponse(
                indexVersion=7, hits=[first, second], maxHitTextBytes=4096, maxResponseBytes=maxResponseBytes
            )

        dropped = bounded(budget)
        self.assertEqual([hit.url for hit in dropped.hits], [first.url])
        self.assertEqual(dropped.hits[0].text, first.text)
        self.assertLessEqual(dropped.ByteSize(), budget)
        kept = bounded(budget + 3)
        self.assertEqual([hit.url for hit in kept.hits], [first.url, second.url])
        self.assertEqual(kept.hits[1].text, "€" * 67)
        self.assertLessEqual(kept.ByteSize(), budget + 3)

    def test_aCachedVersionServesASecondSearchWithoutAGcsReadUntilANewerOneIsPublished(self) -> None:
        self._publishVersionOne()
        operator, searcher = self._operator()
        request = doc_search_pb2.SearchRequest(index_id=_INDEX_ID, query="how do I configure retries?", top_k=1)
        requests: list[int] = []

        async def searchFourTimes() -> list[doc_search_pb2.SearchResponse]:
            responses = [await operator.async_search(request)]
            requests.append(self.gcs.requestCount())
            responses.append(await operator.async_search(request))
            requests.append(self.gcs.requestCount())
            # embed publishes version 2: one more shard, with a chunk closer to the query than any before.
            self.gcs.publish(
                _INDEX_ID,
                2,
                [
                    ("shard-a", [_unit([0.0, 0.2, 1.0]), _unit([1.0, 0.0, 0.0])], [_chunk("timeouts"), _chunk("retries")]),
                    ("shard-b", [_unit([1.0, 1.0, 0.0])], [_chunk("backoff")]),
                    ("shard-c", [_unit([0.9, 0.3, 0.1])], [_chunk("retry-policy")]),
                ],
            )
            # Within the manifest TTL the cached version still answers, without a read.
            self.clock.now += search_index.DEFAULT_MANIFEST_TTL_SECONDS - 1
            responses.append(await operator.async_search(request))
            requests.append(self.gcs.requestCount())
            # Past it, the manifest is read again and version 2 replaces version 1.
            self.clock.now += 1
            responses.append(await operator.async_search(request))
            return responses

        first, cached, stillCached, newer = asyncio.run(searchFourTimes())
        self.assertEqual(
            [response.index_version for response in (first, cached, stillCached, newer)], [1, 1, 1, 2]
        )
        self.assertEqual(first.hits[0].url, _chunk("retries").url)
        self.assertEqual(cached.hits[0].url, _chunk("retries").url)
        self.assertEqual(newer.hits[0].url, _chunk("retry-policy").url)
        # The first search read the manifest and two shards; the next two read nothing.
        self.assertEqual(requests, [3, 3, 3])
        self.assertEqual(self.gcs.reads[shard_format.manifestObjectName(_INDEX_ID)], 2)
        self.assertEqual(self.gcs.reads[shard_format.shardObjectName(_INDEX_ID, "shard-a")], 2)
        self.assertEqual(self.gcs.reads[shard_format.shardObjectName(_INDEX_ID, "shard-c")], 1)
        self.assertEqual(searcher.versionsLoaded, 2)
        self.assertEqual(searcher.cachedVersion(_INDEX_ID), 2)

    def test_withNoTtlTheManifestIsReadOnEverySearch(self) -> None:
        self._publishVersionOne()
        operator, searcher = self._operator(manifestTtlSeconds=0)
        request = doc_search_pb2.SearchRequest(index_id=_INDEX_ID, query="logging", top_k=1)

        async def searchTwice() -> None:
            await operator.async_search(request)
            await operator.async_search(request)

        asyncio.run(searchTwice())
        self.assertEqual(self.gcs.reads[shard_format.manifestObjectName(_INDEX_ID)], 2)
        self.assertEqual(searcher.versionsLoaded, 1)

    def test_concurrentSearchesOfANewVersionLoadItOnce(self) -> None:
        self._publishVersionOne()
        operator, searcher = self._operator()
        request = doc_search_pb2.SearchRequest(index_id=_INDEX_ID, query="how do I configure retries?", top_k=1)

        async def searchTogether() -> list[doc_search_pb2.SearchResponse]:
            return list(await asyncio.gather(operator.async_search(request), operator.async_search(request)))

        responses = asyncio.run(searchTogether())
        self.assertEqual([response.hits[0].url for response in responses], [_chunk("retries").url] * 2)
        self.assertEqual(searcher.versionsLoaded, 1)
        self.assertEqual(self.gcs.reads[shard_format.shardObjectName(_INDEX_ID, "shard-a")], 1)
        # Both searches are done, so the index's load lock is gone.
        self.assertEqual(searcher.lockedIndexIds(), [])

    def test_anOlderManifestDoesNotReplaceACachedNewerVersion(self) -> None:
        self._publishVersionOne()
        versionOneManifest = self.gcs.objects[shard_format.manifestObjectName(_INDEX_ID)]
        self.gcs.publish(
            _INDEX_ID,
            2,
            [("shard-c", [_unit([0.9, 0.3, 0.1])], [_chunk("retry-policy")])],
        )
        # Every search reads the manifest, so the second one gets the stale read.
        operator, searcher = self._operator(manifestTtlSeconds=0)
        request = doc_search_pb2.SearchRequest(index_id=_INDEX_ID, query="how do I configure retries?", top_k=1)

        async def searchNewerThenOlder() -> list[doc_search_pb2.SearchResponse]:
            newer = await operator.async_search(request)
            # A stale read: the bucket answers the version 1 manifest again.
            self.gcs.objects[shard_format.manifestObjectName(_INDEX_ID)] = versionOneManifest
            return [newer, await operator.async_search(request)]

        newer, older = asyncio.run(searchNewerThenOlder())
        self.assertEqual((newer.index_version, older.index_version), (2, 2))
        self.assertEqual(older.hits[0].url, _chunk("retry-policy").url)
        self.assertEqual(searcher.versionsLoaded, 1)
        self.assertEqual(searcher.cachedVersion(_INDEX_ID), 2)
        self.assertEqual(self.gcs.reads[shard_format.shardObjectName(_INDEX_ID, "shard-a")], 0)

    def test_theLeastRecentlySearchedIndexIsEvicted(self) -> None:
        indexIds = ["index-a", "index-b", "index-c"]
        for indexId in indexIds:
            self.gcs.publish(indexId, 1, [("shard-a", [_unit([1.0, 0.0, 0.0])], [_chunk(indexId)])])
        operator, searcher = self._operator(maxCachedIndexes=2)

        async def search(order: list[str]) -> None:
            for indexId in order:
                await operator.async_search(doc_search_pb2.SearchRequest(index_id=indexId, query="logging", top_k=1))

        # a, b, then a again: b is now the least recently searched, and c evicts it.
        asyncio.run(search(["index-a", "index-b", "index-a", "index-c"]))
        self.assertEqual(searcher.cachedIndexIds(), ["index-a", "index-c"])
        self.assertIsNone(searcher.cachedVersion("index-b"))
        self.assertEqual(searcher.versionsLoaded, 3)
        self.assertEqual(searcher.lockedIndexIds(), [])
        # An evicted index loads again when searched.
        asyncio.run(search(["index-b"]))
        self.assertEqual(searcher.versionsLoaded, 4)
        self.assertEqual(searcher.cachedIndexIds(), ["index-c", "index-b"])

    def test_anIndexWithNoManifestAnswersVersionZeroWithNoHits(self) -> None:
        operator, searcher = self._operator()
        response = asyncio.run(
            operator.async_search(doc_search_pb2.SearchRequest(index_id=_INDEX_ID, query="how do I configure retries?"))
        )
        self.assertEqual(response.index_version, 0)
        self.assertEqual(len(response.hits), 0)
        self.assertEqual(self.genai.models.calls, [])
        self.assertIsNone(searcher.cachedVersion(_INDEX_ID))

    def test_aShardTheManifestListsButGcsLacksIsAnError(self) -> None:
        self._publishVersionOne()
        del self.gcs.objects[shard_format.shardObjectName(_INDEX_ID, "shard-b")]
        operator, _ = self._operator()
        with self.assertRaisesRegex(search_index.IndexReadError, "shard-b.json.*missing"):
            asyncio.run(operator.async_search(doc_search_pb2.SearchRequest(index_id=_INDEX_ID, query="logging")))

    def test_aSearchOfOneIndexNamesIt(self) -> None:
        _, searcher = self._operator()
        with self.assertRaisesRegex(ValueError, "names the index"):
            asyncio.run(searcher.async_search(indexId="", query="logging", topK=1))

    def _publishThreeIndexes(self) -> None:
        # Published in this order: alpha, then beta, then gamma (the most recent).
        self.gcs.publish(
            "index-alpha",
            4,
            [("shard-a", [_unit([0.0, 0.2, 1.0]), _unit([1.0, 0.0, 0.0])], [_chunk("timeouts"), _chunk("retries")])],
        )
        self.gcs.publish("index-beta", 1, [("shard-a", [_unit([1.0, 1.0, 0.0])], [_chunk("backoff")])])
        self.gcs.publish("index-gamma", 2, [("shard-a", [_unit([0.9, 0.3, 0.1])], [_chunk("retry-policy")])])
        # Objects that are not manifests are not indexes to search.
        self.gcs.put("indexes/index-delta/raw/0f0f", b"<html></html>")
        self.gcs.put("indexes/index-delta/shards/orphan.json", b"{}")

    def test_anEmptyIndexIdSearchesEveryPublishedIndexAndMergesTheHitsByScore(self) -> None:
        self._publishThreeIndexes()
        operator, searcher = self._operator()
        response = asyncio.run(
            operator.async_search(doc_search_pb2.SearchRequest(query="how do I configure retries?", top_k=3))
        )

        query = _unit([0.9, 0.3, 0.1])
        # retry-policy (gamma) is the query itself, retries (alpha) 0.94, backoff (beta) 0.85, timeouts (alpha) 0.26.
        self.assertEqual(
            [hit.url for hit in response.hits],
            [_chunk("retry-policy").url, _chunk("retries").url, _chunk("backoff").url],
        )
        self.assertAlmostEqual(response.hits[0].score, 1.0, places=5)
        self.assertAlmostEqual(response.hits[1].score, query[0], places=5)
        self.assertAlmostEqual(response.hits[2].score, (query[0] + query[1]) / math.sqrt(2), places=5)
        self.assertEqual(response.index_version, 0)
        # Three manifests over two list pages, each manifest read once, the query embedded once.
        self.assertEqual(self.gcs.lists, 2)
        self.assertEqual(
            [(params["prefix"], params["matchGlob"]) for params in self.gcs.listParams],
            [("indexes/", "indexes/*/published.json")] * 2,
        )
        self.assertEqual(sorted(searcher.cachedIndexIds()), ["index-alpha", "index-beta", "index-gamma"])
        self.assertEqual(len(self.genai.models.calls), 1)

    def test_aSearchOfEveryIndexCoversTheMostRecentlyPublishedThatFitTheCache(self) -> None:
        self._publishThreeIndexes()
        operator, searcher = self._operator(maxCachedIndexes=2)
        response = asyncio.run(
            operator.async_search(doc_search_pb2.SearchRequest(query="how do I configure retries?", top_k=3))
        )

        # alpha is the oldest: its chunks are not searched.
        self.assertEqual([hit.url for hit in response.hits], [_chunk("retry-policy").url, _chunk("backoff").url])
        self.assertEqual(sorted(searcher.cachedIndexIds()), ["index-beta", "index-gamma"])

    def test_anUnreadableIndexIsSkippedAndTheOthersAnswer(self) -> None:
        self.gcs.publish("index-alpha", 1, [("shard-a", [_unit([1.0, 0.0, 0.0])], [_chunk("retries")])])
        self.gcs.publish("index-beta", 1, [("shard-a", [_unit([1.0, 1.0, 0.0])], [_chunk("backoff")])])
        # beta's manifest lists a shard that is gone.
        del self.gcs.objects[shard_format.shardObjectName("index-beta", "shard-a")]
        operator, searcher = self._operator()
        with self.assertLogs(search_index.LOG, level="WARNING") as logs:
            response = asyncio.run(
                operator.async_search(doc_search_pb2.SearchRequest(query="how do I configure retries?", top_k=3))
            )

        self.assertEqual([hit.url for hit in response.hits], [_chunk("retries").url])
        self.assertIn("skips index_id=index-beta", logs.output[0])
        self.assertEqual(searcher.cachedIndexIds(), ["index-alpha"])

    def test_aBrokenIndexIsNotDownloadedAgainWithinTheTtlAndANewerVersionClearsIt(self) -> None:
        self.gcs.publish("index-alpha", 1, [("shard-a", [_unit([1.0, 0.0, 0.0])], [_chunk("retries")])])
        self.gcs.publish(
            "index-beta",
            1,
            [("shard-a", [_unit([1.0, 1.0, 0.0])], [_chunk("backoff")]), ("shard-b", [_unit([0.0, 1.0, 0.0])], [_chunk("jitter")])],
        )
        del self.gcs.objects[shard_format.shardObjectName("index-beta", "shard-a")]
        operator, _ = self._operator()
        request = doc_search_pb2.SearchRequest(query="how do I configure retries?", top_k=3)

        async def search() -> list[str]:
            return [hit.url for hit in (await operator.async_search(request)).hits]

        async def scenario() -> list[list[str]]:
            results = [await search(), await search()]
            # beta publishes version 2, whose shards are all there.
            self.gcs.publish("index-beta", 2, [("shard-c", [_unit([1.0, 1.0, 0.0])], [_chunk("backoff")])])
            results.append(await search())
            return results

        with self.assertLogs(search_index.LOG, level="WARNING"):
            first, second, third = asyncio.run(scenario())
        self.assertEqual(first, [_chunk("retries").url])
        self.assertEqual(second, [_chunk("retries").url])
        # Two searches within the TTL downloaded beta's version 1 shards once.
        self.assertEqual(self.gcs.reads[shard_format.shardObjectName("index-beta", "shard-a")], 1)
        self.assertEqual(self.gcs.reads[shard_format.shardObjectName("index-beta", "shard-b")], 1)
        # Its manifest is still read, so version 2 is loaded at once.
        self.assertEqual(self.gcs.reads[shard_format.manifestObjectName("index-beta")], 3)
        self.assertEqual(third, [_chunk("retries").url, _chunk("backoff").url])

    def test_aBrokenIndexIsLoadedAgainOnceTheTtlPasses(self) -> None:
        self.gcs.publish("index-beta", 1, [("shard-a", [_unit([1.0, 1.0, 0.0])], [_chunk("backoff")])])
        del self.gcs.objects[shard_format.shardObjectName("index-beta", "shard-a")]
        operator, _ = self._operator()
        request = doc_search_pb2.SearchRequest(index_id="index-beta", query="logging")
        for _ in range(2):
            with self.assertRaises(search_index.IndexReadError):
                asyncio.run(operator.async_search(request))
        self.assertEqual(self.gcs.reads[shard_format.shardObjectName("index-beta", "shard-a")], 1)
        self.clock.now += search_index.DEFAULT_MANIFEST_TTL_SECONDS
        with self.assertRaisesRegex(search_index.IndexReadError, "missing"):
            asyncio.run(operator.async_search(request))
        self.assertEqual(self.gcs.reads[shard_format.shardObjectName("index-beta", "shard-a")], 2)

    def test_whenEveryIndexIsUnreadableTheSearchFails(self) -> None:
        self.gcs.publish("index-beta", 1, [("shard-a", [_unit([1.0, 1.0, 0.0])], [_chunk("backoff")])])
        del self.gcs.objects[shard_format.shardObjectName("index-beta", "shard-a")]
        operator, _ = self._operator()
        with self.assertRaisesRegex(search_index.IndexReadError, "missing"):
            asyncio.run(operator.async_search(doc_search_pb2.SearchRequest(query="logging")))

    def test_indexesOfDifferentDimsAreEachSearchedWithAnEmbeddingOfTheirDimAndMerged(self) -> None:
        # alpha has dim 3, beta dim 2 (the leading two values of the same space).
        self.gcs.publish("index-alpha", 1, [("shard-a", [_unit([0.0, 0.2, 1.0]), _unit([1.0, 0.0, 0.0])], [_chunk("timeouts"), _chunk("retries")])])
        self.gcs.publish("index-beta", 1, [("shard-a", [_unit([0.9, 0.3]), _unit([0.0, 1.0])], [_chunk("retry-policy"), _chunk("logging")])])
        operator, _ = self._operator()
        response = asyncio.run(
            operator.async_search(doc_search_pb2.SearchRequest(query="how do I configure retries?", top_k=3))
        )

        # The query is embedded once per dim.
        self.assertEqual(sorted(call[2].output_dimensionality for call in self.genai.models.calls), [2, 3])
        # beta's retry-policy is the 2-dim query itself (1.0); alpha's retries scores the 3-dim query's first value;
        # beta's logging scores the 2-dim query's second.
        query3 = _unit([0.9, 0.3, 0.1])
        query2 = _unit([0.9, 0.3])
        self.assertEqual(
            [hit.url for hit in response.hits], [_chunk("retry-policy").url, _chunk("retries").url, _chunk("logging").url]
        )
        self.assertAlmostEqual(response.hits[0].score, 1.0, places=5)
        self.assertAlmostEqual(response.hits[1].score, query3[0], places=5)
        self.assertAlmostEqual(response.hits[2].score, query2[1], places=5)

    def test_aSearchOfEveryIndexWithNothingPublishedHasNoHits(self) -> None:
        operator, _ = self._operator()
        response = asyncio.run(operator.async_search(doc_search_pb2.SearchRequest(query="retries")))

        self.assertEqual((response.index_version, len(response.hits)), (0, 0))
        self.assertEqual(self.genai.models.calls, [])

    def test_aSecondSearchOfEveryIndexReadsNothingFromGcsAndANewVersionReplacesTheCachedOne(self) -> None:
        self._publishThreeIndexes()
        operator, searcher = self._operator()
        request = doc_search_pb2.SearchRequest(query="how do I configure retries?", top_k=1)
        requests: list[int] = []

        async def searchThreeTimes() -> list[doc_search_pb2.SearchResponse]:
            responses = [await operator.async_search(request)]
            requests.append(self.gcs.requestCount())
            responses.append(await operator.async_search(request))
            requests.append(self.gcs.requestCount())
            # beta publishes version 2 with a chunk that matches the query exactly, and a new index appears.
            self.gcs.publish("index-beta", 2, [("shard-b", [_unit([0.9, 0.3, 0.1])], [_chunk("retry-howto")])])
            self.gcs.publish("index-epsilon", 1, [("shard-a", [_unit([0.0, 1.0, 0.0])], [_chunk("epsilon")])])
            self.clock.now += search_index.DEFAULT_MANIFEST_TTL_SECONDS
            responses.append(await operator.async_search(request))
            return responses

        first, second, third = asyncio.run(searchThreeTimes())
        self.assertEqual(first.hits[0].url, _chunk("retry-policy").url)
        self.assertEqual(second.hits[0].url, _chunk("retry-policy").url)
        self.assertEqual(requests[0], requests[1])
        # Past the TTL: listed again, beta's version 2 replaced version 1; equal scores keep the newest index first.
        self.assertEqual(third.hits[0].url, _chunk("retry-howto").url)
        self.assertEqual(searcher.cachedVersion("index-beta"), 2)
        self.assertEqual(searcher.cachedVersion("index-epsilon"), 1)
        self.assertEqual(self.gcs.reads[shard_format.shardObjectName("index-beta", "shard-a")], 1)
        self.assertEqual(self.gcs.reads[shard_format.shardObjectName("index-beta", "shard-b")], 1)
        self.assertEqual(self.gcs.reads[shard_format.manifestObjectName("index-alpha")], 2)

    def test_topKIsAtMostFive(self) -> None:
        names = [f"chunk-{rank}" for rank in range(8)]
        self.gcs.publish(
            _INDEX_ID,
            1,
            [("shard-a", [_unit([1.0, 0.1 * rank, 0.0]) for rank in range(8)], [_chunk(name) for name in names])],
        )
        operator, _ = self._operator()
        response = asyncio.run(
            operator.async_search(doc_search_pb2.SearchRequest(index_id=_INDEX_ID, query="logging", top_k=10))
        )
        self.assertEqual(len(response.hits), 5)

    def test_aRealSearchToolNeedsItsInitArgs(self) -> None:
        with self.assertRaisesRegex(ValueError, "bucket"):
            SearchToolOperator(
                connection_id="conn-1", project="p", location="us-central1", embedding_model=_MODEL
            )

    def test_theSyntheticSiteModeAnswersCannedHits(self) -> None:
        operator = SearchToolOperator(synthetic_site=True)
        response = asyncio.run(operator.async_search(doc_search_pb2.SearchRequest(index_id=_INDEX_ID, query="q", top_k=2)))
        self.assertEqual(len(response.hits), 2)
        self.assertIn(_INDEX_ID, response.hits[0].text)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    unittest.main()
