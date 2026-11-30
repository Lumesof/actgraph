"""embed on the progress database and the bucket (APP_DESIGN.md sections 2.4, 2.5 and 4).

Everything below the model and the bucket is real: the schema's in-memory
PostgreSQL through `ProgressDb` and the generated ORM, `index_tool`'s index
row, `frontier` moving the page to `EXTRACTED`, `extract`'s `PageExtractor`
writing the page's chunks object from a raw HTML page, and `EmbedIndexer`
reading it with `GcsObjects`. The bucket is the GCS fake behind
`httpx.MockTransport` (generation preconditions included); the model is a real
`google-genai` client in Vertex AI mode whose HTTP transport is an
`httpx.MockTransport` answering the `:predict` requests, with the HTTP options
(retries included) the operator uses. `search_tool`'s `IndexSearcher` reads
what embed published.

Time is injected: `GcsObjects` backs off through a recording sleep, and the
wait for a page's links runs on `_FakeTime`, whose sleep advances its clock (or
blocks on a gate the test opens), so no test waits out a backoff. Only the
Vertex AI retry test waits for real: google-genai's own first backoff, 1-2 s.

Each test crawls its own host, so no test sees another's rows.
"""

from __future__ import annotations

import asyncio
import datetime
import itertools
import json
import logging
import math
import unittest
import uuid
from typing import Optional

import google.oauth2.credentials
import httpx
from google import genai
from sqlalchemy import func, select, update

from lumecode.test_apps.doc_search import doc_search_pb2
from lumecode.test_apps.doc_search import embed_index
from lumecode.test_apps.doc_search import progress_db
from lumecode.test_apps.doc_search import search_index
from lumecode.test_apps.doc_search import shard_format
from lumecode.test_apps.doc_search.crawl_constants import SITE_SYNTHETIC
from lumecode.test_apps.doc_search.embed_operator import EmbedOperator, vertexHttpOptions
from lumecode.test_apps.doc_search.extract_operator import PageExtractor
from lumecode.test_apps.doc_search.frontier_operator import DEFAULT_EMBED_TIMEOUT_SECONDS, Frontier
from lumecode.test_apps.doc_search.gcs_objects import GcsError, GcsObjects, gsRef, rawObjectName
from lumecode.test_apps.doc_search.index_tool_operator import async_createIndex, validateRequest
from lumecode.test_apps.doc_search.tests.fake_gcs import FakeCredentials, FakeGcs
from lumecode.crdb.schemas.doc_search_db.db_orm_models import TabIndexes, TabShards, TabUrls
from lumecode.crdb.schemas.doc_search_db.inmemory_db import InmemoryDocSearchDb

LOG = logging.getLogger(__name__)

_BUCKET = "doc-search-test"
_TOKEN = "gcs-token"
_PROJECT = "test-project"
_REGION = "us-central1"
_MODEL = "text-embedding-005"
_DIM = 4
#: The fake model's vocabulary: value i of a vector counts word i in the text, plus a small floor.
_VOCABULARY = ("retries", "backoff", "limits", "jitter")
# Hang guard only: a test that waits longer is broken.
_HANG_GUARD_SECONDS = 60.0

_hostCounter = itertools.count()
_messageCounter = itertools.count()


def _newHost() -> str:
    return f"embed-{next(_hostCounter)}.example"


def _messageId() -> str:
    """A delivery's message id, as `currentMessageId()` returns it."""

    return f"chunks-delivery-{next(_messageCounter)}-{uuid.uuid4()}"


def _page(title: str, sections: list[tuple[str, str]], links: tuple[str, ...] = ()) -> str:
    body = "".join(f"<h2>{heading}</h2><p>{text}</p>" for heading, text in sections)
    anchors = "".join(f'<a href="{link}">{link}</a>' for link in links)
    return (
        f"<html><head><title>{title}</title></head><body><nav>Menu Home</nav>"
        f"<main><h1>{title}</h1><p>Introduction to {title.lower()}.</p>{body}{anchors}</main>"
        f"<footer>Footer</footer></body></html>"
    )


_RETRIES_PAGE = _page(
    "Retries",
    [("Backoff", "Backoff doubles the wait: backoff, then backoff again."), ("Limits", "Limits cap the limits.")],
)


class _FakeVertex:
    """Vertex AI's `:predict` for a text embedding model: a vector of word counts over `_VOCABULARY`."""

    def __init__(self) -> None:
        self.requests: list[dict] = []
        self.paths: list[str] = []
        # Statuses the next requests answer with, one each, before any is served.
        self.failNext: list[int] = []

    def handle(self, request: httpx.Request) -> httpx.Response:
        self.paths.append(request.url.path)
        if self.failNext:
            status = self.failNext.pop(0)
            return httpx.Response(status, json={"error": {"code": status, "message": "injected", "status": "UNAVAILABLE"}})
        body = json.loads(request.content)
        self.requests.append(body)
        if not request.url.path.endswith(f"/models/{_MODEL}:predict"):
            return httpx.Response(404, json={"error": {"message": f"unexpected path {request.url.path}"}})
        dim = body["parameters"]["outputDimensionality"]
        predictions = []
        for instance in body["instances"]:
            words = instance["content"].lower().replace(".", " ").replace(",", " ").replace(":", " ").split()
            vector = [words.count(word) + 0.25 for word in _VOCABULARY][:dim]
            predictions.append({"embeddings": {"values": vector, "statistics": {"token_count": len(words)}}})
        return httpx.Response(200, json={"predictions": predictions})

    def embeddedTexts(self) -> list[str]:
        return [instance["content"] for body in self.requests for instance in body["instances"]]


class _FakeTime:
    """A clock and a sleep for the links wait: each sleep records its length and advances the clock by it.

    With `gate` set, the first sleep sets `sleeping` and then waits for `gate`.
    """

    def __init__(self) -> None:
        self.now = 1000.0
        self.sleeps: list[float] = []
        self.sleeping = asyncio.Event()
        self.gate: Optional[asyncio.Event] = None

    def clock(self) -> float:
        return self.now

    async def async_sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        if self.gate is not None:
            self.sleeping.set()
            await self.gate.wait()
            self.gate = None
        self.now += seconds


class _BarrierEmbedder:
    """The real embedder, entered only once `parties` calls are waiting: concurrent deliveries pass it together."""

    def __init__(self, inner: embed_index.ChunkEmbedder, parties: int) -> None:
        self._inner = inner
        self._parties = parties
        self._arrived = 0
        self._all = asyncio.Event()

    async def async_embedDocuments(self, texts, *, dim: int) -> list[list[float]]:
        self._arrived += 1
        if self._arrived >= self._parties:
            self._all.set()
        await asyncio.wait_for(self._all.wait(), _HANG_GUARD_SECONDS)
        return await self._inner.async_embedDocuments(texts, dim=dim)


class _GatedEmbedder:
    """The real embedder, entered only once `gate` opens; `entered` is set when the first call arrives."""

    def __init__(self, inner: embed_index.ChunkEmbedder) -> None:
        self._inner = inner
        self.entered = asyncio.Event()
        self.gate = asyncio.Event()

    async def async_embedDocuments(self, texts, *, dim: int) -> list[list[float]]:
        self.entered.set()
        await asyncio.wait_for(self.gate.wait(), _HANG_GUARD_SECONDS)
        return await self._inner.async_embedDocuments(texts, dim=dim)


class EmbedTestBase(unittest.IsolatedAsyncioTestCase):
    """One in-memory PostgreSQL serves the module; each test opens its own `ProgressDb`, bucket and model."""

    db: InmemoryDocSearchDb

    @classmethod
    def setUpClass(cls) -> None:
        logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
        cls.db = InmemoryDocSearchDb(database="doc_search")

    @classmethod
    def tearDownClass(cls) -> None:
        cls.db.tearDown()

    async def asyncSetUp(self) -> None:
        self.progressDb = progress_db.ProgressDb(
            progress_db.ProgressDbConfig(
                database=self.db.getDatabase(),
                dbUser=self.db.getUser(),
                dbTarget=f"unix://{self.db.getSocketPath()}",
            )
        )
        self.addAsyncCleanup(self.progressDb.async_close)
        self.sessionMaker = await self.progressDb.async_sessionMaker()
        self.frontier = Frontier(self.sessionMaker, robots=None)
        self.gcs = FakeGcs(bucket=_BUCKET, token=_TOKEN)
        gcsClient = httpx.AsyncClient(transport=self.gcs.transport())
        self.addAsyncCleanup(gcsClient.aclose)
        self.gcsSleeps: list[float] = []

        async def recordGcsSleep(seconds: float) -> None:
            self.gcsSleeps.append(seconds)

        self.objects = GcsObjects(
            bucket=_BUCKET, credentials=FakeCredentials([_TOKEN]), httpClient=gcsClient, sleep=recordGcsSleep
        )
        self.time = _FakeTime()
        self.extractor = PageExtractor(objects=self.objects)
        self.vertex = _FakeVertex()
        vertexClient = httpx.AsyncClient(transport=httpx.MockTransport(self.vertex.handle))
        self.addAsyncCleanup(vertexClient.aclose)
        self.genai = genai.Client(
            vertexai=True,
            project=_PROJECT,
            location=_REGION,
            credentials=google.oauth2.credentials.Credentials(token="vertex-token"),
            http_options=vertexHttpOptions(httpxAsyncClient=vertexClient),
        )

    def _indexer(self, *, embedder: Optional[embed_index.ChunkEmbedder] = None, **overrides) -> embed_index.EmbedIndexer:
        args = {"dim": _DIM, "batchSize": 2, "clock": self.time.clock, "sleep": self.time.async_sleep}
        args.update(overrides)
        return embed_index.EmbedIndexer(
            self.sessionMaker,
            chunkSource=embed_index.GcsChunkSource(self.objects),
            embedder=embedder or embed_index.GenaiChunkEmbedder(client=self.genai, model=_MODEL),
            objects=self.objects,
            **args,
        )

    async def _async_index(self, startUrl: str, *, maxDepth: int = 0) -> uuid.UUID:
        validated = validateRequest(
            doc_search_pb2.IndexRequest(start_url=startUrl, max_depth=maxDepth),
            defaultMaxDepth=2,
            defaultMaxPages=500,
        )
        indexId, _ = await async_createIndex(self.sessionMaker, validated, requestKey=_messageId())
        return indexId

    async def _async_fetched(self, task: doc_search_pb2.FetchTask, html: str) -> doc_search_pb2.FetchResult:
        """`fetch`'s part: the raw page in the bucket with its URL metadata, and its outcome to frontier."""

        name = rawObjectName(task.index_id, task.url_hash)
        self.gcs.put(name, html.encode("utf-8"), contentType="text/html; charset=utf-8", metadata={"url": task.url})
        result = doc_search_pb2.FetchResult(
            index_id=task.index_id,
            url_hash=task.url_hash,
            outcome="OK",
            raw_page_ref=gsRef(_BUCKET, name),
            content_type="text/html; charset=utf-8",
            depth=task.depth,
            attempt=task.attempt,
        )
        await self.frontier.async_recordFetch(result)
        return result

    async def _async_extracted(
        self, task: doc_search_pb2.FetchTask, html: str
    ) -> tuple[doc_search_pb2.ChunkBatch, list[doc_search_pb2.FetchTask]]:
        """Fetch and extract a page for real: its links reach frontier, its chunk batch is returned for embed."""

        output = await self.extractor.async_extract(await self._async_fetched(task, html))
        step, _ = await self.frontier.async_recordLinks(output.links)
        assert output.chunks is not None
        return output.chunks, step.tasks

    async def _async_startPage(self, html: str = _RETRIES_PAGE, *, maxDepth: int = 0):
        """A new index whose start page is fetched and extracted; (index id, its task, its chunk batch, child tasks)."""

        indexId = await self._async_index(f"https://{_newHost()}/docs/", maxDepth=maxDepth)
        seeded, _ = await self.frontier.async_seed(doc_search_pb2.CrawlSeed(index_id=str(indexId)))
        task = seeded.tasks[0]
        batch, children = await self._async_extracted(task, html)
        return indexId, task, batch, children

    async def _async_shards(self, indexId: uuid.UUID) -> list[TabShards]:
        async with self.sessionMaker() as session:
            return list(
                (
                    await session.execute(
                        select(TabShards).where(TabShards.index_id == indexId).order_by(TabShards.writer_key)
                    )
                ).scalars()
            )

    async def _async_indexRow(self, indexId: uuid.UUID) -> TabIndexes:
        async with self.sessionMaker() as session:
            return await session.get(TabIndexes, indexId)

    async def _async_urlRow(self, task: doc_search_pb2.FetchTask) -> TabUrls:
        async with self.sessionMaker() as session:
            return await session.get(TabUrls, (uuid.UUID(task.index_id), bytes.fromhex(task.url_hash)))

    def _manifest(self, indexId: uuid.UUID) -> Optional[shard_format.Manifest]:
        stored = self.gcs.objects.get(shard_format.manifestObjectName(str(indexId)))
        return None if stored is None else shard_format.decodeManifest(stored.data)

    def _chunksObject(self, batch: doc_search_pb2.ChunkBatch) -> dict:
        return json.loads(self.gcs.objects[batch.chunks_ref.split("/", 3)[3]].data)

    def _uploads(self, indexId: uuid.UUID) -> list[str]:
        prefix = f"indexes/{indexId}/"
        return [name for method, name in self.gcs.requests if method == "POST" and name.startswith(prefix)]


class EmbedPublishTest(EmbedTestBase):
    async def test_aPagesChunksAreEmbeddedSealedPublishedAndSearchable(self) -> None:
        indexId, task, batch, _ = await self._async_startPage()
        chunks = self._chunksObject(batch)["chunks"]
        self.assertGreaterEqual(len(chunks), 3)

        outcome = await self._indexer().async_embedBatch(batch, messageId=_messageId())

        self.assertEqual(
            (outcome.changed, outcome.detail, outcome.shards, outcome.publishedVersion, outcome.manifest),
            (True, "DONE", 1, 1, "written"),
        )
        # Batches of two chunks, each embedded as a retrieval document with the shard's dimensions.
        self.assertEqual([len(body["instances"]) for body in self.vertex.requests], [2] * (len(chunks) // 2) + [1] * (len(chunks) % 2))
        for body in self.vertex.requests:
            self.assertEqual(body["parameters"]["outputDimensionality"], _DIM)
            self.assertEqual({instance["task_type"] for instance in body["instances"]}, {"RETRIEVAL_DOCUMENT"})
        # The database: the shard sealed in version 1, the page embedded, the index done at version 1.
        (shard,) = await self._async_shards(indexId)
        self.assertEqual((shard.state, shard.version, shard.chunk_count), ("SEALED", 1, len(chunks)))
        objectName = shard_format.shardObjectName(str(indexId), str(shard.shard_id))
        self.assertEqual(shard.gcs_path, gsRef(_BUCKET, objectName))
        url = await self._async_urlRow(task)
        self.assertEqual((url.state, url.chunks_path), ("EMBEDDED", batch.chunks_ref))
        index = await self._async_indexRow(indexId)
        self.assertEqual((index.state, index.published_version), ("DONE", 1))
        # The bucket: the shard object holds every chunk with a unit vector, and the manifest lists it.
        stored = shard_format.decodeShard(self.gcs.objects[objectName].data)
        self.assertEqual(stored.dim, _DIM)
        self.assertEqual(
            [(chunk.url, list(chunk.headingPath), chunk.text) for chunk in stored.chunks],
            [(task.url, chunk["heading_path"], chunk["text"]) for chunk in chunks],
        )
        for row in stored.rows():
            self.assertAlmostEqual(math.sqrt(sum(value * value for value in row)), 1.0, places=5)
        self.assertEqual(
            self._manifest(indexId),
            shard_format.Manifest(version=1, shards=(shard_format.ShardRef(str(shard.shard_id), objectName, len(chunks)),)),
        )
        # The shard object went up before the manifest.
        self.assertEqual(self._uploads(indexId)[-2:], [objectName, shard_format.manifestObjectName(str(indexId))])

        # search_tool reads what embed published, and ranks the backoff section first for "backoff".
        readerClient = httpx.AsyncClient(transport=self.gcs.transport())
        self.addAsyncCleanup(readerClient.aclose)
        reader = search_index.GcsReader(
            bucket=_BUCKET,
            tokenSource=search_index.credentialTokenSource(FakeCredentials([_TOKEN]), request=object()),
            httpClient=readerClient,
        )
        searcher = search_index.IndexSearcher(
            reader=reader, embedder=search_index.GenaiQueryEmbedder(client=self.genai, model=_MODEL)
        )
        result = await searcher.async_search(indexId=str(indexId), query="backoff", topK=2)
        self.assertEqual(result.version, 1)
        self.assertEqual(result.hits[0].chunk.headingPath[-1], "Backoff")

    async def test_aPageWithMoreChunksThanTheBoundFillsSeveralShards(self) -> None:
        indexId, _, batch, _ = await self._async_startPage()
        chunkCount = len(self._chunksObject(batch)["chunks"])
        messageId = _messageId()

        outcome = await self._indexer(maxShardChunks=2).async_embedBatch(batch, messageId=messageId)

        shards = await self._async_shards(indexId)
        expectedShards = math.ceil(chunkCount / 2)
        self.assertEqual(outcome.shards, expectedShards)
        self.assertEqual([shard.writer_key for shard in shards], embed_index.writerKeys(messageId, expectedShards))
        self.assertEqual([shard.chunk_count for shard in shards], [min(2, chunkCount - 2 * i) for i in range(expectedShards)])
        self.assertEqual({(shard.state, shard.version) for shard in shards}, {("SEALED", 1)})
        manifest = self._manifest(indexId)
        self.assertEqual(sorted(ref.shardId for ref in manifest.shards), sorted(str(shard.shard_id) for shard in shards))
        self.assertEqual(sum(ref.count for ref in manifest.shards), chunkCount)

    async def test_anIndexFrontierClosesAfterTheLastEmbedHasEveryShardPublished(self) -> None:
        linked = _page("Retries", [("Backoff", "Backoff.")], links=("p2", "p3"))
        indexId, _, startBatch, children = await self._async_startPage(linked, maxDepth=1)
        self.assertEqual(len(children), 2)
        indexer = self._indexer()
        first = await indexer.async_embedBatch(startBatch, messageId=_messageId())
        failing, embedded = children
        childBatch, _ = await self._async_extracted(embedded, _page("Child", [("Jitter", "Jitter.")]))
        last = await indexer.async_embedBatch(childBatch, messageId=_messageId())
        self.assertEqual((first.publishedVersion, last.publishedVersion, last.detail), (1, 2, "CRAWLING"))

        # The last page's fetch fails after the last embed: frontier, not embed, closes the index.
        step, _ = await self.frontier.async_recordFetch(
            doc_search_pb2.FetchResult(
                index_id=failing.index_id, url_hash=failing.url_hash, outcome="FAILED", attempt=failing.attempt
            )
        )

        self.assertEqual(step.detail, "DONE")
        index = await self._async_indexRow(indexId)
        self.assertEqual((index.state, index.published_version), ("DONE", 2))
        shards = await self._async_shards(indexId)
        self.assertEqual(sorted(shard.version for shard in shards), [1, 2])
        manifest = self._manifest(indexId)
        self.assertEqual(manifest.version, index.published_version)
        self.assertEqual(sorted(ref.shardId for ref in manifest.shards), sorted(str(shard.shard_id) for shard in shards))

    async def test_concurrentPagesPublishSuccessiveVersionsAndTheNewestManifestStays(self) -> None:
        linked = _page("Retries", [("Backoff", "Backoff.")], links=("p2", "p3"))
        indexId, _, startBatch, children = await self._async_startPage(linked, maxDepth=1)
        indexer = self._indexer()
        await indexer.async_embedBatch(startBatch, messageId=_messageId())
        childBatches = [(await self._async_extracted(child, _page("Child", [("Jitter", "Jitter.")])))[0] for child in children]

        outcomes = await asyncio.wait_for(
            asyncio.gather(*(indexer.async_embedBatch(batch, messageId=_messageId()) for batch in childBatches)),
            _HANG_GUARD_SECONDS,
        )

        self.assertEqual(sorted(outcome.publishedVersion for outcome in outcomes), [2, 3])
        index = await self._async_indexRow(indexId)
        self.assertEqual((index.state, index.published_version), ("DONE", 3))
        manifest = self._manifest(indexId)
        self.assertEqual(manifest.version, 3)
        self.assertEqual(len(manifest.shards), 3)
        self.assertEqual(sorted(shard.version for shard in await self._async_shards(indexId)), [1, 2, 3])


class EmbedManifestTest(EmbedTestBase):
    async def test_theDatabaseIsPublishedBeforeTheManifestAndARedeliveryCatchesTheManifestUp(self) -> None:
        indexId, task, batch, _ = await self._async_startPage()
        manifestName = shard_format.manifestObjectName(str(indexId))
        self.gcs.failUploads[manifestName] = 503
        messageId = _messageId()

        with self.assertRaises(GcsError):
            await self._indexer().async_embedBatch(batch, messageId=messageId)

        # The delivery stopped at the manifest: the database already holds version 1.
        self.assertIsNone(self._manifest(indexId))
        self.assertEqual((await self._async_indexRow(indexId)).published_version, 1)
        self.assertEqual([(s.state, s.version) for s in await self._async_shards(indexId)], [("SEALED", 1)])
        self.assertEqual((await self._async_urlRow(task)).state, "EMBEDDED")
        requestsBefore = len(self.vertex.requests)

        del self.gcs.failUploads[manifestName]
        redelivered = await self._indexer().async_embedBatch(batch, messageId=messageId)

        self.assertEqual(
            (redelivered.changed, redelivered.detail, redelivered.publishedVersion, redelivered.manifest),
            (False, "already embedded", 1, "written"),
        )
        self.assertEqual(len(self.vertex.requests), requestsBefore)
        self.assertEqual(self._manifest(indexId).version, 1)
        self.assertEqual(len(await self._async_shards(indexId)), 1)

    async def test_aStaleWritersPreconditionFailureIsNotAnError(self) -> None:
        indexId, _, batch, _ = await self._async_startPage()
        manifestName = shard_format.manifestObjectName(str(indexId))
        newer = shard_format.encodeManifest(shard_format.Manifest(version=7, shards=()))

        def landNewerFirst(name: str) -> None:
            # Another writer publishes version 7 between this writer's read and its write.
            if name == manifestName and manifestName not in self.gcs.objects:
                self.gcs.put(manifestName, newer)

        self.gcs.beforeUpload = landNewerFirst

        outcome = await self._indexer().async_embedBatch(batch, messageId=_messageId())

        self.assertEqual((outcome.changed, outcome.publishedVersion, outcome.manifest), (True, 1, "newer"))
        self.assertEqual(self.gcs.objects[manifestName].data, newer)
        # The one manifest write this writer made was refused by its precondition.
        self.assertEqual(self._uploads(indexId).count(manifestName), 1)

    async def test_aRaceLostToAnOlderManifestIsRetriedAndWins(self) -> None:
        indexId, _, batch, _ = await self._async_startPage()
        manifestName = shard_format.manifestObjectName(str(indexId))

        def landOlderFirst(name: str) -> None:
            if name == manifestName and manifestName not in self.gcs.objects:
                self.gcs.put(manifestName, shard_format.encodeManifest(shard_format.Manifest(version=0, shards=())))

        self.gcs.beforeUpload = landOlderFirst

        outcome = await self._indexer().async_embedBatch(batch, messageId=_messageId())

        self.assertEqual(outcome.manifest, "written")
        self.assertEqual(self._manifest(indexId).version, 1)
        self.assertEqual(self._uploads(indexId).count(manifestName), 2)


class EmbedRedeliveryTest(EmbedTestBase):
    def _shardName(self, indexId: uuid.UUID, messageId: str) -> tuple[str, str]:
        (writerKey,) = embed_index.writerKeys(messageId, 1)
        return writerKey, shard_format.shardObjectName(str(indexId), str(embed_index.shardIdOf(indexId, writerKey)))

    async def test_aShardWriteWhoseResponseIsLostKeepsTheObjectAndSealsIt(self) -> None:
        indexId, task, batch, _ = await self._async_startPage()
        chunkCount = len(self._chunksObject(batch)["chunks"])
        messageId = _messageId()
        writerKey, objectName = self._shardName(indexId, messageId)
        # The first upload lands but its answer is a 503; the retry meets "no such object yet".
        self.gcs.failUploadsAfterStore[objectName] = 503

        outcome = await self._indexer().async_embedBatch(batch, messageId=messageId)

        self.assertEqual((outcome.changed, outcome.publishedVersion), (True, 1))
        self.assertEqual(self._uploads(indexId).count(objectName), 2)
        (sealed,) = await self._async_shards(indexId)
        self.assertEqual((sealed.writer_key, sealed.state, sealed.version, sealed.chunk_count), (writerKey, "SEALED", 1, chunkCount))
        # The object stands as the first upload wrote it.
        self.assertEqual(len(shard_format.decodeShard(self.gcs.objects[objectName].data).chunks), chunkCount)
        self.assertEqual([(ref.objectName, ref.count) for ref in self._manifest(indexId).shards], [(objectName, chunkCount)])

    async def test_aKeptShardIsSealedWithTheChunkCountItHolds(self) -> None:
        indexId, _, batch, _ = await self._async_startPage()
        self.assertGreater(len(self._chunksObject(batch)["chunks"]), 1)
        messageId = _messageId()
        _, objectName = self._shardName(indexId, messageId)
        # An earlier attempt wrote the shard from a chunks object that held one chunk.
        kept = shard_format.encodeShard(
            dim=_DIM, vectors=[[1.0, 0.0, 0.0, 0.0]], chunks=[shard_format.Chunk(url="u", headingPath=(), text="earlier")]
        )
        generation = self.gcs.put(objectName, kept)

        outcome = await self._indexer().async_embedBatch(batch, messageId=messageId)

        self.assertTrue(outcome.changed)
        self.assertEqual(self.gcs.objects[objectName].generation, generation)
        (sealed,) = await self._async_shards(indexId)
        self.assertEqual((sealed.state, sealed.chunk_count), ("SEALED", 1))
        self.assertEqual([ref.count for ref in self._manifest(indexId).shards], [1])

    async def test_aKeptShardThatDoesNotDecodeIsRefused(self) -> None:
        indexId, task, batch, _ = await self._async_startPage()
        messageId = _messageId()
        _, objectName = self._shardName(indexId, messageId)
        self.gcs.put(objectName, b"not a shard")

        with self.assertRaises(shard_format.ShardFormatError):
            await self._indexer().async_embedBatch(batch, messageId=messageId)

        self.assertEqual([shard.state for shard in await self._async_shards(indexId)], ["WRITING"])
        self.assertEqual((await self._async_urlRow(task)).state, "EXTRACTED")
        self.assertIsNone(self._manifest(indexId))

    async def _async_concurrentDeliveries(self, messageIds: list[str]):
        indexId, task, batch, _ = await self._async_startPage()
        embedder = _BarrierEmbedder(embed_index.GenaiChunkEmbedder(client=self.genai, model=_MODEL), len(messageIds))
        indexer = self._indexer(embedder=embedder)
        outcomes = await asyncio.wait_for(
            asyncio.gather(*(indexer.async_embedBatch(batch, messageId=messageId) for messageId in messageIds)),
            _HANG_GUARD_SECONDS,
        )
        return indexId, task, outcomes

    async def _async_assertOneEmbedding(self, indexId: uuid.UUID, task, outcomes) -> None:
        self.assertEqual(sorted(outcome.changed for outcome in outcomes), [False, True])
        loser = next(outcome for outcome in outcomes if not outcome.changed)
        self.assertEqual((loser.detail, loser.publishedVersion), ("page is EMBEDDED", 1))
        self.assertIn(loser.manifest, ("current", "written"))
        (shard,) = await self._async_shards(indexId)
        self.assertEqual((shard.state, shard.version), ("SEALED", 1))
        self.assertEqual((await self._async_urlRow(task)).state, "EMBEDDED")
        index = await self._async_indexRow(indexId)
        self.assertEqual(index.published_version, 1)
        manifest = self._manifest(indexId)
        self.assertEqual(manifest.version, index.published_version)
        self.assertEqual([ref.shardId for ref in manifest.shards], [str(shard.shard_id)])

    async def test_twoConcurrentDeliveriesOfOneMessageEmbedThePageOnce(self) -> None:
        messageId = _messageId()
        indexId, task, outcomes = await self._async_concurrentDeliveries([messageId, messageId])
        await self._async_assertOneEmbedding(indexId, task, outcomes)

    async def test_twoMessagesForOnePageEmbedItOnceAndDropTheLosersRows(self) -> None:
        indexId, task, outcomes = await self._async_concurrentDeliveries([_messageId(), _messageId()])
        await self._async_assertOneEmbedding(indexId, task, outcomes)

    async def test_aRepeatedDeliveryChangesNothing(self) -> None:
        indexId, _, batch, _ = await self._async_startPage()
        messageId = _messageId()
        indexer = self._indexer()

        first = await indexer.async_embedBatch(batch, messageId=messageId)
        requests = len(self.vertex.requests)
        second = await indexer.async_embedBatch(batch, messageId=messageId)

        self.assertEqual([first.changed, second.changed], [True, False])
        self.assertEqual((second.detail, second.manifest), ("already embedded", "current"))
        self.assertEqual(len(self.vertex.requests), requests)
        self.assertEqual(len(await self._async_shards(indexId)), 1)
        self.assertEqual((await self._async_indexRow(indexId)).published_version, 1)

    async def test_aBatchBeforeItsLinksIsNotReadyAndEmbedsNothing(self) -> None:
        indexId = await self._async_index(f"https://{_newHost()}/docs/")
        seeded, _ = await self.frontier.async_seed(doc_search_pb2.CrawlSeed(index_id=str(indexId)))
        task = seeded.tasks[0]
        page = await self._async_fetched(task, _RETRIES_PAGE)
        output = await self.extractor.async_extract(page)

        with self.assertRaises(embed_index.NotReadyError):
            await self._indexer().async_embedBatch(output.chunks, messageId=_messageId())

        # Five minutes of looking again, the pause doubling from 0.5 s to 10 s.
        self.assertEqual(self.time.sleeps[:6], [0.5, 1.0, 2.0, 4.0, 8.0, 10.0])
        self.assertEqual(set(self.time.sleeps[5:-1]), {10.0})
        self.assertAlmostEqual(sum(self.time.sleeps), embed_index.DEFAULT_LINKS_WAIT_SECONDS)
        self.assertEqual(self.vertex.requests, [])
        self.assertEqual(await self._async_shards(indexId), [])
        self.assertEqual((await self._async_urlRow(task)).state, "FETCHING")

    async def test_aBatchWaitsForLinksThatArriveWhileItWaits(self) -> None:
        indexId = await self._async_index(f"https://{_newHost()}/docs/")
        seeded, _ = await self.frontier.async_seed(doc_search_pb2.CrawlSeed(index_id=str(indexId)))
        task = seeded.tasks[0]
        output = await self.extractor.async_extract(await self._async_fetched(task, _RETRIES_PAGE))
        self.time.gate = gate = asyncio.Event()
        embedding = asyncio.create_task(self._indexer().async_embedBatch(output.chunks, messageId=_messageId()))
        # The batch is waiting: it has read the page, found it FETCHING, and gone to sleep.
        await asyncio.wait_for(self.time.sleeping.wait(), _HANG_GUARD_SECONDS)
        self.assertFalse(embedding.done())

        await self.frontier.async_recordLinks(output.links)
        gate.set()
        outcome = await asyncio.wait_for(embedding, _HANG_GUARD_SECONDS)

        self.assertEqual((outcome.changed, outcome.detail), (True, "DONE"))
        self.assertEqual((await self._async_urlRow(task)).state, "EMBEDDED")
        self.assertEqual(self.time.sleeps, [0.5])


class EmbedReclaimTest(EmbedTestBase):
    """frontier reclaims an `EXTRACTED` row after its embed timeout; embed keeps nothing of the old dispatch."""

    async def _async_reclaim(self, indexId: uuid.UUID) -> doc_search_pb2.FetchTask:
        """The embed timeout passes: the next dispatch on the host takes the page again; its new task."""

        async with self.sessionMaker() as session, session.begin():
            await session.execute(
                update(TabUrls)
                .where(TabUrls.index_id == indexId, TabUrls.state == progress_db.URL_EXTRACTED)
                .values(updated_at=func.now() - datetime.timedelta(seconds=DEFAULT_EMBED_TIMEOUT_SECONDS + 1))
            )
        step, _ = await self.frontier.async_seed(doc_search_pb2.CrawlSeed(index_id=str(indexId)))
        (task,) = step.tasks
        return task

    async def test_aPageReclaimedMidEmbedDropsTheOldBatchAndSealsTheNewOne(self) -> None:
        indexId, first, firstBatch, _ = await self._async_startPage()
        self.assertEqual((first.attempt, firstBatch.attempt), (1, 1))
        gated = _GatedEmbedder(embed_index.GenaiChunkEmbedder(client=self.genai, model=_MODEL))
        indexer = self._indexer(embedder=gated)
        embedding = asyncio.create_task(indexer.async_embedBatch(firstBatch, messageId=_messageId()))
        # The first batch found the page EXTRACTED at its attempt and is embedding it.
        await asyncio.wait_for(gated.entered.wait(), _HANG_GUARD_SECONDS)

        # The embed outlives frontier's embed timeout: the page is reclaimed, fetched and extracted again.
        second = await self._async_reclaim(indexId)
        self.assertEqual((second.url_hash, second.attempt), (first.url_hash, 2))
        secondBatch, _ = await self._async_extracted(second, _RETRIES_PAGE)
        self.assertEqual(secondBatch.attempt, 2)
        self.assertEqual((await self._async_urlRow(second)).state, "EXTRACTED")
        gated.gate.set()
        stale = await asyncio.wait_for(embedding, _HANG_GUARD_SECONDS)

        # The old batch seals nothing and keeps no shard rows, though the row is EXTRACTED again.
        self.assertEqual((stale.changed, stale.detail, stale.shards), (False, embed_index.STALE_ATTEMPT, 0))
        self.assertEqual(await self._async_shards(indexId), [])
        url = await self._async_urlRow(second)
        self.assertEqual((url.state, url.attempts), ("EXTRACTED", 2))
        self.assertEqual((await self._async_indexRow(indexId)).published_version, 0)
        self.assertIsNone(self._manifest(indexId))

        fresh = await self._indexer().async_embedBatch(secondBatch, messageId=_messageId())

        self.assertEqual(
            (fresh.changed, fresh.detail, fresh.shards, fresh.publishedVersion, fresh.manifest),
            (True, "DONE", 1, 1, "written"),
        )
        (shard,) = await self._async_shards(indexId)
        self.assertEqual((shard.state, shard.version), ("SEALED", 1))
        url = await self._async_urlRow(second)
        self.assertEqual((url.state, url.attempts, url.chunks_path), ("EMBEDDED", 2, secondBatch.chunks_ref))
        self.assertEqual([ref.shardId for ref in self._manifest(indexId).shards], [str(shard.shard_id)])

    async def test_aBatchFromAReclaimedDispatchIsDroppedWithoutWaitingForLinks(self) -> None:
        indexId, _, firstBatch, _ = await self._async_startPage()
        second = await self._async_reclaim(indexId)

        outcome = await self._indexer().async_embedBatch(firstBatch, messageId=_messageId())

        self.assertEqual((outcome.changed, outcome.detail), (False, embed_index.STALE_ATTEMPT))
        # The row is FETCHING at attempt 2: the old batch does not wait for links that are not its own.
        self.assertEqual(self.time.sleeps, [])
        self.assertEqual(self.vertex.requests, [])
        self.assertEqual(await self._async_shards(indexId), [])
        url = await self._async_urlRow(second)
        self.assertEqual((url.state, url.attempts), ("FETCHING", 2))

    async def _async_crashedDelivery(self, indexId: uuid.UUID, batch, messageId: str) -> str:
        """A delivery that records its shard `WRITING` and dies before sealing it; its writer key."""

        (writerKey,) = embed_index.writerKeys(messageId, 1)
        objectName = shard_format.shardObjectName(str(indexId), str(embed_index.shardIdOf(indexId, writerKey)))
        self.gcs.put(objectName, b"not a shard")
        with self.assertRaises(shard_format.ShardFormatError):
            await self._indexer().async_embedBatch(batch, messageId=messageId)
        return writerKey

    async def test_aStaleRedeliveryDeletesItsCrashedAttemptsWritingRows(self) -> None:
        indexId, _, firstBatch, _ = await self._async_startPage()
        redelivered, other = _messageId(), _messageId()
        redeliveredKey = await self._async_crashedDelivery(indexId, firstBatch, redelivered)
        otherKey = await self._async_crashedDelivery(indexId, firstBatch, other)
        self.assertEqual(
            sorted((shard.writer_key, shard.state) for shard in await self._async_shards(indexId)),
            sorted([(redeliveredKey, "WRITING"), (otherKey, "WRITING")]),
        )
        await self._async_reclaim(indexId)

        outcome = await self._indexer().async_embedBatch(firstBatch, messageId=redelivered)

        self.assertEqual((outcome.changed, outcome.detail), (False, embed_index.STALE_ATTEMPT))
        # Only the redelivered message's row goes; another delivery's row is that delivery's to drop.
        self.assertEqual(
            [(shard.writer_key, shard.state) for shard in await self._async_shards(indexId)],
            [(otherKey, "WRITING")],
        )


class TransientFailureTest(EmbedTestBase):
    async def test_aVertexAi503IsRetriedByTheClient(self) -> None:
        indexId, _, batch, _ = await self._async_startPage()
        self.vertex.failNext = [503]

        outcome = await self._indexer(batchSize=16).async_embedBatch(batch, messageId=_messageId())

        self.assertEqual((outcome.changed, outcome.publishedVersion), (True, 1))
        # Two requests reached the model: the refused one and its retry, which embedded every chunk.
        self.assertEqual(len(self.vertex.paths), 2)
        self.assertEqual(len(self.vertex.requests), 1)

    async def test_aGcsWriteAnswered503IsRetriedWithBackoff(self) -> None:
        name = "indexes/retry/object.json"
        self.gcs.failNext[("POST", name)] = [503]

        await self.objects.async_write(name, b"{}", contentType="application/json")

        self.assertEqual(self.gcs.objects[name].data, b"{}")
        self.assertEqual(self.gcsSleeps, [1.0])

    async def test_aGcsReadAnswered429Then503IsRetriedWithBackoff(self) -> None:
        name = "indexes/retry/read.json"
        self.gcs.put(name, b"[1]")
        self.gcs.failNext[("GET", name)] = [429, 503]

        read = await self.objects.async_read(name)

        self.assertEqual(read.data, b"[1]")
        self.assertEqual(self.gcsSleeps, [1.0, 2.0])

    async def test_aGcsFailureThatPersistsFailsAfterFiveAttempts(self) -> None:
        name = "indexes/retry/never.json"
        self.gcs.failUploads[name] = 503

        with self.assertRaises(GcsError) as raised:
            await self.objects.async_write(name, b"{}", contentType="application/json")

        self.assertEqual(raised.exception.status, 503)
        self.assertEqual(self.gcsSleeps, [1.0, 2.0, 4.0, 8.0])
        self.assertEqual([request for request in self.gcs.requests if request[1] == name], [("POST", name)] * 5)


class EmbedOperatorTest(unittest.TestCase):
    def test_theWebNeedsItsInitArgs(self) -> None:
        with self.assertRaisesRegex(ValueError, "embed on the web needs init args"):
            EmbedOperator(database="doc_search", db_user="user", db_target="unix:///tmp/.s.PGSQL.5432")

    def test_theSyntheticSiteNeedsOnlyTheDatabase(self) -> None:
        EmbedOperator(site=SITE_SYNTHETIC, database="doc_search", db_user="user", db_target="unix:///tmp/.s.PGSQL.5432")
        with self.assertRaisesRegex(ValueError, "needs --database and --db_user"):
            EmbedOperator(site=SITE_SYNTHETIC)

    def test_numericInitArgsAreCheckedAtStartup(self) -> None:
        database = {"site": SITE_SYNTHETIC, "database": "doc_search", "db_user": "user", "db_target": "unix:///tmp/.s.PGSQL.5432"}
        for name, value, message in (
            ("embedding_dim", 0, "--embedding_dim must be at least 1"),
            ("embed_batch_size", 0, "--embed_batch_size must be at least 1"),
            ("max_shard_chunks", -1, "--max_shard_chunks must be at least 1"),
            ("links_wait_seconds", -1.0, "--links_wait_seconds must not be negative"),
            ("embed_ms", -5, "--embed_ms must not be negative"),
        ):
            with self.subTest(name=name):
                with self.assertRaisesRegex(ValueError, message):
                    EmbedOperator(**database, **{name: value})


if __name__ == "__main__":
    unittest.main()
