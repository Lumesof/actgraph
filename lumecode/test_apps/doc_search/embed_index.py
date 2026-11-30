"""`embed`'s writer of the published index (APP_DESIGN.md sections 2.4, 2.5 and 4).

`EmbedIndexer.async_embedBatch` takes one page's `ChunkBatch` and the
delivery's message id:

1. It waits for the page's links: `frontier` moves the page's `tab_urls` row to
   `EXTRACTED` when it records them, and `embed` moves it on from there. It
   looks again after 0.5 s, doubling to 10 s between looks; a page still
   `QUEUED` or `FETCHING` after `linksWaitSeconds` (300 s) raises
   `NotReadyError`, so the delivery is redelivered. A page already `EMBEDDED`
   (a redelivery) only makes sure the manifest shows the published version.
   A batch whose `attempt` is not the row's current attempt comes from a
   dispatch `frontier` has reclaimed since (the embed took longer than
   `frontier`'s `embed_timeout_seconds`, or its message was lost): it is
   dropped at once, without waiting for links, and the `WRITING` shard rows an
   earlier, crashed attempt of the same delivery left are deleted.
2. It reads the page's chunks (`ChunkSource`) and embeds them in batches of
   `batchSize` with task type `RETRIEVAL_DOCUMENT` and `dim` output dimensions
   (`ChunkEmbedder`), then L2-normalizes every vector, so a reader's cosine is a
   dot product.
3. The page's chunks go into shards of at most `maxShardChunks` chunks. Shard i
   of a delivery has the `writer_key` `<sha256 of the message id>/<i>` and a
   shard id derived from the index and that key, so a redelivery names the same
   rows and the same objects. The rows are inserted `WRITING` (a repeated
   insert does nothing), then the shard objects are written
   (`shard_format.encodeShard`, `indexes/<index_id>/shards/<shard_id>.json`)
   with an "object does not exist" precondition: a shard object is written
   once. A redelivery that finds it written keeps it, reads it, and seals the
   chunk count it holds; one that does not decode as a shard of `dim` refuses
   the delivery.
4. One transaction holding the index row checks the page is still `EXTRACTED`
   at the batch's attempt -- `frontier` may have reclaimed and dispatched it
   again while it was embedded, and a stale batch's shard rows are dropped,
   sealing nothing -- then seals the shards, moves the page to
   `EMBEDDED` (with its chunks reference), marks the index `DONE` when no URL
   is pending (`progress_db.async_closeIfDone`), and publishes the shards it
   sealed: every sealed shard not yet in a version moves into version
   `published_version + 1`, and `published_version` follows. A page with no
   chunks seals nothing and publishes nothing. So every embedded chunk is
   published by the delivery that embedded it, whoever closes the index.
5. After that transaction commits, the version manifest is written
   (`indexes/<index_id>/published.json`, every published shard) with a
   generation precondition on the manifest it read. A manifest at that version
   or newer already there wins: a stale writer stops without an error. A
   precondition failure re-reads and tries again.

So the database always leads the manifest. A delivery that stops between the
two leaves the database published and the manifest behind; its redelivery
finds the page `EMBEDDED` and writes the manifest. A delivery that finds the
page `EMBEDDED` at the seal (another delivery won) drops its unsealed rows and
writes the manifest too. Every row change happens
under the index row's lock, the lock `frontier` also takes, so the `DONE`
check and the version numbers hold under concurrent deliveries.

`--site synthetic` (the shape tests) swaps in `SyntheticChunkSource`,
`SyntheticChunkEmbedder` and `NullObjectStore`: the database side runs as on
the web, with no bucket and no Vertex AI.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import math
import struct
import uuid
from dataclasses import dataclass
from typing import Any, Awaitable, Callable, Optional, Protocol, Sequence

from sqlalchemy import func, select, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from lumecode.test_apps.doc_search import doc_search_pb2
from lumecode.test_apps.doc_search import progress_db
from lumecode.test_apps.doc_search import shard_format
from lumecode.test_apps.doc_search.gcs_objects import GcsError, GcsObject, GcsObjects, GcsPreconditionFailed, parseGsRef
from lumecode.crdb.schemas.doc_search_db.db_orm_models import TabIndexes, TabShards, TabUrls

LOG = logging.getLogger(__name__)

#: The embedding task of a page's chunks; `search_tool` embeds queries as `RETRIEVAL_QUERY`.
DOCUMENT_TASK_TYPE = "RETRIEVAL_DOCUMENT"

DEFAULT_EMBEDDING_DIM = 768
DEFAULT_EMBED_BATCH_SIZE = 16
DEFAULT_MAX_SHARD_CHUNKS = 256
DEFAULT_LINKS_WAIT_SECONDS = 300.0
#: The first wait before a page waiting for its links is looked at again; it doubles up to the maximum.
LINKS_POLL_INITIAL_SECONDS = 0.5
LINKS_POLL_MAX_SECONDS = 10.0
#: Manifest writes a publish tries before it gives up and lets the delivery be retried.
MANIFEST_WRITE_ATTEMPTS = 5

JSON_CONTENT_TYPE = "application/json"
#: `EmbedOutcome.detail` of a batch from a dispatch `frontier` has reclaimed since.
STALE_ATTEMPT = "stale attempt"
_SYNTHETIC_PREFIX = "synthetic://"
#: Shard ids are uuid5 names under this namespace, so a writer key always names the same shard.
_SHARD_ID_NAMESPACE = uuid.UUID("5f1d3a4e-7c55-4b8e-9a2b-0d6c1e8f4a17")


class NotReadyError(RuntimeError):
    """The page's links are not recorded yet; the delivery is to be retried."""


class EmbeddingError(RuntimeError):
    """The embedding model answered with something other than one `dim`-value vector per text."""


class ManifestConflictError(RuntimeError):
    """The manifest kept changing under every write attempt; the delivery is to be retried."""


@dataclass(frozen=True)
class PageChunks:
    """A page's chunks as `extract` wrote them: the page title, and each chunk as the shard holds it."""

    title: str
    chunks: tuple[shard_format.Chunk, ...]


class ChunkSource(Protocol):
    async def async_chunks(self, batch: doc_search_pb2.ChunkBatch) -> PageChunks:
        """The page's chunks that `batch.chunks_ref` refers to."""


class ChunkEmbedder(Protocol):
    async def async_embedDocuments(self, texts: Sequence[str], *, dim: int) -> list[list[float]]:
        """One `dim`-value embedding per text, in order."""


class ObjectStore(Protocol):
    """The slice of `GcsObjects` the indexer uses."""

    def objectRef(self, name: str) -> str: ...

    async def async_read(self, name: str) -> GcsObject: ...

    async def async_write(
        self,
        name: str,
        data: bytes,
        *,
        contentType: str,
        ifGenerationMatch: Optional[int] = None,
    ) -> str: ...


class GcsChunkSource:
    """Reads a page's chunks object (APP_DESIGN.md section 2.3) from the operator's bucket."""

    def __init__(self, objects: GcsObjects) -> None:
        self._objects = objects

    async def async_chunks(self, batch: doc_search_pb2.ChunkBatch) -> PageChunks:
        bucket, name = parseGsRef(batch.chunks_ref)
        if bucket != self._objects.bucket:
            raise ValueError(f"chunks {batch.chunks_ref} are not in this operator's bucket {self._objects.bucket}")
        document = json.loads((await self._objects.async_read(name)).data)
        if not isinstance(document, dict) or not isinstance(document.get("chunks"), list):
            raise ValueError(f"chunks object {batch.chunks_ref} is not {{'url', 'title', 'chunks': [...]}}")
        url = document.get("url") or batch.url
        title = document.get("title") or ""
        chunks = []
        for entry in document["chunks"]:
            headingPath = entry.get("heading_path") if isinstance(entry, dict) else None
            text = entry.get("text") if isinstance(entry, dict) else None
            if not isinstance(text, str) or not isinstance(headingPath, list):
                raise ValueError(f"chunks object {batch.chunks_ref} holds a malformed chunk")
            chunks.append(shard_format.Chunk(url=url, headingPath=tuple(str(h) for h in headingPath), text=text))
        return PageChunks(title=str(title), chunks=tuple(chunks))


class SyntheticChunkSource:
    """The shape tests' synthetic site: one chunk per page, naming its URL."""

    async def async_chunks(self, batch: doc_search_pb2.ChunkBatch) -> PageChunks:
        return PageChunks(
            title=batch.url,
            chunks=(shard_format.Chunk(url=batch.url, headingPath=(), text=f"synthetic page {batch.url}"),),
        )


class GenaiChunkEmbedder:
    """Embeds chunks with a `google-genai` client's async API (Vertex AI) as retrieval documents."""

    def __init__(self, *, client: Any, model: str) -> None:
        if not model:
            raise ValueError("GenaiChunkEmbedder needs an embedding model name")
        self._client = client
        self._model = model

    async def async_embedDocuments(self, texts: Sequence[str], *, dim: int) -> list[list[float]]:
        from google.genai import types

        response = await self._client.aio.models.embed_content(
            model=self._model,
            contents=list(texts),
            config=types.EmbedContentConfig(task_type=DOCUMENT_TASK_TYPE, output_dimensionality=dim),
        )
        embeddings = response.embeddings or []
        if len(embeddings) != len(texts):
            raise EmbeddingError(f"the embedding model returned {len(embeddings)} embeddings for {len(texts)} chunks")
        return [list(embedding.values or ()) for embedding in embeddings]


class SyntheticChunkEmbedder:
    """A deterministic stand-in for the model: each text's vector comes from its SHA-256."""

    async def async_embedDocuments(self, texts: Sequence[str], *, dim: int) -> list[list[float]]:
        vectors = []
        for text in texts:
            values: list[float] = []
            counter = 0
            while len(values) < dim:
                digest = hashlib.sha256(f"{counter}:{text}".encode("utf-8")).digest()
                values.extend(word / 2**31 - 1.0 for word in struct.unpack("<8I", digest))
                counter += 1
            vectors.append(values[:dim])
        return vectors


class NullObjectStore:
    """No bucket (the shape tests): writes succeed and keep nothing, and no object exists."""

    def objectRef(self, name: str) -> str:
        return f"{_SYNTHETIC_PREFIX}{name}"

    async def async_read(self, name: str) -> GcsObject:
        raise GcsError(f"no object {name}: the synthetic site has no bucket", status=404)

    async def async_write(
        self,
        name: str,
        data: bytes,
        *,
        contentType: str,
        ifGenerationMatch: Optional[int] = None,
    ) -> str:
        del data, contentType, ifGenerationMatch
        return self.objectRef(name)


@dataclass
class EmbedOutcome:
    """What one `ChunkBatch` did."""

    #: Whether this delivery moved the page to `EMBEDDED`.
    changed: bool = False
    #: The index's state afterwards, or why the batch changed nothing.
    detail: str = ""
    #: The shards this delivery sealed.
    shards: int = 0
    #: The index's published version afterwards (0 when unknown).
    publishedVersion: int = 0
    #: What the manifest write did: "", "written", "current" or "newer".
    manifest: str = ""


@dataclass(frozen=True)
class _ShardPlan:
    writerKey: str
    shardId: uuid.UUID
    objectName: str
    chunks: tuple[shard_format.Chunk, ...]
    vectors: tuple[tuple[float, ...], ...]


def writerKeys(messageId: str, count: int) -> list[str]:
    """The writer keys of a delivery's `count` shards: derived from the message id, at most 128 characters."""

    prefix = writerKeyPrefix(messageId)
    return [f"{prefix}{index}" for index in range(count)]


def writerKeyPrefix(messageId: str) -> str:
    """What every writer key of a delivery starts with: `<sha256 of the message id>/`."""

    return f"{hashlib.sha256(messageId.encode('utf-8')).hexdigest()}/"


def shardIdOf(indexId: uuid.UUID, writerKey: str) -> uuid.UUID:
    return uuid.uuid5(_SHARD_ID_NAMESPACE, f"{indexId}/{writerKey}")


def embeddingText(title: str, chunk: shard_format.Chunk) -> str:
    """What the model embeds for a chunk: the page title and heading path give the text its context."""

    context = " > ".join(part for part in (title, *chunk.headingPath) if part)
    return f"{context}\n\n{chunk.text}" if context else chunk.text


def normalized(vector: Sequence[float], *, dim: int) -> tuple[float, ...]:
    if len(vector) != dim:
        raise EmbeddingError(f"an embedding has {len(vector)} values, not {dim}")
    norm = math.sqrt(sum(value * value for value in vector))
    if norm == 0.0 or not math.isfinite(norm):
        raise EmbeddingError(f"an embedding has norm {norm}")
    return tuple(value / norm for value in vector)


class EmbedIndexer:
    """Embeds pages into shards and publishes index versions, over the progress database and the bucket."""

    def __init__(
        self,
        sessionMaker: async_sessionmaker[AsyncSession],
        *,
        chunkSource: ChunkSource,
        embedder: ChunkEmbedder,
        objects: ObjectStore,
        dim: int = DEFAULT_EMBEDDING_DIM,
        batchSize: int = DEFAULT_EMBED_BATCH_SIZE,
        maxShardChunks: int = DEFAULT_MAX_SHARD_CHUNKS,
        linksWaitSeconds: float = DEFAULT_LINKS_WAIT_SECONDS,
        clock: Optional[Callable[[], float]] = None,
        sleep: Callable[[float], Awaitable[Any]] = asyncio.sleep,
    ) -> None:
        """`clock` (default: the running loop's) and `sleep` time the wait for a page's links; tests inject both."""

        for name, value in (
            ("dim", dim),
            ("batchSize", batchSize),
            ("maxShardChunks", maxShardChunks),
        ):
            if value < 1:
                raise ValueError(f"{name} must be at least 1, got {value}")
        if linksWaitSeconds < 0:
            raise ValueError(f"linksWaitSeconds must not be negative, got {linksWaitSeconds}")
        self._sessionMaker = sessionMaker
        self._chunkSource = chunkSource
        self._embedder = embedder
        self._objects = objects
        self._dim = dim
        self._batchSize = batchSize
        self._maxShardChunks = maxShardChunks
        self._linksWaitSeconds = linksWaitSeconds
        self._clock = clock
        self._sleep = sleep

    async def async_embedBatch(self, batch: doc_search_pb2.ChunkBatch, *, messageId: str) -> EmbedOutcome:
        """Embed one page's chunks; see the module docstring. Raises `NotReadyError` before the page's links."""

        if not messageId:
            raise ValueError("embedding a batch needs the delivery's message id")
        key = _urlKey(batch.index_id, batch.url_hash)
        if key is None:
            return EmbedOutcome(detail="not an index id and URL hash")
        indexId = key[0]
        row = await self._async_awaitLinks(key, batch.attempt)
        if row is None:
            return EmbedOutcome(detail="unknown page")
        if row.attempts != batch.attempt:
            await self._async_dropUnsealedShards(indexId, messageId)
            return _staleOutcome(row, batch.attempt)
        if row.state == progress_db.URL_EMBEDDED:
            # A redelivery: the page is in the database; the manifest may not have caught up.
            version, manifest = await self._async_ensureManifest(indexId)
            return EmbedOutcome(detail="already embedded", publishedVersion=version, manifest=manifest)
        if row.state != progress_db.URL_EXTRACTED:
            return EmbedOutcome(detail=f"page is {row.state}")

        page = await self._chunkSource.async_chunks(batch)
        vectors = await self._async_embed(page)
        plans = self._plan(indexId, messageId, page.chunks, vectors)
        await self._async_openShards(indexId, plans)
        counts = {plan.writerKey: await self._async_writeShard(plan) for plan in plans}
        outcome, manifest = await self._async_seal(key, batch, plans, counts)
        if manifest is not None:
            outcome.manifest = await self._async_writeManifest(indexId, manifest)
        elif not outcome.changed and outcome.detail == f"page is {progress_db.URL_EMBEDDED}":
            # Another delivery embedded the page first; make sure the manifest caught up with it.
            outcome.publishedVersion, outcome.manifest = await self._async_ensureManifest(indexId)
        return outcome

    async def _async_awaitLinks(self, key: tuple[uuid.UUID, bytes], attempt: int) -> Optional[TabUrls]:
        """The page's row once it has its links, or at once when it is gone or at another attempt."""
        clock = self._clock or asyncio.get_running_loop().time
        deadline = clock() + self._linksWaitSeconds
        pause = LINKS_POLL_INITIAL_SECONDS
        while True:
            async with self._sessionMaker() as session:
                row = await session.get(TabUrls, key)
            if (
                row is None
                or row.attempts != attempt
                or row.state not in (progress_db.URL_QUEUED, progress_db.URL_FETCHING)
            ):
                return row
            remaining = deadline - clock()
            if remaining <= 0:
                raise NotReadyError(f"page {key[1].hex()} of index {key[0]} has no links recorded yet ({row.state})")
            await self._sleep(min(pause, remaining))
            pause = min(pause * 2, LINKS_POLL_MAX_SECONDS)

    async def _async_dropUnsealedShards(self, indexId: uuid.UUID, messageId: str) -> None:
        """Delete the `WRITING` shard rows an earlier, crashed attempt of this delivery left in the index."""

        async with self._sessionMaker() as session, session.begin():
            await session.execute(
                TabShards.__table__.delete().where(
                    TabShards.index_id == indexId,
                    TabShards.writer_key.startswith(writerKeyPrefix(messageId), autoescape=True),
                    TabShards.state == progress_db.SHARD_WRITING,
                )
            )

    async def _async_embed(self, page: PageChunks) -> list[tuple[float, ...]]:
        texts = [embeddingText(page.title, chunk) for chunk in page.chunks]
        vectors: list[tuple[float, ...]] = []
        for start in range(0, len(texts), self._batchSize):
            batch = texts[start : start + self._batchSize]
            embedded = await self._embedder.async_embedDocuments(batch, dim=self._dim)
            if len(embedded) != len(batch):
                raise EmbeddingError(f"{len(embedded)} embeddings for {len(batch)} chunks")
            vectors.extend(normalized(vector, dim=self._dim) for vector in embedded)
        return vectors

    def _plan(
        self,
        indexId: uuid.UUID,
        messageId: str,
        chunks: Sequence[shard_format.Chunk],
        vectors: Sequence[tuple[float, ...]],
    ) -> list[_ShardPlan]:
        starts = list(range(0, len(chunks), self._maxShardChunks))
        plans = []
        for writerKey, start in zip(writerKeys(messageId, len(starts)), starts):
            shardId = shardIdOf(indexId, writerKey)
            end = start + self._maxShardChunks
            plans.append(
                _ShardPlan(
                    writerKey=writerKey,
                    shardId=shardId,
                    objectName=shard_format.shardObjectName(str(indexId), str(shardId)),
                    chunks=tuple(chunks[start:end]),
                    vectors=tuple(vectors[start:end]),
                )
            )
        return plans

    async def _async_openShards(self, indexId: uuid.UUID, plans: Sequence[_ShardPlan]) -> None:
        """Record the delivery's shards `WRITING`; a redelivery's insert finds them and does nothing."""

        if not plans:
            return
        async with self._sessionMaker() as session, session.begin():
            await session.execute(
                insert(TabShards)
                .values(
                    [
                        {
                            "index_id": indexId,
                            "shard_id": plan.shardId,
                            "writer_key": plan.writerKey,
                            "state": progress_db.SHARD_WRITING,
                            "gcs_path": self._objects.objectRef(plan.objectName),
                            "chunk_count": len(plan.chunks),
                        }
                        for plan in plans
                    ]
                )
                .on_conflict_do_nothing()
            )

    async def _async_writeShard(self, plan: _ShardPlan) -> int:
        """Write the shard object unless it exists; return the chunk count the object holds."""

        data = shard_format.encodeShard(dim=self._dim, vectors=plan.vectors, chunks=plan.chunks)
        try:
            await self._objects.async_write(plan.objectName, data, contentType=JSON_CONTENT_TYPE, ifGenerationMatch=0)
            return len(plan.chunks)
        except GcsPreconditionFailed:
            pass
        # An earlier attempt of this delivery wrote it: a shard object is written once, and
        # the row records what the kept object holds, which is what a reader checks.
        kept = shard_format.decodeShard((await self._objects.async_read(plan.objectName)).data)
        if kept.dim != self._dim:
            raise shard_format.ShardFormatError(f"kept shard {plan.objectName} has dim {kept.dim}, not {self._dim}")
        LOG.info(
            f"embed found shard {plan.objectName} already written with {len(kept.chunks)} chunks "
            f"(this attempt has {len(plan.chunks)}); keeping it"
        )
        return len(kept.chunks)

    async def _async_seal(
        self,
        key: tuple[uuid.UUID, bytes],
        batch: doc_search_pb2.ChunkBatch,
        plans: Sequence[_ShardPlan],
        counts: dict[str, int],
    ) -> tuple[EmbedOutcome, Optional[shard_format.Manifest]]:
        indexId, _ = key
        writerKeysOfPlans = [plan.writerKey for plan in plans]
        async with self._sessionMaker() as session, session.begin():
            index = (
                await session.execute(select(TabIndexes).where(TabIndexes.index_id == indexId).with_for_update())
            ).scalar_one_or_none()
            if index is None:
                return EmbedOutcome(detail="unknown index"), None
            row = await session.get(TabUrls, key)
            stale = row is not None and row.attempts != batch.attempt
            if row is None or stale or row.state != progress_db.URL_EXTRACTED:
                # Another delivery embedded the page first, or frontier reclaimed it while this
                # one embedded: drop this delivery's unsealed shards.
                if writerKeysOfPlans:
                    await session.execute(
                        TabShards.__table__.delete().where(
                            TabShards.index_id == indexId,
                            TabShards.writer_key.in_(writerKeysOfPlans),
                            TabShards.state == progress_db.SHARD_WRITING,
                        )
                    )
                if stale:
                    outcome = _staleOutcome(row, batch.attempt)
                    outcome.publishedVersion = index.published_version
                    return outcome, None
                state = "unknown page" if row is None else f"page is {row.state}"
                return EmbedOutcome(detail=state, publishedVersion=index.published_version), None
            for plan in plans:
                await session.execute(
                    update(TabShards)
                    .where(TabShards.index_id == indexId, TabShards.writer_key == plan.writerKey)
                    .values(state=progress_db.SHARD_SEALED, chunk_count=counts[plan.writerKey], updated_at=func.now())
                )
            row.state = progress_db.URL_EMBEDDED
            row.chunks_path = batch.chunks_ref
            row.updated_at = func.now()
            index.updated_at = func.now()
            await session.flush()
            await progress_db.async_closeIfDone(session, index)
            manifest = await self._async_publishIfDue(session, index)
            return (
                EmbedOutcome(
                    changed=True,
                    detail=index.state,
                    shards=len(plans),
                    publishedVersion=index.published_version,
                ),
                manifest,
            )

    async def _async_publishIfDue(self, session: AsyncSession, index: TabIndexes) -> Optional[shard_format.Manifest]:
        """Move the sealed, unpublished shards into the next version; return its manifest, or None when there are none."""

        unpublished = (
            await session.execute(
                select(func.count())
                .select_from(TabShards)
                .where(
                    TabShards.index_id == index.index_id,
                    TabShards.state == progress_db.SHARD_SEALED,
                    TabShards.version.is_(None),
                )
            )
        ).scalar_one()
        if unpublished == 0:
            return None
        version = index.published_version + 1
        await session.execute(
            update(TabShards)
            .where(
                TabShards.index_id == index.index_id,
                TabShards.state == progress_db.SHARD_SEALED,
                TabShards.version.is_(None),
            )
            .values(version=version, updated_at=func.now())
        )
        index.published_version = version
        index.updated_at = func.now()
        await session.flush()
        LOG.info(f"embed published index_id={index.index_id} version={version} new_shards={unpublished}")
        return await self._async_manifestOf(session, index.index_id, version)

    @staticmethod
    async def _async_manifestOf(session: AsyncSession, indexId: uuid.UUID, version: int) -> shard_format.Manifest:
        shards = (
            await session.execute(
                select(TabShards)
                .where(TabShards.index_id == indexId, TabShards.version.is_not(None), TabShards.version <= version)
                .order_by(TabShards.version, TabShards.created_at, TabShards.shard_id)
            )
        ).scalars().all()
        return shard_format.Manifest(
            version=version,
            shards=tuple(
                shard_format.ShardRef(
                    shardId=str(shard.shard_id),
                    objectName=shard_format.shardObjectName(str(indexId), str(shard.shard_id)),
                    count=shard.chunk_count,
                )
                for shard in shards
            ),
        )

    async def _async_ensureManifest(self, indexId: uuid.UUID) -> tuple[int, str]:
        async with self._sessionMaker() as session:
            index = await session.get(TabIndexes, indexId)
            if index is None or index.published_version == 0:
                return 0, ""
            manifest = await self._async_manifestOf(session, indexId, index.published_version)
        return manifest.version, await self._async_writeManifest(indexId, manifest)

    async def _async_writeManifest(self, indexId: uuid.UUID, manifest: shard_format.Manifest) -> str:
        """Write `manifest` unless the bucket holds this version or a newer one; return what happened."""

        name = shard_format.manifestObjectName(str(indexId))
        data = shard_format.encodeManifest(manifest)
        for attempt in range(1, MANIFEST_WRITE_ATTEMPTS + 1):
            currentVersion, generation = await self._async_readManifest(name)
            if currentVersion is not None and currentVersion >= manifest.version:
                outcome = "current" if currentVersion == manifest.version else "newer"
                LOG.info(
                    f"embed left the manifest of index_id={indexId} at version {currentVersion} "
                    f"(this writer has {manifest.version})"
                )
                return outcome
            try:
                await self._objects.async_write(name, data, contentType=JSON_CONTENT_TYPE, ifGenerationMatch=generation)
            except GcsPreconditionFailed:
                LOG.info(
                    f"embed manifest write of index_id={indexId} version={manifest.version} lost a race "
                    f"(attempt {attempt}); reading it again"
                )
                continue
            LOG.info(f"embed wrote the manifest of index_id={indexId} version={manifest.version}")
            return "written"
        raise ManifestConflictError(
            f"the manifest of index {indexId} changed under {MANIFEST_WRITE_ATTEMPTS} writes of version {manifest.version}"
        )

    async def _async_readManifest(self, name: str) -> tuple[Optional[int], int]:
        """The manifest's version (None when there is none) and the generation a write must match (0: none)."""

        try:
            current = await self._objects.async_read(name)
        except GcsError as error:
            if error.status == 404:
                return None, 0
            raise
        try:
            return shard_format.decodeManifest(current.data).version, current.generation
        except shard_format.ShardFormatError as error:
            # Replace a manifest that does not parse; the precondition still guards a concurrent writer.
            LOG.warning(f"embed replaces manifest {name}, which does not parse: {error}")
            return None, current.generation


def _staleOutcome(row: TabUrls, attempt: int) -> EmbedOutcome:
    """Drop a batch from a dispatch `frontier` reclaimed since; nothing of it is kept."""

    LOG.info(
        f"embed dropped a stale batch index_id={row.index_id} url={row.url} "
        f"attempt={attempt} current_attempt={row.attempts} state={row.state}"
    )
    return EmbedOutcome(detail=STALE_ATTEMPT)


def _urlKey(indexId: str, urlHashHex: str) -> Optional[tuple[uuid.UUID, bytes]]:
    try:
        parsedIndex = uuid.UUID(indexId)
        urlHash = bytes.fromhex(urlHashHex)
    except ValueError:
        return None
    if len(urlHash) != 32:
        return None
    return parsedIndex, urlHash
