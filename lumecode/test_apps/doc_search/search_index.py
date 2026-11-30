"""`search_tool`'s reader of a published index (APP_DESIGN.md section 2.5).

`IndexSearcher.async_search` reads the index's version manifest, loads the
shards it lists (once per version: a sealed shard never changes, so a cached
version stays valid until a newer one is published, which replaces it), embeds
the query, and ranks every chunk of the version by exact cosine similarity.
`embed` L2-normalizes the shard vectors and the query is normalized here, so
the cosine is a dot product. A manifest read is trusted for
`manifestTtlSeconds`: within it a search of a cached index reads nothing from
GCS, and a version published since is found by the first search after it.

`IndexSearcher.async_searchAll` searches every published index (one whose
manifest exists), at most `maxCachedIndexes` of them, the most recently
published first, and merges their hits by score. An index that cannot be read
is logged and left out; the search fails only when every index failed. The
list of published indexes is trusted for `manifestTtlSeconds` too.

The collaborators are injected: `GcsReader` reads and lists objects through
the GCS JSON API over httpx, and `GenaiQueryEmbedder` embeds the query with a
`google-genai` client. Both take the operator's connection credential; neither
refreshes it on the event loop.
"""

from __future__ import annotations

import asyncio
import datetime
import fnmatch
import logging
import time
import urllib.parse
from collections import OrderedDict
from dataclasses import dataclass
from typing import Any, Awaitable, Callable, Optional, Protocol

import httpx
import numpy as np

from lumecode.test_apps.doc_search import shard_format

LOG = logging.getLogger(__name__)

GCS_BASE_URL = "https://storage.googleapis.com"

#: How many indexes keep a loaded version in memory by default; the least recently searched goes first.
DEFAULT_MAX_CACHED_INDEXES = 16

#: How long a manifest read, and the list of published indexes, is trusted before it is read again.
DEFAULT_MANIFEST_TTL_SECONDS = 10.0

#: The manifests of every index, for the GCS list's `matchGlob` (`*` does not cross a `/`), under `MANIFEST_PREFIX`.
MANIFEST_GLOB = "indexes/*/published.json"
MANIFEST_PREFIX = "indexes/"

#: The embedding task of a search query; `embed` embeds chunks as retrieval documents.
QUERY_TASK_TYPE = "RETRIEVAL_QUERY"

TokenSource = Callable[[], Awaitable[str]]


class IndexReadError(RuntimeError):
    """The manifest or a shard it lists could not be read or does not fit the version."""


def credentialTokenSource(credentials: Any, request: Any = None) -> TokenSource:
    """A token source over a google-auth credential, refreshed off the event loop.

    `credentials` is what `lumesof.actgraph.googleCredentials` returns: a
    synchronous google-auth credential whose `refresh` must not run on a thread
    with a running loop. `request` is the transport `refresh` takes, by default
    `google.auth.transport.requests.Request()`.
    """

    if request is None:
        from google.auth.transport.requests import Request

        request = Request()
    lock = asyncio.Lock()

    async def async_token() -> str:
        async with lock:
            if not credentials.valid:
                await asyncio.to_thread(credentials.refresh, request)
        if not credentials.token:
            raise IndexReadError("the connection credential has no token after a refresh")
        return credentials.token

    return async_token


class GcsReader:
    """Reads objects of one bucket through the GCS JSON API."""

    def __init__(
        self,
        *,
        bucket: str,
        tokenSource: TokenSource,
        httpClient: httpx.AsyncClient,
        baseUrl: str = GCS_BASE_URL,
    ) -> None:
        if not bucket:
            raise ValueError("GcsReader needs a bucket")
        self._bucket = bucket
        self._tokenSource = tokenSource
        self._httpClient = httpClient
        self._baseUrl = baseUrl.rstrip("/")

    async def async_read(self, objectName: str) -> Optional[bytes]:
        """The object's bytes, or None when it does not exist."""

        url = (
            f"{self._baseUrl}/storage/v1/b/{urllib.parse.quote(self._bucket, safe='')}"
            f"/o/{urllib.parse.quote(objectName, safe='')}"
        )
        token = await self._tokenSource()
        response = await self._httpClient.get(
            url,
            params={"alt": "media"},
            headers={"Authorization": f"Bearer {token}"},
        )
        if response.status_code == 404:
            return None
        if response.status_code != 200:
            raise IndexReadError(
                f"reading gs://{self._bucket}/{objectName} returned HTTP {response.status_code}: "
                f"{response.text[:200]}"
            )
        return response.content

    async def async_warm(self) -> None:
        """Fetch a token from the token source, as the first read would."""

        await self._tokenSource()

    async def async_listManifests(self) -> list[tuple[str, datetime.datetime]]:
        """Every published index: its id and when its manifest was last written, newest first."""

        url = f"{self._baseUrl}/storage/v1/b/{urllib.parse.quote(self._bucket, safe='')}/o"
        params = {"prefix": MANIFEST_PREFIX, "matchGlob": MANIFEST_GLOB, "fields": "items(name,updated),nextPageToken"}
        found: list[tuple[str, datetime.datetime]] = []
        while True:
            token = await self._tokenSource()
            response = await self._httpClient.get(url, params=params, headers={"Authorization": f"Bearer {token}"})
            if response.status_code != 200:
                raise IndexReadError(
                    f"listing gs://{self._bucket}/{MANIFEST_GLOB} returned HTTP {response.status_code}: "
                    f"{response.text[:200]}"
                )
            page = response.json()
            for item in page.get("items") or []:
                name = item.get("name", "")
                parts = name.split("/")
                # A glob match the server should not have returned is skipped, not trusted.
                if len(parts) != 3 or not fnmatch.fnmatchcase(name, MANIFEST_GLOB) or not parts[1]:
                    continue
                found.append((parts[1], _parseRfc3339(item.get("updated", ""))))
            nextPageToken = page.get("nextPageToken")
            if not nextPageToken:
                break
            params = {**params, "pageToken": nextPageToken}
        found.sort(key=lambda entry: entry[1], reverse=True)
        return found


def _parseRfc3339(value: str) -> datetime.datetime:
    """A GCS `updated` timestamp; an unparseable one sorts as the oldest."""

    try:
        parsed = datetime.datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return datetime.datetime.min.replace(tzinfo=datetime.timezone.utc)
    return parsed if parsed.tzinfo is not None else parsed.replace(tzinfo=datetime.timezone.utc)


class QueryEmbedder(Protocol):
    async def async_embedQuery(self, text: str, *, dim: int) -> np.ndarray:
        """The query's embedding, `dim` values."""


class GenaiQueryEmbedder:
    """Embeds a query with a `google-genai` client's async API (Vertex AI)."""

    def __init__(self, *, client: Any, model: str) -> None:
        if not model:
            raise ValueError("GenaiQueryEmbedder needs an embedding model name")
        self._client = client
        self._model = model

    async def async_embedQuery(self, text: str, *, dim: int) -> np.ndarray:
        from google.genai import types

        response = await self._client.aio.models.embed_content(
            model=self._model,
            contents=[text],
            config=types.EmbedContentConfig(task_type=QUERY_TASK_TYPE, output_dimensionality=dim),
        )
        embeddings = response.embeddings or []
        if len(embeddings) != 1 or not embeddings[0].values:
            raise IndexReadError(f"the embedding model returned {len(embeddings)} embeddings for one query")
        return np.asarray(embeddings[0].values, dtype=np.float32)


@dataclass(frozen=True)
class LoadedVersion:
    """One published version in memory: `matrix` row i embeds `chunks[i]`."""

    version: int
    matrix: np.ndarray
    chunks: tuple[shard_format.Chunk, ...]


@dataclass(frozen=True)
class ScoredChunk:
    chunk: shard_format.Chunk
    score: float


@dataclass(frozen=True)
class SearchResult:
    #: The published version searched; 0 when the index has no manifest yet.
    version: int
    hits: tuple[ScoredChunk, ...]


class _IndexLock:
    """Serializes the loads of one index; dropped once no search holds or waits for it."""

    def __init__(self) -> None:
        self.lock = asyncio.Lock()
        self.users = 0


class IndexSearcher:
    """Exact cosine top-k over each index's published version, or over every published index.

    One loaded version is cached per index, for at most `maxCachedIndexes`
    indexes; the least recently searched index is evicted first. A manifest
    read, and the list of published indexes, is trusted for
    `manifestTtlSeconds` by `clock`.
    """

    def __init__(
        self,
        *,
        reader: GcsReader,
        embedder: QueryEmbedder,
        maxCachedIndexes: int = DEFAULT_MAX_CACHED_INDEXES,
        manifestTtlSeconds: float = DEFAULT_MANIFEST_TTL_SECONDS,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        if maxCachedIndexes <= 0:
            raise ValueError(f"maxCachedIndexes {maxCachedIndexes} is not positive")
        if manifestTtlSeconds < 0:
            raise ValueError(f"manifestTtlSeconds {manifestTtlSeconds} is negative")
        self._reader = reader
        self._embedder = embedder
        self._maxCachedIndexes = maxCachedIndexes
        self._manifestTtlSeconds = manifestTtlSeconds
        self._clock = clock
        self._versions: OrderedDict[str, LoadedVersion] = OrderedDict()
        #: When each cached index's manifest was last read.
        self._checkedAt: dict[str, float] = {}
        #: Each index whose published version failed to load: (version, when, the failure), for the TTL.
        self._failedLoads: dict[str, tuple[int, float, str]] = {}
        self._locks: dict[str, _IndexLock] = {}
        #: When the published indexes were last listed, and the ids listed.
        self._catalog: Optional[tuple[float, list[str]]] = None
        self._catalogLock = asyncio.Lock()
        #: How many versions this searcher loaded from their shards; a cache hit loads none.
        self.versionsLoaded = 0

    async def async_warm(self) -> None:
        """Obtain the reader's first token now (operator start), so the first search does not wait for it."""

        await self._reader.async_warm()

    def cachedVersion(self, indexId: str) -> Optional[int]:
        """The version cached for `indexId`, or None."""

        loaded = self._versions.get(indexId)
        return None if loaded is None else loaded.version

    def cachedIndexIds(self) -> list[str]:
        """The indexes with a cached version, least recently searched first."""

        return list(self._versions)

    def lockedIndexIds(self) -> list[str]:
        """The indexes with a load lock, held or awaited by a search in progress."""

        return list(self._locks)

    async def async_search(self, *, indexId: str, query: str, topK: int) -> SearchResult:
        if not indexId:
            raise ValueError("a search of one index names the index to search")
        _checkQuery(query, topK)
        loaded = await self._async_current(indexId)
        if loaded is None:
            return SearchResult(version=0, hits=())
        if not loaded.chunks:
            return SearchResult(version=loaded.version, hits=())
        queryVector = await self._async_queryVector(query, loaded.matrix.shape[1])
        return SearchResult(version=loaded.version, hits=_ranked(loaded, queryVector, topK))

    async def async_searchAll(self, *, query: str, topK: int) -> SearchResult:
        """The `topK` best chunks of the most recently published indexes, by score; the result's version is 0.

        An index whose manifest or shards cannot be read is logged and skipped;
        when every index listed failed, the first failure is raised.
        """

        _checkQuery(query, topK)
        indexIds = await self._async_publishedIndexIds()
        outcomes = await asyncio.gather(
            *(self._async_current(indexId) for indexId in indexIds), return_exceptions=True
        )
        failures: list[Exception] = []
        loadedVersions: list[Optional[LoadedVersion]] = []
        for indexId, outcome in zip(indexIds, outcomes):
            if isinstance(outcome, Exception):
                LOG.warning(f"search of every index skips index_id={indexId}: {outcome!r}")
                failures.append(outcome)
            elif isinstance(outcome, BaseException):
                raise outcome
            else:
                loadedVersions.append(outcome)
        if failures and len(failures) == len(indexIds):
            raise failures[0]
        searchable = [loaded for loaded in loadedVersions if loaded is not None and loaded.chunks]
        if not searchable:
            return SearchResult(version=0, hits=())
        vectors: dict[int, np.ndarray] = {}
        for dim in sorted({loaded.matrix.shape[1] for loaded in searchable}):
            vectors[dim] = await self._async_queryVector(query, dim)
        hits = [hit for loaded in searchable for hit in _ranked(loaded, vectors[loaded.matrix.shape[1]], topK)]
        # Highest score first; equal scores keep the most recently published index first.
        hits.sort(key=lambda hit: -hit.score)
        return SearchResult(version=0, hits=tuple(hits[:topK]))

    async def _async_publishedIndexIds(self) -> list[str]:
        async with self._catalogLock:
            now = self._clock()
            if self._catalog is not None and now - self._catalog[0] < self._manifestTtlSeconds:
                return self._catalog[1]
            listed = await self._reader.async_listManifests()
            indexIds = [indexId for indexId, _ in listed][: self._maxCachedIndexes]
            if len(listed) > len(indexIds):
                LOG.info(
                    f"search of every index covers the {len(indexIds)} most recently published of {len(listed)}"
                )
            self._catalog = (now, indexIds)
            return indexIds

    async def _async_current(self, indexId: str) -> Optional[LoadedVersion]:
        """The index's published version, from the cache while its manifest read is fresh; None if unpublished.

        A version whose shards failed to load (`IndexReadError`) is remembered for
        `manifestTtlSeconds`: its manifest is still read, but the same version is
        refused without downloading its shards again; a newer version loads.
        """

        cached = self._versions.get(indexId)
        checkedAt = self._checkedAt.get(indexId)
        if cached is not None and checkedAt is not None and self._clock() - checkedAt < self._manifestTtlSeconds:
            self._versions.move_to_end(indexId)
            return cached
        checked = self._clock()
        manifestBytes = await self._reader.async_read(shard_format.manifestObjectName(indexId))
        if manifestBytes is None:
            LOG.info(f"search index_id={indexId}: no published version yet")
            return None
        manifest = _decode(shard_format.decodeManifest, manifestBytes, f"the manifest of index {indexId}")
        failed = self._failedLoads.get(indexId)
        if failed is not None:
            failedVersion, failedAt, failure = failed
            if failedVersion == manifest.version and checked - failedAt < self._manifestTtlSeconds:
                raise IndexReadError(f"version {failedVersion} of index {indexId} failed to load recently: {failure}")
            # A newer version, or the TTL passed: load again.
            del self._failedLoads[indexId]
        try:
            loaded = await self._async_version(indexId, manifest)
        except IndexReadError as error:
            # A broken version is not downloaded again until the TTL passes or a newer one is published.
            self._failedLoads[indexId] = (manifest.version, checked, str(error))
            raise
        if indexId in self._versions:
            self._checkedAt[indexId] = checked
        return loaded

    async def _async_queryVector(self, query: str, dim: int) -> np.ndarray:
        queryVector = await self._embedder.async_embedQuery(query, dim=dim)
        if queryVector.shape != (dim,):
            raise IndexReadError(f"the query embedding has shape {queryVector.shape}; the index has dim {dim}")
        norm = float(np.linalg.norm(queryVector))
        if norm == 0.0:
            raise IndexReadError("the query embedding is the zero vector")
        return queryVector / norm

    async def _async_version(self, indexId: str, manifest: shard_format.Manifest) -> LoadedVersion:
        cached = self._versions.get(indexId)
        if cached is not None and cached.version == manifest.version:
            self._versions.move_to_end(indexId)
            return cached
        entry = self._locks.get(indexId)
        if entry is None:
            entry = self._locks[indexId] = _IndexLock()
        entry.users += 1
        try:
            async with entry.lock:
                # Another search may have loaded this version, or a newer one,
                # while this one waited; an older manifest (read by a slow
                # request) never replaces a cached newer version.
                cached = self._versions.get(indexId)
                if cached is not None and cached.version >= manifest.version:
                    self._versions.move_to_end(indexId)
                    return cached
                loaded = await self._async_load(indexId, manifest)
                self._versions[indexId] = loaded
                self._versions.move_to_end(indexId)
                while len(self._versions) > self._maxCachedIndexes:
                    evicted, version = self._versions.popitem(last=False)
                    self._checkedAt.pop(evicted, None)
                    LOG.info(f"search evicted index_id={evicted} version={version.version} from the shard cache")
                return loaded
        finally:
            entry.users -= 1
            if entry.users == 0:
                del self._locks[indexId]

    async def _async_load(self, indexId: str, manifest: shard_format.Manifest) -> LoadedVersion:
        shards = await asyncio.gather(*(self._async_shard(indexId, ref) for ref in manifest.shards))
        dims = {shard.dim for shard in shards}
        if len(dims) > 1:
            raise IndexReadError(f"version {manifest.version} of index {indexId} mixes shard dims {sorted(dims)}")
        chunks = tuple(chunk for shard in shards for chunk in shard.chunks)
        if shards:
            matrix = np.concatenate(
                [np.frombuffer(shard.vectors, dtype="<f4").reshape(len(shard.chunks), shard.dim) for shard in shards]
            ).astype(np.float32, copy=False)
        else:
            matrix = np.zeros((0, 1), dtype=np.float32)
        self.versionsLoaded += 1
        LOG.info(
            f"search loaded index_id={indexId} version={manifest.version} shards={len(shards)} chunks={len(chunks)}"
        )
        return LoadedVersion(version=manifest.version, matrix=matrix, chunks=chunks)

    async def _async_shard(self, indexId: str, ref: shard_format.ShardRef) -> shard_format.Shard:
        data = await self._reader.async_read(ref.objectName)
        if data is None:
            raise IndexReadError(f"shard {ref.objectName} of index {indexId}, listed in its manifest, is missing")
        # Decoding a shard (base64 and JSON over every chunk) is CPU work; keep it off the event loop.
        shard = await asyncio.to_thread(_decode, shard_format.decodeShard, data, f"shard {ref.objectName}")
        if len(shard.chunks) != ref.count:
            raise IndexReadError(
                f"shard {ref.objectName} holds {len(shard.chunks)} chunks; its manifest entry says {ref.count}"
            )
        return shard


def _checkQuery(query: str, topK: int) -> None:
    if not query.strip():
        raise ValueError("a search needs a non-empty query")
    if topK <= 0:
        raise ValueError(f"top_k {topK} is not positive")


def _ranked(loaded: LoadedVersion, unitQuery: np.ndarray, topK: int) -> list[ScoredChunk]:
    """The `topK` chunks of `loaded` closest to the normalized query, highest score first."""

    scores = loaded.matrix @ unitQuery
    # Highest score first; equal scores keep shard order.
    order = np.argsort(-scores, kind="stable")[:topK]
    return [ScoredChunk(chunk=loaded.chunks[row], score=float(scores[row])) for row in order]


def boundText(text: str, maxBytes: int) -> str:
    """`text` cut to at most `maxBytes` UTF-8 bytes, never inside a character."""

    encoded = text.encode("utf-8")
    if len(encoded) <= maxBytes:
        return text
    return encoded[:maxBytes].decode("utf-8", errors="ignore")


def _decode(decoder: Callable[[bytes], Any], data: bytes, what: str) -> Any:
    try:
        return decoder(data)
    except shard_format.ShardFormatError as error:
        raise IndexReadError(f"{what} is malformed: {error}") from error
