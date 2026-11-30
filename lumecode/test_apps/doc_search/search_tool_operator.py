"""`search_tool`: the SERVICE that searches an index (APP_DESIGN.md sections 2.2 and 2.5).

It reads the index's version manifest `indexes/<index_id>/published.json` from
the bucket, loads the shards it lists (cached in memory per version), embeds
the query with Vertex AI through `google-genai`, and returns the top-k chunks
by exact cosine similarity, each chunk's text bounded. An index with no
manifest yet answers version 0 with no hits. An empty `index_id` searches the most
recently published indexes (at most `max_cached_indexes`), skipping any that
cannot be read, and merges their hits by score (version 0). A manifest read is
trusted for `manifest_ttl_seconds`, so a repeated search reads nothing from
GCS. No database.

At operator start it obtains the connection's credential and first token and
builds its GCS and Vertex AI clients, so the first search does not wait for
them; a failure there is logged and the first search tries again.

Init args (section 2.7): `connection_id` (the workload connection whose
credential reads the bucket and calls Vertex AI, section 5), `project`,
`location`, `bucket`, `embedding_model`, `max_hit_text_bytes` (default
2 KiB), `max_response_bytes` (default 3800, see `boundedResponse`),
`max_cached_indexes` (default 16: how many indexes keep a loaded version in
memory, least recently searched evicted first; a search of every index covers
at most that many, the most recently published), and `manifest_ttl_seconds`
(default 10).

Shape-test scaffolding: `synthetic_site=true` keeps the placeholder's canned
hits on the synthetic site, for the shape test, which has no bucket and no
Vertex AI. Without it every setting above except `max_hit_text_bytes` is
required.
"""

from __future__ import annotations

import argparse
import asyncio
import logging
from typing import Callable, Optional

import google.auth.credentials

from lumecode.test_apps.doc_search import doc_search_pb2
from lumecode.test_apps.doc_search import search_index
from lumecode.test_apps.doc_search import synthetic_site
from lumesof.actgraph import Operator, Proto, googleCredentials, operator_ports

LOG = logging.getLogger(__name__)

DEFAULT_TOP_K = 3
#: Each hit costs the model input tokens; more than five rarely help an answer.
MAX_TOP_K = 5
DEFAULT_MAX_HIT_TEXT_BYTES = 2048
#: The serialized SearchResponse's budget. A call's response is stored inline
#: in its Promise outcome, which the substrate refuses above
#: `braft_opnet_state_machine_promise_max_inline_outcome_bytes` (4096 by
#: default), failing the call APPLICATION (`ServiceResultRefused`); the margin
#: leaves room for the outcome's own envelope.
DEFAULT_MAX_RESPONSE_BYTES = 3800
#: A hit whose text would have to be cut below this many bytes to fit is
#: dropped, with every hit after it, rather than sent as a fragment.
MIN_HIT_TEXT_BYTES = 200

#: The init args a real (not synthetic-site) search_tool requires.
REQUIRED_INIT_ARGS = ("connection_id", "project", "location", "bucket", "embedding_model")


def effectiveTopK(request: doc_search_pb2.SearchRequest) -> int:
    """The request's `top_k`: 0 means the default, and it is capped at `MAX_TOP_K`."""

    if request.top_k < 0:
        raise ValueError(f"top_k {request.top_k} is negative")
    return min(request.top_k or DEFAULT_TOP_K, MAX_TOP_K)


def cannedHits(request: doc_search_pb2.SearchRequest) -> list[doc_search_pb2.SearchHit]:
    """The synthetic-site hits for `request`: one per rank, on synthetic pages 1, 2, 3, ..."""

    topK = effectiveTopK(request)
    indexName = request.index_id or "<every index>"
    return [
        doc_search_pb2.SearchHit(
            url=synthetic_site.pageUrl(rank),
            heading_path=["Synthetic site", f"Page {rank}"],
            score=1.0 / rank,
            text=f"Placeholder passage {rank} of index {indexName} for {request.query!r}.",
        )
        for rank in range(1, topK + 1)
    ]


def boundedResponse(
    *,
    indexVersion: int,
    hits: list[doc_search_pb2.SearchHit],
    maxHitTextBytes: int,
    maxResponseBytes: int,
) -> doc_search_pb2.SearchResponse:
    """A SearchResponse of `hits`, in rank order, whose serialized size is at most `maxResponseBytes`.

    Each hit's text is first cut to `maxHitTextBytes`; a hit that does not fit
    whole is cut further, on a UTF-8 character boundary, to what is left of the
    budget. A hit that would keep fewer than `MIN_HIT_TEXT_BYTES` of its text
    (or of a shorter text, all of it) ends the response: it and the hits after
    it are dropped.
    """

    response = doc_search_pb2.SearchResponse(index_version=indexVersion)
    for hit in hits:
        fullText = search_index.boundText(hit.text, maxHitTextBytes)
        added = response.hits.add()
        added.CopyFrom(hit)
        added.text = fullText
        overflow = response.ByteSize() - maxResponseBytes
        if overflow <= 0:
            continue
        textBytes = len(fullText.encode("utf-8"))
        floor = min(MIN_HIT_TEXT_BYTES, textBytes)
        cut = textBytes - overflow
        # Shrinking the text can shrink its length prefix too, so step down until it fits.
        fits = False
        while cut >= floor:
            added.text = search_index.boundText(fullText, cut)
            if response.ByteSize() <= maxResponseBytes:
                fits = True
                break
            cut -= 1
        # The cut lands on a character boundary, so the text kept can be shorter than the cut asked for.
        if not fits or len(added.text.encode("utf-8")) < floor:
            del response.hits[-1]
        # The budget is spent: no later hit fits with a useful text.
        break
    return response


def _parseBool(value: str) -> bool:
    lowered = value.strip().lower()
    if lowered in ("true", "1", "yes"):
        return True
    if lowered in ("false", "0", "no", ""):
        return False
    raise argparse.ArgumentTypeError(f"expected true or false, got {value!r}")


@operator_ports(
    {
        "ingress": [],
        "egress": [],
        "service": [
            {
                "name": "search",
                "request": {
                    "serialization_format": Proto.opnet_types.OpNetPayloadType.PROTO,
                    "type_url": doc_search_pb2.SearchRequest.DESCRIPTOR.full_name,
                },
                "response": {
                    "serialization_format": Proto.opnet_types.OpNetPayloadType.PROTO,
                    "type_url": doc_search_pb2.SearchResponse.DESCRIPTOR.full_name,
                },
            },
        ],
    }
)
class SearchToolOperator(Operator):
    def __init__(
        self,
        *,
        synthetic_site: bool = False,
        connection_id: str = "",
        project: str = "",
        location: str = "",
        bucket: str = "",
        embedding_model: str = "",
        max_hit_text_bytes: int = DEFAULT_MAX_HIT_TEXT_BYTES,
        max_response_bytes: int = DEFAULT_MAX_RESPONSE_BYTES,
        max_cached_indexes: int = search_index.DEFAULT_MAX_CACHED_INDEXES,
        manifest_ttl_seconds: float = search_index.DEFAULT_MANIFEST_TTL_SECONDS,
        searcher: Optional[search_index.IndexSearcher] = None,
        credentialSource: Callable[[str], google.auth.credentials.Credentials] = googleCredentials,
    ) -> None:
        """`searcher` replaces the one built from the init args (tests); `credentialSource` is `googleCredentials`."""

        super().__init__()
        if max_hit_text_bytes <= 0:
            raise ValueError(f"max_hit_text_bytes {max_hit_text_bytes} is not positive")
        if max_response_bytes < 2 * MIN_HIT_TEXT_BYTES:
            raise ValueError(f"max_response_bytes {max_response_bytes} is below {2 * MIN_HIT_TEXT_BYTES}")
        if max_cached_indexes <= 0:
            raise ValueError(f"max_cached_indexes {max_cached_indexes} is not positive")
        if manifest_ttl_seconds < 0:
            raise ValueError(f"manifest_ttl_seconds {manifest_ttl_seconds} is negative")
        settings = {
            "connection_id": connection_id,
            "project": project,
            "location": location,
            "bucket": bucket,
            "embedding_model": embedding_model,
        }
        missing = [name for name in REQUIRED_INIT_ARGS if not settings[name]]
        if not synthetic_site and searcher is None and missing:
            raise ValueError(f"search_tool needs init args {missing} (or synthetic_site=true)")
        self._syntheticSite = synthetic_site
        self._settings = settings
        self._maxHitTextBytes = max_hit_text_bytes
        self._maxResponseBytes = max_response_bytes
        self._maxCachedIndexes = max_cached_indexes
        self._manifestTtlSeconds = manifest_ttl_seconds
        self._credentialSource = credentialSource
        self._searcher = searcher
        self._searcherLock = asyncio.Lock()

    @classmethod
    def defineInitArgs(cls, parser: argparse.ArgumentParser) -> None:
        parser.add_argument("--synthetic_site", type=_parseBool, default=False)
        parser.add_argument("--connection_id", default="")
        parser.add_argument("--project", default="")
        parser.add_argument("--location", default="")
        parser.add_argument("--bucket", default="")
        parser.add_argument("--embedding_model", default="")
        parser.add_argument("--max_hit_text_bytes", type=int, default=DEFAULT_MAX_HIT_TEXT_BYTES)
        parser.add_argument("--max_response_bytes", type=int, default=DEFAULT_MAX_RESPONSE_BYTES)
        parser.add_argument("--max_cached_indexes", type=int, default=search_index.DEFAULT_MAX_CACHED_INDEXES)
        parser.add_argument(
            "--manifest_ttl_seconds", type=float, default=search_index.DEFAULT_MANIFEST_TTL_SECONDS
        )

    async def async_onStart(self) -> None:
        """Obtain the credential and first token and build the clients now, off the request path."""

        if self._syntheticSite:
            return
        try:
            searcher = await self._async_searcher()
            await searcher.async_warm()
        except Exception:
            LOG.warning("search_tool could not warm its clients at start; the first search tries again", exc_info=True)
            return
        LOG.info("search_tool clients ready at start")

    @Operator.on_service("search")
    async def async_search(self, request):
        if not isinstance(request, doc_search_pb2.SearchRequest):
            raise TypeError(f"search_tool expects SearchRequest, got {type(request).__name__}")
        if self._syntheticSite:
            response = self._bounded(0, cannedHits(request))
        else:
            response = await self._async_searchIndex(request)
        LOG.info(
            f"search_tool handled call request_key={self.currentMessageId()} "
            f"index_id={request.index_id or '<every index>'} "
            f"index_version={response.index_version} hits={len(response.hits)}"
        )
        return response

    async def _async_searchIndex(self, request: doc_search_pb2.SearchRequest) -> doc_search_pb2.SearchResponse:
        searcher = await self._async_searcher()
        if request.index_id:
            result = await searcher.async_search(
                indexId=request.index_id,
                query=request.query,
                topK=effectiveTopK(request),
            )
        else:
            result = await searcher.async_searchAll(query=request.query, topK=effectiveTopK(request))
        return self._bounded(
            result.version,
            [
                doc_search_pb2.SearchHit(
                    url=hit.chunk.url,
                    heading_path=list(hit.chunk.headingPath),
                    score=hit.score,
                    text=hit.chunk.text,
                )
                for hit in result.hits
            ],
        )

    def _bounded(self, indexVersion: int, hits: list[doc_search_pb2.SearchHit]) -> doc_search_pb2.SearchResponse:
        response = boundedResponse(
            indexVersion=indexVersion,
            hits=hits,
            maxHitTextBytes=self._maxHitTextBytes,
            maxResponseBytes=self._maxResponseBytes,
        )
        if len(response.hits) < len(hits):
            LOG.info(
                f"search_tool kept {len(response.hits)} of {len(hits)} hits within max_response_bytes="
                f"{self._maxResponseBytes}"
            )
        return response

    async def _async_searcher(self) -> search_index.IndexSearcher:
        if self._searcher is not None:
            return self._searcher
        async with self._searcherLock:
            if self._searcher is None:
                self._searcher = await self._async_buildSearcher()
            return self._searcher

    async def _async_buildSearcher(self) -> search_index.IndexSearcher:
        import httpx
        from google import genai

        settings = self._settings
        # googleCredentials fetches the connection's first assertion synchronously
        # and refuses a thread with a running loop.
        credentials = await asyncio.to_thread(self._credentialSource, settings["connection_id"])
        client = genai.Client(
            vertexai=True,
            project=settings["project"],
            location=settings["location"],
            credentials=credentials,
        )
        LOG.info(
            f"search_tool reads gs://{settings['bucket']} and embeds with {settings['embedding_model']} "
            f"in {settings['project']}/{settings['location']} through connection {settings['connection_id']}"
        )
        return search_index.IndexSearcher(
            reader=search_index.GcsReader(
                bucket=settings["bucket"],
                tokenSource=search_index.credentialTokenSource(credentials),
                httpClient=httpx.AsyncClient(timeout=60.0),
            ),
            embedder=search_index.GenaiQueryEmbedder(client=client, model=settings["embedding_model"]),
            maxCachedIndexes=self._maxCachedIndexes,
            manifestTtlSeconds=self._manifestTtlSeconds,
        )


def main(argv: Optional[list[str]] = None) -> None:
    """Entrypoint: parse argv (including any operator init args) and run."""
    SearchToolOperator.runMain(argv)


if __name__ == "__main__":
    main()
