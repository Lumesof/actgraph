"""`embed`: embeds each page's chunks into shards and publishes index versions (APP_DESIGN.md sections 2.2 and 2.5).

Each `ChunkBatch` is one page. `embed_index.EmbedIndexer` does the work (its
docstring has the steps): it waits for the page's links, embeds its chunks
with Vertex AI (`--embedding_model`, `--embedding_dim` output dimensions, task
type `RETRIEVAL_DOCUMENT`, `--embed_batch_size` chunks per request), writes and
seals shards of at most `--max_shard_chunks` chunks in the bucket, moves the
page to `EMBEDDED`, and publishes the sealed shards as the next version: the
database first, then the manifest. Every key comes from the delivery's `currentMessageId()`, so a
redelivery changes nothing twice.

`embed` emits nothing: the page's state, the shards and the versions are in
the progress database and the bucket. A batch that arrives before `frontier`
recorded the page's links raises, so the delivery is retried.

Vertex AI, the bucket and the progress database are all reached with the
credential of the operator's one workload connection (`--connection_id`,
section 5). A Vertex AI request answered 429 or 5xx is retried by google-genai
(`vertexHttpOptions`), a GCS one by `GcsObjects`: 5 attempts, backoff from 1 s
up to 30 s.

`--site synthetic` serves the shape tests: no bucket and no Vertex AI. Each
page is one synthetic chunk with a deterministic vector, and objects are not
stored, while the progress database is updated as on the web. `embed_ms`
waits before each synthetic batch.
"""

from __future__ import annotations

import argparse
import asyncio
import logging
from typing import Optional

import httpx

from lumecode.test_apps.doc_search import doc_search_pb2
from lumecode.test_apps.doc_search import embed_index
from lumecode.test_apps.doc_search import progress_db
from lumecode.test_apps.doc_search.crawl_constants import SITE_SYNTHETIC, SITE_WEB
from lumecode.test_apps.doc_search.gcs_objects import GcsObjects
from lumesof.actgraph import Operator, Proto, googleCredentials, operator_ports

LOG = logging.getLogger(__name__)

_GCS_TIMEOUT_SECONDS = 60.0
_MODEL_REQUEST_TIMEOUT_MILLIS = 60_000
#: The init args `embed` needs on the web, besides the progress database's.
REQUIRED_WEB_INIT_ARGS = ("connection_id", "project", "location", "bucket", "embedding_model")
#: Vertex AI retries: attempts, first and longest backoff, and the statuses retried.
VERTEX_RETRY_ATTEMPTS = 5
VERTEX_RETRY_INITIAL_SECONDS = 1.0
VERTEX_RETRY_MAX_SECONDS = 30.0
VERTEX_RETRY_STATUSES = (429, 500, 502, 503, 504)


def vertexHttpOptions(*, httpxAsyncClient: Optional[httpx.AsyncClient] = None):
    """The google-genai HTTP options `embed` runs with: a request timeout and retries of 429 and 5xx."""

    from google.genai import types

    return types.HttpOptions(
        timeout=_MODEL_REQUEST_TIMEOUT_MILLIS,
        retry_options=types.HttpRetryOptions(
            attempts=VERTEX_RETRY_ATTEMPTS,
            initial_delay=VERTEX_RETRY_INITIAL_SECONDS,
            max_delay=VERTEX_RETRY_MAX_SECONDS,
            http_status_codes=list(VERTEX_RETRY_STATUSES),
        ),
        httpx_async_client=httpxAsyncClient,
    )


@operator_ports(
    {
        "ingress": [
            {
                "name": "chunks",
                "serialization_format": Proto.opnet_types.OpNetPayloadType.PROTO,
                "type_url": doc_search_pb2.ChunkBatch.DESCRIPTOR.full_name,
            },
        ],
        "egress": [],
    }
)
class EmbedOperator(Operator):
    def __init__(
        self,
        *,
        site: str = SITE_WEB,
        connection_id: str = "",
        project: str = "",
        location: str = "",
        bucket: str = "",
        embedding_model: str = "",
        embedding_dim: int = embed_index.DEFAULT_EMBEDDING_DIM,
        embed_batch_size: int = embed_index.DEFAULT_EMBED_BATCH_SIZE,
        max_shard_chunks: int = embed_index.DEFAULT_MAX_SHARD_CHUNKS,
        links_wait_seconds: float = embed_index.DEFAULT_LINKS_WAIT_SECONDS,
        embed_ms: int = 0,
        cloud_sql_instance: str = "",
        database: str = "",
        db_user: str = "",
        db_target: str = "",
        indexer: Optional[embed_index.EmbedIndexer] = None,
    ) -> None:
        """`indexer`, when given, replaces the one built from the init args (tests)."""

        super().__init__()
        if site not in (SITE_WEB, SITE_SYNTHETIC):
            raise ValueError(f"--site must be {SITE_WEB} or {SITE_SYNTHETIC}, got {site!r}")
        settings = {
            "connection_id": connection_id,
            "project": project,
            "location": location,
            "bucket": bucket,
            "embedding_model": embedding_model,
        }
        missing = [name for name in REQUIRED_WEB_INIT_ARGS if not settings[name]]
        if site == SITE_WEB and indexer is None and missing:
            raise ValueError(f"embed on the web needs init args {missing} (or --site synthetic)")
        for name, value in (
            ("embedding_dim", embedding_dim),
            ("embed_batch_size", embed_batch_size),
            ("max_shard_chunks", max_shard_chunks),
        ):
            if value < 1:
                raise ValueError(f"--{name} must be at least 1, got {value}")
        for name, value in (("links_wait_seconds", links_wait_seconds), ("embed_ms", embed_ms)):
            if value < 0:
                raise ValueError(f"--{name} must not be negative, got {value}")
        self._site = site
        self._settings = settings
        self._indexerArgs = {
            "dim": embedding_dim,
            "batchSize": embed_batch_size,
            "maxShardChunks": max_shard_chunks,
            "linksWaitSeconds": links_wait_seconds,
        }
        self._embedMs = embed_ms
        self._db: Optional[progress_db.ProgressDb] = None
        if indexer is None:
            self._db = progress_db.ProgressDb(
                progress_db.ProgressDbConfig(
                    database=database,
                    dbUser=db_user,
                    # The synthetic site has no connection: its database is reached directly.
                    connectionId="" if db_target else connection_id,
                    cloudSqlInstance=cloud_sql_instance,
                    dbTarget=db_target,
                )
            )
        self._indexer = indexer
        self._indexerLock = asyncio.Lock()

    @classmethod
    def defineInitArgs(cls, parser: argparse.ArgumentParser) -> None:
        parser.add_argument("--site", choices=(SITE_WEB, SITE_SYNTHETIC), default=SITE_WEB)
        parser.add_argument("--project", default="")
        parser.add_argument("--location", default="")
        parser.add_argument("--bucket", default="")
        parser.add_argument("--embedding_model", default="")
        parser.add_argument("--embedding_dim", type=int, default=embed_index.DEFAULT_EMBEDDING_DIM)
        parser.add_argument("--embed_batch_size", type=int, default=embed_index.DEFAULT_EMBED_BATCH_SIZE)
        parser.add_argument("--max_shard_chunks", type=int, default=embed_index.DEFAULT_MAX_SHARD_CHUNKS)
        parser.add_argument("--links_wait_seconds", type=float, default=embed_index.DEFAULT_LINKS_WAIT_SECONDS)
        parser.add_argument("--embed_ms", type=int, default=0)
        # --connection_id (Vertex AI, the bucket and Cloud SQL) and the database's args.
        progress_db.defineProgressDbArgs(parser)

    @Operator.on_ingress("chunks")
    async def async_handleChunks(self, *, input_port: str, message):
        del input_port
        if not isinstance(message, doc_search_pb2.ChunkBatch):
            raise TypeError(f"EmbedOperator expects ChunkBatch, got {type(message).__name__}")
        if self._site == SITE_SYNTHETIC and self._embedMs > 0:
            await asyncio.sleep(self._embedMs / 1000)
        indexer = await self._async_indexer()
        try:
            outcome = await indexer.async_embedBatch(message, messageId=self.currentMessageId())
        except embed_index.NotReadyError as exc:
            LOG.info(f"embed deferred index_id={message.index_id} url_hash={message.url_hash}: {exc}")
            raise
        LOG.info(
            f"embed handled index_id={message.index_id} url={message.url} changed={outcome.changed} "
            f"shards={outcome.shards} published_version={outcome.publishedVersion} manifest={outcome.manifest or '-'} "
            f"state={outcome.detail} attempt={self.currentDeliveryAttempt()}"
        )
        return Proto.opnet_types.Result(ok=True)

    async def _async_indexer(self) -> embed_index.EmbedIndexer:
        if self._indexer is None:
            async with self._indexerLock:
                if self._indexer is None:
                    self._indexer = await self._async_buildIndexer()
        return self._indexer

    async def _async_buildIndexer(self) -> embed_index.EmbedIndexer:
        assert self._db is not None
        sessionMaker = await self._db.async_sessionMaker()
        if self._site == SITE_SYNTHETIC:
            LOG.info("embed runs on the synthetic site: no bucket and no Vertex AI")
            return embed_index.EmbedIndexer(
                sessionMaker,
                chunkSource=embed_index.SyntheticChunkSource(),
                embedder=embed_index.SyntheticChunkEmbedder(),
                objects=embed_index.NullObjectStore(),
                **self._indexerArgs,
            )
        from google import genai

        settings = self._settings
        # googleCredentials fetches the connection's first assertion synchronously
        # and refuses a thread with a running loop. google-genai refreshes it off the loop.
        credentials = await asyncio.to_thread(googleCredentials, settings["connection_id"])
        client = genai.Client(
            vertexai=True,
            project=settings["project"],
            location=settings["location"],
            credentials=credentials,
            http_options=vertexHttpOptions(),
        )
        objects = GcsObjects(
            bucket=settings["bucket"],
            credentials=credentials,
            httpClient=httpx.AsyncClient(timeout=_GCS_TIMEOUT_SECONDS),
        )
        LOG.info(
            f"embed writes gs://{settings['bucket']} and embeds with {settings['embedding_model']} "
            f"(dim {self._indexerArgs['dim']}) in {settings['project']}/{settings['location']} "
            f"through connection {settings['connection_id']}"
        )
        return embed_index.EmbedIndexer(
            sessionMaker,
            chunkSource=embed_index.GcsChunkSource(objects),
            embedder=embed_index.GenaiChunkEmbedder(client=client, model=settings["embedding_model"]),
            objects=objects,
            **self._indexerArgs,
        )


def main(argv: Optional[list[str]] = None) -> None:
    """Entrypoint: parse argv (including any operator init args) and run."""
    EmbedOperator.runMain(argv)


if __name__ == "__main__":
    main()
