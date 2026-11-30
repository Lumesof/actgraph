"""`index_tool`: the SERVICE that starts an index (APP_DESIGN.md sections 2.2 and 2.4).

It validates the start URL and the limits, inserts the index's `tab_indexes`
row in state `CRAWLING`, emits the crawl seed to `frontier`, and returns the
index's id at once; the crawl runs on without it.

Idempotency: the row's `request_key` is the service delivery's id
(`currentMessageId()`), a unique column. A redelivered call conflicts on it,
returns the existing row's `index_id`, and emits the seed again; the seed's
output slot is keyed on the same delivery, so `frontier` receives it once.

Shape-test scaffolding, removed when the shape tests no longer stop a crawl
mid-way: a request's `hold_after_depth` goes into the seed, and a request
naming `release_index_id` starts nothing: it sends `frontier` a release seed
for that index on the same link and returns the index's id.
"""

from __future__ import annotations

import argparse
import ipaddress
import logging
import uuid
from dataclasses import dataclass
from typing import Optional
from urllib.parse import urlsplit

from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from lumecode.test_apps.doc_search import crawl_scope
from lumecode.test_apps.doc_search import doc_search_pb2
from lumecode.test_apps.doc_search import progress_db
from lumecode.crdb.schemas.doc_search_db.db_orm_models import TabIndexes
from lumesof.actgraph import Operator, Proto, operator_ports

LOG = logging.getLogger(__name__)

DEFAULT_MAX_DEPTH = 2
DEFAULT_MAX_PAGES = 500
#: The longest start URL accepted, in UTF-8 bytes: a status carrying it must fit an inline call response.
MAX_START_URL_BYTES = 2048


@dataclass(frozen=True)
class ValidatedRequest:
    startUrl: str
    scope: crawl_scope.CrawlScope
    maxDepth: int
    maxPages: int


def validateRequest(
    request: doc_search_pb2.IndexRequest,
    *,
    defaultMaxDepth: int,
    defaultMaxPages: int,
) -> ValidatedRequest:
    """The request's normalised start URL, scope and effective limits; raises ValueError for a request to refuse.

    The start URL must be an absolute http or https URL with a named host (doc_search
    crawls named sites, not IP addresses) of at most `MAX_START_URL_BYTES`. Zero
    means the default; a limit may lower the default but never raise it (section 2.6).
    """

    startUrl = crawl_scope.normaliseUrl(request.start_url)
    if startUrl is None:
        raise ValueError(
            f"cannot index {request.start_url!r}: the start URL must be an http or https URL with a host "
            "(and no `..` hidden behind an encoded slash)"
        )
    if len(startUrl.encode("utf-8")) > MAX_START_URL_BYTES:
        raise ValueError(f"the start URL is longer than {MAX_START_URL_BYTES} bytes")
    if _isIpLiteral(urlsplit(request.start_url.strip()).hostname or ""):
        raise ValueError(f"cannot index {request.start_url!r}: the start URL must name a host, not an IP address")
    if request.max_depth < 0 or request.max_depth > defaultMaxDepth:
        raise ValueError(f"max_depth {request.max_depth} is outside 0..{defaultMaxDepth}")
    if request.max_pages < 0 or request.max_pages > defaultMaxPages:
        raise ValueError(f"max_pages {request.max_pages} is outside 0..{defaultMaxPages}")
    return ValidatedRequest(
        startUrl=startUrl,
        scope=crawl_scope.scopeOf(startUrl),
        maxDepth=request.max_depth or defaultMaxDepth,
        maxPages=request.max_pages or defaultMaxPages,
    )


def _isIpLiteral(host: str) -> bool:
    try:
        ipaddress.ip_address(host)
    except ValueError:
        return False
    return True


async def async_createIndex(
    sessionMaker: async_sessionmaker[AsyncSession],
    validated: ValidatedRequest,
    *,
    requestKey: str,
) -> tuple[uuid.UUID, bool]:
    """Insert the index row keyed on `requestKey`; (its index id, whether this call inserted it)."""

    async with sessionMaker() as session, session.begin():
        inserted = (
            await session.execute(
                insert(TabIndexes)
                .values(
                    request_key=requestKey,
                    start_url=validated.startUrl,
                    scope_host=validated.scope.host,
                    scope_path_prefix=validated.scope.pathPrefix,
                    max_depth=validated.maxDepth,
                    max_pages=validated.maxPages,
                    state=progress_db.INDEX_CRAWLING,
                )
                .on_conflict_do_nothing(index_elements=[TabIndexes.request_key])
                .returning(TabIndexes.index_id)
            )
        ).scalar_one_or_none()
        if inserted is not None:
            return inserted, True
        existing = (
            await session.execute(select(TabIndexes.index_id).where(TabIndexes.request_key == requestKey))
        ).scalar_one()
        return existing, False


@operator_ports(
    {
        "ingress": [],
        "egress": [
            {
                "name": "seed",
                "serialization_format": Proto.opnet_types.OpNetPayloadType.PROTO,
                "type_url": doc_search_pb2.CrawlSeed.DESCRIPTOR.full_name,
            },
        ],
        "service": [
            {
                "name": "index",
                "request": {
                    "serialization_format": Proto.opnet_types.OpNetPayloadType.PROTO,
                    "type_url": doc_search_pb2.IndexRequest.DESCRIPTOR.full_name,
                },
                "response": {
                    "serialization_format": Proto.opnet_types.OpNetPayloadType.PROTO,
                    "type_url": doc_search_pb2.IndexResponse.DESCRIPTOR.full_name,
                },
            },
        ],
    }
)
class IndexToolOperator(Operator):
    def __init__(
        self,
        *,
        default_max_depth: int = DEFAULT_MAX_DEPTH,
        default_max_pages: int = DEFAULT_MAX_PAGES,
        connection_id: str = "",
        cloud_sql_instance: str = "",
        database: str = "",
        db_user: str = "",
        db_target: str = "",
    ) -> None:
        super().__init__()
        self._defaultMaxDepth = default_max_depth
        self._defaultMaxPages = default_max_pages
        self._db = progress_db.ProgressDb(
            progress_db.ProgressDbConfig(
                database=database,
                dbUser=db_user,
                connectionId=connection_id,
                cloudSqlInstance=cloud_sql_instance,
                dbTarget=db_target,
            )
        )

    @classmethod
    def defineInitArgs(cls, parser: argparse.ArgumentParser) -> None:
        parser.add_argument("--default_max_depth", type=int, default=DEFAULT_MAX_DEPTH)
        parser.add_argument("--default_max_pages", type=int, default=DEFAULT_MAX_PAGES)
        progress_db.defineProgressDbArgs(parser)

    @Operator.on_service("index")
    async def async_index(self, request):
        requestKey = self.currentMessageId()
        if not requestKey:
            raise RuntimeError("index_tool needs the service delivery's message id")
        if request.release_index_id:
            return await self._async_release(request.release_index_id, requestKey=requestKey)
        validated = validateRequest(
            request,
            defaultMaxDepth=self._defaultMaxDepth,
            defaultMaxPages=self._defaultMaxPages,
        )
        indexId, created = await async_createIndex(
            await self._db.async_sessionMaker(), validated, requestKey=requestKey
        )
        LOG.info(
            f"index_tool handled call request_key={requestKey} index_id={indexId} start_url={validated.startUrl} "
            f"max_depth={validated.maxDepth} max_pages={validated.maxPages} created={created}"
        )
        seed = doc_search_pb2.CrawlSeed(index_id=str(indexId))
        if request.HasField("hold_after_depth"):
            seed.hold_after_depth = request.hold_after_depth
        await self.async_emit(output_port="seed", message=seed)
        return doc_search_pb2.IndexResponse(index_id=str(indexId))

    async def _async_release(self, indexId: str, *, requestKey: str) -> doc_search_pb2.IndexResponse:
        """Shape-test scaffolding: release the held crawl of `indexId`."""

        try:
            uuid.UUID(indexId)
        except ValueError as exc:
            raise ValueError(f"release_index_id {indexId!r} is not an index id") from exc
        LOG.info(f"index_tool released request_key={requestKey} index_id={indexId}")
        await self.async_emit(output_port="seed", message=doc_search_pb2.CrawlSeed(index_id=indexId, release=True))
        return doc_search_pb2.IndexResponse(index_id=indexId)


def main(argv: Optional[list[str]] = None) -> None:
    """Entrypoint: parse argv (including any operator init args) and run."""
    IndexToolOperator.runMain(argv)


if __name__ == "__main__":
    main()
