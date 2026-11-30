"""`status_tool`: the SERVICE that reports crawl progress (APP_DESIGN.md sections 2.2 and 4).

It reads the progress database: each index's row (start URL, state, published
version, URLs discovered) and the count of its URLs in state `EMBEDDED`, so
"340 of ~1,200 pages embedded" is embedded over discovered. It keeps no state,
so it runs as several replicas.

An empty `index_id` reads the `MAX_LISTED_INDEXES` most recently updated
indexes and reports those that fit in `MAX_RESPONSE_BYTES` serialized, newest
first, skipping one that does not fit: a call's response is stored inline in
the substrate, which refuses one above 4096 bytes
(`braft_opnet_state_machine_promise_max_inline_outcome_bytes`). One index by id
is reported whole, its start URL shortened if the status would not fit
otherwise.

`IndexStatus.detail` says "start URL redirected to <target>" for an index whose
start page redirected and whose scope `frontier` rebased onto the target's
host and directory (its scope no longer that of its start URL); the target is
the start chain's latest one, the index's current start: its newest depth-0
URL whose own scope is the index's.
"""

from __future__ import annotations

import argparse
import logging
import uuid
from typing import Optional

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from lumecode.test_apps.doc_search import crawl_scope
from lumecode.test_apps.doc_search import doc_search_pb2
from lumecode.test_apps.doc_search import progress_db
from lumecode.crdb.schemas.doc_search_db.db_orm_models import TabIndexes, TabUrls
from lumesof.actgraph import Operator, Proto, operator_ports

LOG = logging.getLogger(__name__)

#: Below the substrate's 4096-byte inline outcome limit, with room for the
#: response's other fields.
MAX_RESPONSE_BYTES = 3800
#: More than fit in `MAX_RESPONSE_BYTES` (a status is at least about 80 bytes), so the cut is by size.
MAX_LISTED_INDEXES = 50


async def async_readStatuses(
    sessionMaker: async_sessionmaker[AsyncSession],
    indexId: str,
    *,
    maxBytes: int = MAX_RESPONSE_BYTES,
) -> list[doc_search_pb2.IndexStatus]:
    """The status of `indexId`, or when it is empty of the most recently updated indexes that fit in `maxBytes`.

    Raises ValueError when `indexId` is not an index id; an unknown index has no status.
    """

    statement = select(TabIndexes).order_by(TabIndexes.updated_at.desc(), TabIndexes.index_id)
    if indexId:
        try:
            statement = statement.where(TabIndexes.index_id == uuid.UUID(indexId))
        except ValueError as exc:
            raise ValueError(f"index_id {indexId!r} is not an index id") from exc
    else:
        statement = statement.limit(MAX_LISTED_INDEXES)
    async with sessionMaker() as session:
        indexes = (await session.execute(statement)).scalars().all()
        if not indexes:
            return []
        embedded = dict(
            (
                await session.execute(
                    select(TabUrls.index_id, func.count())
                    .where(
                        TabUrls.index_id.in_([index.index_id for index in indexes]),
                        TabUrls.state == progress_db.URL_EMBEDDED,
                    )
                    .group_by(TabUrls.index_id)
                )
            ).all()
        )
        redirectedTo: dict[uuid.UUID, str] = {}
        rebased = {index.index_id: index for index in indexes if _isRebased(index)}
        if rebased:
            rows = (
                await session.execute(
                    select(TabUrls.index_id, TabUrls.url)
                    .where(TabUrls.index_id.in_(list(rebased)), TabUrls.depth == 0)
                    # Newest first: the start chain's latest target is the index's current start.
                    .order_by(TabUrls.created_at.desc(), TabUrls.url_hash)
                )
            ).all()
            for rowIndexId, url in rows:
                index = rebased[rowIndexId]
                if url != index.start_url and _inScopeOf(url, index):
                    redirectedTo.setdefault(rowIndexId, url)
    statuses = [
        doc_search_pb2.IndexStatus(
            index_id=str(index.index_id),
            start_url=index.start_url,
            state=index.state,
            pages_embedded=embedded.get(index.index_id, 0),
            pages_discovered=index.discovered_count,
            published_version=index.published_version,
            detail=f"start URL redirected to {redirectedTo[index.index_id]}" if index.index_id in redirectedTo else "",
        )
        for index in indexes
    ]
    if indexId:
        return [_fittedStatus(status, maxBytes=maxBytes) for status in statuses]
    return boundedStatuses(statuses, maxBytes=maxBytes)


def _inScopeOf(url: str, index: TabIndexes) -> bool:
    """Whether `url` is a start the index's current scope was rebased onto (its own scope is the index's)."""

    own = crawl_scope.scopeOf(url)
    return (own.host, own.pathPrefix) == (index.scope_host, index.scope_path_prefix)


def _isRebased(index: TabIndexes) -> bool:
    """Whether `frontier` moved the index's scope off its start URL's (its start page redirected)."""

    own = crawl_scope.scopeOf(index.start_url)
    return (index.scope_host, index.scope_path_prefix) != (own.host, own.pathPrefix)


def boundedStatuses(statuses: list[doc_search_pb2.IndexStatus], *, maxBytes: int) -> list[doc_search_pb2.IndexStatus]:
    """`statuses` in order, without each one that would take the `StatusResponse` past `maxBytes`."""

    response = doc_search_pb2.StatusResponse()
    for status in statuses:
        response.indexes.append(status)
        if response.ByteSize() > maxBytes:
            del response.indexes[-1]
    return list(response.indexes)


def _fittedStatus(status: doc_search_pb2.IndexStatus, *, maxBytes: int) -> doc_search_pb2.IndexStatus:
    """`status`, its detail then its start URL cut short (on a character boundary) if its `StatusResponse` exceeds `maxBytes`."""

    fitted = doc_search_pb2.IndexStatus()
    fitted.CopyFrom(status)
    for field in ("detail", "start_url"):
        over = doc_search_pb2.StatusResponse(indexes=[fitted]).ByteSize() - maxBytes
        if over <= 0:
            break
        encoded = getattr(fitted, field).encode("utf-8")
        # The length prefix may shrink too, so cutting `over` bytes is enough.
        setattr(fitted, field, encoded[: max(0, len(encoded) - over)].decode("utf-8", errors="ignore"))
    return fitted


@operator_ports(
    {
        "ingress": [],
        "egress": [],
        "service": [
            {
                "name": "status",
                "request": {
                    "serialization_format": Proto.opnet_types.OpNetPayloadType.PROTO,
                    "type_url": doc_search_pb2.StatusRequest.DESCRIPTOR.full_name,
                },
                "response": {
                    "serialization_format": Proto.opnet_types.OpNetPayloadType.PROTO,
                    "type_url": doc_search_pb2.StatusResponse.DESCRIPTOR.full_name,
                },
            },
        ],
    }
)
class StatusToolOperator(Operator):
    def __init__(
        self,
        *,
        connection_id: str = "",
        cloud_sql_instance: str = "",
        database: str = "",
        db_user: str = "",
        db_target: str = "",
    ) -> None:
        super().__init__()
        self._db = progress_db.ProgressDb(
            progress_db.ProgressDbConfig(
                database=database,
                dbUser=db_user,
                connectionId=connection_id,
                cloudSqlInstance=cloud_sql_instance,
                dbTarget=db_target,
            )
        )
        self._callsHandled = 0

    @classmethod
    def defineInitArgs(cls, parser: argparse.ArgumentParser) -> None:
        progress_db.defineProgressDbArgs(parser)

    @Operator.on_service("status")
    async def async_status(self, request):
        self._callsHandled += 1
        statuses = await async_readStatuses(await self._db.async_sessionMaker(), request.index_id)
        LOG.info(
            f"status_tool handled call request_key={self.currentMessageId()} index_id={request.index_id!r} "
            f"indexes={len(statuses)} calls_handled={self._callsHandled}"
        )
        return doc_search_pb2.StatusResponse(indexes=statuses, calls_handled=self._callsHandled)


def main(argv: Optional[list[str]] = None) -> None:
    """Entrypoint: parse argv (including any operator init args) and run."""
    StatusToolOperator.runMain(argv)


if __name__ == "__main__":
    main()
