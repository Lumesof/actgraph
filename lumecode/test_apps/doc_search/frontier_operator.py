"""`frontier`: the crawl's single owner of URL state (APP_DESIGN.md sections 2.2, 2.4, 2.6 and 4).

Every URL of an index is a `tab_urls` row keyed by (index, URL hash), so a URL
is enqueued at most once per index. A link is kept when it is http or https in
the index's scope (same host, start URL's path prefix), within the depth limit
and while the index's queued URLs plus its URLs robots.txt skipped are fewer
than its page limit; robots.txt decides between `QUEUED` and `SKIPPED`.
`tab_indexes.discovered_count` counts the queued URLs, the denominator of the
progress report; a skipped URL is not counted.

robots.txt that cannot be read (`RobotsVerdict.UNREACHABLE`) is retried: the
message raises `RobotsTxtUnreachableError` so its delivery is redelivered while
its delivery attempt is below `ROBOTS_TXT_UNREACHABLE_ATTEMPTS`; from that
attempt on, RFC 9309 applies (a complete disallow) and the URLs are `SKIPPED`
with reason "robots.txt unreachable".

A row moves `QUEUED` -> `FETCHING` when it is dispatched as a fetch task, then
on the fetch outcome to `FAILED` (or records its raw page), on the page's links
to `EXTRACTED` (or `FAILED`, or `SKIPPED` with reason "redirect" for a page
that answered with a redirect, whose target is then enqueued at the page's
own depth as any link is, or "unsupported type" for
a page extract does not handle, which also leaves `discovered_count`); `embed`
moves an `EXTRACTED` row to `EMBEDDED` itself (`embed_index`). A host has
at most `max_fetches_per_host` fetches in flight (rows `FETCHING` with no raw
page yet) across all its indexes; the rest wait `QUEUED`, oldest first, until
an outcome frees a slot. A row still `FETCHING` (with or without its raw page)
`fetch_timeout_seconds` after its last change, or still `EXTRACTED`
`embed_timeout_seconds` after it (longer: `embed` owns the row while it embeds
the page), is overdue: the job restarted, or the message it waits for was
lost. It returns to `QUEUED`
with its raw page and chunks paths cleared and is dispatched again with the
next attempt, or becomes `FAILED` (reason "timed out in <state>") once it has
had `MAX_FETCH_ATTEMPTS` dispatches. An index is `DONE` when none of its rows
is `QUEUED`, `FETCHING` or `EXTRACTED` (`progress_db.async_closeIfDone`, which
`embed` runs too).

Each dispatch carries the row's attempt number in `FetchTask.attempt`; `fetch`
echoes it in `FetchResult` and `extract` in `PageLinks` and `ChunkBatch`. An
outcome or links whose attempt is not the row's current one come from a
dispatch that was reclaimed, and are ignored; `embed` drops such a chunk
batch.

Every message runs in one transaction that first locks the `tab_indexes` rows
of the index's host, in id order. The per-host count and the page limit rest on
`frontier` being one replica that handles its ingress deliveries one at a time
(APP_DESIGN.md section 2.2): the lock covers the host's `CRAWLING` indexes and
the message's own, so two concurrent messages -- possible only while two pods
overlap -- could lock disjoint rows and dispatch over the same `QUEUED` rows.
Each change applies once: a redelivered message finds its transition made and
changes nothing.

A fetch task's output slot is keyed on the dispatch (index, URL hash, attempt),
not on the message that dispatched it. So a message that finds its transition
already made (a redelivery, or the same outcome reported twice) re-emits every
task in flight on the host -- at most `max_fetches_per_host` -- and the tasks
its first delivery may not have emitted reach `fetch` once, without a record of
which message dispatched what.

**Without new input.** Messages are not the only trigger: a job redeployed
mid-crawl, or a fetch whose outcome was lost, leaves rows `FETCHING` or
`EXTRACTED` with no message ever coming for them. So the operator sweeps at
start (`async_onStart`) and then every `reclaim_interval_seconds` (default
60): `Frontier.async_sweep` runs, host by host with that host's `CRAWLING`
index rows locked, the same reclaim and dispatch as a message, then closes
each index none of whose rows is pending (`DONE`, as a message does). It
emits the host's fetch tasks in flight -- the new dispatches and any whose
emit a restart may have lost -- each keyed on its dispatch
(`fetchTaskRoot`): a re-send of a task already sent reuses its output slot,
so OpNet drops it as a duplicate within its dedup window, and the re-sends
are bounded by the dispatch's lease and attempt limit. One host's failure is
logged and the sweep goes on with the others. An index none of whose URLs
exists yet (created by `index_tool`, its seed not handled yet) is not closed.

**Redirects.** `fetch` follows none: a redirecting page is `SKIPPED` with
reason "redirect" (out of the progress denominator, but counted toward the
page limit as a URL robots.txt skipped is, so a chain of redirects to ever new
URLs stops at the limit), and its target is a link of the page at the page's
depth, through the same scope, robots.txt and dedup. The start chain is the
exception: while fewer than `MAX_START_REDIRECTS` (5) of the index's depth-0
pages have redirected, a depth-0 redirect rebases the index's scope
(`scope_host`, `scope_path_prefix`) onto the target's host and directory
(`crawl_scope.scopeOf`) and enqueues the target at depth 0 as the new start,
so `example.com` -> `www.example.com/docs/` crawls `www.example.com/docs/`,
and `http://a/` -> `https://a/` -> `https://www.a/docs/` follows both hops.
The next depth-0 redirect is an ordinary one, so a start chain ends. The start
chain's redirects do not count toward the page limit (the cap bounds them),
so `max_pages` 1 still crawls a redirected start. The target passes robots.txt
(read only when a rebase is possible) and `fetch`'s address guard. A rebase
onto another host is not dispatched inside its transaction, which holds the
old host's index rows: after commit the new host is dispatched as a sweep does
(its index rows locked). `status_tool` reports it ("start URL redirected to
<target>").

**Sitemaps.** The first OK outcome of a start page (depth 0, once the start
chain reaches a page that does not redirect) with `max_depth` of at least 1
also reads that page's host's sitemaps (`sitemaps.SitemapReader`): the
`Sitemap:` lines of its robots.txt, else `https://<host>/sitemap.xml`. Each
listed URL that normalises and is in the index's current scope (after any
rebase) joins the page's links: depth 1, deduplicated, robots.txt deciding
between `QUEUED` and `SKIPPED`, counted toward `discovered_count` and the page
limit. A missing, unreadable or invalid sitemap adds nothing and never fails
the message. They are read on the start page's first OK outcome, only for a
row still `FETCHING` whose dispatch attempt is the message's (a stale message
from a reclaimed dispatch reads none, nor does a links message of a page
already extracted); a redelivery of that outcome, or the page fetched again
after a reclaim, may read them again harmlessly (the URLs dedup), and a start URL robots.txt
does not allow is never fetched, so it brings none in. With robots.txt off
(the synthetic site) no sitemap is read either.

Shape-test scaffolding: a seed may hold its crawl after a
depth (`hold_after_depth`), kept in memory, so the deeper URLs are discovered
but stay `QUEUED` until a release seed (`release`) for the index arrives.
"""

from __future__ import annotations

import argparse
import asyncio
import logging
import uuid
from dataclasses import dataclass, field
from datetime import timedelta
from typing import Any, Awaitable, Callable, Optional, Sequence

from sqlalchemy import and_, func, not_, or_, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from lumecode.test_apps.doc_search import crawl_scope
from lumecode.test_apps.doc_search import doc_search_pb2
from lumecode.test_apps.doc_search import progress_db
from lumecode.test_apps.doc_search.crawl_constants import OUTCOME_OK, OUTCOME_REDIRECT, OUTCOME_SKIPPED
from lumecode.test_apps.doc_search import robots_txt
from lumecode.test_apps.doc_search.robots_txt import RobotsTxt, RobotsVerdict
from lumecode.test_apps.doc_search.safe_http import newGuardedClient, parsePorts
from lumecode.test_apps.doc_search.sitemaps import SitemapReader, defaultSitemapUrl
from lumecode.crdb.schemas.doc_search_db.db_orm_models import TabIndexes, TabUrls
from lumesof.actgraph import Operator, Proto, operator_ports

LOG = logging.getLogger(__name__)

DEFAULT_MAX_FETCHES_PER_HOST = 4
DEFAULT_FETCH_TIMEOUT_SECONDS = 600
DEFAULT_RECLAIM_INTERVAL_SECONDS = 60.0
DEFAULT_EMBED_TIMEOUT_SECONDS = 1800
#: An overdue row that has had this many dispatches is `FAILED`.
MAX_FETCH_ATTEMPTS = 3
#: The delivery attempt from which an unreachable robots.txt is a complete disallow.
ROBOTS_TXT_UNREACHABLE_ATTEMPTS = 3
SKIPPED_BY_ROBOTS_TXT = "robots.txt"
SKIPPED_ROBOTS_TXT_UNREACHABLE = "robots.txt unreachable"
SKIPPED_UNSUPPORTED_TYPE = "unsupported type"
SKIPPED_REDIRECT = "redirect"
#: Skipped URLs that count toward the page limit with the queued ones: robots.txt's
#: and redirects' (a chain of redirects to ever new URLs stops at the limit).
_CAPPED_SKIP_REASONS = (SKIPPED_BY_ROBOTS_TXT, SKIPPED_ROBOTS_TXT_UNREACHABLE, SKIPPED_REDIRECT)
#: How many redirects of the start chain (depth-0 pages) rebase the index's scope; the next is an ordinary one.
MAX_START_REDIRECTS = 5
FAILED_TIMED_OUT_IN = "timed out in"


class RobotsTxtUnreachableError(RuntimeError):
    """robots.txt of a URL the message needs could not be read; the delivery is to be retried."""


@dataclass
class FrontierStep:
    """What one message did: whether it changed the state, and the fetch tasks to emit."""

    changed: bool = False
    tasks: list[doc_search_pb2.FetchTask] = field(default_factory=list)
    #: The index's state after the message, or why the message was ignored.
    detail: str = ""


def fetchTaskRoot(task: doc_search_pb2.FetchTask, attempt: int) -> str:
    """The idempotency root of a fetch task's output slot: its dispatch, not the message that made it."""

    return f"doc_search.fetch/{task.index_id}/{task.url_hash}/{attempt}"


@dataclass(frozen=True)
class _Dispatch:
    task: doc_search_pb2.FetchTask
    attempt: int


class Frontier:
    """The crawl state machine over the progress database."""

    def __init__(
        self,
        sessionMaker: async_sessionmaker[AsyncSession],
        *,
        robots: Optional[RobotsTxt],
        sitemaps: Optional[SitemapReader] = None,
        maxFetchesPerHost: int = DEFAULT_MAX_FETCHES_PER_HOST,
        fetchTimeoutSeconds: int = DEFAULT_FETCH_TIMEOUT_SECONDS,
        embedTimeoutSeconds: int = DEFAULT_EMBED_TIMEOUT_SECONDS,
    ) -> None:
        if maxFetchesPerHost < 1:
            raise ValueError(f"maxFetchesPerHost must be at least 1, got {maxFetchesPerHost}")
        if fetchTimeoutSeconds < 1:
            raise ValueError(f"fetchTimeoutSeconds must be at least 1, got {fetchTimeoutSeconds}")
        if embedTimeoutSeconds < 1:
            raise ValueError(f"embedTimeoutSeconds must be at least 1, got {embedTimeoutSeconds}")
        self._sessionMaker = sessionMaker
        self._robots = robots
        self._sitemaps = sitemaps
        self._maxFetchesPerHost = maxFetchesPerHost
        self._fetchTimeoutSeconds = fetchTimeoutSeconds
        self._embedTimeoutSeconds = embedTimeoutSeconds
        # Shape-test scaffolding: index id -> the depth past which nothing is dispatched.
        self._holds: dict[uuid.UUID, int] = {}

    async def async_seed(
        self, seed: doc_search_pb2.CrawlSeed, *, deliveryAttempt: int = 1
    ) -> tuple[FrontierStep, list[_Dispatch]]:
        """Start the index's crawl at its start URL; a release seed lifts the index's hold instead.

        Raises RobotsTxtUnreachableError while the start URL's robots.txt cannot be
        read and `deliveryAttempt` is below `ROBOTS_TXT_UNREACHABLE_ATTEMPTS`.
        """

        indexId = _parseIndexId(seed.index_id)
        if indexId is None:
            return FrontierStep(detail="not an index id"), []
        if seed.release:
            released = self._holds.pop(indexId, None) is not None

            async def _async_released(session: AsyncSession, locked: TabIndexes) -> bool:
                return released

            return await self._async_step(indexId, _async_released)
        if seed.HasField("hold_after_depth"):
            self._holds[indexId] = seed.hold_after_depth
        index = await self._async_readIndex(indexId)
        if index is None:
            return FrontierStep(detail="unknown index"), []
        startVerdict = (await self._async_verdicts([index.start_url], deliveryAttempt=deliveryAttempt))[index.start_url]

        async def _async_insertStart(session: AsyncSession, locked: TabIndexes) -> bool:
            startHash = crawl_scope.urlHash(locked.start_url)
            if await session.get(TabUrls, (indexId, startHash)) is not None:
                return False
            self._insertUrl(session, locked, url=locked.start_url, depth=0, verdict=startVerdict)
            return True

        return await self._async_step(indexId, _async_insertStart)

    async def async_recordFetch(self, result: doc_search_pb2.FetchResult) -> tuple[FrontierStep, list[_Dispatch]]:
        """Record a page's fetch outcome; an outcome frees the page's fetch slot."""

        key = _urlKey(result.index_id, result.url_hash)
        if key is None:
            return FrontierStep(detail="not an index id and URL hash"), []

        async def _async_record(session: AsyncSession, index: TabIndexes) -> bool:
            row = await session.get(TabUrls, key)
            if _isStale(row, result.attempt, "fetch outcome"):
                return False
            # Only a fetch in flight takes an outcome; a redelivered one finds its raw page recorded.
            if row is None or row.raw_path is not None or row.state != progress_db.URL_FETCHING:
                return False
            if result.outcome == OUTCOME_OK:
                row.raw_path = result.raw_page_ref
            elif result.outcome == OUTCOME_REDIRECT:
                # Nothing was stored; an empty raw path frees the fetch slot while the
                # row waits for its links (the redirect's target, through extract).
                row.raw_path = ""
            else:
                row.state = progress_db.URL_FAILED
            row.updated_at = func.now()
            return True

        return await self._async_step(key[0], _async_record)

    async def async_recordLinks(
        self, links: doc_search_pb2.PageLinks, *, deliveryAttempt: int = 1
    ) -> tuple[FrontierStep, list[_Dispatch]]:
        """Record a page's extraction: its links, within scope and limits, become new URLs.

        Raises RobotsTxtUnreachableError while a link's robots.txt cannot be read
        and `deliveryAttempt` is below `ROBOTS_TXT_UNREACHABLE_ATTEMPTS`.
        """

        key = _urlKey(links.index_id, links.url_hash)
        if key is None:
            return FrontierStep(detail="not an index id and URL hash"), []
        index = await self._async_readIndex(key[0])
        page = await self._async_readUrl(key)
        if index is None or page is None:
            return FrontierStep(detail="unknown page"), []
        scope = crawl_scope.CrawlScope(host=index.scope_host, pathPrefix=index.scope_path_prefix)
        candidates: list[str] = []
        # A redirect's target is the same page under another URL, not a link the
        # user's depth counts: it keeps the page's depth.
        linkDepth = page.depth if links.outcome == OUTCOME_REDIRECT else page.depth + 1
        if links.outcome in (OUTCOME_OK, OUTCOME_REDIRECT) and linkDepth <= index.max_depth:
            for link in links.links:
                url = crawl_scope.normaliseUrl(link, base=page.url)
                if url is not None and scope.contains(url) and url not in candidates:
                    candidates.append(url)
        # A start page's (depth 0) first OK outcome reads the sitemaps of its host
        # (the module docstring): their URLs join its links at depth 1.
        if (
            links.outcome == OUTCOME_OK
            and page.depth == 0
            and page.state == progress_db.URL_FETCHING
            and links.attempt == page.attempts
            and linkDepth <= index.max_depth
        ):
            for url in await self._async_sitemapCandidates(index, page.url):
                if url not in candidates:
                    candidates.append(url)
        # A start page's redirect may rebase the index onto its target's scope
        # (the module docstring) while the start chain is under
        # `MAX_START_REDIRECTS`: only then is the target, judged in that scope,
        # read now, so its robots.txt verdict is ready if the transaction rebases.
        rebaseTarget: Optional[str] = None
        if (
            links.outcome == OUTCOME_REDIRECT
            and page.depth == 0
            and links.links
            and await self._async_startRedirects(index.index_id) < MAX_START_REDIRECTS
        ):
            rebaseTarget = crawl_scope.normaliseUrl(links.links[0], base=page.url)
        verdicts = await self._async_verdicts(
            candidates + ([rebaseTarget] if rebaseTarget and rebaseTarget not in candidates else []),
            deliveryAttempt=deliveryAttempt,
        )

        async def _async_record(session: AsyncSession, locked: TabIndexes) -> bool:
            row = await session.get(TabUrls, key)
            if _isStale(row, links.attempt, "links"):
                return False
            if row is None or row.state != progress_db.URL_FETCHING:
                return False
            row.updated_at = func.now()
            if links.outcome == OUTCOME_SKIPPED:
                # A page extract does not handle: it leaves the progress denominator.
                row.state = progress_db.URL_SKIPPED
                row.skip_reason = SKIPPED_UNSUPPORTED_TYPE
                locked.discovered_count -= 1
                locked.updated_at = func.now()
                return True
            if links.outcome == OUTCOME_REDIRECT:
                # A redirect is not a page: it leaves the progress denominator, and its
                # target becomes a URL of its own if the crawl's scope and limits allow it.
                rebase = (
                    rebaseTarget is not None
                    and await self._async_startRedirects(locked.index_id, session=session) < MAX_START_REDIRECTS
                )
                row.state = progress_db.URL_SKIPPED
                row.skip_reason = SKIPPED_REDIRECT
                locked.discovered_count -= 1
                locked.updated_at = func.now()
                if rebase:
                    rebased = crawl_scope.scopeOf(rebaseTarget)
                    LOG.info(
                        f"frontier rebased index_id={locked.index_id}: start URL {row.url} redirected to "
                        f"{rebaseTarget}; scope {locked.scope_host}{locked.scope_path_prefix} -> "
                        f"{rebased.host}{rebased.pathPrefix}"
                    )
                    locked.scope_host = rebased.host
                    locked.scope_path_prefix = rebased.pathPrefix
                    await self._async_insertLinks(session, locked, [rebaseTarget], verdicts, depth=0)
                    return True
                await self._async_insertLinks(session, locked, candidates, verdicts, depth=linkDepth)
                return True
            if links.outcome != OUTCOME_OK:
                row.state = progress_db.URL_FAILED
                return True
            row.state = progress_db.URL_EXTRACTED
            await self._async_insertLinks(session, locked, candidates, verdicts, depth=linkDepth)
            return True

        return await self._async_step(key[0], _async_record)

    async def _async_startRedirects(self, indexId: uuid.UUID, *, session: Optional[AsyncSession] = None) -> int:
        """How many pages of the index's start chain (depth 0) redirected: the rebases made so far."""

        statement = (
            select(func.count())
            .select_from(TabUrls)
            .where(
                TabUrls.index_id == indexId,
                TabUrls.depth == 0,
                TabUrls.state == progress_db.URL_SKIPPED,
                TabUrls.skip_reason == SKIPPED_REDIRECT,
            )
        )
        if session is not None:
            return (await session.execute(statement)).scalar_one()
        async with self._sessionMaker() as readSession:
            return (await readSession.execute(statement)).scalar_one()

    async def _async_sitemapCandidates(self, index: TabIndexes, pageUrl: str) -> list[str]:
        """The URLs in the index's current scope that the sitemaps of `pageUrl`'s host list."""

        if self._sitemaps is None or index.max_depth < 1:
            return []
        sitemapUrls = (await self._robots.async_sitemaps(pageUrl)) if self._robots is not None else []
        listed = await self._sitemaps.async_urls(sitemapUrls or [defaultSitemapUrl(pageUrl)])
        scope = crawl_scope.CrawlScope(host=index.scope_host, pathPrefix=index.scope_path_prefix)
        candidates: list[str] = []
        seen: set[str] = set()
        for loc in listed:
            url = crawl_scope.normaliseUrl(loc)
            if url is not None and scope.contains(url) and url not in seen:
                seen.add(url)
                candidates.append(url)
        LOG.info(
            f"frontier read sitemaps index_id={index.index_id} sitemaps={sitemapUrls or 'default'} "
            f"listed={len(listed)} in_scope={len(candidates)}"
        )
        return candidates

    async def _async_insertLinks(
        self,
        session: AsyncSession,
        locked: TabIndexes,
        candidates: list[str],
        verdicts: dict[str, RobotsVerdict],
        *,
        depth: int,
    ) -> None:
        """Insert the `candidates` the index does not know yet, at `depth`, while under the page limit."""

        hashes = {url: crawl_scope.urlHash(url) for url in candidates}
        known = set()
        if hashes:
            known = set(
                (
                    await session.execute(
                        select(TabUrls.url_hash).where(
                            TabUrls.index_id == locked.index_id, TabUrls.url_hash.in_(list(hashes.values()))
                        )
                    )
                ).scalars()
            )
        # URLs robots.txt skipped, and redirects, count toward the page limit with the queued ones.
        robotsSkipped = 0
        if any(hashes[url] not in known for url in candidates):
            robotsSkipped = (
                await session.execute(
                    select(func.count())
                    .select_from(TabUrls)
                    .where(
                        TabUrls.index_id == locked.index_id,
                        TabUrls.state == progress_db.URL_SKIPPED,
                        TabUrls.skip_reason.in_(_CAPPED_SKIP_REASONS),
                    )
                )
            ).scalar_one()
            # The start chain's rebasing redirects are not the user's pages (MAX_START_REDIRECTS
            # bounds them); a depth-0 redirect past the cap is an ordinary one and counts.
            robotsSkipped -= min(
                await self._async_startRedirects(locked.index_id, session=session), MAX_START_REDIRECTS
            )
        for url in candidates:
            if hashes[url] in known:
                continue
            if locked.discovered_count + robotsSkipped >= locked.max_pages:
                break
            self._insertUrl(session, locked, url=url, depth=depth, verdict=verdicts[url])
            if verdicts[url] is not RobotsVerdict.ALLOWED:
                robotsSkipped += 1

    async def async_sweep(self) -> list[_Dispatch]:
        """Reclaim, dispatch and close for every host with a `CRAWLING` index; its tasks in flight.

        No message drives it (the module docstring): it runs at start and on
        each tick, one transaction per host holding the host's `CRAWLING`
        index rows, as a message's does.
        """

        async with self._sessionMaker() as session:
            hosts = (
                await session.execute(
                    select(TabIndexes.scope_host).where(TabIndexes.state == progress_db.INDEX_CRAWLING).distinct()
                )
            ).scalars().all()
        dispatches: list[_Dispatch] = []
        for host in sorted(hosts):
            try:
                dispatches += await self._async_sweepHost(host)
            except Exception:  # noqa: BLE001 - one host's failure must not stop the others' sweep
                LOG.exception(f"frontier sweep failed for host={host}; the other hosts are swept")
        return dispatches

    async def _async_sweepHost(self, host: str) -> list[_Dispatch]:
        async with self._sessionMaker() as session, session.begin():
            locked = (
                await session.execute(
                    select(TabIndexes)
                    .where(TabIndexes.scope_host == host, TabIndexes.state == progress_db.INDEX_CRAWLING)
                    .order_by(TabIndexes.index_id)
                    .with_for_update()
                )
            ).scalars().all()
            if not locked:
                return []
            dispatched = await self._async_dispatch(session, host)
            inFlight = await self._async_inFlight(session, host)
            for index in locked:
                await self._async_closeIfDone(session, index)
            if dispatched:
                LOG.info(f"frontier sweep dispatched host={host} tasks={len(dispatched)} in_flight={len(inFlight)}")
            return inFlight

    async def _async_step(self, indexId: uuid.UUID, apply) -> tuple[FrontierStep, list[_Dispatch]]:
        """Run `apply(session, index)` in one transaction holding the host's index rows, then dispatch and close."""

        movedTo: Optional[str] = None
        async with self._sessionMaker() as session, session.begin():
            index = await self._async_lockHost(session, indexId)
            if index is None:
                return FrontierStep(detail="unknown index"), []
            lockedHost = index.scope_host
            changed = bool(await apply(session, index))
            await session.flush()
            dispatches: list[_Dispatch] = []
            if index.scope_host != lockedHost:
                # A rebase moved the index to another host, whose index rows this
                # transaction does not hold: that host is dispatched after commit.
                movedTo = index.scope_host
            else:
                dispatches = await self._async_dispatch(session, index.scope_host)
                if not changed:
                    # The message changed nothing, so it may be a redelivery whose first delivery
                    # did not emit everything: re-emit every task in flight on the host.
                    dispatches = await self._async_inFlight(session, index.scope_host)
            await self._async_closeIfDone(session, index)
            state = index.state
        if movedTo is not None:
            # As a sweep does: the new host's index rows locked, its tasks in flight emitted.
            dispatches = await self._async_sweepHost(movedTo)
        return FrontierStep(changed=changed, tasks=[d.task for d in dispatches], detail=state), dispatches

    async def _async_lockHost(self, session: AsyncSession, indexId: uuid.UUID) -> Optional[TabIndexes]:
        host = (
            await session.execute(select(TabIndexes.scope_host).where(TabIndexes.index_id == indexId))
        ).scalar_one_or_none()
        if host is None:
            return None
        locked = (
            await session.execute(
                select(TabIndexes)
                .where(
                    TabIndexes.scope_host == host,
                    (TabIndexes.state == progress_db.INDEX_CRAWLING) | (TabIndexes.index_id == indexId),
                )
                .order_by(TabIndexes.index_id)
                .with_for_update()
            )
        ).scalars().all()
        return next((index for index in locked if index.index_id == indexId), None)

    def _insertUrl(
        self, session: AsyncSession, index: TabIndexes, *, url: str, depth: int, verdict: RobotsVerdict
    ) -> None:
        allowed = verdict is RobotsVerdict.ALLOWED
        skipReason = None
        if verdict is RobotsVerdict.DISALLOWED:
            skipReason = SKIPPED_BY_ROBOTS_TXT
        elif verdict is RobotsVerdict.UNREACHABLE:
            skipReason = SKIPPED_ROBOTS_TXT_UNREACHABLE
        session.add(
            TabUrls(
                index_id=index.index_id,
                url_hash=crawl_scope.urlHash(url),
                url=url,
                depth=depth,
                state=progress_db.URL_QUEUED if allowed else progress_db.URL_SKIPPED,
                skip_reason=skipReason,
            )
        )
        if allowed:
            index.discovered_count += 1
            index.updated_at = func.now()

    async def _async_dispatch(self, session: AsyncSession, host: str) -> list[_Dispatch]:
        """Move the host's oldest dispatchable `QUEUED` URLs to `FETCHING`, up to its free fetch slots.

        First reclaims the host's overdue rows (the module docstring).
        """

        await self._async_reclaimStale(session, host)
        inFlight = (
            await session.execute(
                select(func.count())
                .select_from(TabUrls)
                .join(TabIndexes, TabIndexes.index_id == TabUrls.index_id)
                .where(TabIndexes.scope_host == host, *self._inFlightWhere())
            )
        ).scalar_one()
        free = self._maxFetchesPerHost - inFlight
        if free <= 0:
            return []
        held = [not_(and_(TabUrls.index_id == indexId, TabUrls.depth > depth)) for indexId, depth in self._holds.items()]
        rows = (
            await session.execute(
                select(TabUrls)
                .join(TabIndexes, TabIndexes.index_id == TabUrls.index_id)
                .where(
                    TabIndexes.scope_host == host,
                    TabIndexes.state == progress_db.INDEX_CRAWLING,
                    TabUrls.state == progress_db.URL_QUEUED,
                    *held,
                )
                .order_by(TabUrls.created_at, TabUrls.depth, TabUrls.index_id, TabUrls.url_hash)
                .limit(free)
            )
        ).scalars().all()
        for row in rows:
            row.state = progress_db.URL_FETCHING
            row.attempts += 1
            row.updated_at = func.now()
        await session.flush()
        return [_dispatchOf(row) for row in rows]

    async def _async_reclaimStale(self, session: AsyncSession, host: str) -> None:
        stale = (
            await session.execute(
                select(TabUrls)
                .join(TabIndexes, TabIndexes.index_id == TabUrls.index_id)
                .where(
                    TabIndexes.scope_host == host,
                    or_(
                        and_(
                            TabUrls.state == progress_db.URL_FETCHING,
                            TabUrls.updated_at < func.now() - timedelta(seconds=self._fetchTimeoutSeconds),
                        ),
                        and_(
                            TabUrls.state == progress_db.URL_EXTRACTED,
                            TabUrls.updated_at < func.now() - timedelta(seconds=self._embedTimeoutSeconds),
                        ),
                    ),
                )
            )
        ).scalars().all()
        for row in stale:
            overdueState = row.state
            if row.attempts >= MAX_FETCH_ATTEMPTS:
                row.state = progress_db.URL_FAILED
                row.skip_reason = f"{FAILED_TIMED_OUT_IN} {overdueState}"
            else:
                row.state = progress_db.URL_QUEUED
                row.raw_path = None
                row.chunks_path = None
            row.updated_at = func.now()
            LOG.info(
                f"frontier reclaimed an overdue row index_id={row.index_id} url={row.url} "
                f"overdue_in={overdueState} attempts={row.attempts} state={row.state}"
            )
        if stale:
            await session.flush()

    async def _async_inFlight(self, session: AsyncSession, host: str) -> list[_Dispatch]:
        rows = (
            await session.execute(
                select(TabUrls)
                .join(TabIndexes, TabIndexes.index_id == TabUrls.index_id)
                .where(TabIndexes.scope_host == host, *self._inFlightWhere())
                .order_by(TabUrls.index_id, TabUrls.url_hash)
            )
        ).scalars().all()
        return [_dispatchOf(row) for row in rows]

    @staticmethod
    def _inFlightWhere() -> Sequence:
        return (TabUrls.state == progress_db.URL_FETCHING, TabUrls.raw_path.is_(None))

    async def _async_closeIfDone(self, session: AsyncSession, index: TabIndexes) -> None:
        if await progress_db.async_closeIfDone(session, index):
            self._holds.pop(index.index_id, None)

    async def _async_verdicts(self, urls: list[str], *, deliveryAttempt: int) -> dict[str, RobotsVerdict]:
        if self._robots is None or not urls:
            return {url: RobotsVerdict.ALLOWED for url in urls}
        verdicts = await self._robots.async_verdicts(urls)
        unreachable = [url for url, verdict in verdicts.items() if verdict is RobotsVerdict.UNREACHABLE]
        if unreachable and deliveryAttempt < ROBOTS_TXT_UNREACHABLE_ATTEMPTS:
            raise RobotsTxtUnreachableError(
                f"robots.txt unreachable for {len(unreachable)} URL(s), first {unreachable[0]}; "
                f"delivery attempt {deliveryAttempt} of {ROBOTS_TXT_UNREACHABLE_ATTEMPTS} before skipping them"
            )
        return verdicts

    async def _async_readIndex(self, indexId: uuid.UUID) -> Optional[TabIndexes]:
        async with self._sessionMaker() as session:
            return await session.get(TabIndexes, indexId)

    async def _async_readUrl(self, key: tuple[uuid.UUID, bytes]) -> Optional[TabUrls]:
        async with self._sessionMaker() as session:
            return await session.get(TabUrls, key)


def _dispatchOf(row: TabUrls) -> _Dispatch:
    return _Dispatch(
        task=doc_search_pb2.FetchTask(
            index_id=str(row.index_id),
            url=row.url,
            url_hash=row.url_hash.hex(),
            depth=row.depth,
            attempt=row.attempts,
        ),
        attempt=row.attempts,
    )


def _isStale(row: Optional[TabUrls], attempt: int, what: str) -> bool:
    """Whether a message echoing dispatch `attempt` comes from a dispatch reclaimed since."""

    if row is None or attempt == row.attempts:
        return False
    LOG.info(
        f"frontier ignored a stale {what} index_id={row.index_id} url={row.url} "
        f"attempt={attempt} current_attempt={row.attempts} state={row.state}"
    )
    return True


def _parseIndexId(indexId: str) -> Optional[uuid.UUID]:
    try:
        return uuid.UUID(indexId)
    except ValueError:
        return None


def _urlKey(indexId: str, urlHashHex: str) -> Optional[tuple[uuid.UUID, bytes]]:
    parsedIndex = _parseIndexId(indexId)
    try:
        urlHash = bytes.fromhex(urlHashHex)
    except ValueError:
        return None
    if parsedIndex is None or len(urlHash) != 32:
        return None
    return parsedIndex, urlHash


def _parseBool(value: str) -> bool:
    if value.lower() in ("true", "1", "yes"):
        return True
    if value.lower() in ("false", "0", "no"):
        return False
    raise argparse.ArgumentTypeError(f"expected true or false, got {value!r}")


@operator_ports(
    {
        "ingress": [
            {
                "name": "seed",
                "serialization_format": Proto.opnet_types.OpNetPayloadType.PROTO,
                "type_url": doc_search_pb2.CrawlSeed.DESCRIPTOR.full_name,
            },
            {
                "name": "fetch_result",
                "serialization_format": Proto.opnet_types.OpNetPayloadType.PROTO,
                "type_url": doc_search_pb2.FetchResult.DESCRIPTOR.full_name,
            },
            {
                "name": "page_links",
                "serialization_format": Proto.opnet_types.OpNetPayloadType.PROTO,
                "type_url": doc_search_pb2.PageLinks.DESCRIPTOR.full_name,
            },
        ],
        "egress": [
            {
                "name": "task",
                "serialization_format": Proto.opnet_types.OpNetPayloadType.PROTO,
                "type_url": doc_search_pb2.FetchTask.DESCRIPTOR.full_name,
            },
        ],
    }
)
class FrontierOperator(Operator):
    def __init__(
        self,
        *,
        max_fetches_per_host: int = DEFAULT_MAX_FETCHES_PER_HOST,
        fetch_timeout_seconds: int = DEFAULT_FETCH_TIMEOUT_SECONDS,
        reclaim_interval_seconds: float = DEFAULT_RECLAIM_INTERVAL_SECONDS,
        embed_timeout_seconds: int = DEFAULT_EMBED_TIMEOUT_SECONDS,
        obey_robots_txt: bool = True,
        robots_txt_deadline_seconds: float = robots_txt.DEFAULT_DEADLINE_SECONDS,
        allowed_ports: str = "",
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
        self._maxFetchesPerHost = max_fetches_per_host
        self._fetchTimeoutSeconds = fetch_timeout_seconds
        if reclaim_interval_seconds <= 0:
            raise ValueError(f"--reclaim_interval_seconds must be positive, got {reclaim_interval_seconds}")
        self._reclaimIntervalSeconds = reclaim_interval_seconds
        self._embedTimeoutSeconds = embed_timeout_seconds
        self._robots = (
            RobotsTxt(
                client=newGuardedClient(),
                deadlineSeconds=robots_txt_deadline_seconds,
                allowedPorts=parsePorts(allowed_ports),
            )
            if obey_robots_txt
            else None
        )
        # The synthetic site (robots.txt off) has no server to read a sitemap from either.
        self._sitemaps = (
            SitemapReader(client=newGuardedClient(), allowedPorts=parsePorts(allowed_ports))
            if obey_robots_txt
            else None
        )
        self._frontier: Optional[Frontier] = None
        # The sweep at start and the first delivery may both build it.
        self._frontierLock = asyncio.Lock()

    @classmethod
    def defineInitArgs(cls, parser: argparse.ArgumentParser) -> None:
        parser.add_argument("--max_fetches_per_host", type=int, default=DEFAULT_MAX_FETCHES_PER_HOST)
        parser.add_argument("--fetch_timeout_seconds", type=int, default=DEFAULT_FETCH_TIMEOUT_SECONDS)
        # How often the operator sweeps for overdue work with no message to trigger it.
        parser.add_argument("--reclaim_interval_seconds", type=float, default=DEFAULT_RECLAIM_INTERVAL_SECONDS)
        parser.add_argument("--embed_timeout_seconds", type=int, default=DEFAULT_EMBED_TIMEOUT_SECONDS)
        parser.add_argument(
            "--robots_txt_deadline_seconds", type=float, default=robots_txt.DEFAULT_DEADLINE_SECONDS
        )
        # Comma-separated ports robots.txt may be read from besides 80 and 443, as fetch's.
        parser.add_argument("--allowed_ports", default="")
        # Off only where the crawled site has no server to ask: the shape test's synthetic site.
        parser.add_argument("--obey_robots_txt", type=_parseBool, default=True)
        progress_db.defineProgressDbArgs(parser)

    async def _async_frontier(self) -> Frontier:
        if self._frontier is None:
            async with self._frontierLock:
                if self._frontier is None:
                    self._frontier = Frontier(
                        await self._db.async_sessionMaker(),
                        robots=self._robots,
                        sitemaps=self._sitemaps,
                        maxFetchesPerHost=self._maxFetchesPerHost,
                        fetchTimeoutSeconds=self._fetchTimeoutSeconds,
                        embedTimeoutSeconds=self._embedTimeoutSeconds,
                    )
        return self._frontier

    @Operator.on_ingress("seed")
    async def async_handleSeed(self, *, input_port: str, message):
        del input_port
        if not isinstance(message, doc_search_pb2.CrawlSeed):
            raise TypeError(f"FrontierOperator expects CrawlSeed, got {type(message).__name__}")
        try:
            step, dispatches = await (await self._async_frontier()).async_seed(
                message, deliveryAttempt=self.currentDeliveryAttempt() or 1
            )
        except RobotsTxtUnreachableError as exc:
            LOG.info(f"frontier deferred seed index_id={message.index_id}: {exc}")
            raise
        LOG.info(
            f"frontier seeded index_id={message.index_id} release={message.release} "
            f"hold_after_depth={message.hold_after_depth if message.HasField('hold_after_depth') else None} "
            f"changed={step.changed} tasks={len(step.tasks)} state={step.detail}"
        )
        await self._async_emitTasks(dispatches)
        return Proto.opnet_types.Result(ok=True)

    @Operator.on_ingress("fetch_result")
    async def async_handleFetchResult(self, *, input_port: str, message):
        del input_port
        if not isinstance(message, doc_search_pb2.FetchResult):
            raise TypeError(f"FrontierOperator expects FetchResult, got {type(message).__name__}")
        step, dispatches = await (await self._async_frontier()).async_recordFetch(message)
        LOG.info(
            f"frontier recorded fetch index_id={message.index_id} url_hash={message.url_hash} "
            f"outcome={message.outcome} changed={step.changed} tasks={len(step.tasks)} state={step.detail}"
        )
        await self._async_emitTasks(dispatches)
        return Proto.opnet_types.Result(ok=True)

    @Operator.on_ingress("page_links")
    async def async_handlePageLinks(self, *, input_port: str, message):
        del input_port
        if not isinstance(message, doc_search_pb2.PageLinks):
            raise TypeError(f"FrontierOperator expects PageLinks, got {type(message).__name__}")
        try:
            step, dispatches = await (await self._async_frontier()).async_recordLinks(
                message, deliveryAttempt=self.currentDeliveryAttempt() or 1
            )
        except RobotsTxtUnreachableError as exc:
            LOG.info(f"frontier deferred links index_id={message.index_id} url_hash={message.url_hash}: {exc}")
            raise
        LOG.info(
            f"frontier recorded links index_id={message.index_id} url_hash={message.url_hash} "
            f"links={len(message.links)} changed={step.changed} tasks={len(step.tasks)} state={step.detail}"
        )
        await self._async_emitTasks(dispatches)
        return Proto.opnet_types.Result(ok=True)

    async def async_onStart(self) -> None:
        """Sweep at start, then every `reclaim_interval_seconds`, for as long as the operator runs."""

        await self.async_runSweeps()

    async def async_runSweeps(self, sleep: Callable[[float], Awaitable[Any]] = asyncio.sleep) -> None:
        """The sweep loop: a failed sweep is logged and the next tick tries again; cancellation stops it.

        `sleep` waits between ticks (tests pass one that drives the ticks).
        """

        while True:
            try:
                await self.async_sweepOnce()
            except asyncio.CancelledError:
                raise
            except Exception:  # noqa: BLE001 - a failed sweep is retried on the next tick
                LOG.exception("frontier sweep failed; the next tick tries again")
            await sleep(self._reclaimIntervalSeconds)

    async def async_sweepOnce(self) -> int:
        """One sweep (`Frontier.async_sweep`) and its emits, outside any delivery; the tasks emitted."""

        dispatches = await (await self._async_frontier()).async_sweep()
        await self._async_emitTasks(dispatches)
        return len(dispatches)

    async def _async_emitTasks(self, dispatches: list[_Dispatch]) -> None:
        for dispatch in dispatches:
            with self.outputIdempotencyScope(root=fetchTaskRoot(dispatch.task, dispatch.attempt)):
                await self.async_emit(output_port="task", message=dispatch.task)


def main(argv: Optional[list[str]] = None) -> None:
    """Entrypoint: parse argv (including any operator init args) and run."""
    FrontierOperator.runMain(argv)


if __name__ == "__main__":
    main()
