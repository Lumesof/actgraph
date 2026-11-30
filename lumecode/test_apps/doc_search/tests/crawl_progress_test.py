"""index_tool, frontier and status_tool on the progress database (APP_DESIGN.md sections 2.4, 2.6 and 4).

The database is the schema's generated in-memory PostgreSQL, reached through
`ProgressDb` with `--db_target` naming its socket (the path the shape test
takes over TCP), and every row goes through the generated ORM. robots.txt is
fetched by the real `RobotsTxt`, and sitemaps by the real `SitemapReader`, over
httpx's MockTransport. The messages are
the wire protos the operators receive: index ids as strings, URL hashes as hex.
Fetch and extract are played by the test from frontier's own tasks; embed is
the real `EmbedIndexer` on the synthetic site (one chunk per page, no bucket),
which moves a page to `EMBEDDED` and closes the index in the same database.

Each test crawls its own host, so the per-host fetch limit of one test never
sees another test's URLs.
"""

from __future__ import annotations

import asyncio
import datetime
import itertools
import logging
import re
import unittest
import uuid
from typing import Callable, Optional

import google.auth.credentials
import google.auth.exceptions
import httpx
from google.cloud.sql.connector import refresh_utils
from sqlalchemy import func, select, update

from lumecode.test_apps.doc_search import doc_search_pb2
from lumecode.test_apps.doc_search import embed_index
from lumecode.test_apps.doc_search import progress_db
from lumecode.test_apps.doc_search import status_tool_operator
from lumecode.test_apps.doc_search import crawl_scope
from lumecode.test_apps.doc_search import index_tool_operator
from lumecode.test_apps.doc_search.embed_index import NotReadyError
from lumecode.test_apps.doc_search.frontier_operator import (
    MAX_START_REDIRECTS,
    Frontier,
    FrontierOperator,
    RobotsTxtUnreachableError,
    fetchTaskRoot,
)
from lumecode.test_apps.doc_search.index_tool_operator import ValidatedRequest, async_createIndex, validateRequest
from lumecode.test_apps.doc_search.robots_txt import RobotsTxt
from lumecode.test_apps.doc_search.sitemaps import SitemapReader
from lumecode.test_apps.doc_search.status_tool_operator import async_readStatuses
from lumecode.crdb.schemas.doc_search_db.db_orm_models import TabIndexes, TabUrls
from lumecode.crdb.schemas.doc_search_db.inmemory_db import InmemoryDocSearchDb

LOG = logging.getLogger(__name__)

_hostCounter = itertools.count()
_keyCounter = itertools.count()
# The address every test host resolves to: public, so robots.txt passes the address guard.
_PUBLIC_ADDRESS = "93.184.216.34"
_PAGE = re.compile(r"^https://([^/]+)/docs/p/([0-9]+)$")


def _newHost() -> str:
    return f"site-{next(_hostCounter)}.example"


def _deliveryId() -> str:
    """A service delivery id, as `currentMessageId()` returns it."""

    return f"delivery-{next(_keyCounter)}-{uuid.uuid4()}"


def _pageUrl(host: str, number: int) -> str:
    return f"https://{host}/docs/p/{number}"


def _treeLinks(url: str) -> list[str]:
    """The fake site: page n links to pages 2n and 2n+1, as relative and absolute links."""

    match = _PAGE.match(url)
    assert match is not None, url
    number = int(match.group(2))
    return [f"{2 * number}", _pageUrl(match.group(1), 2 * number + 1)]


def _streamedResponse(status: int, body: bytes) -> httpx.Response:
    """A response whose body is streamed, as from the network, so `safe_http.readBody` reads it bounded.

    (`httpx.Response(content=bytes)` is read when built, and `readBody` refuses it.)
    """

    async def _async_pieces():
        for start in range(0, len(body), 64 * 1024):
            yield body[start : start + 64 * 1024]

    return httpx.Response(status, content=_async_pieces())


class _RobotsSite:
    """robots.txt bodies by host, and other files (sitemaps) by host and path; anything else answers 404.

    An unavailable host answers 503. Each request's host and path is recorded.
    """

    def __init__(self) -> None:
        self.bodies: dict[str, str] = {}
        self.files: dict[tuple[str, str], str] = {}
        self.unavailable: set[str] = set()
        self.requests: list[tuple[str, str]] = []

    def handle(self, request: httpx.Request) -> httpx.Response:
        # The request goes to the vetted address; the origin's host is its Host header.
        host = request.headers["host"]
        self.requests.append((host, request.url.path))
        if host in self.unavailable:
            return httpx.Response(503)
        if request.url.path == "/robots.txt":
            body = self.bodies.get(host)
        else:
            body = self.files.get((host, request.url.path))
        return httpx.Response(404) if body is None else _streamedResponse(200, body.encode())


def _urlset(*urls: str) -> str:
    entries = "".join(f"<url><loc>{url}</loc></url>" for url in urls)
    return f'<?xml version="1.0"?><urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">{entries}</urlset>'


async def _publicResolver(host: str, port: int) -> list[str]:
    """Every test host resolves to one public address, never through real DNS."""

    del host, port
    return [_PUBLIC_ADDRESS]


class _CapturingFrontierOperator(FrontierOperator):
    """The real operator; each emit is kept with the idempotency root it was made under, not sent to a sidecar."""

    def __init__(self, **kwargs) -> None:
        super().__init__(**kwargs)
        self.emitted: list[tuple[str, object, str]] = []

    async def async_emit(self, *, output_port, message_context=None, message) -> None:
        del message_context
        self.emitted.append((output_port, message, self._INVOCATION_OUTPUT_CONTEXT_VAR.get().idempotencyRoot))


class _CrawlProgressTestBase(unittest.IsolatedAsyncioTestCase):
    """One in-memory PostgreSQL serves the module; each test opens its own `ProgressDb` on it."""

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
        self.robotsSite = _RobotsSite()
        client = httpx.AsyncClient(transport=httpx.MockTransport(self.robotsSite.handle))
        self.addAsyncCleanup(client.aclose)
        self.frontier = Frontier(
            self.sessionMaker,
            robots=RobotsTxt(client=client, resolver=_publicResolver),
            sitemaps=SitemapReader(client=client, resolver=_publicResolver),
        )
        # No wait for the links: an early batch raises at once.
        self.embedder = embed_index.EmbedIndexer(
            self.sessionMaker,
            chunkSource=embed_index.SyntheticChunkSource(),
            embedder=embed_index.SyntheticChunkEmbedder(),
            objects=embed_index.NullObjectStore(),
            dim=8,
            linksWaitSeconds=0,
        )

    async def _async_index(
        self,
        startUrl: str,
        *,
        maxDepth: int = 0,
        maxPages: int = 0,
        requestKey: Optional[str] = None,
    ) -> uuid.UUID:
        validated = validateRequest(
            doc_search_pb2.IndexRequest(start_url=startUrl, max_depth=maxDepth, max_pages=maxPages),
            defaultMaxDepth=2,
            defaultMaxPages=500,
        )
        indexId, _ = await async_createIndex(self.sessionMaker, validated, requestKey=requestKey or _deliveryId())
        return indexId

    async def _async_urls(self, indexId: uuid.UUID) -> dict[str, TabUrls]:
        async with self.sessionMaker() as session:
            rows = (await session.execute(select(TabUrls).where(TabUrls.index_id == indexId))).scalars().all()
        return {row.url: row for row in rows}

    async def _async_indexRow(self, indexId: uuid.UUID) -> TabIndexes:
        async with self.sessionMaker() as session:
            return await session.get(TabIndexes, indexId)

    async def _async_inFlight(self, host: str) -> int:
        async with self.sessionMaker() as session:
            return (
                await session.execute(
                    select(func.count())
                    .select_from(TabUrls)
                    .join(TabIndexes, TabIndexes.index_id == TabUrls.index_id)
                    .where(
                        TabIndexes.scope_host == host,
                        TabUrls.state == progress_db.URL_FETCHING,
                        TabUrls.raw_path.is_(None),
                    )
                )
            ).scalar_one()

    async def _async_fetched(self, task: doc_search_pb2.FetchTask, *, outcome: str = "OK"):
        return await self.frontier.async_recordFetch(
            doc_search_pb2.FetchResult(
                index_id=task.index_id,
                url_hash=task.url_hash,
                outcome=outcome,
                raw_page_ref=f"gs://bucket/raw/{task.url_hash}" if outcome == "OK" else "",
                attempt=task.attempt,
            )
        )

    async def _async_extracted(self, task: doc_search_pb2.FetchTask, links: list[str]):
        return await self.frontier.async_recordLinks(
            doc_search_pb2.PageLinks(
                index_id=task.index_id, url_hash=task.url_hash, outcome="OK", links=links, attempt=task.attempt
            )
        )

    async def _async_embedded(self, task: doc_search_pb2.FetchTask):
        """The page's chunk batch reaching embed; the same dispatch is the same delivery, so the same message id."""

        return await self.embedder.async_embedBatch(
            doc_search_pb2.ChunkBatch(
                index_id=task.index_id,
                url_hash=task.url_hash,
                url=task.url,
                chunks_ref=f"synthetic-chunks/{task.index_id}/{task.url_hash}",
                attempt=task.attempt,
            ),
            messageId=f"chunks-{task.index_id}-{task.url_hash}-{task.attempt}",
        )

    async def _async_crawl(
        self,
        indexIds: list[uuid.UUID],
        *,
        links: Callable[[str], list[str]] = _treeLinks,
        hosts: Optional[list[str]] = None,
    ) -> list[doc_search_pb2.FetchTask]:
        """Seed every index and play fetch, extract and embed for each task until none is left.

        A task is delivered once per dispatch, as the output slot keyed on its
        dispatch delivers it, however often frontier re-emits it. After every
        step, no host has more than four fetches in flight.
        """

        pending: list[doc_search_pb2.FetchTask] = []
        delivered: set[str] = set()

        def deliver(dispatches) -> None:
            for dispatch in dispatches:
                root = fetchTaskRoot(dispatch.task, dispatch.attempt)
                if root not in delivered:
                    delivered.add(root)
                    pending.append(dispatch.task)

        for indexId in indexIds:
            deliver((await self.frontier.async_seed(doc_search_pb2.CrawlSeed(index_id=str(indexId))))[1])
        fetched: list[doc_search_pb2.FetchTask] = []
        while pending:
            task = pending.pop(0)
            fetched.append(task)
            deliver((await self._async_fetched(task))[1])
            deliver((await self._async_extracted(task, links(task.url)))[1])
            await self._async_embedded(task)
            for host in hosts or []:
                self.assertLessEqual(await self._async_inFlight(host), 4)
        return fetched


class IndexToolTest(_CrawlProgressTestBase):
    async def test_aRepeatedDeliveryReturnsTheSameIndex(self) -> None:
        host = _newHost()
        validated = validateRequest(
            doc_search_pb2.IndexRequest(start_url=_pageUrl(host, 1)), defaultMaxDepth=2, defaultMaxPages=500
        )
        requestKey = _deliveryId()
        first = await async_createIndex(self.sessionMaker, validated, requestKey=requestKey)
        again = await async_createIndex(self.sessionMaker, validated, requestKey=requestKey)
        other = await async_createIndex(self.sessionMaker, validated, requestKey=_deliveryId())

        self.assertEqual(first, (first[0], True))
        self.assertEqual(again, (first[0], False))
        self.assertTrue(other[1])
        self.assertNotEqual(other[0], first[0])
        async with self.sessionMaker() as session:
            rows = (
                await session.execute(select(TabIndexes).where(TabIndexes.request_key == requestKey))
            ).scalars().all()
        self.assertEqual(len(rows), 1)
        row = rows[0]
        self.assertEqual(
            (row.start_url, row.scope_host, row.scope_path_prefix, row.max_depth, row.max_pages, row.state),
            (_pageUrl(host, 1), host, "/docs/p/", 2, 500, "CRAWLING"),
        )
        self.assertEqual((row.discovered_count, row.published_version), (0, 0))

    async def test_limitsMayLowerTheDefaultsButNeverRaiseThem(self) -> None:
        start = "https://docs.example.com/guide/intro.html"

        def validate(request: doc_search_pb2.IndexRequest):
            return validateRequest(request, defaultMaxDepth=2, defaultMaxPages=500)

        defaults = validate(doc_search_pb2.IndexRequest(start_url=start))
        self.assertEqual((defaults.maxDepth, defaults.maxPages), (2, 500))
        lowered = validate(doc_search_pb2.IndexRequest(start_url=start, max_depth=1, max_pages=9))
        self.assertEqual((lowered.maxDepth, lowered.maxPages), (1, 9))
        refusals = {
            "max_depth 3 is outside 0..2": doc_search_pb2.IndexRequest(start_url=start, max_depth=3),
            "max_pages 501 is outside 0..500": doc_search_pb2.IndexRequest(start_url=start, max_pages=501),
            "max_depth -1 is outside 0..2": doc_search_pb2.IndexRequest(start_url=start, max_depth=-1),
            "must be an http or https URL": doc_search_pb2.IndexRequest(start_url="ftp://docs.example.com/a"),
        }
        for message, request in refusals.items():
            with self.subTest(message=message):
                with self.assertRaisesRegex(ValueError, re.escape(message)):
                    validate(request)
        for startUrl in ("", "docs.example.com/guide", "https:///guide"):
            with self.subTest(startUrl=startUrl):
                with self.assertRaisesRegex(ValueError, "must be an http or https URL with a host"):
                    validate(doc_search_pb2.IndexRequest(start_url=startUrl))

    async def test_aStartUrlMustNameAHost(self) -> None:
        for startUrl in ("http://[::1]:8080/docs/a", "http://10.0.0.5:8500/x", "https://169.254.169.254/docs/"):
            with self.subTest(startUrl=startUrl):
                with self.assertRaisesRegex(ValueError, "must name a host, not an IP address"):
                    validateRequest(doc_search_pb2.IndexRequest(start_url=startUrl), defaultMaxDepth=2, defaultMaxPages=500)

    async def test_aStartUrlOver2048BytesIsRefused(self) -> None:
        prefix = "https://docs.example.com/"
        fits = prefix + "a" * (index_tool_operator.MAX_START_URL_BYTES - len(prefix))
        validateRequest(doc_search_pb2.IndexRequest(start_url=fits), defaultMaxDepth=2, defaultMaxPages=500)
        with self.assertRaisesRegex(ValueError, "longer than 2048 bytes"):
            validateRequest(doc_search_pb2.IndexRequest(start_url=fits + "a"), defaultMaxDepth=2, defaultMaxPages=500)


class FrontierTest(_CrawlProgressTestBase):
    async def test_aCrawlReachesExactlyTheTreeWithinTheDepthAndIsDone(self) -> None:
        host = _newHost()
        indexId = await self._async_index(_pageUrl(host, 1))

        fetched = await self._async_crawl([indexId], hosts=[host])

        expected = [_pageUrl(host, number) for number in range(1, 8)]
        self.assertCountEqual([task.url for task in fetched], expected)
        self.assertEqual(sorted(task.depth for task in fetched), [0, 1, 1, 2, 2, 2, 2])
        self.assertTrue(all(task.index_id == str(indexId) for task in fetched))
        urls = await self._async_urls(indexId)
        self.assertEqual(sorted(urls), sorted(expected))
        self.assertEqual({row.state for row in urls.values()}, {"EMBEDDED"})
        self.assertEqual({row.attempts for row in urls.values()}, {1})
        index = await self._async_indexRow(indexId)
        self.assertEqual((index.state, index.discovered_count, index.published_version), ("DONE", 7, 7))

    async def test_thePageLimitCapsDiscovery(self) -> None:
        host = _newHost()
        indexId = await self._async_index(_pageUrl(host, 1), maxPages=5)

        fetched = await self._async_crawl([indexId])

        self.assertEqual(len(fetched), 5)
        self.assertEqual(len(await self._async_urls(indexId)), 5)
        index = await self._async_indexRow(indexId)
        self.assertEqual((index.state, index.discovered_count), ("DONE", 5))

    async def test_onlyLinksInScopeBecomeUrlsAndEachUrlOnce(self) -> None:
        host = _newHost()
        start = f"https://{host}/guide/index.html"
        indexId = await self._async_index(start, maxDepth=1)
        pageLinks = [
            "a.html",
            "./a.html#section",
            f"https://{host.upper()}:443/guide/b.html",
            "index.html",
            "../blog/post.html",
            f"https://other-{host}/guide/c.html",
            f"https://{host}/guidebook.html",
            "mailto:docs@example.com",
        ]

        fetched = await self._async_crawl([indexId], links=lambda url: pageLinks if url == start else [])

        expected = [start, f"https://{host}/guide/a.html", f"https://{host}/guide/b.html"]
        self.assertCountEqual([task.url for task in fetched], expected)
        self.assertCountEqual(await self._async_urls(indexId), expected)
        self.assertEqual((await self._async_indexRow(indexId)).discovered_count, 3)

    async def test_aSitemapsInScopeUrlsAreEnqueuedAsLinksOfTheStartPage(self) -> None:
        # A single-page app: the start page has no links; its sitemap lists the pages.
        host = _newHost()
        start = f"https://{host}/whitepapers/"
        papers = [f"https://{host}/whitepapers/{name}.pdf" for name in ("actgraph", "opnet")]
        self.robotsSite.files[(host, "/sitemap.xml")] = _urlset(
            *papers,
            start,
            f"https://{host.upper()}/whitepapers/actgraph.pdf#page=2",
            f"https://{host}/blog/post",
            f"https://other-{host}/whitepapers/c.pdf",
            "not a url",
        )
        indexId = await self._async_index(start, maxDepth=1)

        fetched = await self._async_crawl([indexId], links=lambda url: [])

        self.assertCountEqual([task.url for task in fetched], [start, *papers])
        urls = await self._async_urls(indexId)
        self.assertEqual({url: row.depth for url, row in urls.items()}, {start: 0, papers[0]: 1, papers[1]: 1})
        index = await self._async_indexRow(indexId)
        self.assertEqual((index.state, index.discovered_count), ("DONE", 3))

    async def _async_startExtracted(self, indexId: uuid.UUID, links: Optional[list[str]] = None):
        """Seed the index, then report its start page fetched and extracted (the sitemap read's trigger)."""

        seeded, _ = await self.frontier.async_seed(doc_search_pb2.CrawlSeed(index_id=str(indexId)))
        start = seeded.tasks[0]
        await self._async_fetched(start)
        step, _ = await self._async_extracted(start, links or [])
        return start, step

    async def test_theSitemapIsReadOnceOnTheStartPagesFirstOutcomeNotAtSeed(self) -> None:
        host = _newHost()
        start = _pageUrl(host, 1)
        self.robotsSite.files[(host, "/sitemap.xml")] = _urlset(_pageUrl(host, 2), _pageUrl(host, 3))
        indexId = await self._async_index(start, maxDepth=1)

        seeded, _ = await self.frontier.async_seed(doc_search_pb2.CrawlSeed(index_id=str(indexId)))
        self.assertNotIn((host, "/sitemap.xml"), self.robotsSite.requests)
        await self._async_fetched(seeded.tasks[0])
        first, _ = await self._async_extracted(seeded.tasks[0], [])
        # A redelivered links message of the extracted start page reads no sitemap again.
        again, _ = await self._async_extracted(seeded.tasks[0], [])

        self.assertTrue(first.changed)
        self.assertFalse(again.changed)
        self.assertEqual(self.robotsSite.requests.count((host, "/sitemap.xml")), 1)
        self.assertCountEqual(await self._async_urls(indexId), [_pageUrl(host, number) for number in (1, 2, 3)])
        self.assertEqual({row.depth for url, row in (await self._async_urls(indexId)).items() if url != start}, {1})
        self.assertEqual((await self._async_indexRow(indexId)).discovered_count, 3)

    async def test_aStaleOutcomeOfTheStartPageReadsNoSitemap(self) -> None:
        host = _newHost()
        start = _pageUrl(host, 1)
        self.robotsSite.files[(host, "/sitemap.xml")] = _urlset(_pageUrl(host, 2))
        indexId = await self._async_index(start, maxDepth=1)
        seeded, _ = await self.frontier.async_seed(doc_search_pb2.CrawlSeed(index_id=str(indexId)))
        first = seeded.tasks[0]
        # The first dispatch is reclaimed and the start page dispatched again, as attempt 2.
        await self._async_age(indexId, seconds=601)
        again = [task for task in [d.task for d in await self.frontier.async_sweep()] if task.index_id == str(indexId)]
        self.assertEqual([(task.url, task.attempt) for task in again], [(start, 2)])

        # The reclaimed dispatch's late links arrive while attempt 2 is in flight.
        stale, _ = await self._async_extracted(first, [])

        self.assertFalse(stale.changed)
        self.assertNotIn((host, "/sitemap.xml"), self.robotsSite.requests)
        await self._async_fetched(again[0])
        await self._async_extracted(again[0], [])
        self.assertEqual(self.robotsSite.requests.count((host, "/sitemap.xml")), 1)
        self.assertIn(_pageUrl(host, 2), await self._async_urls(indexId))

    async def test_robotsTxtSitemapLinesArePreferredToSitemapXml(self) -> None:
        host = _newHost()
        start = f"https://{host}/docs/"
        self.robotsSite.bodies[host] = f"User-agent: *\nDisallow: /docs/private/\nSitemap: https://{host}/maps/docs.xml\n"
        self.robotsSite.files[(host, "/maps/docs.xml")] = _urlset(f"https://{host}/docs/a", f"https://{host}/docs/private/b")
        self.robotsSite.files[(host, "/sitemap.xml")] = _urlset(f"https://{host}/docs/not-listed-by-robots")
        indexId = await self._async_index(start, maxDepth=1)

        await self._async_startExtracted(indexId)

        urls = await self._async_urls(indexId)
        self.assertEqual(
            {url: row.state for url, row in urls.items()},
            {start: "EXTRACTED", f"https://{host}/docs/a": "FETCHING", f"https://{host}/docs/private/b": "SKIPPED"},
        )
        self.assertNotIn((host, "/sitemap.xml"), self.robotsSite.requests)

    async def test_aMissingSitemapAddsNothing(self) -> None:
        host = _newHost()
        start = _pageUrl(host, 1)
        indexId = await self._async_index(start, maxDepth=1)

        _, step = await self._async_startExtracted(indexId)

        self.assertTrue(step.changed)
        self.assertIn((host, "/sitemap.xml"), self.robotsSite.requests)
        self.assertEqual(list(await self._async_urls(indexId)), [start])

    async def test_noSitemapIsReadWithoutDepthToFollow(self) -> None:
        host = _newHost()
        start = _pageUrl(host, 1)
        self.robotsSite.files[(host, "/sitemap.xml")] = _urlset(_pageUrl(host, 2))
        indexId = await self._async_index(start)
        async with self.sessionMaker() as session, session.begin():
            await session.execute(update(TabIndexes).where(TabIndexes.index_id == indexId).values(max_depth=0))

        await self._async_startExtracted(indexId)

        self.assertEqual(list(await self._async_urls(indexId)), [start])
        self.assertNotIn((host, "/sitemap.xml"), self.robotsSite.requests)

    async def test_aSitemapRespectsThePageLimit(self) -> None:
        host = _newHost()
        start = _pageUrl(host, 1)
        self.robotsSite.files[(host, "/sitemap.xml")] = _urlset(*(_pageUrl(host, number) for number in range(2, 20)))
        indexId = await self._async_index(start, maxDepth=1, maxPages=4)

        await self._async_startExtracted(indexId)

        urls = await self._async_urls(indexId)
        self.assertCountEqual(urls, [_pageUrl(host, number) for number in range(1, 5)])
        self.assertEqual((await self._async_indexRow(indexId)).discovered_count, 4)

    async def _async_redirected(self, task: doc_search_pb2.FetchTask, target: str):
        """fetch reports the page's redirect, and extract hands its target over as the page's one link."""

        await self.frontier.async_recordFetch(
            doc_search_pb2.FetchResult(
                index_id=task.index_id,
                url_hash=task.url_hash,
                outcome="REDIRECT",
                redirect_url=target,
                depth=task.depth,
                attempt=task.attempt,
            )
        )
        return await self.frontier.async_recordLinks(
            doc_search_pb2.PageLinks(
                index_id=task.index_id,
                url_hash=task.url_hash,
                depth=task.depth,
                outcome="REDIRECT",
                links=[target],
                attempt=task.attempt,
            )
        )

    async def test_aRedirectsInScopeTargetIsFetchedAsItsOwnPageAtTheSameDepth(self) -> None:
        host = _newHost()
        start, target = _pageUrl(host, 1), _pageUrl(host, 9)
        indexId = await self._async_index(start, maxDepth=1)
        seeded, _ = await self.frontier.async_seed(doc_search_pb2.CrawlSeed(index_id=str(indexId)))

        step, _ = await self._async_redirected(seeded.tasks[0], target)

        self.assertEqual([(task.url, task.depth) for task in step.tasks], [(target, 0)])
        urls = await self._async_urls(indexId)
        self.assertEqual((urls[start].state, urls[start].skip_reason), ("SKIPPED", "redirect"))
        self.assertEqual((await self._async_indexRow(indexId)).discovered_count, 1)
        await self._async_fetched(step.tasks[0])
        await self._async_extracted(step.tasks[0], [])
        await self._async_embedded(step.tasks[0])
        index = await self._async_indexRow(indexId)
        self.assertEqual((index.state, index.discovered_count), ("DONE", 1))

    async def test_aRedirectOutOfScopeOrDisallowedIsNotFetched(self) -> None:
        # A page below the start page redirects (the start page's own redirect rebases the scope instead).
        for target, robots, expected in (
            # Out of the start URL's path prefix; on another host; in scope but disallowed by robots.txt.
            ("https://{host}/admin", None, {}),
            ("https://other-{host}/docs/p/9", None, {}),
            ("https://{host}/docs/p/9", "User-agent: *\nDisallow: /docs/p/9\n", {"/docs/p/9": ("SKIPPED", "robots.txt")}),
        ):
            with self.subTest(target=target):
                host = _newHost()
                if robots is not None:
                    self.robotsSite.bodies[host] = robots
                start, page = _pageUrl(host, 1), _pageUrl(host, 2)
                indexId = await self._async_index(start, maxDepth=1)
                seeded, _ = await self.frontier.async_seed(doc_search_pb2.CrawlSeed(index_id=str(indexId)))
                await self._async_fetched(seeded.tasks[0])
                linked, _ = await self._async_extracted(seeded.tasks[0], [page])
                await self._async_embedded(seeded.tasks[0])

                step, _ = await self._async_redirected(linked.tasks[0], target.format(host=host))

                self.assertEqual(step.tasks, [])
                urls = await self._async_urls(indexId)
                others = {
                    url.split(host, 1)[1]: (row.state, row.skip_reason)
                    for url, row in urls.items()
                    if url not in (start, page)
                }
                self.assertEqual(others, expected)
                self.assertEqual((urls[page].state, urls[page].skip_reason), ("SKIPPED", "redirect"))
                index = await self._async_indexRow(indexId)
                self.assertEqual((index.state, index.discovered_count, index.scope_path_prefix), ("DONE", 1, "/docs/p/"))

    async def test_anEndlessRedirectChainStopsAtThePageLimit(self) -> None:
        # `?n=k` redirects to `?n=k+1` forever: every target is a new URL, so only the page limit stops it.
        host = _newHost()
        start = f"https://{host}/docs/chain?n=0"
        indexId = await self._async_index(start, maxDepth=1, maxPages=5)
        seeded, _ = await self.frontier.async_seed(doc_search_pb2.CrawlSeed(index_id=str(indexId)))
        pending = list(seeded.tasks)
        redirects = 0
        while pending and redirects < 50:
            task = pending.pop(0)
            number = int(task.url.rsplit("=", 1)[1])
            step, _ = await self._async_redirected(task, f"https://{host}/docs/chain?n={number + 1}")
            redirects += 1
            pending.extend(step.tasks)

        self.assertEqual(pending, [])
        urls = await self._async_urls(indexId)
        # The start chain's first five hops rebase and are not counted; the next five use up the page limit.
        self.assertEqual(len(urls), MAX_START_REDIRECTS + 5)
        self.assertEqual({(row.state, row.skip_reason) for row in urls.values()}, {("SKIPPED", "redirect")})
        index = await self._async_indexRow(indexId)
        self.assertEqual((index.state, index.discovered_count), ("DONE", 0))

    async def _async_crawlFrom(self, task: doc_search_pb2.FetchTask, links: dict[str, list[str]]) -> list[str]:
        """Play fetch, extract and embed from `task` on: each page's links are `links[url]`; the URLs fetched."""

        pending, fetched = [task], []
        while pending:
            current = pending.pop(0)
            fetched.append(current.url)
            await self._async_fetched(current)
            step, _ = await self._async_extracted(current, links.get(current.url, []))
            pending.extend(step.tasks)
            await self._async_embedded(current)
        return fetched

    async def test_aStartPageRedirectedToAnotherHostRebasesTheScope(self) -> None:
        host = _newHost()
        start, target = f"https://{host}/", f"https://www.{host}/docs/"
        indexId = await self._async_index(start, maxDepth=1)
        seeded, _ = await self.frontier.async_seed(doc_search_pb2.CrawlSeed(index_id=str(indexId)))

        step, _ = await self._async_redirected(seeded.tasks[0], target)

        self.assertEqual([(task.url, task.depth) for task in step.tasks], [(target, 0)])
        index = await self._async_indexRow(indexId)
        self.assertEqual((index.scope_host, index.scope_path_prefix), (f"www.{host}", "/docs/"))
        fetched = await self._async_crawlFrom(
            step.tasks[0], {target: ["a.html", f"https://{host}/b.html", f"https://www.{host}/blog/c.html"]}
        )
        self.assertEqual(fetched, [target, f"https://www.{host}/docs/a.html"])
        index = await self._async_indexRow(indexId)
        self.assertEqual((index.state, index.discovered_count), ("DONE", 2))
        [status] = await async_readStatuses(self.sessionMaker, str(indexId))
        self.assertEqual(status.detail, f"start URL redirected to {target}")

    async def test_aTwoHopStartChainCrawlsItsFinalTarget(self) -> None:
        host = _newHost()
        start, secure, final = f"http://{host}/", f"https://{host}/", f"https://www.{host}/docs/"
        indexId = await self._async_index(start, maxDepth=1)
        seeded, _ = await self.frontier.async_seed(doc_search_pb2.CrawlSeed(index_id=str(indexId)))

        hop, _ = await self._async_redirected(seeded.tasks[0], secure)
        self.assertEqual([task.url for task in hop.tasks], [secure])
        last, _ = await self._async_redirected(hop.tasks[0], final)
        self.assertEqual([(task.url, task.depth) for task in last.tasks], [(final, 0)])
        fetched = await self._async_crawlFrom(last.tasks[0], {final: ["guide.html"]})

        self.assertEqual(fetched, [final, f"https://www.{host}/docs/guide.html"])
        index = await self._async_indexRow(indexId)
        self.assertEqual((index.scope_host, index.scope_path_prefix, index.state), (f"www.{host}", "/docs/", "DONE"))
        self.assertEqual(index.discovered_count, 2)
        [status] = await async_readStatuses(self.sessionMaker, str(indexId))
        # The detail names where the start chain ended, not its first hop.
        self.assertEqual(status.detail, f"start URL redirected to {final}")

    async def test_aStartChainPastFiveHopsEnds(self) -> None:
        hosts = [_newHost() for _ in range(7)]
        indexId = await self._async_index(f"https://{hosts[0]}/", maxDepth=1)
        seeded, _ = await self.frontier.async_seed(doc_search_pb2.CrawlSeed(index_id=str(indexId)))
        task = seeded.tasks[0]
        for hop in range(1, 6):
            step, _ = await self._async_redirected(task, f"https://{hosts[hop]}/")
            self.assertEqual([next.url for next in step.tasks], [f"https://{hosts[hop]}/"], hop)
            task = step.tasks[0]

        # The sixth redirect is an ordinary one: its target is off the rebased host and dropped.
        last, _ = await self._async_redirected(task, f"https://{hosts[6]}/")

        self.assertEqual(last.tasks, [])
        index = await self._async_indexRow(indexId)
        self.assertEqual((index.scope_host, index.state), (hosts[5], "DONE"))
        [status] = await async_readStatuses(self.sessionMaker, str(indexId))
        self.assertEqual(status.detail, f"start URL redirected to https://{hosts[5]}/")

    async def test_aRedirectedStartIsCrawledEvenWithAPageLimitOfOne(self) -> None:
        host = _newHost()
        start, target = f"https://{host}/", f"https://www.{host}/"
        indexId = await self._async_index(start, maxDepth=1, maxPages=1)
        seeded, _ = await self.frontier.async_seed(doc_search_pb2.CrawlSeed(index_id=str(indexId)))

        step, _ = await self._async_redirected(seeded.tasks[0], target)
        fetched = await self._async_crawlFrom(step.tasks[0], {target: ["a.html"]})

        self.assertEqual(fetched, [target])
        self.assertEqual((await self._async_urls(indexId))[target].state, "EMBEDDED")
        index = await self._async_indexRow(indexId)
        self.assertEqual((index.state, index.discovered_count), ("DONE", 1))

    async def test_aRebasedStartReadsTheSitemapInItsNewScope(self) -> None:
        host = _newHost()
        start, stable = f"https://{host}/docs/latest/", f"https://{host}/docs/stable/"
        self.robotsSite.files[(host, "/sitemap.xml")] = _urlset(
            f"https://{host}/docs/latest/a.html", f"https://{host}/docs/stable/b.html", stable
        )
        indexId = await self._async_index(start, maxDepth=1)
        seeded, _ = await self.frontier.async_seed(doc_search_pb2.CrawlSeed(index_id=str(indexId)))
        step, _ = await self._async_redirected(seeded.tasks[0], stable)

        fetched = await self._async_crawlFrom(step.tasks[0], {})

        self.assertEqual(fetched, [stable, f"https://{host}/docs/stable/b.html"])
        urls = await self._async_urls(indexId)
        self.assertNotIn(f"https://{host}/docs/latest/a.html", urls)
        # The target stayed the start (depth 0) though the sitemap lists it.
        self.assertEqual(urls[stable].depth, 0)
        self.assertEqual((await self._async_indexRow(indexId)).state, "DONE")

    async def test_aStartRedirectedToAnotherHostReadsThatHostsSitemap(self) -> None:
        host = _newHost()
        start, target = f"https://{host}/", f"https://www.{host}/docs/"
        self.robotsSite.files[(host, "/sitemap.xml")] = _urlset(f"https://{host}/old.html")
        self.robotsSite.files[(f"www.{host}", "/sitemap.xml")] = _urlset(f"https://www.{host}/docs/app.html")
        indexId = await self._async_index(start, maxDepth=1)
        seeded, _ = await self.frontier.async_seed(doc_search_pb2.CrawlSeed(index_id=str(indexId)))
        step, _ = await self._async_redirected(seeded.tasks[0], target)

        fetched = await self._async_crawlFrom(step.tasks[0], {})

        self.assertEqual(fetched, [target, f"https://www.{host}/docs/app.html"])
        self.assertNotIn((host, "/sitemap.xml"), self.robotsSite.requests)

    async def test_aLongRedirectDetailIsTrimmedToFitTheStatus(self) -> None:
        host = _newHost()
        start, target = f"https://{host}/", f"https://www.{host}/login?{'q' * 1500}"
        indexId = await self._async_index(start, maxDepth=1)
        seeded, _ = await self.frontier.async_seed(doc_search_pb2.CrawlSeed(index_id=str(indexId)))
        await self._async_redirected(seeded.tasks[0], target)

        [full] = await async_readStatuses(self.sessionMaker, str(indexId))
        [fitted] = await async_readStatuses(self.sessionMaker, str(indexId), maxBytes=600)

        self.assertEqual(full.detail, f"start URL redirected to {target}")
        self.assertLessEqual(doc_search_pb2.StatusResponse(indexes=[fitted]).ByteSize(), 600)
        self.assertTrue(full.detail.startswith(fitted.detail) and fitted.detail)
        self.assertEqual(fitted.start_url, start)

    async def test_aStartPageRedirectedWithinItsDirectoryCrawlsTheTarget(self) -> None:
        host = _newHost()
        start, stable = f"https://{host}/docs/latest/", f"https://{host}/docs/stable/"
        indexId = await self._async_index(start, maxDepth=1)
        seeded, _ = await self.frontier.async_seed(doc_search_pb2.CrawlSeed(index_id=str(indexId)))
        step, _ = await self._async_redirected(seeded.tasks[0], stable)

        fetched = await self._async_crawlFrom(
            step.tasks[0], {stable: ["guide.html", f"https://{host}/docs/latest/old.html"]}
        )

        self.assertEqual(fetched, [stable, f"https://{host}/docs/stable/guide.html"])
        self.assertEqual((await self._async_indexRow(indexId)).state, "DONE")

    async def test_aRedirectLoopEndsAtTheFirstKnownUrl(self) -> None:
        host = _newHost()
        first, second = _pageUrl(host, 1), _pageUrl(host, 2)
        indexId = await self._async_index(first, maxDepth=1)
        seeded, _ = await self.frontier.async_seed(doc_search_pb2.CrawlSeed(index_id=str(indexId)))

        step, _ = await self._async_redirected(seeded.tasks[0], second)
        self.assertEqual([task.url for task in step.tasks], [second])
        step, _ = await self._async_redirected(step.tasks[0], f"https://{host}/docs/p/1")

        self.assertEqual(step.tasks, [])
        urls = await self._async_urls(indexId)
        self.assertEqual({url: row.skip_reason for url, row in urls.items()}, {first: "redirect", second: "redirect"})
        self.assertEqual((await self._async_indexRow(indexId)).state, "DONE")

    async def test_linksPastTheDepthLimitAreNotFollowed(self) -> None:
        host = _newHost()
        indexId = await self._async_index(_pageUrl(host, 1), maxDepth=1)

        fetched = await self._async_crawl([indexId])

        self.assertCountEqual([task.url for task in fetched], [_pageUrl(host, number) for number in (1, 2, 3)])
        self.assertEqual((await self._async_indexRow(indexId)).state, "DONE")

    async def test_aHostHasAtMostFourFetchesInFlightAcrossItsIndexes(self) -> None:
        host = _newHost()
        start = f"https://{host}/docs/index.html"
        first = await self._async_index(start, maxDepth=1)
        second = await self._async_index(start, maxDepth=1)
        manyLinks = [f"page-{number}.html" for number in range(10)]

        seeded, _ = await self.frontier.async_seed(doc_search_pb2.CrawlSeed(index_id=str(first)))
        startTask = seeded.tasks[0]
        await self._async_fetched(startTask)
        step, _ = await self._async_extracted(startTask, manyLinks)
        await self._async_embedded(startTask)
        self.assertEqual(len(step.tasks), 4)
        self.assertEqual(await self._async_inFlight(host), 4)
        # The other index on the same host gets no slot while the first holds all four.
        other, _ = await self.frontier.async_seed(doc_search_pb2.CrawlSeed(index_id=str(second)))
        self.assertEqual(other.tasks, [])
        urls = await self._async_urls(first)
        self.assertEqual(sum(1 for row in urls.values() if row.state == "QUEUED"), 6)
        # An outcome frees one slot, which goes to the oldest queued URL: the second index waits behind the first.
        freed, _ = await self._async_fetched(step.tasks[0], outcome="FAILED")
        self.assertEqual(len(freed.tasks), 1)
        self.assertEqual(freed.tasks[0].index_id, str(first))
        self.assertEqual(await self._async_inFlight(host), 4)

        await self._async_crawl([first, second], links=lambda url: manyLinks if url == start else [], hosts=[host])
        for indexId in (first, second):
            with self.subTest(indexId=indexId):
                self.assertEqual((await self._async_indexRow(indexId)).state, "DONE")
        self.assertEqual(await self._async_inFlight(host), 0)

    async def test_robotsTxtDisallowedUrlsAreSkippedAndNotCounted(self) -> None:
        host = _newHost()
        self.robotsSite.bodies[host] = "User-agent: *\nDisallow: /docs/p/3\n"
        indexId = await self._async_index(_pageUrl(host, 1))

        fetched = await self._async_crawl([indexId])

        self.assertCountEqual([task.url for task in fetched], [_pageUrl(host, number) for number in (1, 2, 4, 5)])
        urls = await self._async_urls(indexId)
        skipped = urls[_pageUrl(host, 3)]
        self.assertEqual((skipped.state, skipped.skip_reason, skipped.attempts), ("SKIPPED", "robots.txt", 0))
        index = await self._async_indexRow(indexId)
        self.assertEqual((index.state, index.discovered_count, index.published_version), ("DONE", 4, 4))

    async def test_robotsTxtSkippedLinksCountTowardThePageLimit(self) -> None:
        host = _newHost()
        self.robotsSite.bodies[host] = "User-agent: *\nDisallow: /docs/blocked-\n"
        start = f"https://{host}/docs/index.html"
        indexId = await self._async_index(start, maxDepth=1, maxPages=5)
        blocked = [f"blocked-{number}.html" for number in range(40)]

        await self._async_crawl([indexId], links=lambda url: blocked + ["open.html"] if url == start else [])

        urls = await self._async_urls(indexId)
        self.assertEqual(len(urls), 5)
        self.assertEqual(sum(1 for row in urls.values() if row.skip_reason == "robots.txt"), 4)
        self.assertEqual((await self._async_indexRow(indexId)).discovered_count, 1)

    async def test_anUnreachableRobotsTxtRetriesTheSeedThenSkipsTheStartUrl(self) -> None:
        host = _newHost()
        self.robotsSite.unavailable.add(host)
        indexId = await self._async_index(_pageUrl(host, 1))
        seed = doc_search_pb2.CrawlSeed(index_id=str(indexId))

        for attempt in (1, 2):
            with self.subTest(attempt=attempt):
                with self.assertRaises(RobotsTxtUnreachableError):
                    await self.frontier.async_seed(seed, deliveryAttempt=attempt)
                self.assertEqual(await self._async_urls(indexId), {})
                self.assertEqual((await self._async_indexRow(indexId)).state, "CRAWLING")
        step, _ = await self.frontier.async_seed(seed, deliveryAttempt=3)

        self.assertEqual((step.changed, step.tasks, step.detail), (True, [], "DONE"))
        row = (await self._async_urls(indexId))[_pageUrl(host, 1)]
        self.assertEqual((row.state, row.skip_reason), ("SKIPPED", "robots.txt unreachable"))

    async def test_aRetriedSeedCrawlsOnceRobotsTxtIsReachableAgain(self) -> None:
        host = _newHost()
        self.robotsSite.unavailable.add(host)
        indexId = await self._async_index(_pageUrl(host, 1))
        seed = doc_search_pb2.CrawlSeed(index_id=str(indexId))
        with self.assertRaises(RobotsTxtUnreachableError):
            await self.frontier.async_seed(seed, deliveryAttempt=1)

        self.robotsSite.unavailable.discard(host)
        step, _ = await self.frontier.async_seed(seed, deliveryAttempt=2)

        self.assertEqual([task.url for task in step.tasks], [_pageUrl(host, 1)])
        self.assertEqual((await self._async_urls(indexId))[_pageUrl(host, 1)].state, "FETCHING")

    async def test_anUnreachableRobotsTxtRetriesThePagesLinksThenSkipsThem(self) -> None:
        host = _newHost()
        indexId = await self._async_index(_pageUrl(host, 1), maxDepth=1)
        seeded, _ = await self.frontier.async_seed(doc_search_pb2.CrawlSeed(index_id=str(indexId)))
        start = seeded.tasks[0]
        await self._async_fetched(start)
        # robots.txt was read for the seed (cached a day); a new robots instance sees the outage.
        client = httpx.AsyncClient(transport=httpx.MockTransport(self.robotsSite.handle))
        self.addAsyncCleanup(client.aclose)
        frontier = Frontier(self.sessionMaker, robots=RobotsTxt(client=client, resolver=_publicResolver))
        self.robotsSite.unavailable.add(host)
        links = doc_search_pb2.PageLinks(
            index_id=start.index_id,
            url_hash=start.url_hash,
            outcome="OK",
            links=_treeLinks(start.url),
            attempt=start.attempt,
        )

        with self.assertRaises(RobotsTxtUnreachableError):
            await frontier.async_recordLinks(links, deliveryAttempt=2)
        self.assertEqual((await self._async_urls(indexId))[_pageUrl(host, 1)].state, "FETCHING")
        step, _ = await frontier.async_recordLinks(links, deliveryAttempt=3)

        self.assertTrue(step.changed)
        self.assertEqual(step.tasks, [])
        urls = await self._async_urls(indexId)
        self.assertEqual(
            {url: (row.state, row.skip_reason) for url, row in urls.items() if row.depth == 1},
            {
                _pageUrl(host, 2): ("SKIPPED", "robots.txt unreachable"),
                _pageUrl(host, 3): ("SKIPPED", "robots.txt unreachable"),
            },
        )
        self.assertEqual((await self._async_indexRow(indexId)).discovered_count, 1)

    async def _async_age(self, indexId: uuid.UUID, *, seconds: int) -> None:
        """Move the last update of the index's rows waiting on another operator `seconds` into the past."""

        async with self.sessionMaker() as session, session.begin():
            await session.execute(
                update(TabUrls)
                .where(TabUrls.index_id == indexId, TabUrls.state.in_(("FETCHING", "EXTRACTED")))
                .values(updated_at=func.now() - datetime.timedelta(seconds=seconds))
            )

    async def test_overdueFetchesGiveTheirSlotsBack(self) -> None:
        host = _newHost()
        start = f"https://{host}/docs/index.html"
        stuck = await self._async_index(start, maxDepth=1)
        seeded, _ = await self.frontier.async_seed(doc_search_pb2.CrawlSeed(index_id=str(stuck)))
        await self._async_fetched(seeded.tasks[0])
        step, _ = await self._async_extracted(seeded.tasks[0], [f"page-{number}.html" for number in range(4)])
        self.assertEqual(len(step.tasks), 4)
        await self._async_embedded(seeded.tasks[0])
        stuckUrls = [task.url for task in step.tasks]
        # The job that dispatched them is gone; their outcomes never arrive.
        await self._async_age(stuck, seconds=601)

        freshStart = f"https://{host}/docs/other.html"
        fresh = await self._async_index(freshStart, maxDepth=0)
        seededFresh, dispatches = await self.frontier.async_seed(doc_search_pb2.CrawlSeed(index_id=str(fresh)))

        # A new seed on the host dispatches: the four overdue fetches go again, oldest first, as attempt 2.
        self.assertCountEqual([task.url for task in seededFresh.tasks], stuckUrls)
        self.assertEqual({dispatch.attempt for dispatch in dispatches}, {2})
        self.assertEqual(await self._async_inFlight(host), 4)
        self.assertEqual((await self._async_urls(fresh))[freshStart].state, "QUEUED")

        await self._async_age(stuck, seconds=601)
        _, dispatches = await self.frontier.async_seed(doc_search_pb2.CrawlSeed(index_id=str(fresh)))
        self.assertEqual({dispatch.attempt for dispatch in dispatches}, {3})
        # The third dispatch times out too: the rows fail and the fresh index's start URL takes a slot.
        await self._async_age(stuck, seconds=601)
        last, _ = await self.frontier.async_seed(doc_search_pb2.CrawlSeed(index_id=str(fresh)))

        self.assertEqual([task.url for task in last.tasks], [freshStart])
        urls = await self._async_urls(stuck)
        self.assertEqual(
            {(urls[url].state, urls[url].skip_reason, urls[url].attempts) for url in stuckUrls},
            {("FAILED", "timed out in FETCHING", 3)},
        )
        self.assertEqual(await self._async_inFlight(host), 1)

    def _sweepingOperator(self) -> "_CapturingFrontierOperator":
        operator = _CapturingFrontierOperator(
            database=self.db.getDatabase(),
            db_user=self.db.getUser(),
            db_target=f"unix://{self.db.getSocketPath()}",
            obey_robots_txt=False,
        )
        # The test's Frontier, on the same database: its holds and robots.txt are the test's.
        operator._frontier = self.frontier
        return operator

    async def test_aSweepLeavesAnUnseededIndexOpenAndItsCrawlRunsToDone(self) -> None:
        host = _newHost()
        start = _pageUrl(host, 1)
        # Created as index_tool creates it; its seed is still on its way.
        indexId = await self._async_index(start, maxDepth=1)
        operator = self._sweepingOperator()

        await operator.async_sweepOnce()

        self.assertEqual((await self._async_indexRow(indexId)).state, "CRAWLING")
        self.assertEqual(await self._async_urls(indexId), {})
        fetched = await self._async_crawl([indexId], links=lambda url: [])
        self.assertEqual([task.url for task in fetched], [start])
        index = await self._async_indexRow(indexId)
        self.assertEqual((index.state, index.discovered_count), ("DONE", 1))
        self.assertEqual((await self._async_urls(indexId))[start].state, "EMBEDDED")

    async def test_overdueWorkIsReclaimedOnATickWithNoNewMessage(self) -> None:
        host = _newHost()
        start = _pageUrl(host, 1)
        indexId = await self._async_index(start, maxDepth=1)
        seeded, _ = await self.frontier.async_seed(doc_search_pb2.CrawlSeed(index_id=str(indexId)))
        operator = self._sweepingOperator()

        async def async_tick() -> list[tuple[str, object, str]]:
            # The module's database holds other tests' crawls too; this test reads its own index's emits.
            operator.emitted.clear()
            await operator.async_sweepOnce()
            return [emit for emit in operator.emitted if emit[1].index_id == str(indexId)]

        # The fetch's outcome never comes, and no other message arrives for the host: the tick
        # re-emits the task in flight on its own dispatch's root.
        self.assertEqual(await async_tick(), [("task", seeded.tasks[0], fetchTaskRoot(seeded.tasks[0], 1))])

        for attempt in (2, 3):
            await self._async_age(indexId, seconds=601)
            emitted = await async_tick()
            # Reclaimed and dispatched again, keyed on the new dispatch.
            self.assertEqual([(task.url, task.attempt) for _, task, _ in emitted], [(start, attempt)])
            self.assertEqual([root for _, _, root in emitted], [fetchTaskRoot(emitted[0][1], attempt)])
            # A repeated tick re-emits the same dispatch on the same root: nothing is sent twice.
            self.assertEqual(await async_tick(), emitted)

        await self._async_age(indexId, seconds=601)
        self.assertEqual(await async_tick(), [])

        row = (await self._async_urls(indexId))[start]
        self.assertEqual((row.state, row.skip_reason, row.attempts), ("FAILED", "timed out in FETCHING", 3))
        self.assertEqual((await self._async_indexRow(indexId)).state, "DONE")

    async def test_overdueFetchedAndExtractedRowsAreReclaimedAndTheIndexIsDone(self) -> None:
        host = _newHost()
        indexId = await self._async_index(_pageUrl(host, 1), maxDepth=1)
        seeded, _ = await self.frontier.async_seed(doc_search_pb2.CrawlSeed(index_id=str(indexId)))
        start = seeded.tasks[0]
        await self._async_fetched(start)
        children, _ = await self._async_extracted(start, _treeLinks(start.url))
        await self._async_embedded(start)
        fetchedOnly, extractedOnly = children.tasks
        # The job restarts: page 2's links and page 3's embed report are lost with its queues.
        await self._async_fetched(fetchedOnly)
        await self._async_fetched(extractedOnly)
        await self._async_extracted(extractedOnly, [])
        urls = await self._async_urls(indexId)
        self.assertEqual(
            (urls[fetchedOnly.url].state, urls[fetchedOnly.url].raw_path is None, urls[extractedOnly.url].state),
            ("FETCHING", False, "EXTRACTED"),
        )
        await self._async_age(indexId, seconds=1801)

        # The new job's seed on the host reclaims both rows and dispatches them again as attempt 2.
        other = await self._async_index(f"https://{host}/docs/other.html", maxDepth=0)
        reseeded, _ = await self.frontier.async_seed(doc_search_pb2.CrawlSeed(index_id=str(other)))

        retried = {task.url: task for task in reseeded.tasks if task.index_id == str(indexId)}
        self.assertEqual(set(retried), {fetchedOnly.url, extractedOnly.url})
        self.assertEqual({task.attempt for task in retried.values()}, {2})
        urls = await self._async_urls(indexId)
        self.assertEqual(
            {(urls[url].state, urls[url].raw_path, urls[url].chunks_path) for url in retried},
            {("FETCHING", None, None)},
        )
        for task in retried.values():
            await self._async_fetched(task)
            await self._async_extracted(task, [])
            await self._async_embedded(task)
        index = await self._async_indexRow(indexId)
        self.assertEqual((index.state, index.discovered_count), ("DONE", 3))
        self.assertEqual({row.state for row in (await self._async_urls(indexId)).values()}, {"EMBEDDED"})

    async def test_anOverdueExtractedRowFailsAtTheAttemptCap(self) -> None:
        host = _newHost()
        indexId = await self._async_index(_pageUrl(host, 1))
        seeded, _ = await self.frontier.async_seed(doc_search_pb2.CrawlSeed(index_id=str(indexId)))
        task = seeded.tasks[0]
        for attempt in (1, 2, 3):
            self.assertEqual(task.attempt, attempt)
            await self._async_fetched(task)
            await self._async_extracted(task, [])
            await self._async_age(indexId, seconds=1801)
            step, _ = await self.frontier.async_seed(doc_search_pb2.CrawlSeed(index_id=str(indexId)))
            task = step.tasks[0] if step.tasks else None

        self.assertIsNone(task)
        self.assertEqual(step.detail, "DONE")
        row = (await self._async_urls(indexId))[_pageUrl(host, 1)]
        self.assertEqual((row.state, row.skip_reason, row.attempts), ("FAILED", "timed out in EXTRACTED", 3))

    async def test_anExtractedRowIsNotReclaimedBeforeTheEmbedTimeout(self) -> None:
        host = _newHost()
        indexId = await self._async_index(_pageUrl(host, 1), maxDepth=1)
        seeded, _ = await self.frontier.async_seed(doc_search_pb2.CrawlSeed(index_id=str(indexId)))
        start = seeded.tasks[0]
        await self._async_fetched(start)
        children, _ = await self._async_extracted(start, _treeLinks(start.url))
        await self._async_embedded(start)
        fetching, extracted = children.tasks
        await self._async_fetched(extracted)
        await self._async_extracted(extracted, [])
        # Past the fetch timeout, short of the embed timeout: embed may still be embedding the page.
        await self._async_age(indexId, seconds=601)

        step, _ = await self.frontier.async_seed(doc_search_pb2.CrawlSeed(index_id=str(indexId)))

        self.assertEqual([(task.url, task.attempt) for task in step.tasks], [(fetching.url, 2)])
        urls = await self._async_urls(indexId)
        self.assertEqual((urls[extracted.url].state, urls[extracted.url].attempts), ("EXTRACTED", 1))

        # Past the embed timeout the extracted row is overdue too, and goes again as attempt 2.
        await self._async_age(indexId, seconds=1801)
        step, _ = await self.frontier.async_seed(doc_search_pb2.CrawlSeed(index_id=str(indexId)))

        retried = {task.url: task.attempt for task in step.tasks}
        self.assertEqual(retried, {fetching.url: 3, extracted.url: 2})
        urls = await self._async_urls(indexId)
        self.assertEqual((urls[extracted.url].state, urls[extracted.url].chunks_path), ("FETCHING", None))

    async def test_aLateResultFromAReclaimedDispatchIsIgnored(self) -> None:
        host = _newHost()
        indexId = await self._async_index(_pageUrl(host, 1))
        seeded, _ = await self.frontier.async_seed(doc_search_pb2.CrawlSeed(index_id=str(indexId)))
        first = seeded.tasks[0]
        await self._async_age(indexId, seconds=601)
        reseeded, _ = await self.frontier.async_seed(doc_search_pb2.CrawlSeed(index_id=str(indexId)))
        second = reseeded.tasks[0]
        self.assertEqual((first.attempt, second.attempt), (1, 2))

        # Attempt 1's outcome arrives after the reclaim: it does not fail attempt 2's fetch.
        late, _ = await self._async_fetched(first, outcome="FAILED")
        self.assertFalse(late.changed)
        row = (await self._async_urls(indexId))[_pageUrl(host, 1)]
        self.assertEqual((row.state, row.raw_path, row.attempts), ("FETCHING", None, 2))

        fetched, _ = await self._async_fetched(second)
        self.assertTrue(fetched.changed)
        # Attempt 1's links arrive late too: they do not stand in for attempt 2's.
        lateLinks, _ = await self._async_extracted(first, [])
        self.assertFalse(lateLinks.changed)
        self.assertEqual((await self._async_urls(indexId))[_pageUrl(host, 1)].state, "FETCHING")

        extracted, _ = await self._async_extracted(second, [])
        self.assertTrue(extracted.changed)
        embedded = await self._async_embedded(second)
        self.assertEqual(embedded.detail, "DONE")
        self.assertEqual((await self._async_urls(indexId))[_pageUrl(host, 1)].state, "EMBEDDED")

    async def test_aDisallowedStartUrlEndsTheIndexAtOnce(self) -> None:
        host = _newHost()
        self.robotsSite.bodies[host] = "User-agent: LumesofDocSearch\nDisallow: /\n"
        indexId = await self._async_index(_pageUrl(host, 1))

        step, _ = await self.frontier.async_seed(doc_search_pb2.CrawlSeed(index_id=str(indexId)))

        self.assertEqual(step.tasks, [])
        index = await self._async_indexRow(indexId)
        self.assertEqual((index.state, index.discovered_count), ("DONE", 0))
        statuses = await async_readStatuses(self.sessionMaker, str(indexId))
        self.assertEqual((statuses[0].state, statuses[0].pages_discovered), ("DONE", 0))

    async def test_theIndexIsDoneOnlyWhenNothingIsQueuedOrInFlight(self) -> None:
        host = _newHost()
        indexId = await self._async_index(_pageUrl(host, 1), maxDepth=1)
        seeded, _ = await self.frontier.async_seed(doc_search_pb2.CrawlSeed(index_id=str(indexId)))
        start = seeded.tasks[0]
        await self._async_fetched(start)
        children, _ = await self._async_extracted(start, _treeLinks(start.url))
        await self._async_embedded(start)
        for child in children.tasks:
            await self._async_fetched(child)
            await self._async_extracted(child, [])
        # Both children are extracted but not embedded: still crawling.
        self.assertEqual((await self._async_indexRow(indexId)).state, "CRAWLING")
        await self._async_embedded(children.tasks[0])
        self.assertEqual((await self._async_indexRow(indexId)).state, "CRAWLING")
        step = await self._async_embedded(children.tasks[1])
        self.assertEqual(step.detail, "DONE")
        self.assertEqual((await self._async_indexRow(indexId)).state, "DONE")

    async def test_aFailedFetchFreesItsSlotAndCountsAsFinished(self) -> None:
        host = _newHost()
        indexId = await self._async_index(_pageUrl(host, 1))
        seeded, _ = await self.frontier.async_seed(doc_search_pb2.CrawlSeed(index_id=str(indexId)))

        step, _ = await self._async_fetched(seeded.tasks[0], outcome="FAILED")

        self.assertTrue(step.changed)
        self.assertEqual(step.detail, "DONE")
        urls = await self._async_urls(indexId)
        self.assertEqual(urls[_pageUrl(host, 1)].state, "FAILED")
        self.assertEqual(await self._async_inFlight(host), 0)

    async def test_aPageExtractSkipsIsSkippedAndLeavesTheProgressDenominator(self) -> None:
        host = _newHost()
        indexId = await self._async_index(_pageUrl(host, 1), maxDepth=1)
        seeded, _ = await self.frontier.async_seed(doc_search_pb2.CrawlSeed(index_id=str(indexId)))
        start = seeded.tasks[0]
        await self._async_fetched(start)
        children, _ = await self._async_extracted(start, _treeLinks(start.url))
        await self._async_embedded(start)
        pdf, html = children.tasks
        await self._async_fetched(pdf)
        step, _ = await self.frontier.async_recordLinks(
            doc_search_pb2.PageLinks(
                index_id=pdf.index_id, url_hash=pdf.url_hash, outcome="SKIPPED", attempt=pdf.attempt
            )
        )
        await self._async_fetched(html)
        await self._async_extracted(html, [])
        await self._async_embedded(html)

        self.assertTrue(step.changed)
        row = (await self._async_urls(indexId))[pdf.url]
        self.assertEqual((row.state, row.skip_reason), ("SKIPPED", "unsupported type"))
        index = await self._async_indexRow(indexId)
        self.assertEqual((index.state, index.discovered_count, index.published_version), ("DONE", 2, 2))

    async def test_anEmbedReportBeforeItsLinksIsRetriedAndThenCounted(self) -> None:
        host = _newHost()
        indexId = await self._async_index(_pageUrl(host, 1), maxDepth=1)
        seeded, _ = await self.frontier.async_seed(doc_search_pb2.CrawlSeed(index_id=str(indexId)))
        start = seeded.tasks[0]
        await self._async_fetched(start)

        with self.assertRaises(NotReadyError):
            await self._async_embedded(start)
        self.assertEqual((await self._async_indexRow(indexId)).published_version, 0)
        children, _ = await self._async_extracted(start, _treeLinks(start.url))
        step = await self._async_embedded(start)

        self.assertTrue(step.changed)
        self.assertEqual(len(children.tasks), 2)
        self.assertEqual((await self._async_urls(indexId))[_pageUrl(host, 1)].state, "EMBEDDED")
        self.assertEqual((await self._async_indexRow(indexId)).published_version, 1)

    async def test_aRepeatedMessageChangesNothingAndReEmitsTheTasksInFlight(self) -> None:
        host = _newHost()
        indexId = await self._async_index(_pageUrl(host, 1))
        seed = doc_search_pb2.CrawlSeed(index_id=str(indexId))
        seeded, seedDispatches = await self.frontier.async_seed(seed)
        start = seeded.tasks[0]
        # The seed delivered again: the start URL is already in flight, so the same task, same dispatch.
        reseeded, reseedDispatches = await self.frontier.async_seed(seed)
        self.assertFalse(reseeded.changed)
        self.assertEqual(reseeded.tasks, seeded.tasks)
        self.assertEqual(
            [fetchTaskRoot(d.task, d.attempt) for d in reseedDispatches],
            [fetchTaskRoot(d.task, d.attempt) for d in seedDispatches],
        )

        fetchedOnce, _ = await self._async_fetched(start)
        fetchedTwice, _ = await self._async_fetched(start)
        linked, _ = await self._async_extracted(start, _treeLinks(start.url))
        linkedTwice, _ = await self._async_extracted(start, _treeLinks(start.url))
        embedded = await self._async_embedded(start)
        embeddedTwice = await self._async_embedded(start)

        self.assertEqual([fetchedOnce.changed, fetchedTwice.changed], [True, False])
        self.assertEqual([linked.changed, linkedTwice.changed], [True, False])
        self.assertEqual([embedded.changed, embeddedTwice.changed], [True, False])
        # The repeated links re-emit exactly the two children in flight; no third URL appears.
        self.assertCountEqual([task.url for task in linkedTwice.tasks], [task.url for task in linked.tasks])
        urls = await self._async_urls(indexId)
        self.assertEqual(len(urls), 3)
        index = await self._async_indexRow(indexId)
        self.assertEqual((index.discovered_count, index.published_version), (3, 1))
        self.assertEqual(urls[_pageUrl(host, 1)].raw_path, f"gs://bucket/raw/{start.url_hash}")

    async def test_aHeldCrawlDiscoversButDoesNotFetchPastItsDepthUntilReleased(self) -> None:
        host = _newHost()
        indexId = await self._async_index(_pageUrl(host, 1))
        seeded, _ = await self.frontier.async_seed(doc_search_pb2.CrawlSeed(index_id=str(indexId), hold_after_depth=0))
        start = seeded.tasks[0]
        await self._async_fetched(start)
        held, _ = await self._async_extracted(start, _treeLinks(start.url))
        await self._async_embedded(start)

        self.assertEqual(held.tasks, [])
        index = await self._async_indexRow(indexId)
        self.assertEqual((index.state, index.discovered_count), ("CRAWLING", 3))
        released, _ = await self.frontier.async_seed(doc_search_pb2.CrawlSeed(index_id=str(indexId), release=True))
        self.assertTrue(released.changed)
        self.assertCountEqual([task.url for task in released.tasks], [_pageUrl(host, 2), _pageUrl(host, 3)])

    async def test_messagesForAnUnknownIndexOrPageChangeNothing(self) -> None:
        unknown = str(uuid.uuid4())
        for step, _ in (
            await self.frontier.async_seed(doc_search_pb2.CrawlSeed(index_id=unknown)),
            await self.frontier.async_seed(doc_search_pb2.CrawlSeed(index_id="not-an-id")),
            await self.frontier.async_recordFetch(
                doc_search_pb2.FetchResult(index_id=unknown, url_hash="00" * 32, outcome="OK")
            ),
            await self.frontier.async_recordLinks(
                doc_search_pb2.PageLinks(index_id=unknown, url_hash="zz", outcome="OK", links=["a"])
            ),
        ):
            with self.subTest(detail=step.detail):
                self.assertEqual((step.changed, step.tasks), (False, []))


class StatusToolTest(_CrawlProgressTestBase):
    async def test_statusReportsEmbeddedOverDiscoveredPerIndex(self) -> None:
        host = _newHost()
        done = await self._async_index(_pageUrl(host, 1), maxDepth=1)
        await self._async_crawl([done])
        crawling = await self._async_index(_pageUrl(_newHost(), 1), maxDepth=1)
        seeded, _ = await self.frontier.async_seed(doc_search_pb2.CrawlSeed(index_id=str(crawling)))
        start = seeded.tasks[0]
        await self._async_fetched(start)
        await self._async_extracted(start, _treeLinks(start.url))
        await self._async_embedded(start)

        statuses = {status.index_id: status for status in await async_readStatuses(self.sessionMaker, "")}
        one = await async_readStatuses(self.sessionMaker, str(crawling))

        self.assertEqual(
            (statuses[str(done)].state, statuses[str(done)].pages_embedded, statuses[str(done)].pages_discovered),
            ("DONE", 3, 3),
        )
        self.assertEqual(statuses[str(done)].published_version, 3)
        self.assertEqual(statuses[str(done)].start_url, _pageUrl(host, 1))
        self.assertEqual(len(one), 1)
        self.assertEqual((one[0].state, one[0].pages_embedded, one[0].pages_discovered), ("CRAWLING", 1, 3))
        self.assertEqual(await async_readStatuses(self.sessionMaker, str(uuid.uuid4())), [])
        with self.assertRaisesRegex(ValueError, "is not an index id"):
            await async_readStatuses(self.sessionMaker, "index-1")


    async def test_everyIndexReportsTheMostRecentlyUpdatedThatFitAnInlineResponse(self) -> None:
        host = _newHost()
        created = [
            await self._async_index(f"https://{host}/docs/{'section-' * 12}{number}/index.html") for number in range(60)
        ]
        # The oldest index moves: its crawl starts, which updates its row.
        await self.frontier.async_seed(doc_search_pb2.CrawlSeed(index_id=str(created[0])))

        statuses = await async_readStatuses(self.sessionMaker, "")

        response = doc_search_pb2.StatusResponse(indexes=statuses, calls_handled=2**40)
        self.assertLessEqual(response.ByteSize(), status_tool_operator.MAX_RESPONSE_BYTES + 8)
        self.assertLess(len(statuses), 60)
        self.assertGreater(len(statuses), 10)
        self.assertEqual(statuses[0].index_id, str(created[0]))
        # Then newest first: the indexes created last.
        self.assertEqual([status.index_id for status in statuses[1:4]], [str(i) for i in reversed(created[-3:])])
        # One index by id is never cut.
        self.assertEqual(len(await async_readStatuses(self.sessionMaker, str(created[30]))), 1)


    async def test_aLongStartUrlNeitherHidesOtherIndexesNorBreaksItsOwnStatus(self) -> None:
        host = _newHost()
        short = await self._async_index(_pageUrl(host, 1))
        # A row with a start URL longer than validateRequest now accepts, as an older index might have.
        longUrl = f"https://{host}/docs/{'x' * 3900}"
        longIndex, _ = await async_createIndex(
            self.sessionMaker,
            ValidatedRequest(startUrl=longUrl, scope=crawl_scope.scopeOf(longUrl), maxDepth=1, maxPages=5),
            requestKey=_deliveryId(),
        )

        listed = [status.index_id for status in await async_readStatuses(self.sessionMaker, "")]
        byId = await async_readStatuses(self.sessionMaker, str(longIndex))

        self.assertNotIn(str(longIndex), listed)
        self.assertIn(str(short), listed)
        self.assertEqual(len(byId), 1)
        response = doc_search_pb2.StatusResponse(indexes=byId, calls_handled=2**40)
        self.assertLessEqual(response.ByteSize(), status_tool_operator.MAX_RESPONSE_BYTES + 8)
        self.assertTrue(longUrl.startswith(byId[0].start_url))
        self.assertEqual((byId[0].index_id, byId[0].state), (str(longIndex), "CRAWLING"))


class _FlakySweepOperator(FrontierOperator):
    """The real sweep loop around a sweep that raises on its first tick."""

    def __init__(self) -> None:
        super().__init__(database="doc_search", db_user="u", db_target="unix:///nonexistent/.s.PGSQL.5432", obey_robots_txt=False)
        self.sweeps = 0

    async def async_sweepOnce(self) -> int:
        self.sweeps += 1
        if self.sweeps == 1:
            raise RuntimeError("database unreachable")
        return 0


class SweepLoopTest(unittest.IsolatedAsyncioTestCase):
    async def test_aFailedSweepIsLoggedTheNextTickRunsAndCancellationStops(self) -> None:
        operator = _FlakySweepOperator()
        waits: list[float] = []

        async def async_tick(seconds: float) -> None:
            # Drives the ticks with no real wait; the third wait is where the operator is stopped.
            waits.append(seconds)
            if len(waits) == 3:
                raise asyncio.CancelledError()

        with self.assertLogs("lumecode.test_apps.doc_search.frontier_operator", level="ERROR") as logs:
            with self.assertRaises(asyncio.CancelledError):
                await operator.async_runSweeps(sleep=async_tick)

        self.assertEqual(operator.sweeps, 3)
        self.assertEqual(waits, [60.0, 60.0, 60.0])
        self.assertEqual(len(logs.records), 1)
        self.assertIn("frontier sweep failed; the next tick tries again", logs.output[0])


class ProgressDbConfigTest(unittest.TestCase):
    def test_eitherTheConnectorOrADirectTargetIsConfigured(self) -> None:
        progress_db.ProgressDbConfig(
            database="doc_search", dbUser="sa@project.iam", connectionId="conn-1", cloudSqlInstance="p:r:i"
        )
        progress_db.ProgressDbConfig(database="doc_search", dbUser="postgres", dbTarget="tcp://host.docker.internal:5432")
        refused = {
            "needs --database and --db_user": dict(dbUser="", connectionId="c", cloudSqlInstance="p:r:i"),
            "needs --connection_id and --cloud_sql_instance": dict(dbUser="u", connectionId="c"),
            "replaces --connection_id": dict(dbUser="u", connectionId="c", dbTarget="tcp://h:1"),
            "must name a PostgreSQL socket": dict(dbUser="u", dbTarget="unix:///tmp/pg.sock"),
            "tls:// is not supported": dict(dbUser="u", dbTarget="tls://h:1"),
        }
        for message, kwargs in refused.items():
            with self.subTest(message=message):
                with self.assertRaisesRegex(ValueError, re.escape(message)):
                    progress_db.ProgressDbConfig(database="doc_search", **kwargs)


class _OffTheLoopCredentials(google.auth.credentials.Credentials):
    """Like a workload connection's credential: its refresh refuses a thread with a running event loop.

    Like it too, it reports itself expired 15 minutes before its token's expiry
    (`connection_credentials.REFRESH_EARLY_SECONDS`).
    """

    @property
    def expired(self) -> bool:
        if not self.expiry:
            return False
        now = datetime.datetime.now(datetime.timezone.utc).replace(tzinfo=None)
        return now >= self.expiry - datetime.timedelta(minutes=15)

    def __init__(self) -> None:
        super().__init__()
        self.refreshes = 0

    def refresh(self, request) -> None:
        try:
            asyncio.get_running_loop()
        except RuntimeError:
            self.refreshes += 1
            self.token = f"token-{self.refreshes}"
            self.expiry = datetime.datetime.now(datetime.timezone.utc).replace(tzinfo=None) + datetime.timedelta(hours=1)
            return
        raise RuntimeError("refresh called on the event loop's thread")


class LoopSafeCredentialsTest(unittest.IsolatedAsyncioTestCase):
    async def test_theConnectorsRefreshesOnTheLoopTakeTheTokenRefreshedOffIt(self) -> None:
        inner = _OffTheLoopCredentials()
        credentials = progress_db.LoopSafeCredentials(inner, requestFactory=lambda: None)
        with self.assertRaises(google.auth.exceptions.RefreshError):
            credentials.refresh(None)

        await credentials.async_ensureFresh()
        self.assertEqual((inner.refreshes, credentials.token), (1, "token-1"))
        # What the connector does on its loop with IAM database authentication: down-scope and refresh.
        scoped = refresh_utils._downscope_credentials(credentials)
        self.assertEqual(scoped.token, "token-1")
        await credentials.async_ensureFresh()
        self.assertEqual(inner.refreshes, 1)

        # Inside the early-expiry window the connection credential still serves its
        # token (a failed refresh keeps it), and the token is good until its expiry.
        inner.expiry = datetime.datetime.now(datetime.timezone.utc).replace(tzinfo=None) + datetime.timedelta(minutes=10)
        self.assertFalse(inner.valid)
        credentials.refresh(None)
        self.assertEqual(credentials.token, "token-1")

        inner.expiry = datetime.datetime.now(datetime.timezone.utc).replace(tzinfo=None) - datetime.timedelta(seconds=1)
        with self.assertRaises(google.auth.exceptions.RefreshError):
            credentials.refresh(None)
        await credentials.async_ensureFresh()
        self.assertEqual((inner.refreshes, credentials.token), (2, "token-2"))


if __name__ == "__main__":
    unittest.main()
