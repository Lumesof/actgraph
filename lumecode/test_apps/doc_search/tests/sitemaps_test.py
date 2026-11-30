"""A host's sitemaps read through the address guard (APP_DESIGN.md section 2.6), over httpx's MockTransport.

Names resolve through a fake resolver, never real DNS; every request passes the
real address guard (`safe_http`), so it reaches the transport with the vetted
address in its URL and the origin's host in `Host`.
"""

from __future__ import annotations

import gzip
import logging
import unittest

import httpx

from lumecode.test_apps.doc_search import sitemaps
from lumecode.test_apps.doc_search.crawl_constants import HTTP_USER_AGENT
from lumecode.test_apps.doc_search.robots_txt import RobotsTxt
from lumecode.test_apps.doc_search.sitemaps import SitemapReader, defaultSitemapUrl

_HOST = "lumesof.example"
_ADDRESS = "93.184.216.34"
_NS = 'xmlns="http://www.sitemaps.org/schemas/sitemap/0.9"'


def _urlset(*urls: str) -> str:
    entries = "".join(f"<url><loc>{url}</loc><lastmod>2026-11-01</lastmod></url>" for url in urls)
    return f'<?xml version="1.0" encoding="UTF-8"?><urlset {_NS}>{entries}</urlset>'


def _index(*urls: str) -> str:
    entries = "".join(f"<sitemap><loc>{url}</loc></sitemap>" for url in urls)
    return f'<?xml version="1.0" encoding="UTF-8"?><sitemapindex {_NS}>{entries}</sitemapindex>'


def _streamedResponse(status: int, body: bytes) -> httpx.Response:
    """A response whose body is streamed, as from the network, so `safe_http.readBody` reads it bounded.

    (`httpx.Response(content=bytes)` is read when built, and `readBody` refuses it.)
    """

    async def _async_pieces():
        for start in range(0, len(body), 64 * 1024):
            yield body[start : start + 64 * 1024]

    return httpx.Response(status, content=_async_pieces())


class _Clock:
    def __init__(self) -> None:
        self.now = 1000.0

    def __call__(self) -> float:
        return self.now


class _Encoded:
    """A body sent with a Content-Encoding, streamed as from the network."""

    def __init__(self, wire: bytes, encoding: str) -> None:
        self.wire = wire
        self.encoding = encoding

    def response(self) -> httpx.Response:
        async def _async_pieces():
            for start in range(0, len(self.wire), 64 * 1024):
                yield self.wire[start : start + 64 * 1024]

        return httpx.Response(200, headers={"Content-Encoding": self.encoding}, content=_async_pieces())


class _Site:
    """Bodies by (host, path); anything else answers 404. Records each request's host, path and User-Agent.

    Each request advances `clock` by `secondsPerRequest`, standing in for a slow site.
    """

    def __init__(self, files: dict[str, object], *, clock: "_Clock | None" = None, secondsPerRequest: float = 0) -> None:
        self.files = files
        self.requests: list[tuple[str, str, str]] = []
        self.clock = clock
        self.secondsPerRequest = secondsPerRequest

    def handle(self, request: httpx.Request) -> httpx.Response:
        host = request.headers["host"]
        self.requests.append((host, request.url.path, request.headers["user-agent"]))
        if self.clock is not None:
            self.clock.now += self.secondsPerRequest
        body = self.files.get(f"{host}{request.url.path}")
        if body is None:
            return httpx.Response(404, text="not found")
        if isinstance(body, _Encoded):
            return body.response()
        return _streamedResponse(200, body if isinstance(body, bytes) else str(body).encode())


async def _resolver(host: str, port: int) -> list[str]:
    del port
    if host not in (_HOST, "cdn.lumesof.example"):
        raise OSError(f"no such host {host}")
    return [_ADDRESS]


class SitemapReaderTest(unittest.IsolatedAsyncioTestCase):
    def _reader(self, site: _Site, **kwargs) -> tuple[SitemapReader, RobotsTxt]:
        client = httpx.AsyncClient(transport=httpx.MockTransport(site.handle))
        self.addAsyncCleanup(client.aclose)
        return SitemapReader(client=client, resolver=_resolver, **kwargs), RobotsTxt(client=client, resolver=_resolver)

    async def test_aUrlsetListsItsPagesThroughTheGuardWithTheCrawlersUserAgent(self) -> None:
        pages = [f"https://{_HOST}/whitepapers/{name}.pdf" for name in ("actgraph", "opnet")]
        site = _Site({f"{_HOST}/sitemap.xml": _urlset(*pages, pages[0])})
        reader, _ = self._reader(site)

        self.assertEqual(await reader.async_urls([defaultSitemapUrl(f"https://{_HOST}/whitepapers")]), pages)
        self.assertEqual(site.requests, [(_HOST, "/sitemap.xml", HTTP_USER_AGENT)])

    async def test_robotsTxtSitemapLinesAreUsedAndTheDefaultIsNotAsked(self) -> None:
        site = _Site(
            {
                f"{_HOST}/robots.txt": f"User-agent: *\nAllow: /\nSitemap: https://{_HOST}/maps/pages.xml\n",
                f"{_HOST}/maps/pages.xml": _urlset(f"https://{_HOST}/a"),
                f"{_HOST}/sitemap.xml": _urlset(f"https://{_HOST}/wrong"),
            }
        )
        reader, robots = self._reader(site)

        named = await robots.async_sitemaps(f"https://{_HOST}/docs/")
        self.assertEqual(named, [f"https://{_HOST}/maps/pages.xml"])
        self.assertEqual(await reader.async_urls(named), [f"https://{_HOST}/a"])
        self.assertNotIn((_HOST, "/sitemap.xml", HTTP_USER_AGENT), site.requests)

    async def test_noRobotsTxtNamesNoSitemap(self) -> None:
        _, robots = self._reader(_Site({}))
        self.assertEqual(await robots.async_sitemaps(f"https://{_HOST}/docs/"), [])

    async def test_nestedIndexesAreFollowedTwoLevelsDeep(self) -> None:
        site = _Site(
            {
                # Nesting 0: an index naming a nested index and a gzip urlset on another host.
                f"{_HOST}/sitemap.xml": _index(f"https://{_HOST}/l1.xml", "https://cdn.lumesof.example/l1b.xml.gz"),
                "cdn.lumesof.example/l1b.xml.gz": gzip.compress(_urlset(f"https://{_HOST}/from-gzip").encode()),
                # Nesting 1: an index naming a urlset and another index.
                f"{_HOST}/l1.xml": _index(f"https://{_HOST}/l2-pages.xml", f"https://{_HOST}/l2-index.xml"),
                # Nesting 2: read; the index here is the last level, so its files are not.
                f"{_HOST}/l2-pages.xml": _urlset(f"https://{_HOST}/deep"),
                f"{_HOST}/l2-index.xml": _index(f"https://{_HOST}/l3.xml"),
                f"{_HOST}/l3.xml": _urlset(f"https://{_HOST}/too-deep"),
            }
        )
        reader, _ = self._reader(site)

        urls = await reader.async_urls([f"https://{_HOST}/sitemap.xml"])

        self.assertCountEqual(urls, [f"https://{_HOST}/from-gzip", f"https://{_HOST}/deep"])
        self.assertIn((_HOST, "/l2-index.xml", HTTP_USER_AGENT), site.requests)
        self.assertNotIn((_HOST, "/l3.xml", HTTP_USER_AGENT), site.requests)

    async def test_missingInvalidAndHostileFilesAddNothing(self) -> None:
        good = f"https://{_HOST}/good"
        site = _Site(
            {
                f"{_HOST}/broken.xml": "<urlset><url><loc>https://x</loc>",
                f"{_HOST}/html.xml": "<html><body>not a sitemap</body></html>",
                f"{_HOST}/entities.xml": (
                    '<?xml version="1.0"?><!DOCTYPE lolz [<!ENTITY lol "lol">]>'
                    f"<urlset {_NS}><url><loc>https://{_HOST}/&lol;</loc></url></urlset>"
                ),
                f"{_HOST}/huge.xml": b" " * (sitemaps.MAX_FILE_BYTES + 1),
                f"{_HOST}/good.xml": _urlset(good),
            }
        )
        reader, _ = self._reader(site)
        names = ["missing.xml", "broken.xml", "html.xml", "entities.xml", "huge.xml", "good.xml"]

        with self.assertLogs("lumecode.test_apps.doc_search.sitemaps", level="INFO") as logs:
            urls = await reader.async_urls([f"https://{_HOST}/{name}" for name in names])

        self.assertEqual(urls, [good])
        skipped = [line for line in logs.output if "sitemap skipped" in line]
        self.assertEqual(len(skipped), 5, logs.output)
        self.assertIn("HTTP 404", skipped[0])
        self.assertIn("DOCTYPE", skipped[3])

    async def test_compressedFilesStopAtTheSizeBoundAfterDecompression(self) -> None:
        good = f"https://{_HOST}/good"
        # A 64 MiB urlset: a few hundred KiB compressed, over the bound once decompressed.
        padded = _urlset(good).replace("</urlset>", " " * (64 * 1024 * 1024) + "</urlset>").encode()
        site = _Site(
            {
                # A gzip file (`.xml.gz`), served as plain bytes.
                f"{_HOST}/big.xml.gz": gzip.compress(padded),
                # The same, gzip as the transport's Content-Encoding.
                f"{_HOST}/big-encoded.xml": _Encoded(gzip.compress(padded), "gzip"),
                # Two layers of transport gzip: refused before decoding.
                f"{_HOST}/chained.xml": _Encoded(gzip.compress(gzip.compress(padded)), "gzip, gzip"),
                f"{_HOST}/good.xml": _Encoded(gzip.compress(_urlset(good).encode()), "gzip"),
            }
        )
        reader, _ = self._reader(site)
        names = ["big.xml.gz", "big-encoded.xml", "chained.xml", "good.xml"]

        with self.assertLogs("lumecode.test_apps.doc_search.sitemaps", level="INFO") as logs:
            urls = await reader.async_urls([f"https://{_HOST}/{name}" for name in names])

        self.assertEqual(urls, [good])
        skipped = [line for line in logs.output if "sitemap skipped" in line]
        self.assertEqual(len(skipped), 3, logs.output)
        self.assertIn(f"over {sitemaps.MAX_FILE_BYTES} bytes decompressed", skipped[0])
        self.assertIn(f"over the {sitemaps.MAX_FILE_BYTES}-byte limit", skipped[1])
        self.assertIn("is not one gzip or deflate", skipped[2])

    async def test_theReadStopsAtItsTotalDeadline(self) -> None:
        clock = _Clock()
        names = [f"part-{number}.xml" for number in range(5)]
        files: dict[str, object] = {f"{_HOST}/sitemap.xml": _index(*(f"https://{_HOST}/{name}" for name in names))}
        files.update({f"{_HOST}/{name}": _urlset(f"https://{_HOST}/{name}.html") for name in names})
        # Each request takes 25 s of the reader's 60 s.
        site = _Site(files, clock=clock, secondsPerRequest=25)
        reader, _ = self._reader(site, clock=clock)

        urls = await reader.async_urls([f"https://{_HOST}/sitemap.xml"])

        # The index (25 s) and two parts (75 s) are read; the deadline stops the rest.
        self.assertEqual(urls, [f"https://{_HOST}/part-0.xml.html", f"https://{_HOST}/part-1.xml.html"])
        self.assertEqual(len(site.requests), 3)

    async def test_atMostMaxFilesAreRead(self) -> None:
        names = [f"part-{number}.xml" for number in range(sitemaps.MAX_FILES + 10)]
        files: dict[str, object] = {f"{_HOST}/sitemap.xml": _index(*(f"https://{_HOST}/{name}" for name in names))}
        files.update({f"{_HOST}/{name}": _urlset(f"https://{_HOST}/{name}.html") for name in names})
        site = _Site(files)
        reader, _ = self._reader(site)

        urls = await reader.async_urls([f"https://{_HOST}/sitemap.xml"])

        self.assertEqual(len(site.requests), sitemaps.MAX_FILES)
        self.assertEqual(len(urls), sitemaps.MAX_FILES - 1)

    async def test_theReadStopsAtMaxUrls(self) -> None:
        first = [f"https://{_HOST}/p/{number}" for number in range(sitemaps.MAX_URLS + 10)]
        site = _Site(
            {
                f"{_HOST}/a.xml": _urlset(*first),
                f"{_HOST}/b.xml": _urlset(f"https://{_HOST}/never"),
            }
        )
        reader, _ = self._reader(site)

        urls = await reader.async_urls([f"https://{_HOST}/a.xml", f"https://{_HOST}/b.xml"])

        self.assertEqual(urls, first[: sitemaps.MAX_URLS])
        self.assertNotIn((_HOST, "/b.xml", HTTP_USER_AGENT), site.requests)

    async def test_aUtf16FileDeclaringAnEntityIsRefused(self) -> None:
        hostile = (
            '<?xml version="1.0" encoding="UTF-16"?><!DOCTYPE u [<!ENTITY a "https://evil.example/x">]>'
            f"<urlset {_NS}><url><loc>&a;</loc></url></urlset>"
        ).encode("utf-16")
        plain = (f'<?xml version="1.0" encoding="UTF-16"?>' + _urlset(f"https://{_HOST}/utf16").split("?>", 1)[1]).encode(
            "utf-16"
        )
        site = _Site({f"{_HOST}/hostile.xml": hostile, f"{_HOST}/plain.xml": plain})
        reader, _ = self._reader(site)

        with self.assertLogs("lumecode.test_apps.doc_search.sitemaps", level="INFO") as logs:
            urls = await reader.async_urls([f"https://{_HOST}/hostile.xml", f"https://{_HOST}/plain.xml"])

        self.assertEqual(urls, [f"https://{_HOST}/utf16"])
        self.assertTrue(any("DOCTYPE" in line for line in logs.output), logs.output)

    async def test_aNonPublicSitemapIsRefusedWithoutARequest(self) -> None:
        site = _Site({})
        reader, _ = self._reader(site)
        self.assertEqual(await reader.async_urls(["http://169.254.169.254/sitemap.xml"]), [])
        self.assertEqual(site.requests, [])


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    unittest.main()
