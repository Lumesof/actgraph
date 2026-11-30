"""robots.txt fetched over httpx (its MockTransport) and honoured per RFC 9309 (APP_DESIGN.md section 2.6).

Names resolve through a fake resolver, never real DNS; every request passes the
real address guard (`safe_http`), so it reaches the transport with the vetted
address in its URL and the origin's host in `Host`.
"""

from __future__ import annotations

import asyncio
import gzip
import logging
import os
import re
import unittest

import httpx

from lumecode.test_apps.doc_search import robots_txt
from lumecode.test_apps.doc_search.crawl_constants import HTTP_USER_AGENT
from lumecode.test_apps.doc_search.robots_txt import RobotsTxt, RobotsVerdict, parseRobotsTxt

# en.wikipedia.org's robots.txt as served on 2026-11-29: it has a `User-agent: DOC` group with `Disallow: /`.
_WIKIPEDIA_ROBOTS = os.path.join(os.path.dirname(os.path.abspath(__file__)), "testdata", "en_wikipedia_robots.txt")

# The public address docs.example.com resolves to.
_PUBLIC_ADDRESS = "93.184.216.34"

_ROBOTS = """
User-agent: *
Disallow: /guide/private/

User-agent: LumesofDocSearch
Disallow: /guide/drafts/
Allow: /
"""


def _streamedResponse(status: int, body: bytes) -> httpx.Response:
    """A response whose body is streamed, as from the network, so `safe_http.readBody` reads it bounded.

    (`httpx.Response(content=bytes)` is read when built, and `readBody` refuses it.)
    """

    async def _async_pieces():
        for start in range(0, len(body), 64 * 1024):
            yield body[start : start + 64 * 1024]

    return httpx.Response(status, content=_async_pieces())


class _Site:
    """A fake origin: answers robots.txt with a fixed status and body, and counts requests.

    `redirects` maps a host (the request's `Host`) to the Location its
    robots.txt redirects to.
    """

    def __init__(
        self,
        status: int = 200,
        body: str = _ROBOTS,
        *,
        fail: bool = False,
        redirects: dict[str, str] | None = None,
    ) -> None:
        self.status = status
        self.body = body
        self.fail = fail
        self.redirects = redirects or {}
        self.requests: list[httpx.Request] = []

    def handle(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        if self.fail:
            raise httpx.ConnectError("connection refused", request=request)
        location = self.redirects.get(request.headers["host"])
        if location is not None:
            return httpx.Response(301, headers={"Location": location})
        return _streamedResponse(self.status, self.body.encode())


class _EncodedSite:
    """An origin answering robots.txt with an encoded body, streamed as from the network."""

    def __init__(self, wire: bytes, encoding: str) -> None:
        self.wire = wire
        self.encoding = encoding

    def handle(self, request: httpx.Request) -> httpx.Response:
        async def _async_pieces():
            for start in range(0, len(self.wire), 64 * 1024):
                yield self.wire[start : start + 64 * 1024]

        return httpx.Response(200, headers={"Content-Encoding": self.encoding}, content=_async_pieces())


class _FakeResolver:
    """Answers per host from a fixed table; records each lookup."""

    def __init__(self, answers: dict[str, list[str]]) -> None:
        self._answers = answers
        self.lookups: list[str] = []

    async def __call__(self, host: str, port: int) -> list[str]:
        del port
        self.lookups.append(host)
        host.encode("idna")  # As getaddrinfo does: raises UnicodeError for an empty or over-long label.
        if host not in self._answers:
            raise OSError(f"no such host {host}")
        return self._answers[host]


class _StalledSite:
    """An origin that answers robots.txt with headers and then holds the body open, or never answers at all."""

    def __init__(self, *, answerHeaders: bool) -> None:
        self.answerHeaders = answerHeaders
        self.release = asyncio.Event()

    async def _async_body(self):
        yield b"User-agent: *\n"
        await self.release.wait()
        yield b"Disallow: /\n"

    async def handle(self, request: httpx.Request) -> httpx.Response:
        if not self.answerHeaders:
            await self.release.wait()
        return httpx.Response(200, content=self._async_body())


class _Clock:
    def __init__(self) -> None:
        self.now = 1000.0

    def __call__(self) -> float:
        return self.now


class RobotsTxtTest(unittest.IsolatedAsyncioTestCase):
    async def _async_robots(
        self, site, clock: _Clock | None = None, *, resolver: _FakeResolver | None = None, **kwargs
    ) -> RobotsTxt:
        client = httpx.AsyncClient(transport=httpx.MockTransport(site.handle))
        self.addAsyncCleanup(client.aclose)
        resolver = resolver or _FakeResolver({"docs.example.com": [_PUBLIC_ADDRESS]})
        return RobotsTxt(client=client, clock=clock or _Clock(), resolver=resolver, **kwargs)

    async def test_theGroupForTheCrawlsUserAgentDecides(self) -> None:
        site = _Site()
        robots = await self._async_robots(site)
        self.assertFalse(await robots.async_allows("https://docs.example.com/guide/drafts/a"))
        # The LumesofDocSearch group, not `*`, applies, so `*`'s disallow does not.
        self.assertTrue(await robots.async_allows("https://docs.example.com/guide/private/a"))
        self.assertTrue(await robots.async_allows("https://docs.example.com/guide/a"))
        # Sent to the vetted address, with the origin's host in Host and as the TLS server name.
        self.assertEqual([str(request.url) for request in site.requests], [f"https://{_PUBLIC_ADDRESS}/robots.txt"])
        self.assertEqual(site.requests[0].headers["Host"], "docs.example.com")
        self.assertEqual(site.requests[0].extensions["sni_hostname"], "docs.example.com")
        self.assertEqual(site.requests[0].headers["User-Agent"], HTTP_USER_AGENT)

    async def test_eachOriginIsFetchedOncePerCachePeriod(self) -> None:
        site = _Site()
        clock = _Clock()
        robots = await self._async_robots(site, clock)
        for path in ("/a", "/b", "/c"):
            await robots.async_allows(f"https://docs.example.com{path}")
        await robots.async_allows("http://docs.example.com/a")
        self.assertEqual(len(site.requests), 2)
        clock.now += robots_txt.CACHE_SECONDS
        await robots.async_allows("https://docs.example.com/a")
        self.assertEqual(len(site.requests), 3)

    async def test_noRobotsTxtAllowsEverything(self) -> None:
        robots = await self._async_robots(_Site(status=404, body="not found"))
        self.assertTrue(await robots.async_allows("https://docs.example.com/guide/drafts/a"))

    async def test_anUnreachableRobotsTxtIsItsOwnVerdictAndIsAskedAgain(self) -> None:
        for site in (_Site(status=503, body=""), _Site(fail=True)):
            with self.subTest(status=site.status, fail=site.fail):
                robots = await self._async_robots(site)
                url = "https://docs.example.com/guide/a"
                self.assertIs(await robots.async_verdict(url), RobotsVerdict.UNREACHABLE)
                # RFC 9309: unreachable is a complete disallow for a caller that does not retry.
                self.assertFalse(await robots.async_allows(url))
                site.status, site.fail = 200, False
                # Not cached: the next question asks the origin again, now readable.
                self.assertIs(await robots.async_verdict(url), RobotsVerdict.ALLOWED)
                self.assertEqual(len(site.requests), 3)

    async def test_oneCallAsksAnUnreachableOriginOnce(self) -> None:
        site = _Site(fail=True)
        robots = await self._async_robots(site)
        urls = [f"https://docs.example.com/guide/{number}" for number in range(5)]
        verdicts = await robots.async_verdicts(urls)
        self.assertEqual(set(verdicts.values()), {RobotsVerdict.UNREACHABLE})
        self.assertEqual(len(site.requests), 1)

    async def test_oneDeadlineBoundsTheWholeFetch(self) -> None:
        # A gated origin, not a slow one: it never answers, or never finishes its body, until released.
        for answerHeaders in (False, True):
            with self.subTest(answerHeaders=answerHeaders):
                site = _StalledSite(answerHeaders=answerHeaders)
                robots = await self._async_robots(site, deadlineSeconds=1.0)
                try:
                    verdict = await asyncio.wait_for(robots.async_verdict("https://docs.example.com/guide/a"), 60)
                finally:
                    site.release.set()
                self.assertIs(verdict, RobotsVerdict.UNREACHABLE)

    async def test_aUrlHttpxCannotRequestIsUnreachable(self) -> None:
        site = _Site()
        robots = await self._async_robots(site)
        # What normalisation once made of an IPv6 literal: httpx refuses it with InvalidURL.
        self.assertIs(await robots.async_verdict("http://::1:8080/docs/a"), RobotsVerdict.UNREACHABLE)
        self.assertEqual(site.requests, [])

    async def test_robotsTxtOnANonPublicAddressIsUnreachableWithoutARequest(self) -> None:
        resolver = _FakeResolver(
            {
                "internal.example.com": ["10.0.0.5"],
                "mixed.example.com": [_PUBLIC_ADDRESS, "127.0.0.1"],
            }
        )
        cases = [
            "http://internal.example.com/docs/a",
            "https://mixed.example.com/docs/a",
            "http://169.254.169.254/computeMetadata/v1/",
            "http://[::1]/docs/a",
            "http://192.168.1.20/docs/a",
        ]
        for url in cases:
            with self.subTest(url=url):
                site = _Site()
                robots = await self._async_robots(site, resolver=resolver)
                self.assertIs(await robots.async_verdict(url), RobotsVerdict.UNREACHABLE)
                self.assertEqual(site.requests, [])

    async def test_aPortOutsideTheAllowedOnesIsUnreachableWithoutARequest(self) -> None:
        site = _Site()
        robots = await self._async_robots(site)
        self.assertIs(await robots.async_verdict("http://docs.example.com:8080/docs/a"), RobotsVerdict.UNREACHABLE)
        self.assertEqual(site.requests, [])
        allowed = await self._async_robots(site, allowedPorts=(8080,))
        self.assertIs(await allowed.async_verdict("http://docs.example.com:8080/guide/a"), RobotsVerdict.ALLOWED)
        self.assertEqual(site.requests[0].headers["Host"], "docs.example.com:8080")

    async def test_aRedirectToANonPublicAddressIsUnreachableAndNotFollowed(self) -> None:
        resolver = _FakeResolver({"docs.example.com": [_PUBLIC_ADDRESS], "internal.example.com": ["10.0.0.7"]})
        for location in ("http://internal.example.com/robots.txt", "http://169.254.169.254/robots.txt"):
            with self.subTest(location=location):
                site = _Site(redirects={"docs.example.com": location})
                robots = await self._async_robots(site, resolver=resolver)
                self.assertIs(await robots.async_verdict("https://docs.example.com/guide/a"), RobotsVerdict.UNREACHABLE)
                # Only the origin's own request was sent; the redirect target was refused before any request.
                self.assertEqual([request.headers["Host"] for request in site.requests], ["docs.example.com"])

    async def test_aRedirectToAnotherPublicHostIsFollowed(self) -> None:
        # RFC 9309 section 2.3.1.2: a robots.txt redirect may leave the origin; the guard checks the new host.
        resolver = _FakeResolver({"docs.example.com": [_PUBLIC_ADDRESS], "cdn.example.net": ["93.184.216.35"]})
        site = _Site(redirects={"docs.example.com": "https://cdn.example.net/robots.txt"})
        robots = await self._async_robots(site, resolver=resolver)
        self.assertFalse(await robots.async_allows("https://docs.example.com/guide/drafts/a"))
        self.assertEqual(
            [(str(request.url), request.headers["Host"]) for request in site.requests],
            [
                (f"https://{_PUBLIC_ADDRESS}/robots.txt", "docs.example.com"),
                ("https://93.184.216.35/robots.txt", "cdn.example.net"),
            ],
        )

    async def test_aRedirectToAMalformedHostNameIsUnreachable(self) -> None:
        site = _Site(redirects={"docs.example.com": "http://a..b.com/robots.txt"})
        robots = await self._async_robots(site)
        self.assertIs(await robots.async_verdict("https://docs.example.com/guide/a"), RobotsVerdict.UNREACHABLE)
        self.assertEqual([request.headers["Host"] for request in site.requests], ["docs.example.com"])

    async def test_redirectsBeyondTheLimitAreUnreachable(self) -> None:
        resolver = _FakeResolver({f"r{index}.example.com": [_PUBLIC_ADDRESS] for index in range(10)})
        site = _Site(redirects={f"r{index}.example.com": f"https://r{index + 1}.example.com/robots.txt" for index in range(9)})
        robots = await self._async_robots(site, resolver=resolver)
        self.assertIs(await robots.async_verdict("https://r0.example.com/a"), RobotsVerdict.UNREACHABLE)
        self.assertEqual(len(site.requests), robots_txt.MAX_REDIRECTS + 1)

    async def test_aChainedEncodingIsUnreachableAndAGzipBodyIsCappedAtMaxBytes(self) -> None:
        body = "User-agent: *\nDisallow: /private/\n"
        chained = _EncodedSite(gzip.compress(gzip.compress(body.encode() + b"#" * (64 * 1024 * 1024))), "gzip, gzip")
        robots = await self._async_robots(chained)
        self.assertIs(await robots.async_verdict("https://docs.example.com/guide/a"), RobotsVerdict.UNREACHABLE)
        # One gzip layer is read, but only its first MAX_BYTES: the rule after the padding is never seen.
        padded = (body + "#" * robots_txt.MAX_BYTES + "\nDisallow: /\n").encode()
        robots = await self._async_robots(_EncodedSite(gzip.compress(padded), "gzip"))
        self.assertFalse(await robots.async_allows("https://docs.example.com/private/a"))
        self.assertTrue(await robots.async_allows("https://docs.example.com/guide/a"))

    async def test_onlyTheFirstMaxBytesAreRead(self) -> None:
        padding = "#" * robots_txt.MAX_BYTES + "\n"
        robots = await self._async_robots(_Site(body=f"User-agent: *\n{padding}Disallow: /\n"))
        self.assertTrue(await robots.async_allows("https://docs.example.com/guide/a"))


class GroupMatchingTest(unittest.TestCase):
    """RFC 9309 section 2.2: which group applies to the crawl, and which of its rules decides."""

    def test_wikipediaAppliesItsStarGroupToTheCrawl(self) -> None:
        with open(_WIKIPEDIA_ROBOTS, encoding="utf-8") as robotsFile:
            rules = parseRobotsTxt(robotsFile.read())
        self.assertTrue(rules.allows("https://en.wikipedia.org/wiki/Supreme_Court_of_the_United_States"))
        self.assertTrue(rules.allows("https://en.wikipedia.org/wiki/Python_(programming_language)"))
        self.assertFalse(rules.allows("https://en.wikipedia.org/w/index.php?title=Supreme_Court&action=edit"))
        self.assertFalse(rules.allows("https://en.wikipedia.org/wiki/Special:Random"))
        # `Disallow: /wiki/Special%3A` and `Disallow: /wiki/Special:` are one rule after normalisation.
        self.assertFalse(rules.allows("https://en.wikipedia.org/wiki/Special%3ARandom"))
        # `Allow: /w/load.php?` is longer than `Disallow: /w/`, so it wins.
        self.assertTrue(rules.allows("https://en.wikipedia.org/w/load.php?modules=site"))

    def test_aGroupNamedExactlyForTheCrawlRefusesEverything(self) -> None:
        for name in ("LumesofDocSearch", "lumesofdocsearch", "LumesofDocSearch/1.0"):
            with self.subTest(name=name):
                rules = parseRobotsTxt(f"User-agent: *\nAllow: /\n\nUser-agent: {name}\nDisallow: /\n")
                self.assertFalse(rules.allows("https://docs.example.com/"))
                self.assertFalse(rules.allows("https://docs.example.com/guide/a"))

    def test_aGroupWhoseNameIsPartOfOursDoesNotApply(self) -> None:
        for name in ("doc", "Lumesof", "DocSearch", "LumesofDocSearchBot"):
            with self.subTest(name=name):
                rules = parseRobotsTxt(f"User-agent: {name}\nDisallow: /\n\nUser-agent: *\nDisallow: /private/\n")
                self.assertTrue(rules.allows("https://docs.example.com/guide/a"))
                self.assertFalse(rules.allows("https://docs.example.com/private/a"))

    def test_groupsForTheCrawlAreMerged(self) -> None:
        rules = parseRobotsTxt(
            "User-agent: LumesofDocSearch\nDisallow: /a/\n\n"
            "User-agent: *\nDisallow: /\n\n"
            "User-agent: other\nUser-agent: lumesofdocsearch\nDisallow: /b/\n"
        )
        self.assertFalse(rules.allows("https://docs.example.com/a/1"))
        self.assertFalse(rules.allows("https://docs.example.com/b/1"))
        # The `*` group does not apply once a group names the crawl.
        self.assertTrue(rules.allows("https://docs.example.com/c/1"))

    def test_theLongestMatchDecidesAndAllowWinsATie(self) -> None:
        rules = parseRobotsTxt(
            "User-agent: *\n"
            "Allow: /docs/public\n"
            "Disallow: /docs/\n"
            "Disallow: /tie\n"
            "Allow: /tie\n"
            "Disallow: /*.pdf$\n"
            "Disallow:\n"
        )
        # robotparser would take the first matching rule; the longer one decides here whatever the order.
        self.assertTrue(rules.allows("https://docs.example.com/docs/public/a"))
        self.assertFalse(rules.allows("https://docs.example.com/docs/private/a"))
        self.assertTrue(rules.allows("https://docs.example.com/tie/a"))
        self.assertFalse(rules.allows("https://docs.example.com/papers/a.pdf"))
        self.assertTrue(rules.allows("https://docs.example.com/papers/a.pdf.html"))
        self.assertTrue(rules.allows("https://docs.example.com/robots.txt"))

    def test_wildcardRulesMatchInLinearScansNotBacktracking(self) -> None:
        # A backtracking regex takes ~25 s for six wildcards against 100 characters; this
        # rule has 40 wildcards and the path 2,048 characters.
        rule = "/" + "*a" * 40 + "*b"
        rules = parseRobotsTxt(f"User-agent: *\nDisallow: {rule}\nDisallow: /x*y$\n")
        compiled = rules.rules[0]
        # By construction: the rule holds its pieces, no compiled pattern.
        self.assertFalse(any(isinstance(value, re.Pattern) for value in vars(compiled).values()))
        path = "/" + "a" * 2047
        matched, scans = robots_txt.wildcardMatch(compiled.pieces, compiled.anchored, path)
        self.assertFalse(matched)
        # One scan per piece at most, whatever the path.
        self.assertLessEqual(scans, len(compiled.pieces))
        self.assertTrue(rules.allows(f"https://docs.example.com{path}"))
        self.assertFalse(rules.allows(f"https://docs.example.com{path}b"))
        self.assertFalse(rules.allows("https://docs.example.com/x-and-y"))
        self.assertTrue(rules.allows("https://docs.example.com/x-and-y-not-last"))

    def test_wildcardMatchAgreesWithTheRfcExamples(self) -> None:
        cases = [
            # (pattern, path, matches): RFC 9309 section 2.2.3 and its edge cases.
            ("/fish", "/fish.html", True),
            ("/fish", "/Fish.asp", False),
            ("/fish*", "/fishheads/yummy.html", True),
            ("/*.php", "/folder/filename.php?parameters", True),
            ("/*.php$", "/filename.php?parameters", False),
            ("/*.php$", "/folder/filename.php", True),
            ("/fish*.php", "/fishheads/catfish.php?parameters", True),
            ("/fish*.php", "/Fish.PHP", False),
            ("/a*b*c$", "/abcabc", True),
            ("/a*b*c$", "/abcab", False),
            ("/*$", "/anything", True),
            ("/ab$", "/ab", True),
            ("/ab$", "/abc", False),
        ]
        for pattern, path, expected in cases:
            with self.subTest(pattern=pattern, path=path):
                rule = parseRobotsTxt(f"User-agent: *\nDisallow: {pattern}\n").rules[0]
                self.assertEqual(rule.matches(path), expected)

    def test_noGroupForTheCrawlOrStarAllowsEverything(self) -> None:
        rules = parseRobotsTxt("Disallow: /\nUser-agent: other\nDisallow: /\n")
        self.assertTrue(rules.allows("https://docs.example.com/guide/a"))


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    unittest.main()
