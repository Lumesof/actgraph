"""URL normalisation, the URL hash and the crawl scope (APP_DESIGN.md section 2.6)."""

from __future__ import annotations

import hashlib
import logging
import unittest

from lumecode.test_apps.doc_search import crawl_scope


class NormaliseUrlTest(unittest.TestCase):
    def test_aUrlIsCanonicalised(self) -> None:
        cases = {
            "HTTPS://Docs.Example.com:443/guide/a?x=1#part": "https://docs.example.com/guide/a?x=1",
            "http://docs.example.com:80": "http://docs.example.com/",
            "http://docs.example.com:8080/a": "http://docs.example.com:8080/a",
            "https://user:secret@docs.example.com/a": "https://docs.example.com/a",
            "  https://docs.example.com/a  ": "https://docs.example.com/a",
        }
        for url, expected in cases.items():
            with self.subTest(url=url):
                self.assertEqual(crawl_scope.normaliseUrl(url), expected)

    def test_aRelativeLinkResolvesAgainstItsPage(self) -> None:
        page = "https://docs.example.com/guide/install/index.html"
        self.assertEqual(crawl_scope.normaliseUrl("../usage.html", base=page), "https://docs.example.com/guide/usage.html")
        self.assertEqual(crawl_scope.normaliseUrl("#top", base=page), page)
        self.assertEqual(crawl_scope.normaliseUrl("//other.example.com/x", base=page), "https://other.example.com/x")

    def test_dotSegmentsAreRemovedFromEveryUrlEncodedOrNot(self) -> None:
        cases = {
            "https://h.example/docs/../admin": "https://h.example/admin",
            "https://h.example/docs/%2e%2e/admin": "https://h.example/admin",
            "https://h.example/docs/%2E%2e/admin": "https://h.example/admin",
            "https://h.example/docs/.%2E/admin": "https://h.example/admin",
            "https://h.example/docs/./a": "https://h.example/docs/a",
            "https://h.example/docs/%2e/a": "https://h.example/docs/a",
            "https://h.example/docs/a..b/c": "https://h.example/docs/a..b/c",
            "https://h.example/docs/..a/.b": "https://h.example/docs/..a/.b",
            "https://h.example/docs/.": "https://h.example/docs/",
            "https://h.example/docs/a/..": "https://h.example/docs/",
            "https://h.example/../../x?q=/../y": "https://h.example/x?q=/../y",
            "https://h.example/docs//a": "https://h.example/docs//a",
        }
        for url, expected in cases.items():
            with self.subTest(url=url):
                self.assertEqual(crawl_scope.normaliseUrl(url), expected)
        # Relative links resolve as before.
        self.assertEqual(
            crawl_scope.normaliseUrl("%2e%2e/admin", base="https://h.example/docs/page"), "https://h.example/admin"
        )

    def test_aDotSegmentCannotEscapeTheScope(self) -> None:
        scope = crawl_scope.scopeOf("https://h.example/docs/intro.html")
        for url in ("https://h.example/docs/../admin", "https://h.example/docs/%2e%2e/admin"):
            with self.subTest(url=url):
                normalised = crawl_scope.normaliseUrl(url)
                self.assertFalse(scope.contains(normalised))
                self.assertEqual(crawl_scope.urlHash(normalised), crawl_scope.urlHash("https://h.example/admin"))
        self.assertTrue(scope.contains(crawl_scope.normaliseUrl("https://h.example/docs/./a")))

    def test_aDotSegmentBehindAnEncodedOrBackslashSeparatorIsNotCrawlable(self) -> None:
        for url in (
            "https://h.example/docs/..%2Fadmin",
            "https://h.example/docs/%2e%2e%2fadmin",
            "https://h.example/docs/..%5Cadmin",
            "https://h.example/docs/..\\admin",
            "https://h.example/docs/.%2fa",
            "https://h.example/docs/a%2F..",
        ):
            with self.subTest(url=url):
                self.assertIsNone(crawl_scope.normaliseUrl(url))
        # An encoded slash beside anything but a dot segment is left alone.
        for url in (
            "https://en.wikipedia.org/wiki/AC%2FDC",
            "https://h.example/docs/a..b%2Fc",
            "https://h.example/docs/a%5Cb",
        ):
            with self.subTest(url=url):
                self.assertEqual(crawl_scope.normaliseUrl(url), url)

    def test_aDotSegmentWithPathParametersIsNotCrawlable(self) -> None:
        for url in (
            "https://h.example/docs/..;/admin",
            "https://h.example/docs/..;x/admin",
            "https://h.example/docs/%2e%2e;/admin",
            "https://h.example/docs/.;/a",
            "https://h.example/docs/a%2F..;x/b",
        ):
            with self.subTest(url=url):
                self.assertIsNone(crawl_scope.normaliseUrl(url))
        # Parameters on any other segment are kept.
        for url in ("https://h.example/docs/a;v=1/b", "https://h.example/docs/..a;v=1/b", "https://h.example/docs;x/a"):
            with self.subTest(url=url):
                self.assertEqual(crawl_scope.normaliseUrl(url), url)

    def test_aHostLongerThanDnsAllowsIsNotCrawlable(self) -> None:
        labels = ["a" * 63, "b" * 63, "c" * 63]
        longest = ".".join(labels + ["d" * 61])
        self.assertEqual(len(longest), 253)
        self.assertEqual(crawl_scope.normaliseUrl(f"https://{longest}/a"), f"https://{longest}/a")
        self.assertIsNone(crawl_scope.normaliseUrl(f"https://{longest}e/a"))
        # What is stored is the host with its kept port: that is bounded too.
        host250 = ".".join(labels + ["d" * 58])
        self.assertEqual(len(host250), 250)
        self.assertIsNone(crawl_scope.normaliseUrl(f"https://{host250}:8443/a"))
        self.assertEqual(crawl_scope.normaliseUrl(f"https://{host250}:443/a"), f"https://{host250}/a")

    def test_aUrlThatCannotBeCrawledIsNone(self) -> None:
        for url in ("mailto:docs@example.com", "ftp://docs.example.com/a", "/guide/a", "https://", "http://[::1"):
            with self.subTest(url=url):
                self.assertIsNone(crawl_scope.normaliseUrl(url))


class ScopeTest(unittest.TestCase):
    def test_theScopeIsTheStartUrlsHostAndDirectory(self) -> None:
        self.assertEqual(
            crawl_scope.scopeOf("https://docs.example.com/guide/intro.html"),
            crawl_scope.CrawlScope(host="docs.example.com", pathPrefix="/guide/"),
        )
        self.assertEqual(
            crawl_scope.scopeOf("https://docs.example.com/guide/"),
            crawl_scope.CrawlScope(host="docs.example.com", pathPrefix="/guide/"),
        )
        self.assertEqual(crawl_scope.scopeOf("https://synthetic.test/p/10").pathPrefix, "/p/")

    def test_onlyTheSameHostUnderThePrefixIsInScope(self) -> None:
        scope = crawl_scope.scopeOf("https://docs.example.com/guide/intro.html")
        self.assertTrue(scope.contains("https://docs.example.com/guide/a/b"))
        self.assertTrue(scope.contains("http://docs.example.com/guide/"))
        self.assertFalse(scope.contains("https://docs.example.com/blog/a"))
        self.assertFalse(scope.contains("https://docs.example.com/guidebook"))
        self.assertFalse(scope.contains("https://api.docs.example.com/guide/a"))
        self.assertFalse(scope.contains("https://docs.example.com:8443/guide/a"))

    def test_theUrlHashIsTheSha256OfTheNormalisedUrl(self) -> None:
        url = "https://docs.example.com/guide/a"
        self.assertEqual(crawl_scope.urlHash(url), hashlib.sha256(url.encode()).digest())
        self.assertEqual(len(crawl_scope.urlHash(url)), 32)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    unittest.main()
