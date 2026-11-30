"""The synthetic site: page n links to pages 2n and 2n+1, and nothing reaches the network."""

from __future__ import annotations

import logging
import unittest

from lumecode.test_apps.doc_search import synthetic_site


class SyntheticSiteTest(unittest.TestCase):
    def test_pageUrlAndPageNumberRoundTrip(self) -> None:
        for number in (1, 2, 7, 1024):
            with self.subTest(number=number):
                self.assertEqual(synthetic_site.pageUrl(number), f"https://synthetic.test/p/{number}")
                self.assertEqual(synthetic_site.pageNumber(synthetic_site.pageUrl(number)), number)

    def test_pageNumberIsNoneOffTheSite(self) -> None:
        for url in (
            "https://synthetic.test/p/0",
            "https://synthetic.test/p/01",
            "https://synthetic.test/p/",
            "https://synthetic.test/p/3/",
            "http://synthetic.test/p/3",
            "https://example.com/p/3",
        ):
            with self.subTest(url=url):
                self.assertIsNone(synthetic_site.pageNumber(url))

    def test_pageZeroDoesNotExist(self) -> None:
        with self.assertRaises(ValueError):
            synthetic_site.pageUrl(0)

    def test_pageLinksToTwiceItsNumberAndOneMore(self) -> None:
        self.assertEqual(
            synthetic_site.pageLinks("https://synthetic.test/p/1"),
            ["https://synthetic.test/p/2", "https://synthetic.test/p/3"],
        )
        self.assertEqual(
            synthetic_site.pageLinks("https://synthetic.test/p/8"),
            ["https://synthetic.test/p/16", "https://synthetic.test/p/17"],
        )
        with self.assertRaises(ValueError):
            synthetic_site.pageLinks("https://example.com/")

    def test_pagesWithinDepthIsTheBinarySubtree(self) -> None:
        self.assertEqual(synthetic_site.pagesWithinDepth("https://synthetic.test/p/1", 0), ["https://synthetic.test/p/1"])
        self.assertEqual(
            synthetic_site.pagesWithinDepth("https://synthetic.test/p/1", 2),
            [synthetic_site.pageUrl(number) for number in range(1, 8)],
        )
        self.assertEqual(
            synthetic_site.pagesWithinDepth("https://synthetic.test/p/8", 1),
            [synthetic_site.pageUrl(number) for number in (8, 16, 17)],
        )

    def test_pagesWithinDepthMatchesFollowingTheLinks(self) -> None:
        start = synthetic_site.pageUrl(3)
        reached = {start}
        layer = [start]
        for _ in range(3):
            layer = [link for url in layer for link in synthetic_site.pageLinks(url)]
            reached.update(layer)
        self.assertEqual(set(synthetic_site.pagesWithinDepth(start, 3)), reached)
        self.assertEqual(len(reached), 15)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    unittest.main()
