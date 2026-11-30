"""The placeholder crawl's synthetic site: pure computation, no network.

Page n's URL is `https://synthetic.test/p/<n>` for n >= 1, and page n links to
pages 2n and 2n+1, so the site is an infinite binary tree. A crawl from page s
to depth d reaches exactly the pages s * 2**k + j for 0 <= k <= d and
0 <= j < 2**k.
"""

from __future__ import annotations

import re
from typing import Optional

SITE_PREFIX = "https://synthetic.test/p/"
CONTENT_TYPE = "text/html"

_PAGE_URL = re.compile(r"^https://synthetic\.test/p/([1-9][0-9]*)$")


def pageUrl(pageNumber: int) -> str:
    """The URL of page `pageNumber`, which must be at least 1."""

    if pageNumber < 1:
        raise ValueError(f"synthetic page numbers start at 1, got {pageNumber}")
    return f"{SITE_PREFIX}{pageNumber}"


def pageNumber(url: str) -> Optional[int]:
    """The page number of a synthetic page URL, or None for any other URL."""

    match = _PAGE_URL.match(url)
    if match is None:
        return None
    return int(match.group(1))


def pageLinks(url: str) -> list[str]:
    """The links on the page at `url`, in page order: pages 2n and 2n+1."""

    number = pageNumber(url)
    if number is None:
        raise ValueError(f"{url!r} is not a synthetic page")
    return [pageUrl(2 * number), pageUrl(2 * number + 1)]


def pagesWithinDepth(startUrl: str, maxDepth: int) -> list[str]:
    """Every page a crawl from `startUrl` reaches without a page limit, in breadth-first order."""

    start = pageNumber(startUrl)
    if start is None:
        raise ValueError(f"{startUrl!r} is not a synthetic page")
    if maxDepth < 0:
        raise ValueError(f"maxDepth must be at least 0, got {maxDepth}")
    pages: list[str] = []
    for depth in range(maxDepth + 1):
        first = start * (2**depth)
        pages.extend(pageUrl(first + offset) for offset in range(2**depth))
    return pages
