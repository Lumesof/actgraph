"""Values the crawl operators share: on the wire, and in their init args."""

from __future__ import annotations

#: FetchResult.outcome and PageLinks.outcome.
OUTCOME_OK = "OK"
OUTCOME_FAILED = "FAILED"
#: PageLinks.outcome of a page `extract` does not read: its content type is not HTML.
OUTCOME_SKIPPED = "SKIPPED"
#: FetchResult.outcome and PageLinks.outcome of a page that answered with a
#: redirect: fetch stores nothing and does not follow it; its target goes to
#: frontier as the page's one link, so the crawl's scope, robots.txt, depth and
#: dedup decide whether it is fetched.
OUTCOME_REDIRECT = "REDIRECT"

#: The `--site` init arg of `fetch` and `extract`: the public web, or the
#: synthetic site of `synthetic_site`, which needs no network or bucket (the
#: shape tests run on it).
SITE_WEB = "web"
SITE_SYNTHETIC = "synthetic"

#: The crawler's product token (RFC 9309 section 2.2.1): robots.txt groups
#: are matched against it, and it begins the HTTP User-Agent every crawl request
#: sends (`fetch`'s pages, `frontier`'s robots.txt).
PRODUCT_TOKEN = "LumesofDocSearch"
HTTP_USER_AGENT = f"{PRODUCT_TOKEN}/1.0 (+https://lumesof.com)"
