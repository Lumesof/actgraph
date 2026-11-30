"""A host's sitemaps, read when an index is seeded (APP_DESIGN.md section 2.6).

A site whose pages render in the browser (a single-page app) serves HTML with
no links, so a crawl from its start URL finds nothing; its sitemap still lists
its pages. `SitemapReader.async_urls` reads the sitemap files `frontier` names
-- the `Sitemap:` lines of the host's robots.txt, else
`https://<host>/sitemap.xml` -- and returns the page URLs they list (`<loc>`),
in file order, without duplicates. `frontier` keeps those in the index's scope.

Every request goes through `safe_http.GuardedHttp`, as robots.txt's do: the
address guard on every hop, at most `MAX_REDIRECTS` redirects (they may leave
the host, as robots.txt's may), the crawl's User-Agent, and one deadline per
file. A file is read up to `MAX_FILE_BYTES` (a gzip file decompressed up to
the same bound). A sitemap index (`<sitemapindex>`) is followed to nested
files up to `MAX_NESTING` levels below the files named first; at most
`MAX_FILES` files are read, the whole read has `DEFAULT_TOTAL_DEADLINE_SECONDS`,
and it stops at `MAX_URLS` page URLs.

A file that is missing (non-2xx), unreachable, refused by the guard, over the
size bound, not XML, or carries a DOCTYPE or an entity declaration adds
nothing: it is logged and skipped. The DOCTYPE check runs on the decoded text
(the encoding its byte-order mark or XML declaration names), and the parser
then reads that same text re-encoded as UTF-8, so no file -- UTF-16 included
-- declares or expands an entity; `xml.etree` resolves no external entity. A read never raises for the site's answer.
"""

from __future__ import annotations

import asyncio
import codecs
import logging
import re
import time
import xml.etree.ElementTree as ElementTree
import zlib
from typing import Callable, Iterable
from urllib.parse import urlsplit

import httpx

from lumecode.test_apps.doc_search.crawl_constants import HTTP_USER_AGENT
from lumecode.test_apps.doc_search.safe_http import (
    GuardedHttp,
    RefusedTarget,
    Resolver,
    UnreadableBody,
    readBody,
    resolveHost,
)

LOG = logging.getLogger(__name__)

MAX_FILE_BYTES = 10 * 1024 * 1024
MAX_NESTING = 2
MAX_FILES = 50
MAX_URLS = 50_000
MAX_REDIRECTS = 5
#: httpx's per-phase timeout; the per-file deadline bounds the whole fetch.
FETCH_TIMEOUT_SECONDS = 30.0
DEFAULT_FILE_DEADLINE_SECONDS = 20.0
DEFAULT_TOTAL_DEADLINE_SECONDS = 60.0
_GZIP_MAGIC = b"\x1f\x8b"


class _Unusable(Exception):
    """The sitemap file adds nothing; its text says why."""


def defaultSitemapUrl(url: str) -> str:
    """`<scheme>://<host>/sitemap.xml` of `url`'s origin."""

    parts = urlsplit(url)
    return f"{parts.scheme}://{parts.netloc}/sitemap.xml"


def parseSitemap(data: bytes) -> tuple[list[str], list[str]]:
    """(page URLs, nested sitemap URLs) of one sitemap file; raises `_Unusable`."""

    text = _decodeXml(data)
    lowered = text.lower()
    if "<!doctype" in lowered or "<!entity" in lowered:
        raise _Unusable("declares a DOCTYPE or an entity")
    # The text is re-encoded as UTF-8 without its declaration, so the parser reads
    # exactly the characters checked above.
    body = _XML_DECLARATION.sub("", text.lstrip("\ufeff"), count=1)
    try:
        root = ElementTree.fromstring(body.encode("utf-8"))
    except ElementTree.ParseError as error:
        raise _Unusable(f"not XML: {error}") from error
    kind = _localName(root.tag)
    if kind not in ("urlset", "sitemapindex"):
        raise _Unusable(f"root element is <{kind}>, not <urlset> or <sitemapindex>")
    locs: list[str] = []
    for entry in root:
        for child in entry:
            if _localName(child.tag) == "loc" and child.text and child.text.strip():
                locs.append(child.text.strip())
                break
    return (locs, []) if kind == "urlset" else ([], locs)


_XML_DECLARATION = re.compile(r"^\s*<\?xml[^>]*\?>")
_DECLARED_ENCODING = re.compile(rb"^\s*<\?xml[^>]*encoding\s*=\s*[\"']([A-Za-z0-9._-]+)[\"']")
# XML 1.0 appendix F: a byte-order mark, else the first bytes of `<?xml`.
_SIGNATURES = (
    (codecs.BOM_UTF32_BE, "utf-32-be"),
    (codecs.BOM_UTF32_LE, "utf-32-le"),
    (codecs.BOM_UTF8, "utf-8-sig"),
    (codecs.BOM_UTF16_BE, "utf-16-be"),
    (codecs.BOM_UTF16_LE, "utf-16-le"),
    (b"\x00\x00\x00<", "utf-32-be"),
    (b"<\x00\x00\x00", "utf-32-le"),
    (b"\x00<\x00?", "utf-16-be"),
    (b"<\x00?\x00", "utf-16-le"),
)


def _decodeXml(data: bytes) -> str:
    """The file's text, decoded as its byte-order mark, or else its XML declaration, says (UTF-8 by default)."""

    encoding = "utf-8"
    for signature, name in _SIGNATURES:
        if data.startswith(signature):
            encoding = name
            break
    else:
        declared = _DECLARED_ENCODING.match(data[:1024])
        if declared:
            encoding = declared.group(1).decode("ascii")
    try:
        if not getattr(codecs.lookup(encoding), "_is_text_encoding", True):
            raise LookupError(encoding)
        text = data.decode(encoding)
    except (LookupError, UnicodeDecodeError) as error:
        raise _Unusable(f"cannot decode as {encoding}: {error}") from None
    if encoding.startswith(("utf-16", "utf-32")) and text.startswith("\ufeff"):
        text = text[1:]
    return text


def _localName(tag: str) -> str:
    return tag.rsplit("}", 1)[-1] if isinstance(tag, str) else ""


def _gunzip(data: bytes) -> bytes:
    decompressor = zlib.decompressobj(16 + zlib.MAX_WBITS)
    try:
        out = decompressor.decompress(data, MAX_FILE_BYTES + 1)
    except zlib.error as error:
        raise _Unusable(f"bad gzip: {error}") from error
    if len(out) > MAX_FILE_BYTES:
        raise _Unusable(f"over {MAX_FILE_BYTES} bytes decompressed")
    return out


class SitemapReader:
    """Reads a host's sitemap files through the address guard."""

    def __init__(
        self,
        *,
        client: httpx.AsyncClient,
        allowedPorts: Iterable[int] = (),
        resolver: Resolver = resolveHost,
        fileDeadlineSeconds: float = DEFAULT_FILE_DEADLINE_SECONDS,
        totalDeadlineSeconds: float = DEFAULT_TOTAL_DEADLINE_SECONDS,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        """`client` must not follow redirects (`safe_http.newGuardedClient`)."""

        self._http = GuardedHttp(httpClient=client, allowedPorts=allowedPorts, resolver=resolver)
        self._fileDeadlineSeconds = fileDeadlineSeconds
        self._totalDeadlineSeconds = totalDeadlineSeconds
        self._clock = clock

    async def async_urls(self, sitemapUrls: list[str]) -> list[str]:
        """The page URLs the sitemap files `sitemapUrls` list, nested indexes followed (module docstring)."""

        deadline = self._clock() + self._totalDeadlineSeconds
        pages: list[str] = []
        seenPages: set[str] = set()
        seenFiles: set[str] = set()
        queue: list[tuple[str, int]] = [(url, 0) for url in dict.fromkeys(sitemapUrls)]
        filesRead = 0
        while queue and len(pages) < MAX_URLS:
            url, nesting = queue.pop(0)
            if url in seenFiles:
                continue
            seenFiles.add(url)
            if filesRead >= MAX_FILES:
                LOG.info(f"sitemap read stopped at {MAX_FILES} files; not read: {url}")
                break
            remaining = deadline - self._clock()
            if remaining <= 0:
                LOG.info(f"sitemap read stopped after {self._totalDeadlineSeconds} s; not read: {url}")
                break
            filesRead += 1
            try:
                data = await self._async_get(url, min(remaining, self._fileDeadlineSeconds))
                found, nested = parseSitemap(data)
            except _Unusable as unusable:
                LOG.info(f"sitemap skipped url={url}: {unusable}")
                continue
            for page in found:
                if page not in seenPages and len(pages) < MAX_URLS:
                    seenPages.add(page)
                    pages.append(page)
            if nested and nesting >= MAX_NESTING:
                LOG.info(f"sitemap index url={url} nests deeper than {MAX_NESTING}: {len(nested)} files not read")
            elif nested:
                queue.extend((child, nesting + 1) for child in nested)
            LOG.info(f"sitemap read url={url} pages={len(found)} nested={len(nested)} nesting={nesting}")
        if len(pages) >= MAX_URLS:
            LOG.info(f"sitemap read stopped at {MAX_URLS} page URLs")
        return pages

    async def _async_get(self, url: str, deadlineSeconds: float) -> bytes:
        try:
            async with asyncio.timeout(deadlineSeconds):
                async with self._http.async_get(
                    url,
                    headers={"User-Agent": HTTP_USER_AGENT},
                    timeout=FETCH_TIMEOUT_SECONDS,
                    maxRedirects=MAX_REDIRECTS,
                ) as (_, response):
                    if not 200 <= response.status_code < 300:
                        raise _Unusable(f"HTTP {response.status_code}")
                    data = await readBody(response, MAX_FILE_BYTES)
        except TimeoutError as error:
            raise _Unusable(f"no answer within {deadlineSeconds:g} s") from error
        except RefusedTarget as error:
            raise _Unusable(f"refused: {error}") from error
        except UnreadableBody as error:
            raise _Unusable(str(error)) from error
        except (httpx.HTTPError, httpx.InvalidURL) as error:
            raise _Unusable(f"{type(error).__name__}: {error}") from error
        return _gunzip(data) if data.startswith(_GZIP_MAGIC) else data
