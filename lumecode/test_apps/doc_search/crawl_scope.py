"""Crawl URLs: normalisation, the URL hash, and the same-site scope (APP_DESIGN.md section 2.6).

An index's scope is the host of its start URL and the start URL's directory:
the path up to and including its last `/`. A URL is in scope when it is http or
https on the same host (port included) and its path starts with that prefix.
The URL hash `frontier` deduplicates by (section 4) is the SHA-256 of the
normalised URL; `FetchTask.url_hash` carries it as hex.

Normalisation removes dot segments from every URL's path (RFC 3986 section
5.2.4), an absolute URL's included: `urljoin` does it only while resolving a
relative reference, so `https://h/docs/../admin` would otherwise stay in the
`/docs/` scope while a server serves `/admin`. A segment that is `.` or `..`
once its percent-encoded dots (`%2e`, `%2E`) are decoded counts as one, as many
servers decode them before resolving the path; a segment such as `a..b` is
kept as it is. A segment that hides a dot segment behind an encoded or
backslash separator (`..%2Fadmin`, `%2e%2e%2fadmin`, `..%5Cadmin`,
`..\\admin`: a server that decodes `%2F` or treats `\\` as `/` would climb
out of the scope) makes the URL not crawlable (`normaliseUrl` answers None);
an encoded slash beside anything else (`/wiki/AC%2FDC`) is left as it is.

A dot segment carrying path parameters (`..;`, `..;x`, `.;`, `%2e%2e;`) also
makes the URL not crawlable (`normaliseUrl` answers None): servlet containers
drop a segment's `;...` before resolving the path, so `/docs/..;/admin` is
served as `/admin`. Such a segment is never resolved here. Parameters on any
other segment (`/docs/a;v=1/b`) are kept.
"""

from __future__ import annotations

import hashlib
import re
from dataclasses import dataclass
from typing import Optional
from urllib.parse import urljoin, urlsplit, urlunsplit

_SCHEMES = ("http", "https")
#: The longest host name DNS allows. A longer host -- or host and kept `:port`, which is what
#: `tab_indexes.scope_host` stores -- is not crawlable.
MAX_HOST_CHARS = 253
_DEFAULT_PORTS = {"http": 80, "https": 443}


@dataclass(frozen=True)
class CrawlScope:
    """The host and path prefix a crawl stays within."""

    host: str
    pathPrefix: str

    def contains(self, normalisedUrl: str) -> bool:
        parts = urlsplit(normalisedUrl)
        return parts.scheme in _SCHEMES and parts.netloc == self.host and parts.path.startswith(self.pathPrefix)


def normaliseUrl(url: str, *, base: Optional[str] = None) -> Optional[str]:
    """`url` (resolved against `base` when given) in canonical form, or None when it is not a crawlable URL.

    Canonical: lower-case scheme and host, no default port, no fragment, no
    user info, and `/` for an empty path. The query is kept.
    """

    try:
        resolved = urljoin(base, url.strip()) if base else url.strip()
        parts = urlsplit(resolved)
        port = parts.port
    except ValueError:
        return None
    scheme = parts.scheme.lower()
    host = (parts.hostname or "").lower()
    if scheme not in _SCHEMES or not host:
        return None
    netloc = host if port is None or port == _DEFAULT_PORTS[scheme] else f"{host}:{port}"
    if len(netloc) > MAX_HOST_CHARS:
        return None
    path = parts.path or "/"
    if _hidesDotSegment(path):
        return None
    return urlunsplit((scheme, netloc, removeDotSegments(path), parts.query, ""))


# Separators a server may decode or accept inside a path segment.
_HIDDEN_SEPARATORS = re.compile(r"%2[fF]|%5[cC]|\\")


def _isDotSegment(segment: str) -> bool:
    """Whether `segment` is `.` or `..` once its encoded dots are decoded and its `;` path parameters dropped."""

    return segment.replace("%2e", ".").replace("%2E", ".").split(";", 1)[0] in (".", "..")


def _hidesDotSegment(path: str) -> bool:
    """Whether a segment of `path` hides a dot segment: behind `%2F`, `%5C` or `\\`, or behind `;` parameters."""

    for segment in path.split("/"):
        pieces = _HIDDEN_SEPARATORS.split(segment)
        if len(pieces) > 1 and any(_isDotSegment(piece) for piece in pieces):
            return True
        if ";" in segment and _isDotSegment(segment):
            return True
    return False


def removeDotSegments(path: str) -> str:
    """An absolute `path` without its `.` and `..` segments (RFC 3986 section 5.2.4), encoded dots included."""

    segments = path.split("/")[1:]
    output: list[str] = []
    for index, segment in enumerate(segments):
        last = index == len(segments) - 1
        decoded = segment.replace("%2e", ".").replace("%2E", ".")
        if decoded == ".":
            if last:
                output.append("")
        elif decoded == "..":
            if output:
                output.pop()
            if last:
                output.append("")
        else:
            output.append(segment)
    return "/" + "/".join(output)


def scopeOf(normalisedStartUrl: str) -> CrawlScope:
    """The scope of a crawl from `normalisedStartUrl`."""

    parts = urlsplit(normalisedStartUrl)
    return CrawlScope(host=parts.netloc, pathPrefix=parts.path[: parts.path.rfind("/") + 1])


def urlHash(normalisedUrl: str) -> bytes:
    """`tab_urls.url_hash`: the SHA-256 of the normalised URL."""

    return hashlib.sha256(normalisedUrl.encode("utf-8")).digest()
