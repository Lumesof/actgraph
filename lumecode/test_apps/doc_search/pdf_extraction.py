"""PDF to heading-aware chunks, with `pypdf` (APP_DESIGN.md section 2.2).

`extractPdf` reads one PDF document into the same structure as an HTML page
(`html_extraction.PageExtraction`):

- **Title**: the document's metadata title, else the first non-empty line of
  its first page, else the file name of its URL.
- **Heading path**: from the document's outline (bookmarks) when it has one.
  Each outline entry covers the pages from the one it points at up to the next
  entry's; a page's heading path is the titles from the outline's root down to
  the last entry starting on or before it (on a page where several start, the
  last of them). A page before the first entry, or every page of a document
  with no outline, has the path `("Page N",)`, N counting from 1.
- **Chunks**: each page on its own, its text split into paragraphs at blank
  lines and packed by `html_extraction.packParagraphs`, so a chunk is at most
  `maxChunkChars` long and never spans two pages.
- **Links**: none. A PDF contributes no links to the crawl.

A document that cannot be read -- encrypted with a user password (one
restricted only by an owner password opens with the empty password and is
read), malformed, or with no text on any page (a scan) -- raises
`UnreadablePdf` with the reason; `extract` logs it and skips the page. A page
whose text cannot be extracted counts as empty.
"""

from __future__ import annotations

import io
import logging
from typing import Optional
from urllib.parse import unquote, urlsplit

from pypdf import PasswordType, PdfReader
from pypdf.generic import Destination

from lumecode.test_apps.doc_search.html_extraction import (
    DEFAULT_MAX_CHUNK_CHARS,
    Chunk,
    PageExtraction,
    packParagraphs,
)

LOG = logging.getLogger(__name__)

PDF_CONTENT_TYPE = "application/pdf"
#: Outline entries read at most; a hostile document's outline is not walked further.
MAX_OUTLINE_ENTRIES = 10_000


class UnreadablePdf(Exception):
    """The document yields no text; its message is the reason."""


def extractPdf(data: bytes, *, pageUrl: str, maxChunkChars: int = DEFAULT_MAX_CHUNK_CHARS) -> PageExtraction:
    """The title and chunks of the PDF document served at `pageUrl`; raises `UnreadablePdf`."""

    if maxChunkChars < 1:
        raise ValueError(f"maxChunkChars must be at least 1, got {maxChunkChars}")
    # The document is the site's: pypdf may raise anything on a malformed one.
    try:
        reader = PdfReader(io.BytesIO(data))
        # A document encrypted only to restrict permissions (owner password) opens
        # with the empty user password; only one that stays locked is skipped.
        if reader.is_encrypted and reader.decrypt("") == PasswordType.NOT_DECRYPTED:
            raise UnreadablePdf("encrypted")
        pageTexts = [_pageText(reader, number) for number in range(len(reader.pages))]
        metadataTitle = _metadataTitle(reader)
        starts = _outlineStarts(reader)
    except UnreadablePdf:
        raise
    except Exception as error:  # noqa: BLE001 - any failure to parse the site's document skips it
        raise UnreadablePdf(f"malformed: {type(error).__name__}: {error}") from error
    if not any(text.strip() for text in pageTexts):
        raise UnreadablePdf(f"no text on any of its {len(pageTexts)} pages")
    title = metadataTitle or _firstLine(pageTexts[0]) or _fileName(pageUrl)
    chunks: list[Chunk] = []
    for number, text in enumerate(pageTexts):
        headingPath = _headingPath(starts, number) or (f"Page {number + 1}",)
        chunks.extend(packParagraphs(headingPath, _paragraphs(text), maxChunkChars))
    return PageExtraction(title=title, chunks=tuple(chunks), links=())


def _pageText(reader: PdfReader, number: int) -> str:
    try:
        return reader.pages[number].extract_text() or ""
    except Exception as error:  # noqa: BLE001 - one unreadable page does not lose the others
        LOG.info(f"pdf page {number + 1} has no extractable text: {type(error).__name__}: {error}")
        return ""


def _metadataTitle(reader: PdfReader) -> str:
    metadata = reader.metadata
    title = metadata.title if metadata is not None else None
    return " ".join(str(title).split()) if title else ""


def _outlineStarts(reader: PdfReader) -> list[tuple[int, tuple[str, ...]]]:
    """(first page index, heading path) of each outline entry that points at a page, in page then outline order."""

    starts: list[tuple[int, tuple[str, ...]]] = []
    seen = 0
    # Each frame: the entries of one outline level, the path of their parent, and
    # the path of the level's latest entry (the parent of a nested list after it).
    # pypdf puts an entry's children in a list right after the entry.
    frames: list[list] = [[iter(reader.outline), (), ()]]
    while frames and seen < MAX_OUTLINE_ENTRIES:
        frame = frames[-1]
        item = next(frame[0], None)
        if item is None:
            frames.pop()
            continue
        seen += 1
        if isinstance(item, list):
            frames.append([iter(item), frame[2] or frame[1], ()])
            continue
        if not isinstance(item, Destination):
            continue
        title = " ".join(str(item.title or "").split())
        if not title:
            continue
        path = frame[1] + (title,)
        frame[2] = path
        page = reader.get_destination_page_number(item)
        if page is not None and page >= 0:
            starts.append((page, path))
    starts.sort(key=lambda start: start[0])
    return starts


def _headingPath(starts: list[tuple[int, tuple[str, ...]]], page: int) -> Optional[tuple[str, ...]]:
    path: Optional[tuple[str, ...]] = None
    for startPage, startPath in starts:
        if startPage > page:
            break
        path = startPath
    return path


def _paragraphs(text: str) -> list[str]:
    paragraphs: list[str] = []
    current: list[str] = []
    for line in text.splitlines():
        if line.strip():
            current.append(line)
        elif current:
            paragraphs.append(" ".join(current))
            current = []
    if current:
        paragraphs.append(" ".join(current))
    return paragraphs


def _firstLine(text: str) -> str:
    for line in text.splitlines():
        if line.strip():
            return " ".join(line.split())
    return ""


def _fileName(url: str) -> str:
    path = urlsplit(url).path
    name = unquote(path.rsplit("/", 1)[-1]) if path else ""
    return name or url
