"""HTML to links and heading-aware chunks, with `selectolax`'s lexbor parser (APP_DESIGN.md section 2.2).

`extractPage` reads one HTML page:

- **Links** come from the whole page, navigation included, since a
  documentation site's navigation is how a crawl finds its pages. Each is made
  absolute against the page URL (or its `<base href>`), loses its fragment,
  and is kept only when it is http(s) on the page's own host: `frontier`
  applies the crawl's full scope (host and path prefix, robots.txt). A page
  keeps at most `maxLinks` links of at most `MAX_LINK_CHARS` characters each,
  in page order; malformed hrefs are dropped.
- **Main content** is the first `<main>`, `<article>` or `[role=main]`, else
  the body, with navigation, footers, scripts, styles and other non-content
  elements removed.
- **Chunks** follow the headings: each chunk lies under one heading path (the
  text of its enclosing h1..h6, without the `a.headerlink` permalink anchor
  Sphinx and MkDocs put in it), and a heading always starts a new chunk.
  Blocks of one section are packed into a chunk up to `maxChunkChars`. A
  paragraph longer than that is split at whitespace; a table or a `<pre>`
  block is never split, so it may make a chunk longer than the bound on its
  own. The walk keeps its own stack, so no nesting depth exhausts Python's.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import Optional, Union
from urllib.parse import urldefrag, urljoin, urlsplit

from selectolax.lexbor import LexborHTMLParser, LexborNode

LOG = logging.getLogger(__name__)

DEFAULT_MAX_CHUNK_CHARS = 2000
DEFAULT_MAX_LINKS = 1000
MAX_LINK_CHARS = 2048

# Elements that are never content.
_DROPPED = (
    "script",
    "style",
    "noscript",
    "template",
    "nav",
    "footer",
    "iframe",
    "svg",
    "canvas",
    "[role=navigation]",
    "[role=contentinfo]",
    # Sphinx's and MkDocs's permalink anchor beside each heading (`¶`): not
    # part of the heading's text or the page's content.
    "a.headerlink",
)
_MAIN_CONTENT = ("main", "article", "[role=main]")
_HEADING_LEVELS = {"h1": 1, "h2": 2, "h3": 3, "h4": 4, "h5": 5, "h6": 6}
# Elements whose text runs on with the text around them; every other element is a block.
_INLINE = frozenset(
    {
        "a",
        "abbr",
        "b",
        "bdi",
        "bdo",
        "cite",
        "code",
        "data",
        "del",
        "dfn",
        "em",
        "i",
        "img",
        "ins",
        "kbd",
        "label",
        "mark",
        "q",
        "s",
        "samp",
        "small",
        "span",
        "strong",
        "sub",
        "sup",
        "time",
        "u",
        "var",
        "wbr",
    }
)
_TEXT_NODE = "-text"
# A stack marker of `_BlockWalker.walk`: the end of a block element.
_FLUSH = object()
_LINK_SCHEMES = ("http", "https")


@dataclass(frozen=True)
class Chunk:
    headingPath: tuple[str, ...]
    text: str


@dataclass(frozen=True)
class PageExtraction:
    title: str
    chunks: tuple[Chunk, ...]
    links: tuple[str, ...]


@dataclass(frozen=True)
class _Block:
    headingPath: tuple[str, ...]
    text: str
    # A table or a <pre> block, which is never split.
    atomic: bool


def extractPage(
    html: str,
    *,
    pageUrl: str,
    maxChunkChars: int = DEFAULT_MAX_CHUNK_CHARS,
    maxLinks: int = DEFAULT_MAX_LINKS,
) -> PageExtraction:
    """The title, chunks and in-host links of the HTML page served at `pageUrl`."""

    if maxChunkChars < 1:
        raise ValueError(f"maxChunkChars must be at least 1, got {maxChunkChars}")
    if maxLinks < 0:
        raise ValueError(f"maxLinks must not be negative, got {maxLinks}")
    tree = LexborHTMLParser(html)
    links = _links(tree, pageUrl, maxLinks)
    title = _normalize(tree.css_first("title").text(deep=True)) if tree.css_first("title") is not None else ""
    for selector in _DROPPED:
        for node in tree.css(selector):
            node.decompose()
    content = _mainContent(tree)
    blocks: list[_Block] = []
    if content is not None:
        walker = _BlockWalker()
        walker.walk(content)
        walker.flushInline()
        blocks = walker.blocks
        if not title:
            title = walker.firstHeading
    return PageExtraction(title=title, chunks=tuple(_packChunks(blocks, maxChunkChars)), links=tuple(links))


def _links(tree: LexborHTMLParser, pageUrl: str, maxLinks: int) -> list[str]:
    base = pageUrl
    baseNode = tree.css_first("base[href]")
    if baseNode is not None:
        try:
            base = urljoin(pageUrl, (baseNode.attributes.get("href") or "").strip())
        except ValueError:
            base = pageUrl
    pageHost = urlsplit(pageUrl).netloc.lower()
    seen: set[str] = set()
    links: list[str] = []
    dropped = 0
    for anchor in tree.css("a[href]"):
        href = (anchor.attributes.get("href") or "").strip()
        if not href:
            continue
        try:
            absolute, _ = urldefrag(urljoin(base, href))
            parts = urlsplit(absolute)
        except ValueError:
            continue
        if parts.scheme not in _LINK_SCHEMES or parts.netloc.lower() != pageHost or absolute in seen:
            continue
        if len(absolute) > MAX_LINK_CHARS or len(links) >= maxLinks:
            dropped += 1
            continue
        seen.add(absolute)
        links.append(absolute)
    if dropped:
        LOG.info(f"extract dropped {dropped} links of {pageUrl}: over {maxLinks} links or {MAX_LINK_CHARS} characters")
    return links


def _mainContent(tree: LexborHTMLParser) -> Optional[LexborNode]:
    for selector in _MAIN_CONTENT:
        node = tree.css_first(selector)
        if node is not None:
            return node
    return tree.body


def _normalize(text: str) -> str:
    return " ".join(text.split())


class _BlockWalker:
    """Walks content in document order into blocks, tracking the heading path."""

    def __init__(self) -> None:
        self.blocks: list[_Block] = []
        self.firstHeading = ""
        self._headings: list[tuple[int, str]] = []
        self._inline: list[str] = []

    def walk(self, root: LexborNode) -> None:
        """Visit `root`'s descendants in document order, with an explicit stack instead of recursion."""

        # Each entry is a node to visit, or _FLUSH: end the inline run there.
        stack: list[Union[LexborNode, object]] = list(reversed(list(root.iter(include_text=True))))
        while stack:
            child = stack.pop()
            if child is _FLUSH:
                self.flushInline()
                continue
            tag = child.tag
            if tag == _TEXT_NODE:
                self._inline.append(child.text(deep=True))
            elif tag.startswith(("-", "_", "!")):
                continue
            elif tag in _HEADING_LEVELS:
                self.flushInline()
                self._enterHeading(_HEADING_LEVELS[tag], _normalize(child.text(deep=True)))
            elif tag == "pre":
                self.flushInline()
                self._addBlock(child.text(deep=True).strip("\n"), atomic=True)
            elif tag == "table":
                self.flushInline()
                self._addBlock(_tableText(child), atomic=True)
            elif tag == "br":
                self._inline.append(" ")
            elif tag in _INLINE:
                stack.extend(reversed(list(child.iter(include_text=True))))
            else:
                self.flushInline()
                stack.append(_FLUSH)
                stack.extend(reversed(list(child.iter(include_text=True))))

    def flushInline(self) -> None:
        text = _normalize("".join(self._inline))
        self._inline.clear()
        if text:
            self._addBlock(text, atomic=False)

    def _enterHeading(self, level: int, text: str) -> None:
        if not text:
            return
        if not self.firstHeading:
            self.firstHeading = text
        while self._headings and self._headings[-1][0] >= level:
            self._headings.pop()
        self._headings.append((level, text))

    def _addBlock(self, text: str, *, atomic: bool) -> None:
        if text.strip():
            self.blocks.append(_Block(tuple(heading for _, heading in self._headings), text, atomic))


def _tableText(table: LexborNode) -> str:
    lines: list[str] = []
    caption = table.css_first("caption")
    if caption is not None and _normalize(caption.text(deep=True)):
        lines.append(_normalize(caption.text(deep=True)))
    for row in table.css("tr"):
        cells = [_normalize(cell.text(deep=True)) for cell in row.iter() if cell.tag in ("th", "td")]
        if any(cells):
            lines.append(" | ".join(cells))
    return "\n".join(lines)


def packParagraphs(headingPath: tuple[str, ...], paragraphs: list[str], maxChunkChars: int) -> list[Chunk]:
    """Prose paragraphs under one heading path, packed as a page's are: at most `maxChunkChars` a chunk.

    For a document that is not HTML (`pdf_extraction`), so its chunks follow the same size limits.
    """

    if maxChunkChars < 1:
        raise ValueError(f"maxChunkChars must be at least 1, got {maxChunkChars}")
    blocks = [_Block(headingPath, text, atomic=False) for text in (_normalize(p) for p in paragraphs) if text]
    return _packChunks(blocks, maxChunkChars)


def _packChunks(blocks: list[_Block], maxChunkChars: int) -> list[Chunk]:
    chunks: list[Chunk] = []
    current: list[str] = []
    currentLength = 0
    currentPath: Optional[tuple[str, ...]] = None

    def flush() -> None:
        nonlocal currentLength
        if current:
            chunks.append(Chunk(headingPath=currentPath or (), text="\n\n".join(current)))
            current.clear()
        currentLength = 0

    for block in blocks:
        if block.headingPath != currentPath:
            flush()
            currentPath = block.headingPath
        pieces = [block.text] if block.atomic else _splitText(block.text, maxChunkChars)
        for piece in pieces:
            added = len(piece) + (2 if current else 0)
            if current and currentLength + added > maxChunkChars:
                flush()
                added = len(piece)
            current.append(piece)
            currentLength += added
    flush()
    return chunks


def _splitText(text: str, maxChunkChars: int) -> list[str]:
    """`text` in pieces of at most `maxChunkChars`, cut at whitespace (a longer word is cut where it must be)."""

    if len(text) <= maxChunkChars:
        return [text]
    pieces: list[str] = []
    current = ""
    for word in text.split(" "):
        while len(word) > maxChunkChars:
            if current:
                pieces.append(current)
                current = ""
            pieces.append(word[:maxChunkChars])
            word = word[maxChunkChars:]
        if not word:
            continue
        candidate = f"{current} {word}" if current else word
        if len(candidate) > maxChunkChars:
            pieces.append(current)
            current = word
        else:
            current = candidate
    if current:
        pieces.append(current)
    return pieces
