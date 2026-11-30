"""`extract`: turns a fetched page into links and chunks (APP_DESIGN.md sections 2.2 and 2.3).

On the web (`--site web`, the default) `PageExtractor` takes the `FetchResult`
`fetch` handed over:

- A redirect (outcome `REDIRECT`) is not read: `frontier` gets `PageLinks`
  with outcome `REDIRECT` and the target as its one link, and `embed` gets
  nothing. A target longer than `MAX_LINK_CHARS` (2,048, the cap on a link)
  is dropped as a long link is: `PageLinks` outcome `FAILED`, no link.
- A page whose content type is neither HTML nor PDF is not read: `frontier`
  gets `PageLinks` with outcome `SKIPPED` (unsupported type) and no links,
  and `embed` gets nothing.
- An HTML page is read from its `raw_page_ref`; its URL is the raw object's
  `url` metadata, which `fetch` wrote, and decoded with its charset when that
  names a text codec, else as utf-8. `html_extraction.extractPage` makes its
  links (at most `--max_links_per_page`) and heading-aware chunks (at most
  `--max_chunk_chars` each, tables and code never split). The chunks are written to
  `gs://<bucket>/indexes/<index_id>/chunks/<url_hash>.json` (format below),
  then `frontier` gets `PageLinks` with outcome `OK` and the links, and
  `embed` gets a `ChunkBatch` referring to the chunks object. A page with no
  text still gets a chunks object, with no chunks, and its `ChunkBatch`. Both
  messages echo the `FetchResult`'s dispatch attempt.
- A PDF document (`application/pdf`) is read the same way and
  `pdf_extraction.extractPdf` makes its chunks, in a worker thread: one page
  at a time, its heading path from the document's outline or `Page N`, and
  no links. Its chunks object and `ChunkBatch` are written as an HTML page's,
  and `frontier` gets `PageLinks` with outcome `OK` and no links. An
  encrypted or malformed document, or one with no text, is logged with the
  reason and skipped like an unsupported type.

The chunks object is JSON:

    {"url": <page URL>, "title": <page title>,
     "chunks": [{"title": <page title>, "heading_path": [<h1>, <h2>, ...], "text": <text>}, ...]}

Idempotency (section 2.4): the chunks object is named by the URL hash, and
both emits are made inside the delivery, keyed on `currentMessageId()`. A GCS
failure raises, so the delivery is retried. The bucket is read and written
with the credential of the operator's workload connection (`--connection_id`,
section 5).

`--site synthetic` keeps #8875's placeholder for the shape tests: it waits
`extract_ms`, then sends the synthetic page's links and a synthetic chunk
reference.
"""

from __future__ import annotations

import argparse
import asyncio
import codecs
import json
import logging
from dataclasses import dataclass
from email.message import Message
from typing import Optional

import httpx

from lumecode.test_apps.doc_search import doc_search_pb2
from lumecode.test_apps.doc_search import synthetic_site
from lumecode.test_apps.doc_search.crawl_constants import (
    OUTCOME_FAILED,
    OUTCOME_OK,
    OUTCOME_REDIRECT,
    OUTCOME_SKIPPED,
    SITE_SYNTHETIC,
    SITE_WEB,
)
from lumecode.test_apps.doc_search.gcs_objects import GcsObjects, chunksObjectName, parseGsRef
from lumecode.test_apps.doc_search.html_extraction import (
    DEFAULT_MAX_CHUNK_CHARS,
    DEFAULT_MAX_LINKS,
    MAX_LINK_CHARS,
    PageExtraction,
    extractPage,
)
from lumecode.test_apps.doc_search.pdf_extraction import PDF_CONTENT_TYPE, UnreadablePdf, extractPdf
from lumesof.actgraph import Operator, Proto, googleCredentials, operator_ports

LOG = logging.getLogger(__name__)

HTML_CONTENT_TYPES = frozenset({"text/html", "application/xhtml+xml"})
CHUNKS_CONTENT_TYPE = "application/json"
_GCS_TIMEOUT_SECONDS = 60.0


@dataclass(frozen=True)
class ExtractOutput:
    links: doc_search_pb2.PageLinks
    # None for a page that was skipped.
    chunks: Optional[doc_search_pb2.ChunkBatch]


def _contentType(header: str) -> tuple[str, object]:
    """The media type and charset of a Content-Type header value."""

    message = Message()
    message["content-type"] = header or ""
    return message.get_content_type().lower(), message.get_param("charset")


class PageExtractor:
    """Reads a fetched page from the bucket and writes its chunks there."""

    def __init__(
        self,
        *,
        objects: GcsObjects,
        maxChunkChars: int = DEFAULT_MAX_CHUNK_CHARS,
        maxLinks: int = DEFAULT_MAX_LINKS,
    ) -> None:
        if maxChunkChars < 1:
            raise ValueError(f"maxChunkChars must be at least 1, got {maxChunkChars}")
        if maxLinks < 0:
            raise ValueError(f"maxLinks must not be negative, got {maxLinks}")
        self._objects = objects
        self._maxChunkChars = maxChunkChars
        self._maxLinks = maxLinks

    async def async_extract(self, page: doc_search_pb2.FetchResult) -> ExtractOutput:
        if page.outcome == OUTCOME_REDIRECT and len(page.redirect_url) > MAX_LINK_CHARS:
            # Over the link cap, as a long link is: the target is not followed.
            LOG.info(
                f"extract drops a redirect index_id={page.index_id} url_hash={page.url_hash}: its target is "
                f"{len(page.redirect_url)} characters, over {MAX_LINK_CHARS}"
            )
            return ExtractOutput(
                links=doc_search_pb2.PageLinks(
                    index_id=page.index_id,
                    url_hash=page.url_hash,
                    depth=page.depth,
                    outcome=OUTCOME_FAILED,
                    attempt=page.attempt,
                ),
                chunks=None,
            )
        if page.outcome == OUTCOME_REDIRECT:
            LOG.info(f"extract passes on a redirect index_id={page.index_id} url_hash={page.url_hash} to={page.redirect_url}")
            return ExtractOutput(
                links=doc_search_pb2.PageLinks(
                    index_id=page.index_id,
                    url_hash=page.url_hash,
                    depth=page.depth,
                    outcome=OUTCOME_REDIRECT,
                    links=[page.redirect_url],
                    attempt=page.attempt,
                ),
                chunks=None,
            )
        mediaType, _ = _contentType(page.content_type)
        if mediaType not in HTML_CONTENT_TYPES and mediaType != PDF_CONTENT_TYPE:
            return self._skipped(page, f"unsupported type content_type={page.content_type!r}")
        bucket, rawName = parseGsRef(page.raw_page_ref)
        if bucket != self._objects.bucket:
            raise ValueError(f"raw page {page.raw_page_ref} is not in this operator's bucket {self._objects.bucket}")
        raw = await self._objects.async_read(rawName)
        url = raw.metadata.get("url")
        if not url:
            raise ValueError(f"raw page {page.raw_page_ref} has no url metadata")
        extraction: PageExtraction
        if mediaType == PDF_CONTENT_TYPE:
            try:
                extraction = await asyncio.to_thread(
                    extractPdf, raw.data, pageUrl=url, maxChunkChars=self._maxChunkChars
                )
            except UnreadablePdf as unreadable:
                return self._skipped(page, f"unreadable pdf: {unreadable} url={url}")
        else:
            _, charset = _contentType(raw.contentType or page.content_type)
            html = raw.data.decode(_codec(charset), errors="replace")
            extraction = extractPage(html, pageUrl=url, maxChunkChars=self._maxChunkChars, maxLinks=self._maxLinks)
        document = {
            "url": url,
            "title": extraction.title,
            "chunks": [
                {"title": extraction.title, "heading_path": list(chunk.headingPath), "text": chunk.text}
                for chunk in extraction.chunks
            ],
        }
        chunksRef = await self._objects.async_write(
            chunksObjectName(page.index_id, page.url_hash),
            json.dumps(document, ensure_ascii=False).encode("utf-8"),
            contentType=CHUNKS_CONTENT_TYPE,
        )
        return ExtractOutput(
            links=doc_search_pb2.PageLinks(
                index_id=page.index_id,
                url_hash=page.url_hash,
                depth=page.depth,
                outcome=OUTCOME_OK,
                links=list(extraction.links),
                attempt=page.attempt,
            ),
            chunks=doc_search_pb2.ChunkBatch(
                index_id=page.index_id,
                url_hash=page.url_hash,
                url=url,
                chunks_ref=chunksRef,
                attempt=page.attempt,
            ),
        )

    @staticmethod
    def _skipped(page: doc_search_pb2.FetchResult, reason: str) -> ExtractOutput:
        LOG.info(f"extract skipped index_id={page.index_id} url_hash={page.url_hash} reason={reason}")
        return ExtractOutput(
            links=doc_search_pb2.PageLinks(
                index_id=page.index_id,
                url_hash=page.url_hash,
                depth=page.depth,
                outcome=OUTCOME_SKIPPED,
                attempt=page.attempt,
            ),
            chunks=None,
        )


def _codec(charset: object) -> str:
    """A text codec for the page's `charset` parameter, else utf-8.

    The parameter is the site's: it may be an RFC 2231 tuple, unknown, a
    bytes-to-bytes codec, or a codec that cannot decode with `replace`.
    """

    if isinstance(charset, str) and charset:
        try:
            info = codecs.lookup(charset)
            if getattr(info, "_is_text_encoding", True):
                # Some codecs refuse `replace` or any input only once given bytes.
                b"<html>".decode(info.name, "replace")
                return info.name
        except Exception:  # noqa: BLE001 - any failure of a site-chosen codec means utf-8
            pass
    return "utf-8"


@operator_ports(
    {
        "ingress": [
            {
                "name": "page",
                "serialization_format": Proto.opnet_types.OpNetPayloadType.PROTO,
                "type_url": doc_search_pb2.FetchResult.DESCRIPTOR.full_name,
            },
        ],
        "egress": [
            {
                "name": "links",
                "serialization_format": Proto.opnet_types.OpNetPayloadType.PROTO,
                "type_url": doc_search_pb2.PageLinks.DESCRIPTOR.full_name,
            },
            {
                "name": "chunks",
                "serialization_format": Proto.opnet_types.OpNetPayloadType.PROTO,
                "type_url": doc_search_pb2.ChunkBatch.DESCRIPTOR.full_name,
            },
        ],
    }
)
class ExtractOperator(Operator):
    def __init__(
        self,
        *,
        site: str = SITE_WEB,
        connection_id: str = "",
        bucket: str = "",
        max_chunk_chars: int = DEFAULT_MAX_CHUNK_CHARS,
        max_links_per_page: int = DEFAULT_MAX_LINKS,
        extract_ms: int = 0,
        extractor: Optional[PageExtractor] = None,
    ) -> None:
        """`extractor`, when given, replaces the one built from the connection and bucket (tests)."""

        super().__init__()
        if site not in (SITE_WEB, SITE_SYNTHETIC):
            raise ValueError(f"--site must be {SITE_WEB} or {SITE_SYNTHETIC}, got {site!r}")
        if site == SITE_WEB and extractor is None and (not connection_id or not bucket):
            raise ValueError("extract on the web needs --connection_id and --bucket")
        self._site = site
        self._connectionId = connection_id
        self._bucket = bucket
        self._maxChunkChars = max_chunk_chars
        self._maxLinks = max_links_per_page
        self._extractMs = extract_ms
        self._extractor = extractor
        self._extractorLock = asyncio.Lock()

    @classmethod
    def defineInitArgs(cls, parser: argparse.ArgumentParser) -> None:
        parser.add_argument("--site", choices=(SITE_WEB, SITE_SYNTHETIC), default=SITE_WEB)
        parser.add_argument("--connection_id", default="")
        parser.add_argument("--bucket", default="")
        parser.add_argument("--max_chunk_chars", type=int, default=DEFAULT_MAX_CHUNK_CHARS)
        parser.add_argument("--max_links_per_page", type=int, default=DEFAULT_MAX_LINKS)
        parser.add_argument("--extract_ms", type=int, default=0)

    @Operator.on_ingress("page")
    async def async_handlePage(self, *, input_port: str, message):
        del input_port
        if not isinstance(message, doc_search_pb2.FetchResult):
            raise TypeError(f"ExtractOperator expects FetchResult, got {type(message).__name__}")
        if self._site == SITE_SYNTHETIC:
            output = await self._async_extractSynthetic(message)
        else:
            output = await (await self._async_pageExtractor()).async_extract(message)
        await self.async_emit(output_port="links", message=output.links)
        if output.chunks is not None:
            await self.async_emit(output_port="chunks", message=output.chunks)
        LOG.info(
            f"extract handled index_id={message.index_id} url_hash={message.url_hash} "
            f"outcome={output.links.outcome} links={len(output.links.links)} "
            f"attempt={self.currentDeliveryAttempt()}"
        )
        return Proto.opnet_types.Result(ok=True)

    async def _async_pageExtractor(self) -> PageExtractor:
        if self._extractor is None:
            async with self._extractorLock:
                if self._extractor is None:
                    # googleCredentials refuses a thread with a running event loop.
                    credentials = await asyncio.to_thread(googleCredentials, self._connectionId)
                    self._extractor = PageExtractor(
                        objects=GcsObjects(
                            bucket=self._bucket,
                            credentials=credentials,
                            httpClient=httpx.AsyncClient(timeout=_GCS_TIMEOUT_SECONDS),
                        ),
                        maxChunkChars=self._maxChunkChars,
                        maxLinks=self._maxLinks,
                    )
        return self._extractor

    async def _async_extractSynthetic(self, message: doc_search_pb2.FetchResult) -> ExtractOutput:
        if self._extractMs > 0:
            await asyncio.sleep(self._extractMs / 1000)
        url = message.raw_page_ref
        return ExtractOutput(
            links=doc_search_pb2.PageLinks(
                index_id=message.index_id,
                url_hash=message.url_hash,
                depth=message.depth,
                outcome=OUTCOME_OK,
                links=synthetic_site.pageLinks(url),
                attempt=message.attempt,
            ),
            chunks=doc_search_pb2.ChunkBatch(
                index_id=message.index_id,
                url_hash=message.url_hash,
                url=url,
                chunks_ref=f"synthetic-chunks/{message.index_id}/{message.url_hash}",
                attempt=message.attempt,
            ),
        )


def main(argv: Optional[list[str]] = None) -> None:
    """Entrypoint: parse argv (including any operator init args) and run."""
    ExtractOperator.runMain(argv)


if __name__ == "__main__":
    main()
