"""`fetch` and `extract` on the web, against a local HTTP site and an in-memory GCS.

The site is a real HTTP/1.1 server on a Unix socket, which httpx reaches
through its own transport (`AsyncHTTPTransport(uds=...)`), wrapped to record
the URL, `Host` and SNI each request is sent with (and to answer the few
https requests itself, since the site speaks no TLS). Names resolve through a
fake resolver, never real DNS. The bucket is `FakeGcs` behind
`httpx.MockTransport`. The fetcher, the extractor, the GCS
client and the operators' handlers are the real ones; the operators' emits
are captured where they would go to the sidecar.
"""

from __future__ import annotations

import asyncio
import gzip
import json
import logging
import os
import tempfile
import threading
import unittest
from dataclasses import dataclass, field
from typing import Optional

import httpcore
import httpx

from lumecode.test_apps.doc_search import doc_search_pb2
from lumecode.test_apps.doc_search.crawl_constants import OUTCOME_FAILED, OUTCOME_OK, OUTCOME_REDIRECT, OUTCOME_SKIPPED
from lumecode.test_apps.doc_search.extract_operator import ExtractOperator, PageExtractor
from lumecode.test_apps.doc_search.fetch_operator import DEFAULT_MAX_PDF_BYTES, USER_AGENT, FetchOperator, PageFetcher
from lumecode.test_apps.doc_search.gcs_objects import GcsError, GcsObjects
from lumecode.test_apps.doc_search.safe_http import newGuardedClient
from lumecode.test_apps.doc_search.tests.fake_gcs import FakeCredentials, FakeGcs
from lumecode.test_apps.doc_search.tests.pdf_fixtures import buildPdf

_BUCKET = "doc-search-test-bucket"
_TOKEN = "token-1"
_INDEX_ID = "0f1e2d3c-4b5a-5968-8776-a5b4c3d2e1f0"
_SITE_HOST = "docs.example.test"
_SITE = f"http://{_SITE_HOST}"
# The public address the site's name resolves to.
_SITE_ADDRESS = "93.184.216.34"
_MAX_PAGE_BYTES = 4096
# The fetch timeout of the hanging-page test. The page never answers, so the
# timeout always fires; no real work races it.
_HANG_TIMEOUT_SECONDS = 2.0
# Every other test's fetch timeout: never reached.
_TIMEOUT_SECONDS = 60.0

_GUIDE_HTML = """<html><head><title>Guide</title></head><body>
<nav><a href="/docs/">Docs home</a><a href="/docs/b.html#part">B</a></nav>
<main><h1>Guide</h1><p>Start here.</p><h2>Setup</h2><pre>pip install example</pre>
<p>Then read <a href="ref/api.html">the API</a> or <a href="https://elsewhere.test/x">elsewhere</a>.</p></main>
<footer>footer text</footer></body></html>"""

# A whitepaper with an outline; larger than `_MAX_PAGE_BYTES`, which caps HTML pages, not PDF documents.
_PAPER_PDF = buildPdf(
    [["ActGraph whitepaper"], *([f"Section text {number}." for number in range(40)] for _ in range(6))],
    title="ActGraph",
    outline=[("Overview", 1, [("Delivery", 2, [])])],
)
assert len(_PAPER_PDF) > _MAX_PAGE_BYTES, len(_PAPER_PDF)


@dataclass
class _Route:
    status: int = 200
    headers: dict[str, str] = field(default_factory=dict)
    body: bytes = b""
    # Send the body chunked, with no Content-Length.
    chunked: bool = False
    # Never answer.
    hang: bool = False
    # Keep the connection open for another request.
    keepAlive: bool = False


_ROUTES: dict[str, _Route] = {
    "/docs/guide.html": _Route(headers={"Content-Type": "text/html; charset=utf-8"}, body=_GUIDE_HTML.encode()),
    "/docs/moved": _Route(status=301, headers={"Location": "/docs/guide.html"}),
    "/docs/away": _Route(status=302, headers={"Location": "https://elsewhere.test/page"}),
    "/docs/missing": _Route(status=404, body=b"not here"),
    "/docs/manual.pdf": _Route(headers={"Content-Type": "application/pdf"}, body=b"%PDF-1.4 not really"),
    "/docs/paper.pdf": _Route(headers={"Content-Type": "application/pdf"}, body=_PAPER_PDF),
    "/docs/paper-chunked.pdf": _Route(headers={"Content-Type": "application/pdf"}, body=_PAPER_PDF, chunked=True),
    # A server may ignore `Accept-Encoding: identity`. One gzip layer is decoded within the cap.
    "/docs/gzipped.html": _Route(
        headers={"Content-Type": "text/html", "Content-Encoding": "gzip"}, body=gzip.compress(b"<p>gzipped</p>")
    ),
    # 64 MiB of HTML in a few dozen KiB, chunked (no Content-Length to refuse it by): stops at the 4 KiB page cap.
    "/docs/gzip-bomb.html": _Route(
        headers={"Content-Type": "text/html", "Content-Encoding": "gzip"},
        body=gzip.compress(b" " * (64 * 1024 * 1024)),
        chunked=True,
    ),
    # Two layers: refused before decoding.
    "/docs/gzip-chain.html": _Route(
        headers={"Content-Type": "text/html", "Content-Encoding": "gzip, gzip"},
        body=gzip.compress(gzip.compress(b" " * (64 * 1024 * 1024))),
    ),
    "/docs/logo.png": _Route(headers={"Content-Type": "image/png"}, body=b"\x89PNG\r\n\x1a\n"),
    "/docs/big": _Route(headers={"Content-Type": "text/html"}, body=b"x" * (_MAX_PAGE_BYTES + 1)),
    "/docs/big-chunked": _Route(headers={"Content-Type": "text/html"}, body=b"y" * (_MAX_PAGE_BYTES * 3), chunked=True),
    "/docs/hang": _Route(hang=True),
    **{f"/docs/loop/{index}": _Route(status=302, headers={"Location": f"/docs/loop/{index + 1}"}) for index in range(10)},
    "/docs/bad-ipv6": _Route(status=302, headers={"Location": "http://["}),
    "/docs/bad-port": _Route(status=302, headers={"Location": f"http://{_SITE_HOST}:abc/"}),
    "/docs/to-port": _Route(status=302, headers={"Location": f"http://{_SITE_HOST}:8080/docs/guide.html"}),
    "/docs/to-private": _Route(status=302, headers={"Location": "http://10.0.0.7/docs/guide.html"}),
    "/docs/upgrade": _Route(status=302, headers={"Location": f"https://{_SITE_HOST}/secure/guide.html"}),
    "/docs/rebind": _Route(status=302, headers={"Location": "/docs/guide.html"}),
    "/docs/see-other": _Route(status=303, headers={"Location": "/docs/guide.html"}),
    "/docs/temporary": _Route(status=307, headers={"Location": "/docs/guide.html?v=2"}),
    "/docs/permanent": _Route(status=308, headers={"Location": "https://docs.example.test/docs/guide.html"}),
    "/docs/to-fragment": _Route(status=301, headers={"Location": "/docs/guide.html#install"}),
    "/docs/no-location": _Route(status=302),
    "/docs/long-redirect": _Route(status=302, headers={"Location": "/docs/login?" + "q" * 4096}),
    "/docs/empty-location": _Route(status=302, headers={"Location": ""}),
    "/docs/keep.html": _Route(headers={"Content-Type": "text/html"}, body=b"<p>kept</p>", keepAlive=True),
}

# Answered by `_RecordingTransport` itself: https on the site's host.
_HTTPS_ROUTES: dict[str, httpx.Response] = {
    "/secure/guide.html": httpx.Response(200, headers={"Content-Type": "text/html"}, content=b"<p>secure</p>"),
    "/secure/downgrade": httpx.Response(302, headers={"Location": f"http://{_SITE_HOST}/docs/guide.html"}),
}


class _FakeResolver:
    """Answers per host from a list of answers, the last one repeating; records each lookup."""

    def __init__(self, answers: dict[str, list[list[str]]]) -> None:
        self._answers = {host: list(sequence) for host, sequence in answers.items()}
        self.lookups: list[tuple[str, int]] = []

    async def __call__(self, host: str, port: int) -> list[str]:
        self.lookups.append((host, port))
        host.encode("idna")  # As getaddrinfo does: raises UnicodeError for an empty or over-long label.
        sequence = self._answers.get(host)
        if not sequence:
            raise OSError(f"no such host {host}")
        return sequence.pop(0) if len(sequence) > 1 else sequence[0]


class _RecordingTransport(httpx.AsyncBaseTransport):
    """Records each request's URL, Host header and SNI name, then sends http to the site and answers https itself."""

    def __init__(self, inner: httpx.AsyncBaseTransport) -> None:
        self._inner = inner
        self.sent: list[tuple[str, Optional[str], Optional[str]]] = []

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        self.sent.append((str(request.url), request.headers.get("host"), request.extensions.get("sni_hostname")))
        if request.url.scheme == "https":
            canned = _HTTPS_ROUTES.get(request.url.path)
            if canned is None:
                return httpx.Response(404)
            content = canned.content

            async def _async_body():
                # Streamed, as from the network: `safe_http.readBody` refuses a response already read.
                yield content

            return httpx.Response(canned.status_code, headers=canned.headers, content=_async_body())
        return await self._inner.handle_async_request(request)

    async def aclose(self) -> None:
        await self._inner.aclose()


class _UdsSite:
    """A minimal HTTP/1.1 server on a Unix socket serving `_ROUTES`, one request per connection."""

    def __init__(self, socketPath: str) -> None:
        self.socketPath = socketPath
        # (path, user agent) of each request, in order.
        self.requests: list[tuple[str, str]] = []
        # The Host and Accept-Encoding header of each request, in order.
        self.hosts: list[str] = []
        self.acceptEncodings: list[str] = []
        self._server: Optional[asyncio.base_events.Server] = None
        self._release = asyncio.Event()

    async def async_start(self) -> None:
        self._server = await asyncio.start_unix_server(self._async_serve, path=self.socketPath)

    async def async_stop(self) -> None:
        self._release.set()
        assert self._server is not None
        self._server.close()
        await self._server.wait_closed()

    async def _async_serve(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            while await self._async_serveOne(reader, writer):
                pass
        except (ConnectionError, asyncio.IncompleteReadError):
            pass
        finally:
            writer.close()

    async def _async_serveOne(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> bool:
        """Answer one request; whether the connection stays open for another."""

        head = await reader.readuntil(b"\r\n\r\n")
        lines = head.decode("latin-1").split("\r\n")
        _, path, _ = lines[0].split(" ", 2)
        headers = {
            name.strip().lower(): value.strip()
            for name, _, value in (line.partition(":") for line in lines[1:] if line)
        }
        self.requests.append((path, headers.get("user-agent", "")))
        self.hosts.append(headers.get("host", ""))
        self.acceptEncodings.append(headers.get("accept-encoding", ""))
        route = _ROUTES.get(path, _Route(status=404))
        if route.hang:
            await self._release.wait()
            return False
        reason = {
            200: "OK",
            301: "Moved Permanently",
            302: "Found",
            303: "See Other",
            307: "Temporary Redirect",
            308: "Permanent Redirect",
            404: "Not Found",
        }[route.status]
        out = [f"HTTP/1.1 {route.status} {reason}", "Connection: keep-alive" if route.keepAlive else "Connection: close"]
        out.extend(f"{name}: {value}" for name, value in route.headers.items())
        if route.chunked:
            out.append("Transfer-Encoding: chunked")
            writer.write(("\r\n".join(out) + "\r\n\r\n").encode("latin-1"))
            for start in range(0, len(route.body), 1024):
                piece = route.body[start : start + 1024]
                writer.write(f"{len(piece):x}\r\n".encode("ascii") + piece + b"\r\n")
                await writer.drain()
            writer.write(b"0\r\n\r\n")
        else:
            out.append(f"Content-Length: {len(route.body)}")
            writer.write(("\r\n".join(out) + "\r\n\r\n").encode("latin-1") + route.body)
        await writer.drain()
        return route.keepAlive


class _SiteNetworkStream(httpcore.AsyncNetworkStream):
    """A connection to the site whose TLS is a no-op that records the server name it was asked for."""

    def __init__(self, inner: httpcore.AsyncNetworkStream, serverNames: list[Optional[str]]) -> None:
        self._inner = inner
        self._serverNames = serverNames

    async def read(self, max_bytes: int, timeout: Optional[float] = None) -> bytes:
        return await self._inner.read(max_bytes, timeout)

    async def write(self, buffer: bytes, timeout: Optional[float] = None) -> None:
        await self._inner.write(buffer, timeout)

    async def aclose(self) -> None:
        await self._inner.aclose()

    async def start_tls(self, ssl_context, server_hostname: Optional[str] = None, timeout: Optional[float] = None):
        del ssl_context, timeout
        self._serverNames.append(server_hostname)
        return self

    def get_extra_info(self, info: str):
        return None if info == "ssl_object" else self._inner.get_extra_info(info)


class _SiteNetworkBackend(httpcore.AsyncNetworkBackend):
    """httpcore's network layer for the site: every TCP connect is recorded and lands on the site's socket."""

    def __init__(self, socketPath: str) -> None:
        self._socketPath = socketPath
        self._inner = httpcore.AnyIOBackend()
        # (host, port) of each connection opened, and the TLS server name each one was started with.
        self.opened: list[tuple[str, int]] = []
        self.serverNames: list[Optional[str]] = []

    async def connect_tcp(self, host, port, timeout=None, local_address=None, socket_options=None):
        del local_address, socket_options
        self.opened.append((host, port))
        stream = await self._inner.connect_unix_socket(self._socketPath, timeout=timeout)
        return _SiteNetworkStream(stream, self.serverNames)

    async def connect_unix_socket(self, path, timeout=None, socket_options=None):
        return await self._inner.connect_unix_socket(path, timeout=timeout, socket_options=socket_options)

    async def sleep(self, seconds: float) -> None:
        await self._inner.sleep(seconds)


def _task(path: str, *, urlHash: str = "a1b2c3d4", depth: int = 1, attempt: int = 1) -> doc_search_pb2.FetchTask:
    """A task as frontier dispatches it: `attempt` is the row's dispatch attempt, 1 or more."""

    return doc_search_pb2.FetchTask(
        index_id=_INDEX_ID, url=f"{_SITE}{path}", url_hash=urlHash, depth=depth, attempt=attempt
    )


class _CapturingFetchOperator(FetchOperator):
    """The real handler; what it emits is kept here instead of going to a sidecar."""

    def __init__(self, *, attempt: int = 1, **kwargs) -> None:
        super().__init__(**kwargs)
        self.emitted: list[tuple[str, object]] = []
        self.attempt = attempt

    def currentDeliveryAttempt(self) -> int:
        """The delivery attempt the sidecar would report."""
        return self.attempt

    async def async_emit(self, *, output_port, message_context=None, message) -> None:
        del message_context
        self.emitted.append((output_port, message))


class _CapturingExtractOperator(ExtractOperator):
    def __init__(self, **kwargs) -> None:
        super().__init__(**kwargs)
        self.emitted: list[tuple[str, object]] = []

    async def async_emit(self, *, output_port, message_context=None, message) -> None:
        del message_context
        self.emitted.append((output_port, message))


class FetchExtractTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self._tempDir = tempfile.TemporaryDirectory()
        self.site = _UdsSite(os.path.join(self._tempDir.name, "site.sock"))
        await self.site.async_start()
        self.transport = _RecordingTransport(httpx.AsyncHTTPTransport(uds=self.site.socketPath))
        self.webClient = httpx.AsyncClient(transport=self.transport, trust_env=False)
        self.resolver = _FakeResolver({_SITE_HOST: [[_SITE_ADDRESS]]})
        self.gcs = FakeGcs(bucket=_BUCKET, token=_TOKEN)
        self.credentials = FakeCredentials([_TOKEN])
        self.gcsClient = httpx.AsyncClient(transport=self.gcs.transport())
        self.objects = GcsObjects(bucket=_BUCKET, credentials=self.credentials, httpClient=self.gcsClient)

    async def asyncTearDown(self) -> None:
        await self.webClient.aclose()
        await self.gcsClient.aclose()
        await self.site.async_stop()
        self._tempDir.cleanup()

    def _fetcher(
        self,
        *,
        timeoutSeconds: float = _TIMEOUT_SECONDS,
        allowedPorts: tuple[int, ...] = (),
        maxPdfBytes: int = DEFAULT_MAX_PDF_BYTES,
    ) -> PageFetcher:
        return PageFetcher(
            httpClient=self.webClient,
            objects=self.objects,
            maxPageBytes=_MAX_PAGE_BYTES,
            maxPdfBytes=maxPdfBytes,
            timeoutSeconds=timeoutSeconds,
            allowedPorts=allowedPorts,
            resolver=self.resolver,
        )

    async def test_aFetchedPageFlowsThroughBothOperatorsIntoLinksAndChunks(self) -> None:
        fetch = _CapturingFetchOperator(fetcher=self._fetcher())
        extract = _CapturingExtractOperator(extractor=PageExtractor(objects=self.objects, maxChunkChars=500))

        # frontier's second dispatch of the row: fetch and extract echo its attempt for frontier.
        await fetch.async_handleTask(input_port="task", message=_task("/docs/guide.html", urlHash="5e5e5e", attempt=2))

        self.assertEqual([port for port, _ in fetch.emitted], ["result", "page"])
        result = fetch.emitted[0][1]
        self.assertEqual(fetch.emitted[1][1], result)
        self.assertEqual(result.outcome, OUTCOME_OK, result.error)
        self.assertEqual(result.raw_page_ref, f"gs://{_BUCKET}/indexes/{_INDEX_ID}/raw/5e5e5e")
        self.assertEqual(result.content_type, "text/html; charset=utf-8")
        self.assertEqual((result.depth, result.attempt), (1, 2))
        raw = self.gcs.objects[f"indexes/{_INDEX_ID}/raw/5e5e5e"]
        self.assertEqual(raw.data, _GUIDE_HTML.encode())
        self.assertEqual(raw.contentType, "text/html; charset=utf-8")
        self.assertEqual(raw.metadata, {"url": f"{_SITE}/docs/guide.html"})
        self.assertEqual(self.site.requests, [("/docs/guide.html", USER_AGENT)])
        self.assertEqual(self.credentials.refreshCount, 1)
        self.assertNotIn(threading.get_ident(), self.credentials.refreshThreads)

        await extract.async_handlePage(input_port="page", message=result)

        self.assertEqual([port for port, _ in extract.emitted], ["links", "chunks"])
        links, batch = extract.emitted[0][1], extract.emitted[1][1]
        self.assertEqual(
            links,
            doc_search_pb2.PageLinks(
                index_id=_INDEX_ID,
                url_hash="5e5e5e",
                depth=1,
                outcome=OUTCOME_OK,
                links=[f"{_SITE}/docs/", f"{_SITE}/docs/b.html", f"{_SITE}/docs/ref/api.html"],
                attempt=2,
            ),
        )
        chunksName = f"indexes/{_INDEX_ID}/chunks/5e5e5e.json"
        self.assertEqual(
            batch,
            doc_search_pb2.ChunkBatch(
                index_id=_INDEX_ID,
                url_hash="5e5e5e",
                url=f"{_SITE}/docs/guide.html",
                chunks_ref=f"gs://{_BUCKET}/{chunksName}",
                attempt=2,
            ),
        )
        stored = self.gcs.objects[chunksName]
        self.assertEqual(stored.contentType, "application/json")
        self.assertEqual(
            json.loads(stored.data),
            {
                "url": f"{_SITE}/docs/guide.html",
                "title": "Guide",
                "chunks": [
                    {"title": "Guide", "heading_path": ["Guide"], "text": "Start here."},
                    {
                        "title": "Guide",
                        "heading_path": ["Guide", "Setup"],
                        "text": "pip install example\n\nThen read the API or elsewhere.",
                    },
                ],
            },
        )

    async def test_aRedeliveredTaskRewritesTheSameObjects(self) -> None:
        fetcher = self._fetcher()
        extractor = PageExtractor(objects=self.objects)
        first = await fetcher.async_fetch(_task("/docs/guide.html"))
        await extractor.async_extract(first)
        again = await fetcher.async_fetch(_task("/docs/guide.html"))
        await extractor.async_extract(again)

        self.assertEqual(first, again)
        self.assertEqual(
            sorted(self.gcs.objects),
            [f"indexes/{_INDEX_ID}/chunks/a1b2c3d4.json", f"indexes/{_INDEX_ID}/raw/a1b2c3d4"],
        )

    async def test_anUnsupportedTypeIsStoredThenSkippedByExtract(self) -> None:
        fetch = _CapturingFetchOperator(fetcher=self._fetcher())
        extract = _CapturingExtractOperator(extractor=PageExtractor(objects=self.objects))

        await fetch.async_handleTask(input_port="task", message=_task("/docs/logo.png"))
        result = fetch.emitted[0][1]
        self.assertEqual((result.outcome, result.content_type), (OUTCOME_OK, "image/png"))
        readsBefore = [entry for entry in self.gcs.requests if entry[0] == "GET"]

        await extract.async_handlePage(input_port="page", message=result)

        self.assertEqual(
            extract.emitted,
            [
                (
                    "links",
                    doc_search_pb2.PageLinks(
                        index_id=_INDEX_ID, url_hash="a1b2c3d4", depth=1, outcome=OUTCOME_SKIPPED, attempt=1
                    ),
                )
            ],
        )
        self.assertEqual([entry for entry in self.gcs.requests if entry[0] == "GET"], readsBefore)
        self.assertNotIn(f"indexes/{_INDEX_ID}/chunks/a1b2c3d4.json", self.gcs.objects)

    async def test_aPdfFlowsThroughBothOperatorsIntoChunksAndNoLinks(self) -> None:
        fetch = _CapturingFetchOperator(fetcher=self._fetcher())
        extract = _CapturingExtractOperator(extractor=PageExtractor(objects=self.objects))

        await fetch.async_handleTask(input_port="task", message=_task("/docs/paper.pdf", urlHash="9d9d"))
        result = fetch.emitted[0][1]
        self.assertEqual((result.outcome, result.content_type), (OUTCOME_OK, "application/pdf"), result.error)
        self.assertEqual(self.gcs.objects[f"indexes/{_INDEX_ID}/raw/9d9d"].data, _PAPER_PDF)

        await extract.async_handlePage(input_port="page", message=result)

        self.assertEqual([port for port, _ in extract.emitted], ["links", "chunks"])
        self.assertEqual(
            extract.emitted[0][1],
            doc_search_pb2.PageLinks(index_id=_INDEX_ID, url_hash="9d9d", depth=1, outcome=OUTCOME_OK, attempt=1),
        )
        chunksName = f"indexes/{_INDEX_ID}/chunks/9d9d.json"
        self.assertEqual(
            extract.emitted[1][1],
            doc_search_pb2.ChunkBatch(
                index_id=_INDEX_ID,
                url_hash="9d9d",
                url=f"{_SITE}/docs/paper.pdf",
                chunks_ref=f"gs://{_BUCKET}/{chunksName}",
                attempt=1,
            ),
        )
        document = json.loads(self.gcs.objects[chunksName].data)
        self.assertEqual((document["url"], document["title"]), (f"{_SITE}/docs/paper.pdf", "ActGraph"))
        self.assertEqual(
            document["chunks"][0], {"title": "ActGraph", "heading_path": ["Page 1"], "text": "ActGraph whitepaper"}
        )
        paths = [tuple(chunk["heading_path"]) for chunk in document["chunks"]]
        self.assertEqual(paths.count(("Overview",)), 1)
        self.assertEqual(set(paths[2:]), {("Overview", "Delivery")})
        self.assertIn("Section text 39.", document["chunks"][1]["text"])

    async def test_anUnreadablePdfIsSkippedByExtract(self) -> None:
        fetch = _CapturingFetchOperator(fetcher=self._fetcher())
        extract = _CapturingExtractOperator(extractor=PageExtractor(objects=self.objects))

        await fetch.async_handleTask(input_port="task", message=_task("/docs/manual.pdf"))
        result = fetch.emitted[0][1]
        self.assertEqual((result.outcome, result.content_type), (OUTCOME_OK, "application/pdf"))
        with self.assertLogs("lumecode.test_apps.doc_search.extract_operator", level="INFO") as logs:
            await extract.async_handlePage(input_port="page", message=result)

        self.assertEqual(
            extract.emitted,
            [
                (
                    "links",
                    doc_search_pb2.PageLinks(
                        index_id=_INDEX_ID, url_hash="a1b2c3d4", depth=1, outcome=OUTCOME_SKIPPED, attempt=1
                    ),
                )
            ],
        )
        self.assertTrue(any("reason=unreadable pdf: malformed" in line for line in logs.output), logs.output)
        self.assertNotIn(f"indexes/{_INDEX_ID}/chunks/a1b2c3d4.json", self.gcs.objects)

    async def test_aPdfHasItsOwnByteCap(self) -> None:
        # Over the HTML cap, within the PDF one: fetched.
        result = await self._fetcher().async_fetch(_task("/docs/paper.pdf"))
        self.assertEqual(result.outcome, OUTCOME_OK, result.error)
        limit = len(_PAPER_PDF) - 1
        fetcher = self._fetcher(maxPdfBytes=limit)
        for path, error in (
            ("/docs/paper.pdf", f"page is {len(_PAPER_PDF)} bytes, over the {limit}-byte limit: {_SITE}/docs/paper.pdf"),
            ("/docs/paper-chunked.pdf", f"page is over the {limit}-byte limit: {_SITE}/docs/paper-chunked.pdf"),
        ):
            with self.subTest(path=path):
                result = await fetcher.async_fetch(_task(path, urlHash="cafe"))
                self.assertEqual((result.outcome, result.error), (OUTCOME_FAILED, error))
        self.assertNotIn(f"indexes/{_INDEX_ID}/raw/cafe", self.gcs.objects)

    async def test_failuresAreReportedToFrontierAndNothingGoesToExtract(self) -> None:
        cases = {
            "/docs/missing": f"HTTP 404 from {_SITE}/docs/missing",
            "/docs/big": f"page is {_MAX_PAGE_BYTES + 1} bytes, over the {_MAX_PAGE_BYTES}-byte limit: {_SITE}/docs/big",
            "/docs/big-chunked": f"page is over the {_MAX_PAGE_BYTES}-byte limit: {_SITE}/docs/big-chunked",
            # A redirect without a usable Location: one URL parsing refuses, one httpx refuses while reading it.
            "/docs/bad-ipv6": f"HTTP 302 redirect without a usable Location from {_SITE}/docs/bad-ipv6",
            "/docs/no-location": f"HTTP 302 redirect without a usable Location from {_SITE}/docs/no-location",
            "/docs/empty-location": f"HTTP 302 redirect without a usable Location from {_SITE}/docs/empty-location",
            "/docs/bad-port": "RemoteProtocolError: Invalid URL in location header: Invalid port: 'abc'.",
        }
        for path, error in cases.items():
            with self.subTest(path=path):
                fetch = _CapturingFetchOperator(fetcher=self._fetcher())
                await fetch.async_handleTask(input_port="task", message=_task(path, depth=2))
                self.assertEqual(
                    fetch.emitted,
                    [
                        (
                            "result",
                            doc_search_pb2.FetchResult(
                                index_id=_INDEX_ID,
                                url_hash="a1b2c3d4",
                                outcome=OUTCOME_FAILED,
                                error=error,
                                depth=2,
                                attempt=1,
                            ),
                        )
                    ],
                )
        self.assertEqual(self.gcs.objects, {})

    async def test_aRedirectIsReportedWithItsTargetAndNotFollowed(self) -> None:
        # frontier decides about the target (scope, robots.txt, depth, dedup): fetch requests only the task's URL.
        self.resolver = _FakeResolver({_SITE_HOST: [[_SITE_ADDRESS]]})
        cases = {
            f"{_SITE}/docs/moved": f"{_SITE}/docs/guide.html",
            f"{_SITE}/docs/see-other": f"{_SITE}/docs/guide.html",
            f"{_SITE}/docs/temporary": f"{_SITE}/docs/guide.html?v=2",
            f"{_SITE}/docs/permanent": "https://docs.example.test/docs/guide.html",
            # The fragment is not part of the target.
            f"{_SITE}/docs/to-fragment": f"{_SITE}/docs/guide.html",
            f"{_SITE}/docs/away": "https://elsewhere.test/page",
            f"{_SITE}/docs/loop/0": f"{_SITE}/docs/loop/1",
            f"{_SITE}/docs/to-private": "http://10.0.0.7/docs/guide.html",
            f"{_SITE}/docs/to-port": f"http://{_SITE_HOST}:8080/docs/guide.html",
            f"{_SITE}/docs/upgrade": f"https://{_SITE_HOST}/secure/guide.html",
            f"https://{_SITE_HOST}/secure/downgrade": f"{_SITE}/docs/guide.html",
        }
        for url, target in cases.items():
            with self.subTest(url=url):
                self.transport.sent.clear()
                fetch = _CapturingFetchOperator(fetcher=self._fetcher(allowedPorts=(8080,)))
                extract = _CapturingExtractOperator(extractor=PageExtractor(objects=self.objects))
                task = doc_search_pb2.FetchTask(index_id=_INDEX_ID, url=url, url_hash="d1", depth=2, attempt=1)
                await fetch.async_handleTask(input_port="task", message=task)
                redirect = doc_search_pb2.FetchResult(
                    index_id=_INDEX_ID, url_hash="d1", outcome=OUTCOME_REDIRECT, redirect_url=target, depth=2, attempt=1
                )
                self.assertEqual(fetch.emitted, [("result", redirect), ("page", redirect)])
                # One request, to the task's URL only.
                self.assertEqual([sent[0].rsplit("/", 1)[-1] for sent in self.transport.sent], [url.rsplit("/", 1)[-1]])

                await extract.async_handlePage(input_port="page", message=redirect)
                self.assertEqual(
                    extract.emitted,
                    [
                        (
                            "links",
                            doc_search_pb2.PageLinks(
                                index_id=_INDEX_ID, url_hash="d1", depth=2, outcome=OUTCOME_REDIRECT, links=[target], attempt=1
                            ),
                        )
                    ],
                )
        self.assertEqual(self.gcs.objects, {})
        self.assertNotIn("/docs/guide.html", [path for path, _ in self.site.requests])
        self.assertNotIn("/docs/loop/1", [path for path, _ in self.site.requests])

    async def test_aRedirectTargetOverTheLinkCapIsNotPassedOn(self) -> None:
        fetch = _CapturingFetchOperator(fetcher=self._fetcher())
        extract = _CapturingExtractOperator(extractor=PageExtractor(objects=self.objects))

        await fetch.async_handleTask(input_port="task", message=_task("/docs/long-redirect", urlHash="d2"))
        result = fetch.emitted[0][1]
        self.assertEqual((result.outcome, len(result.redirect_url)), (OUTCOME_REDIRECT, len(f"{_SITE}/docs/login?") + 4096))
        await extract.async_handlePage(input_port="page", message=result)

        self.assertEqual(
            extract.emitted,
            [
                (
                    "links",
                    doc_search_pb2.PageLinks(index_id=_INDEX_ID, url_hash="d2", depth=1, outcome=OUTCOME_FAILED, attempt=1),
                )
            ],
        )

    async def test_encodedPagesAreDecodedWithinTheCapOrRefused(self) -> None:
        fetcher = self._fetcher()
        ok = await fetcher.async_fetch(_task("/docs/gzipped.html", urlHash="0a"))
        self.assertEqual(ok.outcome, OUTCOME_OK, ok.error)
        self.assertEqual(self.gcs.objects[f"indexes/{_INDEX_ID}/raw/0a"].data, b"<p>gzipped</p>")
        cases = {
            "/docs/gzip-bomb.html": f"page is over the {_MAX_PAGE_BYTES}-byte limit: {_SITE}/docs/gzip-bomb.html",
            "/docs/gzip-chain.html": (
                f"Content-Encoding 'gzip, gzip' is not one gzip or deflate: {_SITE}/docs/gzip-chain.html"
            ),
        }
        for path, error in cases.items():
            with self.subTest(path=path):
                result = await fetcher.async_fetch(_task(path, urlHash="0b"))
                self.assertEqual((result.outcome, result.error), (OUTCOME_FAILED, error))
        self.assertNotIn(f"indexes/{_INDEX_ID}/raw/0b", self.gcs.objects)

    async def test_aMalformedTaskUrlFails(self) -> None:
        cases = {
            "http://[": "malformed URL 'http://[': Invalid IPv6 URL",
            f"http://{_SITE_HOST}:abc/": (
                f"malformed URL 'http://{_SITE_HOST}:abc/': Port could not be cast to integer value as 'abc'"
            ),
            "ftp://docs.example.test/": "not an http(s) URL: ftp://docs.example.test/",
        }
        for url, error in cases.items():
            with self.subTest(url=url):
                task = doc_search_pb2.FetchTask(index_id=_INDEX_ID, url=url, url_hash="a1", depth=0)
                result = await self._fetcher().async_fetch(task)
                self.assertEqual((result.outcome, result.error), (OUTCOME_FAILED, error))
        self.assertEqual(self.transport.sent, [])

    async def test_aPageThatNeverAnswersTimesOut(self) -> None:
        result = await self._fetcher(timeoutSeconds=_HANG_TIMEOUT_SECONDS).async_fetch(_task("/docs/hang"))
        self.assertEqual(result.outcome, OUTCOME_FAILED)
        self.assertEqual(result.error, f"timed out after {_HANG_TIMEOUT_SECONDS:g} s")
        self.assertEqual(self.gcs.objects, {})

    async def test_aStaleTokenIsRefreshedAndARefusedWriteRaises(self) -> None:
        fetcher = self._fetcher()
        await fetcher.async_fetch(_task("/docs/guide.html"))
        self.credentials.expire()
        await fetcher.async_fetch(_task("/docs/guide.html", urlHash="ffff"))
        self.assertEqual(self.credentials.refreshCount, 2)

        # GCS refuses the write: the handler raises, so the delivery is retried.
        self.gcs.token = "another-token"
        fetch = _CapturingFetchOperator(fetcher=fetcher)
        with self.assertRaises(GcsError) as raised:
            await fetch.async_handleTask(input_port="task", message=_task("/docs/guide.html", urlHash="eeee"))
        self.assertEqual(raised.exception.status, 401)
        self.assertEqual(fetch.emitted, [])

    async def test_theWebSiteNeedsAConnectionAndABucket(self) -> None:
        with self.assertRaisesRegex(ValueError, "--connection_id and --bucket"):
            FetchOperator(bucket=_BUCKET)
        with self.assertRaisesRegex(ValueError, "--connection_id and --bucket"):
            ExtractOperator(connection_id="connection-1")
        FetchOperator(site="synthetic")
        ExtractOperator(site="synthetic")


    async def test_nonPublicAddressesAreRefusedBeforeAnyRequest(self) -> None:
        self.resolver = _FakeResolver(
            {
                _SITE_HOST: [[_SITE_ADDRESS]],
                "loopback.example.test": [["127.0.0.1"]],
                "mixed.example.test": [["93.184.216.34", "2606:2800:220:1::1", "10.1.2.3"]],
                "metadata.example.test": [["169.254.169.254"]],
                "ula.example.test": [["fd00::5"]],
                "sitelocal.example.test": [["fec0::1"]],
            }
        )
        fetcher = self._fetcher()
        cases = {
            "http://10.0.0.5/": "10.0.0.5",
            "http://127.0.0.1/": "127.0.0.1",
            "http://169.254.169.254/computeMetadata/v1/": "169.254.169.254",
            "http://100.64.0.1/": "100.64.0.1",
            "http://0.0.0.0/": "0.0.0.0",
            "http://224.0.0.1/": "224.0.0.1",
            "http://[::1]/": "::1",
            "http://[::ffff:10.0.0.1]/": "::ffff:10.0.0.1",
            "http://[fe80::1]/": "fe80::1",
            "http://loopback.example.test/": "127.0.0.1",
            "http://mixed.example.test/": "10.1.2.3",
            "http://metadata.example.test/": "169.254.169.254",
            "http://ula.example.test/": "fd00::5",
            "http://[fec0::1]/": "fec0::1",
            "http://sitelocal.example.test/": "fec0::1",
        }
        for url, address in cases.items():
            with self.subTest(url=url):
                task = doc_search_pb2.FetchTask(index_id=_INDEX_ID, url=url, url_hash="a1b2c3d4", depth=0)
                result = await fetcher.async_fetch(task)
                self.assertEqual(result.outcome, OUTCOME_FAILED)
                self.assertIn(f"non-public address {address}", result.error)
        unknown = await fetcher.async_fetch(
            doc_search_pb2.FetchTask(index_id=_INDEX_ID, url="http://nowhere.example.test/", url_hash="a1", depth=0)
        )
        self.assertEqual(unknown.outcome, OUTCOME_FAILED)
        self.assertIn("cannot resolve nowhere.example.test", unknown.error)
        malformed = await fetcher.async_fetch(
            doc_search_pb2.FetchTask(index_id=_INDEX_ID, url="http://a..b.com/docs/a", url_hash="a1", depth=0)
        )
        self.assertEqual(malformed.outcome, OUTCOME_FAILED)
        self.assertIn("cannot resolve a..b.com", malformed.error)
        self.assertEqual(self.transport.sent, [])
        self.assertEqual(self.gcs.objects, {})

    async def test_aPortOutsideTheAllowedOnesIsRefused(self) -> None:
        task = doc_search_pb2.FetchTask(
            index_id=_INDEX_ID, url=f"http://{_SITE_HOST}:8080/docs/guide.html", url_hash="a1", depth=0
        )
        refused = await self._fetcher().async_fetch(task)
        self.assertEqual(refused.error, f"port 8080 is not allowed: http://{_SITE_HOST}:8080/docs/guide.html")
        self.assertEqual(self.transport.sent, [])
        allowed = await self._fetcher(allowedPorts=(8080,)).async_fetch(task)
        self.assertEqual(allowed.outcome, OUTCOME_OK, allowed.error)
        self.assertEqual(self.transport.sent[-1][:2], (f"http://{_SITE_ADDRESS}:8080/docs/guide.html", f"{_SITE_HOST}:8080"))

    async def test_eachRequestGoesToTheVettedAddressWithTheOriginalHost(self) -> None:
        fetcher = self._fetcher()
        plain = await fetcher.async_fetch(_task("/docs/guide.html", urlHash="b1"))
        secure = await fetcher.async_fetch(
            doc_search_pb2.FetchTask(index_id=_INDEX_ID, url=f"https://{_SITE_HOST}/secure/guide.html", url_hash="b2", depth=1)
        )

        self.assertEqual((plain.outcome, secure.outcome), (OUTCOME_OK, OUTCOME_OK), (plain.error, secure.error))
        self.assertEqual(
            self.transport.sent,
            [
                (f"http://{_SITE_ADDRESS}/docs/guide.html", _SITE_HOST, None),
                (f"https://{_SITE_ADDRESS}/secure/guide.html", _SITE_HOST, _SITE_HOST),
            ],
        )
        self.assertEqual(self.gcs.objects[f"indexes/{_INDEX_ID}/raw/b2"].metadata, {"url": f"https://{_SITE_HOST}/secure/guide.html"})
        self.assertEqual(self.site.hosts, [_SITE_HOST])
        self.assertEqual(self.site.acceptEncodings, ["identity"])

    async def test_aRedeliveryReportsTheStoredPageWithoutFetchingAgain(self) -> None:
        # Attempt 1 stored the page and died before its emits were acknowledged.
        await self.objects.async_write(
            f"indexes/{_INDEX_ID}/raw/7777",
            b"<p>stored</p>",
            contentType="text/html; charset=utf-8",
            metadata={"url": f"{_SITE}/docs/hang"},
        )
        sentBefore = list(self.transport.sent)

        # Attempt 2: the site now never answers, yet the stored page is reported OK on both ports.
        fetch = _CapturingFetchOperator(attempt=2, fetcher=self._fetcher(timeoutSeconds=_HANG_TIMEOUT_SECONDS))
        await fetch.async_handleTask(input_port="task", message=_task("/docs/hang", urlHash="7777"))

        expected = doc_search_pb2.FetchResult(
            index_id=_INDEX_ID,
            url_hash="7777",
            outcome=OUTCOME_OK,
            raw_page_ref=f"gs://{_BUCKET}/indexes/{_INDEX_ID}/raw/7777",
            content_type="text/html; charset=utf-8",
            depth=1,
            attempt=1,
        )
        self.assertEqual(fetch.emitted, [("result", expected), ("page", expected)])
        self.assertEqual(self.transport.sent, sentBefore)

        # A first attempt never reads the bucket first.
        firstAttempt = _CapturingFetchOperator(attempt=1, fetcher=self._fetcher(timeoutSeconds=_HANG_TIMEOUT_SECONDS))
        await firstAttempt.async_handleTask(input_port="task", message=_task("/docs/hang", urlHash="7777"))
        self.assertEqual([result.outcome for _, result in firstAttempt.emitted], [OUTCOME_FAILED])

    async def test_unusableCharsetsFallBackToUtf8(self) -> None:
        extractor = PageExtractor(objects=self.objects)
        html = "<html><body><main><h1>Caf\u00e9</h1><p>cr\u00e8me</p></main></body></html>".encode("utf-8")
        for index, contentType in enumerate(
            [
                "text/html; charset*=utf-8''x",
                "text/html; charset=undefined",
                "text/html; charset=idna",
                "text/html; charset=base64",
                "text/html; charset=no-such-codec",
            ]
        ):
            with self.subTest(contentType=contentType):
                urlHash = f"c{index}"
                ref = await self.objects.async_write(
                    f"indexes/{_INDEX_ID}/raw/{urlHash}", html, contentType=contentType, metadata={"url": f"{_SITE}/p"}
                )
                page = doc_search_pb2.FetchResult(
                    index_id=_INDEX_ID, url_hash=urlHash, outcome=OUTCOME_OK, raw_page_ref=ref, content_type=contentType
                )
                output = await extractor.async_extract(page)
                self.assertEqual(output.links.outcome, OUTCOME_OK)
                chunks = json.loads(self.gcs.objects[f"indexes/{_INDEX_ID}/chunks/{urlHash}.json"].data)
                self.assertEqual(chunks["chunks"], [{"title": "Caf\u00e9", "heading_path": ["Caf\u00e9"], "text": "cr\u00e8me"}])


    async def test_twoHostsOnOneAddressNeverShareAConnection(self) -> None:
        # The operator's own client and pool; only httpcore's network layer is the site's.
        client = newGuardedClient()
        backend = _SiteNetworkBackend(self.site.socketPath)
        client._transport._pool._network_backend = backend
        self.resolver = _FakeResolver({_SITE_HOST: [[_SITE_ADDRESS]], "alias.example.test": [[_SITE_ADDRESS]]})
        fetcher = PageFetcher(httpClient=client, objects=self.objects, resolver=self.resolver)
        try:
            for index, host in enumerate([_SITE_HOST, "alias.example.test", _SITE_HOST]):
                task = doc_search_pb2.FetchTask(
                    index_id=_INDEX_ID, url=f"https://{host}/docs/keep.html", url_hash=f"k{index}", depth=0
                )
                result = await fetcher.async_fetch(task)
                self.assertEqual(result.outcome, OUTCOME_OK, result.error)
        finally:
            await client.aclose()

        self.assertEqual(backend.opened, [(_SITE_ADDRESS, 443)] * 3)
        self.assertEqual(backend.serverNames, [_SITE_HOST, "alias.example.test", _SITE_HOST])
        self.assertEqual(self.site.hosts, [_SITE_HOST, "alias.example.test", _SITE_HOST])


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    unittest.main()
