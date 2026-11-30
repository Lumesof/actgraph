"""`safe_http.readBody`: bodies decoded within the reader's cap, over httpx's MockTransport through `GuardedHttp`.

The responses are real httpx responses streamed by the transport; names resolve
through a fake resolver. Memory is measured with `tracemalloc`: a body that
would inflate to hundreds of MiB must be refused while the read holds no more
than a few times the cap.
"""

from __future__ import annotations

import gzip
import logging
import tracemalloc
import unittest
import zlib

import httpx

from lumecode.test_apps.doc_search import safe_http
from lumecode.test_apps.doc_search.safe_http import GuardedHttp, OversizeBody, UnreadableBody, UnsupportedEncoding, readBody

_HOST = "docs.example.com"
_CAP = 1024 * 1024
# 256 MiB of zeros, gzipped once: about 250 KiB on the wire.
_BOMB_SIZE = 256 * 1024 * 1024


def _gzipZeros(size: int) -> bytes:
    compressor = zlib.compressobj(9, zlib.DEFLATED, 16 + zlib.MAX_WBITS)
    block = bytes(1024 * 1024)
    out = bytearray()
    for _ in range(size // len(block)):
        out.extend(compressor.compress(block))
    out.extend(compressor.flush())
    return bytes(out)


_BOMB = _gzipZeros(_BOMB_SIZE)


def _streamed(wire: bytes, encoding: str = "", *, pieces: "list[bytes] | None" = None) -> httpx.Response:
    """A response whose body is streamed in 64 KiB pieces, as from the network.

    (`httpx.Response(content=bytes)` reads and decodes the whole body when it is built.)
    """

    async def _async_pieces():
        if pieces is not None:
            for piece in pieces:
                yield piece
            return
        for start in range(0, len(wire), 64 * 1024):
            yield wire[start : start + 64 * 1024]

    headers = {"Content-Encoding": encoding} if encoding else {}
    return httpx.Response(200, headers=headers, content=_async_pieces())


async def _resolver(host: str, port: int) -> list[str]:
    del host, port
    return ["93.184.216.34"]


class ReadBodyTest(unittest.IsolatedAsyncioTestCase):
    async def _async_read(self, response: httpx.Response, cap: int = _CAP, **kwargs) -> bytes:
        sent: list[httpx.Request] = []

        def handle(request: httpx.Request) -> httpx.Response:
            sent.append(request)
            return response

        client = httpx.AsyncClient(transport=httpx.MockTransport(handle))
        self.addAsyncCleanup(client.aclose)
        http = GuardedHttp(httpClient=client, resolver=_resolver)
        self.sent = sent
        async with http.async_get(
            f"https://{_HOST}/x", headers={}, timeout=10, maxRedirects=0
        ) as (_, streamed):
            return await readBody(streamed, cap, **kwargs)

    async def test_plainAndSingleEncodedBodiesAreDecoded(self) -> None:
        text = b"<p>hello</p>" * 100
        raw = zlib.compressobj(9, zlib.DEFLATED, -zlib.MAX_WBITS)
        rawDeflate = raw.compress(text) + raw.flush()
        cases = {
            "": text,
            "identity": text,
            "gzip": gzip.compress(text),
            "x-gzip": gzip.compress(text),
            "GZIP ": gzip.compress(text),
            "deflate": zlib.compress(text),
            "identity, deflate": rawDeflate,
        }
        for encoding, wire in cases.items():
            with self.subTest(encoding=encoding):
                self.assertEqual(await self._async_read(_streamed(wire, encoding)), text)
        # Unless the caller names its own, a request asks for what readBody decodes.
        self.assertEqual(self.sent[0].headers["accept-encoding"], safe_http.ACCEPT_ENCODING)

    async def test_aChainedOrUnknownEncodingIsRefusedBeforeDecoding(self) -> None:
        doubleBomb = gzip.compress(_BOMB)
        self.assertLess(len(doubleBomb), 64 * 1024)
        for encoding, wire in (("gzip, gzip", doubleBomb), ("br", b"\x1b"), ("zstd", b"x"), ("compress", b"x")):
            with self.subTest(encoding=encoding):
                tracemalloc.start()
                try:
                    with self.assertRaises(UnsupportedEncoding):
                        await self._async_read(_streamed(wire, encoding))
                    _, peak = tracemalloc.get_traced_memory()
                finally:
                    tracemalloc.stop()
                self.assertLess(peak, 4 * _CAP)

    async def test_aGzipBombStopsAtTheCapWithoutInflatingPastIt(self) -> None:
        tracemalloc.start()
        try:
            with self.assertRaisesRegex(OversizeBody, f"over the {_CAP}-byte limit"):
                await self._async_read(_streamed(_BOMB, "gzip"))
            _, peak = tracemalloc.get_traced_memory()
        finally:
            tracemalloc.stop()
        # The wire body itself is about 250 KiB; the decoded body never passes the cap by more than one step.
        self.assertLess(peak, len(_BOMB) + 4 * _CAP)

    async def test_truncateReturnsTheFirstCapBytes(self) -> None:
        body = await self._async_read(_streamed(_BOMB, "gzip"), cap=1000, truncate=True)
        self.assertEqual(body, bytes(1000))
        plain = await self._async_read(_streamed(b"y" * 5000), cap=1000, truncate=True)
        self.assertEqual(plain, b"y" * 1000)

    async def test_aDeflateBodyIsToldApartWhateverItsFirstChunk(self) -> None:
        text = b"<p>split</p>" * 50
        wrapped = zlib.compress(text)
        raw = zlib.compressobj(9, zlib.DEFLATED, -zlib.MAX_WBITS)
        rawDeflate = raw.compress(text) + raw.flush()
        cases = {
            "zlib, 1-byte first chunk": [wrapped[:1], wrapped[1:]],
            "zlib, 1-byte chunks": [wrapped[index : index + 1] for index in range(len(wrapped))],
            "raw, 1-byte first chunk": [rawDeflate[:1], rawDeflate[1:]],
        }
        for name, pieces in cases.items():
            with self.subTest(name=name):
                self.assertEqual(await self._async_read(_streamed(b"", "deflate", pieces=pieces)), text)

    async def test_aResponseAlreadyReadIsRefused(self) -> None:
        # httpx.Response(content=bytes) is read (and decoded, unbounded) when built.
        with self.assertRaisesRegex(UnreadableBody, "read before readBody"):
            await self._async_read(httpx.Response(200, content=b"already read"))

    async def test_aCorruptStreamIsUnreadable(self) -> None:
        with self.assertRaises(UnreadableBody):
            await self._async_read(_streamed(b"not gzip at all", "gzip"))


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    unittest.main()
