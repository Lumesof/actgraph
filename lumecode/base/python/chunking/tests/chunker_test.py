"""Covers the chunker's two load-bearing guarantees.

Most of this module is arithmetic and would be hard to get wrong. Two properties are
not, and both fail in ways that only appear against a real service under real load:
boundaries that shift when reads are short, and a short chunk emitted as anything
other than the last. These tests exist mostly for those.
"""

from __future__ import annotations

import hashlib
import io
import logging
import unittest

from lumecode.base.python.chunking.chunker import (
    DEFAULT_CHUNK_SIZE_BYTES,
    PROVIDER_MAXIMUM_CHUNK_BYTES,
    PROVIDER_MINIMUM_CHUNK_BYTES,
    Chunk,
    ChunkerError,
    StreamChunker,
)

_CHUNK_SIZE = PROVIDER_MINIMUM_CHUNK_BYTES


def _payload(size: int) -> bytes:
    # Derived rather than random so a failure is reproducible from the size alone.
    pattern = b"chunker-fixture-"
    return (pattern * (size // len(pattern) + 1))[:size]


class _ShortReadingStream(io.RawIOBase):
    """A stream that returns less than asked, the way a pipe or socket may.

    Every `read` returns at most `maxPerRead` bytes regardless of the request. This
    is legal behaviour for any file-like object, and a chunker that assumed
    otherwise would cut its chunks wherever the operating system chose.
    """

    def __init__(self, payload: bytes, *, maxPerRead: int) -> None:
        self._payload = payload
        self._offset = 0
        self._maxPerRead = maxPerRead

    def read(self, size: int = -1) -> bytes:
        if size < 0:
            size = len(self._payload) - self._offset
        take = min(size, self._maxPerRead, len(self._payload) - self._offset)
        piece = self._payload[self._offset : self._offset + take]
        self._offset += take
        return piece

    def readable(self) -> bool:
        return True


class _NonBlockingStream(io.RawIOBase):
    """Returns scripted reads, including `None` for "no data ready yet".

    After the script runs out every `read` returns `b""`, which is end of stream.
    """

    def __init__(self, reads: list[bytes | None]) -> None:
        self._reads = list(reads)

    def read(self, size: int = -1) -> bytes | None:
        if not self._reads:
            return b""
        return self._reads.pop(0)

    def readable(self) -> bool:
        return True


def _chunksOf(source, **overrides) -> tuple[list[Chunk], StreamChunker]:
    chunker = StreamChunker(source, chunkSizeBytes=_CHUNK_SIZE, **overrides)
    return list(chunker.chunks()), chunker


class ChunkerBoundaryTest(unittest.TestCase):
    def test_shortReadsDoNotMoveChunkBoundaries(self) -> None:
        """The guarantee a resumable retry depends on.

        LORe stages a chunk proposal before storage confirms it and rejects a retry
        whose size does not match. If boundaries moved with I/O timing, an upload
        would resume with different chunks than it started with -- intermittently,
        and only under load.
        """
        payload = _payload(_CHUNK_SIZE * 3 + 77)

        wellBehaved, _ = _chunksOf(io.BytesIO(payload))
        shortReading, _ = _chunksOf(_ShortReadingStream(payload, maxPerRead=13))

        self.assertEqual(
            [(chunk.startOffset, len(chunk.payload)) for chunk in wellBehaved],
            [(chunk.startOffset, len(chunk.payload)) for chunk in shortReading],
        )
        self.assertEqual(
            b"".join(chunk.payload for chunk in shortReading), payload
        )

    def test_aTrailingByteRidesTheFinalChunkRatherThanItsOwnShortChunk(self) -> None:
        """A short chunk may only ever be the last one.

        Storage rejects a non-final request below the minimum, so emitting the
        remainder as an intermediate chunk would fail against the real provider
        while passing against anything that just reassembles bytes.
        """
        chunks, _ = _chunksOf(io.BytesIO(_payload(_CHUNK_SIZE + 1)))

        self.assertEqual(len(chunks), 2)
        self.assertEqual(len(chunks[0].payload), _CHUNK_SIZE)
        self.assertFalse(chunks[0].isFinal)
        self.assertEqual(len(chunks[1].payload), 1)
        self.assertTrue(chunks[1].isFinal)

    def test_aSourceUnderOneChunkProducesOnlyAFinalChunk(self) -> None:
        chunks, _ = _chunksOf(io.BytesIO(_payload(1000)))

        self.assertEqual(len(chunks), 1)
        self.assertTrue(chunks[0].isFinal)
        self.assertEqual(chunks[0].startOffset, 0)
        self.assertEqual(len(chunks[0].payload), 1000)

    def test_noNonFinalChunkIsEverBelowTheProviderMinimum(self) -> None:
        for size in (
            1,
            _CHUNK_SIZE - 1,
            _CHUNK_SIZE,
            _CHUNK_SIZE + 1,
            _CHUNK_SIZE * 2,
            _CHUNK_SIZE * 2 + 1,
            _CHUNK_SIZE * 3 + 77,
        ):
            with self.subTest(sourceBytes=size):
                chunks, _ = _chunksOf(io.BytesIO(_payload(size)))

                for chunk in chunks:
                    if not chunk.isFinal:
                        self.assertGreaterEqual(
                            len(chunk.payload), PROVIDER_MINIMUM_CHUNK_BYTES
                        )
                self.assertTrue(chunks[-1].isFinal)
                self.assertEqual(
                    sum(len(chunk.payload) for chunk in chunks), size
                )
                # `-(-a // b)` is ceiling division.
                self.assertEqual(len(chunks), max(1, -(-size // _CHUNK_SIZE)))

    def test_anEmptyReadFollowedByMoreDataIsRefusedByTheChunkGuard(self) -> None:
        """A source that returns `b""` and then more data cannot be chunked.

        That is a short read that is not end of stream. `_readExactly` takes `b""`
        as end of stream by contract, so it returns the 100 bytes it has; the
        lookahead read then yields more data, and the guard in `chunks()` is the
        only thing that catches it. Without the guard the outcome is silent -- a
        non-final chunk below the chunk size, offsets that no longer sit on
        `k * chunkSize`, and a request storage would reject or a retry could not
        reproduce.
        """
        source = _NonBlockingStream([b"a" * 100, b"", b"b" * 100])
        chunker = StreamChunker(source, chunkSizeBytes=_CHUNK_SIZE)

        with self.assertRaises(ChunkerError):
            list(chunker.chunks())
        with self.assertRaises(ChunkerError):
            chunker.digest()

    def test_aNoneReadOnAChunkBoundaryIsRefusedNotTreatedAsEndOfStream(self) -> None:
        """The position the short-read guard in `chunks()` cannot see.

        When `None` arrives exactly after a full chunk, the pending chunk is not
        short, so the guard has nothing to object to; the `None` is the lookahead
        read itself, which comes back empty and marks the full chunk final. Without
        the refusal in `_readExactly`, the 100 bytes after the boundary were dropped
        and `digest()` returned a self-consistent digest over the truncated prefix.
        """
        source = _NonBlockingStream([b"a" * _CHUNK_SIZE, None, b"b" * 100])
        chunker = StreamChunker(source, chunkSizeBytes=_CHUNK_SIZE)

        with self.assertRaises(ChunkerError):
            list(chunker.chunks())
        with self.assertRaises(ChunkerError):
            chunker.digest()

    def test_offsetsAreContiguousAndAbsolute(self) -> None:
        chunks, _ = _chunksOf(io.BytesIO(_payload(_CHUNK_SIZE * 2 + 500)))

        expectedStart = 0
        for index, chunk in enumerate(chunks):
            self.assertEqual(chunk.index, index)
            self.assertEqual(chunk.startOffset, expectedStart)
            self.assertEqual(chunk.endOffset, expectedStart + len(chunk.payload))
            expectedStart = chunk.endOffset

    def test_anEmptySourceProducesASingleEmptyFinalChunk(self) -> None:
        """A zero-byte blob is still a blob, and still needs a closing request."""
        chunks, chunker = _chunksOf(io.BytesIO(b""))

        self.assertEqual(len(chunks), 1)
        self.assertTrue(chunks[0].isFinal)
        self.assertEqual(chunks[0].payload, b"")
        self.assertEqual(chunker.digest(), f"sha256:{hashlib.sha256(b'').hexdigest()}")


class ChunkerDigestTest(unittest.TestCase):
    def test_theDigestCoversTheWholeSourceExactlyOnce(self) -> None:
        payload = _payload(_CHUNK_SIZE * 2 + 321)

        _chunks, chunker = _chunksOf(io.BytesIO(payload))

        self.assertEqual(
            chunker.digest(), f"sha256:{hashlib.sha256(payload).hexdigest()}"
        )
        self.assertEqual(chunker.totalBytesRead(), len(payload))

    def test_theDigestIsRefusedBeforeTheSourceIsExhausted(self) -> None:
        """A digest over a partly read stream describes something never uploaded."""
        chunker = StreamChunker(
            io.BytesIO(_payload(_CHUNK_SIZE * 2)), chunkSizeBytes=_CHUNK_SIZE
        )
        iterator = chunker.chunks()
        next(iterator)

        with self.assertRaises(ChunkerError):
            chunker.digest()

    def test_aChunkerIsSingleUse(self) -> None:
        chunker = StreamChunker(io.BytesIO(_payload(10)), chunkSizeBytes=_CHUNK_SIZE)
        list(chunker.chunks())

        with self.assertRaises(ChunkerError):
            list(chunker.chunks())

    def test_aSecondIteratorIsRefusedEvenMidStream(self) -> None:
        """The dangerous case, and the one a fully-drained check misses.

        After a single `next()` the source sits two chunks forward, because the
        generator reads one ahead. A second iterator would restart at offset zero
        and hand back chunks whose declared offsets did not match their bytes --
        silently, since every chunk would still be the right size.
        """
        chunker = StreamChunker(
            io.BytesIO(_payload(_CHUNK_SIZE * 3)), chunkSizeBytes=_CHUNK_SIZE
        )
        iterator = chunker.chunks()
        next(iterator)

        with self.assertRaises(ChunkerError):
            next(chunker.chunks())

    def test_theDigestIsAvailableAsSoonAsTheFinalChunkIsHandedOver(self) -> None:
        """Without advancing the iterator one more time to reach StopIteration.

        The uploader has to hold the final chunk back until it knows the digest, so
        needing an extra `next()` first would be a trap for anyone writing a second
        caller.
        """
        payload = _payload(_CHUNK_SIZE + 64)
        chunker = StreamChunker(io.BytesIO(payload), chunkSizeBytes=_CHUNK_SIZE)

        final = None
        for chunk in chunker.chunks():
            if chunk.isFinal:
                final = chunk
                break

        assert final is not None
        self.assertEqual(
            chunker.digest(), f"sha256:{hashlib.sha256(payload).hexdigest()}"
        )


class ChunkerSizeValidationTest(unittest.TestCase):
    def test_aChunkSizeBelowTheProviderMinimumIsRefused(self) -> None:
        with self.assertRaises(ChunkerError) as caught:
            StreamChunker(io.BytesIO(b""), chunkSizeBytes=1024)

        self.assertIn(str(PROVIDER_MINIMUM_CHUNK_BYTES), str(caught.exception))

    def test_aNonPositiveChunkSizeOrNegativeMinimumIsRefused(self) -> None:
        """A zero size would lose the whole source without a word.

        `_readExactly(0)` returns `b""`, so a non-empty source would yield a single
        empty final chunk carrying the digest of `b""`, and no error anywhere. A
        negative minimum is refused for the same reason -- `chunks()` compares
        against it, and a negative bound makes every chunk "large enough".
        """
        for chunkSizeBytes, minimumChunkBytes in (
            (0, 0),
            (-1, 0),
            (_CHUNK_SIZE, -1),
        ):
            with self.subTest(
                chunkSizeBytes=chunkSizeBytes, minimumChunkBytes=minimumChunkBytes
            ):
                with self.assertRaises(ChunkerError):
                    StreamChunker(
                        io.BytesIO(_payload(1000)),
                        chunkSizeBytes=chunkSizeBytes,
                        minimumChunkBytes=minimumChunkBytes,
                    )

    def test_aChunkSizeAtOrAboveTheRequestCeilingIsRefused(self) -> None:
        for size in (PROVIDER_MAXIMUM_CHUNK_BYTES, PROVIDER_MAXIMUM_CHUNK_BYTES + 1):
            with self.subTest(chunkSizeBytes=size):
                with self.assertRaises(ChunkerError):
                    StreamChunker(io.BytesIO(b""), chunkSizeBytes=size)

    def test_theBoundsAreParametersSoAnotherDestinationCanDiffer(self) -> None:
        """The defaults are LORe's; the logic is not."""
        chunker = StreamChunker(
            io.BytesIO(_payload(2048)),
            chunkSizeBytes=1024,
            minimumChunkBytes=512,
            maximumChunkBytes=4096,
        )

        chunks = list(chunker.chunks())

        self.assertEqual([len(chunk.payload) for chunk in chunks], [1024, 1024])

    def test_theDefaultSizeSitsInsideBothBounds(self) -> None:
        self.assertGreaterEqual(DEFAULT_CHUNK_SIZE_BYTES, PROVIDER_MINIMUM_CHUNK_BYTES)
        self.assertLess(DEFAULT_CHUNK_SIZE_BYTES, PROVIDER_MAXIMUM_CHUNK_BYTES)
        # An exact multiple of the minimum is recommended by the provider and free.
        self.assertEqual(DEFAULT_CHUNK_SIZE_BYTES % PROVIDER_MINIMUM_CHUNK_BYTES, 0)


if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    unittest.main()
