"""Splits a byte stream into chunks a resumable upload can send.

Written for LORe's `/v2` upload path but deliberately ignorant of it: this module
performs no network I/O and knows nothing about OCI, HTTP or any provider. It turns
a stream into a sequence of `(index, startOffset, payload, isFinal)` and carries the
digest of everything it read.

Three rules drive the whole design, and none is discoverable from the OCI
specification -- they come from measuring real cloud storage and real Cloud Run.

**Boundaries are a function of offset, never of I/O timing.** Chunk `k` always spans
`[k * chunkSize, min((k + 1) * chunkSize, total))`. This matters because a resumable
upload that fails mid-chunk must resend *identical* bytes: LORe stages a proposal
before the provider confirms it, and rejects a retry whose size does not match. A
chunker that split on whatever a single `read()` happened to return would produce
different boundaries under different load and wedge the session, which is why
`_readExactly` loops rather than trusting one read.

**A non-final chunk is never emitted below the provider minimum.** Cloud storage
rejects a short non-final request, so a small trailing chunk cannot be sent as an
intermediate one. It rides the final chunk instead, which is exempt. Enforced three
ways: the constructor refuses a `chunkSizeBytes` below the minimum, `_readExactly`
refuses a `None` read, and `chunks()` refuses a short read followed by more data,
since a source that returns short and then returns more data (a non-blocking stream,
for instance) cannot be chunked deterministically.

**Sizing is bounded at both ends.** The defaults below are LORe's, but they are
constructor parameters rather than constants baked into the logic, so the same
chunker serves a destination with different limits.

Synchronous on purpose. It does no network I/O, and forcing an async interface on a
byte splitter would make it harder to call from synchronous code while buying
nothing; a caller in an event loop that cares about a multi-megabyte disk read can
offload it.
"""

from __future__ import annotations

from dataclasses import dataclass
import hashlib
from typing import BinaryIO, Iterator

# Cloud storage refuses a non-final resumable request below this. Measured against
# real GCS: a 10,240-byte non-final request is rejected, a 262,144-byte one is
# accepted, and a final request of any size is accepted. The rule is a minimum, not
# an alignment requirement, though an exact multiple is recommended and free.
PROVIDER_MINIMUM_CHUNK_BYTES = 262144

# Cloud Run rejects an HTTP/1 request body at or above this, at the Google frontend,
# before the service runs. Measured: 31 MiB reaches the application, 33 MiB returns
# 413, and chunked transfer encoding does not lift it.
PROVIDER_MAXIMUM_CHUNK_BYTES = 32 * 1024 * 1024

# Conservative.
#
# LORe materializes each request body in memory and runs `memory: 1Gi` with
# `concurrency: 40` (lumecode/services/service_deployments/lore/services.yaml). At
# full concurrency that is 25.6 MiB per request if the whole container were available
# for bodies, which it is not -- runtime, application, proto objects and the forward
# to storage all take a share. Assuming roughly half is available gives about
# 12.8 MiB per request, and 4 MiB sits comfortably inside it: 160 MiB of bodies
# against 1 GiB, about 16% of the container.
#
# The "roughly half" term is an estimate, and it is the one that picks this number.
# `concurrency: 40` is also a configured ceiling rather than observed load. Smaller
# chunks are not free either: each costs two database commits plus a storage call, so
# a 1 GB source is roughly 256 chunks and 768 backend operations at this size.
#
# Whether this default moves off 4 MiB is an open decision. Staging runs measured
# single-client throughput at chunk sizes up to 31.75 MiB (the largest 256 KiB
# multiple whose request fits under Cloud Run's 32 MiB HTTP/1 cap once headers are
# added); they did not measure the memory share the estimate above rests on, and at
# `concurrency: 40` that size would put ~1.24 GiB of bodies against the 1 GiB
# container -- a client option, not a default candidate.
DEFAULT_CHUNK_SIZE_BYTES = 4 * 1024 * 1024


class ChunkerError(Exception):
    pass


@dataclass(frozen=True)
class Chunk:
    """One piece of the stream, positioned absolutely rather than relatively."""

    index: int
    startOffset: int
    payload: bytes
    isFinal: bool

    @property
    def endOffset(self) -> int:
        """Exclusive, so `endOffset` of the final chunk is the total size."""
        return self.startOffset + len(self.payload)


class StreamChunker:
    """Reads a stream once, yielding chunks and accumulating their digest.

    Single-use, and enforced from the first chunk rather than the last. A second
    iterator would restart at offset zero while the source sat wherever the first
    one left it -- including the chunk it had already read ahead -- and would
    silently produce chunks whose declared offsets did not match their bytes.

    `digest()` is available only once every chunk has been produced. A digest over a
    partially read stream describes something that was never uploaded, and returning
    one would be a quieter bug than refusing.
    """

    def __init__(
        self,
        source: BinaryIO,
        *,
        chunkSizeBytes: int = DEFAULT_CHUNK_SIZE_BYTES,
        minimumChunkBytes: int = PROVIDER_MINIMUM_CHUNK_BYTES,
        maximumChunkBytes: int = PROVIDER_MAXIMUM_CHUNK_BYTES,
    ) -> None:
        if minimumChunkBytes < 0:
            raise ChunkerError(
                f"minimum chunk size {minimumChunkBytes} is negative; a negative "
                "minimum is meaningless"
            )
        if chunkSizeBytes <= 0:
            raise ChunkerError(
                f"chunk size {chunkSizeBytes} must be positive; a zero size would "
                "read nothing and report the digest of an empty source for a "
                "non-empty one"
            )
        if chunkSizeBytes < minimumChunkBytes:
            raise ChunkerError(
                f"chunk size {chunkSizeBytes} is below the {minimumChunkBytes}-byte "
                "provider minimum for a non-final request; a smaller chunk could "
                "only ever be sent as the final one"
            )
        if chunkSizeBytes >= maximumChunkBytes:
            raise ChunkerError(
                f"chunk size {chunkSizeBytes} is at or above the "
                f"{maximumChunkBytes}-byte request ceiling; the request would be "
                "rejected before it reached the service"
            )
        self._source = source
        self._chunkSizeBytes = chunkSizeBytes
        self._digest = hashlib.sha256()
        self._totalBytesRead = 0
        self._sourceBytesRead = 0
        self._started = False
        self._finished = False

    def chunks(self) -> Iterator[Chunk]:
        """Yield every chunk in order, the last one flagged final.

        Reads one chunk ahead, because whether a chunk is the last cannot be known
        until the read after it comes back empty. That lookahead is also what lets a
        stream of unknown length be chunked at all -- nothing here needs a size in
        advance.
        """
        if self._started:
            raise ChunkerError("this chunker has already begun consuming its source")
        self._started = True
        index = 0
        startOffset = 0
        pending = self._readExactly(self._chunkSizeBytes)
        while True:
            lookahead = self._readExactly(self._chunkSizeBytes)
            if lookahead and len(pending) < self._chunkSizeBytes:
                raise ChunkerError(
                    f"source returned a short read of {len(pending)} bytes at offset "
                    f"{startOffset} that was not end of stream; this chunker requires a "
                    "blocking source that only returns short on end of stream"
                )
            isFinal = not lookahead
            self._digest.update(pending)
            self._totalBytesRead += len(pending)
            if isFinal:
                # Set before the yield, not after. Otherwise a caller holding the
                # final chunk cannot ask for the digest until it advances the
                # iterator once more, which is a surprising thing to have to know.
                self._finished = True
            yield Chunk(
                index=index,
                startOffset=startOffset,
                payload=pending,
                isFinal=isFinal,
            )
            if isFinal:
                break
            index += 1
            startOffset += len(pending)
            pending = lookahead

    def digest(self) -> str:
        if not self._finished:
            raise ChunkerError(
                "digest is only available once the source has been fully chunked"
            )
        return f"sha256:{self._digest.hexdigest()}"

    def totalBytesRead(self) -> int:
        """The count of bytes yielded so far, equivalently the count digested.

        During iteration this lags the source by up to one chunk, because `chunks()`
        reads one chunk ahead. Once `chunks()` is exhausted it equals the source
        length.
        """
        return self._totalBytesRead

    def _readExactly(self, count: int) -> bytes:
        """Read exactly `count` bytes, or fewer only at end of stream.

        The loop is the point. `read(n)` is permitted to return fewer than `n` bytes
        whenever it likes -- a pipe, a socket, a slow disk -- and a chunker that
        trusted a single call would cut chunks at whatever boundary the operating
        system happened to hand back. Those boundaries would then differ between the
        original attempt and a retry, which is exactly what the upload session
        rejects, and it would only show up under load.

        A `None` read is refused rather than treated as end of stream. A
        non-blocking source returns `None` when no data is ready yet, and when that
        lands exactly on a chunk boundary it is the lookahead read itself that comes
        back empty: the preceding full chunk is then indistinguishable from the last
        one, is marked final, and everything after it is dropped under a digest that
        is self-consistent over the truncated prefix.
        """
        buffer = bytearray()
        while len(buffer) < count:
            piece = self._source.read(count - len(buffer))
            if piece is None:
                raise ChunkerError(
                    f"source returned None at offset {self._sourceBytesRead}, which is "
                    "a non-blocking source with no data available; this chunker "
                    "requires a blocking source"
                )
            if piece == b"":
                break
            buffer.extend(piece)
            self._sourceBytesRead += len(piece)
        return bytes(buffer)
