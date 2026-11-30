from __future__ import annotations

import argparse
import asyncio
import base64
import binascii
import json
import os
import stat
import sys
import time
from collections.abc import AsyncIterator, Callable, Iterator
from dataclasses import dataclass
from typing import TYPE_CHECKING, BinaryIO, TextIO

from lumecode.actgraph.lumectl.core.cluster_api_client import (
    async_awaitAsCommand,
    async_sendMutatingRequest,
    runClusterApiCommand,
)
from lumecode.actgraph.lumectl.core.cluster_resolution import addClusterSelectionArguments
from lumecode.actgraph.lumectl.core.errors import ErrorType, LumeCliError, makeError
from lumecode.actgraph.lumectl.core.spinner import FRAME_SECONDS, SPINNER_FRAMES
from lumecode.actgraph.lumectl.core.types import CommandResponse, RawOutput, RuntimeConfig
from lumecode.actgraph.lumectl.jobs.shared import _nonNegativeSeconds, _positiveSeconds

if TYPE_CHECKING:
    from lumesof.actgraph import Client

#: `--timeout`'s default: the SDK's sync call default, `_SYNC_CALL_DEFAULT_TIMEOUT_MS`.
_DEFAULT_TIMEOUT_SECONDS = 60.0
#: `--ready-wait-timeout`'s default: how long a not-yet-started app is retried.
_DEFAULT_READY_WAIT_SECONDS = 60.0

#: `--idempotency-key`'s bound, the cluster API's (boundary design §9).
_MAX_IDEMPOTENCY_KEY_BYTES = 256
#: The longest `--timeout` sent without an idempotency key: the cluster API
#: holds a request at most 90 s and refuses an unkeyed call longer than that
#: (boundary design §9).
_MAX_UNKEYED_TIMEOUT_MS = 90_000

#: `--parallelism`'s bounds: how many calls of a `--payloads-file` are in flight at once.
_MIN_PARALLELISM = 1
_MAX_PARALLELISM = 64
#: The keys a `--payloads-file` line may carry.
_LINE_PAYLOAD_KEY = "payload_base64"
_LINE_TYPE_URL_KEY = "payload_type_url"

#: What the command says about a request that was sent and not answered:
#: without `--idempotency-key` sending it again may deliver it twice; with one,
#: the same command again is delivered at most once (boundary design §11, §12).
INJECT_OUTCOME_UNKNOWN_MESSAGE = (
    "the message may have been injected; check before re-sending"
)
INVOKE_OUTCOME_UNKNOWN_MESSAGE = (
    "the request may have reached the job; check before re-sending"
)
KEYED_INJECT_OUTCOME_UNKNOWN_MESSAGE = (
    "the message may have been injected; re-run with the same --idempotency-key to "
    "deliver it once"
)
KEYED_INVOKE_OUTCOME_UNKNOWN_MESSAGE = (
    "the request may have reached the job; re-run with the same --idempotency-key to "
    "run it at most once"
)


def _renderReply(reply: bytes) -> tuple[str, str]:
    """The reply as printable text and its encoding: UTF-8 when it decodes, else base64."""
    try:
        return reply.decode("utf-8"), "utf-8"
    except UnicodeDecodeError:
        return base64.b64encode(reply).decode("ascii"), "base64"


async def _async_invokeApp(
    client: "Client",
    *,
    appId: str,
    payload: bytes,
    typeUrl: str,
    timeoutMs: int,
    readyWaitSeconds: float,
    idempotencyKey: str | None,
) -> CommandResponse:
    """One synchronous call to the app's running synchronous job (`POST /v1/apps/{app_id}:invoke`)."""
    from lumesof.actgraph import SyncJobClient

    syncClient = SyncJobClient(rootClient=client, appId=appId)
    reply = await async_sendMutatingRequest(
        syncClient.async_call(
            payload=payload,
            payloadTypeUrl=typeUrl,
            timeoutMs=timeoutMs,
            readyWaitSeconds=readyWaitSeconds,
            idempotencyKey=idempotencyKey,
        )
    )
    response, encoding = _renderReply(reply)
    data = {
        "appId": appId,
        "mode": "sync",
        "response": response,
        "responseEncoding": encoding,
    }
    if idempotencyKey is not None:
        data["idempotencyKey"] = idempotencyKey
    return CommandResponse(
        command="requests submit-sync",
        success=True,
        message=f"Sync request answered for app '{appId}': {response}",
        data=data,
    )


async def _async_injectIntoApp(
    client: "Client",
    *,
    appId: str,
    payload: bytes,
    typeUrl: str,
    timeoutMs: int,
    readyWaitSeconds: float,
    idempotencyKey: str | None,
) -> CommandResponse:
    """One message into the app's running asynchronous job (`POST /v1/apps/{app_id}:inject`)."""
    injected = await async_sendMutatingRequest(
        client.async_injectMessage(
            appId=appId,
            payload=payload,
            payloadTypeUrl=typeUrl,
            timeoutMs=timeoutMs,
            readyWaitSeconds=readyWaitSeconds,
            idempotencyKey=idempotencyKey,
        )
    )
    data = {
        "appId": appId,
        "mode": "async",
        "injectMessageAccepted": injected.accepted,
        "traceId": injected.traceId,
    }
    if idempotencyKey is not None:
        data["idempotencyKey"] = idempotencyKey
    return CommandResponse(
        command="requests submit-sync",
        success=True,
        message=f"Submitted async sync request for app '{appId}'.",
        data=data,
    )


def _outcomeUnknownMessage(*, asyncMode: bool, keyed: bool) -> str:
    if asyncMode:
        return KEYED_INJECT_OUTCOME_UNKNOWN_MESSAGE if keyed else INJECT_OUTCOME_UNKNOWN_MESSAGE
    return KEYED_INVOKE_OUTCOME_UNKNOWN_MESSAGE if keyed else INVOKE_OUTCOME_UNKNOWN_MESSAGE


async def _async_submitOne(
    client: "Client",
    *,
    asyncMode: bool,
    appId: str,
    payload: bytes,
    typeUrl: str,
    timeoutMs: int,
    readyWaitSeconds: float,
    idempotencyKey: str | None,
) -> CommandResponse:
    """One call, inject or invoke: the single code path of a lone `--payload` and of each file line."""
    call = _async_injectIntoApp if asyncMode else _async_invokeApp
    return await call(
        client,
        appId=appId,
        payload=payload,
        typeUrl=typeUrl,
        timeoutMs=timeoutMs,
        readyWaitSeconds=readyWaitSeconds,
        idempotencyKey=idempotencyKey,
    )


def _idempotencyKeySizeError(key: str, *, flag: str) -> LumeCliError | None:
    """Why the cluster API would refuse `key`, as a validation error naming `flag`; None when it would not."""
    # argparse accepts `--idempotency-key ""`; the cluster API refuses it,
    # any key over its bound, and argv bytes that are not UTF-8.
    try:
        size = len(key.encode("utf-8"))
    except UnicodeEncodeError:
        return makeError(ErrorType.validation, f"{flag} must be valid UTF-8.")
    if not 1 <= size <= _MAX_IDEMPOTENCY_KEY_BYTES:
        return makeError(
            ErrorType.validation,
            f"{flag} must be 1 to {_MAX_IDEMPOTENCY_KEY_BYTES} bytes of UTF-8; it is {size}.",
        )
    return None


def _refuseUnkeyedTimeoutPastTheCeiling(args: argparse.Namespace, *, keyFlag: str) -> None:
    """Refuse an unkeyed `--timeout` above the cluster API's 90 s request ceiling, before anything is sent.

    The SDK refuses such a call itself (`ValueError`); refusing it here makes
    it a validation error in the `--output` format, once for a whole
    `--payloads-file`.
    """
    if _timeoutMs(args) > _MAX_UNKEYED_TIMEOUT_MS:
        raise makeError(
            ErrorType.validation,
            f"--timeout above {_MAX_UNKEYED_TIMEOUT_MS // 1000} needs {keyFlag}: the cluster API "
            f"holds a request at most {_MAX_UNKEYED_TIMEOUT_MS // 1000} s, and only a call with an "
            "idempotency key is resent past it.",
        )


def runSyncRequest(args: argparse.Namespace, runtimeConfig: RuntimeConfig):
    appId = args.app_id
    if not appId.strip():
        # argparse accepts `--app-id ""`; the call needs an app to address.
        raise makeError(ErrorType.validation, "--app-id must name an app; it is empty.")
    if args.payloads_file is not None:
        return _runPayloadsFile(args, runtimeConfig)
    for flag, value in (
        ("--idempotency-key-prefix", args.idempotency_key_prefix),
        ("--parallelism", args.parallelism),
        ("--output-file", args.output_file),
    ):
        if value is not None:
            raise makeError(ErrorType.validation, f"{flag} needs --payloads-file.")
    idempotencyKey = args.idempotency_key
    if idempotencyKey is not None:
        error = _idempotencyKeySizeError(idempotencyKey, flag="--idempotency-key")
        if error is not None:
            raise error
    else:
        _refuseUnkeyedTimeoutPastTheCeiling(args, keyFlag="--idempotency-key")
    asyncMode = bool(args.async_mode)
    payload = args.payload.encode("utf-8")
    return runClusterApiCommand(
        runtimeConfig,
        lambda client: _async_submitOne(
            client,
            asyncMode=asyncMode,
            appId=appId,
            payload=payload,
            typeUrl=args.payload_type_url,
            timeoutMs=_timeoutMs(args),
            readyWaitSeconds=args.ready_wait_timeout,
            idempotencyKey=idempotencyKey,
        ),
        outcomeUnknownMessage=_outcomeUnknownMessage(
            asyncMode=asyncMode, keyed=idempotencyKey is not None
        ),
    )


def _timeoutMs(args: argparse.Namespace) -> int:
    return max(int(args.timeout * 1000), 1)


# ------------------------------------------------------------ --payloads-file

#: How many bytes one read of a `--payloads-file` asks for.
_READ_CHUNK_BYTES = 64 * 1024


@dataclass(frozen=True)
class _FileRequest:
    """One line of a `--payloads-file`: what is sent for it."""

    line: int
    payload: bytes
    typeUrl: str
    idempotencyKey: str | None


def _lineError(line: int, problem: str) -> LumeCliError:
    return makeError(
        ErrorType.validation,
        f"--payloads-file line {line}: {problem}",
        details={"line": line},
    )


def _unreadable(path: str, exc: BaseException) -> LumeCliError:
    source = "- (stdin)" if path == "-" else path
    return makeError(
        ErrorType.validation,
        f"--payloads-file {source} cannot be read: {exc}",
        details={"path": path},
    )


class _LineSplitter:
    """Bytes in, `(line number, line bytes)` out: split on "\\n" only, one trailing "\\r" stripped.

    Not `str.splitlines`, which would also end a line inside a JSON string at
    U+2028, U+0085 or a form feed and renumber every later line; and not a
    text stream's own iteration, which with `newline=""` still ends a line at
    a bare "\\r". Line numbers are the source's own, from 1; a blank line is
    numbered too. A last line without "\\n" is a line; an empty last piece is
    not.
    """

    def __init__(self) -> None:
        self._pending = bytearray()
        self._line = 0

    def feed(self, chunk: bytes) -> list[tuple[int, bytes]]:
        if b"\n" not in chunk:
            self._pending += chunk
            return []
        self._pending += chunk
        *complete, rest = bytes(self._pending).split(b"\n")
        self._pending = bytearray(rest)
        return [self._numbered(piece) for piece in complete]

    def end(self) -> list[tuple[int, bytes]]:
        if not self._pending:
            return []
        piece = bytes(self._pending)
        self._pending = bytearray()
        return [self._numbered(piece)]

    def _numbered(self, piece: bytes) -> tuple[int, bytes]:
        self._line += 1
        return self._line, piece[:-1] if piece.endswith(b"\r") else piece


def _pathLines(path: str) -> Iterator[tuple[int, bytes]]:
    """A file's lines, read a chunk at a time; unreadable is a validation error naming the path."""
    splitter = _LineSplitter()
    try:
        with open(path, "rb") as handle:
            while chunk := handle.read(_READ_CHUNK_BYTES):
                yield from splitter.feed(chunk)
    except OSError as exc:
        raise _unreadable(path, exc) from exc
    yield from splitter.end()


def _pipeDescriptor(stream: BinaryIO) -> int | None:
    """`stream`'s descriptor when it is a pipe, socket or terminal, which can wait on a writer; else None.

    Those go through `connect_read_pipe`. A regular file (which it refuses),
    another character device such as /dev/null (which epoll refuses) or an
    in-memory stream never waits on a writer, so it is read directly.
    """
    try:
        descriptor = stream.fileno()
    except (AttributeError, OSError, ValueError):
        return None
    mode = os.fstat(descriptor).st_mode
    if stat.S_ISFIFO(mode) or stat.S_ISSOCK(mode) or os.isatty(descriptor):
        return descriptor
    return None


async def _async_streamLines(stream: BinaryIO) -> AsyncIterator[tuple[int, bytes]]:
    """stdin's lines as they arrive, never blocking the event loop while it waits for the next.

    A pipe, socket or terminal is read through asyncio's pipe reader
    (`connect_read_pipe` on a duplicate of its descriptor, so stdin itself is
    not closed), a chunk at a time: in-flight calls go on completing while
    the producer has not written the next line, and the producer blocks on a
    full pipe while lumectl is busy (it reads ahead at most a chunk plus the
    reader's own buffer). Anything else (`_pipeDescriptor`) -- a regular file
    redirected to stdin, /dev/null -- is read a chunk at a time directly: its
    read never waits on a writer.
    """
    splitter = _LineSplitter()
    descriptor = _pipeDescriptor(stream)
    if descriptor is None:
        try:
            while chunk := stream.read(_READ_CHUNK_BYTES):
                for item in splitter.feed(chunk):
                    yield item
        except OSError as exc:
            raise _unreadable("-", exc) from exc
        for item in splitter.end():
            yield item
        return
    loop = asyncio.get_running_loop()
    wasBlocking = os.get_blocking(descriptor)
    reader = asyncio.StreamReader(limit=_READ_CHUNK_BYTES, loop=loop)
    pipe = os.fdopen(os.dup(descriptor), "rb", buffering=0)
    try:
        transport, _ = await loop.connect_read_pipe(
            lambda: asyncio.StreamReaderProtocol(reader, loop=loop), pipe
        )
    except BaseException:
        pipe.close()
        raise
    try:
        while True:
            try:
                chunk = await reader.read(_READ_CHUNK_BYTES)
            except OSError as exc:
                raise _unreadable("-", exc) from exc
            if not chunk:
                break
            for item in splitter.feed(chunk):
                yield item
        for item in splitter.end():
            yield item
    finally:
        # The transport stops reading at once but closes its file only on the
        # loop's next turn; the file is closed here, so the duplicate is gone
        # when this generator is.
        transport.close()
        pipe.close()
        # The duplicate shares stdin's open file, so its O_NONBLOCK is stdin's.
        os.set_blocking(descriptor, wasBlocking)


def _parsePayloadsLine(
    line: int, raw: bytes, *, defaultTypeUrl: str, keyPrefix: str | None
) -> _FileRequest | None:
    """One line's request, or None for a blank line; a malformed line is a validation error naming it.

    The one parser of both sources and both passes. A line's key is
    `{keyPrefix}-{line}`, checked against the cluster API's bound here.
    """
    try:
        text = raw.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise _lineError(line, f"not UTF-8: {exc}.") from None
    if not text.strip():
        return None
    try:
        entry = json.loads(text)
    except json.JSONDecodeError as exc:
        raise _lineError(line, f"not JSON: {exc.msg}.") from None
    if not isinstance(entry, dict):
        raise _lineError(line, f"must be a JSON object with {_LINE_PAYLOAD_KEY}.")
    unknown = sorted(set(entry) - {_LINE_PAYLOAD_KEY, _LINE_TYPE_URL_KEY})
    if unknown:
        raise _lineError(
            line,
            f"unknown key {', '.join(unknown)}; a line has {_LINE_PAYLOAD_KEY} "
            f"and, optionally, {_LINE_TYPE_URL_KEY}.",
        )
    encoded = entry.get(_LINE_PAYLOAD_KEY)
    if not isinstance(encoded, str):
        raise _lineError(line, f"{_LINE_PAYLOAD_KEY} must be a string of standard base64.")
    try:
        payload = base64.b64decode(encoded, validate=True)
    except (binascii.Error, ValueError):
        raise _lineError(line, f"{_LINE_PAYLOAD_KEY} is not standard base64.") from None
    typeUrl = entry.get(_LINE_TYPE_URL_KEY, defaultTypeUrl)
    # The SDK's own rule (`_requireTypeUrl`): a blank type URL would
    # raise from the call itself, after earlier lines were sent.
    if not isinstance(typeUrl, str) or not typeUrl.strip():
        raise _lineError(line, f"{_LINE_TYPE_URL_KEY} must be a non-empty string.")
    idempotencyKey = None
    if keyPrefix is not None:
        idempotencyKey = f"{keyPrefix}-{line}"
        error = _idempotencyKeySizeError(
            idempotencyKey, flag=f"--idempotency-key-prefix's key for line {line}"
        )
        if error is not None:
            raise error
    return _FileRequest(line=line, payload=payload, typeUrl=typeUrl, idempotencyKey=idempotencyKey)


_NO_REQUESTS_MESSAGE = "--payloads-file has no requests; every line is blank."


def _validatePayloadsFile(path: str, *, defaultTypeUrl: str, keyPrefix: str | None) -> int:
    """Pass 1 over a file: every line validated, nothing held; how many requests it has.

    Raises:
        LumeCliError: validation, naming the first malformed line, an
            unreadable file, or a file of blank lines.
    """
    count = 0
    for line, raw in _pathLines(path):
        if _parsePayloadsLine(line, raw, defaultTypeUrl=defaultTypeUrl, keyPrefix=keyPrefix):
            count += 1
    if count == 0:
        raise makeError(ErrorType.validation, _NO_REQUESTS_MESSAGE)
    return count


async def _async_fileRequests(
    lines: Iterator[tuple[int, bytes]] | AsyncIterator[tuple[int, bytes]],
    *,
    defaultTypeUrl: str,
    keyPrefix: str | None,
) -> AsyncIterator[_FileRequest]:
    """The requests of `lines`, parsed one at a time as a worker asks for the next.

    A malformed line raises its validation error when it is reached; so does
    a source of blank lines only, at its end.
    """
    sent = 0
    try:
        if isinstance(lines, AsyncIterator):
            async for line, raw in lines:
                request = _parsePayloadsLine(line, raw, defaultTypeUrl=defaultTypeUrl, keyPrefix=keyPrefix)
                if request is not None:
                    sent += 1
                    yield request
        else:
            for line, raw in lines:
                request = _parsePayloadsLine(line, raw, defaultTypeUrl=defaultTypeUrl, keyPrefix=keyPrefix)
                if request is not None:
                    sent += 1
                    yield request
    finally:
        # However the batch stops -- EOF, a malformed line, a failed write,
        # Ctrl-C -- the reader is closed now: stdin's duplicate descriptor
        # and its pipe transport, and stdin's blocking mode restored, before
        # the command returns.
        if isinstance(lines, AsyncIterator):
            aclose = getattr(lines, "aclose", None)
            if aclose is not None:
                await aclose()
        else:
            close = getattr(lines, "close", None)
            if close is not None:
                close()
    if sent == 0:
        raise makeError(ErrorType.validation, _NO_REQUESTS_MESSAGE)


class _FileProgress:
    """`Sending <n> requests (<p> at a time)... <done>/<n>` on a terminal; then `sent=<n> errors=<m>`.

    The shared spinner's frames and period (`core/spinner.py`), as
    `clusters/operation_progress.py` draws its step lines. Without a known
    total (stdin) the count runs on alone. On a terminal the line ends
    `done.`, `stopped.` (a malformed stdin line or an unwritable output) or
    `interrupted.`; on or off a terminal the batch ends with one line,
    `sent=<records written> errors=<records with an error>`.
    """

    _CLEAR_TO_END = "\x1b[K"

    def __init__(
        self, *, stream: TextIO, animate: bool, total: int | None, parallelism: int
    ) -> None:
        self._stream = stream
        self._animate = animate
        self._total = total
        if total is None:
            self._label = f"Sending requests ({parallelism} at a time)"
        else:
            noun = "request" if total == 1 else "requests"
            self._label = f"Sending {total} {noun} ({parallelism} at a time)"
        self._done = 0
        self._errors = 0
        self._frame = 0

    @property
    def animate(self) -> bool:
        return self._animate

    def start(self) -> None:
        self._draw()

    def turn(self) -> None:
        """The next frame, the count unchanged: the line turns while calls are in flight."""
        self._frame += 1
        self._draw()

    def advance(self, *, failed: bool) -> None:
        self._done += 1
        self._errors += int(failed)
        self._frame += 1
        self._draw()

    def finish(self, *, stopped: bool = False) -> None:
        self._end("stopped." if stopped else "done.")

    def interrupt(self) -> None:
        """End the line `interrupted.`: the calls were cancelled (Ctrl-C)."""
        self._end("interrupted.")

    def _count(self) -> str:
        return f"{self._done}" if self._total is None else f"{self._done}/{self._total}"

    def _end(self, word: str) -> None:
        if self._animate:
            self._stream.write(f"\r{self._label}... {self._count()} {word}{self._CLEAR_TO_END}\n")
        self._stream.write(f"sent={self._done} errors={self._errors}\n")
        self._stream.flush()

    def _draw(self) -> None:
        if not self._animate:
            return
        frame = SPINNER_FRAMES[self._frame % len(SPINNER_FRAMES)]
        self._stream.write(f"\r{self._label}... {frame} {self._count()}{self._CLEAR_TO_END}")
        self._stream.flush()


def _replyBytes(data: dict) -> bytes:
    if data["responseEncoding"] == "utf-8":
        return data["response"].encode("utf-8")
    return base64.b64decode(data["response"])


def _errorJson(error: LumeCliError) -> dict:
    details = error.details or {}
    rendered = {
        "code": error.code,
        "message": error.message,
        "retryable": bool(details.get("retryable", False)),
    }
    if error.details is not None:
        rendered["details"] = error.details
    return rendered


def _record(
    request: _FileRequest,
    *,
    latencyMs: int,
    response: CommandResponse | None,
    error: LumeCliError | None,
) -> dict:
    """One line's output record: `line`, `latency_ms`, `idempotency_key`?, then the reply or `error`."""
    record: dict = {"line": request.line, "latency_ms": latencyMs}
    if request.idempotencyKey is not None:
        record["idempotency_key"] = request.idempotencyKey
    if error is not None:
        record["error"] = _errorJson(error)
        return record
    assert response is not None
    data = response.data
    if data["mode"] == "async":
        record["accepted"] = data["injectMessageAccepted"]
        record["trace_id"] = data["traceId"]
    else:
        record["reply_base64"] = base64.b64encode(_replyBytes(data)).decode("ascii")
    return record


class _RecordWriter:
    """Writes each record as one JSON line and flushes it; a failed write is a validation error naming the output.

    After a failed write nothing more is written: every later record is
    dropped and raises the same error. A failed stdout (a reader that closed
    the pipe, `lumectl ... | head -1`) is pointed at /dev/null as Python's
    SIGPIPE advice says, so the interpreter's flush of what is left in its
    buffer at shutdown cannot fail into the dead pipe and turn the exit into
    120 with "Exception ignored".
    """

    def __init__(self, handle: TextIO, *, path: str) -> None:
        self._handle = handle
        self._path = path
        self._failure: LumeCliError | None = None

    @property
    def failed(self) -> bool:
        return self._failure is not None

    def write(self, record: dict) -> None:
        if self._failure is not None:
            raise self._failure
        try:
            self._handle.write(json.dumps(record, sort_keys=True) + "\n")
            self._handle.flush()
        except OSError as exc:
            target = "- (stdout)" if self._path == "-" else self._path
            self._failure = makeError(
                ErrorType.validation,
                f"--output-file {target} cannot be written: {exc}",
                details={"path": self._path},
            )
            if self._path == "-":
                _discardStdout(self._handle)
            raise self._failure from exc


def _discardStdout(handle: TextIO) -> None:
    """Point `handle`'s descriptor at /dev/null; a stream without one (in-process capture) is left alone."""
    try:
        descriptor = handle.fileno()
    except (OSError, ValueError):
        return
    devnull = os.open(os.devnull, os.O_WRONLY)
    try:
        os.dup2(devnull, descriptor)
    finally:
        os.close(devnull)


async def _async_sendFileRequests(
    client: "Client",
    runtimeConfig: RuntimeConfig,
    requests: AsyncIterator[_FileRequest],
    *,
    asyncMode: bool,
    appId: str,
    timeoutMs: int,
    readyWaitSeconds: float,
    parallelism: int,
    progress: _FileProgress,
    writeRecord: Callable[[dict], None],
    clock: Callable[[], float] = time.monotonic,
) -> None:
    """Every request on one `client` through exactly `parallelism` workers; each record written as its call ends.

    Each worker takes the next request from `requests` only when it is free,
    so the live tasks are bounded by `parallelism` whatever the source's
    length, and neither requests nor results are held: a request is parsed
    when a worker takes it and its record is written (`writeRecord`) when its
    call finishes, in completion order. A lock serialises the taking, since
    the source reads asynchronously.

    A line's failure, whatever it raised, is that line's record and the
    others go on. A malformed line taken from the source, or a failed write,
    stops the taking: the calls already in flight finish and are written,
    then its `LumeCliError` is raised. Cancellation (Ctrl-C) propagates
    through the workers.
    """
    taking = asyncio.Lock()
    stop: LumeCliError | None = None

    async def async_call(request: _FileRequest) -> dict:
        started = clock()
        response: CommandResponse | None = None
        error: LumeCliError | None = None
        try:
            response = await async_awaitAsCommand(
                runtimeConfig,
                _async_submitOne(
                    client,
                    asyncMode=asyncMode,
                    appId=appId,
                    payload=request.payload,
                    typeUrl=request.typeUrl,
                    timeoutMs=timeoutMs,
                    readyWaitSeconds=readyWaitSeconds,
                    idempotencyKey=request.idempotencyKey,
                ),
                outcomeUnknownMessage=_outcomeUnknownMessage(
                    asyncMode=asyncMode, keyed=request.idempotencyKey is not None
                ),
            )
        except LumeCliError as exc:
            error = exc
        except Exception as exc:  # noqa: BLE001 -- one line's failure never ends the batch.
            error = makeError(
                ErrorType.internal,
                f"{type(exc).__name__}: {exc}",
                details={"retryable": False},
            )
        latencyMs = max(int(round((clock() - started) * 1000)), 0)
        return _record(request, latencyMs=latencyMs, response=response, error=error)

    async def async_work() -> None:
        nonlocal stop
        while True:
            async with taking:
                if stop is not None:
                    return
                try:
                    request = await anext(requests, None)
                except LumeCliError as exc:
                    stop = exc
                    return
                if stop is not None:
                    # Another worker's write failed while this one waited
                    # for the line: it is dropped, never sent.
                    return
            if request is None:
                return
            record = await async_call(request)
            try:
                writeRecord(record)
            except LumeCliError as exc:
                if stop is None:
                    stop = exc
                return
            progress.advance(failed="error" in record)

    async def async_turn() -> None:
        while True:
            await asyncio.sleep(FRAME_SECONDS)
            progress.turn()

    progress.start()
    turning = asyncio.create_task(async_turn()) if progress.animate else None
    finished = False
    try:
        await asyncio.gather(*(async_work() for _ in range(parallelism)))
        finished = True
    finally:
        if turning is not None:
            turning.cancel()
        aclose = getattr(requests, "aclose", None)
        if aclose is not None:
            await aclose()
        if not finished:
            # Cancelled (Ctrl-C): the records already written stay written.
            progress.interrupt()
    progress.finish(stopped=stop is not None)
    if stop is not None:
        raise stop


def _openOutput(path: str) -> tuple[TextIO, bool]:
    """The output stream and whether lumectl opened (and so closes) it; unopenable is a validation error."""
    if path == "-":
        return sys.stdout, False
    try:
        return open(path, "w", encoding="utf-8"), True
    except OSError as exc:
        raise makeError(
            ErrorType.validation,
            f"--output-file {path} cannot be opened for writing: {exc}",
            details={"path": path},
        ) from exc


def _sameFile(first: str, second: str) -> bool:
    if first == second:
        return True
    try:
        return os.path.samefile(first, second)
    except OSError:
        return False


def _stdinIsFile(path: str) -> bool:
    """Whether stdin is the regular file `path` (`--payloads-file - < out.jsonl --output-file out.jsonl`).

    Only a regular file can be truncated under the reader; a terminal or a
    character device such as /dev/null shared by stdin and the output is not.
    """
    try:
        stdinStat = os.fstat(sys.stdin.fileno())
        pathStat = os.stat(path)
    except (AttributeError, OSError, ValueError):
        return False
    if not stat.S_ISREG(stdinStat.st_mode):
        return False
    return (stdinStat.st_dev, stdinStat.st_ino) == (pathStat.st_dev, pathStat.st_ino)


def _runPayloadsFile(args: argparse.Namespace, runtimeConfig: RuntimeConfig) -> RawOutput:
    """Every line of `--payloads-file` through one `Client`; one record per request on `--output-file`.

    A path is read twice, streaming: pass 1 validates every line before any
    is sent; pass 2 feeds the workers. stdin is read once, each line
    validated as it arrives; the first malformed one stops the batch after
    the calls in flight are written. Exit 0 when every request was sent and
    its record written, whatever the replies; non-zero only for a command
    failure.
    """
    if args.idempotency_key is not None:
        raise makeError(
            ErrorType.validation,
            "--idempotency-key names one call; with --payloads-file use --idempotency-key-prefix.",
        )
    keyPrefix = args.idempotency_key_prefix
    if keyPrefix is not None and not keyPrefix:
        raise makeError(ErrorType.validation, "--idempotency-key-prefix must not be empty.")
    if keyPrefix is None:
        # Every line is keyed by the prefix or none is: one refusal for the file.
        _refuseUnkeyedTimeoutPastTheCeiling(args, keyFlag="--idempotency-key-prefix")
    inputPath = args.payloads_file
    outputPath = "-" if args.output_file is None else args.output_file
    if outputPath != "-" and (
        _stdinIsFile(outputPath) if inputPath == "-" else _sameFile(inputPath, outputPath)
    ):
        raise makeError(
            ErrorType.validation,
            f"--output-file {outputPath} is the --payloads-file; writing it would destroy the input.",
            details={"path": outputPath},
        )
    parallelism = _MIN_PARALLELISM if args.parallelism is None else args.parallelism
    defaultTypeUrl = args.payload_type_url
    total: int | None = None
    if inputPath != "-":
        total = _validatePayloadsFile(inputPath, defaultTypeUrl=defaultTypeUrl, keyPrefix=keyPrefix)
        parallelism = min(parallelism, total)
    # After pass 1, so a malformed input leaves an existing output untouched;
    # before any request is sent.
    handle, opened = _openOutput(outputPath)
    try:
        writer = _RecordWriter(handle, path=outputPath)
        progress = _FileProgress(
            stream=sys.stderr,
            animate=sys.stderr.isatty(),
            total=total,
            parallelism=parallelism,
        )
        asyncMode = bool(args.async_mode)

        def requestsOf() -> AsyncIterator[_FileRequest]:
            lines = (
                _async_streamLines(sys.stdin.buffer)
                if inputPath == "-"
                else _pathLines(inputPath)
            )
            return _async_fileRequests(lines, defaultTypeUrl=defaultTypeUrl, keyPrefix=keyPrefix)

        runClusterApiCommand(
            runtimeConfig,
            lambda client: _async_sendFileRequests(
                client,
                runtimeConfig,
                requestsOf(),
                asyncMode=asyncMode,
                appId=args.app_id,
                timeoutMs=_timeoutMs(args),
                readyWaitSeconds=args.ready_wait_timeout,
                parallelism=parallelism,
                progress=progress,
                writeRecord=writer.write,
            ),
        )
    finally:
        if opened:
            try:
                handle.close()
            except OSError:
                # The close flushes what a failed write left buffered and
                # fails again; that failure is the one already raised.
                if not writer.failed:
                    raise
    return RawOutput(text="")


def _parallelism(value: str) -> int:
    try:
        parallelism = int(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(f"not a whole number: {value!r}") from exc
    if not _MIN_PARALLELISM <= parallelism <= _MAX_PARALLELISM:
        raise argparse.ArgumentTypeError(
            f"must be {_MIN_PARALLELISM} to {_MAX_PARALLELISM}, got {value!r}"
        )
    return parallelism


def addSyncSubmitParser(requestsSubparsers: argparse._SubParsersAction) -> None:
    submitParser = requestsSubparsers.add_parser(
        "submit-sync",
        help=(
            "Call an app's running job: invoke a synchronous job, or with --async-mode "
            "inject into an asynchronous one"
        ),
    )
    submitParser.add_argument(
        "--app-id",
        required=True,
        help=(
            "The app whose job is called. The job's type follows its DAG's links: invoke "
            "needs a synchronous job and --async-mode an asynchronous one; the cluster API "
            "refuses the other with a precondition error."
        ),
    )
    payloads = submitParser.add_mutually_exclusive_group(required=True)
    payloads.add_argument(
        "--payload",
        help=(
            "The message payload, sent as its UTF-8 bytes with --payload-type-url as a "
            "PROTO payload: it must be the serialized message the job's entry port expects."
        ),
    )
    payloads.add_argument(
        "--payloads-file",
        metavar="PATH",
        default=None,
        help=(
            "Send one call per line of PATH (- reads stdin) from this one process, through "
            "one connection pool, writing one record per call to --output-file. JSON Lines: "
            'each non-blank line is {"payload_base64": "<standard base64>"}, optionally with '
            '"payload_type_url" overriding --payload-type-url. A PATH is validated whole '
            "before any call is sent. stdin is read as it arrives, so a long-running producer "
            "can pipe lines in while calls are made (producer | lumectl ... --payloads-file -); "
            "each line is validated as it is read, and the first malformed one stops the "
            "reading: the calls already sent finish and are written, then the command exits "
            "10 naming that line. Exits 0 when every call was sent and its record written, "
            "whatever the replies; non-zero only when the command itself fails."
        ),
    )
    submitParser.add_argument(
        "--payload-type-url",
        required=True,
        help="The type URL of the message the job's entry port expects.",
    )
    submitParser.add_argument(
        "--async-mode",
        action="store_true",
        help="Inject into the app's asynchronous job instead of invoking a synchronous one.",
    )
    submitParser.add_argument(
        "--timeout",
        type=_positiveSeconds,
        default=_DEFAULT_TIMEOUT_SECONDS,
        help=(
            "The call's deadline in seconds, sent as timeout_ms (default 60). Without "
            "--idempotency-key at most 90: the cluster API holds a request at most 90 s. "
            "With --idempotency-key, the deadline (and replay window) is fixed at the first "
            "attempt as ready-wait plus timeout, each attempt sends the time left to it, and "
            "a call still running at 90 s is resent with the same key until its deadline."
        ),
    )
    submitParser.add_argument(
        "--ready-wait-timeout",
        type=_nonNegativeSeconds,
        default=_DEFAULT_READY_WAIT_SECONDS,
        help=(
            "Seconds to keep retrying while the app's job is submitted but not started "
            "(JOB_NOT_STARTED); 0 fails at once (default 60). With --idempotency-key, the "
            "deadline (and replay window) is fixed at the first attempt as ready-wait plus "
            "timeout."
        ),
    )
    submitParser.add_argument(
        "--parallelism",
        type=_parallelism,
        default=None,
        help=(
            f"With --payloads-file, how many calls are in flight at once, "
            f"{_MIN_PARALLELISM} to {_MAX_PARALLELISM} (default {_MIN_PARALLELISM})."
        ),
    )
    submitParser.add_argument(
        "--output-file",
        metavar="PATH",
        default=None,
        help=(
            "With --payloads-file, where the records go (default -, stdout); created or "
            "truncated before any call is sent, and never the --payloads-file itself. JSON "
            "Lines whatever --output is, one record per call written and flushed as the call "
            'finishes (completion order): "line" (the input\'s line number), "latency_ms", '
            '"idempotency_key" with --idempotency-key-prefix, then the reply -- '
            '"reply_base64", or with --async-mode "accepted" and "trace_id" -- or "error": '
            '{"code", "message", "retryable", "details"}. A record without "error" succeeded. '
            "lumectl computes no statistics; read the file with your own tools, e.g. "
            "jq -s 'sort_by(.line)'. stdout carries only records: a command error goes to "
            "stderr. A failed write (a closed stdout) stops the batch with exit 10."
        ),
    )
    keys = submitParser.add_mutually_exclusive_group()
    keys.add_argument(
        "--idempotency-key-prefix",
        metavar="PREFIX",
        default=None,
        help=(
            "With --payloads-file, key each line's call PREFIX-<line number>, the file's own "
            "line numbers from 1: a re-run of the same file delivers each line once, as "
            "--idempotency-key does for one call. Each key is 1 to 256 bytes of UTF-8."
        ),
    )
    keys.add_argument(
        "--idempotency-key",
        default=None,
        help=(
            "A key of 1 to 256 bytes of UTF-8 naming this call; an empty, longer or non-UTF-8 "
            "one is a validation error before any request. The same key again on the "
            "same job is delivered once: an inject is stored once and answered again; an "
            "invoke, running or finished, answers the first call's reply until its deadline "
            "(the key's replay window). A re-run computes a new deadline, so it returns the "
            "stored reply only while the first call's window is open and is refused 409 "
            "after; for at-most-once across re-runs inside the window, re-run with the "
            "same key; after it, the outcome is the app's to read."
        ),
    )
    addClusterSelectionArguments(submitParser)
    submitParser.set_defaults(
        runCommand=runSyncRequest,
        commandPath="requests submit-sync",
        errorsToStderr=_batchErrorsToStderr,
    )


def _batchErrorsToStderr(args: argparse.Namespace) -> bool:
    """A batch's stdout is its records: every command error (`runCli`) goes to stderr instead."""
    return args.payloads_file is not None
