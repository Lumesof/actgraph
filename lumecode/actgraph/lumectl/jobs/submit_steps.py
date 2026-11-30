"""`jobs submit`'s steps, shown on stderr while it works (lumectl design, Jobs).

The same style as `clusters create`'s operation steps
(`clusters/operation_progress.py`), for steps lumectl runs itself:

- on a terminal, gcloud-style: `<label>... ` with a spinner turning every
  `FRAME_SECONDS` while the step runs, the line ending `done.` or `failed.`;
- off one, one line per step once it ends: `<label>: done`, or
  `<label>: failed: <error text>`;
- with `--output json`, nothing.

A terminal gets the line form too when the root logger logs DEBUG
(`--verbosity debug`), so log records never land inside a spinner line.

Every write is best-effort: a stream that fails (a closed pipe, a closed
stream) is written no more, and the command's outcome never depends on it --
including the process's exit code: when the stream is `sys.stderr`, it is
replaced with `os.devnull`, or the interpreter's flush at shutdown would fail
on the text left in its buffer and exit 120.

The error a failed step raises is still raised: the command reports it as
it reports any error, on stdout.

A minimal spinner of its own: lumectl has no shared one yet.
"""

from __future__ import annotations

import logging
import os
import sys
import threading
from types import TracebackType
from typing import TextIO

SPINNER_FRAMES = "|/-\\"
FRAME_SECONDS = 0.25

_CLEAR_TO_END = "\x1b[K"


def isTerminal(stream: TextIO) -> bool:
    """Whether `stream` is a terminal; a stream that cannot say is not one."""
    isatty = getattr(stream, "isatty", None)
    try:
        return bool(isatty()) if callable(isatty) else False
    except (OSError, ValueError):
        return False


class SubmitSteps:
    """Shows each `step` on `stream`; nothing when not `enabled`."""

    def __init__(self, *, stream: TextIO | None, enabled: bool) -> None:
        self._stream = stream
        self._enabled = enabled and stream is not None
        # Decided once: at DEBUG, log records interleave with the steps.
        self._animate = (
            self._enabled
            and isTerminal(stream)
            and logging.getLogger().getEffectiveLevel() > logging.DEBUG
        )
        self._lock = threading.Lock()
        self._broken = False
        # What stands in for a broken `sys.stderr`; held here for the process's life.
        self._devnull: TextIO | None = None

    @classmethod
    def disabled(cls) -> SubmitSteps:
        return cls(stream=None, enabled=False)

    @classmethod
    def forOutput(cls, *, output: str, stream: TextIO) -> SubmitSteps:
        """Shown on `stream` unless the command's output is JSON."""
        return cls(stream=stream, enabled=output != "json")

    def step(self, label: str) -> _Step:
        """A context manager showing `label` while its block runs, and how it ended."""
        return _Step(self, label)

    def _begin(self, label: str) -> tuple[threading.Event, threading.Thread | None]:
        stop = threading.Event()
        if not self._animate:
            return stop, None
        spinner = threading.Thread(
            target=self._spin, args=(label, stop), name="lumectl-submit-spinner", daemon=True
        )
        self._draw(label, 0)
        spinner.start()
        return stop, spinner

    def _spin(self, label: str, stop: threading.Event) -> None:
        frame = 0
        while not stop.wait(FRAME_SECONDS):
            frame += 1
            self._draw(label, frame)

    def _draw(self, label: str, frame: int) -> None:
        with self._lock:
            self._write(f"\r{label}... {SPINNER_FRAMES[frame % len(SPINNER_FRAMES)]}{_CLEAR_TO_END}")

    def _end(
        self,
        label: str,
        stop: threading.Event,
        spinner: threading.Thread | None,
        *,
        errorText: str,
        failed: bool,
    ) -> None:
        stop.set()
        if spinner is not None:
            spinner.join()
        with self._lock:
            if self._animate:
                word = "failed." if failed else "done."
                self._write(f"\r{label}... {word}{_CLEAR_TO_END}\n")
            elif failed:
                failure = f": {errorText}" if errorText else ""
                self._write(f"{label}: failed{failure}\n")
            else:
                self._write(f"{label}: done\n")

    def _write(self, text: str) -> None:
        """Write and flush `text`, under `_lock`; once the stream has failed, nothing.

        A failed write (`OSError`: a closed pipe; `ValueError`: a closed
        stream) marks the stream broken and is not retried.
        """
        if self._broken:
            return
        try:
            self._stream.write(text)
            self._stream.flush()
        except (OSError, ValueError):
            self._broken = True
            self._retireBrokenStderr()

    def _retireBrokenStderr(self) -> None:
        """Replace `sys.stderr` with `os.devnull` when it is the stream that broke.

        The text whose write failed stays in `sys.stderr`'s buffer; the
        interpreter flushes `sys.stderr` again at shutdown, and Python turns a
        failure there into exit 120, a successful command's 0 lost to a
        reader that went away. Any other stream is left as it is.
        """
        if self._stream is not sys.stderr:
            return
        self._devnull = open(os.devnull, "w", encoding="utf-8")
        sys.stderr = self._devnull


class _Step:
    """One `SubmitSteps.step`. A class rather than `contextlib.contextmanager`,
    which assigns the raised error's `__traceback__`: a `LumeCliError` is a
    frozen dataclass and refuses it."""

    def __init__(self, steps: SubmitSteps, label: str) -> None:
        self._steps = steps
        self._label = label
        self._stop: threading.Event | None = None
        self._spinner: threading.Thread | None = None

    def __enter__(self) -> None:
        if self._steps._enabled:
            self._stop, self._spinner = self._steps._begin(self._label)

    def __exit__(
        self,
        excType: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> bool:
        if self._stop is not None:
            self._steps._end(
                self._label,
                self._stop,
                self._spinner,
                errorText=_errorText(exc) if exc is not None else "",
                failed=exc is not None,
            )
        return False


def _errorText(exc: BaseException) -> str:
    message = getattr(exc, "message", None)
    if isinstance(message, str) and message:
        return message
    return str(exc)
