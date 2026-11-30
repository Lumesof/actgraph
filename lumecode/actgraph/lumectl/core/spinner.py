"""A gcloud-style progress line on a terminal: `<label>... ` with a turning spinner, ending in a word.

`clusters/operation_progress.py` draws its step lines with the same frames
and period; `connections/commands.py` shows one while it waits for IAM to
apply a new grant. Off a terminal (`animate` false) nothing is written and
`wait` only sleeps.
"""

from __future__ import annotations

from typing import Callable, TextIO

__all__ = ["FRAME_SECONDS", "SPINNER_FRAMES", "Spinner"]

SPINNER_FRAMES = "|/-\\"
FRAME_SECONDS = 0.25

_CLEAR_TO_END = "\x1b[K"


class Spinner:
    """One label's line on `stream`: `start` opens it, `wait` turns it, `finish` ends it with a word."""

    def __init__(self, *, stream: TextIO, animate: bool, sleep: Callable[[float], None]) -> None:
        self._stream = stream
        self._animate = animate
        self._sleep = sleep
        # The label whose line is open on the terminal.
        self._open: str | None = None
        self._frame = 0

    def start(self, label: str) -> None:
        """Open `label`'s line, ending any line still open first."""
        if not self._animate:
            return
        self.close()
        self._open = label
        self._draw()

    def wait(self, seconds: float) -> None:
        """`seconds` of the caller's sleep, the spinner turning every `FRAME_SECONDS` on an open line."""
        if self._open is None or not self._animate:
            self._sleep(seconds)
            return
        remaining = seconds
        while remaining > 0:
            self._frame += 1
            self._draw()
            frame = min(FRAME_SECONDS, remaining)
            self._sleep(frame)
            remaining -= frame

    def finish(self, word: str) -> None:
        """End the open line with `word` (`done.`, `failed.`)."""
        if self._open is None:
            return
        self._stream.write(f"\r{self._open}... {word}{_CLEAR_TO_END}\n")
        self._stream.flush()
        self._open = None

    def close(self) -> None:
        """End an open line as it is, so what follows starts on its own."""
        if self._open is not None:
            self._stream.write("\n")
            self._stream.flush()
            self._open = None

    def _draw(self) -> None:
        frame = SPINNER_FRAMES[self._frame % len(SPINNER_FRAMES)]
        self._stream.write(f"\r{self._open}... {frame}{_CLEAR_TO_END}")
        self._stream.flush()
