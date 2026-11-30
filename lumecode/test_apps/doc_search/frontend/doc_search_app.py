"""The doc_search terminal chat (APP_DESIGN.md section 6): a transcript, a progress line and an input box.

The chat is plain: no buttons, and two commands, each typed alone. `/exit`
(or `/quit`) quits, as do Ctrl+D and Ctrl+Q (Ctrl+D because some terminals,
VS Code's among them, keep Ctrl+Q for themselves); the input box's placeholder
says so. `/reset` takes the app back to its startup state (`reset.AppReset`:
the job cancelled, the crawl progress and the stored pages and shards deleted,
then the normal start): the first `/reset` only asks for a second within
`RESET_CONFIRM_SECONDS`, which runs it with the input closed and each step on
the progress line, then says `Reset complete.` or the error (the input opens
again either way, so `/reset` can be retried). Anything else typed goes to the
job. On mount the app connects
(`Startup.async_connect`: find or deploy the job), reporting each step on the
progress line; the input opens once it is connected. Each message is one call
to the job. The transcript shows it as `You: <message>` ("You:" in green),
then `Agent:` (in orange) with a spinner and the seconds elapsed while the call
is in flight. When the reply arrives the spinner gives way to the answer,
revealed a few characters at a time (at most about 1.5 s; ActGraph does not
stream, so this is the full reply shown progressively), then its sources; the
input opens again when the reveal ends. The reply's progress updates the
progress line. A failed call shows `Agent:` and the error, and the user may
send again.
"""

from __future__ import annotations

import asyncio
import logging
import math
import time
from typing import Awaitable, Callable, Optional

from rich.text import Text
from textual.app import App, ComposeResult
from textual.binding import Binding
from textual.containers import VerticalScroll
from textual.widgets import Input, Static

from lumecode.test_apps.doc_search import doc_search_pb2
from lumecode.test_apps.doc_search.frontend.chat_session import formatProgress
from lumecode.test_apps.doc_search.frontend.reset import AppReset
from lumecode.test_apps.doc_search.frontend.startup import Connected, StatusCallback

LOG = logging.getLogger(__name__)

#: The input box's placeholder, which also says how to quit.
INPUT_PLACEHOLDER = "Ask about the docs, or ask to index a site. /reset starts over. /exit or Ctrl+D to quit."

#: What Ctrl+C says.
QUIT_HINT = "Type /exit or press Ctrl+D to quit."

#: What typed alone (trimmed) quits instead of going to the job.
QUIT_COMMANDS = frozenset({"/exit", "/quit"})

#: What typed alone (trimmed) resets the app, once confirmed.
RESET_COMMAND = "/reset"
#: How long after a first `/reset` a second one runs it.
RESET_CONFIRM_SECONDS = 30.0
RESET_CONFIRM_TEXT = (
    "This deletes every index and all crawled data, then restarts the app. "
    f"Type {RESET_COMMAND} again within {RESET_CONFIRM_SECONDS:.0f} s to confirm."
)
RESET_DONE_TEXT = "Reset complete."

#: Connects to the app's job, reporting progress through the callback.
ConnectFn = Callable[[StatusCallback], Awaitable[Connected]]


#: The transcript's labels and their colors.
YOU_LABEL = "You:"
AGENT_LABEL = "Agent:"
YOU_STYLE = "bold green"
AGENT_STYLE = "bold dark_orange"

#: The spinner's frames, and how often it turns.
SPINNER_FRAMES = "⠋⠙⠹⠸⠼⠴⠦⠧⠇⠏"
SPINNER_SECONDS = 0.1

#: The reveal: one step per frame, at most `REVEAL_FRAMES` steps.
REVEAL_FRAME_SECONDS = 0.03
REVEAL_FRAMES = 50


def youLine(message: str) -> Text:
    return Text.assemble((YOU_LABEL, YOU_STYLE), f" {message}")


def agentLine(text: str) -> Text:
    return Text.assemble((AGENT_LABEL, AGENT_STYLE), f" {text}")


def spinnerLine(frame: int, elapsedSeconds: float) -> Text:
    """`Agent:` with the spinner's `frame` and the whole seconds the call has taken."""

    return agentLine(f"{SPINNER_FRAMES[frame % len(SPINNER_FRAMES)]} {int(elapsedSeconds)}s")


def formatReply(reply: doc_search_pb2.ChatReply) -> Text:
    """A reply as the transcript shows it once revealed: `Agent:` and the answer, then one line per citation."""

    lines = [agentLine(reply.answer)]
    for citation in reply.citations:
        heading = " > ".join(citation.heading_path)
        lines.append(Text(f"  source: {citation.url}" + (f" ({heading})" if heading else "")))
    return Text("\n").join(lines)


def revealSteps(reply: Text) -> list[Text]:
    """The reveal's frames: `reply` cut ever longer after its label, ending with all of it."""

    start = len(AGENT_LABEL) + 1
    length = len(reply) - start
    step = max(1, math.ceil(length / REVEAL_FRAMES))
    return [reply[: start + end] for end in range(step, length, step)] + [reply]


class _Entry(Static):
    """One transcript entry; `text` is what it shows."""

    DEFAULT_CSS = "_Entry { height: auto; }"

    def __init__(self, text: Text) -> None:
        super().__init__(text)
        self.text = text

    def show(self, text: Text) -> None:
        self.text = text
        self.update(text)


class _AgentTurn(_Entry):
    """The agent's entry for one call: a spinner until the reply, then the reply revealed."""

    def __init__(self) -> None:
        super().__init__(spinnerLine(0, 0.0))
        self._startedAt = time.monotonic()
        self._frame = 0
        self._spinner = None

    def on_mount(self) -> None:
        self._spinner = self.set_interval(SPINNER_SECONDS, self._turn)

    def _turn(self) -> None:
        self._frame += 1
        self.show(spinnerLine(self._frame, time.monotonic() - self._startedAt))

    def stopSpinner(self) -> None:
        if self._spinner is not None:
            self._spinner.stop()
            self._spinner = None

    async def async_reveal(self, reply: Text) -> None:
        self.stopSpinner()
        for frame in revealSteps(reply):
            self.show(frame)
            await asyncio.sleep(REVEAL_FRAME_SECONDS)

    def fail(self, error: str) -> None:
        self.stopSpinner()
        self.show(agentLine(error))


class DocSearchApp(App[None]):
    """The chat. `connect` finds or deploys the job; see `Startup.async_connect`."""

    TITLE = "doc_search"
    # Textual's own Ctrl+Q stays. Ctrl+D has priority over the input box,
    # which would otherwise take it as "delete right" (the Delete key still is).
    BINDINGS = [Binding("ctrl+d", "quit", "Quit", priority=True)]
    CSS = """
    #transcript { height: 1fr; padding: 0 1; }
    #progress { height: auto; color: $text-muted; padding: 0 1; }
    """

    def __init__(
        self,
        connect: ConnectFn,
        *,
        reset: Optional[AppReset] = None,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        """`reset` runs `/reset` (None: the command says it is not available); `clock` times its confirmation."""

        super().__init__()
        self._connect = connect
        self._connected: Optional[Connected] = None
        self._reset = reset
        self._clock = clock
        # When the unconfirmed `/reset` was typed, or None.
        self._resetArmedAt: Optional[float] = None

    def compose(self) -> ComposeResult:
        yield VerticalScroll(id="transcript")
        yield Static("Starting...", id="progress", markup=False)
        yield Input(placeholder=INPUT_PLACEHOLDER, id="message", disabled=True)

    def action_help_quit(self) -> None:
        """Ctrl+C: say how to quit with keys every terminal passes (Textual's own hint names Ctrl+Q first)."""

        self.notify(QUIT_HINT, title="Do you want to quit?")

    def on_mount(self) -> None:
        self.run_worker(self._async_start(), group="start", exclusive=True)

    async def on_unmount(self) -> None:
        if self._connected is not None:
            await self._connected.client.async_close()

    def progressText(self) -> str:
        return str(self.query_one("#progress", Static).content)

    def transcriptEntries(self) -> list[Text]:
        """Each transcript entry as it shows now, styles included."""

        return [entry.text for entry in self.query_one("#transcript", VerticalScroll).query(_Entry)]

    def transcriptText(self) -> list[str]:
        """The transcript's lines as plain text."""

        return [line.rstrip() for entry in self.transcriptEntries() for line in entry.plain.split("\n")]

    async def on_input_submitted(self, event: Input.Submitted) -> None:
        message = event.value.strip()
        if message in QUIT_COMMANDS:
            self.exit()
            return
        if message == RESET_COMMAND:
            self.query_one("#message", Input).value = ""
            await self._async_resetCommand()
            return
        if not message or self._connected is None:
            return
        self._resetArmedAt = None
        box = self.query_one("#message", Input)
        box.value = ""
        box.disabled = True
        await self._async_add(_Entry(youLine(message)))
        turn = _AgentTurn()
        await self._async_add(turn)
        self.run_worker(self._async_send(self._connected, message, turn), group="chat")

    async def _async_resetCommand(self) -> None:
        await self._async_add(_Entry(youLine(RESET_COMMAND)))
        if self._reset is None:
            await self._async_add(_Entry(agentLine("/reset is not available in this front end.")))
            return
        refusal = self._reset.refusal()
        if refusal is not None:
            self._resetArmedAt = None
            await self._async_add(_Entry(agentLine(f"Cannot reset: {refusal}")))
            return
        now = self._clock()
        if self._resetArmedAt is None or now - self._resetArmedAt > RESET_CONFIRM_SECONDS:
            self._resetArmedAt = now
            await self._async_add(_Entry(agentLine(RESET_CONFIRM_TEXT)))
            return
        self._resetArmedAt = None
        self.query_one("#message", Input).disabled = True
        self.run_worker(self._async_runReset(self._reset), group="reset", exclusive=True)

    async def _async_runReset(self, reset: AppReset) -> None:
        box = self.query_one("#message", Input)
        try:
            if self._connected is not None:
                connected, self._connected = self._connected, None
                await connected.client.async_close()
            await reset.async_reset(self._setProgress)
            self._connected = await self._connect(self._setProgress)
        except Exception as exc:  # noqa: BLE001 - every reset failure is shown; /reset or a relaunch recovers
            LOG.exception("reset failed")
            await self._async_add(_Entry(agentLine(f"Reset failed: {type(exc).__name__}: {exc}")))
            self._setProgress("Reset failed: type /reset to try again, or relaunch.")
        else:
            await self._async_add(_Entry(agentLine(RESET_DONE_TEXT)))
        finally:
            box.disabled = False
            box.focus()

    async def _async_start(self) -> None:
        try:
            self._connected = await self._connect(self._setProgress)
        except Exception as exc:  # noqa: BLE001 - every start failure is shown to the user
            LOG.exception("could not connect to the doc_search job")
            await self._async_add(_Entry(Text(f"error: {exc}")))
            self._setProgress("Not connected.")
            return
        box = self.query_one("#message", Input)
        box.disabled = False
        box.focus()

    async def _async_send(self, connected: Connected, message: str, turn: _AgentTurn) -> None:
        box = self.query_one("#message", Input)
        try:
            reply = await connected.session.async_send(message)
        except Exception as exc:  # noqa: BLE001 - a failed call is shown, and the user may send again
            LOG.exception("chat call failed")
            turn.fail(f"error: {type(exc).__name__}: {exc}")
        else:
            if reply.progress:
                self._setProgress(formatProgress(list(reply.progress)))
            await turn.async_reveal(formatReply(reply))
            self._scrollToEnd()
        finally:
            # A cancelled call (the app quitting) leaves no spinner turning either.
            turn.stopSpinner()
            box.disabled = False
            box.focus()

    async def _async_add(self, entry: _Entry) -> None:
        await self.query_one("#transcript", VerticalScroll).mount(entry)
        self._scrollToEnd()

    def _scrollToEnd(self) -> None:
        self.query_one("#transcript", VerticalScroll).scroll_end(animate=False)

    def _setProgress(self, text: str) -> None:
        self.query_one("#progress", Static).update(text)
