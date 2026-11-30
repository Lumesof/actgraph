"""Cluster Manager's operation shown step by step while lumectl waits on it
(lumectl design, Clusters: `clusters create --provider lumesof`).

Each poll's answer carries the operation's steps and their states (Cluster
Manager design section 9). lumectl shows them in order on stderr, under a
label of its own for each step identifier (`STEP_LABELS`; an identifier it
does not know is shown as it is), consecutive steps with one label shown as
one:

- on a terminal, gcloud-style: `Creating GKE cluster... ` with a spinner
  that turns between polls, the same line ending `done.` when the step is
  done, or `failed.` (Cluster Manager's error text is the error lumectl then
  raises);
- off one, or with `--output json`: no spinner, one line per transition,
  `<label>: started`, `<label>: done`, `<label>: failed: <error text>`.

A step that started and ended between two polls is shown started and done at
once. A label shown done that reads running again (the deploy going back to
its prepare) is shown started again, as is a running one the operation went
back past once it runs again. The poll interval is the caller's; the
spinner turns every `FRAME_SECONDS` within it.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Callable, TextIO

from lumecode.actgraph.lumectl.core.cluster_manager_client import Operation
from lumecode.actgraph.lumectl.core.spinner import FRAME_SECONDS, SPINNER_FRAMES

#: Cluster Manager's step identifiers (its step tables, Cluster Manager design
#: section 10.3) as lumectl shows them.
STEP_LABELS: dict[str, str] = {
    "PROVIDER_CREATE_SUBMIT": "Creating GKE cluster",
    "PROVIDER_CREATE_OBSERVE": "Creating GKE cluster",
    "DEPLOY_PREPARE": "Preparing Lumesof control plane",
    "DEPLOY_APPLY": "Provisioning Lumesof control plane",
    "DEPLOY_OBSERVE": "Provisioning Lumesof control plane",
    "DEPLOY_FINISH": "Provisioning Lumesof control plane",
    "ORIGIN_RECORD_PUBLISH": "Setting up routing",
    "ORIGIN_RECORD_WITHDRAW": "Removing routing",
    "TEARDOWN": "Draining cluster workloads",
    "PROVIDER_DELETE_SUBMIT": "Deleting GKE cluster",
    "PROVIDER_DELETE_OBSERVE": "Deleting GKE cluster",
    "SIM_DEREGISTER": "Deregistering cluster identity",
    "RESOLVE_ENDPOINT": "Resolving cluster endpoint",
    "ORIGIN_SERVICE_DELETE": "Removing public endpoint",
    "DELIVER": "Delivering image-pull connections",
}

STATE_PENDING = "PENDING"
STATE_RUNNING = "RUNNING"
STATE_DONE = "DONE"
STATE_FAILED = "FAILED"

_TERMINAL_STATUSES = frozenset({"SUCCEEDED", "FAILED", "CANCELLED"})
_CLEAR_TO_END = "\x1b[K"


def stepLabel(name: str) -> str:
    """The label of step `name`; the identifier itself when lumectl does not know it."""
    return STEP_LABELS.get(name, name)


@dataclass(frozen=True)
class DisplayStep:
    label: str
    state: str


def displaySteps(operation: Operation) -> list[DisplayStep]:
    """The operation's steps as shown: one per run of consecutive steps with one
    label, `FAILED` if any of the run failed, else `RUNNING` if any runs, else
    `DONE` if all are done, else `PENDING`. The current step of an operation
    still in flight counts as running while it waits to be claimed."""
    inFlight = operation.status not in _TERMINAL_STATUSES
    runs: list[tuple[str, list[str]]] = []
    for step in operation.steps:
        state = step.state
        if inFlight and state == STATE_PENDING and step.name == operation.currentStep:
            state = STATE_RUNNING
        label = stepLabel(step.name)
        if runs and runs[-1][0] == label:
            runs[-1][1].append(state)
        else:
            runs.append((label, [state]))
    shown = []
    for label, states in runs:
        if STATE_FAILED in states:
            state = STATE_FAILED
        elif STATE_RUNNING in states:
            state = STATE_RUNNING
        elif all(state == STATE_DONE for state in states):
            state = STATE_DONE
        else:
            state = STATE_PENDING
        shown.append(DisplayStep(label=label, state=state))
    return shown


def stepsData(operation: Operation) -> list[dict[str, str]]:
    """The operation's steps for `--output json`: each identifier, its label and its state."""
    return [{"name": step.name, "label": stepLabel(step.name), "state": step.state} for step in operation.steps]


class OperationProgressView:
    """Shows each poll's steps on `stream` (`update`) and waits between polls
    (`wait`), turning the spinner on a terminal (`animate`)."""

    def __init__(self, *, stream: TextIO, animate: bool, sleep: Callable[[float], None]) -> None:
        self._stream = stream
        self._animate = animate
        self._sleep = sleep
        # label -> the last thing shown for it: STATE_RUNNING, STATE_DONE or STATE_FAILED.
        self._shown: dict[str, str] = {}
        # The label whose line is open on the terminal, its spinner turning.
        self._open: str | None = None
        self._frame = 0

    def update(self, operation: Operation) -> None:
        steps = displaySteps(operation)
        # Labels the operation went back past first, before any label that
        # runs again in this poll (shown above them) is started.
        for step in steps:
            if step.state == STATE_PENDING and self._shown.get(step.label) == STATE_RUNNING:
                self._forget(step.label)
        for step in steps:
            shown = self._shown.get(step.label)
            if step.state == STATE_RUNNING and shown in (None, STATE_DONE):
                self._start(step.label)
            elif step.state == STATE_DONE and shown != STATE_DONE:
                self._end(step.label, STATE_DONE, errorText=None)
            elif step.state == STATE_FAILED and shown != STATE_FAILED:
                self._end(step.label, STATE_FAILED, errorText=operation.errorText)
        self._stream.flush()

    def wait(self, seconds: float) -> None:
        """`seconds` of the caller's sleep, the spinner turning every `FRAME_SECONDS` on a terminal."""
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

    def close(self) -> None:
        """End an open terminal line, so what follows starts on its own."""
        if self._open is not None:
            self._stream.write("\n")
            self._stream.flush()
            self._open = None

    def _draw(self) -> None:
        frame = SPINNER_FRAMES[self._frame % len(SPINNER_FRAMES)]
        self._stream.write(f"\r{self._open}... {frame}{_CLEAR_TO_END}")
        self._stream.flush()

    def _forget(self, label: str) -> None:
        """Gone back past `label`: started again when it runs again. On a
        terminal its open line is erased, not ended, so the next line is
        drawn in its place and no spinner is left behind."""
        del self._shown[label]
        if self._open == label:
            self._stream.write(f"\r{_CLEAR_TO_END}")
            self._open = None

    def _start(self, label: str) -> None:
        self._shown[label] = STATE_RUNNING
        if not self._animate:
            self._stream.write(f"{label}: started\n")
            return
        self.close()
        self._open = label
        self._draw()

    def _end(self, label: str, state: str, *, errorText: str | None) -> None:
        if self._shown.get(label) is None:
            self._start(label)
        self._shown[label] = state
        if not self._animate:
            if state == STATE_DONE:
                self._stream.write(f"{label}: done\n")
            else:
                failure = f": {errorText}" if errorText else ""
                self._stream.write(f"{label}: failed{failure}\n")
            return
        word = "done." if state == STATE_DONE else "failed."
        self._stream.write(f"\r{label}... {word}{_CLEAR_TO_END}\n")
        self._open = None
