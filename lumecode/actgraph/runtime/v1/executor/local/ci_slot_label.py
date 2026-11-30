"""The CI-slot label every test container carries.

A CI machine runs four job slots side by side and reuses them job after job. A
test Bazel kills at its timeout, a cancelled job, or a create the daemon
finished after the client gave up all leave containers behind. Each CI test job
removes the containers labelled with its own slot at its start and at its end
(`.github/workflows/ci.yml`), so a container must carry the label to be
reclaimed at all. See "Docker in tests" in the root `AGENTS.md`.

The slot is derived, never passed. CI gives each runner slot its own Bazel
output base, `$HOME/.cache/bazel/output-bases/$SAFE_RUNNER_SLOT`, and Bazel puts
every test's `TEST_TMPDIR` under it, so the path segment after `output-bases/`
names the slot. A per-slot `--test_env` would do the same job but would enter
every test action's cache key and stop slots sharing cached test results.

`LUMESOF_CI_SLOT` overrides the derivation, for a caller outside a Bazel test
that knows its slot. Outside CI there is no `output-bases/` segment, the slot is
empty, and nothing is labelled.

Stdlib only, on purpose: the Docker adapter imports this module and ships in the
`lumesof-actgraph` wheel, so it must add nothing to the wheel's requirements.
"""

from __future__ import annotations

import os

#: The Docker label key. Its value is the CI runner slot.
CI_SLOT_LABEL = "lumesof.dev/ci-slot"

#: Overrides the derivation when set and non-empty.
CI_SLOT_OVERRIDE_ENV = "LUMESOF_CI_SLOT"

#: The directory CI keeps one output base per slot in.
_OUTPUT_BASES_SEGMENT = "output-bases"


def ciSlotFromPath(path: str) -> str:
    """The path segment right after `output-bases/` in `path`, or "".

    The last such segment wins, so a slot's output base nested under another
    `output-bases/` directory still names the innermost slot.
    """
    if not path:
        return ""
    parts = [part for part in path.split("/") if part]
    for index in range(len(parts) - 2, -1, -1):
        if parts[index] == _OUTPUT_BASES_SEGMENT:
            return parts[index + 1]
    return ""


def ciSlot() -> str:
    """The CI runner slot this process runs in, or "" when there is none."""
    override = os.environ.get(CI_SLOT_OVERRIDE_ENV, "").strip()
    if override:
        return override
    slot = ciSlotFromPath(os.environ.get("TEST_TMPDIR", ""))
    if slot:
        return slot
    try:
        return ciSlotFromPath(os.getcwd())
    except OSError:
        return ""


def ciSlotLabels() -> dict[str, str]:
    """`{CI_SLOT_LABEL: slot}` to merge into a Docker SDK `labels=`, or {}."""
    slot = ciSlot()
    return {CI_SLOT_LABEL: slot} if slot else {}


def ciSlotLabelArgs() -> list[str]:
    """`["--label", "<key>=<slot>"]` to append to a `docker run` argv, or []."""
    slot = ciSlot()
    return ["--label", f"{CI_SLOT_LABEL}={slot}"] if slot else []
