"""The CI slot is derived from the Bazel output base, and the override wins.

Each case sets `TEST_TMPDIR`, `LUMESOF_CI_SLOT` and the working directory itself
and restores them, so the result does not depend on where this test happens to
run -- including a CI slot, whose own `TEST_TMPDIR` names a slot.
"""

from __future__ import annotations

import logging
import os
import shutil
import tempfile
import unittest

from lumecode.actgraph.runtime.v1.executor.local.ci_slot_label import (
    CI_SLOT_LABEL,
    CI_SLOT_OVERRIDE_ENV,
    ciSlot,
    ciSlotFromPath,
    ciSlotLabelArgs,
    ciSlotLabels,
)

# The shape ci.yml gives a slot: `$HOME/.cache/bazel/output-bases/$SAFE_RUNNER_SLOT`,
# with Bazel's test sandbox under it.
_SLOT = "dev-ci-7-s2"
_CI_TEST_TMPDIR = (
    f"/home/ci/.cache/bazel/output-bases/{_SLOT}/execroot/_main/_tmp/"
    "0123456789abcdef/lumecode/actgraph/runtime/v1/executor/local/ci_slot_label_test"
)
# A developer's default output base has no `output-bases/` segment.
_DEV_TEST_TMPDIR = (
    "/home/dev/.cache/bazel/_bazel_dev/0123456789abcdef/execroot/_main/_tmp/"
    "fedcba9876543210/lumecode/actgraph/runtime/v1/executor/local/ci_slot_label_test"
)


class CiSlotTests(unittest.TestCase):
    def setUp(self) -> None:
        self._savedEnv = {
            name: os.environ.get(name) for name in ("TEST_TMPDIR", CI_SLOT_OVERRIDE_ENV)
        }
        self._savedCwd = os.getcwd()
        self.addCleanup(self._restore)
        os.environ.pop(CI_SLOT_OVERRIDE_ENV, None)
        os.environ.pop("TEST_TMPDIR", None)
        # A working directory with no `output-bases/` segment, so the fallback
        # never finds this run's own slot (in CI, the test's runfiles and temp
        # directories are under the slot's output base).
        self._neutralDir = "/"
        os.chdir(self._neutralDir)

    def _restore(self) -> None:
        os.chdir(self._savedCwd)
        for name, value in self._savedEnv.items():
            if value is None:
                os.environ.pop(name, None)
            else:
                os.environ[name] = value

    def test_testTmpdirUnderAnOutputBaseNamesTheSlot(self) -> None:
        os.environ["TEST_TMPDIR"] = _CI_TEST_TMPDIR
        self.assertEqual(ciSlot(), _SLOT)
        self.assertEqual(ciSlotLabels(), {CI_SLOT_LABEL: _SLOT})
        self.assertEqual(ciSlotLabelArgs(), ["--label", f"lumesof.dev/ci-slot={_SLOT}"])

    def test_noOutputBasesSegmentMeansNoSlotAndNoLabel(self) -> None:
        os.environ["TEST_TMPDIR"] = _DEV_TEST_TMPDIR
        self.assertEqual(ciSlot(), "")
        self.assertEqual(ciSlotLabels(), {})
        self.assertEqual(ciSlotLabelArgs(), [])

    def test_theOverrideWinsOverTheOutputBase(self) -> None:
        os.environ["TEST_TMPDIR"] = _CI_TEST_TMPDIR
        os.environ[CI_SLOT_OVERRIDE_ENV] = "override-slot"
        self.assertEqual(ciSlot(), "override-slot")
        self.assertEqual(ciSlotLabels(), {CI_SLOT_LABEL: "override-slot"})

    def test_aBlankOverrideIsIgnored(self) -> None:
        os.environ["TEST_TMPDIR"] = _CI_TEST_TMPDIR
        os.environ[CI_SLOT_OVERRIDE_ENV] = "  "
        self.assertEqual(ciSlot(), _SLOT)

    def test_theWorkingDirectoryIsTheFallback(self) -> None:
        """`bazel run` sets no `TEST_TMPDIR`; its runfiles cwd is under the base."""
        root = tempfile.mkdtemp(prefix="ci-slot-cwd-")
        runfiles = os.path.join(root, "output-bases", _SLOT, "execroot", "_main")
        os.makedirs(runfiles)
        try:
            os.chdir(runfiles)
            self.assertEqual(ciSlot(), _SLOT)
        finally:
            os.chdir(self._neutralDir)
            shutil.rmtree(root)

    def test_pathEdgeCases(self) -> None:
        self.assertEqual(ciSlotFromPath(""), "")
        self.assertEqual(ciSlotFromPath("/x/output-bases"), "")
        self.assertEqual(ciSlotFromPath("/x/output-bases/"), "")
        self.assertEqual(ciSlotFromPath(f"/x/output-bases/{_SLOT}"), _SLOT)
        self.assertEqual(ciSlotFromPath("/a/output-bases/outer/b/output-bases/inner/c"), "inner")
        self.assertEqual(ciSlotFromPath("/x/my-output-bases/s1/y"), "")


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    unittest.main()
