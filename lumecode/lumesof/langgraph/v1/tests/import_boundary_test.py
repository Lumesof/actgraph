"""The package is externalizable: no source imports lumecode.actgraph (or retired lumecode.lumeflow) or lumecode.base."""

from __future__ import annotations

import logging
import pathlib
import re
import unittest

_PACKAGE_DIR = pathlib.Path(__file__).resolve().parents[1]
_FORBIDDEN_IMPORT = re.compile(r"^\s*(from|import)\s+lumecode\.(actgraph|lumeflow|base)\b.*$", re.MULTILINE)

# Temporary: internal CI-slot label helper (PR 20). Stripped before this
# package is externalized; retired by the slot-isolation design
# (CI_SLOT_ISOLATION_DESIGN.md, PR 22), whose Docker proxy labels containers
# itself.
#
# The only exception: exactly this import line, in exactly this file. The
# harness starts a `registry:2` container, and AGENTS.md ("Docker in tests")
# requires it to carry the CI-slot label the helper derives. Any other
# lumecode import here, or this one anywhere else, still fails.
_ALLOWED_IMPORTS = {
    (
        "tests/langgraph_opnet_harness.py",
        "from lumecode.actgraph.runtime.v1.executor.local.ci_slot_label import ciSlotLabelArgs",
    ),
}


def findOffenders(sourcesByRelativePath: dict[str, str]) -> list[str]:
    """`<path>: <import>` for every forbidden import not in `_ALLOWED_IMPORTS`."""
    offenders = []
    for relativePath, text in sorted(sourcesByRelativePath.items()):
        for match in _FORBIDDEN_IMPORT.finditer(text):
            line = match.group(0).strip()
            if (relativePath, line) in _ALLOWED_IMPORTS:
                continue
            offenders.append(f"{relativePath}: {line}")
    return offenders


class ImportBoundaryTest(unittest.TestCase):
    def test_noForbiddenImports(self) -> None:
        sources = sorted(_PACKAGE_DIR.rglob("*.py"))
        names = {path.relative_to(_PACKAGE_DIR).as_posix() for path in sources}
        # The scan must see the library and test sources, or it proves nothing.
        self.assertTrue(
            {"serializer.py", "version_check.py", "tests/serializer_test.py"} <= names,
            names,
        )
        offenders = findOffenders(
            {path.relative_to(_PACKAGE_DIR).as_posix(): path.read_text() for path in sources}
        )
        self.assertEqual(offenders, [])


class AllowedImportIsNarrowTest(unittest.TestCase):
    """The exception admits one line in one file and nothing else."""

    _ALLOWED_PATH, _ALLOWED_LINE = next(iter(_ALLOWED_IMPORTS))

    def test_theAllowedLineInTheAllowedFilePasses(self) -> None:
        self.assertEqual(findOffenders({self._ALLOWED_PATH: f"{self._ALLOWED_LINE}\n"}), [])

    def test_theAllowedLineInAnyOtherFileFails(self) -> None:
        self.assertEqual(
            findOffenders({"tests/other_harness.py": f"{self._ALLOWED_LINE}\n"}),
            [f"tests/other_harness.py: {self._ALLOWED_LINE}"],
        )

    def test_anotherForbiddenImportInTheAllowedFileFails(self) -> None:
        text = (
            f"{self._ALLOWED_LINE}\n"
            "from lumecode.actgraph.runtime.v1.executor.local import ci_slot_label\n"
            "import lumecode.base.python.net\n"
        )
        self.assertEqual(
            findOffenders({self._ALLOWED_PATH: text}),
            [
                f"{self._ALLOWED_PATH}: from lumecode.actgraph.runtime.v1.executor.local import ci_slot_label",
                f"{self._ALLOWED_PATH}: import lumecode.base.python.net",
            ],
        )

    def test_widerNamesFromTheSameModuleFail(self) -> None:
        line = (
            "from lumecode.actgraph.runtime.v1.executor.local.ci_slot_label "
            "import ciSlotLabelArgs, ciSlot"
        )
        self.assertEqual(findOffenders({self._ALLOWED_PATH: line}), [f"{self._ALLOWED_PATH}: {line}"])


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    unittest.main()
