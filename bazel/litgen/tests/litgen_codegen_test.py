import os
import pathlib
import unittest
from typing import Sequence

from python.runfiles import Runfiles


def _createRunfiles() -> Runfiles | None:
    return Runfiles.Create()


def _resolveRunfilePath(*, runfiles: Runfiles | None, candidateRunfilesPaths: Sequence[str]) -> pathlib.Path:
    runfilesRoot = os.environ.get("RUNFILES_DIR") or os.environ.get("RUNFILES_ROOT", "")
    for runfilePath in candidateRunfilesPaths:
        candidates: list[str] = []
        if runfiles is not None:
            resolved = runfiles.Rlocation(runfilePath) or ""
            if resolved:
                candidates.append(resolved)
        if runfilesRoot:
            candidates.append(f"{runfilesRoot}/{runfilePath}")

        for candidate in candidates:
            candidatePath = pathlib.Path(candidate)
            if candidatePath.exists():
                return candidatePath

    raise FileNotFoundError(
        f"Could not resolve runfile from candidates: {candidateRunfilesPaths}"
    )


class LitgenCodegenTest(unittest.TestCase):
    def test_generateLitgenOutputs(self) -> None:
        runfiles = _createRunfiles()

        stubPath = _resolveRunfilePath(
            runfiles=runfiles,
            candidateRunfilesPaths=[
                "_main/bazel/litgen/sample_bindings.litgen.pyi",
                "lumesof/bazel/litgen/sample_bindings.litgen.pyi",
            ],
        )
        ccPath = _resolveRunfilePath(
            runfiles=runfiles,
            candidateRunfilesPaths=[
                "_main/bazel/litgen/sample_bindings.litgen.cc",
                "lumesof/bazel/litgen/sample_bindings.litgen.cc",
            ],
        )

        stubText = stubPath.read_text(encoding="utf-8")
        ccText = ccPath.read_text(encoding="utf-8")

        self.assertIn("def add(a: int, b: int) -> int", stubText)
        self.assertIn("class Point", stubText)
        self.assertIn("void bind_sample_api(py::module_& m)", ccText)
        self.assertIn('m.def("add"', ccText)


if __name__ == "__main__":
    unittest.main()
