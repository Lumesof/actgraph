"""Run an operator class inside an SDK-built image.

Usage: `python3 -m lumecode.actgraph.runtime.v1.image_build.operator_runner
<module>:<Class> [args...]`. It imports `<Class>` from `<module>` and calls
`<Class>.runMain(args)` with every argument after the spec, unchanged
(lumesof/OPERATOR_IMAGE_BUILD_DESIGN.md sections 2 and 8). A wrong spec exits
with status 2 and one line on stderr.
"""

from __future__ import annotations

import importlib
import sys

_BAD_SPEC_EXIT = 2


def _fail(message: str) -> int:
    sys.stderr.write(f"operator_runner: {message}\n")
    return _BAD_SPEC_EXIT


def _isMissingModule(error: ModuleNotFoundError, moduleName: str) -> bool:
    """Return whether `error` is about `moduleName` or one of its parents, not a module it imports."""
    missing = error.name or ""
    return moduleName == missing or moduleName.startswith(f"{missing}.")


def main(argv: list[str]) -> int:
    """Run the operator named by `argv[0]` with `argv[1:]`; return the exit status for a wrong spec."""
    if not argv:
        return _fail("missing <module>:<Class>")
    spec, operatorArgs = argv[0], argv[1:]
    moduleName, colon, className = spec.partition(":")
    if not colon or not moduleName or not className:
        return _fail(f"{spec!r} is not <module>:<Class>")
    try:
        module = importlib.import_module(moduleName)
    except ModuleNotFoundError as error:
        if not _isMissingModule(error, moduleName):
            raise
        return _fail(f"module {moduleName!r} not found")
    operatorClass = getattr(module, className, None)
    if operatorClass is None:
        return _fail(f"module {moduleName!r} has no {className!r}")

    from lumecode.actgraph.runtime.v1.operator.operator import Operator

    if not isinstance(operatorClass, type) or not issubclass(operatorClass, Operator):
        return _fail(f"{spec} is not an Operator subclass")
    operatorClass.runMain(operatorArgs)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
