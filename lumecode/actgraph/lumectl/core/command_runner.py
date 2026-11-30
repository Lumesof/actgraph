from __future__ import annotations

import subprocess
from dataclasses import dataclass

from lumecode.actgraph.lumectl.core.errors import ErrorType, makeError


@dataclass(frozen=True)
class CommandResult:
    argv: list[str]
    returnCode: int
    stdout: str
    stderr: str


def runCommand(argv: list[str], *, check: bool = False) -> CommandResult:
    try:
        completed = subprocess.run(argv, capture_output=True, text=True, check=False)
    except FileNotFoundError as exc:
        raise makeError(
            ErrorType.dependency,
            message=f"Command not found: {argv[0]}",
            details={"argv": list(argv)},
        ) from exc
    result = CommandResult(
        argv=list(argv),
        returnCode=completed.returncode,
        stdout=completed.stdout,
        stderr=completed.stderr,
    )

    if check and result.returnCode != 0:
        raise makeError(
            ErrorType.precondition,
            message=f"Command failed: {' '.join(argv)}",
            details={
                "argv": list(argv),
                "returnCode": result.returnCode,
                "stdout": result.stdout,
                "stderr": result.stderr,
            },
        )

    return result
