from __future__ import annotations

from dataclasses import dataclass
from enum import Enum, IntEnum
from typing import Any


class ExitCode(IntEnum):
    success = 0
    validationError = 10
    configError = 11
    dependencyError = 12
    timeoutError = 13
    rpcError = 14
    preconditionError = 15
    internalError = 16


@dataclass(frozen=True)
class LumeCliError(Exception):
    code: str
    message: str
    exitCode: ExitCode
    details: dict[str, Any] | None = None


class ErrorType(Enum):
    validation = ("validation.error", ExitCode.validationError)
    config = ("config.error", ExitCode.configError)
    dependency = ("dependency.error", ExitCode.dependencyError)
    timeout = ("timeout.error", ExitCode.timeoutError)
    rpc = ("rpc.error", ExitCode.rpcError)
    precondition = ("precondition.error", ExitCode.preconditionError)
    #: An exception lumectl does not map to any of the above: a defect, not the cluster's answer.
    internal = ("internal.error", ExitCode.internalError)

    @property
    def code(self) -> str:
        return self.value[0]

    @property
    def exitCode(self) -> ExitCode:
        return self.value[1]


def makeError(
    errorType: ErrorType,
    message: str,
    *,
    details: dict[str, Any] | None = None,
) -> LumeCliError:
    return LumeCliError(
        code=errorType.code,
        message=message,
        exitCode=errorType.exitCode,
        details=details,
    )
