from __future__ import annotations

import importlib
import os
import re


_ENVIRONMENT_VARIABLE_PATTERN = re.compile(r"^[A-Z_][A-Z0-9_]*$")
_SCHEMA_NAME_PATTERN = re.compile(r"^[a-z][a-z0-9_]*$")


class LiveDbLoadError(RuntimeError):
    pass


class LiveDbSchemaMismatchError(LiveDbLoadError):
    pass


def loadLiveDb(
    *,
    expectedSchema: str,
    importPathEnvVar: str | None = None,
    importPath: str | None = None,
    **connectionKwargs: object,
) -> object:
    if not _SCHEMA_NAME_PATTERN.fullmatch(expectedSchema):
        raise ValueError("expectedSchema must match [a-z][a-z0-9_]*")
    if (importPathEnvVar is None) == (importPath is None):
        raise ValueError(
            "exactly one of importPathEnvVar or importPath must be provided"
        )

    if importPathEnvVar is not None:
        if not _ENVIRONMENT_VARIABLE_PATTERN.fullmatch(importPathEnvVar):
            raise ValueError(
                "importPathEnvVar must match [A-Z_][A-Z0-9_]*"
            )
        resolvedImportPath = os.getenv(importPathEnvVar, "").strip()
        if not resolvedImportPath:
            raise LiveDbLoadError(
                f"Live database import path environment variable "
                f"{importPathEnvVar!r} is missing or empty."
            )
        importSource = f"environment variable {importPathEnvVar!r}"
    else:
        assert importPath is not None
        resolvedImportPath = importPath.strip()
        if not resolvedImportPath:
            raise ValueError("importPath must not be empty")
        importSource = "importPath argument"

    try:
        module = importlib.import_module(resolvedImportPath)
    except (ImportError, ValueError) as error:
        raise LiveDbLoadError(
            f"Unable to import live database module {resolvedImportPath!r} "
            f"from {importSource}."
        ) from error

    actualSchema = getattr(module, "SCHEMA_NAME", None)
    if not isinstance(actualSchema, str) or not actualSchema:
        raise LiveDbLoadError(
            f"Live database module {resolvedImportPath!r} does not declare "
            f"SCHEMA_NAME."
        )
    if actualSchema != expectedSchema:
        raise LiveDbSchemaMismatchError(
            f"Live database module {resolvedImportPath!r} declares schema "
            f"{actualSchema!r}; expected {expectedSchema!r}."
        )

    factory = getattr(module, "createConnectionInfo", None)
    if not callable(factory):
        raise LiveDbLoadError(
            f"Live database module {resolvedImportPath!r} does not expose a "
            f"callable createConnectionInfo factory."
        )
    return factory(**connectionKwargs)
