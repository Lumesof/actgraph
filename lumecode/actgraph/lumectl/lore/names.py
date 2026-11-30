"""The local checks on every registry name, operator name, tag and digest lumectl is given.

`LUMECTL_DESIGN.md`, `### Registries` **Names** and **Full matches**, and
`### Operators` **Names and tags**. Each rule is one module-level pattern
matched against the whole string (`re.fullmatch`), never `re.match` with a `$`
anchor, which also matches before a final newline. Each check returns the text
unchanged or raises `10`; callers run it after the signed-in gate and before
any request. `defaultOperatorName` derives `operators push`'s default name from
the file's and checks it the same way.
"""

from __future__ import annotations

import os
import re

from lumecode.actgraph.lumectl.core.errors import ErrorType, makeError
from lumecode.actgraph.lumectl.services.commands import printable

__all__ = [
    "MAX_CREATE_REGISTRY_NAME_LENGTH",
    "MAX_NAME_LENGTH",
    "defaultOperatorName",
    "digestRef",
    "jobName",
    "operatorName",
    "registryName",
    "tagName",
]

# The OCI distribution spec's path-component grammar.
_PATH_COMPONENT = re.compile(r"[a-z0-9]+(?:(?:[._]|__|-+)[a-z0-9]+)*")
# The OCI distribution spec's tag grammar.
_TAG = re.compile(r"[A-Za-z0-9_][A-Za-z0-9._-]{0,127}")
_DIGEST = re.compile(r"sha256:[a-f0-9]{64}")

MAX_NAME_LENGTH = 63
# `registries create` only: LORe names the bucket `lore-<registry>` and cuts it
# to GCS's 63, so 58 is the longest name whose bucket name is never cut.
MAX_CREATE_REGISTRY_NAME_LENGTH = 58
# `registries create` only: GCS refuses a bucket name containing `google` or a
# close misspelling of it.
_REFUSED_BUCKET_WORDS = ("google", "g00gle")

_PATH_COMPONENT_RULE = "[a-z0-9]+(?:(?:[._]|__|-+)[a-z0-9]+)*"

# `operators push`'s default `--name`: what is replaced, then what is collapsed.
_OUTSIDE_NAME_CHARACTERS = re.compile(r"[^a-z0-9._-]")
_SEPARATOR_RUN = re.compile(r"[._-]{2,}")
_SEPARATORS = "._-"


def registryName(text: str, *, forCreate: bool) -> str:
    """`text` if it is a usable registry name, else `10`.

    Every command: the path-component grammar, at most 63 characters.
    `forCreate` (`registries create` alone) adds at most 58 characters and no
    `google` or `g00gle`, both because of the bucket LORe makes.
    """
    _pathComponent(text, what="registry name")
    if forCreate:
        if len(text) > MAX_CREATE_REGISTRY_NAME_LENGTH:
            raise makeError(
                ErrorType.validation,
                f"The registry name {printable(text)} is {len(text)} characters; a new registry's name is at most "
                f"{MAX_CREATE_REGISTRY_NAME_LENGTH}, because LORe names its bucket lore-<registry> and GCS allows "
                f"{MAX_NAME_LENGTH} characters.",
                details={"registry": text},
            )
        for word in _REFUSED_BUCKET_WORDS:
            if word in text:
                raise makeError(
                    ErrorType.validation,
                    f"The registry name {printable(text)} contains {word}; GCS refuses a bucket name that does, "
                    "so LORe could not make the registry's bucket.",
                    details={"registry": text},
                )
    return text


def operatorName(text: str) -> str:
    """`text` if it is a usable operator name (the path-component grammar, at most 63), else `10`."""
    return _pathComponent(text, what="operator name")


def jobName(text: str) -> str:
    """`text` if it is a usable job name (`jobs pull`; the operator-name rule), else `10`.

    It names the repository `<lore-instance>/jobs/<job-name>` and `jobs pull`'s
    default file, `<job-name>.json`, so the rule also makes that a single safe file name.
    """
    return _pathComponent(text, what="job name")


def defaultOperatorName(path: str | os.PathLike[str]) -> str:
    """`operators push`'s `--name` when none is given: the file's base name, made a name, or `10`.

    Lower-cased; every character outside `[a-z0-9._-]` replaced by `-`; every
    run of two or more separators (`.`, `_`, `-`) collapsed to one `-`;
    leading and trailing separators stripped. `My Model (v2).bin` becomes
    `my-model-v2-bin`, and `model.bin` stays `model.bin`. A result outside the
    operator-name rule (empty, or longer than 63 characters) is `10`, "pass
    --name".
    """
    baseName = os.path.basename(os.fspath(path))
    name = _OUTSIDE_NAME_CHARACTERS.sub("-", baseName.lower())
    name = _SEPARATOR_RUN.sub("-", name).strip(_SEPARATORS)
    if _PATH_COMPONENT.fullmatch(name) is None or len(name) > MAX_NAME_LENGTH:
        raise makeError(
            ErrorType.validation,
            f"Cannot make an operator name from the file name {printable(baseName)!r} (it gives {name!r}, "
            f"which is not a path component of at most {MAX_NAME_LENGTH} characters); pass --name.",
            details={"file_name": baseName, "operator": name},
        )
    return name


def tagName(text: str) -> str:
    """`text` if it is a usable tag (`[A-Za-z0-9_][A-Za-z0-9._-]{0,127}`), else `10`."""
    if _TAG.fullmatch(text) is None:
        raise makeError(
            ErrorType.validation,
            f"The tag {printable(text)!r} is not a valid tag: it must match [A-Za-z0-9_][A-Za-z0-9._-]{{0,127}}.",
            details={"tag": text},
        )
    return text


def digestRef(text: str) -> str:
    """`text` if it is a `sha256:<64 lower-case hex>` digest, else `10`."""
    if _DIGEST.fullmatch(text) is None:
        raise makeError(
            ErrorType.validation,
            f"The digest {printable(text)!r} is not a valid digest: it must be sha256: followed by 64 lower-case "
            "hex digits.",
            details={"digest": text},
        )
    return text


def _pathComponent(text: str, *, what: str) -> str:
    if _PATH_COMPONENT.fullmatch(text) is None or len(text) > MAX_NAME_LENGTH:
        key = {"registry name": "registry", "job name": "job"}.get(what, "operator")
        raise makeError(
            ErrorType.validation,
            f"The {what} {printable(text)!r} is not valid: it must match {_PATH_COMPONENT_RULE} in full "
            f"(lower-case letters and digits, separated by '.', '_', '__' or dashes) and be at most "
            f"{MAX_NAME_LENGTH} characters.",
            details={key: text},
        )
    return text
