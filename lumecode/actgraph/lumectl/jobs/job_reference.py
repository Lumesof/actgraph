"""`jobs submit --job-ref`'s reference: `<instance>/jobs/<name>@sha256:<64 hex>`.

The form `jobs push` prints as `reference`. Digest only: a tag can be moved to
other bytes after a token is minted over these, so a tag reference is refused
before any request, naming the rule (`LUMECTL_DESIGN.md`, "Jobs", `--job-ref`).
Each part is checked by the rule `jobs pull` checks it by (`lore/names.py`):
the instance as a registry name, the job name, and the digest.
"""

from __future__ import annotations

from dataclasses import dataclass

from lumecode.actgraph.lumectl.core.errors import ErrorType, LumeCliError, makeError
from lumecode.actgraph.lumectl.lore.names import digestRef, jobName, registryName
from lumecode.actgraph.lumectl.services.commands import printable

__all__ = [
    "JOB_REF_FLAG",
    "JobReference",
    "parseJobReference",
]

JOB_REF_FLAG = "--job-ref"
_FORM = "<lore-instance>/jobs/<job-name>@sha256:<64 hex digits>"
_JOBS_SEGMENT = "jobs"


@dataclass(frozen=True)
class JobReference:
    """A job stored in LORe, named by its manifest digest."""

    instance: str
    name: str
    digest: str

    def __str__(self) -> str:
        return f"{self.instance}/jobs/{self.name}@{self.digest}"


def parseJobReference(text: str) -> JobReference:
    """`text` as a `JobReference`, or `10` naming what is wrong with it.

    Raises:
        LumeCliError: (`validation.error`) for anything but
            `<instance>/jobs/<name>@sha256:<64 hex>`: a tag reference (refused
            by the digest-only rule, which the message names), no `@`, a
            middle segment other than `jobs`, or a part its rule refuses.
    """
    raw = text if isinstance(text, str) else ""
    repository, at, digest = raw.partition("@")
    if not at:
        if ":" in repository.rsplit("/", 1)[-1]:
            raise makeError(
                ErrorType.validation,
                f"{JOB_REF_FLAG} {printable(raw)!r} names a tag; a job reference is by digest only "
                f"({_FORM}, the reference `jobs push` prints), so the job a token is minted for "
                "cannot move. Pass the digest.",
                details={"flag": JOB_REF_FLAG, "jobRef": raw, "rule": "digest-only"},
            )
        raise _malformed(raw, "it has no @sha256:<digest>")
    parts = repository.split("/")
    if len(parts) != 3 or parts[1] != _JOBS_SEGMENT:
        raise _malformed(raw, f"the repository must be <lore-instance>/{_JOBS_SEGMENT}/<job-name>")
    instance = registryName(parts[0], forCreate=False)
    name = jobName(parts[2])
    return JobReference(instance=instance, name=name, digest=digestRef(digest))


def _malformed(raw: str, reason: str) -> LumeCliError:
    return makeError(
        ErrorType.validation,
        f"{JOB_REF_FLAG} {printable(raw)!r} is not a job reference: {reason}; the form is {_FORM}.",
        details={"flag": JOB_REF_FLAG, "jobRef": raw},
    )
