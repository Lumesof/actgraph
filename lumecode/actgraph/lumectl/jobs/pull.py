"""`lumectl jobs pull`: a job `jobs push` stored in LORe, written back as DAG JSON.

The job is fetched from `<lore-instance>/jobs/<job-name>` by `--tag` or
`--digest` through LORe's job artifact client (`async_fetchJobArtifact`,
`lore/v1/client/job_artifact_client.py`), which checks the manifest against
LORe's `Docker-Content-Digest`, refuses anything that is not a job artifact
before reading its layer, and returns the layer only once its bytes match the
layer digest. Storage is reached through LORe's `307` with no credential.

The layer is the serialized `Dag` `jobs push` stored. It is parsed as one and
written as the DAG JSON `jobs submit --dag-file` and `jobs push --dag-file`
read (`json_format.MessageToJson`), so a pulled job can be submitted or pushed
again as it is. The JSON is not the file that was pushed byte for byte: its
formatting and key order are protobuf's.

Where LORe is, and the credential, are `jobs push`'s (`resolveLoreUrl`, the
signed-in user's token as `Authorization: Bearer`). A fetch answered `401` is
retried once with a freshly issued token: the job artifact client keeps no
refusal reason, and a read is safe to repeat.

The write: `-o <path>`, or `<job-name>.json` in the current directory. A
temporary file beside the target, created `0600` with `O_EXCL`, written and
fsynced. With `-o`, `os.replace`; without, `os.link`, which never replaces, so
a target that appeared during the fetch is `11` and left untouched. An existing
target without `-o`, or a directory target, is `11` before any request. The
temporary file is removed on every exit path.

Messages never carry a signed storage URL's query, which is a credential: the
client's text is passed through `_redactUrls`.
"""

from __future__ import annotations

import argparse
import asyncio
import hashlib
import logging
import os
from pathlib import Path
import re
import secrets
import shlex
from typing import Any

from lumecode.actgraph.lumectl.auth.user_token_source import UserTokenSource, signInCommand
from lumecode.actgraph.lumectl.core.environments import resolveDevDomain
from lumecode.actgraph.lumectl.core.errors import ErrorType, LumeCliError, makeError
from lumecode.actgraph.lumectl.core.types import CommandResponse
from lumecode.actgraph.lumectl.core.user_agent import lumectlUserAgent
from lumecode.actgraph.lumectl.jobs.push import addLoreUrlArgument, resolveLoreUrl
from lumecode.actgraph.lumectl.lore.names import digestRef, jobName, registryName, tagName
from lumecode.actgraph.lumectl.services.commands import printable

__all__ = [
    "addPullParser",
    "async_fetchJobBytes",
    "lorePullError",
    "runJobPull",
]

_PRIVATE_FILE_MODE = 0o600
# How much of the client's message an error carries.
_MESSAGE_LIMIT = 400
# A URL's query and fragment: a signed storage URL's credential.
_URL_QUERY = re.compile(r"(https?://[^\s?#]+)[?#]\S*")
# A query carrying a URL signature: GCS's V4 `X-Goog-Signature`, or a bare `Signature`.
_SIGNED_QUERY = re.compile(r"\?\S*\b(?:X-Goog-Signature|Signature)=", re.IGNORECASE)
# The request loggers `--verbosity debug` opens (`core/verbosity.py`); httpx's names
# each request's full URL, the signed storage URL included.
_REQUEST_LOGGER_NAMES = ("httpx", "httpcore")


class _SignedUrlFilter(logging.Filter):
    """Drops a request log record whose message carries a signed URL's query."""

    def filter(self, record: logging.LogRecord) -> bool:
        try:
            rendered = record.getMessage()
        except Exception:  # noqa: BLE001 -- a record that cannot render is dropped, not raised
            return False
        return _SIGNED_QUERY.search(rendered) is None


def _requestLoggers() -> list[logging.Logger]:
    """httpx's and httpcore's loggers, httpcore's per-module children included.

    A logger's filter sees only records logged on it, not a child's that propagate.
    """
    names = set(_REQUEST_LOGGER_NAMES)
    for name in list(logging.root.manager.loggerDict):
        if any(name.startswith(f"{parent}.") for parent in _REQUEST_LOGGER_NAMES):
            names.add(name)
    return [logging.getLogger(name) for name in sorted(names)]


def runJobPull(args: argparse.Namespace, *, storageTransport: Any = None) -> CommandResponse:
    """Check every input, then fetch, parse and write the job; every local refusal comes first.

    `storageTransport` (an `httpx.AsyncBaseTransport`) is how a test reaches a
    storage stand-in no real transport can; it carries no credential either way.
    """
    instance = registryName(_requireValue(args, "lore_instance", "--lore-instance"), forCreate=False)
    name = jobName(_requireValue(args, "job_name", "--job-name"))
    if args.digest is not None:
        reference = digestRef(args.digest)
        shown = f"{instance}/jobs/{name}@{reference}"
    else:
        reference = tagName(args.tag)
        shown = f"{instance}/jobs/{name}:{reference}"
    if str(getattr(args, "cluster_id", None) or "").strip():
        raise makeError(
            ErrorType.validation,
            "jobs pull reaches LORe, not a cluster: it takes no --cluster-id.",
            details={"flag": "--cluster-id"},
        )
    url = resolveLoreUrl(args, os.environ)
    outputPath = args.output_path
    target = _resolveTarget(outputPath, name)
    details: dict[str, Any] = {"lore_url": url, "repository": f"{instance}/jobs/{name}", "path": str(target)}
    _refuseTarget(target, outputPath, details)

    import httpx

    from lumecode.lumesof.lore.v1.client.job_artifact_client import LoreJobArtifactError

    tokenSource = UserTokenSource(
        environ=os.environ,
        userAgent=lumectlUserAgent(),
        devDomain=resolveDevDomain(args, os.environ),
    )
    failure: Exception | None = None
    layer = b""
    try:
        layer = asyncio.run(
            _async_fetch(
                tokenSource, loreUrl=url, instance=instance, name=name, reference=reference,
                storageTransport=storageTransport,
            )
        )
    except (LoreJobArtifactError, httpx.HTTPError, httpx.InvalidURL) as exc:
        failure = exc
    # Raised after the `except`, never in it: the client's error can chain an
    # httpx failure whose text names the signed storage URL.
    if failure is not None:
        raise lorePullError(failure, loreUrl=url, shown=shown, signIn=_signInFor(tokenSource), details=details)
    text = _dagJson(layer, shown, details)
    _write(text, target, replace=outputPath is not None, details=details)
    layerDigest = f"sha256:{hashlib.sha256(layer).hexdigest()}"
    return CommandResponse(
        command="jobs pull",
        success=True,
        message=f"Job pulled: {shown} to {printable(str(target))}\nLayer digest: {layerDigest}",
        data={
            "lore_instance": instance,
            "job_name": name,
            "tag": None if args.digest is not None else reference,
            "digest": args.digest,
            "layer_digest": layerDigest,
            "path": str(target),
            "size_bytes": len(text.encode("utf-8")),
        },
    )


async def async_fetchJobBytes(
    tokenSource: UserTokenSource, *, loreUrl: str, instance: str, name: str, reference: str, storageTransport: Any
) -> bytes:
    """The job layer `reference` names, verified by `async_fetchJobArtifact`, as the signed-in user.

    A first `401` is retried once with a freshly issued token. Shared by
    `jobs pull` and `jobs submit --job-ref`; a failure is what the client
    raises, for `lorePullError` to map.
    """
    import httpx

    from lumecode.lumesof.lore.v1.client.job_artifact_client import (
        LoreJobArtifactError,
        async_fetchJobArtifact,
    )

    storage = httpx.AsyncClient(transport=storageTransport, timeout=300.0) if storageTransport is not None else None
    # For the fetch's duration: the redirect LORe answers names a signed storage URL,
    # whose query is a credential, and httpx logs every request's URL at DEBUG.
    signedUrlFilter = _SignedUrlFilter()
    filtered = _requestLoggers()
    for requestLogger in filtered:
        requestLogger.addFilter(signedUrlFilter)

    async def fetch(token: str) -> bytes:
        return await async_fetchJobArtifact(
            base_url_or_uds=loreUrl,
            auth={"Authorization": f"Bearer {token}"},
            lore_instance_slug=instance,
            job_name=name,
            reference=reference,
            storage_client=storage,
        )

    try:
        token = await asyncio.to_thread(tokenSource.getUserToken)
        try:
            return await fetch(token.token)
        except LoreJobArtifactError as exc:
            if exc.statusCode != 401:
                raise
        # Once: a token LORe's clock holds expired is replaced. A second refusal is the error.
        token = await asyncio.to_thread(tokenSource.getUserToken, forceRefresh=True)
        return await fetch(token.token)
    finally:
        try:
            if storage is not None:
                await storage.aclose()
        finally:
            for requestLogger in filtered:
                requestLogger.removeFilter(signedUrlFilter)


# The name `jobs pull`'s tests and callers knew it by.
_async_fetch = async_fetchJobBytes


def lorePullError(
    error: Exception, *, loreUrl: str, shown: str, signIn: str, details: dict[str, Any], verb: str = "pull"
) -> LumeCliError:
    """The `LumeCliError` a failed fetch exits with (`LUMECTL_DESIGN.md`, "Jobs", `jobs pull`).

    `verb` names the operation in the message: `jobs pull`'s "pull", `jobs
    submit --job-ref`'s "fetch".

    - a refusal status from the storage leg (the signed URL LORe redirected to): dependency
      (`12`), retryable -- LORe granted the read, so it is not the caller's to fix;
    - `401` after the one retry: precondition (`15`), sign in again;
    - `403` (also how LORe answers an instance that does not exist): `15`;
    - `404` (no such job, tag or digest): `15`;
    - any other `4xx`: rpc (`14`), with the stage and LORe's message;
    - an answer that does not verify (not a job artifact, a digest mismatch, a body over
      its cap), a `5xx` or no answer: dependency (`12`);
    - the client's own deadline: timeout (`13`).
    """
    import httpx

    from lumecode.actgraph.lumectl.jobs.push import _transportCause
    from lumecode.lumesof.lore.v1.client.job_artifact_client import CAUSE_STATUS

    stage = getattr(error, "stage", "")
    statusCode = getattr(error, "statusCode", None)
    message = _redactUrls(getattr(error, "message", "") or f"{type(error).__name__}")
    details = dict(details)
    if stage:
        details["stage"] = stage
    if statusCode is not None:
        details["status"] = statusCode
    where = f"LORe at {loreUrl}"
    # A storage refusal only: a storage answer whose content failed (over its cap,
    # encoded) keeps the plain dependency row below.
    if getattr(error, "leg", "") == "storage" and getattr(error, "cause", "") == CAUSE_STATUS:
        details["leg"] = "storage"
        details["retryable"] = True
        return makeError(
            ErrorType.dependency,
            f"Storage answered the {verb} of {shown} with status {statusCode} at {stage} (the storage leg, after "
            f"{where} granted the read): {message}. Try again shortly.",
            details=details,
        )
    if statusCode == 401:
        return makeError(
            ErrorType.precondition,
            f"{where} refused the signed-in user's token for {shown} ({stage}, status 401). Run {signIn} again.",
            details=details,
        )
    if statusCode == 403:
        return makeError(
            ErrorType.precondition,
            f"{where} denied the {verb} of {shown} ({stage}, status 403): the LORe instance does not exist, or the "
            "signed-in organization does not own it.",
            details=details,
        )
    if statusCode == 404:
        return makeError(
            ErrorType.precondition,
            f"{where} has no job {shown} ({stage}, status 404): check the job name and the tag or digest "
            "`jobs push` printed.",
            details=details,
        )
    if statusCode is not None and 400 <= statusCode <= 499:
        return makeError(ErrorType.rpc, f"{where} refused the {verb} of {shown} at {stage}: {message}", details=details)
    cause = _transportCause(error)
    if isinstance(cause, httpx.TimeoutException):
        return makeError(
            ErrorType.timeout,
            f"{where} did not answer the {verb} of {shown} in time at {stage}: {type(cause).__name__}.",
            details=details,
        )
    if statusCode is not None and statusCode >= 500:
        return makeError(
            ErrorType.dependency,
            f"{where} failed the {verb} of {shown} at {stage} (status {statusCode}): {message}. Try again shortly.",
            details=details,
        )
    return makeError(ErrorType.dependency, f"Cannot {verb} {shown} from {where} at {stage}: {message}", details=details)


def _dagJson(layer: bytes, shown: str, details: dict[str, Any]) -> str:
    from google.protobuf import json_format
    from google.protobuf.message import DecodeError

    from lumecode.actgraph.runtime.v1.flow_server import dag_pb2

    dag = dag_pb2.Dag()
    failure: str | None = None
    try:
        dag.ParseFromString(layer)
    except DecodeError as exc:
        failure = type(exc).__name__
    if failure is not None:
        raise makeError(
            ErrorType.dependency,
            f"The job {shown} is not a DAG lumectl can read ({failure}); nothing was written.",
            details=dict(details),
        )
    return json_format.MessageToJson(dag, indent=2) + "\n"


def _redactUrls(text: str) -> str:
    return printable(_URL_QUERY.sub(r"\1?<redacted>", text))[:_MESSAGE_LIMIT]


# -- the target ------------------------------------------------------------------


def _resolveTarget(outputPath: str | None, name: str) -> Path:
    text = f"{name}.json" if outputPath is None else outputPath
    if os.path.isabs(text):
        return Path(text)
    directory: Path | None = None
    try:
        directory = Path.cwd()
    except FileNotFoundError:
        pass
    if directory is None:
        raise makeError(
            ErrorType.config,
            f"The current directory no longer exists; pass -o with an absolute path instead of {printable(text)}.",
            details={"path": text},
        )
    return directory / text


def _refuseTarget(target: Path, outputPath: str | None, details: dict[str, Any]) -> None:
    path = printable(str(target))
    namesDirectory = outputPath is not None and outputPath.endswith(("/", os.sep))
    if namesDirectory or os.path.isdir(target):
        # On the raw argument: `Path` drops a trailing separator, and the pull
        # would then write a file where the user named a directory.
        reason = "names a directory" if namesDirectory else "is a directory"
        raise makeError(
            ErrorType.config,
            f"{path} {reason}; pass -o {shlex.quote(printable(str(target / '<file>.json')))}.",
            details=dict(details),
        )
    if outputPath is None and os.path.lexists(target):
        raise _exists(target, details)


def _exists(target: Path, details: dict[str, Any]) -> LumeCliError:
    path = printable(str(target))
    return makeError(ErrorType.config, f"{path} exists; pass -o {shlex.quote(path)} to replace it.", details=dict(details))


def _write(text: str, target: Path, *, replace: bool, details: dict[str, Any]) -> None:
    temporary = target.parent / f".{target.name}.{secrets.token_hex(8)}.tmp"
    created = False
    placed = False
    reason: str | None = None
    exists = False
    try:
        try:
            descriptor = os.open(temporary, os.O_CREAT | os.O_EXCL | os.O_WRONLY, _PRIVATE_FILE_MODE)
            created = True
            with os.fdopen(descriptor, "wb") as sink:
                sink.write(text.encode("utf-8"))
                sink.flush()
                os.fsync(sink.fileno())
            if replace:
                os.replace(temporary, target)
                placed = True
            else:
                os.link(temporary, target)
        except FileExistsError:
            exists = created
            reason = None if exists else "it exists"
        except OSError as exc:
            reason = exc.strerror or type(exc).__name__
    finally:
        if created and not placed:
            try:
                os.unlink(temporary)
            except OSError:
                pass
    if exists:
        raise _exists(target, details)
    if reason is not None:
        raise makeError(ErrorType.config, f"Could not write {printable(str(target))}: {reason}.", details=dict(details))


def _requireValue(args: argparse.Namespace, destination: str, flag: str) -> str:
    value = (getattr(args, destination, None) or "").strip()
    if not value:
        raise makeError(ErrorType.validation, f"{flag} must not be empty.", details={"flag": flag})
    return value


def _signInFor(tokenSource: UserTokenSource) -> str:
    try:
        return signInCommand(tokenSource.session())
    except LumeCliError:
        return "`lumectl auth login --email <you>`"


def addPullParser(jobCommands: argparse._SubParsersAction) -> argparse.ArgumentParser:
    """`jobs pull`; returns its parser, which `addJobParsers` keeps out of cluster selection."""
    pullParser = jobCommands.add_parser("pull", help="Write a job stored in LORe back out as DAG JSON")
    pullParser.add_argument("--lore-instance", required=True, help="The LORe instance slug the job is stored under")
    pullParser.add_argument(
        "--job-name", required=True, help="The job repository's name: <lore-instance>/jobs/<job-name>"
    )
    version = pullParser.add_mutually_exclusive_group(required=True)
    version.add_argument("--tag", default=None, help="The tag jobs push published it under")
    version.add_argument("--digest", default=None, help="The manifest digest jobs push printed (sha256:<hex>)")
    pullParser.add_argument(
        "-o",
        dest="output_path",
        metavar="PATH",
        default=None,
        help="Where to write the DAG JSON, replacing a file there (default ./<job-name>.json, never replaced)",
    )
    addLoreUrlArgument(pullParser)
    pullParser.set_defaults(runCommand=runJobPull, commandPath="jobs pull")
    return pullParser
