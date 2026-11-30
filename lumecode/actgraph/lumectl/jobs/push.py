"""`lumectl jobs push`: store a job's DAG in LORe as a job artifact.

The command reads the DAG file `jobs submit` reads, serializes it once, and
pushes those bytes to `<lore-instance>/jobs/<job-name>` through LORe's job
artifact client (`lore/v1/client/job_artifact_client.py`; LORE_API_DESIGN.md,
"Job Artifacts"). It reaches LORe only, never a cluster, so it takes no
`--cluster`.

Where LORe is: `--lore-url`, else `$LUMECTL_LORE_URL`, else
`https://lore.api.<dev domain>` (`core/environments.py`). An `https://` or
`http://` base URL, or `unix:///<socket>` for a LORe on this host.

The credential is the signed-in user's token from `UserTokenSource`, sent as
`Authorization: Bearer`. A push answered `401 user_token_expired` is retried
once, whole, with a freshly issued token: push is idempotent (a blob the
registry already holds is skipped, and a tag publish converges).

LORe's client (and its `httpx`) is imported when the command runs, not when
lumectl starts, as the SDK is (`core/cluster_api_client.py`): building the
parser loads nothing from PyPI.
"""

from __future__ import annotations

import argparse
import asyncio
import os
from typing import TYPE_CHECKING
from urllib.parse import urlsplit

from lumecode.base.python.net.target_parser import NetTarget
# The hosts `lumectl auth login` accepts plain `http://` for: the bearer token
# never crosses a network in clear text.
from lumecode.actgraph.lumectl.auth.login import _LOCAL_HTTP_HOSTS
from lumecode.actgraph.lumectl.auth.user_token_source import UserTokenSource, signInCommand
from lumecode.actgraph.lumectl.core.environments import loreUrl, resolveDevDomain
from lumecode.actgraph.lumectl.core.errors import ErrorType, LumeCliError, makeError
from lumecode.actgraph.lumectl.core.types import CommandResponse
from lumecode.actgraph.lumectl.core.user_agent import lumectlUserAgent
from lumecode.actgraph.lumectl.jobs.shared import _readDagFromFile, _validateDag
from lumecode.lumesof.lore.v1.core.job_artifacts import JOB_LAYER_MAX_BYTES

if TYPE_CHECKING:
    from lumecode.lumesof.lore.v1.client.job_artifact_client import LorePushedJobArtifact

__all__ = [
    "LORE_URL_ENV_VAR",
    "LORE_URL_FLAG",
    "USER_TOKEN_EXPIRED_REASON",
    "addLoreUrlArgument",
    "addPushParser",
    "lorePushError",
    "resolveLoreUrl",
    "runJobPush",
]

#: The environment variable LORe's URL is read from when `--lore-url` is not
#: given, named as `LUMECTL_CLUSTER_API_URL` is (`core/profiles.py`).
LORE_URL_ENV_VAR = "LUMECTL_LORE_URL"
LORE_URL_FLAG = "--lore-url"
#: The shared 401 wire reason for an expired user token
#: (`iam/user_tokens/contract.py`, `CallerAuthenticationReason`), which LORe
#: passes through (`lore/v1/authz/caller_identity.py`) in the refusal body's
#: `reason`, and in its `X-Lore-Auth-Reason` header, which a bodyless `HEAD` has too.
USER_TOKEN_EXPIRED_REASON = "user_token_expired"


def resolveLoreUrl(args: argparse.Namespace, environ) -> str:
    """LORe's URL: `--lore-url`, else `$LUMECTL_LORE_URL`, else `https://lore.api.<d>`.

    A blank environment variable counts as unset; a blank `--lore-url` is
    refused. The value is returned as given once it is an `https://` URL with a
    host, an `http://` URL on this machine (`127.0.0.1` or `localhost`, as
    `lumectl auth login` allows), or a `unix:///<socket>` target `parseTarget`
    reads. The push carries the user's bearer token, so plain `http://` to any
    other host is refused.

    Raises:
        LumeCliError: validation (exit `10`) for a blank `--lore-url`; config
            (exit `11`) for an `http://` URL off this machine, or a URL of any
            other form, as `--cluster-api-url`.
    """
    flagValue = getattr(args, "lore_url", None)
    if flagValue is not None:
        url = flagValue.strip()
        if not url:
            raise makeError(
                ErrorType.validation,
                f"{LORE_URL_FLAG} must not be empty.",
                details={"flag": LORE_URL_FLAG},
            )
    else:
        url = (environ.get(LORE_URL_ENV_VAR, "") or "").strip()
        if not url:
            return loreUrl(resolveDevDomain(args, environ))
    parts = urlsplit(url)
    scheme = parts.scheme.lower()
    if scheme == "https" and parts.netloc:
        return url.rstrip("/")
    if scheme == "http" and parts.netloc:
        try:
            host = parts.hostname
        except ValueError:
            host = None
        if host in _LOCAL_HTTP_HOSTS:
            return url.rstrip("/")
        raise makeError(
            ErrorType.config,
            f"Invalid LORe URL '{url}' ({LORE_URL_FLAG} or ${LORE_URL_ENV_VAR}): it must use "
            "https, since the push carries your token; http is allowed only for 127.0.0.1 "
            "and localhost.",
            details={"flag": LORE_URL_FLAG, "envVar": LORE_URL_ENV_VAR, "value": url},
        )
    if scheme == "unix":
        try:
            socketPath = NetTarget.parseTarget(url).getPath()
        except ValueError as exc:
            raise makeError(
                ErrorType.config,
                f"Invalid LORe URL '{url}': {exc}",
                details={"flag": LORE_URL_FLAG, "envVar": LORE_URL_ENV_VAR, "value": url},
            ) from exc
        if socketPath:
            return url
    raise makeError(
        ErrorType.config,
        f"Invalid LORe URL '{url}': pass LORe's https:// base URL, or unix:///<socket> "
        "for a LORe on this host.",
        details={"flag": LORE_URL_FLAG, "envVar": LORE_URL_ENV_VAR, "value": url},
    )


def _requireValue(args: argparse.Namespace, destination: str, flag: str) -> str:
    value = (getattr(args, destination, None) or "").strip()
    if not value:
        raise makeError(ErrorType.validation, f"{flag} must not be empty.", details={"flag": flag})
    return value


def _transportCause(error: BaseException) -> BaseException | None:
    """The httpx failure behind a client error, if one is on its cause chain."""
    import httpx

    current: BaseException | None = error
    while current is not None:
        if isinstance(current, (httpx.HTTPError, httpx.InvalidURL)):
            return current
        current = current.__cause__
    return None


def lorePushError(
    error: Exception,
    *,
    loreUrl: str,
    repository: str,
    signIn: str,
) -> LumeCliError:
    """The `LumeCliError` a failed push exits with: the error table, in one place.

    `LUMECTL_DESIGN.md`, "Jobs", `jobs push`:

    - the client's local size refusal: validation (`10`);
    - `401` (any reason, including a second `user_token_expired`): precondition
      (`15`), with the sign-in instruction `signIn`; `403` (which is also how
      LORe answers an instance that does not exist): precondition (`15`);
    - any other `4xx` LORe answered: rpc (`14`), with the client's stage and
      LORe's message;
    - a `5xx`, or no answer (unreachable, TLS, transport): dependency (`12`);
    - the client's own deadline (an httpx timeout): timeout (`13`).

    The first `401 user_token_expired` never reaches here: `runJobPush`
    refreshes the token and retries.

    `error` is a `LoreJobArtifactError`, a `LoreBlobUploadError` or an httpx
    failure the client let through.
    """
    import httpx

    from lumecode.lumesof.lore.v1.client.job_artifact_client import (
        STAGE_CHECK_PAYLOAD,
        LoreJobArtifactError,
    )

    stage = getattr(error, "stage", "")
    message = getattr(error, "message", "") or str(error)
    statusCode = getattr(error, "statusCode", None)
    details: dict[str, object] = {"lore_url": loreUrl, "repository": repository}
    if stage:
        details["stage"] = stage
    if statusCode is not None:
        details["status"] = statusCode
    reason = getattr(error, "reason", "")
    if reason:
        details["reason"] = reason

    if isinstance(error, LoreJobArtifactError) and stage == STAGE_CHECK_PAYLOAD:
        return makeError(ErrorType.validation, f"The job cannot be pushed: {message}.", details=details)
    if statusCode == 401:
        return makeError(
            ErrorType.precondition,
            f"LORe at {loreUrl} refused the signed-in user's token ({stage}, status 401"
            f"{f', reason {reason}' if reason else ''}). Run {signIn} again.",
            details=details,
        )
    if statusCode == 403:
        # LORe answers an instance that does not exist as it answers one another
        # organization owns, so as not to say which instances exist.
        return makeError(
            ErrorType.precondition,
            f"LORe at {loreUrl} denied the push to {repository} ({stage}, status 403): the "
            "LORe instance does not exist, or the signed-in organization does not own it.",
            details=details,
        )
    if statusCode is not None and 400 <= statusCode <= 499:
        return makeError(
            ErrorType.rpc,
            f"LORe at {loreUrl} refused the push to {repository} at {stage}: {message}",
            details=details,
        )
    if statusCode is not None and statusCode >= 500:
        return makeError(
            ErrorType.dependency,
            f"LORe at {loreUrl} failed the push to {repository} at {stage} "
            f"(status {statusCode}): {message}. Try again shortly.",
            details=details,
        )
    cause = _transportCause(error)
    if isinstance(cause, httpx.TimeoutException):
        return makeError(
            ErrorType.timeout,
            f"LORe at {loreUrl} did not answer the push to {repository} in time"
            f"{f' at {stage}' if stage else ''}: {type(cause).__name__}.",
            details=details,
        )
    return makeError(
        ErrorType.dependency,
        f"Cannot complete the push to LORe at {loreUrl}"
        f"{f' at {stage}' if stage else ''}: {message}",
        details=details,
    )


def _isExpiredToken(error: BaseException) -> bool:
    """A `401` whose refusal names the expired-token reason.

    Structured: the client's parsed `reason`, never the message text. The reason
    comes from the refusal body, or from LORe's `X-Lore-Auth-Reason` header when
    there is no body (a `HEAD` included), so a refused `HEAD` probe retries too.
    """
    from lumecode.lumesof.lore.v1.client.blob_uploader import LoreBlobUploadError

    return (
        isinstance(error, LoreBlobUploadError)
        and error.statusCode == 401
        and error.reason == USER_TOKEN_EXPIRED_REASON
    )


async def _async_push(
    tokenSource: UserTokenSource,
    *,
    loreUrl: str,
    instance: str,
    jobName: str,
    tag: str | None,
    dagBytes: bytes,
) -> "LorePushedJobArtifact":
    from lumecode.lumesof.lore.v1.client.blob_uploader import LoreBlobUploadError
    from lumecode.lumesof.lore.v1.client.job_artifact_client import async_pushJobArtifact

    # The exchange is blocking HTTP: off the event loop.
    token = await asyncio.to_thread(tokenSource.getUserToken)
    try:
        return await async_pushJobArtifact(
            base_url_or_uds=loreUrl,
            auth={"Authorization": f"Bearer {token.token}"},
            lore_instance_slug=instance,
            job_name=jobName,
            signed_job_bytes=dagBytes,
            tag=tag,
        )
    except LoreBlobUploadError as exc:
        if not _isExpiredToken(exc):
            raise
    # Once: a push can outlive a token, and a token LORe's clock holds expired
    # is replaced. A second refusal of any kind is the error.
    token = await asyncio.to_thread(tokenSource.getUserToken, forceRefresh=True)
    return await async_pushJobArtifact(
        base_url_or_uds=loreUrl,
        auth={"Authorization": f"Bearer {token.token}"},
        lore_instance_slug=instance,
        job_name=jobName,
        signed_job_bytes=dagBytes,
        tag=tag,
    )


def _signInFor(tokenSource: UserTokenSource) -> str:
    """The sign-in instruction for the session the token came from."""
    try:
        return signInCommand(tokenSource.session())
    except LumeCliError:
        return "`lumectl auth login --email <you>`"


def runJobPush(args: argparse.Namespace) -> CommandResponse:
    """Read, validate and serialize the DAG, then push it; every local refusal comes first."""
    instance = _requireValue(args, "lore_instance", "--lore-instance")
    jobName = _requireValue(args, "job_name", "--job-name")
    tag: str | None = None
    if args.tag is not None:
        tag = _requireValue(args, "tag", "--tag")
    # `--cluster-id` is a root flag, so `lumectl --cluster-id X jobs push` parses;
    # it would be ignored, and a push that names a cluster is a mistake to say so.
    if str(getattr(args, "cluster_id", None) or "").strip():
        raise makeError(
            ErrorType.validation,
            "jobs push reaches LORe, not a cluster: it takes no --cluster-id.",
            details={"flag": "--cluster-id"},
        )
    url = resolveLoreUrl(args, os.environ)
    dag = _readDagFromFile(args.dag_file)
    _validateDag(dag)
    # Serialized exactly once, and these are the bytes pushed: the layer digest
    # is the job's content address. `Operator.init_args` is a protobuf map whose
    # fields serialize in a per-process random order, so a second serialization
    # -- even of the same message -- could produce other bytes and another digest.
    dagBytes = dag.SerializeToString()
    if len(dagBytes) > JOB_LAYER_MAX_BYTES:
        # Refused before a token is minted or anything is sent; the client
        # refuses it too, and LORe at manifest publish.
        raise makeError(
            ErrorType.validation,
            f"The job cannot be pushed: the serialized DAG is {len(dagBytes)} bytes, over the "
            f"{JOB_LAYER_MAX_BYTES}-byte job cap.",
            details={"dagFile": args.dag_file, "sizeBytes": len(dagBytes)},
        )
    import httpx

    from lumecode.lumesof.lore.v1.client.blob_uploader import LoreBlobUploadError
    from lumecode.lumesof.lore.v1.client.job_artifact_client import LoreJobArtifactError

    repository = f"{instance}/jobs/{jobName}"
    tokenSource = UserTokenSource(
        environ=os.environ,
        userAgent=lumectlUserAgent(),
        devDomain=resolveDevDomain(args, os.environ),
    )
    try:
        pushed = asyncio.run(
            _async_push(
                tokenSource,
                loreUrl=url,
                instance=instance,
                jobName=jobName,
                tag=tag,
                dagBytes=dagBytes,
            )
        )
    except (LoreJobArtifactError, LoreBlobUploadError, httpx.HTTPError, httpx.InvalidURL) as exc:
        raise lorePushError(
            exc,
            loreUrl=url,
            repository=repository,
            signIn=_signInFor(tokenSource),
        ) from exc
    # The digests already carry `sha256:`.
    reference = f"{instance}/jobs/{jobName}@{pushed.manifest_digest}"
    return CommandResponse(
        command="jobs push",
        success=True,
        message=f"Job pushed: {reference}" + (f" (tag {tag})" if tag else ""),
        data={
            "lore_instance": instance,
            "job_name": jobName,
            "tag": tag,
            "manifest_digest": pushed.manifest_digest,
            "layer_digest": pushed.layer_digest,
            "size_bytes": pushed.size_bytes,
            "reference": reference,
        },
    )


def addLoreUrlArgument(parser: argparse.ArgumentParser) -> None:
    """`--lore-url`, as every command that reaches LORe takes it (`resolveLoreUrl` reads it)."""
    parser.add_argument(
        LORE_URL_FLAG,
        dest="lore_url",
        default=None,
        help=(
            "LORe's base URL: https://..., http:// only for 127.0.0.1 or localhost, or "
            "unix:///<socket> for a LORe on this host. "
            f"Defaults to ${LORE_URL_ENV_VAR}, else https://lore.api.<dev domain>."
        ),
    )


def addPushParser(jobCommands: argparse._SubParsersAction) -> argparse.ArgumentParser:
    """`jobs push`; returns its parser, which `addJobParsers` keeps out of cluster selection."""
    pushParser = jobCommands.add_parser("push", help="Store a job's DAG in LORe")
    pushParser.add_argument("--dag-file", required=True, help="The DAG JSON file, as jobs submit reads it")
    pushParser.add_argument(
        "--lore-instance", required=True, help="The LORe instance slug the job is stored under"
    )
    pushParser.add_argument(
        "--job-name", required=True, help="The job repository's name: <lore-instance>/jobs/<job-name>"
    )
    pushParser.add_argument(
        "--tag",
        default=None,
        help="Publish under this tag; without it the job is published by its digest only",
    )
    addLoreUrlArgument(pushParser)
    pushParser.set_defaults(runCommand=runJobPush, commandPath="jobs push")
    return pushParser
