from __future__ import annotations

import argparse
import asyncio
import dataclasses
import enum
import getpass
import os
import sys
import uuid
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

from lumecode.actgraph.lumectl.auth.user_token_source import UserTokenSource
from lumecode.actgraph.lumectl.core.cluster_api_client import (
    async_sendMutatingRequest,
    resolveClusterApiEndpoint,
    runClusterApiCommand,
)
from lumecode.actgraph.lumectl.core.environments import resolveDevDomain
from lumecode.actgraph.lumectl.core.errors import ErrorType, LumeCliError, makeError
from lumecode.actgraph.lumectl.core.types import CommandResponse, RuntimeConfig
from lumecode.actgraph.lumectl.core.user_agent import lumectlUserAgent
from lumecode.actgraph.lumectl.jobs.capability_token import (
    addCtsApiUrlArgument,
    mintCapabilityToken,
)
from lumecode.actgraph.lumectl.jobs.job_reference import (
    JOB_REF_FLAG,
    JobReference,
    parseJobReference,
)
from lumecode.actgraph.lumectl.jobs.pull import _signInFor, async_fetchJobBytes, lorePullError
from lumecode.actgraph.lumectl.jobs.push import addLoreUrlArgument, resolveLoreUrl
from lumecode.actgraph.lumectl.jobs.shared import (
    REAL_POLL_CLOCK,
    START_FOLLOW_SECONDS,
    START_REQUEST_TIMEOUT_SECONDS,
    PollClock,
    _debugHoldSeconds,
    _defaultPollIntervalSeconds,
    _isStartOutcomeUnknown,
    _nonNegativeSeconds,
    _positiveSeconds,
    _readDagFromFile,
    _startRequestTimeoutSeconds,
    _statusName,
    _submitSkipStartStatuses,
    _submitWaitTimeoutSeconds,
    _validateDag,
    addDebugHoldArguments,
    addRequestTimeoutArgument,
    async_followStart,
)
from lumecode.actgraph.lumectl.jobs.submit_steps import SubmitSteps
from lumecode.actgraph.runtime.v1.flow_server.capability_token_source import (
    CAPABILITY_AUTHORITY_FAKE,
    CapabilityTokenError,
    addCapabilityTokenArguments,
    resolveCapabilityToken,
)

if TYPE_CHECKING:
    from lumesof.actgraph import Client, JobArtifactRef

#: What `jobs submit` says about a submission that was sent and not answered:
#: the capability token makes resubmitting it idempotent. Not for a token
#: lumectl minted (`mintedOutcomeUnknownMessage`).
SUBMIT_OUTCOME_UNKNOWN_MESSAGE = (
    "the request was sent and not answered; running the same command again returns the same job"
)

#: `jobs submit`'s steps (`jobs/submit_steps.py`); the submit's own label names its job
#: and cluster (`submittingLabel`).
MINTING_STEP = "Minting job capability token"
FETCHING_STEP = "Fetching the job artifact from LORe"
STARTING_STEP = "Starting job"

_STATUS_PREFIX = "JOB_STATUS_"

#: The repeatable flag that overrides one operator's init-arg for this job.
INIT_ARGS_OVERRIDE_FLAG = "--init-args-override"



def submitTargetLabel(runtimeConfig: RuntimeConfig) -> str:
    """The cluster a submit goes to, as the user named it.

    `<provider>:<name>` for `--cluster`; otherwise `cluster <uuid>` for
    `--cluster-id`, else the cluster API URL.
    """
    profile = runtimeConfig.profile
    if profile.clusterLabel:
        return profile.clusterLabel
    clusterId = str(profile.clusterId or "").strip()
    if clusterId:
        return f"cluster {clusterId}"
    return profile.clusterApiUrl


#: The owner a `fake` cluster's job gets when this host names no user.
FALLBACK_LOCAL_OWNER = "developer"


def localOwner() -> str:
    """A `fake` cluster's default job owner: this host's login name.

    A `fake` cluster's fixed token carries no subject, so Flow Server checks
    no owner against it and only stores the name (`owner_subject.py`'s
    developer form); it still refuses an empty one. The login name keeps one
    developer's jobs under one owner.
    """
    try:
        name = getpass.getuser().strip()
    except (KeyError, OSError):
        name = ""
    return name or FALLBACK_LOCAL_OWNER


def submittingLabel(*, appId: str, target: str) -> str:
    return f"Submitting job {appId} to {target}"


def submittedMessage(*, appId: str, jobId: str, status: str, target: str) -> str:
    """The submit's result: `Job <app-id> (<job id>) is <STATE> on <target>.`"""
    state = status[len(_STATUS_PREFIX):] if status.startswith(_STATUS_PREFIX) else status
    return f"Job {appId} ({jobId}) is {state} on {target}."


def mintedOutcomeUnknownMessage(*, listCommand: str, appId: str) -> str:
    """What `jobs submit` says when a submission under a token it minted was not answered.

    Re-running does not return the same job: it mints a new token, a
    different submission to Flow Server, which refuses it while the first
    holds the app id. The user looks for the job first, with `listCommand`
    (`jobsListCommand`).
    """
    return (
        f"the job may have been submitted; find it with `{listCommand}` (app id {appId}) "
        "before re-running"
    )


def jobsListCommand(args: argparse.Namespace) -> str:
    """The `lumectl jobs list` that reaches the cluster this submit was run against.

    It repeats the submit's own cluster selectors: `--cluster <name|uuid>`
    when given, else `--cluster-id <uuid>`, and `--cluster-api-url <url>`
    whenever given. The two global flags precede the command, as the root
    parser requires.
    """
    globalFlags = []
    clusterApiUrl = str(getattr(args, "cluster_api_url", "") or "").strip()
    if clusterApiUrl:
        globalFlags.append(f"--cluster-api-url {clusterApiUrl}")
    cluster = str(getattr(args, "cluster", "") or "").strip()
    clusterId = str(getattr(args, "cluster_id", "") or "").strip()
    commandFlags = []
    if cluster:
        commandFlags.append(f"--cluster {cluster}")
    elif clusterId:
        globalFlags.append(f"--cluster-id {clusterId}")
    return " ".join(["lumectl", *globalFlags, "jobs", "list", *commandFlags])


@dataclass(frozen=True)
class PreparedSubmission:
    """Everything `jobs submit` sends, settled before anything is sent.

    `serializedDag` are the exact bytes `capabilityToken` is bound to and the
    request carries; `operatorInitArgsOverrides` (operator to init-arg key to
    value, from `--init-args-override`) is the rest of what the token is bound
    to, and the request carries it unchanged. A submission by reference
    (`--job-ref`) carries `jobArtifact` instead and no bytes: its token is
    bound to the bytes lumectl fetched from LORe, which the cluster fetches
    again, together with the same overrides.
    """

    owner: str
    serializedDag: bytes | None
    appId: str
    # A bearer credential: kept out of the dataclass's repr, so a log line or
    # traceback that renders the submission does not carry it.
    capabilityToken: str = field(repr=False)
    #: What the command says if the submit is sent and not answered.
    outcomeUnknownMessage: str = SUBMIT_OUTCOME_UNKNOWN_MESSAGE
    #: The job in LORe the cluster fetches, sent in place of `serializedDag`.
    jobArtifact: "JobArtifactRef | None" = None
    operatorInitArgsOverrides: Mapping[str, Mapping[str, str]] = field(default_factory=dict)


def parseInitArgsOverrides(values: list[str] | None) -> dict[str, dict[str, str]]:
    """`--init-args-override <operator>.<key>=<value>` values as operator -> key -> value.

    Each value splits on its first `=`; the left side splits on its first `.`
    into operator and key, so `a.b.c=x` sets key `b.c` of operator `a`.
    Operator and key must be non-empty; the value may be empty. Which
    operators exist is Flow Server's to check.

    Raises:
        LumeCliError: (`validation.error`) naming the value, for one that is
            not `<operator>.<key>=<value>` or that repeats an operator's key.
    """
    overrides: dict[str, dict[str, str]] = {}
    for raw in values or ():
        target, equals, value = raw.partition("=")
        operator, dot, key = target.partition(".")
        if not equals or not dot or not operator or not key:
            raise makeError(
                ErrorType.validation,
                message=f"{INIT_ARGS_OVERRIDE_FLAG} {raw!r} is not <operator>.<key>=<value>",
                details={"flag": INIT_ARGS_OVERRIDE_FLAG, "value": raw},
            )
        operatorOverrides = overrides.setdefault(operator, {})
        if key in operatorOverrides:
            raise makeError(
                ErrorType.validation,
                message=(
                    f"{INIT_ARGS_OVERRIDE_FLAG} {raw!r} sets {operator}.{key} again; "
                    "give each operator's key once"
                ),
                details={"flag": INIT_ARGS_OVERRIDE_FLAG, "value": raw},
            )
        operatorOverrides[key] = value
    return overrides


def prepareSubmission(
    args: argparse.Namespace,
    runtimeConfig: RuntimeConfig,
    *,
    steps: SubmitSteps | None = None,
    storageTransport: Any = None,
) -> PreparedSubmission:
    """Read and validate the DAG and acquire its capability token, before any cluster request.

    The token is `--capability-token-file` when given; otherwise a `fake`
    cluster's fixed token, or, for a `lumesof` cluster, one the Capability
    Token Service mints for the signed-in user (`jobs/capability_token.py`);
    a minted token's `--owner` defaults to that account's subject (`user:<uuid>`
    or a workload's `service:<identity UUID>`),
    the only owner Flow Server accepts with it. A `fake` cluster's owner
    defaults to this host's login name (`localOwner`). A token file is used as
    given, `--owner` included and required, and needs no sign-in. A mint is shown as the
    `MINTING_STEP` on `steps`.

    `--init-args-override` values are parsed once here, before either path;
    the same mapping is hashed into the token, minted or read from a file (or,
    with `--job-ref`, minted over the fetched bytes), and sent.

    Raises:
        LumeCliError: (`validation.error`) for a malformed or repeated
            `--init-args-override`, an unreadable, malformed or
            invalid DAG, no cluster (neither `--cluster` nor `--cluster-id`)
            and no token file, a profile cluster id that is not a UUID, or a token
            that cannot be acquired or was minted for another submission; and,
            for a mint, what `mintCapabilityToken` raises (not signed in: `15`).

    With `--job-ref`, `_prepareReferenceSubmission` settles it instead;
    `storageTransport` is its fetch's (`jobs/pull.py`'s `async_fetchJobBytes`).
    """
    overrides = parseInitArgsOverrides(getattr(args, "init_args_override", None))
    if getattr(args, "job_ref", None) is not None:
        return _prepareReferenceSubmission(
            args,
            runtimeConfig,
            steps=steps,
            storageTransport=storageTransport,
            overrides=overrides,
        )
    dag = _readDagFromFile(args.dag_file)
    dag.allow_loops = bool(getattr(args, "allow_loop", False))
    _validateDag(dag)
    owner = getattr(args, "owner", "") or ""
    # Serialized exactly once, and these are the bytes both the token and the
    # request carry. The capability token is bound to the hash of these bytes,
    # and `Operator.init_args` is a protobuf map whose fields serialize in a
    # per-process random order, so a second serialization here -- even of the
    # same message -- is a second chance for the two to disagree.
    dagBytes = dag.SerializeToString()
    clusterId = _submitClusterId(args, runtimeConfig)
    # The cluster's authority, resolved once onto the profile: a `fake`-mode
    # cluster submits the fixed token its deploy stored on this machine, and a
    # `lumesof` one accepts only a Capability Token Service token. It comes
    # off the profile, where `resolveRuntimeConfig` has already reconciled the
    # flag.
    authority = runtimeConfig.profile.serviceIdentityAuthority
    lumesof = (authority or "").strip().lower() != CAPABILITY_AUTHORITY_FAKE
    tokenFile = str(getattr(args, "capability_token_file", "") or "").strip()
    if lumesof and not tokenFile:
        # `_submitClusterId` returns None only beside a token file.
        steps = steps if steps is not None else SubmitSteps.disabled()
        with steps.step(MINTING_STEP):
            minted = mintCapabilityToken(
                args,
                dag=dag,
                dagBytes=dagBytes,
                clusterId=clusterId,
                operatorInitArgsOverrides=overrides,
            )
        appId = getattr(args, "app_id", "") or ""
        return PreparedSubmission(
            owner=owner or minted.subject,
            serializedDag=dagBytes,
            appId=appId,
            capabilityToken=minted.token,
            outcomeUnknownMessage=mintedOutcomeUnknownMessage(
                listCommand=jobsListCommand(args), appId=appId
            ),
            operatorInitArgsOverrides=overrides,
        )
    if not owner:
        if tokenFile:
            # The token names its owner; lumectl cannot know it, and Flow
            # Server refuses an empty one.
            raise makeError(
                ErrorType.validation,
                message=(
                    "jobs submit --capability-token-file needs --owner: pass the owner the "
                    "token was minted for."
                ),
                details={"flag": "--owner"},
            )
        owner = localOwner()
    try:
        capabilityToken = resolveCapabilityToken(
            args,
            dag_bytes=dagBytes,
            cluster_id=clusterId,
            operator_init_args_overrides=overrides or None,
            authority_mode=authority,
        )
    except CapabilityTokenError as exc:
        raise makeError(ErrorType.validation, message=str(exc)) from exc
    return PreparedSubmission(
        owner=owner,
        serializedDag=dagBytes,
        appId=getattr(args, "app_id", "") or "",
        capabilityToken=capabilityToken,
        operatorInitArgsOverrides=overrides,
    )


def _prepareReferenceSubmission(
    args: argparse.Namespace,
    runtimeConfig: RuntimeConfig,
    *,
    steps: SubmitSteps | None,
    storageTransport: Any,
    overrides: Mapping[str, Mapping[str, str]],
) -> PreparedSubmission:
    """`jobs submit --job-ref`: fetch the job from LORe, mint over its bytes, send the reference.

    Every local refusal comes before any request: the reference
    (`parseJobReference`), `--capability-token-file` and `--allow-loop`
    beside it, no cluster, and a `fake`-authority cluster, which LORe does
    not trust. The fetch is `jobs pull`'s, as the signed-in user, and fails
    as `jobs pull` does (`lorePullError`). The fetched bytes are parsed only
    to resolve the job's identities and validated as a file's DAG is; the
    token is minted over them as fetched, never a re-serialization, since the
    cluster hashes what it fetches. `overrides` (`prepareSubmission`'s parsed
    `--init-args-override`) are bound into the token as on the inline path and
    sent with the reference.

    Raises:
        LumeCliError: (`validation.error`) for the local refusals above and
            an invalid DAG; (`precondition.error`) for a layer that is not a
            `Dag`; what `lorePullError` maps a failed fetch to; and what
            `mintCapabilityToken` raises.
    """
    reference = parseJobReference(args.job_ref)
    if str(getattr(args, "capability_token_file", "") or "").strip():
        raise makeError(
            ErrorType.validation,
            f"{JOB_REF_FLAG} takes no --capability-token-file: lumectl mints the token over the "
            "job's bytes as it fetches them from LORe.",
            details={"flags": [JOB_REF_FLAG, "--capability-token-file"]},
        )
    if getattr(args, "allow_loop", False):
        raise makeError(
            ErrorType.validation,
            f"{JOB_REF_FLAG} takes no --allow-loop: the artifact's own allow_loops applies, since "
            "the cluster runs the bytes stored in LORe.",
            details={"flags": [JOB_REF_FLAG, "--allow-loop"]},
        )
    clusterId = _submitClusterId(args, runtimeConfig)
    authority = runtimeConfig.profile.serviceIdentityAuthority
    if (authority or "").strip().lower() == CAPABILITY_AUTHORITY_FAKE:
        raise makeError(
            ErrorType.validation,
            "a job artifact reference needs a lumesof cluster: LORe does not trust the fake "
            "authority; pass --dag-file",
            details={"flag": JOB_REF_FLAG, "serviceIdentityAuthority": CAPABILITY_AUTHORITY_FAKE},
        )
    steps = steps if steps is not None else SubmitSteps.disabled()
    with steps.step(FETCHING_STEP):
        fetched = _fetchReferencedJob(args, reference, storageTransport=storageTransport)
    dag = _parseFetchedDag(fetched, reference)
    _validateDag(dag)
    with steps.step(MINTING_STEP):
        # The fetched bytes, exactly: they are what the cluster fetches and hashes.
        minted = mintCapabilityToken(
            args,
            dag=dag,
            dagBytes=fetched,
            clusterId=clusterId,
            operatorInitArgsOverrides=overrides,
        )
    from lumesof.actgraph import JobArtifactRef

    appId = getattr(args, "app_id", "") or ""
    return PreparedSubmission(
        owner=(getattr(args, "owner", "") or "") or minted.subject,
        serializedDag=None,
        appId=appId,
        capabilityToken=minted.token,
        outcomeUnknownMessage=mintedOutcomeUnknownMessage(
            listCommand=jobsListCommand(args), appId=appId
        ),
        jobArtifact=JobArtifactRef(
            loreInstance=reference.instance,
            jobName=reference.name,
            manifestDigest=reference.digest,
        ),
        operatorInitArgsOverrides=overrides,
    )


def _fetchReferencedJob(
    args: argparse.Namespace, reference: JobReference, *, storageTransport: Any
) -> bytes:
    """The job layer `reference` names, fetched from LORe as `jobs pull` fetches it."""
    import httpx

    from lumecode.lumesof.lore.v1.client.job_artifact_client import LoreJobArtifactError

    url = resolveLoreUrl(args, os.environ)
    shown = str(reference)
    tokenSource = UserTokenSource(
        environ=os.environ,
        userAgent=lumectlUserAgent(),
        devDomain=resolveDevDomain(args, os.environ),
    )
    failure: Exception | None = None
    fetched = b""
    try:
        fetched = asyncio.run(
            async_fetchJobBytes(
                tokenSource,
                loreUrl=url,
                instance=reference.instance,
                name=reference.name,
                reference=reference.digest,
                storageTransport=storageTransport,
            )
        )
    except (LoreJobArtifactError, httpx.HTTPError, httpx.InvalidURL) as exc:
        failure = exc
    # Raised after the `except`, never in it, as `jobs pull` does: the client's
    # error can chain an httpx failure whose text names the signed storage URL.
    if failure is not None:
        raise lorePullError(
            failure,
            loreUrl=url,
            shown=shown,
            signIn=_signInFor(tokenSource),
            verb="fetch",
            details={
                "lore_url": url,
                "repository": f"{reference.instance}/jobs/{reference.name}",
                "jobRef": shown,
            },
        )
    return fetched


def _parseFetchedDag(fetched: bytes, reference: JobReference):
    """The fetched layer as a `Dag`, read for identity resolution and validation only."""
    from google.protobuf.message import DecodeError

    from lumecode.actgraph.runtime.v1.flow_server import dag_pb2

    failure: str | None = None
    try:
        return dag_pb2.Dag.FromString(fetched)
    except DecodeError as exc:
        failure = type(exc).__name__
    raise makeError(
        ErrorType.precondition,
        f"the job artifact {reference} is not a Dag ({failure}); push the job with `lumectl jobs push`.",
        details={"jobRef": str(reference)},
    )


def _submitClusterId(args: argparse.Namespace, runtimeConfig: RuntimeConfig) -> uuid.UUID | None:
    """The cluster a submit's token is for; None when a token file is given.

    No default: `--cluster <name|uuid>` supplies it from the record, else
    `--cluster-id`. A `--capability-token-file` needs no cluster id, since
    only the fixed token is looked up by cluster and only a minted one names it.

    Raises:
        LumeCliError: (`validation.error`) for no cluster and no token file,
            or a cluster id that is not a UUID.
    """
    rawClusterId = str(runtimeConfig.profile.clusterId or "").strip()
    if not rawClusterId:
        if str(getattr(args, "capability_token_file", "") or "").strip():
            return None
        raise makeError(
            ErrorType.validation,
            message=(
                "jobs submit needs its cluster: pass --cluster <name|uuid> (see "
                "`lumectl clusters list`), or --cluster-id <uuid> with --cluster-api-url."
            ),
            details={"flags": ["--cluster", "--cluster-id"]},
        )
    try:
        return uuid.UUID(rawClusterId)
    except (ValueError, AttributeError, TypeError) as exc:
        raise makeError(
            ErrorType.validation,
            message=f"Profile cluster id is not a UUID: {rawClusterId!r}",
            details={"clusterId": rawClusterId},
        ) from exc


@dataclass
class SubmitProgress:
    """What `jobs submit` knows once its submit has answered: the job and its last status.

    Every error raised after that point is reported with both (`details.jobId`,
    `details.lastStatus`), so a failed command never hides a job it made.
    """

    jobId: str | None = None
    lastStatus: str = ""


async def async_sendSubmission(
    client: "Client",
    submission: PreparedSubmission,
    *,
    submitWaitTimeoutSeconds: float,
    pollIntervalSeconds: float,
    debugHoldSeconds: int | None,
    progress: SubmitProgress | None = None,
    steps: SubmitSteps | None = None,
    target: str = "",
    startFollowSeconds: float = START_FOLLOW_SECONDS,
    capabilityTokenProvider: Callable[[str], Awaitable[str | None]] | None = None,
    clock: PollClock = REAL_POLL_CLOCK,
) -> CommandResponse:
    """Submit, poll until the job is `CREATED`, start it: the pre-gateway loop over the cluster API.

    The id is the cluster's: the submit's answer is the only place it is
    learned. A job past starting is reported as already started; a start
    refused because the job is not startable yet, or by a retryable failure,
    is retried on the next poll within `submitWaitTimeoutSeconds`, after which
    the command times out naming the job and its last status. A start whose
    outcome is unknown is followed by the job's status for up to
    `startFollowSeconds` (`_async_waitAndStart`).

    The submit and the wait for the start are shown on `steps`, naming
    `target` (`submitTargetLabel`).

    `capabilityTokenProvider` is the client's (`RuntimeConfig`'s), a
    `lumesof` cluster's reusable capability source. It is asked for
    `jobs.read` before the submit is sent, so a missing sign-in or an
    unreachable Capability Token Service fails the command before any job
    exists, and the read-back and the start that follow reuse what it cached.

    `clock` is the time the wait and the follow are measured and spaced on.
    """
    progress = progress if progress is not None else SubmitProgress()
    steps = steps if steps is not None else SubmitSteps.disabled()
    if capabilityTokenProvider is not None:
        from lumecode.iam.job_capability_tokens.contract import JOBS_READ

        await capabilityTokenProvider(JOBS_READ)
    with steps.step(submittingLabel(appId=submission.appId, target=target)):
        # Exactly one of the two: the job's bytes, or the reference the cluster fetches.
        job = (
            {"jobArtifact": submission.jobArtifact}
            if submission.jobArtifact is not None
            else {"serializedDag": submission.serializedDag}
        )
        info = await async_sendMutatingRequest(
            client.async_submitJob(
                owner=submission.owner,
                capabilityToken=submission.capabilityToken,
                appId=submission.appId,
                operatorInitArgsOverrides=submission.operatorInitArgsOverrides,
                startJob=False,
                **job,
            )
        )
    jobId = info.jobId
    progress.jobId = jobId
    progress.lastStatus = _statusName(info.status)

    with steps.step(STARTING_STEP):
        status = await _async_waitAndStart(
            client,
            jobId=jobId,
            submitWaitTimeoutSeconds=submitWaitTimeoutSeconds,
            pollIntervalSeconds=pollIntervalSeconds,
            debugHoldSeconds=debugHoldSeconds,
            progress=progress,
            startFollowSeconds=startFollowSeconds,
            clock=clock,
        )
    data = {"jobId": jobId, "status": status}
    if submission.jobArtifact is not None:
        artifact = submission.jobArtifact
        data["job_ref"] = f"{artifact.loreInstance}/jobs/{artifact.jobName}@{artifact.manifestDigest}"
    return CommandResponse(
        command="jobs submit",
        success=True,
        message=submittedMessage(appId=submission.appId, jobId=jobId, status=status, target=target),
        data=data,
    )


class _StartOutcome(enum.Enum):
    """What one start of the submit loop came to."""

    #: The cluster API answered the start.
    STARTED = "started"
    #: Refused in a way the loop retries on its next poll.
    REFUSED = "refused"
    #: Sent and not answered: the job may or may not have been started.
    UNKNOWN = "unknown"


async def _async_waitAndStart(
    client: "Client",
    *,
    jobId: str,
    submitWaitTimeoutSeconds: float,
    pollIntervalSeconds: float,
    debugHoldSeconds: int | None,
    progress: SubmitProgress,
    startFollowSeconds: float = START_FOLLOW_SECONDS,
    clock: PollClock = REAL_POLL_CLOCK,
) -> str:
    """Poll until the job is `CREATED` and start it; the status it is reported with.

    `submitWaitTimeoutSeconds` bounds the wait before a start. Once a start's
    outcome is unknown no start is sent again in this run: the job's status
    is followed (`async_followStart`) for up to `startFollowSeconds` from
    that start's answer, whatever is left of the wait, and only `STARTED`
    ends it well. `clock` is the time both are measured and spaced on.
    """
    startedAt = clock.monotonic()
    while True:
        status = await client.async_getJobStatus(jobId=jobId)
        lastStatusName = _statusName(status.status)
        progress.lastStatus = lastStatusName

        if lastStatusName in {"JOB_STATUS_CREATED", "JOB_STATUS_READY"}:
            outcome = await async_sendMutatingRequest(
                _async_tryStart(client, jobId=jobId, debugHoldSeconds=debugHoldSeconds)
            )
            if outcome is _StartOutcome.STARTED:
                progress.lastStatus = "JOB_STATUS_STARTED"
                return "JOB_STATUS_STARTED"
            if outcome is _StartOutcome.UNKNOWN:
                return await async_followStart(
                    client,
                    jobId=jobId,
                    pollIntervalSeconds=pollIntervalSeconds,
                    followSeconds=startFollowSeconds,
                    onStatus=lambda name: setattr(progress, "lastStatus", name),
                    clock=clock,
                )

        if lastStatusName in _submitSkipStartStatuses():
            return lastStatusName

        if (clock.monotonic() - startedAt) >= submitWaitTimeoutSeconds:
            raise makeError(
                ErrorType.timeout,
                message="Timed out waiting for job to be created.",
                details={"jobId": jobId, "lastStatus": lastStatusName},
            )

        await clock.sleep(pollIntervalSeconds)


async def _async_tryStart(
    client: "Client", *, jobId: str, debugHoldSeconds: int | None
) -> _StartOutcome:
    """Start the job once; what came of it, the submit loop retrying `REFUSED`.

    Two refusals are retried, as before the gateway, and this submitter is the
    only thing that retries either: Flow Server's create loop picks up only
    `SUBMITTED` and `CANCEL_PENDING` jobs, so a `CREATED` job whose start was
    refused is nobody else's to start. `FAILED_PRECONDITION` "not startable"
    is the job not being `CREATED` yet; a retryable failure (the gateway's
    `UNAVAILABLE`, Flow Server aborting a start it made no progress on) leaves
    the job `CREATED` and startable.

    A start whose outcome is unknown (`_isStartOutcomeUnknown`: no answer, the
    gateway's 504 `OUTCOME_UNKNOWN` or `DEADLINE_EXCEEDED`) is `UNKNOWN`: the
    loop follows the job's status and sends no start again, since one may
    still be in flight. A start the SDK could not send (`CLUSTER_NOT_REACHABLE`)
    is raised: the cluster is unreachable.
    """
    from lumesof.actgraph import ClusterApiError

    try:
        await client.async_startJob(jobId=jobId, debugHoldSeconds=debugHoldSeconds)
    except ClusterApiError as exc:
        if _isStartOutcomeUnknown(exc):
            return _StartOutcome.UNKNOWN
        notStartable = (
            exc.code == "FAILED_PRECONDITION" and "not startable" in (exc.message or "").lower()
        )
        if not (notStartable or exc.retryable):
            raise
        return _StartOutcome.REFUSED
    return _StartOutcome.STARTED


def runJobSubmit(
    args: argparse.Namespace, runtimeConfig: RuntimeConfig, *, storageTransport: Any = None
):
    """`jobs submit`. `storageTransport` (an `httpx.AsyncBaseTransport`) is how a test
    reaches a storage stand-in for `--job-ref`'s fetch, as `runJobPull` takes it."""
    # Where to send it is settled first, so a missing URL is reported before
    # a token is read; the DAG and the token are settled before any request.
    resolveClusterApiEndpoint(runtimeConfig)
    # Read at call time, so a caller's redirected stderr is the one written.
    steps = SubmitSteps.forOutput(output=runtimeConfig.output, stream=sys.stderr)
    submission = prepareSubmission(
        args, runtimeConfig, steps=steps, storageTransport=storageTransport
    )
    submitWaitTimeoutSeconds = (
        args.submit_wait_timeout
        if args.submit_wait_timeout is not None
        else _submitWaitTimeoutSeconds()
    )
    pollIntervalSeconds = (
        args.poll_interval if args.poll_interval is not None else _defaultPollIntervalSeconds()
    )
    debugHoldSeconds = _debugHoldSeconds(args)
    progress = SubmitProgress()
    try:
        return runClusterApiCommand(
            runtimeConfig,
            lambda client: async_sendSubmission(
                client,
                submission,
                submitWaitTimeoutSeconds=submitWaitTimeoutSeconds,
                pollIntervalSeconds=pollIntervalSeconds,
                debugHoldSeconds=debugHoldSeconds,
                progress=progress,
                steps=steps,
                target=submitTargetLabel(runtimeConfig),
                capabilityTokenProvider=runtimeConfig.capabilityTokenProvider,
            ),
            timeoutSeconds=_startRequestTimeoutSeconds(args),
            outcomeUnknownMessage=submission.outcomeUnknownMessage,
        )
    except LumeCliError as exc:
        if progress.jobId is None:
            raise
        # The job exists: whatever failed after the submit answered says which.
        details = dict(exc.details or {})
        details.setdefault("jobId", progress.jobId)
        if progress.lastStatus:
            details.setdefault("lastStatus", progress.lastStatus)
        raise dataclasses.replace(exc, details=details) from exc


def addSubmitParser(jobCommands: argparse._SubParsersAction) -> None:
    submitParser = jobCommands.add_parser("submit", help="Submit and start a job")
    submitParser.add_argument(
        "--owner",
        default="",
        help=(
            "The job's owner. When lumectl mints the capability token (a lumesof cluster, no "
            "--capability-token-file) it defaults to the signed-in user (user:<uuid>), and Flow "
            "Server refuses any other owner for that token. On a fake cluster it defaults to "
            "this host's login name. With a token file it is required: the owner the token "
            "was minted for."
        ),
    )
    job = submitParser.add_mutually_exclusive_group(required=True)
    job.add_argument("--dag-file", default=None, help="The job's DAG JSON file, sent as its bytes")
    job.add_argument(
        JOB_REF_FLAG,
        dest="job_ref",
        default=None,
        help=(
            "A job stored in LORe, by digest only: <lore-instance>/jobs/<job-name>@sha256:<digest>, "
            "the reference jobs push prints. lumectl fetches it to mint the token and sends the "
            "reference; the cluster fetches the job itself. Needs a lumesof cluster."
        ),
    )
    submitParser.add_argument(
        "--allow-loop",
        action="store_true",
        help="Allow the DAG file's links to form loops (not with --job-ref: the artifact's own setting applies)",
    )
    submitParser.add_argument(
        INIT_ARGS_OVERRIDE_FLAG,
        action="append",
        default=None,
        metavar="OPERATOR.KEY=VALUE",
        help=(
            "Override one operator's init-arg for this job; repeatable, once per operator and "
            "key. Splits on the first '=' and then the first '.', so a.b.c=x sets key b.c of "
            "operator a. The capability token covers the overrides."
        ),
    )
    submitParser.add_argument(
        "--app-id",
        required=True,
        help=(
            "The job's handle, unique among the cluster's active jobs: 1 to 128 "
            "characters from A-Za-z0-9._-."
        ),
    )
    submitParser.add_argument(
        "--submit-wait-timeout",
        type=_nonNegativeSeconds,
        default=None,
        help=(
            "Seconds to wait for the job to be created and started "
            "(default 60). Bounds only the wait before a start: the start "
            f"request (up to {START_REQUEST_TIMEOUT_SECONDS:.0f} s) and, when "
            "its outcome is unknown, its follow (up to "
            f"{START_FOLLOW_SECONDS:.0f} s) come after it."
        ),
    )
    submitParser.add_argument(
        "--poll-interval",
        type=_positiveSeconds,
        default=None,
        help="Seconds between status reads while waiting (default 2).",
    )
    addDebugHoldArguments(submitParser)
    addRequestTimeoutArgument(submitParser, boundSeconds=START_REQUEST_TIMEOUT_SECONDS)
    addCapabilityTokenArguments(submitParser)
    addCtsApiUrlArgument(submitParser)
    # Where `--job-ref`'s job is fetched from, as for `jobs push` and `jobs pull`.
    addLoreUrlArgument(submitParser)
    # No argparse default, so `--cluster` beside an explicit
    # `--service-identity-authority` can be refused; the profile resolves an
    # absent one to the cluster record's, else `fake`.
    submitParser.set_defaults(
        runCommand=runJobSubmit,
        commandPath="jobs submit",
        service_identity_authority=None,
    )
