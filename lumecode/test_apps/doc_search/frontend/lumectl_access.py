"""The front end's lumectl calls (APP_DESIGN.md section 6), each with `--output json`.

`clusters list` gives the cluster API URL (`clusterApiUrl` of the matching
entry in `data.clusters[]`), `jobs list` finds the job by `appId` in
`data.jobs[]`, `jobs submit --allow-loop` deploys it with the config's
init-arg overrides, `jobs start` starts a listed job that is created but
not started, and `jobs cancel` cancels the job for `/reset`. lumectl renders a success as
`{"command", "success": true, "message", "data"}` and a failure as
`{"command", "success": false, "error": {"code", "message"}}`, both on stdout;
warnings go to stderr.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import uuid
from dataclasses import dataclass
from typing import Any, Optional

from lumecode.test_apps.doc_search.frontend.frontend_config import FrontendConfig

LOG = logging.getLogger(__name__)

#: `clusters list` and `jobs list` answer in about 2 s; the bound only stops a hung process.
LIST_TIMEOUT_SECONDS = 120.0
#: The front end's whole budget for `jobs submit`: the job's create, its start and a start's follow.
SUBMIT_TIMEOUT_SECONDS = 1320.0
#: lumectl's bound on a start request (`jobs/shared.py` `START_REQUEST_TIMEOUT_SECONDS`).
START_REQUEST_SECONDS = 80.0
#: How long lumectl follows a start whose outcome is unknown (`START_FOLLOW_SECONDS`).
START_FOLLOW_SECONDS = 600.0
#: Set aside from the submit budget for the rest of `jobs submit`: the process start, the token fetch, the submit
#: request and the last status poll.
SUBMIT_SLACK_SECONDS = 60.0
#: `jobs submit --submit-wait-timeout`: the budget left for the create once the start, its follow and the slack are
#: set aside.
SUBMIT_WAIT_SECONDS = SUBMIT_TIMEOUT_SECONDS - START_REQUEST_SECONDS - START_FOLLOW_SECONDS - SUBMIT_SLACK_SECONDS
#: `jobs cancel`: one status read and one cancel request; the bound only stops a hung process.
CANCEL_TIMEOUT_SECONDS = 120.0
#: `jobs start`: one start request and its follow, with a margin for the process.
START_TIMEOUT_SECONDS = START_REQUEST_SECONDS + START_FOLLOW_SECONDS + 40.0

#: lumectl's job statuses (`jobs/shared.py` `_statusName`).
JOB_STATUS_SUBMITTED = "JOB_STATUS_SUBMITTED"
JOB_STATUS_CREATED = "JOB_STATUS_CREATED"
JOB_STATUS_READY = "JOB_STATUS_READY"
JOB_STATUS_STARTED = "JOB_STATUS_STARTED"
JOB_STATUS_CANCEL_PENDING = "JOB_STATUS_CANCEL_PENDING"

#: `clusters list`'s `data.managedClusters` when Cluster Manager's clusters were listed.
MANAGED_LISTED = "listed"


class LumectlError(RuntimeError):
    """A lumectl call failed, or answered with something the front end cannot use."""


@dataclass(frozen=True)
class ListedJob:
    jobId: str
    appId: str
    status: str
    jobType: str


@dataclass(frozen=True)
class Answer:
    """A successful answer: its `data`, its `message` and what lumectl wrote on stderr (its warnings)."""

    data: dict[str, Any]
    message: str = ""
    stderr: str = ""


def parseOutput(command: str, returnCode: int, stdout: str, stderr: str) -> Answer:
    """A successful `--output json` answer; a `LumectlError` naming the failure otherwise."""

    payload = _lastJsonObject(stdout)
    if payload is None:
        detail = (stderr.strip() or stdout.strip())[-2000:]
        raise LumectlError(f"lumectl {command} exited {returnCode} without a JSON answer: {detail}")
    if payload.get("success") is not True or returnCode != 0:
        error = payload.get("error")
        if isinstance(error, dict):
            raise LumectlError(f"lumectl {command} failed: [{error.get('code', '')}] {error.get('message', '')}")
        raise LumectlError(f"lumectl {command} exited {returnCode}: {payload}")
    data = payload.get("data")
    if not isinstance(data, dict):
        raise LumectlError(f"lumectl {command} answered without a data object: {payload}")
    return Answer(data=data, message=str(payload.get("message") or ""), stderr=stderr.strip())


def parseClusterApiUrl(answer: Answer, *, cluster: str, provider: str = "") -> str:
    """`clusterApiUrl` of the one cluster `cluster` names (and of `provider`, when given) in `data.clusters[]`.

    A value that parses as a UUID is matched against `clusterUuid` only, any
    other against `name` only, as lumectl's `--cluster` resolves. With no match
    while Cluster Manager's clusters were not listed (`data.managedClusters`
    other than `listed`: not signed in, an expired credential, unavailable),
    the error names that and lumectl's own words for it, not a missing cluster.
    """

    clusters = answer.data.get("clusters")
    if not isinstance(clusters, list):
        raise LumectlError("lumectl clusters list answered without data.clusters")
    wantedUuid = _canonicalUuid(cluster)
    matches = [
        entry
        for entry in clusters
        if isinstance(entry, dict)
        and (
            _canonicalUuid(str(entry.get("clusterUuid") or "")) == wantedUuid
            if wantedUuid is not None
            else entry.get("name") == cluster
        )
        and (not provider or entry.get("provider") == provider)
    ]
    named = f"{provider}:{cluster}" if provider else cluster
    if not matches:
        managed = answer.data.get("managedClusters", MANAGED_LISTED)
        if managed != MANAGED_LISTED:
            said = answer.stderr or _lastLine(answer.message)
            raise LumectlError(
                f"cluster {named} is not listed, and lumectl could not list managed (lumesof) clusters "
                f"({managed}): {said or 'run `lumectl auth login` and try again.'}"
            )
        raise LumectlError(f"lumectl clusters list shows no cluster {named}")
    if len(matches) > 1:
        providers = ", ".join(sorted(str(entry.get("provider", "")) for entry in matches))
        raise LumectlError(f"clusters of {providers} are all named {cluster}; set provider in the config file")
    url = matches[0].get("clusterApiUrl") or ""
    if not isinstance(url, str) or not url:
        raise LumectlError(f"cluster {named} has no cluster API URL")
    return url


def parseJob(answer: Answer, *, appId: str) -> Optional[ListedJob]:
    """The job of `appId` in `data.jobs[]`, or None."""

    jobs = answer.data.get("jobs")
    if not isinstance(jobs, list):
        raise LumectlError("lumectl jobs list answered without data.jobs")
    for entry in jobs:
        if isinstance(entry, dict) and entry.get("appId") == appId:
            return ListedJob(
                jobId=str(entry.get("jobId", "")),
                appId=appId,
                status=str(entry.get("status", "")),
                jobType=str(entry.get("jobType", "")),
            )
    return None


def parseSubmittedJobId(answer: Answer) -> str:
    """The job `jobs submit` started. A submit that answers any status but started is a failed deploy.

    lumectl exits 0 when its first status read finds the job already failed,
    cancelled or being cancelled, and skips the start; the job is then not running.
    """

    jobId = answer.data.get("jobId")
    if not isinstance(jobId, str) or not jobId:
        raise LumectlError(f"lumectl jobs submit answered without a job id: {answer.data}")
    status = answer.data.get("status")
    if status != JOB_STATUS_STARTED:
        raise LumectlError(f"deploying failed: job {jobId} is {status or 'of unknown status'}, not started")
    return jobId


class Lumectl:
    """Runs the `lumectl` executable at `path`, one process per call."""

    def __init__(self, path: str = "lumectl") -> None:
        self._path = path

    async def async_clusterApiUrl(self, config: FrontendConfig) -> str:
        answer = await self._async_run("clusters list", ["clusters", "list"], timeoutSeconds=LIST_TIMEOUT_SECONDS)
        return parseClusterApiUrl(answer, cluster=config.cluster, provider=config.provider)

    async def async_findJob(self, config: FrontendConfig) -> Optional[ListedJob]:
        answer = await self._async_run(
            "jobs list", ["jobs", "list", *config.clusterArgs()], timeoutSeconds=LIST_TIMEOUT_SECONDS
        )
        return parseJob(answer, appId=config.appId)

    async def async_submitJob(self, config: FrontendConfig) -> str:
        """Submit and start the job; its id."""

        args = [
            "jobs",
            "submit",
            *config.clusterArgs(),
            "--dag-file",
            config.dagFile,
            "--allow-loop",
            "--app-id",
            config.appId,
            "--submit-wait-timeout",
            f"{SUBMIT_WAIT_SECONDS:.0f}",
            *config.initArgsOverrideArgs(),
        ]
        answer = await self._async_run("jobs submit", args, timeoutSeconds=SUBMIT_TIMEOUT_SECONDS)
        return parseSubmittedJobId(answer)

    async def async_startJob(self, config: FrontendConfig, jobId: str) -> None:
        """Start a created job (`jobs start`)."""

        await self._async_run(
            "jobs start",
            ["jobs", "start", *config.clusterArgs(), "--job-id", jobId],
            timeoutSeconds=START_TIMEOUT_SECONDS,
        )

    async def async_cancelJob(self, config: FrontendConfig, jobId: str, *, reason: str) -> None:
        """Ask the cluster to cancel the job (`jobs cancel`); `jobs list` stops listing it once it is cancelled."""

        await self._async_run(
            "jobs cancel",
            ["jobs", "cancel", *config.clusterArgs(), "--job-id", jobId, "--reason", reason],
            timeoutSeconds=CANCEL_TIMEOUT_SECONDS,
        )

    @staticmethod
    def _childEnvironment() -> dict[str, str]:
        """This process's environment without the Bazel runfiles variables.

        Under `bazel run` they name the front end's runfiles. lumectl is itself a
        Bazel-built Python binary: given them, it looks for its own modules there
        and fails (`No module named 'lumecode.actgraph.lumectl.core'`).
        """

        return {name: value for name, value in os.environ.items() if name not in _RUNFILES_VARIABLES}

    async def _async_run(self, command: str, args: list[str], *, timeoutSeconds: float) -> Answer:
        argv = [self._path, "--output", "json", *args]
        LOG.info(f"running lumectl {command}: {argv}")
        try:
            process = await asyncio.create_subprocess_exec(
                *argv,
                stdin=asyncio.subprocess.DEVNULL,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
                env=self._childEnvironment(),
            )
        except OSError as exc:
            raise LumectlError(f"cannot run {self._path}: {exc}") from exc
        try:
            stdout, stderr = await asyncio.wait_for(process.communicate(), timeout=timeoutSeconds)
        except asyncio.TimeoutError as exc:
            process.kill()
            await process.wait()
            raise LumectlError(f"lumectl {command} did not finish in {timeoutSeconds:.0f} s") from exc
        except asyncio.CancelledError:
            # The caller went away (the app quit mid-deploy): lumectl must not outlive it.
            if process.returncode is None:
                try:
                    process.kill()
                except ProcessLookupError:
                    pass
            await process.wait()
            raise
        returnCode = process.returncode if process.returncode is not None else -1
        LOG.info(f"lumectl {command} exited {returnCode}")
        return parseOutput(
            command,
            returnCode,
            stdout.decode("utf-8", errors="replace"),
            stderr.decode("utf-8", errors="replace"),
        )


#: Not passed to lumectl (see `Lumectl._childEnvironment`).
_RUNFILES_VARIABLES = frozenset({"RUNFILES_DIR", "RUNFILES_MANIFEST_FILE", "JAVA_RUNFILES", "PYTHONPATH"})


def _canonicalUuid(value: str) -> Optional[str]:
    try:
        return str(uuid.UUID(value.strip()))
    except ValueError:
        return None


def _lastLine(text: str) -> str:
    lines = [line.strip() for line in text.splitlines() if line.strip()]
    return lines[-1] if lines else ""


def _lastJsonObject(stdout: str) -> Optional[dict[str, Any]]:
    for line in reversed(stdout.splitlines()):
        line = line.strip()
        if not line.startswith("{"):
            continue
        try:
            parsed = json.loads(line)
        except ValueError:
            continue
        if isinstance(parsed, dict):
            return parsed
    return None
