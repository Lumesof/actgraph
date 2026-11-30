from __future__ import annotations

import argparse
from typing import TYPE_CHECKING

from lumecode.actgraph.lumectl.core.cluster_api_client import runClusterApiCommand
from lumecode.actgraph.lumectl.core.errors import ErrorType, makeError
from lumecode.actgraph.lumectl.core.types import CommandResponse, RuntimeConfig
from lumecode.actgraph.lumectl.jobs.shared import (
    REAL_POLL_CLOCK,
    PollClock,
    _conditionMet,
    _defaultPollIntervalSeconds,
    _isTerminal,
    _parseJobId,
    _requestTimeoutSeconds,
    _statusName,
    addRequestTimeoutArgument,
)

if TYPE_CHECKING:
    from lumesof.actgraph import Client


async def _async_waitForJob(
    client: "Client",
    *,
    jobId: str,
    waitFor: str,
    pollInterval: float,
    timeoutSeconds: float | None,
    clock: PollClock = REAL_POLL_CLOCK,
) -> CommandResponse:
    """Poll the cluster API's get until `waitFor` holds, the job ends, or time runs out.

    `clock` is the time the timeout is measured and the polls are spaced on.
    """
    startedAt = clock.monotonic()
    lastMessage = ""

    while True:
        status = await client.async_getJobStatus(jobId=jobId)
        statusName = _statusName(status.status)
        lastMessage = status.message

        if _conditionMet(waitFor, statusName):
            return CommandResponse(
                command="jobs wait",
                success=True,
                message=f"Condition '{waitFor}' met with status {statusName}.",
                data={"jobId": status.jobId, "status": statusName, "message": status.message},
            )

        if _isTerminal(statusName):
            raise makeError(
                ErrorType.precondition,
                message=f"Job reached terminal status {statusName} before satisfying condition '{waitFor}'.",
                details={"jobId": status.jobId, "status": statusName, "waitFor": waitFor},
            )

        if timeoutSeconds is not None and (clock.monotonic() - startedAt) >= timeoutSeconds:
            raise makeError(
                ErrorType.timeout,
                message=f"Timed out waiting for condition '{waitFor}'.",
                details={"jobId": jobId, "waitFor": waitFor, "lastMessage": lastMessage},
            )

        await clock.sleep(pollInterval)


def runJobWait(args: argparse.Namespace, runtimeConfig: RuntimeConfig):
    jobId = _parseJobId(args.job_id)
    pollInterval = (
        args.poll_interval if args.poll_interval is not None else _defaultPollIntervalSeconds()
    )
    return runClusterApiCommand(
        runtimeConfig,
        lambda client: _async_waitForJob(
            client,
            jobId=jobId,
            waitFor=args.wait_for,
            pollInterval=pollInterval,
            timeoutSeconds=args.timeout,
        ),
        timeoutSeconds=_requestTimeoutSeconds(args),
    )


def addWaitParser(jobCommands: argparse._SubParsersAction) -> None:
    waitParser = jobCommands.add_parser("wait", help="Wait for job condition")
    waitParser.add_argument("--job-id", required=True)
    waitParser.add_argument(
        "--for",
        dest="wait_for",
        choices=["created", "started", "terminal", "finished", "failed", "cancelled"],
        default="terminal",
    )
    waitParser.add_argument("--poll-interval", type=float)
    waitParser.add_argument("--timeout", type=float)
    addRequestTimeoutArgument(waitParser)
    waitParser.set_defaults(runCommand=runJobWait, commandPath="jobs wait")
