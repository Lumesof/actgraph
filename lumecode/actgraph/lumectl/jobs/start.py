from __future__ import annotations

import argparse
from typing import TYPE_CHECKING

from lumecode.actgraph.lumectl.core.cluster_api_client import (
    async_sendMutatingRequest,
    runClusterApiCommand,
)
from lumecode.actgraph.lumectl.core.types import CommandResponse, RuntimeConfig
from lumecode.actgraph.lumectl.jobs.shared import (
    REAL_POLL_CLOCK,
    START_FOLLOW_SECONDS,
    START_REQUEST_TIMEOUT_SECONDS,
    PollClock,
    _debugHoldSeconds,
    _defaultPollIntervalSeconds,
    _isStartOutcomeUnknown,
    _parseJobId,
    _startRequestTimeoutSeconds,
    addDebugHoldArguments,
    addRequestTimeoutArgument,
    async_followStart,
)

if TYPE_CHECKING:
    from lumesof.actgraph import Client


async def _async_startJob(
    client: "Client",
    *,
    jobId: str,
    debugHoldSeconds: int | None,
    pollIntervalSeconds: float,
    startFollowSeconds: float = START_FOLLOW_SECONDS,
    clock: PollClock = REAL_POLL_CLOCK,
) -> CommandResponse:
    """Start a `CREATED` job once (`POST /v1/jobs/{job_id}:start`).

    A start whose outcome is unknown (`_isStartOutcomeUnknown`) is followed by
    the job's status (`async_followStart`, for up to `startFollowSeconds`)
    until it is `STARTED`; any other end is an error naming the job. The
    start is never sent again. `clock` is the time the follow is measured
    and spaced on.
    """
    answered = await async_sendMutatingRequest(
        _async_sendStart(client, jobId=jobId, debugHoldSeconds=debugHoldSeconds)
    )
    if answered:
        return CommandResponse(
            command="jobs start",
            success=True,
            message=f"Job started: {jobId}",
            data={"jobId": jobId},
        )
    statusName = await async_followStart(
        client,
        jobId=jobId,
        pollIntervalSeconds=pollIntervalSeconds,
        followSeconds=startFollowSeconds,
        clock=clock,
    )
    return CommandResponse(
        command="jobs start",
        success=True,
        message=f"Job started: {jobId}",
        data={"jobId": jobId, "status": statusName},
    )


async def _async_sendStart(client: "Client", *, jobId: str, debugHoldSeconds: int | None) -> bool:
    """Send the start; False when its outcome is unknown, every other failure raised."""
    from lumesof.actgraph import ClusterApiError

    try:
        await client.async_startJob(jobId=jobId, debugHoldSeconds=debugHoldSeconds)
    except ClusterApiError as exc:
        if _isStartOutcomeUnknown(exc):
            return False
        raise
    return True


def runJobStart(args: argparse.Namespace, runtimeConfig: RuntimeConfig):
    jobId = _parseJobId(args.job_id)
    debugHoldSeconds = _debugHoldSeconds(args)
    return runClusterApiCommand(
        runtimeConfig,
        lambda client: _async_startJob(
            client,
            jobId=jobId,
            debugHoldSeconds=debugHoldSeconds,
            pollIntervalSeconds=_defaultPollIntervalSeconds(),
        ),
        timeoutSeconds=_startRequestTimeoutSeconds(args),
    )


def addStartParser(jobCommands: argparse._SubParsersAction) -> None:
    startParser = jobCommands.add_parser("start", help="Start a job")
    startParser.add_argument("--job-id", required=True)
    addDebugHoldArguments(startParser)
    addRequestTimeoutArgument(startParser, boundSeconds=START_REQUEST_TIMEOUT_SECONDS)
    startParser.set_defaults(runCommand=runJobStart, commandPath="jobs start")
