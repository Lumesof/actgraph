from __future__ import annotations

import argparse
import asyncio
import time
from typing import TYPE_CHECKING

from lumecode.actgraph.lumectl.core.cluster_api_client import (
    async_sendMutatingRequest,
    runClusterApiCommand,
)
from lumecode.actgraph.lumectl.core.errors import ErrorType, makeError
from lumecode.actgraph.lumectl.core.types import CommandResponse, RuntimeConfig
from lumecode.actgraph.lumectl.jobs.shared import (
    _cancelDeleteWaitTimeoutSeconds,
    _defaultPollIntervalSeconds,
    _isTerminal,
    _parseJobId,
    _requestTimeoutSeconds,
    _statusName,
    addRequestTimeoutArgument,
)

if TYPE_CHECKING:
    from lumesof.actgraph import Client

_ALREADY_CANCELLING = {"JOB_STATUS_CANCELLED", "JOB_STATUS_CANCEL_PENDING"}


async def _async_cancelJob(
    client: "Client",
    *,
    jobId: str,
    reason: str,
    deleteAfterCancel: bool,
    deleteTimeoutSeconds: float,
) -> CommandResponse:
    """Cancel the job; with `--delete`, wait for a terminal status and delete it."""
    if not deleteAfterCancel:
        status = await client.async_getJobStatus(jobId=jobId)
        statusName = _statusName(status.status)
        if statusName in _ALREADY_CANCELLING:
            return CommandResponse(
                command="jobs cancel",
                success=True,
                message=(
                    "Job already cancelled or pending cancel; to delete run "
                    f"lumectl jobs delete --job-id {jobId}"
                ),
                data={"jobId": jobId, "finalStatus": statusName},
            )
    cancelled = await async_sendMutatingRequest(client.async_cancelJob(jobId=jobId, reason=reason))
    if not deleteAfterCancel:
        return CommandResponse(
            command="jobs cancel",
            success=True,
            message=f"Job cancellation submitted: {cancelled.jobId}",
            data={"jobId": cancelled.jobId},
        )

    startedAt = time.monotonic()
    finalStatusName = ""
    while True:
        status = await client.async_getJobStatus(jobId=jobId)
        finalStatusName = _statusName(status.status)
        if _isTerminal(finalStatusName):
            break
        if (time.monotonic() - startedAt) >= deleteTimeoutSeconds:
            raise makeError(
                ErrorType.timeout,
                message="Timed out waiting for job to reach a terminal state before delete.",
                details={"jobId": jobId, "lastStatus": finalStatusName},
            )
        await asyncio.sleep(_defaultPollIntervalSeconds())

    deleted = await async_sendMutatingRequest(client.async_deleteJob(jobId=jobId))
    return CommandResponse(
        command="jobs cancel",
        success=True,
        message=f"Job cancelled and deleted: {deleted.jobId}",
        data={
            "jobId": deleted.jobId,
            "finalStatus": finalStatusName,
            "deleteJobResponse": {"jobId": deleted.jobId},
        },
    )


def runJobCancel(args: argparse.Namespace, runtimeConfig: RuntimeConfig):
    jobId = _parseJobId(args.job_id)
    reason = args.reason or ""
    deleteAfterCancel = bool(getattr(args, "delete_after_cancel", False))
    deleteTimeoutSeconds = (
        args.delete_timeout
        if getattr(args, "delete_timeout", None) is not None
        else _cancelDeleteWaitTimeoutSeconds()
    )
    return runClusterApiCommand(
        runtimeConfig,
        lambda client: _async_cancelJob(
            client,
            jobId=jobId,
            reason=reason,
            deleteAfterCancel=deleteAfterCancel,
            deleteTimeoutSeconds=deleteTimeoutSeconds,
        ),
        timeoutSeconds=_requestTimeoutSeconds(args),
    )


def addCancelParser(jobCommands: argparse._SubParsersAction) -> None:
    cancelParser = jobCommands.add_parser("cancel", help="Cancel a job")
    cancelParser.add_argument("--job-id", required=True)
    cancelParser.add_argument("--reason")
    cancelParser.add_argument(
        "--delete",
        dest="delete_after_cancel",
        action="store_true",
        help="After cancelling, wait for a terminal status and delete the job.",
    )
    cancelParser.add_argument(
        "--delete-timeout",
        type=float,
        help="Seconds to wait for a terminal status before deleting (default 60).",
    )
    addRequestTimeoutArgument(cancelParser)
    cancelParser.set_defaults(runCommand=runJobCancel, commandPath="jobs cancel")
