from __future__ import annotations

import argparse
from typing import TYPE_CHECKING

from lumecode.actgraph.lumectl.core.cluster_api_client import runClusterApiCommand
from lumecode.actgraph.lumectl.core.types import CommandResponse, RuntimeConfig
from lumecode.actgraph.lumectl.jobs.shared import (
    _parseJobId,
    _requestTimeoutSeconds,
    _statusName,
    addRequestTimeoutArgument,
)

if TYPE_CHECKING:
    from lumesof.actgraph import Client


async def _async_statusJob(client: "Client", *, jobId: str) -> CommandResponse:
    status = await client.async_getJobStatus(jobId=jobId)
    statusName = _statusName(status.status)
    return CommandResponse(
        command="jobs status",
        success=True,
        message=f"Job status: {statusName}",
        data={
            "jobId": status.jobId,
            "status": statusName,
            "message": status.message,
            "updatedAt": status.updatedAt or "",
        },
    )


def runJobStatus(args: argparse.Namespace, runtimeConfig: RuntimeConfig):
    jobId = _parseJobId(args.job_id)
    return runClusterApiCommand(
        runtimeConfig,
        lambda client: _async_statusJob(client, jobId=jobId),
        timeoutSeconds=_requestTimeoutSeconds(args),
    )


def addStatusParser(jobCommands: argparse._SubParsersAction) -> None:
    statusParser = jobCommands.add_parser("status", help="Get job status")
    statusParser.add_argument("--job-id", required=True)
    addRequestTimeoutArgument(statusParser)
    statusParser.set_defaults(runCommand=runJobStatus, commandPath="jobs status")
