from __future__ import annotations

import argparse
from typing import TYPE_CHECKING

from lumecode.actgraph.lumectl.core.cluster_api_client import (
    async_sendMutatingRequest,
    runClusterApiCommand,
)
from lumecode.actgraph.lumectl.core.types import CommandResponse, RuntimeConfig
from lumecode.actgraph.lumectl.jobs.shared import (
    _parseJobId,
    _requestTimeoutSeconds,
    addRequestTimeoutArgument,
)

if TYPE_CHECKING:
    from lumesof.actgraph import Client


async def _async_deleteJob(client: "Client", *, jobId: str) -> CommandResponse:
    """Delete a terminal job and its resources (`POST /v1/jobs/{job_id}:delete`)."""
    deleted = await async_sendMutatingRequest(client.async_deleteJob(jobId=jobId))
    return CommandResponse(
        command="jobs delete",
        success=True,
        message=f"Job deleted: {deleted.jobId}",
        data={"jobId": deleted.jobId},
    )


def runJobDelete(args: argparse.Namespace, runtimeConfig: RuntimeConfig):
    jobId = _parseJobId(args.job_id)
    return runClusterApiCommand(
        runtimeConfig,
        lambda client: _async_deleteJob(client, jobId=jobId),
        timeoutSeconds=_requestTimeoutSeconds(args),
    )


def addDeleteParser(jobCommands: argparse._SubParsersAction) -> None:
    deleteParser = jobCommands.add_parser("delete", help="Delete a terminal job")
    deleteParser.add_argument("--job-id", required=True)
    addRequestTimeoutArgument(deleteParser)
    deleteParser.set_defaults(runCommand=runJobDelete, commandPath="jobs delete")
