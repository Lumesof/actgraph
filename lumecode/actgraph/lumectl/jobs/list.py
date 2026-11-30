from __future__ import annotations

import argparse
from typing import TYPE_CHECKING

from lumecode.actgraph.lumectl.core.cluster_api_client import runClusterApiCommand
from lumecode.actgraph.lumectl.core.types import CommandResponse, RuntimeConfig
from lumecode.actgraph.lumectl.jobs.shared import (
    _buildJobListMessage,
    _buildJobPayload,
    _requestTimeoutSeconds,
    addRequestTimeoutArgument,
)

if TYPE_CHECKING:
    from lumesof.actgraph import Client


async def _async_listJobs(client: "Client", *, includeTerminal: bool) -> CommandResponse:
    listed = await client.async_listJobs(includeTerminal=includeTerminal)
    jobs = sorted((_buildJobPayload(info) for info in listed), key=lambda job: job["jobId"])
    return CommandResponse(
        command="jobs list",
        success=True,
        message=_buildJobListMessage(jobs=jobs, includeTerminal=includeTerminal),
        data={
            "jobCount": len(jobs),
            "jobs": jobs,
            "includeTerminal": includeTerminal,
            "inspectionHint": "For inspection, run lumectl jobs status --job-id <job-id>",
        },
    )


def runJobList(args: argparse.Namespace, runtimeConfig: RuntimeConfig) -> CommandResponse:
    includeTerminal = bool(getattr(args, "all", False))
    return runClusterApiCommand(
        runtimeConfig,
        lambda client: _async_listJobs(client, includeTerminal=includeTerminal),
        timeoutSeconds=_requestTimeoutSeconds(args),
    )


def addListParser(jobCommands: argparse._SubParsersAction) -> None:
    listParser = jobCommands.add_parser("list", help="List jobs")
    listParser.add_argument(
        "--all",
        action="store_true",
        help="Include terminal jobs (failed, cancelled, finished).",
    )
    addRequestTimeoutArgument(listParser)
    listParser.set_defaults(runCommand=runJobList, commandPath="jobs list")
