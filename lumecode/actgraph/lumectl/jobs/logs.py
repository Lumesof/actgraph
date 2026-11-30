from __future__ import annotations

import argparse
from typing import TYPE_CHECKING

from lumecode.actgraph.lumectl.clusters.local import buildKubectlContext
from lumecode.actgraph.lumectl.core.cluster_api_client import runClusterApiCommand
from lumecode.actgraph.lumectl.core.types import CommandResponse, RuntimeConfig
from lumecode.actgraph.lumectl.io.k8s_ops import KubectlLogSnapshot, collectKubectlLogSnapshot
from lumecode.actgraph.lumectl.jobs.shared import (
    _buildJobLogsMessage,
    _jobLogFilterTokens,
    _jobLogSourceToResource,
    _parseJobId,
    _requestTimeoutSeconds,
    _statusName,
    addRequestTimeoutArgument,
)

if TYPE_CHECKING:
    from lumesof.actgraph import Client


def _filterSnapshotLogs(
    snapshot: KubectlLogSnapshot,
    *,
    filterTokens: list[str],
) -> KubectlLogSnapshot:
    matchingLines = [
        line
        for line in snapshot.logs.splitlines()
        if any(token in line for token in filterTokens)
    ]
    return KubectlLogSnapshot(
        component=snapshot.component,
        resourceRef=snapshot.resourceRef,
        logs="\n".join(matchingLines),
    )


async def _async_logsJob(
    client: "Client",
    *,
    jobId: str,
    tail: int | None,
    since: str | None,
    runtimeConfig: RuntimeConfig,
) -> CommandResponse:
    """kubectl snapshots of the control plane, keeping the lines about the job.

    The job (its status and app id) is read through the cluster API; the logs
    come from kubectl on the profile's kube context and namespace, as before
    the gateway, until the logs stack lands.
    """
    status = await client.async_getJobStatus(jobId=jobId)
    statusName = _statusName(status.status)
    info = await client.async_getJobInfo(jobId=jobId)
    appId = (info.appId or "").strip()

    filterTokens = _jobLogFilterTokens(jobId=jobId, appId=appId)
    context = buildKubectlContext(runtimeConfig)

    resourceMap = _jobLogSourceToResource()
    sourceSpecs = [
        ("flow-server", resourceMap["flow-server"]),
        ("executor-control", resourceMap["executor-control"]),
    ]

    snapshots: list[KubectlLogSnapshot] = []
    for component, resourceRef in sourceSpecs:
        rawSnapshot = collectKubectlLogSnapshot(
            context,
            component=component,
            resourceRef=resourceRef,
            tail=tail,
            since=since,
        )
        snapshots.append(_filterSnapshotLogs(rawSnapshot, filterTokens=filterTokens))

    return CommandResponse(
        command="jobs logs",
        success=True,
        message=_buildJobLogsMessage(jobId=jobId, statusName=statusName, snapshots=snapshots),
        data={
            "jobId": jobId,
            "status": statusName,
            "message": status.message,
            "appId": appId,
            "jobType": info.jobType,
            "sources": [
                {
                    "component": snapshot.component,
                    "resourceRef": snapshot.resourceRef,
                    "logs": snapshot.logs,
                }
                for snapshot in snapshots
            ],
        },
    )


def runJobLogs(args: argparse.Namespace, runtimeConfig: RuntimeConfig):
    jobId = _parseJobId(args.job_id)
    return runClusterApiCommand(
        runtimeConfig,
        lambda client: _async_logsJob(
            client, jobId=jobId, tail=args.tail, since=args.since, runtimeConfig=runtimeConfig
        ),
        timeoutSeconds=_requestTimeoutSeconds(args),
    )


def addLogsParser(jobCommands: argparse._SubParsersAction) -> None:
    logsParser = jobCommands.add_parser("logs", help="Collect cluster-local logs related to a job")
    logsParser.add_argument("--job-id", required=True)
    logsParser.add_argument("--tail", type=int)
    logsParser.add_argument("--since")
    addRequestTimeoutArgument(logsParser)
    logsParser.set_defaults(runCommand=runJobLogs, commandPath="jobs logs")
