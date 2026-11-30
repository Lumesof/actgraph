from __future__ import annotations

import argparse

from lumecode.actgraph.lumectl.core.cluster_resolution import (
    addClusterSelectionArguments,
    addClusterTargetArguments,
)
from lumecode.actgraph.lumectl.jobs.artifacts import addArtifactParsers
from lumecode.actgraph.lumectl.jobs.capability_token import CTS_API_URL_FLAG, addCtsApiUrlArgument
from lumecode.actgraph.lumectl.jobs.cancel import addCancelParser
from lumecode.actgraph.lumectl.jobs.delete import addDeleteParser
from lumecode.actgraph.lumectl.jobs.list import addListParser
from lumecode.actgraph.lumectl.jobs.logs import addLogsParser
from lumecode.actgraph.lumectl.jobs.pull import addPullParser
from lumecode.actgraph.lumectl.jobs.push import addPushParser
from lumecode.actgraph.lumectl.jobs.start import addStartParser
from lumecode.actgraph.lumectl.jobs.status import addStatusParser
from lumecode.actgraph.lumectl.jobs.submit import addSubmitParser
from lumecode.actgraph.lumectl.jobs.wait import addWaitParser


def addJobParsers(subparsers: argparse._SubParsersAction) -> None:
    jobParser = subparsers.add_parser("jobs", help="Job lifecycle commands")
    jobCommands = jobParser.add_subparsers(dest="job_command", required=True)

    addListParser(jobCommands)
    addSubmitParser(jobCommands)
    addStartParser(jobCommands)
    addStatusParser(jobCommands)
    addCancelParser(jobCommands)
    addDeleteParser(jobCommands)
    addLogsParser(jobCommands)
    addWaitParser(jobCommands)
    pushParser = addPushParser(jobCommands)
    pullParser = addPullParser(jobCommands)
    artifactParsers = addArtifactParsers(jobCommands)
    # Every jobs command reaches one cluster, which `--cluster` can name, or
    # `--cluster-api-url`, `--cluster-id` and `--service-identity-authority`
    # can (`jobs submit` already takes the authority). On a `lumesof` cluster
    # each mints the reusable cluster capability at the Capability Token
    # Service (`jobs/cluster_capability.py`), which `--cts-api-url` points
    # elsewhere; `jobs submit` already takes it. The exceptions are `jobs push`,
    # `jobs pull` and the LORe version commands (`list-artifacts`,
    # `describe-artifact`, `untag`, `delete-version`), which reach LORe only and
    # take none of the cluster flags.
    loreOnly = (pushParser, pullParser, *artifactParsers)
    for commandParser in jobCommands.choices.values():
        if commandParser in loreOnly:
            continue
        addClusterSelectionArguments(commandParser)
        addClusterTargetArguments(commandParser)
        if not any(CTS_API_URL_FLAG in action.option_strings for action in commandParser._actions):
            addCtsApiUrlArgument(commandParser)

