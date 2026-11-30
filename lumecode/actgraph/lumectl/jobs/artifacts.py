"""`lumectl jobs list-artifacts`, `describe-artifact`, `untag` and `delete-version`: the job repositories in LORe.

`LUMECTL_DESIGN.md`, "Jobs": the job repositories `jobs push` writes, over
LORe's job management endpoints (LORE_API_DESIGN.md, "Job Endpoints"), through
`LoreClient` (`lore/client.py`), whose error table they follow.

Addressed by `--lore-instance` like `jobs push` and `jobs pull`, and, like them,
reaching LORe only: no cluster flag, and a `--cluster-id` is refused. Where LORe
is: `jobs push`'s resolution (`resolveLoreUrl`), and the resolved URL is the
client's origin, so one `LoreClient` cannot use (a URL with a path) is `11`
before any request.

Every name, tag and digest is checked locally first (`lore/names.py`), each
failure `10` before a token is minted or LORe is asked. Then the signed-in
user's stored session (`UserTokenSource`; none is `15`), then the client, then
the request, which carries the user token as `ServiceClient` sends it and is
retried once with a refreshed token on `401 user_token_expired`.

Strings LORe controls pass through `printable` in the text `message`; the JSON
`data` keeps them raw.
"""

from __future__ import annotations

import argparse
import os
from typing import Any

from lumecode.actgraph.lumectl.auth.user_token_source import UserTokenSource
from lumecode.actgraph.lumectl.core.environments import resolveDevDomain
from lumecode.actgraph.lumectl.core.errors import ErrorType, makeError
from lumecode.actgraph.lumectl.core.types import CommandResponse
from lumecode.actgraph.lumectl.core.user_agent import lumectlUserAgent
from lumecode.actgraph.lumectl.jobs.push import addLoreUrlArgument, resolveLoreUrl
from lumecode.actgraph.lumectl.lore.client import LoreClient, LoreJob, LoreJobDetail, LoreJobVersion
from lumecode.actgraph.lumectl.lore.names import digestRef, jobName, registryName, tagName
from lumecode.actgraph.lumectl.operators.commands import _table, _timestamp
from lumecode.actgraph.lumectl.services.commands import printable

__all__ = [
    "addArtifactParsers",
    "jobDescribeData",
    "runDeleteVersion",
    "runDescribeArtifact",
    "runListArtifacts",
    "runUntag",
]


def runListArtifacts(args: argparse.Namespace) -> CommandResponse:
    """The instance's job repositories, by name."""
    instance = _instance(args, "jobs list-artifacts")
    lore = _openLore(args)
    jobs = sorted(lore.listJobs(instance), key=lambda job: (job.name, job.id))
    data = {"jobs": [_jobData(job) for job in jobs]}
    if not jobs:
        message = f"No jobs in LORe instance {instance}."
    else:
        rows = [("NAME", "ID", "CREATED", "UPDATED")]
        rows.extend(
            (printable(job.name), printable(job.id), _timestamp(job.createdAtUnix), _timestamp(job.updatedAtUnix))
            for job in jobs
        )
        count = len(jobs)
        message = "\n".join([f"{count} job{'' if count == 1 else 's'} in LORe instance {instance}:", *_table(rows)])
    return CommandResponse(command="jobs list-artifacts", success=True, message=message, data=data)


def runDescribeArtifact(args: argparse.Namespace) -> CommandResponse:
    """The job repository and its live versions, newest first."""
    instance = _instance(args, "jobs describe-artifact")
    name = jobName(args.job_name)
    lore = _openLore(args)
    detail = lore.getJob(instance, name)
    data = jobDescribeData(detail)
    versions = data["versions"]
    lines = [
        f"Name: {printable(detail.name)}",
        f"ID: {printable(detail.id)}",
        f"LORe instance: {printable(detail.instance)}",
        f"Created: {_timestamp(detail.createdAtUnix, withUnix=True)}",
        f"Updated: {_timestamp(detail.updatedAtUnix, withUnix=True)}",
    ]
    if not versions:
        lines.append("Versions: none")
    else:
        lines.append(f"Versions: {len(versions)}")
        rows = [("DIGEST", "SIZE", "CREATED", "TAGS")]
        rows.extend(
            (
                printable(version["digest"]),
                str(version["size_bytes"]),
                _timestamp(version["created_at_unix"]),
                ", ".join(printable(tag) for tag in version["tags"]) or "none",
            )
            for version in versions
        )
        lines.extend(f"  {row}" for row in _table(rows))
    return CommandResponse(command="jobs describe-artifact", success=True, message="\n".join(lines), data=data)


def runUntag(args: argparse.Namespace) -> CommandResponse:
    """Remove a tag; the version it named stays."""
    instance = _instance(args, "jobs untag")
    name = jobName(args.job_name)
    tag = tagName(args.tag)
    lore = _openLore(args)
    removed = lore.deleteJobTag(instance, name, tag)
    return CommandResponse(
        command="jobs untag",
        success=True,
        message=f"Untagged {printable(removed)} from job {instance}/jobs/{name}.",
        data={"lore_instance": instance, "job_name": name, "tag": removed},
    )


def runDeleteVersion(args: argparse.Namespace) -> CommandResponse:
    """Delete one untagged, unreferenced version; the job stays listed."""
    instance = _instance(args, "jobs delete-version")
    name = jobName(args.job_name)
    digest = digestRef(args.digest)
    lore = _openLore(args)
    removed = lore.deleteJobVersion(instance, name, digest)
    return CommandResponse(
        command="jobs delete-version",
        success=True,
        message=f"Deleted version {printable(removed)} of job {instance}/jobs/{name}.",
        data={"lore_instance": instance, "job_name": name, "digest": removed},
    )


# -- rendering ---------------------------------------------------------------


def _jobData(job: LoreJob) -> dict[str, Any]:
    """`list-artifacts`' entry: snake_case keys, raw values."""
    return {
        "id": job.id,
        "name": job.name,
        "created_at_unix": job.createdAtUnix,
        "updated_at_unix": job.updatedAtUnix,
    }


def jobDescribeData(detail: LoreJobDetail) -> dict[str, Any]:
    """`describe-artifact`'s `data`: versions newest first (ties by digest), each version's tags sorted."""
    versions = sorted(detail.versions, key=lambda version: (-version.createdAtUnix, version.digest))
    return {
        "id": detail.id,
        "name": detail.name,
        "lore_instance": detail.instance,
        "created_at_unix": detail.createdAtUnix,
        "updated_at_unix": detail.updatedAtUnix,
        "versions": [_versionData(version) for version in versions],
    }


def _versionData(version: LoreJobVersion) -> dict[str, Any]:
    return {
        "digest": version.digest,
        "size_bytes": version.size,
        "tags": sorted(version.tags),
        "created_at_unix": version.createdAtUnix,
    }


# -- inputs and the client ---------------------------------------------------


def _instance(args: argparse.Namespace, command: str) -> str:
    """`--lore-instance`, checked; a `--cluster-id` (a root flag) is refused as `jobs push` refuses it."""
    instance = registryName(args.lore_instance, forCreate=False)
    if str(getattr(args, "cluster_id", None) or "").strip():
        raise makeError(
            ErrorType.validation,
            f"{command} reaches LORe, not a cluster: it takes no --cluster-id.",
            details={"flag": "--cluster-id"},
        )
    return instance


def _openLore(args: argparse.Namespace) -> LoreClient:
    """LORe's URL, the stored session, then the client on that URL; nothing is sent yet.

    The order `openService` keeps: the session's `15` comes before the
    client's `11` for an origin it cannot use.
    """
    url = resolveLoreUrl(args, os.environ)
    source = UserTokenSource(
        environ=os.environ,
        userAgent=lumectlUserAgent(),
        devDomain=resolveDevDomain(args, os.environ),
    )
    source.precheck()
    return LoreClient(origin=url, tokenSource=source)


# -- parsers ------------------------------------------------------------------

_INSTANCE_HELP = "The LORe instance slug the job is stored under"
_JOB_NAME_HELP = "The job repository's name: <lore-instance>/jobs/<job-name>"


def addArtifactParsers(jobCommands: argparse._SubParsersAction) -> list[argparse.ArgumentParser]:
    """The four commands; returns their parsers, which `addJobParsers` keeps out of cluster selection."""
    listParser = jobCommands.add_parser("list-artifacts", help="List the jobs stored in a LORe instance")
    listParser.add_argument("--lore-instance", required=True, help=_INSTANCE_HELP)
    addLoreUrlArgument(listParser)
    listParser.set_defaults(runCommand=runListArtifacts, commandPath="jobs list-artifacts")

    describeParser = jobCommands.add_parser(
        "describe-artifact", help="Show a job stored in LORe and its versions"
    )
    describeParser.add_argument("--lore-instance", required=True, help=_INSTANCE_HELP)
    describeParser.add_argument("--job-name", required=True, help=_JOB_NAME_HELP)
    addLoreUrlArgument(describeParser)
    describeParser.set_defaults(runCommand=runDescribeArtifact, commandPath="jobs describe-artifact")

    untagParser = jobCommands.add_parser("untag", help="Remove a tag from a job stored in LORe")
    untagParser.add_argument("--lore-instance", required=True, help=_INSTANCE_HELP)
    untagParser.add_argument("--job-name", required=True, help=_JOB_NAME_HELP)
    untagParser.add_argument("--tag", required=True, help="The tag to remove; the version it names stays")
    addLoreUrlArgument(untagParser)
    untagParser.set_defaults(runCommand=runUntag, commandPath="jobs untag")

    deleteParser = jobCommands.add_parser(
        "delete-version", help="Delete one untagged version of a job stored in LORe"
    )
    deleteParser.add_argument("--lore-instance", required=True, help=_INSTANCE_HELP)
    deleteParser.add_argument("--job-name", required=True, help=_JOB_NAME_HELP)
    deleteParser.add_argument(
        "--digest", required=True, help="The version's manifest digest (sha256:<hex>); untag it first"
    )
    addLoreUrlArgument(deleteParser)
    deleteParser.set_defaults(runCommand=runDeleteVersion, commandPath="jobs delete-version")
    return [listParser, describeParser, untagParser, deleteParser]
