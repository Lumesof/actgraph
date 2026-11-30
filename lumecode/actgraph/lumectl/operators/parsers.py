"""`lumectl operators`: the argument parsers and their handlers.

Each handler takes only the parsed arguments (`cli_root._runParsedCommand`
passes nothing else to a one-parameter handler) and builds the process's
`OperatorsIo` when it runs, never when the parser is built, so `--help` reads
nothing. No dest repeats a global one (`--cluster-id`, `--namespace`,
`--target`, `--output`, ...): `-o` has no long form, because `--output` is the
global output mode, and its dest is `output_path`, as in `connections
setup-script`.
"""

from __future__ import annotations

import argparse
import os

from lumecode.actgraph.lumectl.core.environments import resolveDevDomain
from lumecode.actgraph.lumectl.core.types import CommandResponse
from lumecode.actgraph.lumectl.operators.commands import (
    OperatorsIo,
    runDeleteVersion,
    runDescribe,
    runList,
    runPull,
    runPush,
    runUntag,
)

__all__ = ["addOperatorsParsers"]


def _io(args: argparse.Namespace) -> OperatorsIo:
    # The current dev domain (`--dev-domain`, else the environment) picks whose
    # stored session the commands exchange for a user token.
    return OperatorsIo.fromProcess(
        userAgent=args.userAgent,
        devDomain=resolveDevDomain(args, os.environ),
    )

_DESCRIPTION = """\
Push, list, describe, pull, untag and delete versions of operators in your
organization's LORe registries.

An operator can be any file, stored as an OCI artifact, or an OCI image layout
directory (as Bazel's oci_image writes it), in its registry's repository
<registry>/operators/<name>. pull writes a file back as the file, and an image
as an OCI image layout directory, or with --docker loads it into Docker.
untag removes a tag; delete-version deletes a version no tag names, and the
operator stays listed.
Sign in first:
  lumectl auth login --auth-url https://auth.api.lumesof-staging.dev --email <you>
"""

_REGISTRY_HELP = "The registry's name"


def addOperatorsParsers(subparsers: argparse._SubParsersAction, *, userAgent: str) -> None:
    """Every request and the token exchange send `userAgent`."""
    operatorsParser = subparsers.add_parser(
        "operators",
        help="Push, list, describe, pull, untag and delete versions of operators in LORe registries",
        description=_DESCRIPTION,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    commands = operatorsParser.add_subparsers(dest="operators_command", required=True)

    pushParser = commands.add_parser("push", help="Push a file as an operator")
    pushParser.add_argument(
        "operator_file", metavar="file", help="The file to push, or an OCI image layout directory"
    )
    pushParser.add_argument(
        "--registry", dest="registry_name", required=True, metavar="REGISTRY", help=_REGISTRY_HELP
    )
    pushParser.add_argument(
        "--name",
        dest="operator_name",
        default=None,
        metavar="NAME",
        help="The operator's name (default: the file's base name lower-cased, every character outside "
        "[a-z0-9._-] made '-', every run of two or more of '.', '_' and '-' made one '-', and those "
        "separators stripped from both ends)",
    )
    pushParser.add_argument(
        "--tag",
        dest="operator_tag",
        default=None,
        metavar="TAG",
        help="Tag this version (default: none; pull it by the digest printed)",
    )
    pushParser.set_defaults(runCommand=_runPushCommand, commandPath="operators push", userAgent=userAgent)

    listParser = commands.add_parser("list", help="List the operators in a registry")
    listParser.add_argument(
        "--registry", dest="registry_name", required=True, metavar="REGISTRY", help=_REGISTRY_HELP
    )
    listParser.set_defaults(runCommand=_runListCommand, commandPath="operators list", userAgent=userAgent)

    describeParser = commands.add_parser("describe", help="Show an operator and its versions")
    describeParser.add_argument(
        "operator_reference", metavar="registry/name", help="The registry and the operator's name"
    )
    describeParser.set_defaults(
        runCommand=_runDescribeCommand, commandPath="operators describe", userAgent=userAgent
    )

    pullParser = commands.add_parser("pull", help="Download one version of an operator")
    pullParser.add_argument(
        "operator_reference",
        metavar="reference",
        help="registry/name:tag or registry/name@sha256:<digest>",
    )
    destination = pullParser.add_mutually_exclusive_group()
    destination.add_argument(
        "-o",
        dest="output_path",
        metavar="PATH",
        default=None,
        help="Where to write the file, or an image's OCI layout directory, replacing a file or an image layout "
        "there (default ./<name>, never replaced)",
    )
    destination.add_argument(
        "--docker",
        dest="load_into_docker",
        action="store_true",
        help="For an image: load it into the local Docker daemon as <LORe host>/<registry>/operators/<name>:<tag> "
        "instead of writing a layout directory",
    )
    pullParser.set_defaults(runCommand=_runPullCommand, commandPath="operators pull", userAgent=userAgent)

    untagParser = commands.add_parser("untag", help="Remove a tag from an operator")
    untagParser.add_argument(
        "operator_reference", metavar="registry/name", help="The registry and the operator's name"
    )
    untagParser.add_argument(
        "--tag", dest="operator_tag", required=True, metavar="TAG", help="The tag to remove; the version it names stays"
    )
    untagParser.set_defaults(runCommand=_runUntagCommand, commandPath="operators untag", userAgent=userAgent)

    deleteParser = commands.add_parser("delete-version", help="Delete one untagged version of an operator")
    deleteParser.add_argument(
        "operator_reference", metavar="registry/name", help="The registry and the operator's name"
    )
    deleteParser.add_argument(
        "--digest",
        dest="operator_digest",
        required=True,
        metavar="DIGEST",
        help="The version's manifest digest (sha256:<hex>); untag it first",
    )
    deleteParser.set_defaults(
        runCommand=_runDeleteVersionCommand, commandPath="operators delete-version", userAgent=userAgent
    )


def _runPushCommand(args: argparse.Namespace) -> CommandResponse:
    return runPush(
        file=args.operator_file,
        registry=args.registry_name,
        name=args.operator_name,
        tag=args.operator_tag,
        io=_io(args),
    )


def _runListCommand(args: argparse.Namespace) -> CommandResponse:
    return runList(registry=args.registry_name, io=_io(args))


def _runDescribeCommand(args: argparse.Namespace) -> CommandResponse:
    return runDescribe(reference=args.operator_reference, io=_io(args))


def _runPullCommand(args: argparse.Namespace) -> CommandResponse:
    return runPull(
        reference=args.operator_reference,
        outputPath=args.output_path,
        docker=args.load_into_docker,
        io=_io(args),
    )


def _runUntagCommand(args: argparse.Namespace) -> CommandResponse:
    return runUntag(reference=args.operator_reference, tag=args.operator_tag, io=_io(args))


def _runDeleteVersionCommand(args: argparse.Namespace) -> CommandResponse:
    return runDeleteVersion(reference=args.operator_reference, digest=args.operator_digest, io=_io(args))
