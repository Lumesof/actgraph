"""`lumectl registries`: the argument parsers and their handlers.

Each handler takes only the parsed arguments (`cli_root._runParsedCommand`
passes nothing else to a one-parameter handler) and builds the process's
`RegistriesIo` when it runs, never when the parser is built, so `--help` reads
nothing. No dest repeats a global one (`--cluster-id`, `--namespace`,
`--target`, `--output`, ...): the registry is `registry_name`.
"""

from __future__ import annotations

import argparse
import os

from lumecode.actgraph.lumectl.core.environments import resolveDevDomain
from lumecode.actgraph.lumectl.core.types import CommandResponse
from lumecode.actgraph.lumectl.registries.commands import (
    RegistriesIo,
    runCreate,
    runDelete,
    runDescribe,
    runList,
)

__all__ = ["addRegistriesParsers"]


def _io(args: argparse.Namespace) -> RegistriesIo:
    # The current dev domain (`--dev-domain`, else the environment) picks whose
    # stored session the commands exchange for a user token.
    return RegistriesIo.fromProcess(
        userAgent=args.userAgent,
        devDomain=resolveDevDomain(args, os.environ),
    )

_DESCRIPTION = """\
Manage your organization's LORe registries.

A registry stores operators in its own GCS bucket, lore-<registry>, in the GCP
project of one of your organization's ACTIVE Cloud Connections. Sign in first:
  lumectl auth login --auth-url https://auth.api.lumesof-staging.dev --email <you>
"""

_REGISTRY_HELP = "The registry's name"


def addRegistriesParsers(subparsers: argparse._SubParsersAction, *, userAgent: str) -> None:
    """Every request and the token exchange send `userAgent`."""
    registriesParser = subparsers.add_parser(
        "registries",
        help="Manage your organization's LORe registries",
        description=_DESCRIPTION,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    commands = registriesParser.add_subparsers(dest="registries_command", required=True)

    listParser = commands.add_parser("list", help="List the organization's registries")
    listParser.set_defaults(runCommand=_runListCommand, commandPath="registries list", userAgent=userAgent)

    describeParser = commands.add_parser("describe", help="Show one registry in full")
    describeParser.add_argument("registry_name", metavar="registry", help=_REGISTRY_HELP)
    describeParser.set_defaults(
        runCommand=_runDescribeCommand, commandPath="registries describe", userAgent=userAgent
    )

    createParser = commands.add_parser(
        "create", help="Make a registry in the GCP project of one of the organization's ACTIVE connections"
    )
    createParser.add_argument(
        "registry_name",
        metavar="registry",
        help="The new registry's name: lower-case letters and digits, separated by '.', '_', '__' or dashes; "
        "at most 58 characters, without 'google' or 'g00gle'",
    )
    createParser.add_argument(
        "--connection",
        dest="connection",
        default=None,
        help="The Cloud Connection's display name (default: the organization's one ACTIVE connection)",
    )
    createParser.add_argument(
        "--region",
        dest="region",
        default=None,
        help="The bucket's region (default: LORe's, us-central1)",
    )
    createParser.add_argument(
        "--no-wait",
        dest="no_wait",
        action="store_true",
        help="Do not wait for a registry that is still provisioning",
    )
    createParser.set_defaults(runCommand=_runCreateCommand, commandPath="registries create", userAgent=userAgent)

    deleteParser = commands.add_parser(
        "delete", help="Delete a registry, its bucket and every operator in it"
    )
    deleteParser.add_argument("registry_name", metavar="registry", help=_REGISTRY_HELP)
    deleteParser.add_argument("--yes", dest="yes", action="store_true", help="Do not ask for confirmation")
    deleteParser.add_argument(
        "--no-wait",
        dest="no_wait",
        action="store_true",
        help="Return once LORe accepts the delete, without waiting for its sweep to remove the registry",
    )
    deleteParser.set_defaults(runCommand=_runDeleteCommand, commandPath="registries delete", userAgent=userAgent)


def _runListCommand(args: argparse.Namespace) -> CommandResponse:
    return runList(io=_io(args))


def _runDescribeCommand(args: argparse.Namespace) -> CommandResponse:
    return runDescribe(name=args.registry_name, io=_io(args))


def _runCreateCommand(args: argparse.Namespace) -> CommandResponse:
    return runCreate(
        name=args.registry_name,
        connectionName=args.connection,
        region=args.region,
        noWait=args.no_wait,
        io=_io(args),
    )


def _runDeleteCommand(args: argparse.Namespace) -> CommandResponse:
    return runDelete(
        name=args.registry_name,
        yes=args.yes,
        noWait=args.no_wait,
        io=_io(args),
    )
