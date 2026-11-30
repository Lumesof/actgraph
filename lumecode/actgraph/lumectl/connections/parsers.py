"""`lumectl connections`: the argument parsers and their handlers.

Each handler takes only the parsed arguments (`cli_root._runParsedCommand`
passes nothing else to a one-parameter handler) and builds the process's
`ConnectionsIo` when it runs, never when the parser is built, so `--help`
reads nothing.
"""

from __future__ import annotations

import argparse
import os

from lumecode.actgraph.lumectl.auth.caller_tokens import identityTokenUrlFor
from lumecode.actgraph.lumectl.connections.client import PURPOSE_PLATFORM, PURPOSE_WORKLOAD
from lumecode.actgraph.lumectl.connections.commands import (
    ConnectionsIo,
    runCreate,
    runDelete,
    runDescribe,
    runList,
    runSetupScript,
    runValidate,
)
from lumecode.actgraph.lumectl.connections.setup import runSetup
from lumecode.actgraph.lumectl.core.environments import resolveDevDomain
from lumecode.actgraph.lumectl.core.types import CommandResponse

__all__ = ["addConnectionsParsers"]


def _io(args: argparse.Namespace) -> ConnectionsIo:
    # The current dev domain (`--dev-domain`, else the environment) picks whose
    # account the commands take their caller token from; `--access-token-file`
    # stands in for it.
    return ConnectionsIo.fromProcess(
        userAgent=args.userAgent,
        devDomain=resolveDevDomain(args, os.environ),
        accessTokenFile=getattr(args, "access_token_file", None),
        externalTokenFile=getattr(args, "external_token", None),
        workloadIdentity=getattr(args, "workload_identity_selector", None),
        identityTokenUrl=identityTokenUrlFor(args),
    )

# `--purpose`'s choices and the gateway's names for them
# (`LUMECTL_DESIGN.md`, `### Connections`, "Purpose").
_PURPOSES = {"platform": PURPOSE_PLATFORM, "workload": PURPOSE_WORKLOAD}
_PURPOSE_HELP = (
    "What the connection is for, fixed for its life: platform, Lumesof manages clusters in the "
    "project; workload, your workloads reach your cloud (a project may hold many workload connections)"
)


def _addPurposeArgument(parser: argparse.ArgumentParser, *, required: bool, helpText: str) -> None:
    parser.add_argument("--purpose", choices=sorted(_PURPOSES), required=required, default=None, help=helpText)


def _gatewayPurpose(args: argparse.Namespace) -> str | None:
    return None if args.purpose is None else _PURPOSES[args.purpose]


# `lumectl connections --help`: the guided setup as a short how-to
# (`LUMECTL_DESIGN.md`, `### Connections`, the `setup` bullet).
_HOW_TO = """\
Manage your organization's Cloud Connections.

Set up a connection for a GCP project:
  1. Sign in to Lumesof:
       lumectl auth login --email <you>
  2. Sign in to gcloud as a principal with IAM and Service Usage admin on the project:
       gcloud auth login
  3. Start the guided setup. It creates the connection (or resumes one of that name),
     saves its setup script as ./lumesof-setup-<connection-id>.sh and says how to run it:
       lumectl connections setup <name> --gcp-project <project-id> --purpose platform|workload
  4. Run the script it saved:
       bash ./lumesof-setup-<connection-id>.sh
  5. Paste the last line the script prints (LUMESOF-SETUP-...) at the prompt.
     lumectl validates with it and says what to do next.

To let lumectl run the script for you, after showing what it will change:
  lumectl connections setup <name> --gcp-project <project-id> --purpose platform|workload --run
"""


def addConnectionsParsers(subparsers: argparse._SubParsersAction, *, userAgent: str) -> None:
    """Every request and the token exchange send `userAgent`."""
    connectionsParser = subparsers.add_parser(
        "connections",
        help="Manage your organization's Cloud Connections",
        description=_HOW_TO,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    commands = connectionsParser.add_subparsers(dest="connections_command", required=True)

    listParser = commands.add_parser("list", help="List the organization's Cloud Connections")
    _addPurposeArgument(listParser, required=False, helpText="List only the connections with this purpose")
    listParser.set_defaults(runCommand=_runListCommand, commandPath="connections list", userAgent=userAgent)

    describeParser = commands.add_parser("describe", help="Show one connection and its latest validation")
    describeParser.add_argument("name", help="The connection's display name")
    describeParser.set_defaults(
        runCommand=_runDescribeCommand, commandPath="connections describe", userAgent=userAgent
    )

    createParser = commands.add_parser("create", help="Register a new connection for a GCP project")
    createParser.add_argument("name", help="The connection's display name, unique in the organization")
    createParser.add_argument("--gcp-project", required=True, help="The GCP project id to connect")
    _addPurposeArgument(createParser, required=True, helpText=_PURPOSE_HELP)
    createParser.add_argument(
        "--region",
        action="append",
        default=None,
        help="A region the connection may use; repeat for more",
    )
    createParser.set_defaults(runCommand=_runCreateCommand, commandPath="connections create", userAgent=userAgent)

    setupScriptParser = commands.add_parser(
        "setup-script",
        help="Save the connection's setup script to a file, without running it",
    )
    setupScriptParser.add_argument("name", help="The connection's display name")
    setupScriptParser.add_argument(
        "-o",
        dest="output_path",
        metavar="PATH",
        default=None,
        help="Where to save the script (default ./lumesof-setup-<connection-id>.sh)",
    )
    setupScriptParser.set_defaults(
        runCommand=_runSetupScriptCommand, commandPath="connections setup-script", userAgent=userAgent
    )

    validateParser = commands.add_parser(
        "validate",
        help="Ask Lumesof to check the connection and move it to ACTIVE",
    )
    validateParser.add_argument("name", help="The connection's display name")
    validateParser.add_argument(
        "--setup-code",
        default=None,
        help="The LUMESOF-SETUP-... line the setup script printed last",
    )
    validateParser.set_defaults(
        runCommand=_runValidateCommand, commandPath="connections validate", userAgent=userAgent
    )

    deleteParser = commands.add_parser("delete", help="Delete a connection the organization no longer needs")
    deleteParser.add_argument("name", help="The connection's display name")
    deleteParser.add_argument("--yes", action="store_true", help="Do not ask for confirmation")
    deleteParser.set_defaults(runCommand=_runDeleteCommand, commandPath="connections delete", userAgent=userAgent)

    setupParser = commands.add_parser(
        "setup",
        help="Create or resume a connection, save its setup script, and validate with the line it prints",
    )
    setupParser.add_argument("name", help="The connection's display name")
    setupParser.add_argument("--gcp-project", required=True, help="The GCP project id to connect")
    _addPurposeArgument(
        setupParser,
        required=True,
        helpText=f"{_PURPOSE_HELP}; a resumed connection must already have it",
    )
    setupParser.add_argument(
        "--region",
        action="append",
        default=None,
        help="A region a new connection may use; repeat for more (ignored when resuming)",
    )
    setupParser.add_argument(
        "-o",
        dest="output_path",
        metavar="PATH",
        default=None,
        help="Where to save the script (default ./lumesof-setup-<connection-id>.sh)",
    )
    setupParser.add_argument(
        "--run",
        action="store_true",
        help="Run the script with bash after showing what it will change",
    )
    setupParser.add_argument("--yes", action="store_true", help="With --run, do not ask for confirmation")
    setupParser.set_defaults(runCommand=_runSetupCommand, commandPath="connections setup", userAgent=userAgent)


def _runListCommand(args: argparse.Namespace) -> CommandResponse:
    return runList(io=_io(args), purpose=_gatewayPurpose(args))


def _runDescribeCommand(args: argparse.Namespace) -> CommandResponse:
    return runDescribe(name=args.name, io=_io(args))


def _runCreateCommand(args: argparse.Namespace) -> CommandResponse:
    return runCreate(
        name=args.name,
        gcpProject=args.gcp_project,
        purpose=_PURPOSES[args.purpose],
        regions=args.region or [],
        io=_io(args),
    )


def _runSetupScriptCommand(args: argparse.Namespace) -> CommandResponse:
    return runSetupScript(
        name=args.name,
        outputPath=args.output_path,
        io=_io(args),
    )


def _runValidateCommand(args: argparse.Namespace) -> CommandResponse:
    return runValidate(
        name=args.name,
        setupCode=args.setup_code,
        io=_io(args),
    )


def _runDeleteCommand(args: argparse.Namespace) -> CommandResponse:
    return runDelete(name=args.name, yes=args.yes, io=_io(args))


def _runSetupCommand(args: argparse.Namespace) -> CommandResponse:
    return runSetup(
        name=args.name,
        gcpProject=args.gcp_project,
        purpose=_PURPOSES[args.purpose],
        regions=args.region or [],
        outputPath=args.output_path,
        run=args.run,
        yes=args.yes,
        io=_io(args),
    )
