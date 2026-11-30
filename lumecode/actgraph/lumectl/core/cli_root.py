from __future__ import annotations

import argparse
import inspect
import sys

from lumecode.actgraph.lumectl.auth.caller_token_source import (
    ACCESS_TOKEN_FILE_ENV_VAR,
    ACCESS_TOKEN_FILE_FLAG,
    EXTERNAL_TOKEN_FILE_ENV_VAR,
    EXTERNAL_TOKEN_FLAG,
    WORKLOAD_IDENTITY_ENV_VAR,
    WORKLOAD_IDENTITY_FLAG,
)
from lumecode.actgraph.lumectl.auth.caller_tokens import IDENTITY_API_URL_FLAG
from lumecode.actgraph.lumectl.auth.parsers import addAuthParsers
from lumecode.actgraph.lumectl.clusters.parsers import addClustersParsers
from lumecode.actgraph.lumectl.connections.parsers import addConnectionsParsers
from lumecode.actgraph.lumectl.iam.parsers import addIamParsers
from lumecode.actgraph.lumectl.core.environments import (
    DEFAULT_DEV_DOMAIN,
    DEV_DOMAIN_ENV_VAR,
    parseDevDomain,
)
from lumecode.actgraph.lumectl.core.errors import ErrorType, ExitCode, LumeCliError, makeError
from lumecode.actgraph.lumectl.core.output import SUPPORTED_OUTPUTS, renderError, renderSuccess
from lumecode.actgraph.lumectl.core.profiles import CLUSTER_API_URL_ENV_VAR, resolveRuntimeConfig
from lumecode.actgraph.lumectl.core.types import CommandResponse, RawOutput
from lumecode.actgraph.lumectl.core.user_agent import lumectlUserAgent
from lumecode.actgraph.lumectl.core.verbosity import (
    DEFAULT_VERBOSITY,
    VERBOSITIES,
    VERBOSITY_FLAG,
    applyVerbosity,
)
from lumecode.actgraph.lumectl.core.version import VERSION
from lumecode.actgraph.lumectl.jobs.parsers import addJobParsers
from lumecode.actgraph.lumectl.operators.parsers import addOperatorsParsers
from lumecode.actgraph.lumectl.registries.parsers import addRegistriesParsers
from lumecode.actgraph.lumectl.requests.submit_sync import addSyncSubmitParser


_ANSI_RESET = "\x1b[0m"
_ANSI_YELLOW = "\x1b[33m"


class _ColoredHelpFormatter(argparse.HelpFormatter):
    def start_section(self, heading: str | None) -> None:
        if heading:
            heading = f"{_ANSI_YELLOW}{heading}{_ANSI_RESET}"
        super().start_section(heading)


def buildParser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="lumectl",
        description="Lumeflow local-first CLI",
        formatter_class=_ColoredHelpFormatter,
        # The root parser classifies every argument, the subcommand's too, so
        # with abbreviations on, a command's `--cluster` would be refused as an
        # ambiguous prefix of the global `--cluster-api-url` and `--cluster-id`.
        allow_abbrev=False,
    )
    parser.add_argument("--version", action="version", version=f"%(prog)s {VERSION}")
    parser.add_argument(
        "--dev-domain",
        default=None,
        help=(
            "The Lumesof environment's base domain, from which the Auth API Server "
            "(auth.api.<d>) and the web app (app.<d>) are derived, and under which "
            f"the signed-in account is kept. Defaults to ${DEV_DOMAIN_ENV_VAR}, else "
            f"{DEFAULT_DEV_DOMAIN}; lumesof-staging.dev for staging."
        ),
    )
    parser.add_argument(
        ACCESS_TOKEN_FILE_FLAG,
        dest="access_token_file",
        default=None,
        help=(
            "A file holding one ready caller token, a user's or a workload's, for this "
            "invocation only: it overrides the signed-in account, is never stored and is "
            f"never refreshed. Defaults to ${ACCESS_TOKEN_FILE_ENV_VAR}."
        ),
    )
    parser.add_argument(
        EXTERNAL_TOKEN_FLAG,
        dest="external_token",
        default=None,
        help=(
            "Run this invocation as a workload with an external OIDC token you already hold: `-` "
            "reads it from stdin, else a file holding it, never the token itself. Exchanged once "
            f"for the identity {WORKLOAD_IDENTITY_FLAG} names; nothing is stored and it is never "
            f"refreshed. Defaults to ${EXTERNAL_TOKEN_FILE_ENV_VAR}."
        ),
    )
    parser.add_argument(
        WORKLOAD_IDENTITY_FLAG,
        dest="workload_identity_selector",
        default=None,
        help=(
            "The target workload identity of a federated exchange, its UUID bare or as "
            f"service:<uuid>: with {EXTERNAL_TOKEN_FLAG}, or at `auth login --cred-file`. "
            f"Defaults to ${WORKLOAD_IDENTITY_ENV_VAR}."
        ),
    )
    parser.add_argument(
        IDENTITY_API_URL_FLAG,
        dest="identity_api_url",
        default=None,
        help=(
            "The identity API (oidc-api) that `iam federation-grants` and --external-token's exchange "
            "reach: https://identity.api.<dev domain> by default; an https:// origin, or http:// on loopback."
        ),
    )
    parser.add_argument("--profile", default="local", help="Profile name")
    parser.add_argument("--namespace", help="Kubernetes namespace override")
    parser.add_argument("--kube-context", help="Kubernetes context override")
    parser.add_argument(
        "--cluster-api-url",
        help=(
            "The cluster API base URL the jobs commands and requests submit-sync "
            "use: for a managed cluster the URL Cluster Manager returns "
            "(`lumectl clusters list`), the URL of a port-forward to the cluster-api Service "
            "for a local one (e.g. http://127.0.0.1:8080), or unix:///<socket> for "
            f"a gateway on this host. Defaults to ${CLUSTER_API_URL_ENV_VAR}."
        ),
    )
    # Retired: lumectl no longer dials Flow Server or Config Query. Still parsed
    # so a stale invocation is refused naming --cluster-api-url instead of
    # failing as an unknown flag.
    parser.add_argument("--target", help="Retired; use --cluster-api-url.")
    parser.add_argument("--flow-server", help="Retired; use --cluster-api-url.")
    parser.add_argument("--config-service", help="Retired; use --cluster-api-url.")
    parser.add_argument("--cluster-id", help="Cluster UUID override for job submission commands")
    parser.add_argument("--manifest-path", help="Kustomize manifest bundle path override for local cluster commands")
    parser.add_argument("--output", default="text", choices=sorted(SUPPORTED_OUTPUTS), help="Output mode")
    parser.add_argument(
        VERBOSITY_FLAG,
        default=DEFAULT_VERBOSITY,
        choices=VERBOSITIES,
        help=(
            "The log records shown on stderr, as gcloud's --verbosity: debug also shows "
            f"each HTTP request lumectl makes (default {DEFAULT_VERBOSITY})."
        ),
    )

    subparsers = parser.add_subparsers(dest="top_level_command", required=True)

    addClustersParsers(subparsers)

    requestsParser = subparsers.add_parser("requests", help="Request submission commands")
    requestsSubparsers = requestsParser.add_subparsers(dest="requests_command", required=True)
    addSyncSubmitParser(requestsSubparsers)

    addJobParsers(subparsers)
    addAuthParsers(subparsers, userAgent=lumectlUserAgent())
    addConnectionsParsers(subparsers, userAgent=lumectlUserAgent())
    addIamParsers(subparsers, userAgent=lumectlUserAgent())
    addRegistriesParsers(subparsers, userAgent=lumectlUserAgent())
    addOperatorsParsers(subparsers, userAgent=lumectlUserAgent())
    return parser


def _runParsedCommand(args: argparse.Namespace):
    handler = args.runCommand
    positionalParams = [
        parameter
        for parameter in inspect.signature(handler).parameters.values()
        if parameter.kind in (inspect.Parameter.POSITIONAL_ONLY, inspect.Parameter.POSITIONAL_OR_KEYWORD)
    ]
    if len(positionalParams) <= 1:
        return handler(args)
    return handler(args, resolveRuntimeConfig(args))


def runCli(argv: list[str] | None = None) -> int:
    parser = buildParser()
    args = parser.parse_args(argv)
    applyVerbosity(getattr(args, "verbosity", DEFAULT_VERBOSITY))

    outputMode = args.output if hasattr(args, "output") else "text"
    commandPath = getattr(args, "commandPath", "lumectl")

    try:
        if outputMode not in SUPPORTED_OUTPUTS:
            raise makeError(ErrorType.validation, f"Unsupported output mode: {outputMode}")

        # A malformed `--dev-domain` is refused on every command, not only on
        # the ones that read it, so a typo is never silently ignored. A blank
        # one is refused too (`--dev-domain "$UNSET"`): only a blank
        # $LUMESOF_DEV_DOMAIN counts as unset.
        if getattr(args, "dev_domain", None) is not None:
            parseDevDomain(args.dev_domain, source="--dev-domain")

        if not hasattr(args, "runCommand"):
            raise makeError(ErrorType.validation, "No command handler was registered for parsed command.")

        result = _runParsedCommand(args)
        if isinstance(result, CommandResponse):
            print(renderSuccess(result, output=outputMode))
            return int(ExitCode.success)
        if isinstance(result, RawOutput):
            sys.stdout.write(result.text)
            sys.stdout.flush()
            return int(ExitCode.success)

        raise LumeCliError(
            code="validation.error",
            message="Command handler returned unsupported response type.",
            exitCode=ExitCode.validationError,
            details={"type": type(result).__name__},
        )
    except LumeCliError as error:
        print(renderError(error, command=commandPath, output=outputMode), file=_errorStream(args))
        return int(error.exitCode)


def _errorStream(args: argparse.Namespace):
    """Where a command's error is rendered: stdout, unless the command says its stdout is data.

    A command whose stdout carries records a consumer parses (`requests
    submit-sync --payloads-file`) registers `errorsToStderr`, a predicate over
    its parsed arguments; when it holds, the error goes to stderr in the same
    `--output` format, so stdout stays records only.
    """
    errorsToStderr = getattr(args, "errorsToStderr", None)
    if errorsToStderr is not None and errorsToStderr(args):
        return sys.stderr
    return sys.stdout
