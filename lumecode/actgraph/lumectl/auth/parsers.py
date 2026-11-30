from __future__ import annotations

import argparse
import os
from pathlib import Path
import time

from lumecode.actgraph.lumectl.auth.login import (
    LoginIo,
    runListSessions,
    runLogin,
    runPrintSession,
)
from lumecode.actgraph.lumectl.auth.caller_token_source import resolveWorkloadIdentity
from lumecode.actgraph.lumectl.auth.workload_login import runCredFileLogin
from lumecode.actgraph.lumectl.core.environments import authUrl as authUrlFor
from lumecode.actgraph.lumectl.core.environments import resolveDevDomain
from lumecode.actgraph.lumectl.core.errors import ErrorType, makeError
from lumecode.actgraph.lumectl.core.types import CommandResponse, RawOutput


def addAuthParsers(subparsers: argparse._SubParsersAction, *, userAgent: str) -> None:
    """`auth login` sends `userAgent` on `/cli/exchange`."""
    authParser = subparsers.add_parser("auth", help="Sign in to Lumesof")
    authCommands = authParser.add_subparsers(dest="auth_command", required=True)

    loginParser = authCommands.add_parser(
        "login",
        help="Sign in through the browser and store the session, or as a workload with --cred-file",
    )
    identity = loginParser.add_mutually_exclusive_group(required=True)
    identity.add_argument("--email", default=None, help="The account's email address")
    identity.add_argument(
        "--cred-file",
        default=None,
        help=(
            "Sign in as a workload, with no browser: an external-account configuration "
            "(type external_account) or a workload identity key file "
            "(type lumesof_workload_identity_key, from `lumectl iam workload-identities keys create`)"
        ),
    )
    loginParser.add_argument(
        "--workload-identity",
        dest="workload_identity_selector",
        default=argparse.SUPPRESS,
        help=(
            "With --cred-file: the target workload identity's UUID (bare or service:<uuid>), filling "
            "an external_account file's missing workload_identity. The same as the global flag."
        ),
    )
    loginParser.add_argument(
        "--auth-url",
        default=None,
        help="Auth API Server origin (default https://auth.api.<dev domain>)",
    )
    loginParser.add_argument(
        "--app-url",
        default=None,
        help=(
            "Web app origin the browser is sent to after a loopback sign-in "
            "(default: the auth URL with its leading 'auth.api.' replaced by 'app.'). "
            "The browser starts sign-in at this app's /cli/signin, which hands off "
            "to that app's own Auth API Server; it must be the same environment as "
            "--auth-url, or the code exchange fails with code_invalid."
        ),
    )
    loginParser.add_argument(
        "--no-browser",
        action="store_true",
        help="Do not open a browser here; print a link to open anywhere and paste the code back",
    )
    loginParser.set_defaults(
        runCommand=_runLoginCommand,
        commandPath="auth login",
        userAgent=userAgent,
    )

    printParser = authCommands.add_parser(
        "print-session",
        help="Print the stored session cookie as NAME=value",
    )
    printParser.add_argument(
        "--auth-url",
        default=None,
        help="Auth API Server origin the session must belong to (default https://auth.api.<dev domain>)",
    )
    printParser.set_defaults(
        runCommand=_runPrintSessionCommand,
        commandPath="auth print-session",
    )

    listParser = authCommands.add_parser(
        "list",
        help="List every stored sign-in, which is active per dev domain, and which has expired",
    )
    listParser.set_defaults(
        runCommand=_runListCommand,
        commandPath="auth list",
    )


def _authUrlOrDefault(args: argparse.Namespace, devDomain: str) -> str:
    # `--auth-url` overrides the dev domain's Auth API Server.
    return args.auth_url if args.auth_url is not None else authUrlFor(devDomain)


def _runLoginCommand(args: argparse.Namespace) -> CommandResponse:
    devDomain = resolveDevDomain(args, os.environ)
    if args.cred_file is not None:
        browserFlags = [
            flag
            for flag, value in (
                ("--auth-url", args.auth_url),
                ("--app-url", args.app_url),
                ("--no-browser", args.no_browser or None),
            )
            if value is not None
        ]
        if browserFlags:
            raise makeError(
                ErrorType.validation,
                f"{', '.join(browserFlags)} applies to a browser sign-in (--email), not to --cred-file.",
            )
        return runCredFileLogin(
            credFile=args.cred_file,
            devDomain=devDomain,
            environ=os.environ,
            userAgent=args.userAgent,
            workingDirectory=Path.cwd(),
            workloadIdentity=resolveWorkloadIdentity(getattr(args, "workload_identity_selector", None), os.environ),
        )
    if getattr(args, "workload_identity_selector", None):
        raise makeError(ErrorType.validation, "--workload-identity applies to --cred-file, not to a browser sign-in.")
    return runLogin(
        email=args.email,
        authUrl=_authUrlOrDefault(args, devDomain),
        appUrl=args.app_url,
        noBrowser=args.no_browser,
        devDomain=devDomain,
        io=LoginIo.fromProcess(userAgent=args.userAgent),
    )


def _runPrintSessionCommand(args: argparse.Namespace) -> RawOutput:
    devDomain = resolveDevDomain(args, os.environ)
    return runPrintSession(
        authUrl=_authUrlOrDefault(args, devDomain),
        environ=os.environ,
        nowUnix=time.time(),
        devDomain=devDomain,
    )


def _runListCommand(args: argparse.Namespace) -> CommandResponse:
    return runListSessions(
        environ=os.environ,
        nowUnix=time.time(),
        currentDevDomain=resolveDevDomain(args, os.environ),
    )
