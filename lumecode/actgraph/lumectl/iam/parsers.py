"""`lumectl iam`: the parsers of `iam/commands.py`."""

from __future__ import annotations

import argparse

from lumecode.actgraph.lumectl.core.types import CommandResponse
from lumecode.actgraph.lumectl.iam.commands import (
    MAX_KEY_LIFETIME_DAYS,
    IamIo,
    runGrantsCreate,
    runGrantsDelete,
    runGrantsDescribe,
    runGrantsList,
    runIdentitiesCreate,
    runIdentitiesDelete,
    runIdentitiesDescribe,
    runIdentitiesList,
    runKeysCreate,
    runKeysDelete,
    runKeysList,
)

__all__ = ["addIamParsers"]

_KEYS_HELP = """\
Manage a workload identity's keys.

Prefer federation: a platform that can present an OIDC token (GitHub Actions,
GitLab, a cloud provider's workload identity, a GCE VM) should use a federation
grant (`lumectl iam federation-grants create`) and sign in with
`lumectl auth login --cred-file` and an external_account file. Nothing long-lived
is then stored anywhere. A key is a private key on disk for up to 180 days: use
one only where federation is not possible.

`keys create` generates the key pair on this machine, registers the public half,
and writes the key file (mode 0600) that `lumectl auth login --cred-file` reads;
the private key never leaves this machine.
"""


def addIamParsers(subparsers: argparse._SubParsersAction, *, userAgent: str) -> None:
    """Every request and the user-token exchange send `userAgent`."""
    iamParser = subparsers.add_parser("iam", help="Manage workload identities, their keys and federation grants")
    groups = iamParser.add_subparsers(dest="iam_group", required=True)

    identities = groups.add_parser("workload-identities", help="Manage the organization's workload identities")
    identityCommands = identities.add_subparsers(dest="identities_command", required=True)

    create = identityCommands.add_parser("create", help="Create a workload identity")
    create.add_argument("name", help="The workload identity's name")
    create.set_defaults(runCommand=_identitiesCreate, commandPath="iam workload-identities create", userAgent=userAgent)

    listing = identityCommands.add_parser("list", help="List the workload identities")
    listing.add_argument("--include-deleted", action="store_true", help="Also list deleted identities")
    listing.set_defaults(runCommand=_identitiesList, commandPath="iam workload-identities list", userAgent=userAgent)

    describe = identityCommands.add_parser("describe", help="Show one workload identity")
    describe.add_argument("name", help="The workload identity's name")
    describe.set_defaults(runCommand=_identitiesDescribe, commandPath="iam workload-identities describe", userAgent=userAgent)

    delete = identityCommands.add_parser("delete", help="Delete a workload identity, revoking its keys")
    delete.add_argument("name", help="The workload identity's name")
    delete.add_argument("--yes", action="store_true", help="Do not ask for confirmation")
    delete.set_defaults(runCommand=_identitiesDelete, commandPath="iam workload-identities delete", userAgent=userAgent)

    keys = identityCommands.add_parser(
        "keys",
        help="Manage a workload identity's keys (prefer federation grants)",
        description=_KEYS_HELP,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    keyCommands = keys.add_subparsers(dest="keys_command", required=True)

    keyCreate = keyCommands.add_parser(
        "create",
        help="Generate a key here, register it, and write its key file",
        description=_KEYS_HELP,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    keyCreate.add_argument("workload_identity", help="The workload identity's name")
    keyCreate.add_argument("--key-file", required=True, help="Where to write the key file (mode 0600)")
    keyCreate.add_argument(
        "--lifetime-days",
        type=int,
        default=MAX_KEY_LIFETIME_DAYS,
        help=f"The key's lifetime in days, 1 to {MAX_KEY_LIFETIME_DAYS} (default {MAX_KEY_LIFETIME_DAYS})",
    )
    keyCreate.add_argument("--force", action="store_true", help="Replace an existing --key-file")
    keyCreate.set_defaults(runCommand=_keysCreate, commandPath="iam workload-identities keys create", userAgent=userAgent)

    keyList = keyCommands.add_parser("list", help="List a workload identity's keys and their states")
    keyList.add_argument("workload_identity", help="The workload identity's name")
    keyList.set_defaults(runCommand=_keysList, commandPath="iam workload-identities keys list", userAgent=userAgent)

    keyDelete = keyCommands.add_parser("delete", help="Delete (revoke) a key")
    keyDelete.add_argument("workload_identity", help="The workload identity's name")
    keyDelete.add_argument("key_id", help="The key's id, as `keys list` shows it")
    keyDelete.add_argument("--yes", action="store_true", help="Do not ask for confirmation")
    keyDelete.set_defaults(runCommand=_keysDelete, commandPath="iam workload-identities keys delete", userAgent=userAgent)

    grants = groups.add_parser(
        "federation-grants",
        help="Manage federation grants: one external (issuer, subject) acting as a workload identity",
    )
    grantCommands = grants.add_subparsers(dest="grants_command", required=True)

    grantCreate = grantCommands.add_parser("create", help="Create a federation grant")
    grantCreate.add_argument(
        "--workload-identity", required=True, help="The workload identity's name (or its service: principal)"
    )
    grantCreate.add_argument("--issuer", required=True, help="The external OIDC issuer URL")
    grantCreate.add_argument("--subject", required=True, help="The external token's sub")
    grantCreate.add_argument("--description", default=None, help="A description")
    grantCreate.set_defaults(runCommand=_grantsCreate, commandPath="iam federation-grants create", userAgent=userAgent)

    grantList = grantCommands.add_parser("list", help="List the organization's federation grants")
    grantList.set_defaults(runCommand=_grantsList, commandPath="iam federation-grants list", userAgent=userAgent)

    grantDescribe = grantCommands.add_parser("describe", help="Show one federation grant")
    grantDescribe.add_argument("grant_id", help="The grant's id")
    grantDescribe.set_defaults(runCommand=_grantsDescribe, commandPath="iam federation-grants describe", userAgent=userAgent)

    grantDelete = grantCommands.add_parser("delete", help="Delete a federation grant")
    grantDelete.add_argument("grant_id", help="The grant's id")
    grantDelete.add_argument("--yes", action="store_true", help="Do not ask for confirmation")
    grantDelete.set_defaults(runCommand=_grantsDelete, commandPath="iam federation-grants delete", userAgent=userAgent)


def _identitiesCreate(args: argparse.Namespace) -> CommandResponse:
    return runIdentitiesCreate(name=args.name, io=IamIo.fromArgs(args))


def _identitiesList(args: argparse.Namespace) -> CommandResponse:
    return runIdentitiesList(includeDeleted=args.include_deleted, io=IamIo.fromArgs(args))


def _identitiesDescribe(args: argparse.Namespace) -> CommandResponse:
    return runIdentitiesDescribe(name=args.name, io=IamIo.fromArgs(args))


def _identitiesDelete(args: argparse.Namespace) -> CommandResponse:
    return runIdentitiesDelete(name=args.name, yes=args.yes, io=IamIo.fromArgs(args))


def _keysCreate(args: argparse.Namespace) -> CommandResponse:
    return runKeysCreate(
        workloadIdentity=args.workload_identity,
        keyFile=args.key_file,
        lifetimeDays=args.lifetime_days,
        force=args.force,
        io=IamIo.fromArgs(args),
    )


def _keysList(args: argparse.Namespace) -> CommandResponse:
    return runKeysList(workloadIdentity=args.workload_identity, io=IamIo.fromArgs(args))


def _keysDelete(args: argparse.Namespace) -> CommandResponse:
    return runKeysDelete(workloadIdentity=args.workload_identity, keyId=args.key_id, yes=args.yes, io=IamIo.fromArgs(args))


def _grantsCreate(args: argparse.Namespace) -> CommandResponse:
    return runGrantsCreate(
        workloadIdentity=args.workload_identity,
        issuer=args.issuer,
        subject=args.subject,
        description=args.description,
        io=IamIo.fromArgs(args),
    )


def _grantsList(args: argparse.Namespace) -> CommandResponse:
    return runGrantsList(io=IamIo.fromArgs(args))


def _grantsDescribe(args: argparse.Namespace) -> CommandResponse:
    return runGrantsDescribe(grantId=args.grant_id, io=IamIo.fromArgs(args))


def _grantsDelete(args: argparse.Namespace) -> CommandResponse:
    return runGrantsDelete(grantId=args.grant_id, yes=args.yes, io=IamIo.fromArgs(args))
