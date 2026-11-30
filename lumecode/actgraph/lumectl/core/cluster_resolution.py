"""The one rule that turns a cluster's name or UUID into a recorded cluster.

The jobs and requests commands take it as `--cluster <name|uuid>`; the
`clusters` commands as their `CLUSTER` positional (`CLUSTER_ARGUMENT`), and
each message names it as the command takes it.

The lumectl design's *Local state*, Resolution: a value that parses as a UUID
is matched against UUIDs only, any other value against names only, so a record
whose name happens to look like a UUID is never reached by that name.
`--provider` narrows the match; names and UUIDs are unique within a provider,
so with it at most one record can match. More than one match is refused
(exit `10`) naming each one and `--provider`; none is refused (exit `11`)
naming `lumectl clusters list`.

`resolveCluster` searches the direct records in this machine's local state
database and, when the current dev domain has a usable account (active, its
credential not expired), Cluster Manager's live list; `resolveDirectCluster`
(`clusters redeploy`) searches the direct records only. When the live list was
not searched for want of a usable account, a failed match says so and why.
`--provider lumesof` with no usable account exits `15` with the sign-in
instruction. A read never creates the database: a machine with none has no
records.
"""

from __future__ import annotations

import argparse
import os
from collections.abc import Sequence

from lumecode.actgraph.local_state.local_state import (
    DATABASE_FILE_NAME,
    PROVIDERS,
    ClusterRow,
    LocalStateBusyError,
    LocalStateError,
    LocalStateStore,
    canonicalClusterUuid,
    configDir,
)
from lumecode.actgraph.lumectl.core.cluster_manager_client import (
    PROVIDER_LUMESOF,
    ClusterManagerAccess,
    ManagedCluster,
)
from lumecode.actgraph.lumectl.core.errors import ErrorType, LumeCliError, makeError
from lumecode.actgraph.runtime.v1.flow_server.capability_token_source import (
    CAPABILITY_AUTHORITY_FAKE,
    CAPABILITY_AUTHORITY_LUMESOF,
)

CLUSTER_FLAG = "--cluster"
#: How the `clusters` commands take their cluster: a positional argument, shown
#: by this metavar (`clusters delete CLUSTER`), where the jobs and requests
#: commands take `--cluster`.
CLUSTER_ARGUMENT = "CLUSTER"
#: The parsed-arguments attribute a command whose cluster is the positional
#: sets (`clusters podhealth`), so the messages it shares with the jobs
#: commands name the cluster as it takes it (`clusterSelectorName`).
CLUSTER_SELECTOR_KEY = "cluster_selector"
PROVIDER_FLAG = "--provider"
LIST_COMMAND = "lumectl clusters list"
#: The providers `--cluster` resolves across: the direct ones and `lumesof`.
RESOLVABLE_PROVIDERS = (*PROVIDERS, PROVIDER_LUMESOF)
#: The help of the `clusters` commands' positional, beside `CLUSTER_ARGUMENT`.
CLUSTER_ARGUMENT_HELP = "The cluster, by name or UUID, as `lumectl clusters list` shows it."


def clusterSelectorName(args: argparse.Namespace) -> str:
    """How the command `args` were parsed for takes its cluster: `CLUSTER_ARGUMENT` or `CLUSTER_FLAG`."""
    return str(getattr(args, CLUSTER_SELECTOR_KEY, None) or CLUSTER_FLAG)


def clusterSelectorUsage(selectorName: str) -> str:
    """How to give a cluster the way `selectorName` takes it, for a message."""
    if selectorName == CLUSTER_FLAG:
        return f"{CLUSTER_FLAG} <name|uuid>"
    return f"the cluster's name or UUID as {selectorName}"


def clusterSelectorDetails(selectorName: str) -> dict[str, str]:
    """The error `details` naming the cluster selector: `{"flag": ...}`, or `{"argument": ...}` for a positional."""
    if selectorName == CLUSTER_FLAG:
        return {"flag": CLUSTER_FLAG}
    return {"argument": selectorName}


def addClusterSelectionArguments(parser: argparse.ArgumentParser) -> None:
    """`--cluster <name|uuid>` and `--provider` on a command that reaches a recorded cluster."""
    parser.add_argument(
        CLUSTER_FLAG,
        dest="cluster",
        default=None,
        help=(
            "The cluster, by name or UUID, as `lumectl clusters list` shows it. A direct "
            "record supplies the cluster API URL, cluster UUID, identity authority and "
            "fixed capability token; a lumesof cluster its cluster API URL and UUID, its "
            "jobs' tokens minted for the signed-in user. --cluster-api-url still overrides the URL."
        ),
    )
    parser.add_argument(
        PROVIDER_FLAG,
        dest="provider",
        default=None,
        help=(
            f"Narrows {CLUSTER_FLAG} to one provider's clusters: "
            f"{', '.join(RESOLVABLE_PROVIDERS)}."
        ),
    )


#: The flags naming a cluster without `--cluster` (the first two also the root
#: parser's).
CLUSTER_API_URL_FLAG = "--cluster-api-url"
CLUSTER_ID_FLAG = "--cluster-id"
SERVICE_IDENTITY_AUTHORITY_FLAG = "--service-identity-authority"


def addClusterTargetArguments(
    parser: argparse.ArgumentParser, *, selectorName: str = CLUSTER_FLAG
) -> None:
    """`--cluster-api-url`, `--cluster-id` and `--service-identity-authority` on a command
    that reaches one cluster's API, for a cluster named without `--cluster`
    (`selectorName`, which their help names: `CLUSTER_ARGUMENT` on `clusters podhealth`).

    The first two are also the root parser's, given before the command; here
    they may follow it too. Their argparse default is `SUPPRESS`, so a value
    given before the command is not overwritten when none follows it. The
    authority has no default, as `jobs submit`'s (`addCapabilityTokenArguments`,
    whose `set_defaults` clears its `fake`): `--cluster` beside it is refused,
    and the profile resolves an absent one to the cluster record's, else
    `fake` (`core/profiles.py`). A flag the parser already has (`jobs
    submit`'s authority) is left as it is.
    """
    present = {option for action in parser._actions for option in action.option_strings}
    if CLUSTER_API_URL_FLAG not in present:
        parser.add_argument(
            CLUSTER_API_URL_FLAG,
            dest="cluster_api_url",
            default=argparse.SUPPRESS,
            help=(
                f"The cluster API base URL, for a cluster not named with {selectorName}: "
                f"for a managed cluster, the URL Cluster Manager returns (`{LIST_COMMAND}`). "
                "As the global flag of the same name."
            ),
        )
    if CLUSTER_ID_FLAG not in present:
        parser.add_argument(
            CLUSTER_ID_FLAG,
            dest="cluster_id",
            default=argparse.SUPPRESS,
            help=(
                f"The cluster's UUID, for a cluster not named with {selectorName}; a lumesof "
                "cluster's capability is minted for it. As the global flag of the same name."
            ),
        )
    if SERVICE_IDENTITY_AUTHORITY_FLAG not in present:
        parser.add_argument(
            SERVICE_IDENTITY_AUTHORITY_FLAG,
            dest="service_identity_authority",
            default=None,
            choices=(CAPABILITY_AUTHORITY_FAKE, CAPABILITY_AUTHORITY_LUMESOF),
            help=(
                "Which identity authority the cluster was deployed with, for a cluster not "
                f"named with {selectorName} (which supplies it). 'lumesof' mints the reusable "
                "cluster capability for the signed-in user and sends it; 'fake' -- the "
                "default -- sends none."
            ),
        )


def resolveCluster(
    *,
    selector: str,
    provider: str | None,
    command: str,
    clusterManager: ClusterManagerAccess,
    selectorName: str = CLUSTER_FLAG,
) -> ClusterRow | ManagedCluster:
    """The one cluster `selector`, narrowed by `provider`, names: a direct record or a `lumesof` cluster.

    `selectorName` is how `command` takes the selector (`CLUSTER_FLAG` or
    `CLUSTER_ARGUMENT`), and how the messages name it.

    Cluster Manager's live list is searched when the current dev domain has a
    usable account and `provider` is unset or `lumesof`. With `--provider
    lumesof` and no usable account: `15` with the sign-in instruction. A live
    list that cannot be read while it is to be searched is that error (`12`,
    `15`), adding, without `--provider`, that a direct provider skips it.

    Raises:
        LumeCliError: as `resolveDirectCluster`, and as above.
    """
    selector = _requireSelector(selector, command=command, selectorName=selectorName)
    provider = _validProvider(provider, command=command, providers=RESOLVABLE_PROVIDERS)
    rows: list[ClusterRow | ManagedCluster] = []
    if provider != PROVIDER_LUMESOF:
        rows.extend(_matchingRows(selector=selector, provider=provider))
    notSearched = ""
    places = [] if provider == PROVIDER_LUMESOF else ["recorded on this machine"]
    if provider in (None, PROVIDER_LUMESOF):
        state = clusterManager.accountState()
        if state.usable:
            rows.extend(
                _matchingManaged(
                    selector=selector,
                    provider=provider,
                    clusterManager=clusterManager,
                    selectorName=selectorName,
                )
            )
            places.append(f"in Cluster Manager's clusters for {state.devDomain}")
        elif provider == PROVIDER_LUMESOF:
            # The token source's own refusal: no session, or an expired one.
            clusterManager.requireClient()
        else:
            notSearched = f" Managed (lumesof) clusters were not searched: {state.reason}."
    rows.sort(key=lambda row: (row.provider, row.clusterName, row.clusterUuid))
    if len(rows) == 1:
        return rows[0]
    if not rows:
        raise _noMatchError(
            selector=selector,
            provider=provider,
            where=" or ".join(places),
            notSearched=notSearched,
            selectorName=selectorName,
        )
    raise _ambiguousError(selector=selector, rows=rows, selectorName=selectorName)


def _matchingManaged(
    *,
    selector: str,
    provider: str | None,
    clusterManager: ClusterManagerAccess,
    selectorName: str,
) -> list[ManagedCluster]:
    try:
        clusters = clusterManager.requireClient().listClusters()
    except LumeCliError as exc:
        if provider is not None:
            raise
        # The same error, its code and exit kept, naming the way around it.
        raise LumeCliError(
            code=exc.code,
            exitCode=exc.exitCode,
            message=f"{exc.message} {selectorName} also searches Cluster Manager's clusters while you are "
            f"signed in; pass {PROVIDER_FLAG} {_orList(PROVIDERS)} to resolve among this machine's "
            "direct clusters only.",
            details=exc.details,
        ) from None
    canonicalUuid = _canonicalOrNone(selector)
    if canonicalUuid is not None:
        # UUID text names a UUID, never a name.
        return [cluster for cluster in clusters if _canonicalOrNone(cluster.clusterUuid) == canonicalUuid]
    return [cluster for cluster in clusters if cluster.clusterName == selector]


def resolveDirectCluster(
    *,
    selector: str,
    provider: str | None,
    command: str,
    selectorName: str = CLUSTER_FLAG,
) -> ClusterRow:
    """The one direct record `selector`, narrowed by `provider`, names.

    `selectorName` is as `resolveCluster`'s.

    Raises:
        LumeCliError: (`validation.error`) for an empty selector, a provider
            this command does not take, or more than one match;
            (`config.error`) for no match or a database that cannot be read;
            (`dependency.error`) for a database held locked past its timeout.
    """
    selector = _requireSelector(selector, command=command, selectorName=selectorName)
    provider = _validProvider(provider, command=command, providers=PROVIDERS)
    rows = _matchingRows(selector=selector, provider=provider)
    if len(rows) == 1:
        return rows[0]
    if not rows:
        raise _noMatchError(
            selector=selector,
            provider=provider,
            where="recorded on this machine",
            notSearched="",
            selectorName=selectorName,
        )
    raise _ambiguousError(selector=selector, rows=rows, selectorName=selectorName)


def _requireSelector(selector: str, *, command: str, selectorName: str) -> str:
    selector = (selector or "").strip()
    if not selector:
        raise makeError(
            ErrorType.validation,
            f"{command}: {selectorName} needs a cluster name or UUID; "
            f"`{LIST_COMMAND}` shows them.",
            details=clusterSelectorDetails(selectorName),
        )
    return selector


def _noMatchError(
    *, selector: str, provider: str | None, where: str, notSearched: str, selectorName: str
) -> LumeCliError:
    narrowed = f" with {PROVIDER_FLAG} {provider}" if provider else ""
    return makeError(
        ErrorType.config,
        f"No cluster {selector!r} is {where}{narrowed}. "
        f"Run `{LIST_COMMAND}` to see the clusters {selectorName} can name.{notSearched}",
        details={"cluster": selector, "provider": provider or ""},
    )


def _ambiguousError(
    *, selector: str, rows: Sequence[ClusterRow | ManagedCluster], selectorName: str
) -> LumeCliError:
    matches = [_describe(row) for row in rows]
    return makeError(
        ErrorType.validation,
        f"{selectorName} {selector!r} matches {len(rows)} clusters: "
        f"{'; '.join(matches)}. Pass {PROVIDER_FLAG} to choose one.",
        details={
            "cluster": selector,
            "matches": [
                {"name": row.clusterName, "provider": row.provider, "clusterUuid": row.clusterUuid}
                for row in rows
            ],
            "flag": PROVIDER_FLAG,
        },
    )


def _canonicalOrNone(text: str) -> str | None:
    try:
        return canonicalClusterUuid(text)
    except ValueError:
        return None


def _validProvider(provider: str | None, *, command: str, providers: Sequence[str]) -> str | None:
    text = (provider or "").strip()
    if not text:
        return None
    if text not in providers:
        raise makeError(
            ErrorType.validation,
            f"{command} does not take {PROVIDER_FLAG} {text}: it takes "
            f"{_orList(providers)}.",
            details={"flag": PROVIDER_FLAG, "value": text, "choices": list(providers)},
        )
    return text


def _matchingRows(*, selector: str, provider: str | None) -> list[ClusterRow]:
    canonicalUuid = _canonicalOrNone(selector)
    stateDir = configDir(os.environ)
    if not (stateDir / DATABASE_FILE_NAME).exists():
        return []
    try:
        with LocalStateStore.open(stateDir) as store:
            if canonicalUuid is not None:
                # UUID text names a UUID, never a name.
                row = store.getClusterByUuid(canonicalUuid)
                rows = [] if row is None else [row]
            else:
                rows = [row for row in store.listClusters() if row.clusterName == selector]
    except LocalStateBusyError as exc:
        raise makeError(ErrorType.dependency, str(exc)) from exc
    except LocalStateError as exc:
        raise makeError(ErrorType.config, str(exc)) from exc
    if provider is not None:
        rows = [row for row in rows if row.provider == provider]
    return sorted(rows, key=lambda row: (row.provider, row.clusterName))


def _describe(row: ClusterRow | ManagedCluster) -> str:
    return f"{row.provider}:{row.clusterName} ({row.clusterUuid})"


def _orList(values: Sequence[str]) -> str:
    if len(values) == 1:
        return values[0]
    return f"{', '.join(values[:-1])} or {values[-1]}"
