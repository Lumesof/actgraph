"""A job capability token minted by the Capability Token Service, as the signed-in account.

A cluster whose service identity authority is `lumesof` admits a job only with
a token CTS minted for exactly that submission (CTS design §8, §13). `jobs
submit` without `--capability-token-file` mints one here, over the bytes it
serialized once and sends -- the process that hashes is the one that holds
the bytes, so no second serialization is ever trusted to match:

1. the caller token, from the active account's source
   (`auth/caller_token_source.py`): a user's session exchanged at the Auth API
   Server, a workload's exchanged or minted token, or `--access-token-file`'s;
2. the identities: the graph resolved with Flow Server's own precedence
   (`identity_resolution.py`), the cluster default being
   `--cluster-default-workload-identity` when given, else the accessor's
   organization's `default-wp` (`service_identity_tokens/default_workload.py`,
   the principal Cluster Manager registers the cluster with). A graph with no
   annotation asks for exactly that one;
3. the hash: `jobSubmissionHashHex` over the bytes the caller is about to send
   and the operator init-args overrides it sends beside them;
4. `POST <cts>/v1/job-capability-tokens` through `HttpxCtsApiClient`, at
   `https://cts.api.<dev domain>` or `--cts-api-url`.

A `401` is answered once more after the source's `refresh()`, as the Cluster
Manager client retries `user_token_expired` (CTS does not say why it refused,
so every `401` is retried once; an access token file is never refreshed, so
its refusal is `15` at once); a second one is the source's sign-in
instruction. Other refusals carry CTS's `code` and `message`: `400` exits `10`;
`403`, `404` and `409` exit `15`, as lumectl reports a service's refusal of a
signed-in request; anything else, or no answer, exits `12`.

The token is used once, by the caller, immediately. Nothing here writes it to
disk, logs it, or puts it in a message or `details`.
"""

from __future__ import annotations

import argparse
import asyncio
from collections.abc import Mapping
from dataclasses import dataclass, field
import logging
import os
from typing import TYPE_CHECKING, Any
import uuid

from lumecode.iam.job_capability_tokens.contract import jobSubmissionHashHex
from lumecode.iam.service_identity_tokens.default_workload import defaultWorkloadIdentity
from lumecode.actgraph.lumectl.auth.caller_token_source import CallerTokenSource
from lumecode.actgraph.lumectl.auth.caller_tokens import callerTokenSource, identityTokenUrlFor
from lumecode.actgraph.lumectl.auth.user_token_source import (
    UserToken,
    sanitizeDetail,
)
from lumecode.actgraph.lumectl.core.environments import ctsApiUrl, resolveDevDomain
from lumecode.actgraph.lumectl.core.errors import ErrorType, LumeCliError, makeError
from lumecode.actgraph.runtime.v1.flow_server import dag_pb2
from lumecode.actgraph.runtime.v1.flow_server.identity_resolution import (
    InvalidWorkloadIdentityAnnotation,
    resolveOperatorIdentities,
    resolvedIdentitySet,
)

if TYPE_CHECKING:
    from lumecode.iam.capability_token_service.api.contract import (
        CtsApiError,
        CtsApiRefusal,
        MintJobCapabilityTokenRequest,
        TransientCtsApiError,
    )

__all__ = [
    "CTS_API_URL_FLAG",
    "MINT_TIMEOUT_SECONDS",
    "MintedCapabilityToken",
    "addCtsApiUrlArgument",
    "mintCapabilityToken",
    "requestedPrincipals",
    "signedInUserToken",
]

CTS_API_URL_FLAG = "--cts-api-url"
#: Per request: a mint makes one SIM read per principal behind the route.
MINT_TIMEOUT_SECONDS = 30.0

_LOG = logging.getLogger(__name__)


@dataclass(frozen=True)
class MintedCapabilityToken:
    """A minted token and the subject it was minted for (the caller token's `sub`)."""

    # A bearer credential: kept out of the repr.
    token: str = field(repr=False)
    subject: str


def addCtsApiUrlArgument(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        CTS_API_URL_FLAG,
        dest="cts_api_url",
        default=None,
        help=(
            "The Capability Token Service API a token is minted at: https://cts.api.<dev domain> "
            "by default; an https:// URL, http:// on loopback, or unix:///<socket> for a "
            "server on this host."
        ),
    )


def signedInUserToken(
    args: argparse.Namespace, *, environ: Mapping[str, str] | None = None
) -> tuple[CallerTokenSource, UserToken]:
    """The caller token of this invocation, and its source: `--access-token-file`
    (or `$LUMECTL_AUTH_ACCESS_TOKEN_FILE`), else the dev domain's active account.

    Raises:
        LumeCliError: as the source maps it: not signed in, or an expired
            session (`15`, naming `lumectl auth login`), and so on.
    """
    # Imported here: `core/user_agent.py` reads the stamped version.
    from lumecode.actgraph.lumectl.core.user_agent import lumectlUserAgent

    environ = os.environ if environ is None else environ
    source = callerTokenSource(
        environ=environ,
        devDomain=resolveDevDomain(args, environ),
        userAgent=lumectlUserAgent(),
        accessTokenFile=getattr(args, "access_token_file", None),
        externalTokenFile=getattr(args, "external_token", None),
        workloadIdentity=getattr(args, "workload_identity_selector", None),
        identityTokenUrl=identityTokenUrlFor(args),
    )
    source.precheck()
    return source, source.getToken()


def requestedPrincipals(
    dag: dag_pb2.Dag, *, organizationId: uuid.UUID, clusterDefault: str = ""
) -> tuple[str, ...]:
    """The identities admission will check for `dag`, sorted: what the token must name.

    Flow Server's own resolution, with `clusterDefault` as the cluster default
    when it is not blank (`--cluster-default-workload-identity`: the cluster
    was configured with another), else the organization's `default-wp`.

    Raises:
        LumeCliError: (`validation.error`) for an annotation or a
            `clusterDefault` that is not a service principal.
    """
    clusterDefault = clusterDefault.strip() or defaultWorkloadIdentity(organizationId)
    try:
        resolution = resolveOperatorIdentities(dag, cluster_default=clusterDefault)
    except InvalidWorkloadIdentityAnnotation as exc:
        raise makeError(ErrorType.validation, str(exc), details={"annotation": exc.value}) from None
    except ValueError as exc:
        raise makeError(
            ErrorType.validation,
            f"--cluster-default-workload-identity cannot be used: {exc}",
            details={"flag": "--cluster-default-workload-identity"},
        ) from None
    return tuple(sorted(str(principal) for principal in resolvedIdentitySet(resolution)))


def mintCapabilityToken(
    args: argparse.Namespace,
    *,
    dag: dag_pb2.Dag,
    dagBytes: bytes,
    clusterId: uuid.UUID,
    operatorInitArgsOverrides: Mapping[str, Mapping[str, str]] | None = None,
    environ: Mapping[str, str] | None = None,
) -> MintedCapabilityToken:
    """A token CTS minted for this submission, for the signed-in account.

    `dagBytes` are the exact bytes the caller sends: the hash covers the
    encoding (`capability_token_source.py`). `operatorInitArgsOverrides`
    (operator to init-arg key to value) is exactly what the request carries
    beside them, which the hash covers too; none, or an empty mapping, hashes
    as a submission without overrides.

    Blocking; call it with no event loop running.

    Raises:
        LumeCliError: as the module docstring maps each failure.
    """
    environ = os.environ if environ is None else environ
    source, userToken = signedInUserToken(args, environ=environ)
    # Imported here: CTS's client carries `httpx` and `cryptography`, which
    # only a mint needs, and every lumectl command loads this module.
    from lumecode.iam.capability_token_service.api.contract import (
        CtsApiRefusal,
        MintJobCapabilityTokenRequest,
        TransientCtsApiError,
    )

    organizationId = _organizationOf(userToken, source)
    request = MintJobCapabilityTokenRequest(
        cluster_id=clusterId,
        submission_hash=jobSubmissionHashHex(
            serialized_dag=dagBytes,
            operator_init_args_overrides=operatorInitArgsOverrides or None,
        ),
        service_principals=requestedPrincipals(
            dag,
            organizationId=organizationId,
            clusterDefault=str(getattr(args, "cluster_default_workload_identity", "") or ""),
        ),
    )
    baseUrl = str(getattr(args, "cts_api_url", None) or "").strip() or ctsApiUrl(
        resolveDevDomain(args, environ)
    )
    _LOG.debug(
        f"minting a job capability token at {baseUrl} for cluster {clusterId}, "
        f"principals {list(request.service_principals)}"
    )
    try:
        token = asyncio.run(_async_mint(baseUrl, source.userAgent, userToken.token, request))
    except CtsApiRefusal as exc:
        if exc.status_code != 401:
            raise _refusalError(baseUrl, exc, source) from None
        _LOG.debug(f"the Capability Token Service at {baseUrl} refused the caller token; refreshing it once")
    except TransientCtsApiError as exc:
        raise _transientError(baseUrl, exc) from None
    else:
        return MintedCapabilityToken(token=token, subject=userToken.subject)

    refreshed = source.refresh()
    try:
        token = asyncio.run(_async_mint(baseUrl, source.userAgent, refreshed.token, request))
    except CtsApiRefusal as exc:
        raise _refusalError(baseUrl, exc, source) from None
    except TransientCtsApiError as exc:
        raise _transientError(baseUrl, exc) from None
    return MintedCapabilityToken(token=token, subject=refreshed.subject)


async def _async_mint(
    baseUrl: str, userAgent: str, userToken: str, request: "MintJobCapabilityTokenRequest"
) -> str:
    from lumecode.iam.capability_token_service.api.client import HttpxCtsApiClient

    try:
        client = HttpxCtsApiClient(
            base_url=baseUrl, timeout_seconds=MINT_TIMEOUT_SECONDS, user_agent=userAgent
        )
    except ValueError as exc:
        raise makeError(
            ErrorType.config,
            f"{CTS_API_URL_FLAG} cannot be used: {exc}",
            details={"flag": CTS_API_URL_FLAG},
        ) from None
    try:
        minted = await client.async_mintJobCapabilityToken(user_token=userToken, request=request)
    finally:
        await client.async_close()
    return minted.token


def _organizationOf(userToken: UserToken, source: CallerTokenSource) -> uuid.UUID:
    try:
        return uuid.UUID(userToken.organizationId)
    except ValueError:
        pass
    raise makeError(
        ErrorType.dependency,
        f"The caller token from {source.describe()} names an organization_id that is "
        "not a UUID; lumectl cannot name the organization's identities.",
        details={"caller_token_source": source.kind},
    )


def _ctsDetails(baseUrl: str, error: "CtsApiError", message: str) -> dict[str, Any]:
    details: dict[str, Any] = {"cts_api_url": baseUrl, "status": error.status_code, "code": error.code}
    if message:
        details["message"] = message
    return details


#: What the refusal messages name by default: the launch token `jobs submit` mints.
_JOB_TOKEN_KIND = "a job capability token"


def _refusalError(
    baseUrl: str,
    error: "CtsApiRefusal",
    source: CallerTokenSource,
    *,
    tokenKind: str = _JOB_TOKEN_KIND,
) -> LumeCliError:
    status = error.status_code
    message = sanitizeDetail(error.message or "")
    suffix = f": {message}" if message else ""
    details = _ctsDetails(baseUrl, error, message)
    if status == 401:
        return makeError(
            ErrorType.precondition,
            f"The Capability Token Service at {baseUrl} refused the caller token ({error.code}{suffix}). "
            f"{source.signInInstruction()}",
            details=details,
        )
    if status == 400:
        return makeError(
            ErrorType.validation,
            f"The Capability Token Service at {baseUrl} refused the request as invalid "
            f"(status {status}, {error.code}){suffix}.",
            details=details,
        )
    if status in (403, 404, 409):
        return makeError(
            ErrorType.precondition,
            f"The Capability Token Service at {baseUrl} refused to mint {tokenKind} "
            f"(status {status}, {error.code}){suffix}.",
            details=details,
        )
    return makeError(
        ErrorType.dependency,
        f"The Capability Token Service at {baseUrl} could not mint {tokenKind} "
        f"(status {status}, {error.code}){suffix}.",
        details=details,
    )


def _transientError(
    baseUrl: str, error: "TransientCtsApiError", *, tokenKind: str = _JOB_TOKEN_KIND
) -> LumeCliError:
    message = sanitizeDetail(error.message or "")
    if error.status_code == 0:
        return makeError(
            ErrorType.dependency,
            f"Cannot reach the Capability Token Service at {baseUrl}: {error.code}.",
            details=_ctsDetails(baseUrl, error, message),
        )
    suffix = f": {message}" if message else ""
    return makeError(
        ErrorType.dependency,
        f"The Capability Token Service at {baseUrl} could not mint {tokenKind} "
        f"(status {error.status_code}, {error.code}){suffix}. Try again shortly.",
        details=_ctsDetails(baseUrl, error, message),
    )
