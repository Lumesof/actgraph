"""The HTTPS routes `lumectl iam` calls: sim-api's workload identities and keys, oidc-api's Grants.

`LUMECTL_DESIGN.md`, `### IAM`. Every request carries the active account's
caller token (`auth/caller_token_source.py`) as `_token` Basic -- the username
`_token`, the token as the password (`lumecode/iam/HTTP_TOKEN_TRANSPORT_DESIGN.md`
§2), as the connections client sends it -- and lumectl's `User-Agent`; `keys
create` registers with a `services` user token instead (`iam/commands.py`).

    sim-api (`https://sim.api.<d>`)
      create     POST   /v1/workload-identities                    {name}                   201
      list       GET    /v1/workload-identities[?include_deleted=true]                      200
      describe   GET    /v1/workload-identities/{name}                                      200
      delete     DELETE /v1/workload-identities/{name}                                      204
      register   POST   /v1/workload-identities/{name}/keys        {csr_der, lifetime_seconds} 201
      keys       GET    /v1/workload-identities/{name}/keys                                 200
      delete key DELETE /v1/workload-identities/{name}/keys/{key_id}                        204
    oidc-api (`https://identity.api.<d>`)
      create     POST   /grants   {external_issuer, external_subject, workload_identity[, description]} 200
      list       GET    /grants[?page_token=]                                               200
      describe   GET    /grants/{grant_id}                                                  200
      delete     DELETE /grants/{grant_id}                                                  200

How each answer maps to an exit, as the connections commands map Connection
Gateway's: a `401` whose `reason` is `user_token_expired` -- or, for a workload
source, `authentication_required`, which a service answers a refused service
token without a reason -- refreshes the source once and retries; any other
`401`, or a second, is `15` with the source's instruction; `403`, `404`, `409`
are `15` with the service's message; `400`, `422` are `10`; anything else, a
body lumectl cannot use, or no answer, `12`.

The transport is the connections client's: standard-library HTTP over
`https://`, `http://` on loopback, or `unix:///<socket>`. No token, key or
certificate reaches a message, `details` or a log.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
import json
import logging
from typing import Any
from urllib.parse import quote, urlencode

from lumecode.actgraph.lumectl.auth.caller_token_source import CallerTokenSource
from lumecode.actgraph.lumectl.auth.user_token_source import UserToken, sanitizeDetail
from lumecode.actgraph.lumectl.core.errors import ErrorType, LumeCliError, makeError
from lumecode.actgraph.lumectl.services.client import (
    # The shared service client's transport, reused as Cluster Manager's client
    # reuses it: one connection per request, no redirect followed.
    _basicTokenAuthorization,
    _transportFor,
    _TransportFailure,
)
from lumecode.actgraph.lumectl.services.client import Answer as _Answer

__all__ = [
    "GRANTS_PATH",
    "REQUEST_TIMEOUT_SECONDS",
    "WORKLOAD_IDENTITIES_PATH",
    "IamApiClient",
]

WORKLOAD_IDENTITIES_PATH = "/v1/workload-identities"
GRANTS_PATH = "/grants"
REQUEST_TIMEOUT_SECONDS = 30.0
# `CallerAuthenticationReason` values (`iam/user_tokens/contract.py`).
_USER_TOKEN_EXPIRED = "user_token_expired"
_AUTHENTICATION_REQUIRED = "authentication_required"
_MAX_RESPONSE_BYTES = 4 * 1024 * 1024

_LOG = logging.getLogger(__name__)


@dataclass(frozen=True)
class _Reply:
    status: int
    payload: Any


class IamApiClient:
    """One service's IAM routes for the caller `tokenSource` names. Blocking, standard library.

    `serviceName` names the service in messages (`sim-api`, `oidc-api`).
    """

    def __init__(
        self,
        *,
        origin: str,
        serviceName: str,
        tokenSource: CallerTokenSource,
        requestTimeoutSeconds: float = REQUEST_TIMEOUT_SECONDS,
    ) -> None:
        unusable: LumeCliError | None = None
        try:
            self._transport = _transportFor(origin, serviceName=serviceName, originDetailKey="origin")
        except LumeCliError:
            unusable = makeError(
                ErrorType.config,
                f"The {serviceName} origin {origin} cannot be used: lumectl takes "
                "https://<host>[:<port>] (http only for 127.0.0.1 and localhost) or unix:///<socket>.",
                details={"origin": origin},
            )
        if unusable is not None:
            raise unusable
        self._origin = origin
        self._serviceName = serviceName
        self._tokenSource = tokenSource
        self._requestTimeoutSeconds = requestTimeoutSeconds

    @property
    def origin(self) -> str:
        return self._origin

    @property
    def tokenSource(self) -> CallerTokenSource:
        return self._tokenSource

    # -- sim-api: workload identities -----------------------------------------

    def createWorkloadIdentity(self, name: str) -> dict[str, Any]:
        return self._object("POST", WORKLOAD_IDENTITIES_PATH, f"workload identity {name!r}", {"name": name}, 201)

    def listWorkloadIdentities(self, *, includeDeleted: bool) -> list[dict[str, Any]]:
        path = f"{WORKLOAD_IDENTITIES_PATH}?include_deleted=true" if includeDeleted else WORKLOAD_IDENTITIES_PATH
        reply = self._object("GET", path, "the workload identities", None, 200)
        return self._list(reply, "workload_identities", "the workload identities")

    def getWorkloadIdentity(self, name: str) -> dict[str, Any]:
        return self._object("GET", self._identityPath(name), f"workload identity {name!r}", None, 200)

    def deleteWorkloadIdentity(self, name: str) -> None:
        self._call("DELETE", self._identityPath(name), f"workload identity {name!r}", None, 204)

    # -- sim-api: workload identity keys ---------------------------------------

    def registerWorkloadIdentityKey(self, name: str, *, csrDerBase64: str, lifetimeSeconds: int) -> dict[str, Any]:
        return self._object(
            "POST",
            f"{self._identityPath(name)}/keys",
            f"a new key of workload identity {name!r}",
            {"csr_der": csrDerBase64, "lifetime_seconds": lifetimeSeconds},
            201,
        )

    def listWorkloadIdentityKeys(self, name: str) -> list[dict[str, Any]]:
        reply = self._object("GET", f"{self._identityPath(name)}/keys", f"the keys of {name!r}", None, 200)
        return self._list(reply, "keys", f"the keys of {name!r}")

    def deleteWorkloadIdentityKey(self, name: str, keyId: str) -> None:
        self._call(
            "DELETE",
            f"{self._identityPath(name)}/keys/{quote(keyId, safe='')}",
            f"key {keyId} of {name!r}",
            None,
            204,
        )

    # -- oidc-api: Grants -------------------------------------------------------

    def createGrant(self, body: Mapping[str, str]) -> dict[str, Any]:
        return self._object("POST", GRANTS_PATH, "a new federation grant", dict(body), 200)

    def listGrants(self, *, pageSize: int = 0) -> list[dict[str, Any]]:
        """Every grant, following `next_page_token`; `pageSize` 0 is oidc-api's default page."""
        grants: list[dict[str, Any]] = []
        pageToken = ""
        seenTokens: set[str] = set()
        while True:
            query = {key: value for key, value in (("page_size", pageSize), ("page_token", pageToken)) if value}
            path = f"{GRANTS_PATH}?{urlencode(query)}" if query else GRANTS_PATH
            reply = self._object("GET", path, "the federation grants", None, 200)
            grants.extend(self._list(reply, "grants", "the federation grants"))
            pageToken = reply.get("next_page_token") or ""
            if not isinstance(pageToken, str) or not pageToken:
                return grants
            if pageToken in seenTokens:
                # A page answered twice would loop forever.
                raise self._unusable("the federation grants", "a next_page_token repeated")
            seenTokens.add(pageToken)

    def getGrant(self, grantId: str) -> dict[str, Any]:
        return self._object("GET", f"{GRANTS_PATH}/{quote(grantId, safe='')}", f"grant {grantId}", None, 200)

    def deleteGrant(self, grantId: str) -> None:
        self._call("DELETE", f"{GRANTS_PATH}/{quote(grantId, safe='')}", f"grant {grantId}", None, 200)

    # -- one request, with its one retry ----------------------------------------

    @staticmethod
    def _identityPath(name: str) -> str:
        return f"{WORKLOAD_IDENTITIES_PATH}/{quote(name, safe='')}"

    def _object(
        self, method: str, path: str, subject: str, body: Mapping[str, Any] | None, success: int
    ) -> dict[str, Any]:
        reply = self._call(method, path, subject, body, success)
        if not isinstance(reply.payload, dict):
            raise self._unusable(subject, "the body is not a JSON object")
        return reply.payload

    def _list(self, payload: dict[str, Any], key: str, subject: str) -> list[dict[str, Any]]:
        items = payload.get(key, [])
        if not isinstance(items, list) or not all(isinstance(item, dict) for item in items):
            raise self._unusable(subject, f"{key} is not a list of objects")
        return items

    def _call(
        self, method: str, path: str, subject: str, body: Mapping[str, Any] | None, success: int
    ) -> _Reply:
        answer = self._send(method, path, self._tokenSource.getToken(), subject=subject, body=body)
        if answer.status == 401:
            reason = _readField(answer.body, "reason")
            retry = reason == _USER_TOKEN_EXPIRED or (
                reason in (_AUTHENTICATION_REQUIRED, None)
                and getattr(self._tokenSource, "refreshesOnAuthenticationRequired", False)
            )
            if not retry:
                raise self._refusedToken(reason, subject)
            _LOG.debug(f"{self._serviceName} at {self._origin} answered 401 {reason}; refreshing the caller token once")
            answer = self._send(method, path, self._tokenSource.refresh(), subject=subject, body=body)
            if answer.status == 401:
                raise self._refusedToken(_readField(answer.body, "reason"), subject)
        if answer.status != success:
            raise self._statusError(answer, subject)
        if not answer.body:
            return _Reply(answer.status, None)
        payload: Any = None
        parsed = True
        try:
            payload = json.loads(answer.body)
        except (ValueError, RecursionError):
            parsed = False
        if not parsed:
            raise self._unusable(subject, "the body is not JSON")
        return _Reply(answer.status, payload)

    def _send(
        self, method: str, path: str, token: UserToken, *, subject: str, body: Mapping[str, Any] | None
    ) -> _Answer:
        headers = {
            "Authorization": _basicTokenAuthorization(token.token),
            "User-Agent": self._tokenSource.userAgent,
            "Accept": "application/json",
        }
        encoded: bytes | None = None
        if body is not None:
            encoded = json.dumps(dict(body)).encode("utf-8")
            headers["Content-Type"] = "application/json"
        failure: LumeCliError | None = None
        try:
            answer = self._transport.send(method, path, headers, encoded, self._requestTimeoutSeconds)
        except _TransportFailure as exc:
            _LOG.debug(f"{self._serviceName} at {self._origin} did not answer {method} {path}: {exc.typeName}")
            failure = makeError(
                ErrorType.dependency,
                f"Cannot reach {self._serviceName} at {self._origin} for {subject}: {exc.description}."
                + (" It may have been done." if exc.sent and method != "GET" else ""),
                details={"origin": self._origin},
            )
        if failure is not None:
            raise failure
        _LOG.debug(f"{self._serviceName} at {self._origin}: {method} {path} -> {answer.status}")
        if len(answer.body) > _MAX_RESPONSE_BYTES:
            raise self._unusable(subject, f"the body is larger than {_MAX_RESPONSE_BYTES} bytes")
        return answer

    # -- answers to errors ------------------------------------------------------

    def _refusedToken(self, reason: str | None, subject: str) -> LumeCliError:
        details: dict[str, Any] = {"origin": self._origin, "status": 401}
        if reason is not None:
            details["reason"] = reason
        return makeError(
            ErrorType.precondition,
            f"{self._serviceName} at {self._origin} refused the caller token "
            f"({reason or 'no reason given'}) for {subject}. {self._tokenSource.signInInstruction()}",
            details=details,
        )

    def _statusError(self, answer: _Answer, subject: str) -> LumeCliError:
        status = answer.status
        code = _readField(answer.body, "code")
        message = _readField(answer.body, "message") or _readField(answer.body, "detail") or ""
        suffix = f": {message}" if message else ""
        details: dict[str, Any] = {"origin": self._origin, "status": status}
        if code:
            details["code"] = code
        if message:
            details["message"] = message
        what = f"status {status}{f', {code}' if code else ''}"
        if status in (403, 404, 409):
            return makeError(
                ErrorType.precondition,
                f"{self._serviceName} at {self._origin} refused the request for {subject} ({what}){suffix}.",
                details=details,
            )
        if status in (400, 422):
            return makeError(
                ErrorType.validation,
                f"{self._serviceName} at {self._origin} refused the request for {subject} as invalid "
                f"({what}){suffix}.",
                details=details,
            )
        retry = " Try again shortly." if 500 <= status <= 599 else ""
        return makeError(
            ErrorType.dependency,
            f"{self._serviceName} at {self._origin} could not answer the request for {subject} "
            f"({what}){suffix}.{retry}",
            details=details,
        )

    def _unusable(self, subject: str, what: str) -> LumeCliError:
        return makeError(
            ErrorType.dependency,
            f"{self._serviceName} at {self._origin} answered the request for {subject} with something "
            f"lumectl cannot use ({what}).",
            details={"origin": self._origin},
        )


def _readField(raw: bytes, name: str) -> str | None:
    """A JSON error body's string field `name`, sanitized; `None` when absent."""
    try:
        payload = json.loads(raw)
    except (ValueError, RecursionError):
        return None
    value = payload.get(name) if isinstance(payload, dict) else None
    return sanitizeDetail(value) or None if isinstance(value, str) else None
