"""An `httpx` client for Cluster Manager's origin and image-pull routes.

The Security Controller pulls its cluster's FastAPI origin certificate from
Cluster Manager (Security Controller design §6.1, boundary design §7) through
the public `cluster-manager-api` gateway, not the gRPC service: the cluster
reaches Cluster Manager over HTTPS like any other caller. The two routes, as
the gateway serves them:

- `POST {base}/api/v1/clusters/{cluster_id}/origin-csr` with the JSON body
  `{"csr_der_base64": <standard base64 of the DER CSR>}`, answering
  `{"csr_hash": <lower-case hex SHA-256 of the DER>}`;
- `GET {base}/api/v1/clusters/{cluster_id}/origin-certificate/{csr_hash}`
  answering `{"status": "PENDING" | "ISSUED", "chain_pem"}`.

Both carry the Security Controller's own service access token as
`Authorization: Basic <base64("_token:" + token)>` (standard alphabet, padded,
the token as UTF-8). A refusal is `{code, detail}`, keyed on `code`, and maps
onto the exceptions below:

| HTTP | Exception | What the caller does |
| :- | :- | :- |
| 404 | `OriginRequestUnknown` | resubmit the same CSR |
| 400 `INVALID_ARGUMENT` | `OriginCsrRefused` | discard the key; a new one next tick |
| 409 `CLUSTER_NOT_REACHABLE` | `OriginNotReachable` | clear the origin Secret |
| 401, 403 | `OriginPullRefused` | log ERROR, retry at the poll interval |
| 5xx, 408, 429, other 409, transport, timeout | `OriginPullTransientError` | back off |

A `status` other than `PENDING` or `ISSUED` (the gateway renders an unset
enum as `UNSPECIFIED`) is transient as well. Anything else is a plain
`ClusterManagerApiError`.

The image-pull route (Security Controller design §8.3, "The registry entry";
Cluster Manager design §5.1) is
`POST {base}/api/v1/clusters/{cluster_id}/image-pull-credential` with the body
`{"connection_id", "target_resource"}` and the cluster's `image-puller` token
in the same `Authorization` form, answering
`{"kind", "format", "payload_base64", "expires_at"}`.
`async_acquireImagePullCredential` returns a checked `RegistryLogin` or raises
one of the three outcome classes of design §8.3's table:

| HTTP | Exception |
| :- | :- |
| 502, 503, 429, transport, timeout | `ImagePullCredentialTransient` |
| 401, 403, 404, 409, 422 | `ImagePullCredentialRefused` (`code`, `detail`) |
| any other status, or a `200` that fails a check | `ImagePullCredentialMalformed` |

It never retries (a later reconcile pass is the retry), runs under a 30 s
deadline, and reads at most `MAX_RESPONSE_BYTES` of any body it reads.

Nothing here logs a bearer token, a CSR, key material, or a registry login's
`username`, `password` or `auth`.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Optional
import asyncio
import base64
import binascii
import hashlib
import json
import math
import uuid

import httpx

ORIGIN_CSR_PATH_TEMPLATE = "/api/v1/clusters/{cluster_id}/origin-csr"
ORIGIN_CERTIFICATE_PATH_TEMPLATE = (
    "/api/v1/clusters/{cluster_id}/origin-certificate/{csr_hash}"
)

#: The gateway's `code` for the definitive "cluster not reachable" refusal.
CLUSTER_NOT_REACHABLE_CODE = "CLUSTER_NOT_REACHABLE"
#: The gateway's `code` for a CSR Cluster Manager's check refused.
INVALID_ARGUMENT_CODE = "INVALID_ARGUMENT"

ORIGIN_STATUS_PENDING = "PENDING"
ORIGIN_STATUS_ISSUED = "ISSUED"

IMAGE_PULL_CREDENTIAL_PATH_TEMPLATE = (
    "/api/v1/clusters/{cluster_id}/image-pull-credential"
)
USERNAME_PASSWORD_KIND = "USERNAME_PASSWORD"
DOCKER_REGISTRY_LOGIN_FORMAT = "docker-registry-login.v1+json"
#: The per-attempt deadline of an image-pull acquisition (design §8.3, "The
#: registry entry").
IMAGE_PULL_DEADLINE_SECONDS = 30.0
#: The largest image-pull answer body read: the read stops once it is passed,
#: so the cap bounds what is read, not only what is parsed. A registry login
#: is a few hundred bytes.
MAX_RESPONSE_BYTES = 65536

# The outcome table of design §8.3, "The registry entry".
_IMAGE_PULL_TRANSIENT_STATUSES = frozenset({502, 503, 429})
_IMAGE_PULL_REFUSED_STATUSES = frozenset({401, 403, 404, 409, 422})

_DEFAULT_TIMEOUT_SECONDS = 10.0


class ClusterManagerApiError(Exception):
    """An origin route answered in a way no narrower exception describes."""


class OriginRequestUnknown(ClusterManagerApiError):
    """404: Cluster Manager holds no request with that hash for this cluster."""


class OriginCsrRefused(ClusterManagerApiError):
    """400 `INVALID_ARGUMENT`: Cluster Manager's CSR check refused the CSR.

    `detail` is the gateway's text, `"<rule>: <detail>"`, which names the rule.
    """

    def __init__(self, detail: str) -> None:
        super().__init__(f"the origin CSR was refused: {detail}")
        self.detail = detail


class OriginNotReachable(ClusterManagerApiError):
    """409 `CLUSTER_NOT_REACHABLE`: the definitive refusal of design §6.1."""


class OriginPullRefused(ClusterManagerApiError):
    """401 or 403: the bearer was not accepted for this cluster."""


class OriginPullTransientError(ClusterManagerApiError):
    """The call did not complete or Cluster Manager asked to be called later."""


class ImagePullCredentialError(ClusterManagerApiError):
    """An image-pull acquisition that produced no usable login."""


class ImagePullCredentialTransient(ImagePullCredentialError):
    """`503`, `502`, `429`, a timeout or a transport error: retry next pass.

    `status` is `None` when no response arrived.
    """

    def __init__(self, message: str, *, status: int | None) -> None:
        super().__init__(message)
        self.status = status


class ImagePullCredentialRefused(ImagePullCredentialError):
    """`401`, `403`, `404`, `409` or `422`: Cluster Manager refused.

    `code` and `detail` are the gateway's `{"code", "detail"}` refusal body,
    or `""` when the body is not that shape. Neither carries the bearer.
    """

    def __init__(self, *, status: int, code: str, detail: str) -> None:
        super().__init__(
            f"Cluster Manager refused the image-pull credential with HTTP {status}"
            f"{f' ({code})' if code else ''}"
        )
        self.status = status
        self.code = code
        self.detail = detail


class ImagePullCredentialMalformed(ImagePullCredentialError):
    """Any other answer: fails closed. `reason` names the check, never a value
    that is a secret."""

    def __init__(self, reason: str) -> None:
        super().__init__(reason)
        self.reason = reason


@dataclass(frozen=True)
class RegistryLogin:
    """The checked `docker-registry-login.v1+json` payload of one acquisition."""

    username: str
    password: str = field(repr=False)
    registry_host: str
    expires_at_unix: int


@dataclass(frozen=True)
class OriginRetrieval:
    """One `RetrieveOriginCertificate` answer.

    `chain_pem` is empty unless `status` is `ISSUED`.
    """

    status: str
    chain_pem: str


class HttpxClusterManagerApiClient:
    """Speaks HTTP to `cluster-manager-api`'s origin certificate routes."""

    def __init__(
        self,
        *,
        base_url: str,
        timeout_seconds: float = _DEFAULT_TIMEOUT_SECONDS,
        client: Optional[httpx.AsyncClient] = None,
        image_pull_deadline_seconds: float = IMAGE_PULL_DEADLINE_SECONDS,
    ) -> None:
        """`base_url` is the gateway's origin, without `/api/v1`.

        An injected `client` must carry the same `base_url`; `baseUrl()`
        answers the argument either way. Empty is allowed: the registry entries
        then skip every mapping and never call the image-pull route.
        """
        self._baseUrl = base_url.strip().rstrip("/")
        self._imagePullDeadlineSeconds = float(image_pull_deadline_seconds)
        self._client = client or httpx.AsyncClient(
            base_url=base_url, timeout=timeout_seconds
        )

    def baseUrl(self) -> str:
        """`--cluster-manager-api-base-url`, `""` when none is configured."""
        return self._baseUrl

    async def async_close(self) -> None:
        """Close the underlying connection pool."""
        await self._client.aclose()

    async def async_acquireImagePullCredential(
        self,
        *,
        bearer: str,
        cluster_id: uuid.UUID,
        connection_id: str,
        target_resource: str,
    ) -> RegistryLogin:
        """One registry login for `target_resource` through `connection_id`.

        `bearer` is the cluster's `image-puller` service access token, sent as
        the origin routes send theirs. The answer's `registry_host` must be the
        host of `target_resource`. Whether `expires_at` is in the future is the
        caller's check, against its own clock.
        """
        if not self._baseUrl:
            raise RuntimeError("no cluster-manager-api base URL is configured")
        path = IMAGE_PULL_CREDENTIAL_PATH_TEMPLATE.format(cluster_id=cluster_id)
        try:
            async with asyncio.timeout(self._imagePullDeadlineSeconds):
                request = self._client.build_request(
                    "POST",
                    path,
                    json={
                        "connection_id": connection_id,
                        "target_resource": target_resource,
                    },
                    headers={"Authorization": _basicAuthorization(bearer)},
                    # httpx's per-operation backstop, no shorter than the
                    # attempt's deadline (the origin routes' default is).
                    timeout=self._imagePullDeadlineSeconds,
                )
                response = await self._client.send(request, stream=True)
                try:
                    if response.status_code in _IMAGE_PULL_TRANSIENT_STATUSES:
                        # Classified by its status alone: the body is never
                        # read, so its size cannot make a retry malformed.
                        content = b""
                    else:
                        # A `200`'s body and a refusal's: both bounded.
                        _checkContentLength(response)
                        content = await _async_readBounded(response)
                finally:
                    await response.aclose()
        except TimeoutError:
            raise ImagePullCredentialTransient(
                f"Cluster Manager did not answer within the "
                f"{self._imagePullDeadlineSeconds:g}s deadline (deadline exceeded)",
                status=None,
            ) from None
        except httpx.TimeoutException as exc:
            raise ImagePullCredentialTransient(
                f"Cluster Manager did not answer within the deadline "
                f"({type(exc).__name__})",
                status=None,
            ) from None
        except httpx.TransportError as exc:
            raise ImagePullCredentialTransient(
                f"Cluster Manager could not be reached ({type(exc).__name__})",
                status=None,
            ) from None

        status = response.status_code
        if status in _IMAGE_PULL_TRANSIENT_STATUSES:
            raise ImagePullCredentialTransient(
                f"Cluster Manager answered HTTP {status}", status=status
            )
        if status in _IMAGE_PULL_REFUSED_STATUSES:
            code, detail = _refusalBody(content)
            raise ImagePullCredentialRefused(status=status, code=code, detail=detail)
        if status != 200:
            raise ImagePullCredentialMalformed(
                f"Cluster Manager answered unexpected HTTP {status}"
            )
        return _parseLogin(content=content, expectedHost=_hostOf(target_resource))

    async def async_submitOriginCsr(
        self, *, bearer: str, cluster_id: uuid.UUID, csr_der: bytes
    ) -> str:
        """Submit `csr_der`; returns the hash Cluster Manager keyed it on.

        The hash is checked against the local SHA-256 of the bytes sent: a
        different answer means the request Cluster Manager stored is not this
        CSR, and retrieving by either hash would be wrong.
        """
        path = ORIGIN_CSR_PATH_TEMPLATE.format(cluster_id=cluster_id)
        response = await self._async_send(
            "POST",
            path,
            bearer=bearer,
            json={"csr_der_base64": base64.b64encode(csr_der).decode("ascii")},
        )
        body = _jsonObject(path=path, response=response)
        csrHash = body.get("csr_hash")
        expected = hashlib.sha256(csr_der).hexdigest()
        if csrHash != expected:
            raise ClusterManagerApiError(
                f"{path} acknowledged hash {csrHash!r}, not the submitted CSR's "
                f"{expected}"
            )
        return expected

    async def async_retrieveOriginCertificate(
        self,
        *,
        bearer: str,
        cluster_id: uuid.UUID,
        csr_hash: str,
    ) -> OriginRetrieval:
        """Poll the request `csr_hash`."""
        path = ORIGIN_CERTIFICATE_PATH_TEMPLATE.format(
            cluster_id=cluster_id, csr_hash=csr_hash
        )
        response = await self._async_send(
            "GET",
            path,
            bearer=bearer,
        )
        body = _jsonObject(path=path, response=response)
        status = body.get("status")
        if status == ORIGIN_STATUS_PENDING:
            return OriginRetrieval(status=ORIGIN_STATUS_PENDING, chain_pem="")
        if status != ORIGIN_STATUS_ISSUED:
            raise OriginPullTransientError(f"{path} answered status {status!r}")
        chainPem = body.get("chain_pem")
        if not isinstance(chainPem, str) or not chainPem:
            raise ClusterManagerApiError(
                f"{path} answered ISSUED without a usable chain_pem"
            )
        return OriginRetrieval(status=ORIGIN_STATUS_ISSUED, chain_pem=chainPem)

    async def _async_send(
        self, method: str, path: str, *, bearer: str, **kwargs: Any
    ) -> httpx.Response:
        try:
            response = await self._client.request(
                method,
                path,
                headers={"Authorization": _basicAuthorization(bearer)},
                **kwargs,
            )
        except httpx.TransportError as error:
            # Timeouts, refused connections, a dropped stream: the request may
            # or may not have landed, and both routes are idempotent.
            raise OriginPullTransientError(
                f"{method} {path} did not complete: {type(error).__name__}"
            ) from error
        _raiseForRefusal(path=path, response=response)
        return response


def _basicAuthorization(bearer: str) -> str:
    """`Basic <base64("_token:" + token)>`: standard alphabet, padded, UTF-8."""
    return "Basic " + base64.b64encode(f"_token:{bearer}".encode("utf-8")).decode(
        "ascii"
    )


def _raiseForRefusal(*, path: str, response: httpx.Response) -> None:
    status = response.status_code
    if status == 200:
        return
    code, detail = _refusal(response)
    if status == 404:
        raise OriginRequestUnknown(f"{path} answered 404 {code}: {detail}")
    if status == 400 and code == INVALID_ARGUMENT_CODE:
        raise OriginCsrRefused(detail)
    if status == 409 and code == CLUSTER_NOT_REACHABLE_CODE:
        raise OriginNotReachable(f"{path}: {detail}")
    if status in (401, 403):
        raise OriginPullRefused(f"{path} answered {status} {code}: {detail}")
    if status >= 500 or status in (408, 409, 429):
        raise OriginPullTransientError(f"{path} answered {status} {code}: {detail}")
    raise ClusterManagerApiError(f"{path} answered unexpected {status} {code}: {detail}")


def _refusal(response: httpx.Response) -> tuple[str, str]:
    try:
        body = response.json()
    except ValueError:
        return "", ""
    if not isinstance(body, dict):
        return "", ""
    code = body.get("code")
    detail = body.get("detail")
    return (
        code if isinstance(code, str) else "",
        detail if isinstance(detail, str) else "",
    )


def _jsonObject(*, path: str, response: httpx.Response) -> dict[str, Any]:
    try:
        body = response.json()
    except ValueError as error:
        raise ClusterManagerApiError(f"{path} answered a body that is not JSON") from error
    if not isinstance(body, dict):
        raise ClusterManagerApiError(f"{path} answered a body that is not an object")
    return body


# ------------------------------------------------- the image-pull answer


def _hostOf(prefix: str) -> str:
    """The host of a repository URL prefix, which carries no scheme."""
    return prefix.split("/", 1)[0]


def _parseExpiresAt(value: Any) -> int:
    if value is None:
        raise ImagePullCredentialMalformed("the answer's expires_at is missing")
    if not isinstance(value, str):
        raise ImagePullCredentialMalformed("the answer's expires_at is not a string")
    text = value[:-1] + "+00:00" if value.endswith("Z") else value
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        raise ImagePullCredentialMalformed(
            f"the answer's expires_at is not RFC 3339: {value!r}"
        ) from None
    if parsed.tzinfo is None or parsed.tzinfo.utcoffset(parsed) is None:
        raise ImagePullCredentialMalformed(
            f"the answer's expires_at carries no UTC offset: {value!r}"
        )
    return math.floor(parsed.timestamp())


def _checkContentLength(response: httpx.Response) -> None:
    """Refuse an answer whose declared length exceeds the cap, unread."""
    declared = response.headers.get("Content-Length")
    if declared is None:
        return
    try:
        length = int(declared)
    except ValueError:
        raise ImagePullCredentialMalformed(
            "the answer's Content-Length is not an integer"
        ) from None
    if length > MAX_RESPONSE_BYTES:
        raise ImagePullCredentialMalformed(
            f"the answer's Content-Length exceeds {MAX_RESPONSE_BYTES} bytes"
        )


async def _async_readBounded(response: httpx.Response) -> bytes:
    """The answer's body, read only up to `MAX_RESPONSE_BYTES`.

    The read stops at the first chunk that takes the total past the cap, so an
    endless body costs at most the cap plus one chunk.
    """
    body = bytearray()
    async for chunk in response.aiter_bytes():
        body.extend(chunk)
        if len(body) > MAX_RESPONSE_BYTES:
            raise ImagePullCredentialMalformed(
                f"response body exceeds {MAX_RESPONSE_BYTES} bytes"
            )
    return bytes(body)


def _refusalBody(content: bytes) -> tuple[str, str]:
    """`(code, detail)` of the gateway's refusal body, `""` for what is absent."""
    try:
        body = json.loads(content)
    except ValueError:
        return "", ""
    if not isinstance(body, dict):
        return "", ""
    code = body.get("code")
    detail = body.get("detail")
    return (
        code if isinstance(code, str) else "",
        detail if isinstance(detail, str) else "",
    )


def _parseLogin(*, content: bytes, expectedHost: str) -> RegistryLogin:
    """A `200`'s body, checked per design §8.3; `ImagePullCredentialMalformed`
    otherwise."""
    try:
        body = json.loads(content)
    except ValueError:
        raise ImagePullCredentialMalformed("the 200 body is not JSON") from None
    if not isinstance(body, dict):
        raise ImagePullCredentialMalformed("the 200 body is not a JSON object")
    kind = body.get("kind")
    if kind != USERNAME_PASSWORD_KIND:
        raise ImagePullCredentialMalformed(
            f"the answer's kind is {kind!r}, not {USERNAME_PASSWORD_KIND}"
        )
    format_ = body.get("format")
    if format_ != DOCKER_REGISTRY_LOGIN_FORMAT:
        raise ImagePullCredentialMalformed(
            f"the answer's format is {format_!r}, not {DOCKER_REGISTRY_LOGIN_FORMAT}"
        )
    encoded = body.get("payload_base64")
    if not isinstance(encoded, str):
        raise ImagePullCredentialMalformed("the answer's payload_base64 is not a string")
    try:
        raw = base64.b64decode(encoded, validate=True)
    except (binascii.Error, ValueError):
        raise ImagePullCredentialMalformed(
            "the answer's payload_base64 is not base64"
        ) from None
    try:
        payload = json.loads(raw)
    except ValueError:
        raise ImagePullCredentialMalformed("the answer's payload is not JSON") from None
    if not isinstance(payload, dict):
        raise ImagePullCredentialMalformed("the answer's payload is not a JSON object")
    values: dict[str, str] = {}
    for name in ("username", "password", "registry_host"):
        value = payload.get(name)
        if not isinstance(value, str) or not value:
            raise ImagePullCredentialMalformed(
                f"the answer's payload field {name} is not a non-empty string"
            )
        values[name] = value
    if values["registry_host"] != expectedHost:
        raise ImagePullCredentialMalformed(
            f"the answer's registry_host {values['registry_host']!r} is not the "
            f"mapping prefix's host {expectedHost!r}"
        )
    return RegistryLogin(
        username=values["username"],
        password=values["password"],
        registry_host=values["registry_host"],
        expires_at_unix=_parseExpiresAt(body.get("expires_at")),
    )
