"""An `httpx` client for the Service Identity Manager API frontend.

This is the network implementation of the `SimApi` protocol defined in
`contract.py`, shared by every caller of the Service Identity Manager. The
routes, the JSON encoding, and the error codes here are the **proposal** the
Service Identity Manager owner reviews; identity design section 10.4 records
the same shape. If review changes them, this module, the fake, and that design
section change together.

Encoding rules, so both sides can be written from this file alone:

- a JSON body key is the dataclass field name, unchanged, so the four routes
  carry exactly `cluster_id`/`csr_der` (enroll, rotate),
  `target_principal`/`csr_der`/`idempotency_key` (infrastructure certify), and
  `workload_principal`/`csr_der`/`idempotency_key` (workload certify), which
  also carries `expected_identity_uuid` when the request sets it and omits
  the key when it is `None`;
- a `bytes` field is standard base64 (`base64.b64encode`) in a JSON string;
- a `uuid.UUID` field is its canonical hyphenated string;
- authentication is `Authorization: Basic <base64("_token:" + token)>`
  (standard alphabet, padded, the token as UTF-8);
- a certificate route's `200` body is `{"certificate_der": <base64>,
  "issued_at": <ISO 8601 with offset>, "expires_at": <ISO 8601 with offset>}`.
  Timestamps must carry an offset: a naive timestamp is ambiguous and is
  rejected rather than guessed;
- the resolve route (`RESOLVE_WORKLOAD_INCARNATIONS_PATH`, SIM design §5, §8)
  posts `{"workload_principals": [<principal>, ...]}` and its `200` body is
  `{"incarnations": [{"workload_principal": <principal>, "state": "LIVE" |
  "NOT_FOUND" | "NOT_ACTIVE", "identity_uuid": <UUID, for LIVE only>}, ...]}`,
  one entry per requested principal in request order; any other `200` body,
  including one that answers other principals or another order, is a plain
  `SimApiError`. Its refusals map as a certify route's below, without the
  workload route's incarnation codes;
- a refusal's body is `{"code": <CODE>, "message": <detail>}`. On the workload
  certify route alone, a `403` whose `code` is `WORKLOAD_NOT_ACTIVE` and a
  `409 IDENTITY_UUID_MISMATCH` are `WorkloadIncarnationEnded` (SIM design
  §12); every other `401` and `403` is `Unauthorized`, carrying that status
  in `status`, and `409 IDENTITY_UUID_REQUIRED` is the plain `SimApiError` of
  any `409` code this client does not name.

Nothing here logs a bearer token, a CSR, or key material.
"""

from __future__ import annotations

from datetime import datetime
from typing import Any, NoReturn, Optional
import base64
import binascii
import logging
import uuid

import httpx

# The route constants live in `contract.py` and are re-exported here.
from lumecode.iam.service_identity_manager.api.contract import (
    CERTIFY_INFRASTRUCTURE_PATH,
    CERTIFY_WORKLOAD_PATH,
    ENROLL_PATH,
    RESOLVE_WORKLOAD_INCARNATIONS_PATH,
    ROTATE_PATH,
    AlreadyCertifiedDifferentCsr,
    CertifyInfrastructureKeyRequest,
    CertifyWorkloadKeyRequest,
    EnrollSecurityControllerRequest,
    IssuedCertificate,
    KeyAlreadyCertified,
    NotEnrolled,
    ResolveWorkloadIncarnationsRequest,
    RotateSecurityControllerRequest,
    SimApiError,
    TransientSimApiError,
    Unauthorized,
    WorkloadIncarnation,
    WorkloadIncarnationEnded,
    WorkloadIncarnationState,
)

logger = logging.getLogger(__name__)

ALREADY_CERTIFIED_DIFFERENT_CSR_CODE = "ALREADY_CERTIFIED_DIFFERENT_CSR"
NOT_ENROLLED_CODE = "NOT_ENROLLED"
KEY_ALREADY_CERTIFIED_CODE = "KEY_ALREADY_CERTIFIED"
WORKLOAD_NOT_ACTIVE_CODE = WorkloadIncarnationEnded.WORKLOAD_NOT_ACTIVE
IDENTITY_UUID_MISMATCH_CODE = WorkloadIncarnationEnded.IDENTITY_UUID_MISMATCH

_DEFAULT_TIMEOUT_SECONDS = 10.0


class HttpxSimApiClient:
    """A `SimApi` that speaks HTTP to the Service Identity Manager frontend."""

    def __init__(
        self,
        *,
        base_url: str,
        timeout_seconds: float = _DEFAULT_TIMEOUT_SECONDS,
        client: Optional[httpx.AsyncClient] = None,
    ) -> None:
        self._baseUrl = base_url
        self._timeoutSeconds = timeout_seconds
        self._client = client or httpx.AsyncClient(
            base_url=base_url, timeout=timeout_seconds
        )

    async def async_close(self) -> None:
        """Close the underlying connection pool."""
        await self._client.aclose()

    # ------------------------------------------------------------------ SimApi

    async def async_enrollSecurityController(
        self, *, bearer_token: str, request: EnrollSecurityControllerRequest
    ) -> IssuedCertificate:
        return await self._async_post(
            path=ENROLL_PATH,
            bearer_token=bearer_token,
            body={
                "cluster_id": str(request.cluster_id),
                "csr_der": _encodeBytes(request.csr_der),
            },
        )

    async def async_rotateSecurityController(
        self, *, bearer_token: str, request: RotateSecurityControllerRequest
    ) -> IssuedCertificate:
        return await self._async_post(
            path=ROTATE_PATH,
            bearer_token=bearer_token,
            body={
                "cluster_id": str(request.cluster_id),
                "csr_der": _encodeBytes(request.csr_der),
            },
        )

    async def async_certifyInfrastructureKey(
        self, *, bearer_token: str, request: CertifyInfrastructureKeyRequest
    ) -> IssuedCertificate:
        return await self._async_post(
            path=CERTIFY_INFRASTRUCTURE_PATH,
            bearer_token=bearer_token,
            body={
                "target_principal": request.target_principal,
                "csr_der": _encodeBytes(request.csr_der),
                "idempotency_key": request.idempotency_key,
            },
        )

    async def async_certifyWorkloadKey(
        self, *, bearer_token: str, request: CertifyWorkloadKeyRequest
    ) -> IssuedCertificate:
        body = {
            "workload_principal": request.workload_principal,
            "csr_der": _encodeBytes(request.csr_der),
            "idempotency_key": request.idempotency_key,
        }
        if request.expected_identity_uuid is not None:
            body["expected_identity_uuid"] = str(request.expected_identity_uuid)
        return await self._async_post(
            path=CERTIFY_WORKLOAD_PATH, bearer_token=bearer_token, body=body
        )

    async def async_resolveWorkloadIncarnations(
        self, *, bearer_token: str, request: ResolveWorkloadIncarnationsRequest
    ) -> list[WorkloadIncarnation]:
        path = RESOLVE_WORKLOAD_INCARNATIONS_PATH
        response = await self._async_send(
            path=path,
            bearer_token=bearer_token,
            body={"workload_principals": list(request.workload_principals)},
        )
        if response.status_code != 200:
            _raiseForRefusal(path=path, response=response)
        return _parseIncarnations(
            path=path, response=response, requested=request.workload_principals
        )

    # ----------------------------------------------------------------- private

    async def _async_post(
        self, *, path: str, bearer_token: str, body: dict[str, Any]
    ) -> IssuedCertificate:
        response = await self._async_send(path=path, bearer_token=bearer_token, body=body)
        return _interpretResponse(path=path, response=response)

    async def _async_send(
        self, *, path: str, bearer_token: str, body: dict[str, Any]
    ) -> httpx.Response:
        try:
            response = await self._client.post(
                path,
                json=body,
                headers={
                    "Authorization": "Basic "
                    + base64.b64encode(
                        f"_token:{bearer_token}".encode("utf-8")
                    ).decode("ascii")
                },
            )
        except (
            httpx.TimeoutException,
            httpx.ConnectError,
            httpx.RemoteProtocolError,
        ) as error:
            # The request may or may not have been applied. Every route the
            # Security Controller calls is idempotent, so a retry is safe.
            raise TransientSimApiError(
                f"{path} did not complete: {type(error).__name__}: {error}"
            ) from error
        return response


def _encodeBytes(value: bytes) -> str:
    return base64.b64encode(value).decode("ascii")


def _interpretResponse(*, path: str, response: httpx.Response) -> IssuedCertificate:
    """Map one HTTP response onto the contract's return type or exceptions."""
    if response.status_code == 200:
        return _parseIssuedCertificate(path=path, response=response)
    _raiseForRefusal(path=path, response=response)


def _raiseForRefusal(*, path: str, response: httpx.Response) -> NoReturn:
    """Map one non-`200` response onto the contract's exceptions."""
    status = response.status_code
    if path == CERTIFY_WORKLOAD_PATH and status in (403, 409):
        code, message = _errorBody(response)
        if (status, code) in (
            (403, WORKLOAD_NOT_ACTIVE_CODE),
            (409, IDENTITY_UUID_MISMATCH_CODE),
        ):
            raise WorkloadIncarnationEnded(code, message or f"{path} returned HTTP {status}")
    if status in (401, 403):
        raise Unauthorized(
            f"{path} rejected the token with HTTP {status}", status=status
        )
    if status == 409:
        code, _ = _errorBody(response)
        if code == ALREADY_CERTIFIED_DIFFERENT_CSR_CODE:
            raise AlreadyCertifiedDifferentCsr(
                f"{path} reports the identity is committed to another key"
            )
        if code == NOT_ENROLLED_CODE:
            raise NotEnrolled(f"{path} reports no initial certificate exists")
        if code == KEY_ALREADY_CERTIFIED_CODE:
            raise KeyAlreadyCertified(
                f"{path} reports the public key has been certified before"
            )
        raise SimApiError(
            f"{path} returned HTTP 409 with an unrecognised code {code!r}"
        )
    if 500 <= status <= 599:
        raise TransientSimApiError(f"{path} returned HTTP {status}")
    if status in (408, 429):
        # A request timeout and "too many requests" both say *try again*, and
        # every route the Security Controller calls is idempotent, so a retry
        # is safe -- the same reasoning as the timeout mapping in `_async_post`.
        raise TransientSimApiError(f"{path} returned HTTP {status}")
    # A missing route, any other unexpected status, or a malformed body is not
    # knowably transient, so it stays a plain `SimApiError` and stays visible.
    raise SimApiError(f"{path} returned unexpected HTTP {status}")


def _errorBody(response: httpx.Response) -> tuple[Optional[str], Optional[str]]:
    """A refusal body's `code` and `message`, each `None` when absent or not a string."""
    try:
        body = response.json()
    except ValueError:
        return None, None
    if not isinstance(body, dict):
        return None, None
    code = body.get("code")
    message = body.get("message")
    return (
        code if isinstance(code, str) else None,
        message if isinstance(message, str) else None,
    )


def _parseIssuedCertificate(
    *, path: str, response: httpx.Response
) -> IssuedCertificate:
    try:
        body = response.json()
    except ValueError as error:
        raise SimApiError(f"{path} returned a body that is not JSON: {error}")
    if not isinstance(body, dict):
        raise SimApiError(f"{path} returned a JSON body that is not an object")
    return IssuedCertificate(
        certificate_der=_decodeBytes(path=path, body=body, field="certificate_der"),
        issued_at=_decodeTimestamp(path=path, body=body, field="issued_at"),
        expires_at=_decodeTimestamp(path=path, body=body, field="expires_at"),
    )


def _parseIncarnations(
    *, path: str, response: httpx.Response, requested: tuple[str, ...]
) -> list[WorkloadIncarnation]:
    """The resolve route's `200` body: one well-formed answer per requested
    principal, in request order (module docstring)."""
    try:
        body = response.json()
    except ValueError as error:
        raise SimApiError(f"{path} returned a body that is not JSON: {error}")
    if not isinstance(body, dict):
        raise SimApiError(f"{path} returned a JSON body that is not an object")
    entries = _requireField(path=path, body=body, field="incarnations")
    if not isinstance(entries, list):
        raise SimApiError(f"{path} returned 'incarnations' that is not a list")
    answered = [_parseIncarnation(path=path, entry=entry) for entry in entries]
    if [incarnation.workload_principal for incarnation in answered] != list(requested):
        raise SimApiError(
            f"{path} answered {len(answered)} principals that are not the "
            f"{len(requested)} requested, in request order"
        )
    return answered


def _parseIncarnation(*, path: str, entry: Any) -> WorkloadIncarnation:
    if not isinstance(entry, dict):
        raise SimApiError(f"{path} returned an incarnation that is not an object")
    principal = _requireField(path=path, body=entry, field="workload_principal")
    if not isinstance(principal, str):
        raise SimApiError(f"{path} returned 'workload_principal' that is not a string")
    rawState = _requireField(path=path, body=entry, field="state")
    try:
        state = WorkloadIncarnationState(rawState)
    except ValueError:
        raise SimApiError(f"{path} returned an unknown incarnation state {rawState!r}") from None
    if state is not WorkloadIncarnationState.LIVE:
        if "identity_uuid" in entry:
            raise SimApiError(f"{path} returned an identity_uuid for a {state.value} principal")
        return WorkloadIncarnation(workload_principal=principal, state=state)
    rawUuid = _requireField(path=path, body=entry, field="identity_uuid")
    if not isinstance(rawUuid, str):
        raise SimApiError(f"{path} returned 'identity_uuid' that is not a string")
    try:
        identityUuid = uuid.UUID(rawUuid)
    except ValueError:
        raise SimApiError(f"{path} returned 'identity_uuid' that is not a UUID") from None
    return WorkloadIncarnation(
        workload_principal=principal, state=state, identity_uuid=identityUuid
    )


def _requireField(*, path: str, body: dict[str, Any], field: str) -> Any:
    if field not in body:
        raise SimApiError(f"{path} returned a body with no {field!r} field")
    return body[field]


def _decodeBytes(*, path: str, body: dict[str, Any], field: str) -> bytes:
    value = _requireField(path=path, body=body, field=field)
    if not isinstance(value, str):
        raise SimApiError(f"{path} returned {field!r} that is not a base64 string")
    try:
        return base64.b64decode(value, validate=True)
    except (binascii.Error, ValueError) as error:
        raise SimApiError(f"{path} returned {field!r} that is not base64: {error}")


def _decodeTimestamp(*, path: str, body: dict[str, Any], field: str) -> datetime:
    value = _requireField(path=path, body=body, field=field)
    if not isinstance(value, str):
        raise SimApiError(f"{path} returned {field!r} that is not a timestamp string")
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError as error:
        raise SimApiError(f"{path} returned {field!r} that is not ISO 8601: {error}")
    if parsed.tzinfo is None or parsed.tzinfo.utcoffset(parsed) is None:
        # A certificate lifetime compared against the wrong zone would renew
        # too late; guessing UTC here would hide the frontend's bug.
        raise SimApiError(
            f"{path} returned {field!r} without a UTC offset: {value!r}"
        )
    return parsed
