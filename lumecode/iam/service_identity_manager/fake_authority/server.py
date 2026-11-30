"""The HTTP surface of the fake identity authority.

Security Controller design §8.7: in `fake` mode a cluster gets a pod that
stands in for the Service Identity Manager. This module is that pod's app.
It wraps one `FakeSimApi` -- the same in-process model the Security
Controller's own tests run against, so a `fake`-mode cluster behaves exactly
the way those tests say it does -- behind routes that mirror the production
paths:

- the **Service Identity Manager frontend** routes of identity design §10.4,
  at the paths, JSON encoding and status codes of
  `//lumecode/iam/service_identity_manager/api/client.py`: the four
  certificate routes and `RESOLVE_WORKLOAD_INCARNATIONS_PATH`, which answers
  `LIVE` for any canonical WORKLOAD principal because this authority deletes
  nothing and trusts every principal (Security Controller design §8.7). That file is the
  contract; the mapping below is its inverse, and the two are checked against
  each other by running the shared scenarios of
  `api/tests/authority_scenarios.py` through the real client against this app.
- the public-key route `lumectl` reads to write the cluster's trust ConfigMap
  (§8.6), plus a health route.

This is the whole of it: there is no Capability Token Service stand-in here.
Job admission in `fake` mode does not go through this binary at all -- the
Security Controller accepts a fixed per-cluster token instead, defined in
Security Controller design §8.7.

It holds one self-signed key, the delegation root, and keeps in-memory state
only. A restart forgets state, not identity. The key is a file, so the anchors
a cluster pinned at deploy still verify what a restarted authority issues; and
a restarted authority recognises the operational tokens it issued -- signed
under its root, over a delegation certificate it issued -- as proof of prior
enrollment, so the Security Controller keeps rotating and certifying without
operator action. That recovery is `FakeSimApi`'s
`recover_enrollment_from_operational_tokens`, set here and nowhere else: the
in-process fake keeps strict Service Identity Manager semantics. A bootstrap
token still enrolls a fresh cluster.

The SIM routes authorize only what `FakeSimApi` already does. That is the
design's choice, not an omission: see `README.md` in this package for the
statement this component is required to make about itself.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Callable
import base64
import binascii
import logging
import uuid

from cryptography.hazmat.primitives.asymmetric.ed25519 import (
    Ed25519PrivateKey,
    Ed25519PublicKey,
)
from cryptography.hazmat.primitives.serialization import Encoding, PublicFormat
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, PlainTextResponse, Response

from lumecode.iam.common.token_env import TokenEnv
from lumecode.iam.http_token_transport.basic_token import (
    TokenAuthorizationError,
    extractBasicToken,
)
from lumecode.iam.service_identity_manager.api.client import (
    ALREADY_CERTIFIED_DIFFERENT_CSR_CODE,
    CERTIFY_INFRASTRUCTURE_PATH,
    CERTIFY_WORKLOAD_PATH,
    ENROLL_PATH,
    KEY_ALREADY_CERTIFIED_CODE,
    NOT_ENROLLED_CODE,
    RESOLVE_WORKLOAD_INCARNATIONS_PATH,
    ROTATE_PATH,
)
from lumecode.iam.service_identity_manager.api.contract import (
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
    Unauthorized,
    WorkloadIncarnation,
    WorkloadIncarnationEnded,
)
from lumecode.iam.service_identity_manager.api.fake import FakeSimApi

__all__ = [
    "ANCHORS_PATH",
    "FakeAuthorityConfig",
    "HEALTH_PATH",
    "createApp",
]

logger = logging.getLogger(__name__)

ANCHORS_PATH = "/v1/anchors"
HEALTH_PATH = "/healthz"

BAD_REQUEST_CODE = "BAD_REQUEST"


@dataclass(frozen=True)
class FakeAuthorityConfig:
    """Everything the fake authority is, which is one key and one cluster.

    `root_key` is the delegation issuer the `FakeSimApi` signs certificates
    with, and whose public half is served at `ANCHORS_PATH` as the
    `sim-anchors.pem` trust material. It comes from a file so that a restart of
    this pod does not invalidate trust material a cluster already pinned.

    One cluster, registered at startup: this authority serves the cluster it
    was deployed for and nothing else. It is `lumectl` that decides which one,
    the same way Cluster Manager decides in `lumesof` mode, and a request
    naming any other cluster is a misconfiguration rather than a request to
    grow a second tenant.

    `token_env` is what `auth-simapi` reads for these routes (unified design
    §4.5): SIM's issuer, the one `iss` a bearer may carry and the `iss` of the
    tokens it mints; the `services` audience, the one `aud` the five cluster
    routes accept (SIM design §5; unified design §4.4); and the ordinary
    audience of its audience table. In a `fake`-mode cluster these are the
    fake set the renderer gives the Security Controller beside it.
    """

    cluster_id: uuid.UUID
    organization_id: uuid.UUID
    root_key: Ed25519PrivateKey
    token_env: TokenEnv


def anchorsPem(public_key: Ed25519PublicKey) -> str:
    """The root public key as the `PUBLIC KEY` PEM block anchors are read from."""
    return public_key.public_bytes(
        Encoding.PEM, PublicFormat.SubjectPublicKeyInfo
    ).decode("ascii")


def createApp(
    *,
    config: FakeAuthorityConfig,
    clock: Callable[[], datetime] | None = None,
) -> FastAPI:
    """Build the app, with its single cluster already registered.

    `clock` is injected so a test can pin time; the binary leaves it unset and
    the fake reads the wall clock, which is what a pod in a developer's cluster
    needs.
    """
    resolvedClock = clock or (lambda: datetime.now(timezone.utc))
    sim = FakeSimApi(
        clock=resolvedClock,
        issuer_key=config.root_key,
        # A pod reschedule must not brick identity on the cluster: see the
        # module docstring and `FakeSimApi.__init__`.
        recover_enrollment_from_operational_tokens=True,
        token_env=config.token_env,
    )
    sim.registerCluster(config.cluster_id, config.organization_id)

    app = FastAPI(title="Fake identity authority", docs_url=None, redoc_url=None)
    app.state.sim = sim
    app.state.config = config

    @app.post(ENROLL_PATH)
    async def enrollSecurityController(request: Request) -> Response:
        return await _async_certificateRoute(
            request,
            path=ENROLL_PATH,
            call=lambda token, body: sim.async_enrollSecurityController(
                bearer_token=token,
                request=EnrollSecurityControllerRequest(
                    cluster_id=_readUuid(body, "cluster_id"),
                    csr_der=_readBytes(body, "csr_der"),
                ),
            ),
        )

    @app.post(ROTATE_PATH)
    async def rotateSecurityController(request: Request) -> Response:
        return await _async_certificateRoute(
            request,
            path=ROTATE_PATH,
            call=lambda token, body: sim.async_rotateSecurityController(
                bearer_token=token,
                request=RotateSecurityControllerRequest(
                    cluster_id=_readUuid(body, "cluster_id"),
                    csr_der=_readBytes(body, "csr_der"),
                ),
            ),
        )

    @app.post(CERTIFY_INFRASTRUCTURE_PATH)
    async def certifyInfrastructureKey(request: Request) -> Response:
        return await _async_certificateRoute(
            request,
            path=CERTIFY_INFRASTRUCTURE_PATH,
            call=lambda token, body: sim.async_certifyInfrastructureKey(
                bearer_token=token,
                request=CertifyInfrastructureKeyRequest(
                    target_principal=_readString(body, "target_principal"),
                    csr_der=_readBytes(body, "csr_der"),
                    idempotency_key=_readString(body, "idempotency_key"),
                ),
            ),
        )

    @app.post(CERTIFY_WORKLOAD_PATH)
    async def certifyWorkloadKey(request: Request) -> Response:
        return await _async_certificateRoute(
            request,
            path=CERTIFY_WORKLOAD_PATH,
            call=lambda token, body: sim.async_certifyWorkloadKey(
                bearer_token=token,
                request=CertifyWorkloadKeyRequest(
                    workload_principal=_readString(body, "workload_principal"),
                    csr_der=_readBytes(body, "csr_der"),
                    idempotency_key=_readString(body, "idempotency_key"),
                    expected_identity_uuid=_readOptionalUuid(
                        body, "expected_identity_uuid"
                    ),
                ),
            ),
        )

    @app.post(RESOLVE_WORKLOAD_INCARNATIONS_PATH)
    async def resolveWorkloadIncarnations(request: Request) -> Response:
        return await _async_certificateRoute(
            request,
            path=RESOLVE_WORKLOAD_INCARNATIONS_PATH,
            call=lambda token, body: sim.async_resolveWorkloadIncarnations(
                bearer_token=token,
                request=ResolveWorkloadIncarnationsRequest(
                    workload_principals=_readStringList(body, "workload_principals"),
                ),
            ),
            render=_incarnationsBody,
        )

    @app.get(ANCHORS_PATH)
    async def anchorsRoute() -> Response:
        return PlainTextResponse(
            status_code=200, content=anchorsPem(config.root_key.public_key())
        )

    @app.get(HEALTH_PATH)
    async def healthRoute() -> Response:
        return JSONResponse(status_code=200, content={"status": "ok"})

    return app


# ------------------------------------------------------------------- internals


class _BadRequest(Exception):
    """A body this route could not read. Answered as 400, never as 409 or 5xx."""


def _issuedCertificateBody(issued: IssuedCertificate) -> dict[str, Any]:
    return {
        "certificate_der": base64.b64encode(issued.certificate_der).decode("ascii"),
        "issued_at": issued.issued_at.isoformat(),
        "expires_at": issued.expires_at.isoformat(),
    }


def _incarnationsBody(incarnations: list[WorkloadIncarnation]) -> dict[str, Any]:
    """The resolve route's `200` body (`api/client.py`): `identity_uuid` only
    for a `LIVE` principal."""
    entries = []
    for incarnation in incarnations:
        entry = {
            "workload_principal": incarnation.workload_principal,
            "state": incarnation.state.value,
        }
        if incarnation.identity_uuid is not None:
            entry["identity_uuid"] = str(incarnation.identity_uuid)
        entries.append(entry)
    return {"incarnations": entries}


async def _async_certificateRoute(
    request: Request,
    *,
    path: str,
    call: Callable[[str, dict[str, Any]], Any],
    render: Callable[[Any], dict[str, Any]] = _issuedCertificateBody,
) -> Response:
    """Run one Service Identity Manager route and map its outcome to a status.

    `render` is the `200` body of what `call` returned: the issued
    certificate on the four certificate routes, the answers on the resolve
    route, whose refusals map exactly as theirs do.

    The mapping is the inverse of `_interpretResponse` in the client, and it is
    written here rather than derived so that both directions are readable on
    their own: `Unauthorized` is the status `FakeSimApi` raised it with -- 401
    `UNAUTHORIZED` for a refused bearer, 403 `FORBIDDEN` for a valid one refused
    by policy, the codes the real frontend answers (SIM design §12) -- and 401
    when it names none; the three conflict outcomes are 409 with
    the code the client switches on, and every other `SimApiError` is a 400 the
    client turns back into a plain `SimApiError` -- terminal, not retried.
    `WorkloadIncarnationEnded` is a 409 with its code: `FakeSimApi` deletes
    nothing, so the only one it raises is `IDENTITY_UUID_MISMATCH`, never
    the `403 WORKLOAD_NOT_ACTIVE` SIM can also answer.
    """
    token = _readToken(request)
    if token is None:
        return _unauthorized(path=path, message="no usable token was presented")
    try:
        body = await _async_readJsonObject(request)
        result = await call(token, body)
    except _BadRequest as error:
        return _badRequest(path=path, message=str(error))
    except Unauthorized as error:
        return _unauthorized(
            path=path, message=str(error), status=error.status or 401
        )
    except AlreadyCertifiedDifferentCsr as error:
        return _conflict(
            path=path, code=ALREADY_CERTIFIED_DIFFERENT_CSR_CODE, message=str(error)
        )
    except NotEnrolled as error:
        return _conflict(path=path, code=NOT_ENROLLED_CODE, message=str(error))
    except KeyAlreadyCertified as error:
        return _conflict(
            path=path, code=KEY_ALREADY_CERTIFIED_CODE, message=str(error)
        )
    except WorkloadIncarnationEnded as error:
        return _conflict(path=path, code=error.code, message=error.detail)
    except SimApiError as error:
        return _badRequest(path=path, message=str(error))
    except LookupError as error:
        # `FakeSimApi` raises this for a cluster it was never told about. This
        # authority registers exactly the one cluster it was deployed for, so
        # that is a caller pointed at the wrong authority, not a transient
        # fault: 400 makes the client treat it as terminal instead of retrying
        # a request that can never succeed here.
        return _badRequest(path=path, message=str(error))

    return JSONResponse(status_code=200, content=render(result))


def _readToken(request: Request) -> str | None:
    """The token in the `Authorization` header, or `None` if none is usable.

    When any `Authorization` value is Basic, the header is read only as
    `_token` Basic (`lumecode/iam/HTTP_TOKEN_TRANSPORT_DESIGN.md` §2), as
    sim-api reads it: every value goes to `extractBasicToken`, which refuses a
    second header of any scheme beside it and every malformed credential.
    Otherwise it is read as `Bearer` exactly as before `_token` Basic existed:
    the first value, scheme case-insensitive, stripped.
    """
    values = request.headers.getlist("authorization")
    if not values:
        return None
    if any(_isBasicScheme(value) for value in values):
        try:
            return extractBasicToken(values, acceptAnyUsername=False)
        except TokenAuthorizationError:
            return None
    header = values[0]
    scheme, _, value = header.partition(" ")
    if scheme.lower() != "bearer" or not value.strip():
        return None
    return value.strip()


def _isBasicScheme(value: str) -> bool:
    lowered = value.lower()
    return lowered == "basic" or lowered.startswith("basic ")


async def _async_readJsonObject(request: Request) -> dict[str, Any]:
    try:
        body = await request.json()
    except ValueError as error:
        raise _BadRequest(f"the request body is not JSON: {error}") from error
    if not isinstance(body, dict):
        raise _BadRequest("the request body is not a JSON object")
    return body


def _readField(body: dict[str, Any], field: str) -> Any:
    if field not in body:
        raise _BadRequest(f"the request body has no {field!r} field")
    return body[field]


def _readString(body: dict[str, Any], field: str) -> str:
    value = _readField(body, field)
    if not isinstance(value, str) or not value:
        raise _BadRequest(f"{field!r} must be a non-empty string")
    return value


def _readStringList(body: dict[str, Any], field: str) -> tuple[str, ...]:
    """A JSON list of non-empty strings; an empty list is the authority's to
    refuse."""
    value = _readField(body, field)
    if not isinstance(value, list) or not all(
        isinstance(item, str) and item for item in value
    ):
        raise _BadRequest(f"{field!r} must be a list of non-empty strings")
    return tuple(value)


def _readUuid(body: dict[str, Any], field: str) -> uuid.UUID:
    value = _readString(body, field)
    try:
        return uuid.UUID(value)
    except ValueError as error:
        raise _BadRequest(f"{field!r} is not a UUID: {error}") from error


def _readOptionalUuid(body: dict[str, Any], field: str) -> uuid.UUID | None:
    """Absent is `None`; present, a canonical (lower-case, hyphenated) UUID
    string, as SIM requires of `expected_identity_uuid`."""
    if field not in body:
        return None
    parsed = _readUuid(body, field)
    if str(parsed) != body[field]:
        raise _BadRequest(f"{field!r} is not a canonical UUID string")
    return parsed


def _readBytes(body: dict[str, Any], field: str) -> bytes:
    value = _readString(body, field)
    try:
        return base64.b64decode(value, validate=True)
    except (ValueError, binascii.Error) as error:
        raise _BadRequest(f"{field!r} is not standard base64: {error}") from error


def _unauthorized(*, path: str, message: str, status: int = 401) -> Response:
    """A refusal, as the real frontend answers it: `401 UNAUTHORIZED` for the
    bearer itself, `403 FORBIDDEN` for a valid bearer refused by policy."""
    logger.info("%s refused a credential (HTTP %s): %s", path, status, message)
    code = "FORBIDDEN" if status == 403 else "UNAUTHORIZED"
    return JSONResponse(status_code=status, content={"code": code})


def _conflict(*, path: str, code: str, message: str) -> Response:
    logger.info("%s answered %s: %s", path, code, message)
    return JSONResponse(status_code=409, content={"code": code, "message": message})


def _badRequest(*, path: str, message: str) -> Response:
    logger.info("%s answered %s: %s", path, BAD_REQUEST_CODE, message)
    return JSONResponse(
        status_code=400, content={"code": BAD_REQUEST_CODE, "message": message}
    )
