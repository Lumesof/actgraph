"""A stand-in for `cluster-manager-api`'s two origin certificate routes, for tests.

Cluster Manager's side of the origin pull (boundary design §7) as the
Security Controller sees it over HTTP, with the same routes, bodies and
`{code, detail}` refusals the gateway serves (`gateway/gateway_app.py`,
`gateway/cm_client.py` at #7972):

- `POST /api/v1/clusters/{id}/origin-csr` stores the request keyed on the
  CSR's hash, idempotently, superseding the cluster's other unissued
  requests, after Cluster Manager's CSR check (one DNS SAN equal to the
  derived hostname, any CN equal to it, EC P-256);
- `GET /api/v1/clusters/{id}/origin-certificate/{hash}` answers 404 for an
  unknown hash, `PENDING` for `pending_polls` polls, then `ISSUED` with a
  chain a test CA signed over the CSR's key.

Every request's token is read from `Authorization` by the real shared parser
(`extractBasicToken`, strict `_token` Basic, HTTP token transport design §2),
the one form the Security Controller sends; anything else is a 401. The real
gateway still accepts `Bearer` as well until step 4 of that design's §9; the
stand-in does not, so a client that regressed to it fails here. The token is
then handed to `verify_bearer`, which raises to refuse; a refused token is a
401, as an unverifiable token is at Cluster Manager.
Tests script refusals per route (`queueRefusal`), can make the next
issuance certify a key other than the CSR's (`issue_for_foreign_key`), and
can date a leaf's `notBefore` ahead of the clock (`not_before_offset`).

The same `handle` serves both transports this package's tests need: a raw ASGI
app (`asgiApp`) for uvicorn over a Unix socket, and an `httpx.MockTransport`
handler (`mockTransportHandler`) for tests whose lock carries no server.
No web framework, so neither adds a PyPI requirement beyond `httpx`.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Any, Callable, Optional
import base64
import binascii
import hashlib
import json
import re
import uuid

import httpx
from cryptography import x509
from cryptography.hazmat.primitives import hashes
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.hazmat.primitives.serialization import Encoding
from cryptography.x509.oid import ExtendedKeyUsageOID, NameOID

from lumecode.iam.http_token_transport.basic_token import (
    TokenAuthorizationError,
    extractBasicToken,
)

ROUTE_SUBMIT = "submit"
ROUTE_RETRIEVE = "retrieve"

_SUBMIT_PATH = re.compile(r"^/api/v1/clusters/(?P<cluster>[^/]+)/origin-csr$")
_RETRIEVE_PATH = re.compile(
    r"^/api/v1/clusters/(?P<cluster>[^/]+)/origin-certificate/(?P<hash>[^/]+)$"
)


@dataclass(frozen=True)
class Refusal:
    status: int
    code: str
    detail: str


@dataclass
class _Request:
    csr_der: bytes
    polls: int = 0
    chain_pem: Optional[str] = None


@dataclass(frozen=True)
class RecordedCall:
    route: str
    bearer: str
    csr_hash: str
    # The request's raw query string; the routes take no query parameters.
    query: str = ""
    # Every `Authorization` value the request carried, in order.
    authorization: tuple[str, ...] = ()


def _selfSignedCa(name: str, key: ec.EllipticCurvePrivateKey, now: datetime) -> x509.Certificate:
    subject = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, name)])
    return (
        x509.CertificateBuilder()
        .subject_name(subject)
        .issuer_name(subject)
        .public_key(key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - timedelta(days=1))
        .not_valid_after(now + timedelta(days=3650))
        .add_extension(x509.BasicConstraints(ca=True, path_length=None), critical=True)
        .sign(key, hashes.SHA256())
    )


@dataclass
class OriginTestIssuer:
    """The issuing half: requests by hash and a test CA."""

    cluster_id: uuid.UUID
    hostname: str
    clock: Callable[[], datetime]
    verify_bearer: Callable[[str], None]
    lifetime: timedelta = timedelta(days=90)
    pending_polls: int = 1
    issue_for_foreign_key: bool = False
    not_before_offset: timedelta = timedelta(0)
    requests: dict[str, _Request] = field(default_factory=dict)
    calls: list[RecordedCall] = field(default_factory=list)
    _refusals: dict[str, list[Refusal]] = field(default_factory=dict)

    def __post_init__(self) -> None:
        now = self.clock()
        self._rootKey = ec.generate_private_key(ec.SECP256R1())
        self._root = _selfSignedCa("origin test root", self._rootKey, now)
        self._intermediateKey = ec.generate_private_key(ec.SECP256R1())
        self._intermediate = (
            x509.CertificateBuilder()
            .subject_name(x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "origin test intermediate")]))
            .issuer_name(self._root.subject)
            .public_key(self._intermediateKey.public_key())
            .serial_number(x509.random_serial_number())
            .not_valid_before(now - timedelta(days=1))
            .not_valid_after(now + timedelta(days=3650))
            .add_extension(x509.BasicConstraints(ca=True, path_length=0), critical=True)
            .sign(self._rootKey, hashes.SHA256())
        )

    # ------------------------------------------------------------ scripting

    def queueRefusal(self, route: str, *, status: int, code: str, detail: str = "") -> None:
        """Refuse the next call to `route` with this answer."""
        self._refusals.setdefault(route, []).append(Refusal(status=status, code=code, detail=detail))

    def forget(self, csr_hash: str) -> None:
        """Discard a request, as retention or loss of qualification does."""
        self.requests.pop(csr_hash, None)

    def callsTo(self, route: str) -> list[RecordedCall]:
        return [call for call in self.calls if call.route == route]

    # -------------------------------------------------------------- serving

    def handle(
        self, *, method: str, path: str, query: str, authorization: list[str], body: bytes
    ) -> tuple[int, dict[str, Any]]:
        submit = _SUBMIT_PATH.match(path)
        retrieve = _RETRIEVE_PATH.match(path)
        if method == "POST" and submit:
            route, match = ROUTE_SUBMIT, submit
        elif method == "GET" and retrieve:
            route, match = ROUTE_RETRIEVE, retrieve
        else:
            return 404, {"detail": "Not Found"}
        try:
            bearer = extractBasicToken(authorization, acceptAnyUsername=False)
        except TokenAuthorizationError as error:
            return 401, {"code": "UNAUTHENTICATED", "detail": f"_token Basic required: {error}"}
        try:
            self.verify_bearer(bearer)
        except Exception as error:  # noqa: BLE001 - any refusal is a 401
            return 401, {"code": "UNAUTHENTICATED", "detail": f"token refused: {error}"}
        if match.group("cluster") != str(self.cluster_id):
            return 403, {"code": "PERMISSION_DENIED", "detail": "another cluster"}
        sent = tuple(authorization)
        if route == ROUTE_SUBMIT:
            return self._submit(bearer=bearer, authorization=sent, body=body)
        return self._retrieve(
            bearer=bearer, authorization=sent, csr_hash=match.group("hash"), query=query
        )

    def _popRefusal(self, route: str) -> Optional[Refusal]:
        queued = self._refusals.get(route)
        return queued.pop(0) if queued else None

    def _submit(
        self, *, bearer: str, authorization: tuple[str, ...], body: bytes
    ) -> tuple[int, dict[str, Any]]:
        try:
            csrDer = base64.b64decode(json.loads(body)["csr_der_base64"], validate=True)
        except (ValueError, KeyError, TypeError, binascii.Error):
            return 400, {"code": "INVALID_ARGUMENT", "detail": "csr_der_base64 is not base64"}
        csrHash = hashlib.sha256(csrDer).hexdigest()
        self.calls.append(
            RecordedCall(
                route=ROUTE_SUBMIT, bearer=bearer, csr_hash=csrHash, authorization=authorization
            )
        )
        refusal = self._popRefusal(ROUTE_SUBMIT)
        if refusal is not None:
            return refusal.status, {"code": refusal.code, "detail": refusal.detail}
        problem = self._checkCsr(csrDer)
        if problem is not None:
            return 400, {"code": "INVALID_ARGUMENT", "detail": problem}
        if csrHash not in self.requests:
            # A newer CSR supersedes the cluster's unissued requests.
            for other in [h for h, r in self.requests.items() if r.chain_pem is None]:
                del self.requests[other]
            self.requests[csrHash] = _Request(csr_der=csrDer)
        return 200, {"csr_hash": csrHash}

    def _retrieve(
        self, *, bearer: str, authorization: tuple[str, ...], csr_hash: str, query: str
    ) -> tuple[int, dict[str, Any]]:
        self.calls.append(
            RecordedCall(
                route=ROUTE_RETRIEVE,
                bearer=bearer,
                csr_hash=csr_hash,
                query=query,
                authorization=authorization,
            )
        )
        refusal = self._popRefusal(ROUTE_RETRIEVE)
        if refusal is not None:
            return refusal.status, {"code": refusal.code, "detail": refusal.detail}
        request = self.requests.get(csr_hash)
        if request is None:
            return 404, {"code": "NOT_FOUND", "detail": "no such origin request"}
        if request.chain_pem is None and request.polls < self.pending_polls:
            request.polls += 1
            return 200, {"status": "PENDING", "chain_pem": ""}
        if request.chain_pem is None:
            request.chain_pem = self._issue(request.csr_der)
        return 200, {"status": "ISSUED", "chain_pem": request.chain_pem}

    def _checkCsr(self, csr_der: bytes) -> Optional[str]:
        """The rules of Cluster Manager's `checkOriginCsr` this suite relies on."""
        try:
            csr = x509.load_der_x509_csr(csr_der)
        except ValueError:
            return "csr_der_unparsable: not a DER PKCS#10 request"
        if not csr.is_signature_valid:
            return "csr_signature_invalid: the request's signature does not verify"
        try:
            entries = list(csr.extensions.get_extension_for_class(x509.SubjectAlternativeName).value)
        except x509.ExtensionNotFound:
            return "san_extension_required: no subjectAltName extension"
        if len(entries) != 1 or not isinstance(entries[0], x509.DNSName):
            return "san_exactly_one_entry: need exactly one DNS name"
        if entries[0].value != self.hostname:
            return f"san_equals_origin_hostname: {entries[0].value!r}"
        for attribute in csr.subject.get_attributes_for_oid(NameOID.COMMON_NAME):
            if attribute.value != self.hostname:
                return f"cn_absent_or_origin_hostname: {attribute.value!r}"
        key = csr.public_key()
        if not isinstance(key, ec.EllipticCurvePublicKey) or not isinstance(key.curve, ec.SECP256R1):
            return "key_rsa_2048_or_ec_p256_p384: not EC P-256"
        return None

    def _issue(self, csr_der: bytes) -> str:
        publicKey = x509.load_der_x509_csr(csr_der).public_key()
        if self.issue_for_foreign_key:
            self.issue_for_foreign_key = False
            publicKey = ec.generate_private_key(ec.SECP256R1()).public_key()
        now = self.clock()
        leaf = (
            x509.CertificateBuilder()
            # An empty subject, as a public CA issues for a name past the
            # 64-character common-name limit; the SAN is then critical.
            .subject_name(x509.Name([]))
            .issuer_name(self._intermediate.subject)
            .public_key(publicKey)
            .serial_number(x509.random_serial_number())
            .not_valid_before(now + self.not_before_offset)
            .not_valid_after(now + self.not_before_offset + self.lifetime)
            .add_extension(x509.SubjectAlternativeName([x509.DNSName(self.hostname)]), critical=True)
            .add_extension(x509.BasicConstraints(ca=False, path_length=None), critical=True)
            .add_extension(x509.ExtendedKeyUsage([ExtendedKeyUsageOID.SERVER_AUTH]), critical=False)
            .sign(self._intermediateKey, hashes.SHA256())
        )
        return (leaf.public_bytes(Encoding.PEM) + self._intermediate.public_bytes(Encoding.PEM)).decode("ascii")


def asgiApp(issuer: OriginTestIssuer):
    """A raw ASGI app over `issuer.handle`, for uvicorn."""

    async def app(scope, receive, send) -> None:
        if scope["type"] != "http":
            return
        body = b""
        while True:
            message = await receive()
            body += message.get("body", b"")
            if not message.get("more_body"):
                break
        authorization = [
            value.decode("latin-1")
            for key, value in scope["headers"]
            if key.decode("latin-1").lower() == "authorization"
        ]
        status, payload = issuer.handle(
            method=scope["method"],
            path=scope["path"],
            query=scope.get("query_string", b"").decode("latin-1"),
            authorization=authorization,
            body=body,
        )
        encoded = json.dumps(payload).encode("utf-8")
        await send(
            {
                "type": "http.response.start",
                "status": status,
                "headers": [(b"content-type", b"application/json"), (b"content-length", str(len(encoded)).encode())],
            }
        )
        await send({"type": "http.response.body", "body": encoded})

    return app


def mockTransportHandler(issuer: OriginTestIssuer) -> Callable[[httpx.Request], httpx.Response]:
    """An `httpx.MockTransport` handler over `issuer.handle`."""

    def handler(request: httpx.Request) -> httpx.Response:
        status, payload = issuer.handle(
            method=request.method,
            path=request.url.path,
            query=request.url.query.decode("ascii"),
            authorization=request.headers.get_list("authorization"),
            body=request.content,
        )
        return httpx.Response(status, json=payload)

    return handler
