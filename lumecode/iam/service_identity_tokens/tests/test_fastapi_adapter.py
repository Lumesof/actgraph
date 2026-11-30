"""`requireServiceCaller` through a real FastAPI app (SIM design §5, §12).

The `Authorization` header is `_token` Basic or, until step 4 of the HTTP
token transport rollout, strict `Bearer` (HTTP token transport design §2).

Driven with FastAPI's `TestClient`, so every assertion is about what a caller
receives on the wire after FastAPI has serialized the refusal. The tokens are
minted by this library's own bootstrap sequence under a real Ed25519 root, and
verified by the real authenticator; only the clock is injected.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import base64
import logging
import unittest
import uuid

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from fastapi import Depends, FastAPI
from fastapi.testclient import TestClient

from lumecode.iam.service_identity_tokens.bootstrap import (
    mintBootstrapSecurityControllerToken,
    mintSelfIssuedServiceAccessToken,
    securityControllerPrincipal,
)
from lumecode.iam.service_identity_tokens.caller_authenticator import (
    CertificateStatusUnavailableError,
    ServiceTokenCallerAuthenticator,
    TrustAnchorsUnavailableError,
)
from lumecode.iam.service_identity_tokens.contract import (
    DEFAULT_SCOPE,
    CertifiedIdentity,
    AudiencePolicy,
    InvalidServiceTokenError,
    ServiceTokenVerifierConfig,
    VerificationFailureReason,
    VerifiedServicePrincipal,
)
from lumecode.iam.service_identity_tokens.fastapi_adapter import (
    AuthenticatedServiceCaller,
    installServiceCallerErrorHandler,
    requireAuthenticatedServiceCaller,
    requireServiceCaller,
)
from lumecode.iam.common.testing.token_env_fixture import TEST_AUDIENCE, TEST_ISSUER

_CLUSTER_ID = uuid.UUID("9c8b7a6d-5e4f-4a3b-8c2d-1e0f9a8b7c6d")
_ISSUER_COMMON_NAME = "test-service-identity-manager"
# The Security Controller's identity profile (OIDC design §16.4), certified on
# every token below: the only token form a verifier accepts.
_SECURITY_CONTROLLER_IDENTITY = CertifiedIdentity(
    identityUuid=uuid.UUID("2d4f6a8c-1e3b-4d5f-8a7c-9e0b1d2f3a4c"),
    organizationId=uuid.UUID("6b8d0f2a-4c6e-4a1c-9e3b-5d7f9b1d3f5a"),
)
# The services audience SIM's cluster routes verify (tokens design §4; unified
# design §4.4): not `TEST_AUDIENCE`, so a test that forgot to thread it fails.
_SERVICES_AUDIENCE = "services.test.lumesof.dev"
_NOW = datetime(2026, 10, 6, 9, 0, 0, tzinfo=timezone.utc)
_NOW_UNIX = int(_NOW.timestamp())
_ENROLL = "/v1/security-controller/enroll"
_ROTATE = "/v1/security-controller/rotate"
# A route that, like the SIM frontend's, forwards the caller's own token.
_FORWARD = "/v1/forward"
_UNAUTHORIZED = {
    "code": "UNAUTHORIZED",
    "message": "a valid service access token is required",
}
_ANCHORS_UNAVAILABLE = {
    "code": "UNAVAILABLE",
    "message": "trust anchors are not available; retry",
}
_CERTIFICATE_STATUS_UNAVAILABLE = {
    "code": "UNAVAILABLE",
    "message": "certificate status is not available; retry",
}
_FORBIDDEN = {
    "code": "FORBIDDEN",
    "message": "a bootstrap-scoped token is accepted by enrollment only",
}


def _basic(token: str, username: str = "_token") -> str:
    """`Authorization: Basic base64(username ":" token)`, as a client sends it."""
    credential = base64.b64encode(f"{username}:{token}".encode()).decode()
    return f"Basic {credential}"


class _Clock:
    def __init__(self, nowUnix: int) -> None:
        self.nowUnix = nowUnix

    def __call__(self) -> int:
        return self.nowUnix


def _buildApp(
    authenticator: ServiceTokenCallerAuthenticator,
) -> FastAPI:
    """Two routes shaped like the frontend's: enroll admits a bootstrap token."""
    app = FastAPI()
    installServiceCallerErrorHandler(app)

    @app.post(_ENROLL)
    async def async_enroll(
        caller: VerifiedServicePrincipal = Depends(
            requireServiceCaller(authenticator, allow_bootstrap=True)
        ),
    ) -> dict[str, str]:
        return {"principal": str(caller.principal)}

    @app.post(_ROTATE)
    async def async_rotate(
        caller: VerifiedServicePrincipal = Depends(
            requireServiceCaller(authenticator)
        ),
    ) -> dict[str, str]:
        return {"principal": str(caller.principal)}

    @app.post(_FORWARD)
    async def async_forward(
        caller: AuthenticatedServiceCaller = Depends(
            requireAuthenticatedServiceCaller(authenticator)
        ),
    ) -> dict[str, str]:
        return {"principal": str(caller.principal.principal), "token": caller.token}

    return app


class RequireServiceCallerTests(unittest.TestCase):
    def setUp(self) -> None:
        self.rootKey = Ed25519PrivateKey.generate()
        self.clock = _Clock(_NOW_UNIX)
        authenticator = ServiceTokenCallerAuthenticator(
            anchors_source=lambda: (self.rootKey.public_key(),),
            clock=self.clock,
            config=ServiceTokenVerifierConfig(
                audience=_SERVICES_AUDIENCE,
                audience_policy=AudiencePolicy(
                    ordinary=TEST_AUDIENCE,
                    services=_SERVICES_AUDIENCE,
                ),
                issuer=TEST_ISSUER,
            ),
            certificate_validity=None,
        )
        # The authenticator the app verifies with, for a test that calls it
        # directly; it follows this class's audience table.
        self.authenticator = authenticator
        self.client = TestClient(_buildApp(authenticator))
        self.operational = mintSelfIssuedServiceAccessToken(
            root_key=self.rootKey,
            principal=securityControllerPrincipal(_CLUSTER_ID),
            issuer_common_name=_ISSUER_COMMON_NAME,
            certified_identity=_SECURITY_CONTROLLER_IDENTITY,
            audience=_SERVICES_AUDIENCE,
            scopes=(DEFAULT_SCOPE,),
            lifetime=timedelta(hours=1),
            now=_NOW,
            issuer=TEST_ISSUER,
        ).token
        self.bootstrap = mintBootstrapSecurityControllerToken(
            root_key=self.rootKey,
            cluster_id=_CLUSTER_ID,
            issuer_common_name=_ISSUER_COMMON_NAME,
            certified_identity=_SECURITY_CONTROLLER_IDENTITY,
            audience=_SERVICES_AUDIENCE,
            now=_NOW,
            issuer=TEST_ISSUER,
        )

    def test_aValidOperationalTokenIsAdmittedOnBothRoutes(self) -> None:
        for route in (_ENROLL, _ROTATE):
            with self.subTest(route=route):
                response = self.client.post(
                    route,
                    headers={"Authorization": f"Bearer {self.operational}"},
                )

                self.assertEqual(response.status_code, 200)
                self.assertEqual(
                    response.json(),
                    {"principal": securityControllerPrincipal(_CLUSTER_ID)},
                )

    def test_aTokenBasicHeaderIsAdmittedOnBothRoutes(self) -> None:
        for scheme in ("Basic", "basic", "BASIC"):
            header = f"{scheme} {_basic(self.operational).split(' ', 1)[1]}"
            for route in (_ENROLL, _ROTATE):
                with self.subTest(scheme=scheme, route=route):
                    response = self.client.post(
                        route, headers={"Authorization": header}
                    )

                    self.assertEqual(response.status_code, 200)
                    self.assertEqual(
                        response.json(),
                        {"principal": securityControllerPrincipal(_CLUSTER_ID)},
                    )

    def test_theAuthenticatedCallerCarriesExactlyThePresentedToken(self) -> None:
        for name, header in (
            ("basic", _basic(self.operational)),
            ("bearer", f"Bearer {self.operational}"),
        ):
            with self.subTest(scheme=name):
                response = self.client.post(
                    _FORWARD, headers={"Authorization": header}
                )

                self.assertEqual(response.status_code, 200)
                self.assertEqual(
                    response.json(),
                    {
                        "principal": securityControllerPrincipal(_CLUSTER_ID),
                        "token": self.operational,
                    },
                )

    def test_theAuthenticatedCallerReprOmitsTheToken(self) -> None:
        caller = AuthenticatedServiceCaller(
            principal=self.authenticator.authenticate(self.operational),
            token=self.operational,
        )

        rendered = repr(caller)

        self.assertIn("principal=", rendered)
        self.assertNotIn("token=", rendered)
        for segment in self.operational.split("."):
            self.assertNotIn(segment, rendered)

    def test_aBootstrapTokenOverBasicKeepsTheScopeVerdict(self) -> None:
        enroll = self.client.post(
            _ENROLL, headers={"Authorization": _basic(self.bootstrap)}
        )
        self.assertEqual(enroll.status_code, 200)

        rotate = self.client.post(
            _ROTATE, headers={"Authorization": _basic(self.bootstrap)}
        )
        self.assertEqual(rotate.status_code, 403)
        self.assertEqual(rotate.json(), _FORBIDDEN)
        self.assertNotIn(self.bootstrap, rotate.text)

    def test_aBootstrapTokenIsAdmittedOnEnrollAndRefusedOnRotate(self) -> None:
        enroll = self.client.post(
            _ENROLL, headers={"Authorization": f"Bearer {self.bootstrap}"}
        )
        self.assertEqual(enroll.status_code, 200)
        self.assertEqual(
            enroll.json(), {"principal": securityControllerPrincipal(_CLUSTER_ID)}
        )

        rotate = self.client.post(
            _ROTATE, headers={"Authorization": f"Bearer {self.bootstrap}"}
        )
        # SIM design §12: the bootstrap scope on a route other than enroll is
        # `403 FORBIDDEN` -- the token is genuine, its scope does not reach.
        self.assertEqual(rotate.status_code, 403)
        self.assertEqual(rotate.json(), _FORBIDDEN)
        self.assertNotIn(self.bootstrap, rotate.text)

    def test_everyAuthenticationFailureIsAFlat401WithoutTheToken(self) -> None:
        otherRootToken = mintSelfIssuedServiceAccessToken(
            root_key=Ed25519PrivateKey.generate(),
            principal=securityControllerPrincipal(_CLUSTER_ID),
            issuer_common_name=_ISSUER_COMMON_NAME,
            certified_identity=_SECURITY_CONTROLLER_IDENTITY,
            audience=_SERVICES_AUDIENCE,
            scopes=(DEFAULT_SCOPE,),
            lifetime=timedelta(hours=1),
            now=_NOW,
            issuer=TEST_ISSUER,
        ).token
        header, payload, signature = self.operational.split(".")
        middle = len(signature) // 2
        flipped = "A" if signature[middle] != "A" else "B"
        tampered = (
            f"{header}.{payload}."
            f"{signature[:middle]}{flipped}{signature[middle + 1:]}"
        )
        cases = {
            "missing": [],
            "bare token": [("authorization", self.operational)],
            "basic not base64": [("authorization", f"Basic {self.operational}")],
            "basic another username": [
                ("authorization", _basic(self.operational, username="token"))
            ],
            "basic empty username": [
                ("authorization", _basic(self.operational, username=""))
            ],
            "basic empty token": [("authorization", _basic(""))],
            "basic no colon": [
                (
                    "authorization",
                    "Basic "
                    + base64.b64encode(self.operational.encode()).decode(),
                )
            ],
            "basic tampered signature": [("authorization", _basic(tampered))],
            "basic another root": [("authorization", _basic(otherRootToken))],
            "lowercase bearer": [("authorization", f"bearer {self.operational}")],
            "two spaces": [("authorization", f"Bearer  {self.operational}")],
            "empty token": [("authorization", "Bearer ")],
            "tampered signature": [("authorization", f"Bearer {tampered}")],
            "another root": [("authorization", f"Bearer {otherRootToken}")],
            "two headers": [
                ("authorization", f"Bearer {self.operational}"),
                ("authorization", f"Bearer {self.operational}"),
            ],
            "basic and bearer": [
                ("authorization", _basic(self.operational)),
                ("authorization", f"Bearer {self.operational}"),
            ],
            "two basic": [
                ("authorization", _basic(self.operational)),
                ("authorization", _basic(self.operational)),
            ],
        }
        for name, headers in cases.items():
            for route in (_ENROLL, _ROTATE):
                with self.subTest(case=name, route=route):
                    response = self.client.post(route, headers=headers)

                    self.assertEqual(response.status_code, 401)
                    # The whole body: a `code` nested under `detail` would pass
                    # a looser assertion and is not the §12 shape.
                    self.assertEqual(response.json(), _UNAUTHORIZED)
                    self.assertNotIn("www-authenticate", response.headers)
                    for segment in self.operational.split("."):
                        self.assertNotIn(segment, response.text)
                    self.assertNotIn(otherRootToken, response.text)

    def test_anExpiredTokenIsA401(self) -> None:
        self.clock.nowUnix = _NOW_UNIX + 2 * 3600

        response = self.client.post(
            _ROTATE, headers={"Authorization": f"Bearer {self.operational}"}
        )

        self.assertEqual(response.status_code, 401)
        self.assertEqual(response.json(), _UNAUTHORIZED)


class _SwitchableAnchors:
    """An `anchors_source` that answers from memory or, once switched off,
    raises `TrustAnchorsUnavailableError` as a server past its anchors' bound
    does."""

    def __init__(self, anchors) -> None:
        self.anchors = anchors
        self.available = True

    def __call__(self):
        if not self.available:
            raise TrustAnchorsUnavailableError("the anchors are past their bound")
        return self.anchors


class _RecordingHandler(logging.Handler):
    def __init__(self) -> None:
        super().__init__(level=logging.DEBUG)
        self.messages: list[str] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.messages.append(record.getMessage())


class AnchorsUnavailableTests(unittest.TestCase):
    def setUp(self) -> None:
        rootKey = Ed25519PrivateKey.generate()
        self.anchors = _SwitchableAnchors((rootKey.public_key(),))
        authenticator = ServiceTokenCallerAuthenticator(
            anchors_source=self.anchors,
            clock=_Clock(_NOW_UNIX),
            config=ServiceTokenVerifierConfig(
                audience=_SERVICES_AUDIENCE,
                audience_policy=AudiencePolicy(
                    ordinary=TEST_AUDIENCE,
                    services=_SERVICES_AUDIENCE,
                ),
                issuer=TEST_ISSUER,
            ),
            certificate_validity=None,
        )
        # `raise_server_exceptions=False`: an exception the adapter does not
        # map is answered as the server would answer it, `500`, rather than
        # re-raised into the test.
        self.client = TestClient(
            _buildApp(authenticator), raise_server_exceptions=False
        )
        self.operational = mintSelfIssuedServiceAccessToken(
            root_key=rootKey,
            principal=securityControllerPrincipal(_CLUSTER_ID),
            issuer_common_name=_ISSUER_COMMON_NAME,
            certified_identity=_SECURITY_CONTROLLER_IDENTITY,
            audience=_SERVICES_AUDIENCE,
            scopes=(DEFAULT_SCOPE,),
            lifetime=timedelta(hours=1),
            now=_NOW,
            issuer=TEST_ISSUER,
        ).token
        self.bootstrap = mintBootstrapSecurityControllerToken(
            root_key=rootKey,
            cluster_id=_CLUSTER_ID,
            issuer_common_name=_ISSUER_COMMON_NAME,
            certified_identity=_SECURITY_CONTROLLER_IDENTITY,
            audience=_SERVICES_AUDIENCE,
            now=_NOW,
            issuer=TEST_ISSUER,
        )

    def test_anchorsUnavailableIs503WithTheCode(self) -> None:
        bearer = {"Authorization": f"Bearer {self.operational}"}
        # The control: the same request while the anchors are available.
        self.assertEqual(self.client.post(_ROTATE, headers=bearer).status_code, 200)

        self.anchors.available = False
        handler = _RecordingHandler()
        rootLogger = logging.getLogger()
        rootLogger.addHandler(handler)
        try:
            for route, header, token in (
                (_ENROLL, f"Bearer {self.bootstrap}", self.bootstrap),
                (_ROTATE, f"Bearer {self.operational}", self.operational),
                (_ENROLL, _basic(self.bootstrap), self.bootstrap),
                (_ROTATE, _basic(self.operational), self.operational),
            ):
                with self.subTest(route=route, scheme=header.split(" ")[0]):
                    response = self.client.post(
                        route, headers={"Authorization": header}
                    )

                    self.assertEqual(response.status_code, 503)
                    self.assertEqual(response.json(), _ANCHORS_UNAVAILABLE)
                    self.assertNotIn("www-authenticate", response.headers)
                    for segment in token.split("."):
                        self.assertNotIn(segment, response.text)
        finally:
            rootLogger.removeHandler(handler)
        for message in handler.messages:
            for token in (self.operational, self.bootstrap):
                for segment in token.split("."):
                    self.assertNotIn(segment, message)

        # A request with no usable bearer is still a 401: the header is
        # refused before the anchors are read.
        missing = self.client.post(_ROTATE)
        self.assertEqual(missing.status_code, 401)
        self.assertEqual(missing.json(), _UNAUTHORIZED)

        self.anchors.available = True
        self.assertEqual(self.client.post(_ROTATE, headers=bearer).status_code, 200)


class _Validity:
    """A `CertificateValidity` answering from a set of revoked serials, or
    unavailable; the real cache is tested beside it in
    `//lumecode/iam/service_identity_manager`."""

    def __init__(self) -> None:
        self.revoked: set[int] = set()
        self.unavailable = False

    async def async_check(self, serial: int, not_after_unix: int) -> None:
        if self.unavailable:
            raise CertificateStatusUnavailableError("SIM is unreachable")
        if serial in self.revoked:
            raise InvalidServiceTokenError(VerificationFailureReason.UNKNOWN_KEY)


class CertificateValidityTests(unittest.TestCase):
    """Unified design §10.8 through the adapter: revoked is the `401`, no
    answer from SIM is a `503` with its own message."""

    def setUp(self) -> None:
        rootKey = Ed25519PrivateKey.generate()
        self.validity = _Validity()
        authenticator = ServiceTokenCallerAuthenticator(
            anchors_source=lambda: (rootKey.public_key(),),
            clock=_Clock(_NOW_UNIX),
            config=ServiceTokenVerifierConfig(
                audience=_SERVICES_AUDIENCE,
                audience_policy=AudiencePolicy(
                    ordinary=TEST_AUDIENCE,
                    services=_SERVICES_AUDIENCE,
                ),
                issuer=TEST_ISSUER,
            ),
            certificate_validity=self.validity,
        )
        self.client = TestClient(_buildApp(authenticator))
        self.issued = mintSelfIssuedServiceAccessToken(
            root_key=rootKey,
            principal=securityControllerPrincipal(_CLUSTER_ID),
            issuer_common_name=_ISSUER_COMMON_NAME,
            certified_identity=_SECURITY_CONTROLLER_IDENTITY,
            audience=_SERVICES_AUDIENCE,
            scopes=(DEFAULT_SCOPE,),
            lifetime=timedelta(hours=1),
            now=_NOW,
            issuer=TEST_ISSUER,
        )

    def _post(self):
        return self.client.post(
            _ROTATE, headers={"Authorization": f"Bearer {self.issued.token}"}
        )

    def test_aValidCertificateIsAdmitted(self) -> None:
        self.assertEqual(self._post().status_code, 200)

    def test_aRevokedCertificateIsTheFlat401(self) -> None:
        self.validity.revoked.add(self.issued.serial_number)

        response = self._post()

        self.assertEqual(response.status_code, 401)
        self.assertEqual(response.json(), _UNAUTHORIZED)

    def test_noAnswerFromSimIsThe503(self) -> None:
        self.validity.unavailable = True

        response = self._post()

        self.assertEqual(response.status_code, 503)
        self.assertEqual(response.json(), _CERTIFICATE_STATUS_UNAVAILABLE)


class ErrorHandlerInstallationTests(unittest.TestCase):
    def test_installingAfterTheAppHasServedIsRefused(self) -> None:
        app = FastAPI()

        @app.get("/healthz")
        async def async_healthz() -> dict[str, str]:
            return {"status": "ok"}

        self.assertEqual(TestClient(app).get("/healthz").status_code, 200)

        with self.assertRaises(RuntimeError) as raised:
            installServiceCallerErrorHandler(app)
        self.assertIn("installServiceCallerErrorHandler", str(raised.exception))


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    unittest.main()
