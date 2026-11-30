"""Tests for the shared gRPC-to-HTTP error mapping (SIM design §12, CTS design §8).

The backend here is a local one: a client error with the three attributes the
real clients carry (`code` an `enum.Enum` status, `message`, and `domainCode`
parsed from the `<CODE>:` prefix exactly as the SIM client does), a transport
error type, and one `FAILED_PRECONDITION` code. The handlers are exercised
through a real FastAPI app over `httpx.ASGITransport`.
"""

from __future__ import annotations

import enum
import logging
import re
import unittest

import httpx
from fastapi import FastAPI

from lumecode.iam.common.http_error_mapping import (
    BackendHttpError,
    BackendSpec,
    httpErrorForBackendFailure,
    installErrorHandlers,
)

_LOGGER_NAME = "lumecode.iam.common.http_error_mapping"
_DOMAIN_CODE_RE = re.compile(r"^(?P<code>[A-Z][A-Z_]*): ")


class _Status(enum.Enum):
    """Status names as the gRPC status enum carries them."""

    OK = 0
    INVALID_ARGUMENT = 3
    DEADLINE_EXCEEDED = 4
    NOT_FOUND = 5
    ALREADY_EXISTS = 6
    PERMISSION_DENIED = 7
    FAILED_PRECONDITION = 9
    INTERNAL = 13
    UNAVAILABLE = 14
    UNAUTHENTICATED = 16


class _FakeBackendError(Exception):
    def __init__(self, code: _Status, message: str) -> None:
        super().__init__(f"{code.name}: {message}")
        self.code = code
        self.message = message

    @property
    def domainCode(self) -> str | None:
        match = _DOMAIN_CODE_RE.match(self.message)
        return None if match is None else match.group("code")


class _FakeTransportError(Exception):
    pass


_BACKEND = BackendSpec(
    name="auth-fake",
    display="the Fake Backend",
    failedPreconditionCodes=frozenset({"NOT_READY"}),
    clientErrorTypes=(_FakeBackendError,),
    transportErrorTypes=(_FakeTransportError,),
)


#: The same backend, passing one `PERMISSION_DENIED` code through as the `403`
#: body code (SIM design §12, `WORKLOAD_NOT_ACTIVE` on `sim-api`).
_PASS_THROUGH_BACKEND = BackendSpec(
    name="auth-fake",
    display="the Fake Backend",
    failedPreconditionCodes=frozenset({"NOT_READY"}),
    clientErrorTypes=(_FakeBackendError,),
    transportErrorTypes=(_FakeTransportError,),
    permissionDeniedCodes=frozenset({"ENDED"}),
)


def _map(code: _Status, message: str, *, backend: BackendSpec = _BACKEND) -> BackendHttpError:
    return httpErrorForBackendFailure(_FakeBackendError(code, message), backend=backend)


def _triple(error: BackendHttpError) -> tuple[int, str, str]:
    return (error.status_code, error.code, error.message)


class HttpErrorForBackendFailureTest(unittest.TestCase):
    def test_everyRowOfTheTable(self) -> None:
        rows = [
            (_Status.PERMISSION_DENIED, "DENIED: no", (403, "FORBIDDEN", "no")),
            (_Status.INVALID_ARGUMENT, "BAD_NAME: bad", (400, "BAD_REQUEST", "bad")),
            (_Status.INVALID_ARGUMENT, "plain detail", (400, "BAD_REQUEST", "plain detail")),
            (_Status.NOT_FOUND, "NOT_FOUND: gone", (404, "NOT_FOUND", "gone")),
            (_Status.ALREADY_EXISTS, "ALREADY_EXISTS: dup", (409, "ALREADY_EXISTS", "dup")),
            (
                _Status.UNAUTHENTICATED,
                "BEARER_EXPIRED: token expired at 12:00",
                (401, "UNAUTHORIZED", "the bearer was refused"),
            ),
            (_Status.UNAVAILABLE, "down", (503, "UNAVAILABLE", "the Fake Backend is unavailable")),
            (
                _Status.DEADLINE_EXCEEDED,
                "slow",
                (503, "UNAVAILABLE", "the Fake Backend is unavailable"),
            ),
            (
                _Status.FAILED_PRECONDITION,
                "NOT_READY: wait for it",
                (409, "NOT_READY", "wait for it"),
            ),
            (
                _Status.FAILED_PRECONDITION,
                "OTHER_CODE: secret detail",
                (500, "INTERNAL", "the Fake Backend request failed"),
            ),
            (_Status.INTERNAL, "boom", (500, "INTERNAL", "the Fake Backend request failed")),
        ]
        for status, message, expected in rows:
            with self.subTest(status=status.name, message=message):
                self.assertEqual(_triple(_map(status, message)), expected)

    def test_aListedPermissionDeniedCodeIsTheForbiddenBodyCode(self) -> None:
        rows = [
            (
                _Status.PERMISSION_DENIED,
                "ENDED: incarnation 1 is DELETED",
                (403, "ENDED", "incarnation 1 is DELETED"),
            ),
            # Any other PERMISSION_DENIED stays 403 FORBIDDEN, with its detail.
            (_Status.PERMISSION_DENIED, "DENIED: no", (403, "FORBIDDEN", "no")),
            # Listed for PERMISSION_DENIED only: under another status it is
            # not passed through.
            (
                _Status.FAILED_PRECONDITION,
                "ENDED: secret",
                (500, "INTERNAL", "the Fake Backend request failed"),
            ),
            (_Status.NOT_FOUND, "ENDED: gone", (404, "NOT_FOUND", "gone")),
        ]
        for status, message, expected in rows:
            with self.subTest(status=status.name, message=message):
                self.assertEqual(
                    _triple(_map(status, message, backend=_PASS_THROUGH_BACKEND)), expected
                )

    def test_aBackendThatListsNoPermissionDeniedCodeAnswersForbidden(self) -> None:
        """The default, as `auth-ctsapi` binds it: no code passes through."""
        self.assertEqual(_BACKEND.permissionDeniedCodes, frozenset())
        self.assertEqual(
            _triple(_map(_Status.PERMISSION_DENIED, "ENDED: incarnation 1 is DELETED")),
            (403, "FORBIDDEN", "incarnation 1 is DELETED"),
        )

    def test_anUnmappedFailedPreconditionLogsItsCodeAndHidesTheDetail(self) -> None:
        with self.assertLogs(_LOGGER_NAME, "ERROR") as logs:
            mapped = _map(_Status.FAILED_PRECONDITION, "OTHER_CODE: secret detail")
        self.assertNotIn("secret", mapped.message)
        self.assertEqual(
            logs.output,
            [f"ERROR:{_LOGGER_NAME}:auth-fake FAILED_PRECONDITION with an unmapped code 'OTHER_CODE'"],
        )

    def test_ownIdentityRefusalsAre503AndLoggedAtErrorNamingTheBackend(self) -> None:
        cases = [
            (_Status.UNAUTHENTICATED, "CALLER_UNAUTHENTICATED: token for sa-frontend refused"),
            (_Status.PERMISSION_DENIED, "CALLER_FORBIDDEN: sa-frontend may not call this"),
            (_Status.PERMISSION_DENIED, "Received :status = '403'"),
            (_Status.UNAUTHENTICATED, "Received :status = '401'"),
        ]
        for status, message in cases:
            with self.subTest(status=status.name, message=message):
                with self.assertLogs(_LOGGER_NAME, "ERROR") as logs:
                    mapped = _map(status, message)
                self.assertEqual(
                    _triple(mapped), (503, "UNAVAILABLE", "the Fake Backend is unavailable")
                )
                self.assertEqual(
                    logs.output,
                    [f"ERROR:{_LOGGER_NAME}:auth-fake refused the frontend's identity: {message}"],
                )

    def test_aTransportErrorIs503AndLoggedAtWarning(self) -> None:
        with self.assertLogs(_LOGGER_NAME, "WARNING") as logs:
            mapped = httpErrorForBackendFailure(_FakeTransportError("reset"), backend=_BACKEND)
        self.assertEqual(_triple(mapped), (503, "UNAVAILABLE", "the Fake Backend is unavailable"))
        self.assertEqual(
            logs.output, [f"WARNING:{_LOGGER_NAME}:auth-fake transport failure: _FakeTransportError"]
        )

    def test_anUnmappedStatusIs500AndLoggedAtErrorNamingTheStatus(self) -> None:
        with self.assertLogs(_LOGGER_NAME, "ERROR") as logs:
            mapped = _map(_Status.INTERNAL, "boom")
        self.assertEqual(_triple(mapped), (500, "INTERNAL", "the Fake Backend request failed"))
        self.assertEqual(
            logs.output, [f"ERROR:{_LOGGER_NAME}:auth-fake answered unmapped status INTERNAL"]
        )

    def test_anUnknownExceptionTypeIs500(self) -> None:
        with self.assertLogs(_LOGGER_NAME, "ERROR") as logs:
            mapped = httpErrorForBackendFailure(RuntimeError("bug"), backend=_BACKEND)
        self.assertEqual(_triple(mapped), (500, "INTERNAL", "the Fake Backend request failed"))
        self.assertEqual(
            logs.output, [f"ERROR:{_LOGGER_NAME}:auth-fake call failed unexpectedly: RuntimeError"]
        )


class BackendSpecTest(unittest.TestCase):
    def _spec(self, **overrides: object) -> BackendSpec:
        fields: dict[str, object] = {
            "name": "auth-fake",
            "display": "the Fake Backend",
            "failedPreconditionCodes": frozenset(),
            "clientErrorTypes": (_FakeBackendError,),
            "transportErrorTypes": (),
        }
        fields.update(overrides)
        return BackendSpec(**fields)  # type: ignore[arg-type]

    def test_refusesABlankNameOrDisplayAndEmptyClientTypes(self) -> None:
        for overrides in ({"name": " "}, {"display": ""}, {"clientErrorTypes": ()}):
            with self.subTest(overrides=overrides):
                with self.assertRaises(ValueError):
                    self._spec(**overrides)

    def test_refusesAnErrorTypeEntryThatIsNotAnException(self) -> None:
        for field in ("clientErrorTypes", "transportErrorTypes"):
            with self.subTest(field=field):
                with self.assertRaisesRegex(ValueError, f"BackendSpec.{field} entry"):
                    self._spec(**{field: (_FakeBackendError, str)})

    def test_refusesATypeThatIsBothAClientAndATransportError(self) -> None:
        with self.assertRaisesRegex(
            ValueError, "clientErrorTypes and transportErrorTypes share"
        ):
            self._spec(transportErrorTypes=(_FakeTransportError, _FakeBackendError))

    def test_refusesAnOwnIdentityCodeAsAFailedPreconditionCode(self) -> None:
        for code in ("CALLER_UNAUTHENTICATED", "CALLER_FORBIDDEN"):
            with self.subTest(code=code):
                with self.assertRaisesRegex(
                    ValueError, f"BackendSpec.failedPreconditionCodes must not list.*{code}"
                ):
                    self._spec(failedPreconditionCodes=frozenset({"NOT_READY", code}))

    def test_refusesAnOwnIdentityCodeAsAPermissionDeniedCode(self) -> None:
        for code in ("CALLER_UNAUTHENTICATED", "CALLER_FORBIDDEN"):
            with self.subTest(code=code):
                with self.assertRaisesRegex(
                    ValueError, f"BackendSpec.permissionDeniedCodes must not list.*{code}"
                ):
                    self._spec(permissionDeniedCodes=frozenset({"ENDED", code}))

    def test_acceptsAValidSpec(self) -> None:
        self.assertEqual(self._spec().name, "auth-fake")


class InstallErrorHandlersTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        app = FastAPI()
        installErrorHandlers(app, service_name="auth-fakeapi")

        @app.get("/refused")
        async def refused() -> None:
            raise _map(_Status.FAILED_PRECONDITION, "NOT_READY: wait for it")

        @app.get("/ended")
        async def ended() -> None:
            raise _map(
                _Status.PERMISSION_DENIED,
                "ENDED: incarnation 1 is DELETED",
                backend=_PASS_THROUGH_BACKEND,
            )

        @app.get("/broken")
        async def broken() -> None:
            raise RuntimeError("bug")

        self.http = httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app, raise_app_exceptions=False),
            base_url="http://testserver",
        )

    async def asyncTearDown(self) -> None:
        await self.http.aclose()

    async def test_aBackendHttpErrorIsTheCodeMessageBody(self) -> None:
        response = await self.http.get("/refused")
        self.assertEqual(response.status_code, 409)
        self.assertEqual(response.json(), {"code": "NOT_READY", "message": "wait for it"})

    async def test_aPassedThroughPermissionDeniedIsThe403CodeMessageBody(self) -> None:
        response = await self.http.get("/ended")
        self.assertEqual(response.status_code, 403)
        self.assertEqual(
            response.json(), {"code": "ENDED", "message": "incarnation 1 is DELETED"}
        )

    async def test_anUnknownRouteIsTheCodeMessageBody(self) -> None:
        response = await self.http.get("/nowhere")
        self.assertEqual(response.status_code, 404)
        self.assertEqual(response.json(), {"code": "NOT_FOUND", "message": "Not Found"})

    async def test_anUnhandledExceptionIsInternalAndLogged(self) -> None:
        with self.assertLogs(_LOGGER_NAME, "ERROR") as logs:
            response = await self.http.get("/broken")
        self.assertEqual(response.status_code, 500)
        self.assertEqual(response.json(), {"code": "INTERNAL", "message": "internal error"})
        self.assertIn(f"ERROR:{_LOGGER_NAME}:auth-fakeapi request failed: RuntimeError", logs.output)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    unittest.main()
