"""`deriveServiceOrigin`, `gatewayOriginFor` on it, and `ServiceClient` for a service that is not the gateway.

A service's origin is derived from the stored session's Auth API origin by its
host prefix, before any request; nothing here listens or connects. The
refusals are compared with the exact text `gatewayOriginFor` gave before it
was built on `deriveServiceOrigin`.

`ServiceClientTest` drives the real `ServiceClient` through `_ProbeClient`, a
minimal subclass with its own name, detail keys, logger, a `_serviceStatusError`
row for `409` and a `readErrorDetail` that reads `message`. No server: the
status table is reached through `_statusError` on hand-built `Answer`s, and the
origin refusal through the constructor. `_RawDetailProbeClient` returns its
detail unsanitized, so the base's own `sanitizeDetail` is what keeps it out of
the message. Connection Gateway's own values never
appear, so a literal of the gateway's left in the base shows here.
"""

from __future__ import annotations

import json
import logging
from typing import Any
import unittest

from lumecode.actgraph.lumectl.auth.user_token_source import UserTokenSource, sanitizeDetail
from lumecode.actgraph.lumectl.connections.client import gatewayOriginFor
from lumecode.actgraph.lumectl.core.errors import ErrorType, ExitCode, LumeCliError, makeError
from lumecode.actgraph.lumectl.services.client import (
    Answer,
    ServiceClient,
    deriveServiceOrigin,
    jsonObjectOrNone,
)

logger = logging.getLogger(__name__)

_STAGING_AUTH_URL = "https://auth.api.lumesof-staging.dev"
_PORTED_AUTH_URL = "https://auth.api.x.dev:8443"
_REFUSED_AUTH_URLS = (
    ("http://127.0.0.1:1", "127.0.0.1:1"),
    ("https://example.com", "example.com"),
)


def _refusalOf(authUrl: str, serviceName: str, host: str) -> str:
    """The message `gatewayOriginFor` gave before the move, with the service named."""
    return (
        f"Cannot derive the {serviceName} origin from the Auth API Server at {authUrl}: "
        f"its host {host} does not start with auth.api."
    )


class DeriveServiceOriginTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")

    def test_replacesTheAuthHostPrefixWithTheServices(self) -> None:
        self.assertEqual(
            deriveServiceOrigin(_STAGING_AUTH_URL, "lore.api.", serviceName="LORe API"),
            "https://lore.api.lumesof-staging.dev",
        )
        self.assertEqual(
            deriveServiceOrigin(_STAGING_AUTH_URL, "conngw.api.", serviceName="Connection Gateway"),
            "https://conngw.api.lumesof-staging.dev",
        )

    def test_keepsThePort(self) -> None:
        self.assertEqual(
            deriveServiceOrigin(_PORTED_AUTH_URL, "lore.api.", serviceName="LORe API"),
            "https://lore.api.x.dev:8443",
        )

    def test_refusesAnotherHostNamingItAndTheService(self) -> None:
        for authUrl, host in _REFUSED_AUTH_URLS:
            with self.subTest(authUrl=authUrl):
                with self.assertRaises(LumeCliError) as raised:
                    deriveServiceOrigin(authUrl, "lore.api.", serviceName="LORe API")
                error = raised.exception
                logger.info(f"Refused {authUrl}: {error.message}")
                self.assertEqual(error.exitCode, ExitCode.configError)
                self.assertEqual(error.message, _refusalOf(authUrl, "LORe API", host))
                self.assertEqual(error.details, {"auth_url": authUrl})

    def test_gatewayOriginForIsUnchanged(self) -> None:
        self.assertEqual(gatewayOriginFor(_STAGING_AUTH_URL), "https://conngw.api.lumesof-staging.dev")
        self.assertEqual(gatewayOriginFor(_PORTED_AUTH_URL), "https://conngw.api.x.dev:8443")
        for authUrl, host in _REFUSED_AUTH_URLS:
            with self.subTest(authUrl=authUrl):
                with self.assertRaises(LumeCliError) as raised:
                    gatewayOriginFor(authUrl)
                error = raised.exception
                self.assertEqual(error.exitCode, ExitCode.configError)
                self.assertEqual(error.message, _refusalOf(authUrl, "Connection Gateway", host))
                self.assertEqual(error.details, {"auth_url": authUrl})


# -- ServiceClient, for a service that is not the gateway ---------------------

_PROBE_ORIGIN = "unix:///probe-service-test/never-connected.sock"
_PROBE_SUBJECT = "probe p-1"
_PROBE_ID = "p-1"
_PROBE_DETAIL_KEYS = {"probe_origin", "probe_id", "status", "detail"}
# Connection Gateway's values, which a non-gateway service must never show.
_GATEWAY_LITERALS = ("Connection Gateway", "gateway_origin", "connection_id", "conngw")

_probeLogger = logging.getLogger(f"{__name__}.probe")


class _ProbeClient(ServiceClient):
    """A service with its own name, detail keys and logger, a `409` row and a `message` reader."""

    def __init__(self, *, origin: str) -> None:
        super().__init__(
            origin=origin,
            tokenSource=UserTokenSource(environ={}, userAgent="lumectl-service-client-test"),
            onResponse=None,
            requestTimeoutSeconds=5.0,
            serviceName="Probe Service",
            originDetailKey="probe_origin",
            resourceIdDetailKey="probe_id",
            logger=_probeLogger,
        )

    def readErrorDetail(self, answer: Answer) -> str:
        payload = jsonObjectOrNone(answer.body)
        message = None if payload is None else payload.get("message")
        return sanitizeDetail(message) if isinstance(message, str) else ""

    def _serviceStatusError(
        self,
        answer: Answer,
        *,
        subject: str,
        resourceId: str | None,
        detail: str,
        details: dict[str, Any],
    ) -> LumeCliError | None:
        if answer.status != 409:
            return None
        return makeError(
            ErrorType.precondition,
            f"probe-specific: {subject} is busy ({detail}).",
            details={**details, "probe_row": True},
        )


_RAW_DETAIL = "\x1b[31mbad\n" + "x" * 500


class _RawDetailProbeClient(_ProbeClient):
    """A `_ProbeClient` whose `readErrorDetail` returns its text unsanitized: an escape, a newline, 500 more characters."""

    def readErrorDetail(self, answer: Answer) -> str:
        return _RAW_DETAIL


def _answer(status: int, body: dict[str, Any]) -> Answer:
    return Answer(
        status=status,
        body=json.dumps(body).encode("utf-8"),
        contentType="application/json",
        scriptVersion=None,
        serviceAccount=None,
    )


class ServiceClientTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")

    def setUp(self) -> None:
        self._client = _ProbeClient(origin=_PROBE_ORIGIN)

    def _statusErrorOf(self, status: int, body: dict[str, Any]) -> LumeCliError:
        error = self._client._statusError(_answer(status, body), subject=_PROBE_SUBJECT, resourceId=_PROBE_ID)
        logger.info(f"Status {status}: exit {int(error.exitCode)}, {error.message!r}, details {error.details}")
        return error

    def _assertNoGatewayLiteral(self, error: LumeCliError) -> None:
        shown = f"{error.message} {json.dumps(error.details)}"
        for literal in _GATEWAY_LITERALS:
            self.assertNotIn(literal, shown)

    def test_serviceRowWinsOverTheGenericRowForTheSameStatus(self) -> None:
        error = self._statusErrorOf(409, {"message": "probe p-1 is running"})
        self.assertEqual(error.exitCode, ExitCode.preconditionError)
        self.assertEqual(error.message, "probe-specific: probe p-1 is busy (probe p-1 is running).")
        self.assertEqual(
            error.details,
            {
                "probe_origin": _PROBE_ORIGIN,
                "probe_id": _PROBE_ID,
                "status": 409,
                "detail": "probe p-1 is running",
                "probe_row": True,
            },
        )

    def test_genericRowNamesTheServiceAndUsesItsDetailKeys(self) -> None:
        # The hook answers `None` for `404`: the generic row.
        error = self._statusErrorOf(404, {"message": "no such probe"})
        self.assertEqual(error.exitCode, ExitCode.preconditionError)
        self.assertEqual(
            error.message, f"Probe Service at {_PROBE_ORIGIN} found no probe p-1 (status 404): no such probe."
        )
        self.assertEqual(
            error.details,
            {"probe_origin": _PROBE_ORIGIN, "probe_id": _PROBE_ID, "status": 404, "detail": "no such probe"},
        )
        self.assertLessEqual(set(error.details), _PROBE_DETAIL_KEYS)
        self._assertNoGatewayLiteral(error)

    def test_serverFailureIsDependencyWithTheRetryHint(self) -> None:
        error = self._statusErrorOf(503, {"message": "warming up"})
        self.assertEqual(error.exitCode, ExitCode.dependencyError)
        self.assertEqual(
            error.message,
            f"Probe Service at {_PROBE_ORIGIN} could not answer the request for probe p-1 (status 503): "
            "warming up. Try again shortly.",
        )
        self._assertNoGatewayLiteral(error)

    def test_readErrorDetailOverrideReachesTheGenericRow(self) -> None:
        error = self._statusErrorOf(403, {"error": "authorization_denied", "message": "nope"})
        self.assertEqual(error.exitCode, ExitCode.preconditionError)
        self.assertEqual(
            error.message, f"Probe Service at {_PROBE_ORIGIN} refused access to probe p-1 (status 403): nope."
        )
        self.assertEqual(error.details["detail"], "nope")

    def test_baseSanitizesAnOverridesRawDetail(self) -> None:
        client = _RawDetailProbeClient(origin=_PROBE_ORIGIN)
        error = client._statusError(_answer(403, {}), subject=_PROBE_SUBJECT, resourceId=_PROBE_ID)
        logger.info(f"Status 403, raw override: {error.message!r}, details {error.details}")
        detail = error.details["detail"]
        for shown in (error.message, detail):
            self.assertNotIn("\x1b", shown)
            self.assertNotIn("\n", shown)
        self.assertLessEqual(len(detail), 200)
        self.assertEqual(detail, "[31mbad " + "x" * 192)
        self.assertEqual(
            error.message, f"Probe Service at {_PROBE_ORIGIN} refused access to probe p-1 (status 403): {detail}."
        )

    def test_unusableOriginIsAConfigErrorNamingTheService(self) -> None:
        with self.assertRaises(LumeCliError) as raised:
            _ProbeClient(origin="tcp://x")
        error = raised.exception
        logger.info(f"Refused tcp://x: {error.message}")
        self.assertEqual(error.exitCode, ExitCode.configError)
        self.assertEqual(
            error.message,
            "The Probe Service origin tcp://x cannot be used: lumectl takes https://<host>[:<port>] "
            "(http only for 127.0.0.1 and localhost) or unix:///<socket>.",
        )
        self.assertEqual(error.details, {"probe_origin": "tcp://x"})
        self._assertNoGatewayLiteral(error)


if __name__ == "__main__":
    unittest.main()
