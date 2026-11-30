"""`cluster-api` startup: flags and their environment fallbacks, the bind
target, and the parsed configuration served by the binary's own serving path.

The origin rate limit (`rate_limit.py`, design §9 "Origin limits") is driven
here from its flags: its buckets on a clock the test moves, and the app
`createApp` builds from the parsed configuration, behind the origin
listener's own wrapper (`_OriginListenerApp`) and without it, through httpx's
ASGI transport with the client address a TCP peer would have."""

from __future__ import annotations

import asyncio
import contextlib
import io
import logging
import os
import ssl
import tempfile
import unittest
import uuid

import httpx
from uvicorn.middleware.proxy_headers import ProxyHeadersMiddleware

from lumecode.base.python.net.target_parser import NetTarget
from lumecode.iam.common.testing.token_env_fixture import TEST_CTS_ISSUER, testTokenEnv
from lumecode.actgraph.cluster.cluster_shape import loadBuiltinShape
from lumecode.actgraph.cluster.materialize_cluster_manifests import buildCluster
from lumecode.actgraph.cluster.models import MaterializeClusterManifestsRequest
from lumecode.actgraph.cluster.namespace_posture import DEFAULT_CONTROL_NAMESPACE
from lumecode.actgraph.runtime.v1.cluster_api import cluster_api_main
from lumecode.actgraph.runtime.v1.cluster_api.app import createApp
from lumecode.actgraph.runtime.v1.cluster_api.rate_limit import PerSourceRateLimiter

_CLUSTER_ID = "6F1C2B9E-3A4D-4E5F-8A7B-9C0D1E2F3A4B"
_FLAGS = {
    "--bind": "tcp://0.0.0.0:8080",
    "--cluster-id": _CLUSTER_ID,
    "--flow-server-target": "tcp://flow-server.lumeflow-control:50051",
    "--config-query-target": "unix:///var/run/config-query.sock",
    "--opnet-manager-target": "tls://opnet-manager.lumeflow-control:50053",
    "--service-identity-authority": "fake",
}
_CTS_BASE_URL = "https://cts.api.lumesof-staging.dev"
#: Staging's `LUMESOF_CTS_ISSUER` (unified design §4.5), which a `lumesof`
#: gateway requires.
_CTS_ISSUER = "https://cts.api.lumesof-staging.dev"
_CTS_ISSUER_ENVIRONMENT = {"LUMESOF_CTS_ISSUER": _CTS_ISSUER}


def setUpModule() -> None:
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s"
    )


def _argv(**overrides: str | None) -> list[str]:
    flags = dict(_FLAGS)
    for flag, value in overrides.items():
        name = f"--{flag.replace('_', '-')}"
        if value is None:
            flags.pop(name)
        else:
            flags[name] = value
    argv: list[str] = []
    for name, value in flags.items():
        argv += [name, value]
    return argv


class ParseArgumentsTest(unittest.TestCase):
    def test_validFlagsBuildTheConfiguration(self) -> None:
        bindTarget, config = cluster_api_main.parseArguments(_argv(), environ={})
        self.assertEqual((bindTarget.getHost(), bindTarget.getPort()), ("0.0.0.0", 8080))
        self.assertIsInstance(config.cluster_id, uuid.UUID)
        self.assertEqual(str(config.cluster_id), _CLUSTER_ID.lower())
        self.assertEqual(config.flow_server_target, _FLAGS["--flow-server-target"])
        self.assertEqual(config.config_query_target, _FLAGS["--config-query-target"])
        self.assertEqual(config.opnet_manager_target, _FLAGS["--opnet-manager-target"])
        self.assertEqual(config.min_sdk_version, "0")

    def test_environmentFillsEveryFlagAndAFlagWins(self) -> None:
        environ = {
            cluster_api_main.ENV_BY_FLAG[flag.removeprefix("--").replace("-", "_")]: value
            for flag, value in _FLAGS.items()
        }
        environ["CLUSTER_API_MIN_SDK_VERSION"] = "1.4"
        _, config = cluster_api_main.parseArguments([], environ=environ)
        self.assertEqual(str(config.cluster_id), _CLUSTER_ID.lower())
        self.assertEqual(config.min_sdk_version, "1.4")
        _, config = cluster_api_main.parseArguments(["--min-sdk-version", "2.0"], environ=environ)
        self.assertEqual(config.min_sdk_version, "2.0")

    def test_rejectsANonUuidClusterId(self) -> None:
        for value in ("not-a-uuid", "1234", ""):
            with self.subTest(value=value):
                with self.assertRaises(SystemExit) as raised:
                    cluster_api_main.parseArguments(_argv(cluster_id=value), environ={})
                self.assertIn("--cluster-id", str(raised.exception.code))

    def test_rejectsABadInternalTarget(self) -> None:
        for flag in ("flow_server_target", "config_query_target", "opnet_manager_target"):
            for value in ("flow-server:50051", "tcp://flow-server", "unix:/relative.sock"):
                with self.subTest(flag=flag, value=value):
                    with self.assertRaises(SystemExit) as raised:
                        cluster_api_main.parseArguments(_argv(**{flag: value}), environ={})
                    self.assertIn(f"--{flag.replace('_', '-')}", str(raised.exception.code))

    def test_rejectsAMissingRequiredFlag(self) -> None:
        for flag in ("bind", "cluster_id", "flow_server_target"):
            with self.subTest(flag=flag):
                with self.assertRaises(SystemExit) as raised:
                    cluster_api_main.parseArguments(_argv(**{flag: None}), environ={})
                self.assertIn("must be set", str(raised.exception.code))

    def test_rejectsTlsAndMalformedBindTargets(self) -> None:
        cases = {
            "tls://0.0.0.0:8443": "tls:// bind targets are not supported",
            "tcp://0.0.0.0": "invalid --bind target",
            "0.0.0.0:8080": "invalid --bind target",
        }
        for value, message in cases.items():
            with self.subTest(value=value):
                with self.assertRaises(SystemExit) as raised:
                    cluster_api_main.parseArguments(_argv(bind=value), environ={})
                self.assertIn(message, str(raised.exception.code))

    def test_readinessCheckTimeoutDefaultsAndFallsBackToTheEnvironment(self) -> None:
        _, config = cluster_api_main.parseArguments(_argv(), environ={})
        self.assertEqual(config.readiness_check_timeout_seconds, 2.0)
        _, config = cluster_api_main.parseArguments(
            _argv(), environ={"CLUSTER_API_READINESS_CHECK_TIMEOUT_SECONDS": "0.5"}
        )
        self.assertEqual(config.readiness_check_timeout_seconds, 0.5)
        _, config = cluster_api_main.parseArguments(
            _argv() + ["--readiness-check-timeout-seconds", "3"],
            environ={"CLUSTER_API_READINESS_CHECK_TIMEOUT_SECONDS": "0.5"},
        )
        self.assertEqual(config.readiness_check_timeout_seconds, 3.0)

    def test_rejectsANonPositiveReadinessCheckTimeout(self) -> None:
        for value in ("0", "-1", "nan", "inf", "soon"):
            with self.subTest(value=value):
                with self.assertRaises(SystemExit) as raised:
                    cluster_api_main.parseArguments(
                        _argv() + ["--readiness-check-timeout-seconds", value], environ={}
                    )
                self.assertIn("--readiness-check-timeout-seconds", str(raised.exception.code))

    def test_rejectsANonPep440MinimumSdkVersion(self) -> None:
        with self.assertRaises(SystemExit) as raised:
            cluster_api_main.parseArguments(
                _argv() + ["--min-sdk-version", "latest"], environ={}
            )
        self.assertIn("--min-sdk-version", str(raised.exception.code))

    def test_flowAdapterSettingsDefault(self) -> None:
        _, config = cluster_api_main.parseArguments(_argv(), environ={})
        self.assertEqual(config.flow_server_ca_cert_path, "")
        self.assertEqual(config.opnet_manager_ca_cert_path, "")
        self.assertEqual(config.app_resolution_cache_entries, 10000)
        self.assertEqual(config.app_resolution_ttl_seconds, 30.0)
        # 64 MiB (design §9): it alone bounds a submission and a payload.
        self.assertEqual(config.max_request_body_bytes, 64 * 1024 * 1024)

    def test_flowAdapterSettingsComeFromFlagsOrEnvironment(self) -> None:
        with tempfile.NamedTemporaryFile(prefix="flow-ca-", suffix=".pem") as caCert:
            _, config = cluster_api_main.parseArguments(
                _argv() + ["--flow-server-ca-cert", caCert.name], environ={}
            )
        self.assertEqual(config.flow_server_ca_cert_path, caCert.name)

    def test_removedBoundsAreNoLongerFlags(self) -> None:
        # The gateway's own deadlines and payload caps are gone (design §9):
        # the caller's deadline and the request body limit replace them.
        for flag in (
            "--submit-poll-interval-seconds",
            "--submit-start-timeout-seconds",
            "--max-invoke-timeout-ms",
            "--max-invoke-payload-bytes",
            "--max-inject-payload-bytes",
            "--inject-metadata-cache-entries",
        ):
            with self.subTest(flag=flag):
                with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit) as raised:
                    cluster_api_main.parseArguments(_argv() + [flag, "5"], environ={})
                self.assertEqual(raised.exception.code, 2)

    def test_rejectsAMissingFlowServerCaCert(self) -> None:
        with self.assertRaises(SystemExit) as raised:
            cluster_api_main.parseArguments(
                _argv() + ["--flow-server-ca-cert", "/nonexistent/ca.pem"], environ={}
            )
        self.assertIn("--flow-server-ca-cert", str(raised.exception.code))

    def test_injectSettingsComeFromFlagsOrEnvironment(self) -> None:
        with tempfile.NamedTemporaryFile(prefix="opnet-ca-", suffix=".pem") as caCert:
            _, config = cluster_api_main.parseArguments(
                _argv() + ["--opnet-manager-ca-cert", caCert.name],
                environ={"CLUSTER_API_APP_RESOLUTION_CACHE_ENTRIES": "7"},
            )
        self.assertEqual(config.opnet_manager_ca_cert_path, caCert.name)
        self.assertEqual(config.app_resolution_cache_entries, 7)

    def test_appResolutionTtlComesFromFlagOrEnvironment(self) -> None:
        environ = {"CLUSTER_API_APP_RESOLUTION_TTL_SECONDS": "4.5"}
        _, config = cluster_api_main.parseArguments(_argv(), environ=environ)
        self.assertEqual(config.app_resolution_ttl_seconds, 4.5)
        _, config = cluster_api_main.parseArguments(
            _argv() + ["--app-resolution-ttl-seconds", "2"], environ=environ
        )
        self.assertEqual(config.app_resolution_ttl_seconds, 2.0)
        for value in ("0", "-1", "nan", "soon"):
            with self.subTest(value=value):
                with self.assertRaises(SystemExit) as raised:
                    cluster_api_main.parseArguments(
                        _argv() + ["--app-resolution-ttl-seconds", value], environ={}
                    )
                self.assertIn("--app-resolution-ttl-seconds", str(raised.exception.code))

    def test_customerJwtAudienceDefaultsToTheClusterId(self) -> None:
        _, config = cluster_api_main.parseArguments(_argv(), environ={})
        self.assertEqual(config.customer_jwt_audience, str(config.cluster_id))
        _, config = cluster_api_main.parseArguments(
            _argv(), environ={"CLUSTER_API_CUSTOMER_JWT_AUDIENCE": " "}
        )
        self.assertEqual(config.customer_jwt_audience, str(config.cluster_id))
        _, config = cluster_api_main.parseArguments(
            _argv() + ["--customer-jwt-audience", "orders.example.com"],
            environ={"CLUSTER_API_CUSTOMER_JWT_AUDIENCE": "from-env"},
        )
        self.assertEqual(config.customer_jwt_audience, "orders.example.com")
        _, config = cluster_api_main.parseArguments(
            _argv(), environ={"CLUSTER_API_CUSTOMER_JWT_AUDIENCE": "from-env"}
        )
        self.assertEqual(config.customer_jwt_audience, "from-env")

    def test_requestBodyCapComesFromFlagOrEnvironment(self) -> None:
        environ = {"CLUSTER_API_MAX_REQUEST_BODY_BYTES": "2048"}
        _, config = cluster_api_main.parseArguments(_argv(), environ=environ)
        self.assertEqual(config.max_request_body_bytes, 2048)
        _, config = cluster_api_main.parseArguments(
            _argv() + ["--max-request-body-bytes", "512"], environ=environ
        )
        self.assertEqual(config.max_request_body_bytes, 512)

    def test_rejectsAMissingOpnetManagerCaCert(self) -> None:
        with self.assertRaises(SystemExit) as raised:
            cluster_api_main.parseArguments(
                _argv() + ["--opnet-manager-ca-cert", "/nonexistent/ca.pem"], environ={}
            )
        self.assertIn("--opnet-manager-ca-cert", str(raised.exception.code))

    def test_rejectsANonPositiveOrNonIntegerInjectSetting(self) -> None:
        for flag in (
            "--app-resolution-cache-entries",
            "--max-request-body-bytes",
        ):
            for value in ("0", "-1", "1.5", "lots"):
                with self.subTest(flag=flag, value=value):
                    with self.assertRaises(SystemExit) as raised:
                        cluster_api_main.parseArguments(_argv() + [flag, value], environ={})
                    self.assertIn(flag, str(raised.exception.code))

    def test_syncInvokeSettingsDefault(self) -> None:
        _, config = cluster_api_main.parseArguments(_argv(), environ={})
        self.assertEqual(config.max_sync_sessions, 256)
        self.assertEqual(config.sync_session_idle_seconds, 600.0)
        self.assertEqual(config.max_inflight_invokes, 512)
        self.assertEqual(config.max_inflight_invokes_per_job, 64)
        self.assertEqual(config.sync_drain_seconds, 10.0)

    def test_syncInvokeSettingsComeFromFlagsOrEnvironment(self) -> None:
        flags = {
            "--max-sync-sessions": ("3", "max_sync_sessions", 3),
            "--sync-session-idle-seconds": ("2.5", "sync_session_idle_seconds", 2.5),
            "--max-inflight-invokes": ("9", "max_inflight_invokes", 9),
            "--max-inflight-invokes-per-job": ("4", "max_inflight_invokes_per_job", 4),
            "--sync-drain-seconds": ("0.5", "sync_drain_seconds", 0.5),
        }
        for flag, (value, field, expected) in flags.items():
            with self.subTest(flag=flag):
                _, fromFlag = cluster_api_main.parseArguments(_argv() + [flag, value], environ={})
                self.assertEqual(getattr(fromFlag, field), expected)
                envName = cluster_api_main.ENV_BY_FLAG[flag.removeprefix("--").replace("-", "_")]
                _, fromEnv = cluster_api_main.parseArguments(_argv(), environ={envName: value})
                self.assertEqual(getattr(fromEnv, field), expected)

    def test_rejectsANonPositiveSyncInvokeSetting(self) -> None:
        for flag in (
            "--max-sync-sessions",
            "--max-inflight-invokes",
            "--max-inflight-invokes-per-job",
            "--sync-session-idle-seconds",
            "--sync-drain-seconds",
        ):
            for value in ("0", "-1", "lots"):
                with self.subTest(flag=flag, value=value):
                    with self.assertRaises(SystemExit) as raised:
                        cluster_api_main.parseArguments(_argv() + [flag, value], environ={})
                    self.assertIn(flag, str(raised.exception.code))

    def test_originListenerIsOffByDefault(self) -> None:
        _, config = cluster_api_main.parseArguments(_argv(), environ={})
        self.assertEqual(config.origin_bind, "")
        self.assertEqual(config.origin_secret_dir, "")
        self.assertEqual(config.origin_reload_seconds, 5.0)

    def test_originSettingsComeFromFlagsOrEnvironment(self) -> None:
        with tempfile.TemporaryDirectory(prefix="origin-secret-") as secretDir:
            flags = {
                "--origin-bind": "tcp://0.0.0.0:8443",
                "--origin-secret-dir": secretDir,
                "--origin-reload-seconds": "0.5",
            }
            expected = {
                "origin_bind": "tcp://0.0.0.0:8443",
                "origin_secret_dir": secretDir,
                "origin_reload_seconds": 0.5,
            }
            argv = _argv()
            for flag, value in flags.items():
                argv += [flag, value]
            _, fromFlags = cluster_api_main.parseArguments(argv, environ={})
            environ = {
                cluster_api_main.ENV_BY_FLAG[flag.removeprefix("--").replace("-", "_")]: value
                for flag, value in flags.items()
            }
            _, fromEnv = cluster_api_main.parseArguments(_argv(), environ=environ)
            for field, value in expected.items():
                with self.subTest(field=field):
                    self.assertEqual(getattr(fromFlags, field), value)
                    self.assertEqual(getattr(fromEnv, field), value)
            _, overUds = cluster_api_main.parseArguments(
                _argv() + ["--origin-bind", "unix:///tmp/origin.sock", "--origin-secret-dir", secretDir],
                environ={},
            )
            self.assertEqual(overUds.origin_bind, "unix:///tmp/origin.sock")

    def test_rejectsATlsOrMalformedOriginBind(self) -> None:
        with tempfile.TemporaryDirectory(prefix="origin-secret-") as secretDir:
            cases = {
                "tls://0.0.0.0:8443": "--origin-bind takes tcp:// or unix://",
                "tcp://0.0.0.0": "invalid --origin-bind target",
                "0.0.0.0:8443": "invalid --origin-bind target",
            }
            for value, message in cases.items():
                with self.subTest(value=value):
                    with self.assertRaises(SystemExit) as raised:
                        cluster_api_main.parseArguments(
                            _argv() + ["--origin-bind", value, "--origin-secret-dir", secretDir],
                            environ={},
                        )
                    self.assertIn(message, str(raised.exception.code))

    def test_originBindRequiresAnExistingSecretDirectory(self) -> None:
        with self.assertRaises(SystemExit) as raised:
            cluster_api_main.parseArguments(
                _argv() + ["--origin-bind", "tcp://0.0.0.0:8443"], environ={}
            )
        self.assertIn("--origin-secret-dir", str(raised.exception.code))
        self.assertIn("must be set", str(raised.exception.code))
        with self.assertRaises(SystemExit) as raised:
            cluster_api_main.parseArguments(
                _argv()
                + ["--origin-bind", "tcp://0.0.0.0:8443", "--origin-secret-dir", "/nonexistent/origin"],
                environ={},
            )
        self.assertIn("is not a directory", str(raised.exception.code))

    def test_rejectsANonPositiveOriginReloadInterval(self) -> None:
        for value in ("0", "-1", "nan", "inf", "soon"):
            with self.subTest(value=value):
                with self.assertRaises(SystemExit) as raised:
                    cluster_api_main.parseArguments(
                        _argv() + ["--origin-reload-seconds", value], environ={}
                    )
                self.assertIn("--origin-reload-seconds", str(raised.exception.code))


class OriginRateLimitSettingsTest(unittest.TestCase):
    def test_originRateLimitDefaultsAndComesFromFlagsOrEnvironment(self) -> None:
        _, defaults = cluster_api_main.parseArguments(_argv(), environ={})
        self.assertEqual((defaults.origin_rate_per_ip, defaults.origin_rate_burst), (500.0, 1000))
        _, fromFlags = cluster_api_main.parseArguments(
            _argv() + ["--origin-rate-per-ip", "2.5", "--origin-rate-burst", "7"], environ={}
        )
        self.assertEqual((fromFlags.origin_rate_per_ip, fromFlags.origin_rate_burst), (2.5, 7))
        _, fromEnv = cluster_api_main.parseArguments(
            _argv(),
            environ={"CLUSTER_API_ORIGIN_RATE_PER_IP": "0", "CLUSTER_API_ORIGIN_RATE_BURST": "3"},
        )
        self.assertEqual((fromEnv.origin_rate_per_ip, fromEnv.origin_rate_burst), (0.0, 3))

    def test_rejectsANegativeRateOrANonPositiveBurst(self) -> None:
        cases = {
            "--origin-rate-per-ip": ("-1", "nan", "inf", "fast"),
            "--origin-rate-burst": ("0", "-3", "1.5", "many"),
        }
        for flag, values in cases.items():
            for value in values:
                with self.subTest(flag=flag, value=value):
                    with self.assertRaises(SystemExit) as raised:
                        cluster_api_main.parseArguments(_argv() + [flag, value], environ={})
                    self.assertIn(flag, str(raised.exception.code))


class _SteppedClock:
    """Monotonic seconds, moved only by the test."""

    def __init__(self) -> None:
        self.now = 1000.0

    def __call__(self) -> float:
        return self.now


class PerSourceRateLimiterTest(unittest.TestCase):
    def test_aSourceSpendsItsBurstThenWaitsWholeSecondsForTheNextToken(self) -> None:
        clock = _SteppedClock()
        limiter = PerSourceRateLimiter(ratePerSecond=2.0, burst=3, clock=clock)
        self.assertEqual([limiter.tryAcquire("203.0.113.7") for _ in range(3)], [0, 0, 0])
        # Half a second for a token at 2 a second: at least one whole second.
        self.assertEqual(limiter.tryAcquire("203.0.113.7"), 1)
        # Another source has its own bucket.
        self.assertEqual(limiter.tryAcquire("198.51.100.9"), 0)
        clock.now += 0.5
        self.assertEqual(limiter.tryAcquire("203.0.113.7"), 0)
        self.assertEqual(limiter.tryAcquire("203.0.113.7"), 1)
        # Refilled, never past the burst.
        clock.now += 3600.0
        self.assertEqual([limiter.tryAcquire("203.0.113.7") for _ in range(4)], [0, 0, 0, 1])

    def test_retryAfterIsTheTimeToTheNextToken(self) -> None:
        clock = _SteppedClock()
        limiter = PerSourceRateLimiter(ratePerSecond=0.25, burst=1, clock=clock)
        self.assertEqual(limiter.tryAcquire("203.0.113.7"), 0)
        self.assertEqual(limiter.tryAcquire("203.0.113.7"), 4)
        clock.now += 1.0
        self.assertEqual(limiter.tryAcquire("203.0.113.7"), 3)
        clock.now += 3.0
        self.assertEqual(limiter.tryAcquire("203.0.113.7"), 0)

    def test_bucketsAreBoundedLeastRecentlySeenFirstOut(self) -> None:
        clock = _SteppedClock()
        limiter = PerSourceRateLimiter(ratePerSecond=1.0, burst=1, maxSources=2, clock=clock)
        for source in ("a", "b"):
            self.assertEqual(limiter.tryAcquire(source), 0)
        # `a` seen again (refused), so `b` is the least recent.
        self.assertEqual(limiter.tryAcquire("a"), 1)
        self.assertEqual(limiter.tryAcquire("c"), 0)
        self.assertEqual(limiter.sourceCount(), 2)
        # `a` kept its empty bucket; `b` was evicted and returns full.
        self.assertEqual(limiter.tryAcquire("a"), 1)
        self.assertEqual(limiter.tryAcquire("b"), 0)
        self.assertEqual(limiter.sourceCount(), 2)

    def test_aRateOrBurstThatLimitsNothingIsRefused(self) -> None:
        for kwargs in ({"ratePerSecond": 0.0, "burst": 1}, {"ratePerSecond": 1.0, "burst": 0}):
            with self.subTest(**kwargs):
                with self.assertRaises(ValueError):
                    PerSourceRateLimiter(**kwargs)


_ALLOWED_ORIGIN = "https://app.lumesof.example"


class _AccessRecords(logging.Handler):
    def __init__(self) -> None:
        super().__init__(level=logging.INFO)
        self.records: list[logging.LogRecord] = []

    def emit(self, record: logging.LogRecord) -> None:
        if record.name.endswith("cluster_api.request_context"):
            self.records.append(record)


class OriginRateLimitAppTest(unittest.IsolatedAsyncioTestCase):
    """The parsed configuration's limit in the real app, on the origin listener only."""

    async def asyncSetUp(self) -> None:
        self.access = _AccessRecords()
        logger = logging.getLogger("lumecode.actgraph.runtime.v1.cluster_api.request_context")
        logger.addHandler(self.access)
        self.addCleanup(logger.removeHandler, self.access)

    def _app(self, *flags: str):
        _, config = cluster_api_main.parseArguments(
            _argv() + ["--allowed-origins", _ALLOWED_ORIGIN, *flags], environ={}
        )
        self.clock = _SteppedClock()
        return createApp(config, originRateClock=self.clock)

    def _client(self, app, peer: str) -> httpx.AsyncClient:
        client = httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app, client=(peer, 40000)),
            base_url="https://cluster-api.invalid",
        )
        self.addAsyncCleanup(client.aclose)
        return client

    async def test_anOriginSourceOverItsRateIs429WithRetryAfterAndTheInternalListenerIsNot(
        self,
    ) -> None:
        app = self._app("--origin-rate-per-ip", "1", "--origin-rate-burst", "2")
        origin = self._client(cluster_api_main._OriginListenerApp(app), "203.0.113.7")
        otherOrigin = self._client(cluster_api_main._OriginListenerApp(app), "198.51.100.9")
        internal = self._client(app, "203.0.113.7")
        headers = {"Origin": _ALLOWED_ORIGIN}

        for _ in range(2):
            self.assertEqual((await origin.get("/v1/info", headers=headers)).status_code, 200)
        limited = await origin.post(
            "/v1/apps/app-1:invoke", headers=headers, json={"payload_base64": "x" * 64}
        )
        self.assertEqual(limited.status_code, 429, limited.text)
        error = limited.json()["error"]
        self.assertEqual(
            (error["code"], error["retryable"], error["message"]),
            ("RESOURCE_EXHAUSTED", True, "too many requests from this address"),
        )
        self.assertEqual(limited.headers["Retry-After"], "1")
        # Inside the request context and the CORS middleware.
        self.assertEqual(limited.headers["X-Request-Id"], error["request_id"])
        self.assertEqual(limited.headers["access-control-allow-origin"], _ALLOWED_ORIGIN)
        record = self.access.records[-1]
        self.assertEqual(
            (record.status, record.error_code, record.listener, record.route),
            (429, "RESOURCE_EXHAUSTED", "origin", "<unmatched>"),
        )
        # A CORS preflight is answered before the limit.
        preflight = await origin.options(
            "/v1/info",
            headers={**headers, "Access-Control-Request-Method": "GET"},
        )
        self.assertEqual(preflight.status_code, 200, preflight.text)

        # Another address has its own bucket; the internal listener has none.
        self.assertEqual((await otherOrigin.get("/v1/info")).status_code, 200)
        for _ in range(5):
            self.assertEqual((await internal.get("/v1/info")).status_code, 200)

        # A second later the bucket holds a token again.
        self.clock.now += 1.0
        self.assertEqual((await origin.get("/v1/info")).status_code, 200)
        self.assertEqual((await origin.get("/v1/info")).status_code, 429)

    async def test_theOriginListenerReadsNoProxyHeaders(self) -> None:
        # Uvicorn trusts `X-Forwarded-For` from a loopback peer by default;
        # the origin listener keys its rate limit on the TCP peer instead.
        uvicornConfig = cluster_api_main.buildOriginUvicornConfig(
            cluster_api_main._OriginListenerApp(self._app()),
            ssl.create_default_context(ssl.Purpose.CLIENT_AUTH),
            {"uds": "/tmp/cluster-api-origin-unused.sock"},
        )
        self.assertFalse(uvicornConfig.proxy_headers)
        self.assertNotIsInstance(uvicornConfig.loaded_app, ProxyHeadersMiddleware)

    async def test_aRateOfZeroLimitsNothing(self) -> None:
        app = self._app("--origin-rate-per-ip", "0", "--origin-rate-burst", "1")
        origin = self._client(cluster_api_main._OriginListenerApp(app), "203.0.113.7")
        for _ in range(10):
            self.assertEqual((await origin.get("/v1/info")).status_code, 200)


class CapabilityAndCorsSettingsTest(unittest.TestCase):
    """`--service-identity-authority`, `--cts-base-url`, `--allowed-origins` and
    `--control-namespace` (design §7.1, §9, §10.2)."""

    def test_aMissingAuthorityRefusesToStart(self) -> None:
        # Fail closed: a missing value must never fall back to the open `fake`.
        for environ in ({}, {"CLUSTER_API_SERVICE_IDENTITY_AUTHORITY": "  "}):
            with self.subTest(environ=environ):
                with self.assertRaises(SystemExit) as raised:
                    cluster_api_main.parseArguments(
                        _argv(service_identity_authority=None), environ=environ
                    )
                self.assertIn("--service-identity-authority", str(raised.exception.code))
                self.assertIn("must be set", str(raised.exception.code))

    def test_anyOtherAuthorityRefusesToStart(self) -> None:
        for value in ("Lumesof", "FAKE", "none", "lumesof,fake"):
            with self.subTest(value=value):
                with self.assertRaises(SystemExit) as raised:
                    cluster_api_main.parseArguments(
                        _argv(service_identity_authority=value), environ={}
                    )
                self.assertIn("must be one of lumesof, fake", str(raised.exception.code))

    def test_lumesofRequiresTheCtsBaseUrl(self) -> None:
        with self.assertRaises(SystemExit) as raised:
            cluster_api_main.parseArguments(
                _argv(service_identity_authority="lumesof"), environ={}
            )
        self.assertIn("--cts-base-url", str(raised.exception.code))
        _, config = cluster_api_main.parseArguments(
            _argv(service_identity_authority="lumesof"),
            environ={"CLUSTER_API_CTS_BASE_URL": _CTS_BASE_URL, **_CTS_ISSUER_ENVIRONMENT},
        )
        self.assertEqual(
            (config.service_identity_authority, config.cts_base_url),
            ("lumesof", _CTS_BASE_URL),
        )

    def test_lumesofRequiresTheCtsIssuerThroughTheTokenReader(self) -> None:
        # Unified design §4.5: the one `iss` the gate accepts, required on
        # `lumesof` and read as the Security Controller reads it.
        environ = {"CLUSTER_API_CTS_BASE_URL": _CTS_BASE_URL}
        for name, value in (("unset", None), ("empty", ""), ("not https", "http://cts.example.dev")):
            with self.subTest(case=name):
                withIssuer = dict(environ)
                if value is not None:
                    withIssuer["LUMESOF_CTS_ISSUER"] = value
                with self.assertRaises(SystemExit) as raised:
                    cluster_api_main.parseArguments(
                        _argv(service_identity_authority="lumesof"), environ=withIssuer
                    )
                self.assertIn("LUMESOF_CTS_ISSUER", str(raised.exception.code))
        _, config = cluster_api_main.parseArguments(
            _argv(service_identity_authority="lumesof"),
            environ={**environ, **_CTS_ISSUER_ENVIRONMENT},
        )
        self.assertEqual(config.cts_issuer, _CTS_ISSUER)
        # `fake` verifies nothing and reads none.
        _, config = cluster_api_main.parseArguments(_argv(), environ={})
        self.assertEqual(config.cts_issuer, "")

    def test_fakeRefusesACtsBaseUrl(self) -> None:
        with self.assertRaises(SystemExit) as raised:
            cluster_api_main.parseArguments(_argv(cts_base_url=_CTS_BASE_URL), environ={})
        self.assertIn("no Capability Token Service", str(raised.exception.code))
        _, config = cluster_api_main.parseArguments(_argv(), environ={})
        self.assertEqual((config.service_identity_authority, config.cts_base_url), ("fake", ""))

    def test_aLumesofCtsBaseUrlTheClientRefusesFailsAtAppCreation(self) -> None:
        _, config = cluster_api_main.parseArguments(
            _argv(service_identity_authority="lumesof", cts_base_url="http://cts.example.test"),
            environ=_CTS_ISSUER_ENVIRONMENT,
        )
        with self.assertRaises(ValueError):
            createApp(config)

    def test_allowedOriginsAreExactOriginsOrNone(self) -> None:
        _, config = cluster_api_main.parseArguments(_argv(), environ={})
        self.assertEqual(config.allowed_origins, ())
        _, config = cluster_api_main.parseArguments(
            _argv(),
            environ={
                "CLUSTER_API_ALLOWED_ORIGINS": "https://app.lumesof.dev, https://www.lumesof.dev"
            },
        )
        self.assertEqual(
            config.allowed_origins, ("https://app.lumesof.dev", "https://www.lumesof.dev")
        )
        for value in ("*", "https://app.lumesof.dev/", "app.lumesof.dev"):
            with self.subTest(value=value):
                with self.assertRaises(SystemExit) as raised:
                    cluster_api_main.parseArguments(_argv(allowed_origins=value), environ={})
                self.assertIn("CLUSTER_API_ALLOWED_ORIGINS", str(raised.exception.code))

    def test_controlNamespaceIsOptional(self) -> None:
        _, config = cluster_api_main.parseArguments(_argv(), environ={})
        self.assertEqual(config.control_namespace, "")
        _, config = cluster_api_main.parseArguments(
            _argv(), environ={"CLUSTER_API_CONTROL_NAMESPACE": "lumeflow-control"}
        )
        self.assertEqual(config.control_namespace, "lumeflow-control")


class BindArgsTest(unittest.TestCase):
    def test_tcpBindIsHostAndPort(self) -> None:
        self.assertEqual(
            cluster_api_main.buildUvicornBindArgs(NetTarget.parseTarget("tcp://0.0.0.0:8080")),
            {"host": "0.0.0.0", "port": 8080},
        )

    def test_unixBindIsUds(self) -> None:
        self.assertEqual(
            cluster_api_main.buildUvicornBindArgs(
                NetTarget.parseTarget("unix:///tmp/cluster-api.sock")
            ),
            {"uds": "/tmp/cluster-api.sock"},
        )


class KeepAliveTest(unittest.TestCase):
    """Both listeners keep idle connections longer than clients reuse them.

    With uvicorn's 5 s default against httpx's 5 s pool expiry, a request sent
    on a pooled connection as the server closes it fails with a read error.
    """

    def test_theInternalListenerKeepsIdleConnectionsPastTheClientsPoolExpiry(self) -> None:
        config = cluster_api_main.buildInternalUvicornConfig(object(), {"uds": "/tmp/x.sock"})
        self.assertEqual(config.timeout_keep_alive, cluster_api_main.KEEP_ALIVE_SECONDS)
        self.assertGreater(config.timeout_keep_alive, 30.0)

    def test_theOriginListenerKeepsIdleConnectionsPastTheClientsPoolExpiry(self) -> None:
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        config = cluster_api_main.buildOriginUvicornConfig(
            object(), context, {"uds": "/tmp/origin.sock"}
        )
        self.assertEqual(config.timeout_keep_alive, cluster_api_main.KEEP_ALIVE_SECONDS)
        self.assertGreater(config.timeout_keep_alive, 30.0)


class _RecordingHandler(logging.Handler):
    def __init__(self) -> None:
        super().__init__(level=logging.DEBUG)
        self.records: list[logging.LogRecord] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.records.append(record)


class ServeParsedConfigurationTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        # Where `configureServiceLogging` puts the JSON stdout handler.
        self.rootRecords = _RecordingHandler()
        logging.getLogger().addHandler(self.rootRecords)

    async def asyncTearDown(self) -> None:
        logging.getLogger().removeHandler(self.rootRecords)

    async def test_parsedConfigurationIsServedOverUds(self) -> None:
        with tempfile.TemporaryDirectory(prefix="cluster-api-main-", dir="/tmp") as tempDir:
            socketPath = os.path.join(tempDir, "cluster-api.sock")
            bindTarget, config = cluster_api_main.parseArguments(
                _argv(bind=f"unix://{socketPath}") + ["--min-sdk-version", "1.2"], environ={}
            )
            shutdown = asyncio.Event()
            task = asyncio.create_task(
                cluster_api_main.async_runServer(
                    createApp(config), bindTarget, shutdownEvent=shutdown
                )
            )
            async with httpx.AsyncClient(
                transport=httpx.AsyncHTTPTransport(uds=socketPath),
                base_url="http://cluster-api.invalid",
            ) as http:
                try:
                    response = None
                    for _ in range(1500):
                        self.assertFalse(task.done(), "cluster-api exited during startup")
                        with contextlib.suppress(httpx.TransportError):
                            response = await http.get("/v1/info")
                            break
                        await asyncio.sleep(0.02)
                    self.assertIsNotNone(response)
                    self.assertEqual(
                        response.json(),
                        {
                            "api_version": "v1",
                            "cluster_id": _CLUSTER_ID.lower(),
                            "min_sdk_version": "1.2",
                        },
                    )
                finally:
                    shutdown.set()
                    await asyncio.wait_for(task, timeout=30)
        # Uvicorn's own startup records reach the root handler.
        uvicornRecords = [
            r for r in self.rootRecords.records if r.name.split(".")[0] == "uvicorn"
        ]
        self.assertTrue(
            any("startup complete" in r.getMessage() for r in uvicornRecords),
            [f"{r.name}: {r.getMessage()}" for r in self.rootRecords.records],
        )


class RenderedComponentArgsTest(unittest.TestCase):
    """The argv the `cluster-api` cluster component renders, parsed by this binary.

    The component (`ClusterApiGatewayComponent`) and the parser live in two
    packages; a flag renamed on one side would otherwise surface only as a
    container that exits at startup.
    """

    _RENDER_CLUSTER_ID = "6f1c2b9e-3a4d-4e5f-8a7b-9c0d1e2f3a4b"

    def _renderedContainer(
        self, *, profile: str, requireTls: bool, shape: str = "test", **overrides: object
    ) -> dict:
        request = MaterializeClusterManifestsRequest(
            **overrides,
            profile=profile,
            output_dir="/unused",
            require_tls=requireTls,
            cluster_id=self._RENDER_CLUSTER_ID,
            registry_base="registry.example.test/lumeflow",
            shape=loadBuiltinShape(shape),
            stateful_storage_class="standard" if profile == "kubeconfig" else "",
        )
        with tempfile.TemporaryDirectory() as outputDir:
            cluster = buildCluster(request=request).materialize(output_dir=outputDir)
        (deployment,) = [
            r
            for r in cluster.resources
            if r.get("kind") == "StatefulSet" and r["metadata"]["name"] == "cluster-api"
        ]
        (container,) = deployment["spec"]["template"]["spec"]["containers"]
        return container

    def test_renderedArgsParseOnEveryProvider(self) -> None:
        for profile in ("local", "gke", "kubeconfig"):
            for requireTls in (False, True):
                with self.subTest(profile=profile, require_tls=requireTls):
                    container = self._renderedContainer(profile=profile, requireTls=requireTls)
                    args = list(container["args"])
                    environ = _literalEnv(container)
                    with tempfile.NamedTemporaryFile(
                        suffix=".crt"
                    ) as caCert, tempfile.TemporaryDirectory(prefix="origin-") as originDir:
                        # The origin Secret's mount exists only in the pod too.
                        (originFlag,) = [a for a in args if a.startswith("--origin-secret-dir=")]
                        self.assertEqual(originFlag, "--origin-secret-dir=/etc/lumeflow/origin")
                        args = [
                            f"--origin-secret-dir={originDir}" if a == originFlag else a
                            for a in args
                        ]
                        # The mounted CA exists only in the pod; point the
                        # rendered flag at a real file so the parser reaches it.
                        for caFlag in ("--flow-server-ca-cert", "--opnet-manager-ca-cert"):
                            caFlags = [a for a in args if a.startswith(f"{caFlag}=")]
                            self.assertEqual(len(caFlags), 1 if requireTls else 0, caFlag)
                            args = [
                                f"{caFlag}={caCert.name}" if a.startswith(f"{caFlag}=") else a
                                for a in args
                            ]
                        bindTarget, config = cluster_api_main.parseArguments(args, environ=environ)
                    self.assertEqual((bindTarget.getHost(), bindTarget.getPort()), ("0.0.0.0", 8080))
                    # The default request is a `fake` cluster: open routes, no CTS.
                    self.assertEqual(config.service_identity_authority, "fake")
                    self.assertEqual(config.cts_base_url, "")
                    self.assertEqual(config.allowed_origins, ())
                    self.assertEqual(config.cluster_id, uuid.UUID(self._RENDER_CLUSTER_ID))
                    scheme = "tls" if requireTls else "tcp"
                    for target in (
                        config.flow_server_target,
                        config.config_query_target,
                        config.opnet_manager_target,
                    ):
                        self.assertTrue(target.startswith(f"{scheme}://"), target)
                    self.assertEqual(
                        config.flow_server_ca_cert_path, caCert.name if requireTls else ""
                    )
                    self.assertEqual(
                        config.opnet_manager_ca_cert_path, caCert.name if requireTls else ""
                    )
                    self.assertEqual(config.min_sdk_version, "0")
                    self.assertEqual(config.origin_bind, "tcp://0.0.0.0:8443")
                    self.assertEqual(config.origin_reload_seconds, 5.0)
                    # The rendered argv sets no body limit: the 64 MiB default holds.
                    self.assertEqual(config.max_request_body_bytes, 64 * 1024 * 1024)

    def test_aRenderedLumesofGatewayParsesWithItsCtsUrlAndOrigins(self) -> None:
        container = self._renderedContainer(
            profile="gke",
            requireTls=False,
            service_identity_authority="lumesof",
            sim_api_base_url="https://sim.example.dev",
            token_env=testTokenEnv(
                simIssuer=True, ctsIssuer=True, ordinary=True, identity=True, services=True
            ),
            cts_base_url="https://cts.api.example.dev",
            cluster_api_cors_origins="https://app.example.dev",
        )
        with tempfile.TemporaryDirectory(prefix="origin-") as originDir:
            args = [
                f"--origin-secret-dir={originDir}" if a.startswith("--origin-secret-dir=") else a
                for a in container["args"]
            ]
            _, config = cluster_api_main.parseArguments(args, environ=_literalEnv(container))
        self.assertEqual(config.service_identity_authority, "lumesof")
        self.assertEqual(config.cts_base_url, "https://cts.api.example.dev")
        # The CTS issuer Cluster Manager rendered from the deploy's token
        # environment, read back by the binary's own parser.
        self.assertEqual(config.cts_issuer, TEST_CTS_ISSUER)
        self.assertEqual(config.allowed_origins, ("https://app.example.dev",))
        # The request's default control namespace, which every default is
        # pinned to (`security_controller_interface_test`).
        self.assertEqual(config.control_namespace, DEFAULT_CONTROL_NAMESPACE)

    def test_theRenderedMemoryFitsOneRequestAtTheDefaultBodyLimit(self) -> None:
        # One inject or invoke at the body limit peaks at about four copies of
        # the body (the cached body, the decoded JSON string, the payload
        # bytes, the protobuf message and its serialization), on top of the
        # interpreter's baseline; the request may sit at half the limit.
        # Every shape's gateway sizing has to hold it (CLUSTER_SHAPES_DESIGN.md
        # section 5): the resources are the shape's, not a literal here.
        bodyLimit = int(cluster_api_main.DEFAULT_MAX_REQUEST_BODY_BYTES)
        floor = 4 * bodyLimit + _INTERPRETER_BASELINE_BYTES
        for shape in ("test", "small", "standard"):
            with self.subTest(shape=shape):
                resources = self._renderedContainer(profile="gke", requireTls=True, shape=shape)["resources"]
                limit = _memoryBytes(resources["limits"]["memory"])
                request = _memoryBytes(resources["requests"]["memory"])
                self.assertGreaterEqual(limit, floor)
                self.assertGreaterEqual(request, limit // 2)
                self.assertLessEqual(request, limit)


def _literalEnv(container: dict) -> dict[str, str]:
    """The container's literal env, as the binary's environment sees it."""
    return {entry["name"]: entry["value"] for entry in container.get("env", []) if "value" in entry}


#: What the gateway's interpreter, FastAPI, grpclib and its sessions hold
#: before any request body is counted.
_INTERPRETER_BASELINE_BYTES = 256 * 1024 * 1024

_MEMORY_UNITS = {"Ki": 1024, "Mi": 1024**2, "Gi": 1024**3}


def _memoryBytes(quantity: str) -> int:
    """A Kubernetes memory quantity in bytes: plain bytes, the shape's canonical
    form (`536870912`), or binary (`512Mi`, `1Gi`)."""
    if quantity.isdigit():
        return int(quantity)
    for suffix, factor in _MEMORY_UNITS.items():
        if quantity.endswith(suffix):
            return int(quantity[: -len(suffix)]) * factor
    raise ValueError(f"unsupported memory quantity {quantity!r}")

if __name__ == "__main__":
    unittest.main()
