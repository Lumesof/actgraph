"""Tests for `RegistryEntries` (design §8.3, "The registry entry",
"Acquisition budget", "Rotation", "Each entry fails alone").

Cluster Manager is the one external dependency here, and it is faked at the
socket: `FakeClusterManagerApiServer` speaks the image-pull route's real JSON
on a Unix domain socket, and the real `HttpxClusterManagerApiClient`, over a
real `httpx.AsyncClient` with httpx's real `AsyncHTTPTransport(uds=...)`,
dials it. Everything else is real: `RegistryEntries`, `ImagePullConnection` in
Cluster Manager's three-field shape, `PullEntry`, and `MintedAccessToken`
values from an `async def` token source shaped like the `image-puller`
manager's `async_mintAccessToken`. The clock is injected.

No `unittest.mock` appears in this file.
"""

from __future__ import annotations

import base64
import datetime
import logging
import tempfile
import time
import unittest
import uuid
from typing import Any

from lumecode.base.python.logging import lumesof_logging
from lumecode.iam.http_token_transport.basic_token import extractBasicToken
from lumecode.actgraph.security_controller.cluster_manager_api import (
    HttpxClusterManagerApiClient,
)
from lumecode.actgraph.security_controller.custody.store import IdentityMissing
from lumecode.actgraph.security_controller.health_report import MintedAccessToken
from lumecode.actgraph.security_controller.tests.fake_cluster_manager_api_server import (
    Answer,
    FakeClusterManagerApiServer,
    statusAnswer,
)
from lumecode.actgraph.security_controller.workload import registry_entries
from lumecode.actgraph.security_controller.workload.image_pull_connections import (
    ImagePullConnection,
)
from lumecode.actgraph.security_controller.workload.pull_credential import PullEntry
from lumecode.actgraph.security_controller.workload.registry_entries import (
    ACQUISITION_BUDGET,
    REGISTRY_ACQUIRE_MALFORMED_EVENT,
    REGISTRY_ACQUIRE_REFUSED_EVENT,
    REGISTRY_ACQUIRE_RETRY_EVENT,
    REGISTRY_ACQUIRED_EVENT,
    REGISTRY_CLUSTER_MANAGER_API_UNSET_EVENT,
    REGISTRY_TOKEN_UNAVAILABLE_EVENT,
    RegistryEntries,
)

_START = datetime.datetime(2026, 10, 30, 12, 0, 0, tzinfo=datetime.timezone.utc)
_START_UNIX = int(_START.timestamp())
_PREFIX = "us-central1-docker.pkg.dev/example-project/operators"
_HOST = "us-central1-docker.pkg.dev"
_CLUSTER_ID = uuid.UUID("6a1d4c0e-2f7b-4b8e-9a51-0c3d2e1f4a5b")

# Cluster Manager writes UUID strings for `id` and `connection_reference`.
_MAPPING = ImagePullConnection(
    id=str(uuid.uuid4()),
    repository_url_prefix=_PREFIX,
    connection_reference=str(uuid.uuid4()),
)


def _mapping(index: int) -> ImagePullConnection:
    return ImagePullConnection(
        id=str(uuid.uuid4()),
        repository_url_prefix=f"{_HOST}/example-project/repo-{index:02d}",
        connection_reference=str(uuid.uuid4()),
    )


class _MutableClock:
    def __init__(self, now: datetime.datetime) -> None:
        self.now = now

    def __call__(self) -> datetime.datetime:
        return self.now

    def advance(self, seconds: int) -> None:
        self.now = self.now + datetime.timedelta(seconds=seconds)

    def unix(self) -> int:
        return int(self.now.timestamp())


class _TokenSource:
    """Shaped like `FlowServerIdentityManager.async_mintAccessToken`."""

    def __init__(self, clock: _MutableClock) -> None:
        self._clock = clock
        self.mints: list[MintedAccessToken] = []
        self.calls = 0
        self.failWith: Exception | None = None

    async def __call__(self) -> MintedAccessToken:
        self.calls += 1
        if self.failWith is not None:
            raise self.failWith
        issued = self._clock.unix()
        minted = MintedAccessToken(
            token=f"image-puller-bearer-{len(self.mints)}-{uuid.uuid4().hex}",
            token_id=uuid.uuid4(),
            issued_at_unix=issued,
            expires_at_unix=issued + 3600,
        )
        self.mints.append(minted)
        return minted


class _RecordingHandler(logging.Handler):
    def __init__(self) -> None:
        super().__init__(level=logging.DEBUG)
        self.records: list[logging.LogRecord] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.records.append(record)

    def forEvent(self, event: str) -> list[logging.LogRecord]:
        return [
            record
            for record in self.records
            if record.__dict__.get(lumesof_logging.EVENT) == event
        ]


def _rfc3339(when: datetime.datetime) -> str:
    return when.strftime("%Y-%m-%dT%H:%M:%SZ")


class _Base(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        logging.basicConfig(
            level=logging.INFO,
            format="%(asctime)s %(levelname)s %(name)s %(message)s",
        )
        self._clock = _MutableClock(_START)
        self._tokens = _TokenSource(self._clock)
        self._socketDir = tempfile.TemporaryDirectory(prefix="cm_api_")
        self.addCleanup(self._socketDir.cleanup)
        self._cm = FakeClusterManagerApiServer(
            socket_dir=self._socketDir.name, clock=self._clock
        )
        await self._cm.async_start()
        self.addAsyncCleanup(self._cm.async_stop)
        self._client = self._newClient()
        self._handler = _RecordingHandler()
        moduleLogger = logging.getLogger(registry_entries.__name__)
        moduleLogger.addHandler(self._handler)
        self.addCleanup(moduleLogger.removeHandler, self._handler)

    def _newClient(
        self, *, base_url: str | None = None, deadline_seconds: float = 30.0
    ) -> HttpxClusterManagerApiClient:
        baseUrl = self._cm.base_url if base_url is None else base_url
        client = HttpxClusterManagerApiClient(
            base_url=baseUrl,
            client=self._cm.httpxClient(base_url=baseUrl or self._cm.base_url),
            image_pull_deadline_seconds=deadline_seconds,
        )
        self.addAsyncCleanup(client.async_close)
        return client

    def _assertNoSecretLogged(self) -> None:
        forbidden = [m.token for m in self._tokens.mints] + list(self._cm.passwords)
        self.assertTrue(forbidden)
        for record in self._handler.records:
            rendered = f"{record.getMessage()} {record.__dict__}"
            for secret in forbidden:
                self.assertNotIn(secret, rendered)


class RegistryEntriesTest(_Base):
    def _provider(
        self, *, client: HttpxClusterManagerApiClient | None = None, **kwargs: Any
    ) -> RegistryEntries:
        return RegistryEntries(
            client=client or self._client,
            token_source=self._tokens,
            cluster_id=_CLUSTER_ID,
            **kwargs,
        )

    async def _async_pass(
        self, provider: RegistryEntries, mappings=(_MAPPING,)
    ) -> dict[str, PullEntry]:
        return dict(
            await provider.async_entries(mappings=list(mappings), now_unix=self._clock.unix())
        )

    def _prefixesRequested(self, requests) -> list[str]:
        return [r.json()["target_resource"] for r in requests]

    # ------------------------------------------------------- empty base URL

    async def test_anEmptyBaseUrlMakesNoRequestAndErrorsOncePerTransition(self) -> None:
        provider = self._provider(client=self._newClient(base_url=""))
        for _ in range(3):
            self.assertEqual(await self._async_pass(provider), {})
        self.assertEqual(self._cm.requests, [])
        self.assertEqual(self._tokens.calls, 0)
        unset = self._handler.forEvent(REGISTRY_CLUSTER_MANAGER_API_UNSET_EVENT)
        self.assertEqual([r.levelno for r in unset], [logging.ERROR])
        self.assertEqual(unset[0].__dict__["mapping_count"], 1)

        # No mappings: nothing degraded; a mapping returning is a new transition.
        self.assertEqual(await self._async_pass(provider, []), {})
        self.assertEqual(await self._async_pass(provider), {})
        self.assertEqual(len(self._handler.forEvent(REGISTRY_CLUSTER_MANAGER_API_UNSET_EVENT)), 2)
        self.assertEqual(self._cm.requests, [])

    # ------------------------------------------------ the request and the 200

    async def test_eachRequestCarriesTheImagePullerBearerAndTheMapping(self) -> None:
        provider = self._provider()
        entries = await self._async_pass(provider)
        self._clock.advance(1800)
        await self._async_pass(provider)

        self.assertEqual(len(self._cm.requests), 2)
        self.assertEqual(len(self._tokens.mints), 2)
        for request, minted in zip(self._cm.requests, self._tokens.mints):
            self.assertEqual(request.method, "POST")
            self.assertEqual(
                request.path, f"/api/v1/clusters/{_CLUSTER_ID}/image-pull-credential"
            )
            # The pass's freshly minted `image-puller` token, `_token` Basic;
            # the real shared server-side parser, strict, recovers it.
            authorization = request.headers.get("authorization", "")
            self.assertEqual(
                authorization,
                "Basic "
                + base64.b64encode(f"_token:{minted.token}".encode("utf-8")).decode(
                    "ascii"
                ),
            )
            self.assertEqual(
                extractBasicToken([authorization], acceptAnyUsername=False), minted.token
            )
            self.assertEqual(
                request.json(),
                {
                    "connection_id": _MAPPING.connection_reference,
                    "target_resource": _MAPPING.repository_url_prefix,
                },
            )
        self.assertEqual(entries[_PREFIX].password, self._cm.passwords[0])

    async def test_anAcquisitionIsLoggedOnceWithTheMappingAndTheJti(self) -> None:
        provider = self._provider()
        await self._async_pass(provider)
        acquired = self._handler.forEvent(REGISTRY_ACQUIRED_EVENT)
        self.assertEqual([r.levelno for r in acquired], [logging.INFO])
        self.assertEqual(acquired[0].__dict__["mapping_id"], _MAPPING.id)
        self.assertEqual(acquired[0].__dict__["registry_host"], _HOST)
        self.assertEqual(acquired[0].__dict__["expires_at_unix"], _START_UNIX + 3600)
        self.assertEqual(
            acquired[0].__dict__["token_jti"], str(self._tokens.mints[0].token_id)
        )
        self._assertNoSecretLogged()

    async def test_anExpiresAtNotInTheFutureIsMalformedAndHoldsNothing(self) -> None:
        for expiresAt in (self._clock.now - datetime.timedelta(seconds=1), self._clock.now):
            with self.subTest(expires_at=expiresAt):
                provider = self._provider()
                self._handler.records.clear()
                self._cm.default = self._cm.login(expires_at=_rfc3339(expiresAt))
                self.assertEqual(await self._async_pass(provider), {})
                malformed = self._handler.forEvent(REGISTRY_ACQUIRE_MALFORMED_EVENT)
                self.assertEqual(
                    [r.__dict__["reason"] for r in malformed],
                    ["expires_at is not in the future"],
                )

    # ------------------------------------------------------------- rotation

    async def test_aGoodAcquisitionIsHeldToTheMidpointThenReacquired(self) -> None:
        provider = self._provider()

        entries = await self._async_pass(provider)
        self.assertEqual(
            entries,
            {
                _PREFIX: PullEntry(
                    username="oauth2accesstoken",
                    password=self._cm.passwords[0],
                    expires_at_unix=_START_UNIX + 3600,
                )
            },
        )
        self.assertEqual(len(self._cm.requests), 1)

        # Before the midpoint: the held entry, no request, no mint.
        self._clock.advance(1799)
        self.assertEqual(await self._async_pass(provider), entries)
        self.assertEqual(len(self._cm.requests), 1)
        self.assertEqual(self._tokens.calls, 1)

        # At the midpoint: one request, a new password.
        self._clock.advance(1)
        renewed = await self._async_pass(provider)
        self.assertEqual(len(self._cm.requests), 2)
        self.assertEqual(renewed[_PREFIX].password, self._cm.passwords[1])
        self.assertEqual(renewed[_PREFIX].expires_at_unix, _START_UNIX + 1800 + 3600)
        self._assertNoSecretLogged()

    async def test_aTransientFailureKeepsTheHeldEntryAndWarnsOncePerTransition(self) -> None:
        provider = self._provider()
        held = await self._async_pass(provider)

        self._clock.advance(1800)
        self._cm.default = statusAnswer(503, code="UNAVAILABLE")
        self.assertEqual(await self._async_pass(provider), held)
        self._clock.advance(60)
        self.assertEqual(await self._async_pass(provider), held)
        self.assertEqual(len(self._cm.requests), 3)
        retries = self._handler.forEvent(REGISTRY_ACQUIRE_RETRY_EVENT)
        self.assertEqual([r.levelno for r in retries], [logging.WARNING])
        self.assertEqual(retries[0].__dict__["status"], 503)
        self.assertIs(retries[0].__dict__["entry_kept"], True)
        self.assertEqual(retries[0].__dict__["mapping_id"], _MAPPING.id)

    async def test_aRefusalKeepsTheHeldEntryErrorsOnceAndASuccessReArms(self) -> None:
        for status, code in ((401, "UNAUTHENTICATED"), (403, "PERMISSION_DENIED"),
                              (404, "NOT_FOUND"), (409, "FAILED_PRECONDITION"),
                              (422, "INVALID_ARGUMENT")):
            with self.subTest(status=status):
                self._handler.records.clear()
                provider = self._provider()
                self._cm.default = self._cm.login()
                held = await self._async_pass(provider)

                self._clock.advance(1800)
                self._cm.default = statusAnswer(status, code=code)
                self.assertEqual(await self._async_pass(provider), held)
                self._clock.advance(60)
                self.assertEqual(await self._async_pass(provider), held)
                refused = self._handler.forEvent(REGISTRY_ACQUIRE_REFUSED_EVENT)
                self.assertEqual([r.levelno for r in refused], [logging.ERROR])
                self.assertEqual(refused[0].__dict__["status"], status)
                self.assertEqual(refused[0].__dict__["code"], code)

                # A 200 re-arms: the next refusal logs again.
                self._cm.default = self._cm.login()
                again = await self._async_pass(provider)
                self.assertEqual(again[_PREFIX].password, self._cm.passwords[-1])
                self._clock.advance(1800)
                self._cm.default = statusAnswer(status, code=code)
                self.assertEqual(await self._async_pass(provider), again)
                self.assertEqual(
                    len(self._handler.forEvent(REGISTRY_ACQUIRE_REFUSED_EVENT)), 2
                )

    async def test_aWrongKindFormatOrHostFailsClosedKeepsTheHeldEntryAndErrorsOnce(
        self,
    ) -> None:
        for name, answerer in {
            "kind": self._cm.login(kind="BEARER_TOKEN"),
            "format": self._cm.login(format_="gcp.gar-login.v1+json"),
            "host": self._cm.login(registry_host="eu-docker.pkg.dev"),
        }.items():
            with self.subTest(wrong=name):
                self._handler.records.clear()
                provider = self._provider()
                self._cm.default = self._cm.login()
                held = await self._async_pass(provider)

                self._clock.advance(1800)
                self._cm.default = answerer
                self.assertEqual(await self._async_pass(provider), held)
                self._clock.advance(60)
                self.assertEqual(await self._async_pass(provider), held)
                malformed = self._handler.forEvent(REGISTRY_ACQUIRE_MALFORMED_EVENT)
                self.assertEqual([r.levelno for r in malformed], [logging.ERROR])
                self.assertIs(malformed[0].__dict__["entry_kept"], True)

                # Past its expiry the held entry is dropped, not replaced.
                self._clock.advance(1800)
                self.assertEqual(await self._async_pass(provider), {})

    async def test_anExpiredHeldEntryIsDroppedWhenTheRetryFails(self) -> None:
        provider = self._provider()
        self.assertIn(_PREFIX, await self._async_pass(provider))

        self._cm.default = statusAnswer(503, code="UNAVAILABLE")
        self._clock.advance(3599)
        self.assertIn(_PREFIX, await self._async_pass(provider))
        self._clock.advance(1)
        self.assertEqual(await self._async_pass(provider), {})
        self._clock.advance(60)
        self.assertEqual(await self._async_pass(provider), {})
        # Kept, then dropped: two transitions, two lines.
        retries = self._handler.forEvent(REGISTRY_ACQUIRE_RETRY_EVENT)
        self.assertEqual([r.__dict__["entry_kept"] for r in retries], [True, False])

    async def test_beforeCertificationNoRequestIsMadeAndItIsInfoOnce(self) -> None:
        for failure in (IdentityMissing("no infrastructure key"), ValueError("no certificate")):
            with self.subTest(failure=type(failure).__name__):
                self._handler.records.clear()
                provider = self._provider()
                self._tokens.failWith = failure
                self.assertEqual(await self._async_pass(provider), {})
                self.assertEqual(await self._async_pass(provider), {})
                self.assertEqual(self._cm.requests, [])
                waiting = self._handler.forEvent(REGISTRY_TOKEN_UNAVAILABLE_EVENT)
                self.assertEqual([r.levelno for r in waiting], [logging.INFO])

        # Certified: the next pass acquires.
        self._tokens.failWith = None
        self.assertEqual(
            (await self._async_pass(provider))[_PREFIX].password, self._cm.passwords[0]
        )

    async def test_aMintFailureKeepsEveryHeldEntryAndMakesNoRequest(self) -> None:
        provider = self._provider()
        held = await self._async_pass(provider)
        self._clock.advance(1800)
        self._tokens.failWith = RuntimeError("secret-bearing message")
        self.assertEqual(await self._async_pass(provider), held)
        self.assertEqual(await self._async_pass(provider), held)
        self.assertEqual(len(self._cm.requests), 1)
        failures = self._handler.forEvent(REGISTRY_TOKEN_UNAVAILABLE_EVENT)
        self.assertEqual([r.levelno for r in failures], [logging.WARNING])
        self.assertNotIn("secret-bearing", failures[0].getMessage())

    async def test_aRemovedMappingIsForgottenAndAChangedOneDropsItsEntry(self) -> None:
        provider = self._provider()
        self.assertIn(_PREFIX, await self._async_pass(provider))

        # Removed: its entry is dropped at once, and it re-acquires on return.
        self.assertEqual(await self._async_pass(provider, []), {})
        returned = await self._async_pass(provider)
        self.assertEqual(returned[_PREFIX].password, self._cm.passwords[1])

        # The same id with another connection: the old entry is not this one's.
        self._cm.default = statusAnswer(503, code="UNAVAILABLE")
        moved = ImagePullConnection(
            id=_MAPPING.id,
            repository_url_prefix=_PREFIX,
            connection_reference=str(uuid.uuid4()),
        )
        self.assertEqual(await self._async_pass(provider, [moved]), {})
        self.assertEqual(
            self._cm.requests[-1].json()["connection_id"], moved.connection_reference
        )

        # The same id with another prefix: likewise.
        self._cm.default = self._cm.login()
        held = await self._async_pass(provider, [moved])
        self.assertIn(_PREFIX, held)
        self._cm.default = statusAnswer(503, code="UNAVAILABLE")
        other = ImagePullConnection(
            id=_MAPPING.id,
            repository_url_prefix=f"{_HOST}/example-project/elsewhere",
            connection_reference=moved.connection_reference,
        )
        self.assertEqual(await self._async_pass(provider, [other]), {})

        # Another id for the same prefix: likewise.
        self._cm.default = self._cm.login()
        self.assertIn(other.repository_url_prefix, await self._async_pass(provider, [other]))
        self._cm.default = statusAnswer(503, code="UNAVAILABLE")
        renamed = ImagePullConnection(
            id=str(uuid.uuid4()),
            repository_url_prefix=other.repository_url_prefix,
            connection_reference=other.connection_reference,
        )
        self.assertEqual(await self._async_pass(provider, [renamed]), {})

    async def test_twoMappingsWithOneIdEachKeepTheirOwnEntry(self) -> None:
        # The reader makes the prefix unique, not the id: the record is keyed
        # by prefix, so two mappings that share an id do not evict each other.
        sharedId = str(uuid.uuid4())
        first = ImagePullConnection(
            id=sharedId,
            repository_url_prefix=f"{_HOST}/example-project/first",
            connection_reference=str(uuid.uuid4()),
        )
        second = ImagePullConnection(
            id=sharedId,
            repository_url_prefix=f"{_HOST}/example-project/second",
            connection_reference=str(uuid.uuid4()),
        )
        provider = self._provider()
        entries = await self._async_pass(provider, [first, second])
        self._clock.advance(60)
        self.assertEqual(await self._async_pass(provider, [first, second]), entries)
        self.assertEqual(
            sorted(entries),
            sorted([first.repository_url_prefix, second.repository_url_prefix]),
        )
        self.assertNotEqual(
            entries[first.repository_url_prefix].password,
            entries[second.repository_url_prefix].password,
        )
        self.assertEqual(
            sorted(self._prefixesRequested(self._cm.requests)),
            sorted([first.repository_url_prefix, second.repository_url_prefix]),
        )

    async def test_aTransientStatusWithAnOverSizeBodyWarnsAndKeepsTheEntry(self) -> None:
        provider = self._provider()
        held = await self._async_pass(provider)
        self._clock.advance(1800)
        self._cm.default = lambda request: Answer(status=503, body=b"x" * 70 * 1024)
        self.assertEqual(await self._async_pass(provider), held)
        self.assertEqual(self._handler.forEvent(REGISTRY_ACQUIRE_MALFORMED_EVENT), [])
        retries = self._handler.forEvent(REGISTRY_ACQUIRE_RETRY_EVENT)
        self.assertEqual([r.levelno for r in retries], [logging.WARNING])
        self.assertEqual(retries[0].__dict__["status"], 503)

    async def test_noSecretReachesAnyLogRecordThroughEveryPath(self) -> None:
        provider = self._provider()
        await self._async_pass(provider)
        for answerer in (
            statusAnswer(503),
            statusAnswer(403, code="PERMISSION_DENIED"),
            self._cm.login(registry_host="eu-docker.pkg.dev"),
            self._cm.login(),
        ):
            self._clock.advance(1800)
            self._cm.default = answerer
            await self._async_pass(provider)
        self.assertGreater(len(self._handler.records), 3)
        self._assertNoSecretLogged()

    # ----------------------------------------------------- the budget

    async def test_twentyMappingsFillInThreePassesOfTheBudget(self) -> None:
        self.assertEqual(ACQUISITION_BUDGET, 8)
        mappings = [_mapping(i) for i in range(20)]
        provider = self._provider()
        prefixes = [m.repository_url_prefix for m in mappings]

        counts = []
        for passNumber in range(1, 5):
            before = len(self._cm.requests)
            entries = await self._async_pass(provider, mappings)
            counts.append(len(self._cm.requests) - before)
            self._clock.advance(60)
            if passNumber == 1:
                # Never attempted, all tied: document order.
                self.assertEqual(
                    sorted(self._prefixesRequested(self._cm.requests)), prefixes[:8]
                )
                self.assertEqual(sorted(entries), prefixes[:8])
            elif passNumber == 2:
                self.assertEqual(
                    sorted(self._prefixesRequested(self._cm.requests[8:])),
                    prefixes[8:16],
                )
                self.assertEqual(sorted(entries), prefixes[:16])
            elif passNumber == 3:
                self.assertEqual(
                    sorted(self._prefixesRequested(self._cm.requests[16:])),
                    prefixes[16:],
                )
                self.assertEqual(sorted(entries), prefixes)
        self.assertEqual(counts, [8, 8, 4, 0])
        # One token per pass that acquired.
        self.assertEqual(self._tokens.calls, 3)

    async def test_failedMappingsDoNotStarveTheOthers(self) -> None:
        mappings = [_mapping(i) for i in range(12)]
        provider = self._provider()
        # The first eight always fail; the last four still get their turn.
        for mapping in mappings[:8]:
            self._cm.byConnection[mapping.connection_reference] = statusAnswer(503)
        await self._async_pass(provider, mappings)
        entries = await self._async_pass(provider, mappings)
        self.assertEqual(
            sorted(self._prefixesRequested(self._cm.requests[8:])),
            sorted([m.repository_url_prefix for m in mappings[8:]] +
                   [m.repository_url_prefix for m in mappings[:4]]),
        )
        self.assertEqual(
            sorted(entries), sorted(m.repository_url_prefix for m in mappings[8:])
        )

    async def test_failingMappingsDoNotStarveARenewal(self) -> None:
        # Eight no-entry mappings fail every pass, which fills the budget of 8;
        # the healthy mapping past its midpoint still renews and never loses
        # its entry. Refused and transient failures alike.
        for status, code in ((403, "PERMISSION_DENIED"), (503, "UNAVAILABLE")):
            with self.subTest(status=status):
                ticks = iter(range(1, 1000))
                provider = self._provider(monotonic=lambda: float(next(ticks)))
                healthy = _mapping(99)
                failing = [_mapping(i) for i in range(8)]
                for mapping in failing:
                    self._cm.byConnection[mapping.connection_reference] = statusAnswer(
                        status, code=code
                    )
                document = [healthy] + failing
                entries = await self._async_pass(provider, document)
                self.assertEqual(list(entries), [healthy.repository_url_prefix])
                expiresAt = entries[healthy.repository_url_prefix].expires_at_unix
                acquiredAt = self._clock.unix()
                self._clock.advance(60)
                await self._async_pass(provider, document)

                # Past the midpoint: requested and renewed within two passes.
                self._clock.advance(acquiredAt + 1800 - self._clock.unix())
                before = len(self._cm.requests)
                for _ in range(2):
                    entries = await self._async_pass(provider, document)
                    if entries[healthy.repository_url_prefix].expires_at_unix != expiresAt:
                        break
                self.assertIn(
                    healthy.repository_url_prefix,
                    self._prefixesRequested(self._cm.requests[before:]),
                )
                self.assertNotEqual(
                    entries[healthy.repository_url_prefix].expires_at_unix, expiresAt
                )

                # Each later pass at one second before the held entry's expiry:
                # the entry is always there and is renewed each time.
                for _ in range(4):
                    expiresAt = entries[healthy.repository_url_prefix].expires_at_unix
                    self._clock.advance(expiresAt - 1 - self._clock.unix())
                    entries = await self._async_pass(provider, document)
                    self.assertIn(healthy.repository_url_prefix, entries)
                    self.assertNotEqual(
                        entries[healthy.repository_url_prefix].expires_at_unix, expiresAt
                    )
                self.assertEqual(list(entries), [healthy.repository_url_prefix])

    async def test_everyFailingMappingIsRetriedInTurn(self) -> None:
        self.assertEqual(ACQUISITION_BUDGET, 8)
        ticks = iter(range(1, 1000))
        provider = self._provider(monotonic=lambda: float(next(ticks)))
        # Four that held an entry (lifetime 600), refused from the midpoint
        # on, so they are expired and failing; eight that never held one.
        expired = [_mapping(i) for i in range(4)]
        noEntry = [_mapping(i) for i in range(4, 12)]
        for mapping in expired:
            self._cm.byConnection[mapping.connection_reference] = self._cm.login(
                lifetime=600
            )
        self.assertEqual(len(await self._async_pass(provider, expired)), 4)
        for mapping in expired + noEntry:
            self._cm.byConnection[mapping.connection_reference] = statusAnswer(
                403, code="PERMISSION_DENIED"
            )
        self._clock.advance(300)
        self.assertEqual(len(await self._async_pass(provider, expired)), 4)
        self._clock.advance(300)

        before = len(self._cm.requests)
        document = noEntry + expired
        for _ in range(2):
            self.assertEqual(await self._async_pass(provider, document), {})
            self._clock.advance(60)
        requested = self._prefixesRequested(self._cm.requests[before:])
        self.assertEqual(len(requested), 16)
        self.assertEqual(
            set(requested), {m.repository_url_prefix for m in document}
        )

    async def test_aMappingThatRecoversRegainsItsRank(self) -> None:
        # Budget 1, so each pass's single request reads the order off the log.
        ticks = iter(range(1, 1000))
        provider = self._provider(budget=1, monotonic=lambda: float(next(ticks)))
        recovering = _mapping(0)
        failing = _mapping(1)
        self._cm.byConnection[failing.connection_reference] = statusAnswer(
            403, code="PERMISSION_DENIED"
        )
        self._cm.byConnection[recovering.connection_reference] = statusAnswer(
            403, code="PERMISSION_DENIED"
        )
        # failing@1 (refused); recovering@2 (refused, a new mapping goes
        # first); failing@3 (the older failed attempt); recovering@4, accepted.
        await self._async_pass(provider, [failing])
        await self._async_pass(provider, [failing, recovering])
        await self._async_pass(provider, [failing, recovering])
        self._cm.byConnection[recovering.connection_reference] = self._cm.login(
            lifetime=600
        )
        entries = await self._async_pass(provider, [failing, recovering])
        self.assertIn(recovering.repository_url_prefix, entries)
        self.assertEqual(
            self._prefixesRequested(self._cm.requests),
            [m.repository_url_prefix for m in (failing, recovering, failing, recovering)],
        )

        # Expired, it needs an acquisition again, as does the still-failing
        # no-entry mapping, whose last attempt is the older: the recovered
        # mapping goes first, by rank.
        self._clock.advance(600)
        await self._async_pass(provider, [failing, recovering])
        self.assertEqual(
            self._prefixesRequested(self._cm.requests[-1:]),
            [recovering.repository_url_prefix],
        )

    async def test_theBudgetOrderIsNoEntryThenExpiredThenPastMidpointByOldestAttempt(
        self,
    ) -> None:
        # Budget 1, so each pass's single request reads the order off the log.
        ticks = iter(range(1, 1000))
        provider = self._provider(budget=1, monotonic=lambda: float(next(ticks)))
        x1, x2, p1, p2, f, na1, na2, nn = (_mapping(i) for i in range(8))
        for mapping in (x1, x2):
            self._cm.byConnection[mapping.connection_reference] = self._cm.login(lifetime=600)
        for mapping in (p1, p2):
            self._cm.byConnection[mapping.connection_reference] = self._cm.login(lifetime=2000)
        self._cm.byConnection[f.connection_reference] = self._cm.login(lifetime=100_000)
        for mapping in (na1, na2):
            self._cm.byConnection[mapping.connection_reference] = statusAnswer(503)

        # One new mapping per pass, so each is the pass's only candidate:
        # attempts x1@1, x2@2, p1@3, p2@4, f@5, na2@6, then na1@7 (never
        # attempted, so ahead of na2).
        current: list[ImagePullConnection] = []
        for mapping in (x1, x2, p1, p2, f, na2, na1):
            current.append(mapping)
            await self._async_pass(provider, current)
        self.assertEqual(
            self._prefixesRequested(self._cm.requests),
            [m.repository_url_prefix for m in (x1, x2, p1, p2, f, na2, na1)],
        )

        # At 1100 s: x1 and x2 have expired, p1 and p2 are past their midpoint,
        # f is fresh; na1 and na2 have no entry and their last attempt failed,
        # so they go behind every other, oldest attempt first. Everything
        # succeeds from now on. Document order is the reverse of the expected
        # order within each rank, so only the rank and the last attempt can
        # produce it.
        self._clock.advance(1100)
        self._cm.byConnection.clear()
        document = [p2, p1, x2, x1, f, na1, na2, nn]
        before = len(self._cm.requests)
        for _ in range(10):
            await self._async_pass(provider, document)
        self.assertEqual(
            self._prefixesRequested(self._cm.requests[before:]),
            [m.repository_url_prefix for m in (nn, x1, x2, p1, p2, na2, na1)],
        )

    async def test_onePassIssuesItsAcquisitionsConcurrently(self) -> None:
        mappings = [_mapping(i) for i in range(ACQUISITION_BUDGET)]
        # Each request is held until all eight have arrived: only a pass that
        # has all eight in flight at once gets any answer before the deadline.
        self._cm.holdUntil = ACQUISITION_BUDGET
        provider = self._provider(client=self._newClient(deadline_seconds=2.0))
        entries = await self._async_pass(provider, mappings)
        self.assertEqual(
            sorted(entries), sorted(m.repository_url_prefix for m in mappings)
        )
        self.assertEqual(self._handler.forEvent(REGISTRY_ACQUIRE_RETRY_EVENT), [])

    async def test_aPassWhoseRequestsAllHangIsBoundedByAboutOneDeadline(self) -> None:
        deadline = 0.5
        mappings = [_mapping(i) for i in range(ACQUISITION_BUDGET + 4)]
        self._cm.hang = True
        provider = self._provider(client=self._newClient(deadline_seconds=deadline))
        started = time.monotonic()
        self.assertEqual(await self._async_pass(provider, mappings), {})
        elapsed = time.monotonic() - started
        self.assertEqual(len(self._cm.requests), ACQUISITION_BUDGET)
        # Sequential would be eight deadlines (4 s); concurrent is about one.
        self.assertLess(elapsed, 3 * deadline)
        retries = self._handler.forEvent(REGISTRY_ACQUIRE_RETRY_EVENT)
        self.assertEqual(len(retries), ACQUISITION_BUDGET)


if __name__ == "__main__":
    unittest.main()
