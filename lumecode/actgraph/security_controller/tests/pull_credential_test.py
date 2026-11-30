"""Tests for `PullCredentialComposer` (design §8.3, "The image pull credential").

Two suites.

`PullCredentialComposerTest` drives the composer through its public seam with
real `Secret` values, real three-field `ImagePullConnection` mappings and real
`MintedAccessToken`s. The token source is an `async def` returning a
`MintedAccessToken` built with real fields: the composer never verifies or
decodes the token, so a string stands in for it there. The registry entry
provider is a real class implementing `RegistryEntryProvider`, standing in for
`RegistryEntries`. The clock is injected. Every case decodes the written
`.dockerconfigjson` and asserts the `auths` document and the digest.

`RegistryCompositionTest` composes with the real `RegistryEntries` and
`HttpxClusterManagerApiClient`; Cluster Manager's image-pull route, the one
external dependency, is `FakeClusterManagerApiServer` on a Unix domain socket,
speaking the route's real JSON, dialled through httpx's real UDS transport.

`ImagePullerMintTest` is the mint path with nothing stubbed but the Service
Identity Manager: the security schema's in-memory PostgreSQL over a UNIX domain
socket, the real `SecurityStore`, real enrollment, the real
`ServiceIdentityTokenMinter`, `FakeSimApi` (which enforces the real certify
state machine), and the real `FlowServerIdentityManager` for `image-puller`
as the token source. The LORe entry's password is verified with the tokens
library as the `image-puller` principal, and so is the bearer the real
`RegistryEntries` sends to the fake Cluster Manager route.

No `unittest.mock` appears in this file.
"""

from __future__ import annotations

import asyncio
import base64
import datetime
import json
import logging
import os
import pathlib
import socket
import subprocess
import tempfile
import threading
import time
import unittest
import uuid
from typing import Any, Mapping, Sequence

from cryptography.hazmat.primitives.asymmetric import ed25519
from python.runfiles import Runfiles
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

from lumecode.base.python.logging import lumesof_logging
from lumecode.iam.http_token_transport.basic_token import extractBasicToken
from lumecode.crdb.schemas.security_controller.db_orm_models import (
    TabSecurityControllerIdentity,
)
from lumecode.iam.service_identity_manager.api.fake import FakeSimApi
from lumecode.iam.service_identity_tokens.contract import (
    parseServicePrincipal,
    ServiceTokenVerifierConfig,
)
from lumecode.iam.service_identity_tokens.verifier import verifyServiceAccessToken
from lumecode.actgraph.cluster.fake_authority_bootstrap import (
    FAKE_AUTHORITY_SERVICES_AUDIENCE,
    FAKE_TOKEN_ENV,
)
from lumecode.actgraph.runtime.v1.executor.kubernetes.kubernetes_api import Secret
from lumecode.actgraph.security_controller.custody.keys import (
    ClusterSecretKeyWrapper,
    imagePullerPrincipal,
)
from lumecode.actgraph.security_controller.custody.store import (
    IdentityMissing,
    SecurityStore,
)
from lumecode.actgraph.security_controller.enrollment import (
    EnrollmentConfig,
    EnrollmentOutcome,
    Enroller,
)
from lumecode.actgraph.security_controller.flow_server_identity import (
    FlowServerIdentityConfig,
    FlowServerIdentityManager,
    ImagePullerNotCertified,
    InfrastructureOutcome,
)
from lumecode.actgraph.security_controller.health_report import (
    MintedAccessToken,
    ServiceIdentityTokenMinter,
)
from lumecode.actgraph.security_controller.cluster_manager_api import (
    HttpxClusterManagerApiClient,
)
from lumecode.actgraph.security_controller.tests.fake_cluster_manager_api_server import (
    FakeClusterManagerApiServer,
    statusAnswer,
)
from lumecode.actgraph.security_controller.workload import lore_token, pull_credential
from lumecode.actgraph.security_controller.workload.image_pull_connections import (
    ImagePullConnection,
)
from lumecode.actgraph.security_controller.workload.pull_credential import (
    DOCKERCONFIGJSON_KEY,
    DOCKERCONFIGJSON_SECRET_TYPE,
    LORE_USERNAME,
    PULL_DOCUMENT_COMPOSED_EVENT,
    PULL_DOCUMENT_EMPTY_EVENT,
    PULL_DOCUMENT_RESIDUAL_EVENT,
    PULL_LORE_MINT_FAILED_EVENT,
    PULL_REGISTRY_PROVIDER_FAILED_EVENT,
    PULL_SOURCE_MALFORMED_EVENT,
    ComposedDocument,
    NoRegistryEntries,
    PullCredentialComposer,
    PullEntry,
    RegistryEntryProvider,
    secretDigest,
)
from lumecode.actgraph.security_controller.workload.registry_entries import (
    RegistryEntries,
)
from lumecode.iam.common.token_contract import AudiencePolicy

logger = logging.getLogger(__name__)

_SECRET_NAME = "gar-pull"
_START = datetime.datetime(2026, 10, 30, 12, 0, 0, tzinfo=datetime.timezone.utc)
# `--lore-registry-host` as the binary normalizes it: a bare host.
_LORE_PREFIX = "lore.api.lumesof-staging.dev"
_MAPPED_PREFIX = "us-central1-docker.pkg.dev/example-project/operators"
_COPIED_HOST = "us-docker.pkg.dev"
# A copied entry as the deploy writes one, `email` and all: the composer must
# carry the whole object through unchanged.
_COPIED_ENTRY = {
    "username": "oauth2accesstoken",
    "password": "copied-password-not-for-logs",
    "auth": base64.b64encode(b"oauth2accesstoken:copied-password-not-for-logs").decode(),
    "email": "deployer@example.test",
}

# One accepted mapping, in Cluster Manager's three-field shape.
_MAPPING = ImagePullConnection(
    id=str(uuid.uuid4()),
    repository_url_prefix=_MAPPED_PREFIX,
    connection_reference=str(uuid.uuid4()),
)


class _MutableClock:
    def __init__(self, now: datetime.datetime) -> None:
        self.now = now

    def __call__(self) -> datetime.datetime:
        return self.now

    def advance(self, seconds: int) -> None:
        self.now = self.now + datetime.timedelta(seconds=seconds)


class _TokenSource:
    """An `async def` token source minting one-hour tokens at the clock's now.

    `failWith` makes every call raise it, which is how a test reaches a mint
    that fails: `IdentityMissing` before certification, a store outage after.
    `calls` counts every call, failed ones included.
    """

    def __init__(self, clock: _MutableClock) -> None:
        self._clock = clock
        self.mints: list[MintedAccessToken] = []
        self.calls = 0
        self.failWith: Exception | None = None

    async def __call__(self) -> MintedAccessToken:
        self.calls += 1
        if self.failWith is not None:
            raise self.failWith
        issued = int(self._clock().timestamp())
        minted = MintedAccessToken(
            token=f"image-puller-token-{len(self.mints)}-{uuid.uuid4().hex}",
            token_id=uuid.uuid4(),
            issued_at_unix=issued,
            expires_at_unix=issued + 3600,
        )
        self.mints.append(minted)
        return minted


class _RegistryEntries:
    """A real `RegistryEntryProvider`: fixed entries, or a raised failure.

    Stands in for `RegistryEntries`, which acquires from Cluster Manager, an
    external service. It records the mappings it is given on every call, so a test can
    assert the composer passes every accepted mapping.
    """

    def __init__(self, entries: Mapping[str, PullEntry] | None = None) -> None:
        self.entries = dict(entries or {})
        self.raising: Exception | None = None
        self.calls: list[tuple[ImagePullConnection, ...]] = []

    async def async_entries(
        self, *, mappings: Sequence[ImagePullConnection], now_unix: int
    ) -> Mapping[str, PullEntry]:
        self.calls.append(tuple(mappings))
        if self.raising is not None:
            raise self.raising
        return dict(self.entries)


# Checked here rather than trusted: the fake is the protocol's real shape.
_PROVIDER_CHECK: RegistryEntryProvider = _RegistryEntries()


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


def _sourceSecret(auths: Mapping[str, Any]) -> Secret:
    """The deploy's `dockerconfigjson` Secret, encoded as the API server returns it."""
    payload = json.dumps({"auths": dict(auths)}).encode()
    return Secret(
        name=_SECRET_NAME,
        type=DOCKERCONFIGJSON_SECRET_TYPE,
        data={DOCKERCONFIGJSON_KEY: base64.b64encode(payload).decode()},
    )


def _decodedAuths(document: ComposedDocument) -> dict[str, Any]:
    raw = base64.b64decode(document.secret.data[DOCKERCONFIGJSON_KEY], validate=True)
    parsed = json.loads(raw)
    return parsed["auths"]


def _loreAuths(token: str) -> dict[str, str]:
    return {
        "username": LORE_USERNAME,
        "password": token,
        "auth": base64.b64encode(f"{LORE_USERNAME}:{token}".encode()).decode(),
    }


def _registryEntry(*, password: str, expiresAtUnix: int) -> PullEntry:
    return PullEntry(
        username="oauth2accesstoken", password=password, expires_at_unix=expiresAtUnix
    )


def _registryAuths(password: str) -> dict[str, str]:
    return {
        "username": "oauth2accesstoken",
        "password": password,
        "auth": base64.b64encode(f"oauth2accesstoken:{password}".encode()).decode(),
    }


class PullCredentialComposerTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        logging.basicConfig(
            level=logging.INFO,
            format="%(asctime)s %(levelname)s %(name)s %(message)s",
        )
        self._clock = _MutableClock(_START)
        self._tokens = _TokenSource(self._clock)
        self._handler = _RecordingHandler()
        # The mint-failure lines come from the shared token provider the
        # composer holds, so its module is listened to as well.
        for module in (pull_credential.__name__, lore_token.__name__):
            moduleLogger = logging.getLogger(module)
            moduleLogger.addHandler(self._handler)
            self.addCleanup(moduleLogger.removeHandler, self._handler)

    def _composer(
        self,
        *,
        registry_entries: RegistryEntryProvider | None = None,
        lore_registry_host: str = _LORE_PREFIX,
    ) -> PullCredentialComposer:
        return PullCredentialComposer(
            secret_name=_SECRET_NAME,
            token_source=self._tokens,
            registry_entries=(
                NoRegistryEntries() if registry_entries is None else registry_entries
            ),
            lore_registry_host=lore_registry_host,
            clock=self._clock,
        )

    def _nowUnix(self) -> int:
        return int(self._clock().timestamp())

    def _assertWellFormed(self, document: ComposedDocument) -> None:
        self.assertEqual(document.secret.name, _SECRET_NAME)
        self.assertEqual(document.secret.type, DOCKERCONFIGJSON_SECRET_TYPE)
        self.assertEqual(list(document.secret.data), [DOCKERCONFIGJSON_KEY])
        self.assertEqual(document.digest, secretDigest(document.secret))
        self.assertEqual(document.entry_count, len(_decodedAuths(document)))

    # ---------------------------------------------------------- the LORe entry

    async def test_aLoreHostComposesOneLoreEntryUnderIt(self) -> None:
        composer = self._composer()

        document = await composer.async_compose(
            mappings=(), source=None, source_read_ok=True
        )

        assert document is not None
        self._assertWellFormed(document)
        self.assertEqual(
            _decodedAuths(document), {_LORE_PREFIX: _loreAuths(self._tokens.mints[0].token)}
        )
        self.assertEqual((document.entry_count, document.copied_count), (1, 0))
        self.assertEqual(len(self._handler.forEvent(PULL_DOCUMENT_COMPOSED_EVENT)), 1)
        composed = self._handler.forEvent(PULL_DOCUMENT_COMPOSED_EVENT)[0]
        self.assertEqual(composed.levelno, logging.INFO)
        self.assertEqual(
            composed.__dict__.get("token_jti"), str(self._tokens.mints[0].token_id)
        )

        # The same pass again: one mint, the same bytes, no second line.
        again = await composer.async_compose(
            mappings=(), source=None, source_read_ok=True
        )
        assert again is not None
        self.assertEqual(again.digest, document.digest)
        self.assertEqual(len(self._tokens.mints), 1)
        self.assertEqual(len(self._handler.forEvent(PULL_DOCUMENT_COMPOSED_EVENT)), 1)
        self.assertIs(composer.lastDocument(), again)

    async def test_anEmptyLoreHostComposesNoLoreEntryAndNeverMints(self) -> None:
        """Design §8.3, "The LORe entry": empty means no LORe entry."""
        composer = self._composer(lore_registry_host="")
        source = _sourceSecret({_COPIED_HOST: _COPIED_ENTRY})

        for _ in range(3):
            document = await composer.async_compose(
                mappings=[_MAPPING], source=source, source_read_ok=True
            )
            assert document is not None
            self._assertWellFormed(document)
            self.assertEqual(_decodedAuths(document), {_COPIED_HOST: _COPIED_ENTRY})
            # Past any token's midpoint: still nothing minted.
            self._clock.advance(1800)

        self.assertEqual(self._tokens.calls, 0)
        self.assertEqual(self._handler.forEvent(PULL_LORE_MINT_FAILED_EVENT), [])

    async def test_theLoreEntryWinsOverACopiedKeyOfItsHost(self) -> None:
        composer = self._composer()
        source = _sourceSecret({_LORE_PREFIX: _COPIED_ENTRY, _COPIED_HOST: _COPIED_ENTRY})

        document = await composer.async_compose(
            mappings=(), source=source, source_read_ok=True
        )

        assert document is not None
        self._assertWellFormed(document)
        auths = _decodedAuths(document)
        self.assertEqual(
            auths,
            {
                _LORE_PREFIX: _loreAuths(self._tokens.mints[0].token),
                _COPIED_HOST: _COPIED_ENTRY,
            },
        )
        self.assertNotEqual(auths[_LORE_PREFIX], _COPIED_ENTRY)
        self.assertEqual(document.copied_count, 1)

    # ------------------------------------------------------ the registry entry

    async def test_aRegistryEntryWinsOverACopiedKeyAndAnExpiredOneIsDropped(
        self,
    ) -> None:
        provider = _RegistryEntries(
            {
                _MAPPED_PREFIX: _registryEntry(
                    password="registry-password", expiresAtUnix=self._nowUnix() + 3600
                )
            }
        )
        composer = self._composer(registry_entries=provider)
        source = _sourceSecret({_MAPPED_PREFIX: _COPIED_ENTRY})

        document = await composer.async_compose(
            mappings=[_MAPPING], source=source, source_read_ok=True
        )
        assert document is not None
        self._assertWellFormed(document)
        self.assertEqual(
            _decodedAuths(document),
            {
                _LORE_PREFIX: _loreAuths(self._tokens.mints[0].token),
                _MAPPED_PREFIX: _registryAuths("registry-password"),
            },
        )
        self.assertEqual(document.copied_count, 0)
        # Every accepted mapping reaches the provider.
        self.assertEqual(provider.calls, [(_MAPPING,)])
        composed = self._handler.forEvent(PULL_DOCUMENT_COMPOSED_EVENT)
        self.assertEqual(
            [r.__dict__.get("mapping_without_entry_count") for r in composed], [0]
        )

        # At its expiry the entry is dropped and the copy stands in again.
        # The provider still answers the expired entry; the mapping counts as
        # having none, because none was written.
        self._clock.advance(3600)
        expired = await composer.async_compose(
            mappings=[_MAPPING], source=source, source_read_ok=True
        )
        assert expired is not None
        auths = _decodedAuths(expired)
        self.assertEqual(auths[_MAPPED_PREFIX], _COPIED_ENTRY)
        self.assertEqual(set(auths), {_LORE_PREFIX, _MAPPED_PREFIX})
        composed = self._handler.forEvent(PULL_DOCUMENT_COMPOSED_EVENT)
        self.assertEqual(
            [r.__dict__.get("mapping_without_entry_count") for r in composed], [0, 1]
        )

    async def test_aMappingWithNoRegistryEntryKeepsItsCopiedKeyAndUnmappedKeysAreCarried(
        self,
    ) -> None:
        composer = self._composer()
        source = _sourceSecret({_MAPPED_PREFIX: _COPIED_ENTRY, _COPIED_HOST: _COPIED_ENTRY})

        document = await composer.async_compose(
            mappings=[_MAPPING], source=source, source_read_ok=True
        )

        assert document is not None
        self._assertWellFormed(document)
        self.assertEqual(
            _decodedAuths(document),
            {
                _LORE_PREFIX: _loreAuths(self._tokens.mints[0].token),
                # `NoRegistryEntries`: the mapping's copied key stands in,
                # identical, `email` included.
                _MAPPED_PREFIX: _COPIED_ENTRY,
                # Unmapped: carried through unchanged.
                _COPIED_HOST: _COPIED_ENTRY,
            },
        )
        self.assertEqual((document.entry_count, document.copied_count), (3, 2))

    async def test_aRegistryEntryForAPrefixNoMappingNamesIsNotWritten(self) -> None:
        provider = _RegistryEntries(
            {
                "other.example.test/repo": _registryEntry(
                    password="stray-password", expiresAtUnix=self._nowUnix() + 3600
                )
            }
        )
        composer = self._composer(registry_entries=provider, lore_registry_host="")

        self.assertIsNone(
            await composer.async_compose(
                mappings=[_MAPPING], source=None, source_read_ok=True
            )
        )

    # ---------------------------------------------------- empty and residual

    async def test_noLoreHostNoMappingsAndAnEmptySourceIsEmptyAndLogsOnce(
        self,
    ) -> None:
        composer = self._composer(lore_registry_host="")
        source = _sourceSecret({})

        self.assertIsNone(
            await composer.async_compose(mappings=(), source=source, source_read_ok=True)
        )
        empty = self._handler.forEvent(PULL_DOCUMENT_EMPTY_EVENT)
        self.assertEqual(len(empty), 1)
        self.assertEqual(empty[0].levelno, logging.INFO)
        self.assertEqual(empty[0].__dict__.get("lore_registry_host_set"), False)
        self.assertEqual(empty[0].__dict__.get("mapping_count"), 0)

        self.assertIsNone(
            await composer.async_compose(mappings=(), source=source, source_read_ok=True)
        )
        self.assertEqual(len(self._handler.forEvent(PULL_DOCUMENT_EMPTY_EVENT)), 1)
        self.assertIsNone(composer.lastDocument())
        self.assertEqual(self._tokens.calls, 0)

    async def test_noLoreHostNoMappingsAndASource404ComposesNothing(self) -> None:
        composer = self._composer(lore_registry_host="")

        self.assertIsNone(
            await composer.async_compose(mappings=(), source=None, source_read_ok=True)
        )
        empty = self._handler.forEvent(PULL_DOCUMENT_EMPTY_EVENT)
        self.assertEqual(len(empty), 1)
        self.assertEqual(empty[0].levelno, logging.INFO)
        self.assertEqual(empty[0].__dict__.get("source_state"), "absent")

    async def test_aFailedReadWithNothingHeldWritesNothingAndLogsTheResidual(
        self,
    ) -> None:
        composer = self._composer()

        for _ in range(2):
            self.assertIsNone(
                await composer.async_compose(
                    mappings=(), source=None, source_read_ok=False
                )
            )
        # Every pass, not once: the residual is a standing condition.
        self.assertEqual(len(self._handler.forEvent(PULL_DOCUMENT_RESIDUAL_EVENT)), 2)
        self.assertEqual(self._handler.forEvent(PULL_DOCUMENT_EMPTY_EVENT), [])
        # Nothing is composed, so nothing is minted.
        self.assertEqual(self._tokens.calls, 0)

    async def test_noAcceptedConnectionsSetSinceRestartWritesNothing(self) -> None:
        composer = self._composer()

        self.assertIsNone(
            await composer.async_compose(
                mappings=(),
                source=_sourceSecret({_COPIED_HOST: _COPIED_ENTRY}),
                source_read_ok=True,
                connections_known=False,
            )
        )
        residual = self._handler.forEvent(PULL_DOCUMENT_RESIDUAL_EVENT)
        self.assertEqual(len(residual), 1)
        self.assertIn("connections", residual[0].getMessage())

    async def test_aFailedReadUsesTheHeldSourcesCopiedEntries(self) -> None:
        composer = self._composer()
        await composer.async_compose(
            mappings=(),
            source=_sourceSecret({_COPIED_HOST: _COPIED_ENTRY}),
            source_read_ok=True,
        )

        document = await composer.async_compose(
            mappings=(), source=None, source_read_ok=False
        )

        assert document is not None
        self._assertWellFormed(document)
        self.assertEqual(
            _decodedAuths(document),
            {
                _LORE_PREFIX: _loreAuths(self._tokens.mints[0].token),
                _COPIED_HOST: _COPIED_ENTRY,
            },
        )

    async def test_aDocumentThatBecomesEmptyWarnsAndKeepsTheLastDocument(
        self,
    ) -> None:
        """The mapping is removed and nothing else is held: the document is empty."""
        provider = _RegistryEntries(
            {
                _MAPPED_PREFIX: _registryEntry(
                    password="registry-password", expiresAtUnix=self._nowUnix() + 3600
                )
            }
        )
        composer = self._composer(registry_entries=provider, lore_registry_host="")
        earlier = await composer.async_compose(
            mappings=[_MAPPING], source=None, source_read_ok=True
        )
        assert earlier is not None

        self.assertIsNone(
            await composer.async_compose(mappings=(), source=None, source_read_ok=True)
        )

        empty = self._handler.forEvent(PULL_DOCUMENT_EMPTY_EVENT)
        self.assertEqual(len(empty), 1)
        self.assertEqual(empty[0].levelno, logging.WARNING)
        self.assertIs(composer.lastDocument(), earlier)

    async def test_theLastDocumentIsNotHandedOutPastItsTokensExpiry(self) -> None:
        composer = self._composer()
        await composer.async_compose(mappings=(), source=None, source_read_ok=True)
        self._clock.advance(3599)
        self.assertIsNotNone(composer.lastDocument())
        self._clock.advance(1)
        self.assertIsNone(composer.lastDocument())

    async def test_anExpiredLoreEntryIsDroppedAndTheOtherEntriesAreHandedOut(
        self,
    ) -> None:
        """Design §8.3, "Each entry fails alone", at admission.

        The LORe token expires at T1, the registry entry at T2 > T1. Between
        them the last document is handed out without the LORe key, with the
        registry entry and the copied key, rendered as a pass renders it.
        """
        nowUnix = self._nowUnix()
        provider = _RegistryEntries(
            {
                _MAPPED_PREFIX: _registryEntry(
                    password="registry-password", expiresAtUnix=nowUnix + 7200
                )
            }
        )
        composer = self._composer(registry_entries=provider)
        composed = await composer.async_compose(
            mappings=[_MAPPING],
            source=_sourceSecret({_COPIED_HOST: _COPIED_ENTRY}),
            source_read_ok=True,
        )
        assert composed is not None
        self.assertIn(_LORE_PREFIX, _decodedAuths(composed))

        self._clock.advance(3600)
        document = composer.lastDocument()

        assert document is not None
        self._assertWellFormed(document)
        self.assertEqual(
            _decodedAuths(document),
            {
                _MAPPED_PREFIX: _registryAuths("registry-password"),
                _COPIED_HOST: _COPIED_ENTRY,
            },
        )
        self.assertEqual((document.entry_count, document.copied_count), (2, 1))
        self.assertNotEqual(document.digest, composed.digest)
        # Handing it out changes no pass state: asked again at the same clock,
        # it hands out the same document.
        again = composer.lastDocument()
        assert again is not None
        self.assertEqual(again.digest, document.digest)

        # Past T2 too: only the copied key is left.
        self._clock.advance(3600)
        document = composer.lastDocument()
        assert document is not None
        self.assertEqual(_decodedAuths(document), {_COPIED_HOST: _COPIED_ENTRY})
        self.assertEqual((document.entry_count, document.copied_count), (1, 1))
        # Nothing `lastDocument` did altered what the composer holds: twice in
        # a row gives the same digest, and the held document is still the one
        # the pass composed, not a rendering handed out since.
        first = composer.lastDocument()
        second = composer.lastDocument()
        assert first is not None and second is not None
        self.assertEqual(first.digest, second.digest)
        self.assertIs(composer._lastDocument, composed)

    async def test_anExpiredRegistryEntryGivesItsKeyBackToTheCopiedEntry(
        self,
    ) -> None:
        """The by-key fallback the pass itself would apply: the copied value
        for the mapping's prefix stands in once its registry entry expires."""
        mappedCopied = {
            "username": "oauth2accesstoken",
            "password": "copied-mapped-password",
            "auth": base64.b64encode(
                b"oauth2accesstoken:copied-mapped-password"
            ).decode(),
        }
        provider = _RegistryEntries(
            {
                _MAPPED_PREFIX: _registryEntry(
                    password="registry-password", expiresAtUnix=self._nowUnix() + 600
                )
            }
        )
        composer = self._composer(registry_entries=provider, lore_registry_host="")
        composed = await composer.async_compose(
            mappings=[_MAPPING],
            source=_sourceSecret(
                {_MAPPED_PREFIX: mappedCopied, _COPIED_HOST: _COPIED_ENTRY}
            ),
            source_read_ok=True,
        )
        assert composed is not None
        self.assertEqual(
            _decodedAuths(composed)[_MAPPED_PREFIX], _registryAuths("registry-password")
        )

        self._clock.advance(600)
        document = composer.lastDocument()

        assert document is not None
        self._assertWellFormed(document)
        self.assertEqual(
            _decodedAuths(document),
            {_MAPPED_PREFIX: mappedCopied, _COPIED_HOST: _COPIED_ENTRY},
        )
        self.assertEqual((document.entry_count, document.copied_count), (2, 2))

    async def test_everyProducedEntryExpiredAndNoCopiedKeyHandsOutNothing(
        self,
    ) -> None:
        provider = _RegistryEntries(
            {
                _MAPPED_PREFIX: _registryEntry(
                    password="registry-password", expiresAtUnix=self._nowUnix() + 1800
                )
            }
        )
        composer = self._composer(registry_entries=provider)
        composed = await composer.async_compose(
            mappings=[_MAPPING], source=None, source_read_ok=True
        )
        assert composed is not None
        self.assertEqual(composed.entry_count, 2)

        self._clock.advance(1800)
        self.assertIsNotNone(composer.lastDocument())
        self._clock.advance(1800)
        self.assertIsNone(composer.lastDocument())

    async def test_nothingExpiredHandsOutTheComposedDocumentItself(self) -> None:
        provider = _RegistryEntries(
            {
                _MAPPED_PREFIX: _registryEntry(
                    password="registry-password", expiresAtUnix=self._nowUnix() + 7200
                )
            }
        )
        composer = self._composer(registry_entries=provider)
        composed = await composer.async_compose(
            mappings=[_MAPPING],
            source=_sourceSecret({_COPIED_HOST: _COPIED_ENTRY}),
            source_read_ok=True,
        )
        assert composed is not None

        self._clock.advance(3599)
        document = composer.lastDocument()

        self.assertIs(document, composed)
        assert document is not None
        self.assertEqual(document.digest, composed.digest)

    # -------------------------------------------------------- malformed source

    async def test_aMalformedSourceWithNothingHeldWritesNothingAndErrorsOncePerTransition(
        self,
    ) -> None:
        """Design §8.3: a malformed source is no read result to compose from.

        After a restart the namespaces may hold copied keys an earlier process
        wrote; composing from a malformed first read would drop them all.
        """
        wellFormed = _sourceSecret({_COPIED_HOST: _COPIED_ENTRY})
        malformed = {
            "wrong type": Secret(
                name=_SECRET_NAME, type="Opaque", data=dict(wellFormed.data)
            ),
            "not base64": Secret(
                name=_SECRET_NAME,
                type=DOCKERCONFIGJSON_SECRET_TYPE,
                data={DOCKERCONFIGJSON_KEY: "!!not-base64!!"},
            ),
            "no auths": Secret(
                name=_SECRET_NAME,
                type=DOCKERCONFIGJSON_SECRET_TYPE,
                data={
                    DOCKERCONFIGJSON_KEY: base64.b64encode(
                        json.dumps({"credHelpers": {}}).encode()
                    ).decode()
                },
            ),
        }
        for label, source in malformed.items():
            with self.subTest(label):
                self._handler.records.clear()
                composer = self._composer()

                self.assertIsNone(
                    await composer.async_compose(
                        mappings=(), source=source, source_read_ok=True
                    )
                )
                self.assertIsNone(composer.lastDocument())
                self.assertEqual(
                    len(self._handler.forEvent(PULL_DOCUMENT_RESIDUAL_EVENT)), 1
                )
                errors = self._handler.forEvent(PULL_SOURCE_MALFORMED_EVENT)
                self.assertEqual(len(errors), 1)
                self.assertEqual(errors[0].levelno, logging.ERROR)
                self.assertEqual(errors[0].__dict__.get("source_known"), False)

                self.assertIsNone(
                    await composer.async_compose(
                        mappings=(), source=source, source_read_ok=True
                    )
                )
                self.assertEqual(
                    len(self._handler.forEvent(PULL_DOCUMENT_RESIDUAL_EVENT)), 2
                )
                self.assertEqual(len(self._handler.forEvent(PULL_SOURCE_MALFORMED_EVENT)), 1)

                fixed = await composer.async_compose(
                    mappings=(), source=wellFormed, source_read_ok=True
                )
                assert fixed is not None
                self.assertEqual(_decodedAuths(fixed)[_COPIED_HOST], _COPIED_ENTRY)

                # Re-armed: the next malformed read is reported again, and
                # now the cached copied entry stays.
                again = await composer.async_compose(
                    mappings=(), source=source, source_read_ok=True
                )
                assert again is not None
                self.assertEqual(_decodedAuths(again)[_COPIED_HOST], _COPIED_ENTRY)
                self.assertEqual(len(self._handler.forEvent(PULL_SOURCE_MALFORMED_EVENT)), 2)

    async def test_aMalformedSourceAfterAWellFormedOneKeepsTheCachedEntries(
        self,
    ) -> None:
        """Design §8.3: a malformed source uses the cached copied entries."""
        composer = self._composer()
        await composer.async_compose(
            mappings=(),
            source=_sourceSecret({_COPIED_HOST: _COPIED_ENTRY}),
            source_read_ok=True,
        )

        document = await composer.async_compose(
            mappings=(),
            source=Secret(name=_SECRET_NAME, type="Opaque", data={}),
            source_read_ok=True,
        )

        assert document is not None
        self.assertEqual(_decodedAuths(document)[_COPIED_HOST], _COPIED_ENTRY)
        self.assertEqual(len(self._handler.forEvent(PULL_SOURCE_MALFORMED_EVENT)), 1)

    async def test_aMalformedSourceAfterA404ComposesWithNoCopiedEntries(
        self,
    ) -> None:
        """A 404 is a held read result: the copied set is known to be empty."""
        composer = self._composer()
        await composer.async_compose(mappings=(), source=None, source_read_ok=True)

        document = await composer.async_compose(
            mappings=(),
            source=Secret(name=_SECRET_NAME, type="Opaque", data={}),
            source_read_ok=True,
        )

        assert document is not None
        self.assertEqual(list(_decodedAuths(document)), [_LORE_PREFIX])
        self.assertEqual(document.copied_count, 0)
        self.assertEqual(self._handler.forEvent(PULL_DOCUMENT_RESIDUAL_EVENT), [])

    # --------------------------------------------------------------- rotation

    async def test_theTokenIsReMintedAtItsMidpoint(self) -> None:
        composer = self._composer()
        first = await composer.async_compose(
            mappings=(), source=None, source_read_ok=True
        )
        assert first is not None

        self._clock.advance(1799)
        beforeMidpoint = await composer.async_compose(
            mappings=(), source=None, source_read_ok=True
        )
        assert beforeMidpoint is not None
        self.assertEqual(len(self._tokens.mints), 1)
        self.assertEqual(beforeMidpoint.digest, first.digest)

        self._clock.advance(1)
        rotated = await composer.async_compose(
            mappings=(), source=None, source_read_ok=True
        )
        assert rotated is not None
        self.assertEqual(len(self._tokens.mints), 2)
        self.assertNotEqual(self._tokens.mints[0].token, self._tokens.mints[1].token)
        self.assertNotEqual(rotated.digest, first.digest)
        self.assertEqual(
            _decodedAuths(rotated), {_LORE_PREFIX: _loreAuths(self._tokens.mints[1].token)}
        )
        self.assertEqual(len(self._handler.forEvent(PULL_DOCUMENT_COMPOSED_EVENT)), 2)

    async def test_anExpiredTokenWithAFailingMintIsDroppedAndErrorsOnce(self) -> None:
        composer = self._composer()
        source = _sourceSecret({_COPIED_HOST: _COPIED_ENTRY})
        await composer.async_compose(mappings=(), source=source, source_read_ok=True)
        self._tokens.failWith = ConnectionError("security database unreachable")

        self._clock.advance(3600)
        document = await composer.async_compose(
            mappings=(), source=source, source_read_ok=True
        )

        assert document is not None
        self._assertWellFormed(document)
        # The LORe entry is gone; the copied key stays.
        self.assertEqual(_decodedAuths(document), {_COPIED_HOST: _COPIED_ENTRY})
        failures = self._handler.forEvent(PULL_LORE_MINT_FAILED_EVENT)
        self.assertEqual([r.levelno for r in failures], [logging.ERROR])

        self._clock.advance(60)
        await composer.async_compose(mappings=(), source=source, source_read_ok=True)
        self.assertEqual(len(self._handler.forEvent(PULL_LORE_MINT_FAILED_EVENT)), 1)

    async def test_aFailingMintWithAFreshHeldTokenKeepsItAndWarnsOnce(self) -> None:
        composer = self._composer()
        first = await composer.async_compose(
            mappings=(), source=None, source_read_ok=True
        )
        assert first is not None
        self._tokens.failWith = ConnectionError("security database unreachable")

        self._clock.advance(1800)
        kept = await composer.async_compose(
            mappings=(), source=None, source_read_ok=True
        )
        self._clock.advance(100)
        await composer.async_compose(mappings=(), source=None, source_read_ok=True)

        assert kept is not None
        self.assertEqual(kept.digest, first.digest)
        self.assertEqual(
            _decodedAuths(kept), {_LORE_PREFIX: _loreAuths(self._tokens.mints[0].token)}
        )
        failures = self._handler.forEvent(PULL_LORE_MINT_FAILED_EVENT)
        self.assertEqual([r.levelno for r in failures], [logging.WARNING])

    # ------------------------------------------------- each entry fails alone

    async def test_aLoreMintFailureKeepsTheRegistryAndCopiedEntries(self) -> None:
        """Before certification: INFO, and the other entries are written."""
        provider = _RegistryEntries(
            {
                _MAPPED_PREFIX: _registryEntry(
                    password="registry-password", expiresAtUnix=self._nowUnix() + 3600
                )
            }
        )
        composer = self._composer(registry_entries=provider)
        # What the real manager raises for a key with no certificate yet.
        self._tokens.failWith = ImagePullerNotCertified(
            "image-puller holds no delegation certificate"
        )
        source = _sourceSecret({_COPIED_HOST: _COPIED_ENTRY})

        document = await composer.async_compose(
            mappings=[_MAPPING], source=source, source_read_ok=True
        )
        await composer.async_compose(
            mappings=[_MAPPING], source=source, source_read_ok=True
        )

        assert document is not None
        self.assertEqual(
            _decodedAuths(document),
            {
                _MAPPED_PREFIX: _registryAuths("registry-password"),
                _COPIED_HOST: _COPIED_ENTRY,
            },
        )
        failures = self._handler.forEvent(PULL_LORE_MINT_FAILED_EVENT)
        self.assertEqual([r.levelno for r in failures], [logging.INFO])

    async def test_aNonCertificationMintFailureWithNoTokenEverHeldWarns(self) -> None:
        """Only the two not-yet-certified exceptions read as a bootstrap step.

        A restart on a certified cluster whose mint then fails for another
        reason (a database error, a key that does not unwrap) is a failure.
        """
        composer = self._composer()
        self._tokens.failWith = RuntimeError("key-unwrap-detail-not-for-logs")
        source = _sourceSecret({_COPIED_HOST: _COPIED_ENTRY})

        document = await composer.async_compose(
            mappings=(), source=source, source_read_ok=True
        )
        await composer.async_compose(mappings=(), source=source, source_read_ok=True)

        assert document is not None
        self.assertEqual(_decodedAuths(document), {_COPIED_HOST: _COPIED_ENTRY})
        failures = self._handler.forEvent(PULL_LORE_MINT_FAILED_EVENT)
        self.assertEqual([r.levelno for r in failures], [logging.WARNING])
        self.assertEqual(failures[0].__dict__.get("state"), "failed")
        self.assertEqual(failures[0].__dict__.get("cause"), "RuntimeError")
        self.assertIn("RuntimeError", failures[0].getMessage())
        # The type name, never the exception's text.
        self.assertNotIn("key-unwrap-detail-not-for-logs", failures[0].getMessage())

        # Certification then turns out to be the cause: a transition, INFO.
        self._tokens.failWith = IdentityMissing("no infrastructure key is held")
        await composer.async_compose(mappings=(), source=source, source_read_ok=True)
        failures = self._handler.forEvent(PULL_LORE_MINT_FAILED_EVENT)
        self.assertEqual(
            [r.levelno for r in failures], [logging.WARNING, logging.INFO]
        )

    async def test_aRaisingRegistryProviderKeepsTheLoreAndCopiedEntriesAndWarnsOnce(
        self,
    ) -> None:
        provider = _RegistryEntries()
        provider.raising = ConnectionError("cluster-manager-api unreachable")
        composer = self._composer(registry_entries=provider)
        source = _sourceSecret({_MAPPED_PREFIX: _COPIED_ENTRY, _COPIED_HOST: _COPIED_ENTRY})

        for _ in range(2):
            document = await composer.async_compose(
                mappings=[_MAPPING], source=source, source_read_ok=True
            )
            assert document is not None
            self.assertEqual(
                _decodedAuths(document),
                {
                    _LORE_PREFIX: _loreAuths(self._tokens.mints[0].token),
                    _MAPPED_PREFIX: _COPIED_ENTRY,
                    _COPIED_HOST: _COPIED_ENTRY,
                },
            )
        failures = self._handler.forEvent(PULL_REGISTRY_PROVIDER_FAILED_EVENT)
        self.assertEqual([r.levelno for r in failures], [logging.WARNING])

        # Re-armed once it answers again.
        provider.raising = None
        await composer.async_compose(mappings=[_MAPPING], source=source, source_read_ok=True)
        provider.raising = ConnectionError("cluster-manager-api unreachable")
        await composer.async_compose(mappings=[_MAPPING], source=source, source_read_ok=True)
        self.assertEqual(
            len(self._handler.forEvent(PULL_REGISTRY_PROVIDER_FAILED_EVENT)), 2
        )

    async def test_aRemovedMappingLosesItsRegistryEntryOnTheNextCompose(self) -> None:
        provider = _RegistryEntries(
            {
                _MAPPED_PREFIX: _registryEntry(
                    password="registry-password", expiresAtUnix=self._nowUnix() + 3600
                )
            }
        )
        composer = self._composer(registry_entries=provider, lore_registry_host="")
        source = _sourceSecret({_COPIED_HOST: _COPIED_ENTRY})
        attached = await composer.async_compose(
            mappings=[_MAPPING], source=source, source_read_ok=True
        )
        assert attached is not None
        self.assertIn(_MAPPED_PREFIX, _decodedAuths(attached))

        detached = await composer.async_compose(
            mappings=(), source=source, source_read_ok=True
        )

        assert detached is not None
        self._assertWellFormed(detached)
        self.assertEqual(_decodedAuths(detached), {_COPIED_HOST: _COPIED_ENTRY})
        self.assertNotEqual(detached.digest, attached.digest)

    # ------------------------------------------------------------- no secrets

    async def test_noPasswordReachesReprOrAnyLogRecord(self) -> None:
        entry = PullEntry(username="token", password="hunter2-secret", expires_at_unix=1)
        self.assertNotIn("hunter2-secret", repr(entry))
        self.assertNotIn(entry.auth(), repr(entry))

        provider = _RegistryEntries(
            {
                _MAPPED_PREFIX: _registryEntry(
                    password="registry-password-not-for-logs",
                    expiresAtUnix=self._nowUnix() + 600,
                )
            }
        )
        composer = self._composer(registry_entries=provider)
        source = _sourceSecret({_COPIED_HOST: _COPIED_ENTRY})
        await composer.async_compose(mappings=[_MAPPING], source=source, source_read_ok=True)
        provider.raising = ConnectionError("cluster-manager-api unreachable")
        self._clock.advance(1800)
        await composer.async_compose(mappings=[_MAPPING], source=source, source_read_ok=True)
        self._tokens.failWith = ConnectionError("down")
        self._clock.advance(1800)
        await composer.async_compose(mappings=(), source=source, source_read_ok=True)
        await composer.async_compose(
            mappings=(),
            source=Secret(name=_SECRET_NAME, type="Opaque", data=dict(source.data)),
            source_read_ok=True,
        )
        await composer.async_compose(mappings=(), source=None, source_read_ok=True)

        self.assertGreater(len(self._handler.records), 4)
        forbidden = [
            _COPIED_ENTRY["password"],
            _COPIED_ENTRY["auth"],
            source.data[DOCKERCONFIGJSON_KEY],
            "registry-password-not-for-logs",
            _registryAuths("registry-password-not-for-logs")["auth"],
        ]
        for minted in self._tokens.mints:
            forbidden.append(minted.token)
            forbidden.append(_loreAuths(minted.token)["auth"])
        for record in self._handler.records:
            rendered = f"{record.getMessage()} {record.__dict__}"
            for secret in forbidden:
                self.assertNotIn(secret, rendered)


class RegistryCompositionTest(unittest.IsolatedAsyncioTestCase):
    """The composer over the real `RegistryEntries` and
    `HttpxClusterManagerApiClient`."""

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
        client = HttpxClusterManagerApiClient(
            base_url=self._cm.base_url, client=self._cm.httpxClient()
        )
        self.addAsyncCleanup(client.async_close)
        # The binary passes `args.cluster_id`, a `uuid.UUID`.
        self._clusterId = uuid.uuid4()
        self._composer = PullCredentialComposer(
            secret_name=_SECRET_NAME,
            token_source=self._tokens,
            registry_entries=RegistryEntries(
                client=client, token_source=self._tokens, cluster_id=self._clusterId
            ),
            lore_registry_host=_LORE_PREFIX,
            clock=self._clock,
        )
        self._handler = _RecordingHandler()
        for module in (
            pull_credential.__name__,
            lore_token.__name__,
            RegistryEntries.__module__,
        ):
            moduleLogger = logging.getLogger(module)
            moduleLogger.addHandler(self._handler)
            self.addCleanup(moduleLogger.removeHandler, self._handler)

    async def _async_compose(
        self, mappings: Sequence[ImagePullConnection] = (_MAPPING,)
    ) -> ComposedDocument:
        document = await self._composer.async_compose(
            mappings=list(mappings),
            source=_sourceSecret(
                {_MAPPED_PREFIX: _COPIED_ENTRY, _COPIED_HOST: _COPIED_ENTRY}
            ),
            source_read_ok=True,
        )
        assert document is not None
        self.assertEqual(document.digest, secretDigest(document.secret))
        return document

    async def test_anAcquiredRegistryEntryWinsOverTheCopiedKey(self) -> None:
        document = await self._async_compose()

        self.assertEqual(len(self._cm.requests), 1)
        request = self._cm.requests[0]
        self.assertEqual(
            request.path, f"/api/v1/clusters/{self._clusterId}/image-pull-credential"
        )
        self.assertEqual(
            request.json(),
            {
                "connection_id": _MAPPING.connection_reference,
                "target_resource": _MAPPED_PREFIX,
            },
        )
        # An `image-puller` token from the same source the LORe entry's comes
        # from: the registry entries mint their own for the pass.
        self.assertEqual(len(self._tokens.mints), 2)
        self.assertEqual(
            extractBasicToken(
                [request.headers.get("authorization", "")], acceptAnyUsername=False
            ),
            self._tokens.mints[1].token,
        )
        auths = _decodedAuths(document)
        self.assertEqual(
            auths,
            {
                _LORE_PREFIX: _loreAuths(self._tokens.mints[0].token),
                _MAPPED_PREFIX: _registryAuths(self._cm.passwords[0]),
                # Another host's copied key is still copied, whole.
                _COPIED_HOST: _COPIED_ENTRY,
            },
        )
        self.assertEqual((document.entry_count, document.copied_count), (3, 1))

    async def test_aFailureBeforeAnyEntryLeavesTheCopiedKey(self) -> None:
        self._cm.default = statusAnswer(503, code="UNAVAILABLE")

        document = await self._async_compose()

        self.assertEqual(len(self._cm.requests), 1)
        self.assertEqual(_decodedAuths(document)[_MAPPED_PREFIX], _COPIED_ENTRY)

    async def test_aFailureKeepsTheLastUsableEntryUntilItExpires(self) -> None:
        first = await self._async_compose()
        acquired = _registryAuths(self._cm.passwords[0])

        # Past the midpoint every attempt fails: the acquired entry stays.
        self._cm.default = statusAnswer(403, code="PERMISSION_DENIED")
        for advance in (1800, 600, 1199):
            self._clock.advance(advance)
            document = await self._async_compose()
            self.assertEqual(_decodedAuths(document)[_MAPPED_PREFIX], acquired)
        self.assertEqual(len(self._cm.requests), 4)
        self.assertNotEqual(document.digest, first.digest)  # the LORe token moved

        # At its expiry it is dropped, never kept stale: the copied key returns.
        self._clock.advance(1)
        expired = await self._async_compose()
        self.assertEqual(_decodedAuths(expired)[_MAPPED_PREFIX], _COPIED_ENTRY)

    async def test_aMidpointReacquisitionChangesTheEntryAndTheDigest(self) -> None:
        first = await self._async_compose()
        self._clock.advance(1799)
        same = await self._async_compose()
        self.assertEqual(same.digest, first.digest)
        self.assertEqual(len(self._cm.requests), 1)

        self._clock.advance(1)
        renewed = await self._async_compose()
        self.assertEqual(len(self._cm.requests), 2)
        self.assertNotEqual(renewed.digest, first.digest)
        self.assertEqual(
            _decodedAuths(renewed)[_MAPPED_PREFIX],
            _registryAuths(self._cm.passwords[1]),
        )

    async def test_aRemovedMappingsEntryIsDroppedOnTheNextCompose(self) -> None:
        other = ImagePullConnection(
            id=str(uuid.uuid4()),
            repository_url_prefix="us-central1-docker.pkg.dev/example-project/other",
            connection_reference=str(uuid.uuid4()),
        )
        both = await self._async_compose([_MAPPING, other])
        self.assertEqual(
            _decodedAuths(both)[other.repository_url_prefix],
            _registryAuths(self._cm.passwords[1]),
        )

        # `other` is removed: its acquired entry goes; `_MAPPING`'s stays.
        after = await self._async_compose([_MAPPING])
        auths = _decodedAuths(after)
        self.assertNotIn(other.repository_url_prefix, auths)
        self.assertEqual(auths[_MAPPED_PREFIX], _registryAuths(self._cm.passwords[0]))
        # `_MAPPING` removed too: its prefix falls back to the copied key.
        none = await self._async_compose([])
        self.assertEqual(_decodedAuths(none)[_MAPPED_PREFIX], _COPIED_ENTRY)
        self.assertEqual(len(self._cm.requests), 2)

    async def test_noRegistryPasswordOrTokenReachesAnyLogRecord(self) -> None:
        await self._async_compose()
        self._cm.default = statusAnswer(503)
        self._clock.advance(1800)
        await self._async_compose()
        self._cm.default = self._cm.login(registry_host="eu-docker.pkg.dev")
        self._clock.advance(60)
        await self._async_compose()

        self.assertGreater(len(self._handler.records), 2)
        forbidden = list(self._cm.passwords) + [m.token for m in self._tokens.mints]
        forbidden += [_registryAuths(p)["auth"] for p in self._cm.passwords]
        for record in self._handler.records:
            rendered = f"{record.getMessage()} {record.__dict__}"
            for secret in forbidden:
                self.assertNotIn(secret, rendered)


class ImagePullerMintTest(unittest.IsolatedAsyncioTestCase):
    """The LORe entry minted through the real `image-puller` manager."""

    _startupTimeoutS = 270.0
    _startupPollS = 0.25

    async def asyncSetUp(self) -> None:
        logging.basicConfig(
            level=logging.INFO,
            format="%(asctime)s %(levelname)s %(name)s %(message)s",
        )
        self._tmpDir = tempfile.TemporaryDirectory(prefix="pull_credential_test_")
        self._socketDir = os.path.join(self._tmpDir.name, "sock")
        os.makedirs(self._socketDir, exist_ok=True)
        self._sqlPort = self._allocateFreePort()
        self._serverOutput: list[str] = []
        self._serverProcess = self._startDbServer()
        self._engine = create_async_engine(
            f"postgresql+asyncpg://postgres@/security_controller?"
            f"host={self._socketDir}&port={self._sqlPort}",
            pool_pre_ping=True,
            poolclass=NullPool,
            connect_args={"ssl": False},
        )
        self._sessionMaker = async_sessionmaker(
            self._engine, expire_on_commit=False, class_=AsyncSession
        )
        self._store = SecurityStore(session_maker=self._sessionMaker)
        self._wrapper = ClusterSecretKeyWrapper(cluster_secret=os.urandom(32))
        self._clock = _MutableClock(_START)
        self._sim = FakeSimApi(
            clock=self._clock,
            issuer_key=ed25519.Ed25519PrivateKey.generate(),
            token_env=FAKE_TOKEN_ENV,
        )
        self._clusterId = uuid.uuid4()
        self._sim.registerCluster(self._clusterId, uuid.uuid4())
        self._imagePullerPrincipal = imagePullerPrincipal(self._clusterId)
        self._minter = ServiceIdentityTokenMinter(self._clock, issuer=FAKE_TOKEN_ENV.simIssuer)
        self._tokenPath = os.path.join(self._tmpDir.name, "bootstrap-token")
        with open(self._tokenPath, "w", encoding="utf-8") as handle:
            handle.write(f"{self._sim.mintBootstrapToken(self._clusterId)}\n")
        self._handler = _RecordingHandler()
        # The mint-failure lines come from the shared token provider the
        # composer holds, so its module is listened to as well.
        for module in (pull_credential.__name__, lore_token.__name__):
            moduleLogger = logging.getLogger(module)
            moduleLogger.addHandler(self._handler)
            self.addCleanup(moduleLogger.removeHandler, self._handler)

        await self.async_waitForDbReady()
        outcome = await Enroller(
            config=EnrollmentConfig(
                cluster_id=self._clusterId,
                bootstrap_token_path=pathlib.Path(self._tokenPath),
            ),
            store=self._store,
            wrapper=self._wrapper,
            sim_api=self._sim,
            clock=self._clock,
            sleep=self._async_noSleep,
        ).async_ensureEnrolled()
        self.assertEqual(outcome, EnrollmentOutcome.ENROLLED)

    async def asyncTearDown(self) -> None:
        if hasattr(self, "_engine"):
            await self._engine.dispose()
        if hasattr(self, "_serverProcess"):
            self._stopDbServer()
        if hasattr(self, "_tmpDir"):
            self._tmpDir.cleanup()

    async def _async_noSleep(self, seconds: float) -> None:
        return None

    async def test_theLoreEntryPasswordVerifiesAsTheImagePuller(self) -> None:
        imagePuller = FlowServerIdentityManager(
            config=FlowServerIdentityConfig(),
            store=self._store,
            wrapper=self._wrapper,
            sim_api=self._sim,
            minter=self._minter,
            cluster_id=self._clusterId,
            principal=self._imagePullerPrincipal,
            clock=self._clock,
            sleep=self._async_noSleep,
            services_audience=FAKE_AUTHORITY_SERVICES_AUDIENCE,
            ordinary_audience=FAKE_TOKEN_ENV.ordinaryAudience,
        )
        composer = PullCredentialComposer(
            secret_name=_SECRET_NAME,
            token_source=imagePuller.async_mintAccessToken,
            registry_entries=NoRegistryEntries(),
            lore_registry_host=_LORE_PREFIX,
            clock=self._clock,
        )

        # Before certification the real manager refuses to mint: no LORe
        # entry, one INFO, and nothing to write without a source.
        self.assertIsNone(
            await composer.async_compose(mappings=(), source=None, source_read_ok=True)
        )
        failures = self._handler.forEvent(PULL_LORE_MINT_FAILED_EVENT)
        self.assertEqual([r.levelno for r in failures], [logging.INFO])

        self.assertEqual(
            await imagePuller.async_ensureCertified(), InfrastructureOutcome.CERTIFIED
        )
        document = await composer.async_compose(
            mappings=(), source=None, source_read_ok=True
        )

        assert document is not None
        auths = _decodedAuths(document)
        self.assertEqual(list(auths), [_LORE_PREFIX])
        entry = auths[_LORE_PREFIX]
        self.assertEqual(entry["username"], LORE_USERNAME)
        self.assertEqual(
            base64.b64decode(entry["auth"]).decode(), f"{LORE_USERNAME}:{entry['password']}"
        )
        verified = verifyServiceAccessToken(
            entry["password"],
            trust_anchors=[self._sim.issuerPublicKey],
            nowUnix=int(self._clock().timestamp()),
            config=ServiceTokenVerifierConfig(
                issuer=FAKE_TOKEN_ENV.simIssuer,
                audience=FAKE_TOKEN_ENV.ordinaryAudience,
                audience_policy=AudiencePolicy(ordinary=FAKE_TOKEN_ENV.ordinaryAudience),
            ),
        )
        self.assertEqual(
            verified.principal, parseServicePrincipal(self._imagePullerPrincipal)
        )
        self.assertEqual(verified.audience, {FAKE_TOKEN_ENV.ordinaryAudience})
        self.assertEqual(verified.expiresAtUnix - verified.issuedAtUnix, 3600)

    async def test_theRegistryAcquisitionBearerIsTheImagePullersToken(self) -> None:
        imagePuller = FlowServerIdentityManager(
            config=FlowServerIdentityConfig(),
            store=self._store,
            wrapper=self._wrapper,
            sim_api=self._sim,
            minter=self._minter,
            cluster_id=self._clusterId,
            principal=self._imagePullerPrincipal,
            clock=self._clock,
            sleep=self._async_noSleep,
            services_audience=FAKE_AUTHORITY_SERVICES_AUDIENCE,
            ordinary_audience=FAKE_TOKEN_ENV.ordinaryAudience,
        )
        cm = FakeClusterManagerApiServer(socket_dir=self._socketDir, clock=self._clock)
        await cm.async_start()
        self.addAsyncCleanup(cm.async_stop)
        client = HttpxClusterManagerApiClient(
            base_url=cm.base_url, client=cm.httpxClient()
        )
        self.addAsyncCleanup(client.async_close)
        provider = RegistryEntries(
            client=client,
            token_source=imagePuller.async_mintAccessToken,
            # The binary passes `args.cluster_id`, a `uuid.UUID`.
            cluster_id=self._clusterId,
        )
        nowUnix = int(self._clock().timestamp())

        # Before certification the real manager refuses to mint, and nothing
        # is sent to Cluster Manager.
        self.assertEqual(
            await provider.async_entries(mappings=[_MAPPING], now_unix=nowUnix), {}
        )
        self.assertEqual(cm.requests, [])

        self.assertEqual(
            await imagePuller.async_ensureCertified(), InfrastructureOutcome.CERTIFIED
        )
        entries = await provider.async_entries(mappings=[_MAPPING], now_unix=nowUnix)

        self.assertEqual(list(entries), [_MAPPED_PREFIX])
        self.assertEqual(entries[_MAPPED_PREFIX].password, cm.passwords[0])
        self.assertEqual(len(cm.requests), 1)
        # `_token` Basic (HTTP token transport design §2); the real shared
        # server-side parser, strict, recovers the token.
        authorization = cm.requests[0].headers["authorization"]
        self.assertTrue(authorization.startswith("Basic "))
        bearer = extractBasicToken([authorization], acceptAnyUsername=False)
        verified = verifyServiceAccessToken(
            bearer,
            trust_anchors=[self._sim.issuerPublicKey],
            nowUnix=nowUnix,
            config=ServiceTokenVerifierConfig(
                issuer=FAKE_TOKEN_ENV.simIssuer,
                audience=FAKE_TOKEN_ENV.ordinaryAudience,
                audience_policy=AudiencePolicy(ordinary=FAKE_TOKEN_ENV.ordinaryAudience),
            ),
        )
        self.assertEqual(
            verified.principal, parseServicePrincipal(self._imagePullerPrincipal)
        )
        self.assertEqual(verified.audience, {FAKE_TOKEN_ENV.ordinaryAudience})
        # The route of this cluster, and the mapping's connection and prefix.
        self.assertEqual(
            cm.requests[0].path,
            f"/api/v1/clusters/{self._clusterId}/image-pull-credential",
        )
        self.assertEqual(
            cm.requests[0].json(),
            {
                "connection_id": _MAPPING.connection_reference,
                "target_resource": _MAPPING.repository_url_prefix,
            },
        )

    # ------------------------------------------------------- fixture plumbing

    def _allocateFreePort(self) -> int:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
            sock.bind(("127.0.0.1", 0))
            return int(sock.getsockname()[1])

    def _resolveDbServerBinary(self) -> str:
        relpath = (
            "_main/lumecode/crdb/schemas/security_controller/"
            "security_controller_inmemory_db_server"
        )
        r = Runfiles.Create()
        if r is not None:
            resolved = r.Rlocation(relpath)
            if resolved and os.path.exists(resolved):
                return resolved
        testSrcDir = os.environ.get("TEST_SRCDIR")
        testWorkspace = os.environ.get("TEST_WORKSPACE", "_main")
        if testSrcDir:
            candidate = os.path.join(
                testSrcDir,
                testWorkspace,
                "lumecode/crdb/schemas/security_controller/"
                "security_controller_inmemory_db_server",
            )
            if os.path.exists(candidate):
                return candidate
        raise RuntimeError(
            "could not resolve security_controller_inmemory_db_server from runfiles"
        )

    def _startDbServer(self) -> "subprocess.Popen[str]":
        env = os.environ.copy()
        env["PYTHONUNBUFFERED"] = "1"
        command = [
            self._resolveDbServerBinary(),
            f"--bind=unix://{self._socketDir}",
            "--database",
            "security_controller",
            "--sql-port",
            str(self._sqlPort),
            "--store-size",
            "1GiB",
        ]
        logger.info(
            "starting security_controller_inmemory_db_server: %s", " ".join(command)
        )
        proc = subprocess.Popen(
            command,
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            bufsize=1,
        )

        def _readOutput() -> None:
            if proc.stdout is None:
                return
            for line in proc.stdout:
                self._serverOutput.append(line)
                logger.info("security_controller_inmemory_db_server: %s", line.rstrip())

        threading.Thread(target=_readOutput, daemon=True).start()
        return proc

    def _stopDbServer(self) -> None:
        if self._serverProcess.poll() is None:
            self._serverProcess.terminate()
            try:
                self._serverProcess.wait(timeout=10)
            except subprocess.TimeoutExpired:
                self._serverProcess.kill()
                self._serverProcess.wait(timeout=5)

    async def async_waitForDbReady(self) -> None:
        deadline = time.monotonic() + self._startupTimeoutS
        socketPath = os.path.join(self._socketDir, f".s.PGSQL.{self._sqlPort}")
        lastError: Exception | None = None
        while time.monotonic() < deadline:
            if self._serverProcess.poll() is not None:
                outputTail = "".join(self._serverOutput[-120:])
                raise RuntimeError(
                    f"security_controller_inmemory_db_server exited early with code "
                    f"{self._serverProcess.returncode}\nRecent output:\n{outputTail}"
                )
            if not os.path.exists(socketPath):
                await asyncio.sleep(self._startupPollS)
                continue
            try:
                async with self._sessionMaker() as session:
                    # Wait for migrations to finish before CRUD begins.
                    await session.execute(
                        select(TabSecurityControllerIdentity.cluster_id).limit(1)
                    )
                return
            except Exception as exc:
                lastError = exc
            await asyncio.sleep(self._startupPollS)
        outputTail = "".join(self._serverOutput[-120:])
        raise RuntimeError(
            f"timed out waiting for the security_controller in-memory DB over UDS. "
            f"Last error: {lastError}\nRecent output:\n{outputTail}"
        )


if __name__ == "__main__":
    unittest.main()
