"""Compose the cluster's image pull Secret, and keep it rotated.

Security Controller design §8.3, "The image pull credential", from "The LORe
entry" through "Bootstrap and availability", is the specification. One
`kubernetes.io/dockerconfigjson` document is composed per reconcile pass from
three sources, keyed by registry:

1. the **LORe entry**, one, keyed by `--lore-registry-host` when that flag is
   non-empty: username `token`, password the `image-puller` service access
   token this process mints. An empty flag means no LORe entry and no mint;
2. the **registry entries**, one per accepted mapping that has a usable entry,
   keyed by its `repository_url_prefix`, from a `RegistryEntryProvider` given
   every accepted mapping: `RegistryEntries` in `registry_entries.py`,
   which acquires them from Cluster Manager's image-pull route.
   `NoRegistryEntries` here is for composing without one;
3. the **copied source Secret** the deploy wrote into the control namespace,
   the by-key fallback: a copied entry is added only under a key the managed
   entries above do not already carry, and every such key of the copy is
   carried through unchanged. A mapping with no registry entry this pass
   therefore keeps the copied entry for its prefix.

Resolution order is the design's: a managed entry (LORe or registry) wins its
key; else the copied entry; else none, and the kubelet pulls anonymously.

`PullCredentialComposer` holds the design's rotation record that is not per
namespace: the `image-puller` token (through `lore_token.LoreTokenProvider`,
which the job artifact fetch shares), the last source read result, and the last
non-empty document. It never writes anything itself; `kubernetes_objects.py`
writes the document it returns and keeps, per namespace, the digest last
successfully written there.

What this module never logs: the token, any password, any `auth` value, and the
Secret's data. Log lines carry counts, a digest prefix and the token's `jti`.
"""

from __future__ import annotations

import asyncio
import base64
import binascii
import hashlib
import json
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Protocol

from lumecode.base.python.logging import lumesof_logging
from lumecode.actgraph.runtime.v1.executor.kubernetes.kubernetes_api import Secret
from lumecode.actgraph.security_controller.health_report import MintedAccessToken
from lumecode.actgraph.security_controller.workload.image_pull_connections import (
    ImagePullConnection,
)
from lumecode.actgraph.security_controller.workload.lore_token import (
    PULL_LORE_MINT_FAILED_EVENT,
    LoreTokenProvider,
    TokenSource,
)

DOCKERCONFIGJSON_SECRET_TYPE = "kubernetes.io/dockerconfigjson"
DOCKERCONFIGJSON_KEY = ".dockerconfigjson"
#: LORe ignores the username; the password is the token (design §8.3).
LORE_USERNAME = "token"

PULL_DOCUMENT_COMPOSED_EVENT = "lumesof.security_controller.pull_document_composed"
PULL_DOCUMENT_EMPTY_EVENT = "lumesof.security_controller.pull_document_empty"
PULL_DOCUMENT_RESIDUAL_EVENT = "lumesof.security_controller.pull_document_residual"
PULL_SOURCE_MALFORMED_EVENT = "lumesof.security_controller.pull_source_malformed"
PULL_REGISTRY_PROVIDER_FAILED_EVENT = (
    "lumesof.security_controller.pull_registry_provider_failed"
)

# `PULL_LORE_MINT_FAILED_EVENT` and `TokenSource` moved to `lore_token.py`
# with the minting; they are imported above so existing callers keep them.

structuredLogger = lumesof_logging.getLogger(__name__)


def _base64(text: str) -> str:
    return base64.b64encode(text.encode("utf-8")).decode("ascii")


@dataclass(frozen=True)
class PullEntry:
    """One `auths` entry this controller produced. The password is a secret."""

    username: str
    password: str = field(repr=False)
    expires_at_unix: int | None

    def auth(self) -> str:
        """The `auth` field: base64 of `username:password`. Also a secret."""
        return _base64(f"{self.username}:{self.password}")

    def asAuths(self) -> dict[str, str]:
        return {"username": self.username, "password": self.password, "auth": self.auth()}


class RegistryEntryProvider(Protocol):
    """The registry entries for the accepted mappings, keyed by prefix.

    Given every accepted mapping, it answers an entry for each mapping it has a
    usable one for, keyed by that mapping's `repository_url_prefix`; a mapping
    it answers nothing for has no registry entry this pass.
    """

    async def async_entries(
        self, *, mappings: Sequence[ImagePullConnection], now_unix: int
    ) -> Mapping[str, PullEntry]: ...


class NoRegistryEntries:
    """No registry entry: each mapping's copied key stands in. For tests; the
    binary uses `RegistryEntries`."""

    async def async_entries(
        self, *, mappings: Sequence[ImagePullConnection], now_unix: int
    ) -> Mapping[str, PullEntry]:
        return {}


@dataclass(frozen=True)
class ComposedDocument:
    """A non-empty composed pull Secret and the digest of its bytes."""

    secret: Secret
    digest: str
    entry_count: int
    copied_count: int


def secretDigest(secret: Secret) -> str:
    """A stable digest of a Secret's type and encoded data.

    This is the digest the rotation record keeps (design §8.3, "Rotation"):
    the last applied document digest, and per namespace the digest last
    successfully written there. A digest rather than the values, because the
    point is to know whether the document changed, not to keep a second copy
    of a registry credential in the controller's memory. The keys are sorted so two equal
    Secrets digest equally whatever order the API server listed them in, and
    lengths are written into the input so no pair of key/value boundaries can
    be slid into another.
    """
    hasher = hashlib.sha256()
    hasher.update(b"lumesof-pull-secret-v1\0")
    hasher.update(secret.type.encode("utf-8"))
    hasher.update(b"\0")
    for key in sorted(secret.data):
        value = str(secret.data[key])
        hasher.update(f"{len(key)}:{key}={len(value)}:{value}\0".encode("utf-8"))
    return hasher.hexdigest()


def _parseSourceAuths(secret: Secret) -> tuple[dict[str, Any] | None, str]:
    """The `auths` mapping of a source Secret, or `None` and why it is malformed.

    The reason names the check that failed, never a value.
    """
    if secret.type != DOCKERCONFIGJSON_SECRET_TYPE:
        return None, f"its type is not {DOCKERCONFIGJSON_SECRET_TYPE}"
    encoded = secret.data.get(DOCKERCONFIGJSON_KEY)
    if not isinstance(encoded, str):
        return None, f"it has no {DOCKERCONFIGJSON_KEY} key"
    try:
        decoded = base64.b64decode(encoded, validate=True)
    except (binascii.Error, ValueError):
        return None, f"its {DOCKERCONFIGJSON_KEY} is not base64"
    try:
        document = json.loads(decoded)
    except ValueError:
        return None, f"its {DOCKERCONFIGJSON_KEY} is not JSON"
    if not isinstance(document, dict):
        return None, f"its {DOCKERCONFIGJSON_KEY} is not a JSON object"
    auths = document.get("auths")
    if not isinstance(auths, dict):
        return None, f"its {DOCKERCONFIGJSON_KEY} has no auths mapping"
    return auths, ""


class PullCredentialComposer:
    """The cluster-wide rotation record, and one composition per pass."""

    def __init__(
        self,
        *,
        secret_name: str,
        token_source: TokenSource,
        registry_entries: RegistryEntryProvider,
        lore_registry_host: str,
        clock: Callable[[], datetime],
        renew_at_fraction: float = 0.5,
        lore_token: LoreTokenProvider | None = None,
    ) -> None:
        """`lore_registry_host` is `--lore-registry-host` as the binary parsed it.

        Non-empty: the one LORe entry is keyed by it. Empty: no LORe entry, and
        the token source is never called.

        `lore_token` is the process's shared `image-puller` token provider
        (design §8.3, "Job artifact fetch", "The LORe token"), which the binary
        also hands the job artifact fetch. Without one the composer builds its
        own over `token_source` and `renew_at_fraction`.
        """
        if not secret_name:
            raise ValueError("secret_name must be provided")
        if not 0.0 < renew_at_fraction <= 1.0:
            raise ValueError("renew_at_fraction must be in (0, 1]")
        self._secretName = secret_name
        self._registryEntries = registry_entries
        self._loreRegistryHost = lore_registry_host
        self._clock = clock
        # The LORe token, held and rotated by the provider: dropped once it
        # reaches its expiry, never written after that.
        self._loreToken = (
            lore_token
            if lore_token is not None
            else LoreTokenProvider(
                token_source=token_source,
                clock=clock,
                renew_at_fraction=renew_at_fraction,
            )
        )
        # The last source read result: `_sourceKnown` once a read returned a
        # well-formed Secret or a 404 since restart. A malformed Secret is not
        # a read result to compose from: with nothing held before it the pass
        # stays the residual, since composing then could drop a key an earlier
        # process wrote. `_sourceAuths` (the attribute; the module function
        # `_parseSourceAuths` parses it) is the copied `auths` of the last
        # well-formed source (`{}` after a 404); a malformed read keeps it, so
        # the cached copied entries stay (design §8.3).
        self._sourceKnown = False
        self._sourceAuths: dict[str, Any] = {}
        self._sourceState = "unread"
        self._sourceMalformedReason = ""
        # The last non-empty document, for admission, and what it was built
        # from: the produced entries as key -> (auths value, expiry or None),
        # the copied entries placed in it as key -> value, and the copied
        # source's `auths` held at that compose. Admission hands out the last
        # non-empty document with each expired produced entry dropped (its
        # copied key, if any, put back); None when nothing is left.
        self._lastDocument: ComposedDocument | None = None
        self._lastProduced: dict[str, tuple[dict[str, str], int | None]] = {}
        self._lastCopied: dict[str, Any] = {}
        self._lastSourceAuths: dict[str, Any] = {}
        self._composedNonEmptyOnce = False
        # Transition state for the once-per-transition lines.
        self._empty: bool | None = None
        self._registryProviderFailed = False

    def lastDocument(self) -> ComposedDocument | None:
        """The last non-empty document with each expired produced entry
        dropped (its copied key, if any, put back); None when nothing is left.

        Design §8.3, "Each entry fails alone": one entry expiring between
        passes does not withhold the others from a namespace admitted then.
        With nothing dropped this is the composed document itself, the same
        digest. It changes no pass state; the next pass recomposes as always.
        """
        document = self._lastDocument
        if document is None:
            return None
        nowUnix = self._nowUnix()
        produced: dict[str, Any] = {}
        copied = dict(self._lastCopied)
        dropped = False
        for key, (value, expiresAt) in self._lastProduced.items():
            if expiresAt is not None and nowUnix >= expiresAt:
                dropped = True
                # The by-key fallback the pass itself would apply.
                if key in self._lastSourceAuths:
                    copied[key] = self._lastSourceAuths[key]
                continue
            produced[key] = value
        if not dropped:
            return document
        auths = {**produced, **copied}
        if not auths:
            return None
        return self._renderDocument(auths=auths, copiedCount=len(copied))

    async def async_compose(
        self,
        *,
        mappings: Sequence[ImagePullConnection],
        source: Secret | None,
        source_read_ok: bool,
        connections_known: bool = True,
    ) -> ComposedDocument | None:
        """Compose this pass's document, or `None` when nothing is to be written.

        `mappings` is the reader's accepted set, a shadowed mapping excluded.
        `source_read_ok` is true for a read that returned the Secret or a 404
        (`source` is then `None`), false for any other failure, in which case
        the held read result is used. `connections_known` is false while
        neither an accepted image-pull connections document nor an observed
        absence of one has been read since restart.

        `None` in two cases, and neither writes anything: the *residual* (no
        source read result, or no connections set, held since restart), logged
        every pass, because a document composed then could drop a key an
        earlier process wrote; and the *empty* document, logged once per
        transition into it.
        """
        nowUnix = self._nowUnix()
        if source_read_ok:
            self._holdSource(source)

        if not self._sourceKnown or not connections_known:
            reason = (
                "no source Secret read result is held since restart"
                if not self._sourceKnown
                else "no image-pull connections set is accepted since restart"
            )
            structuredLogger.info(
                f"wrote no image pull Secret {self._secretName} this pass: "
                f"{reason}",
                event=PULL_DOCUMENT_RESIDUAL_EVENT,
                attrs={"reason": reason},
            )
            return None

        # (1) The managed entries: the LORe entry, then the registry entries.
        auths: dict[str, Any] = {}
        produced: dict[str, tuple[dict[str, str], int | None]] = {}
        token: MintedAccessToken | None = None
        if self._loreRegistryHost:
            token = await self._loreToken.async_token()
            if token is not None:
                entry = PullEntry(
                    username=LORE_USERNAME,
                    password=token.token,
                    expires_at_unix=token.expires_at_unix,
                )
                auths[self._loreRegistryHost] = entry.asAuths()
                produced[self._loreRegistryHost] = (
                    auths[self._loreRegistryHost],
                    token.expires_at_unix,
                )

        registryEntries = await self._async_registryEntries(
            mappings=mappings, nowUnix=nowUnix
        )
        mappedPrefixes = {m.repository_url_prefix for m in mappings}
        placedRegistryPrefixes: set[str] = set()
        for prefix, entry in registryEntries.items():
            # Only an accepted mapping's prefix; and the LORe entry wins its
            # key (the reader already sets such a mapping aside as shadowed).
            if prefix not in mappedPrefixes or prefix in auths:
                continue
            if entry.expires_at_unix is not None and nowUnix >= entry.expires_at_unix:
                # An expired entry is dropped, never written.
                continue
            auths[prefix] = entry.asAuths()
            placedRegistryPrefixes.add(prefix)
            produced[prefix] = (auths[prefix], entry.expires_at_unix)
        producedCount = len(auths)

        # (2) The copied fallback, by key: a copied entry is added only under
        # a key the managed entries do not carry, whole and unchanged. So a
        # mapping with no registry entry this pass keeps its copied key, and
        # an unmapped copied key is carried. (3) A key in neither is absent,
        # and the kubelet pulls anonymously.
        copied: dict[str, Any] = {}
        for key, value in self._sourceAuths.items():
            if key in auths:
                continue
            auths[key] = value
            copied[key] = value
        copiedCount = len(copied)

        if not auths:
            self._reportEmpty(mappingCount=len(mappings))
            return None
        self._empty = False

        document = self._renderDocument(auths=auths, copiedCount=copiedCount)
        previous = self._lastDocument
        self._lastDocument = document
        self._lastProduced = produced
        self._lastCopied = copied
        self._lastSourceAuths = dict(self._sourceAuths)
        self._composedNonEmptyOnce = True
        if previous is None or previous.digest != document.digest:
            structuredLogger.info(
                f"composed the image pull Secret {self._secretName}: "
                f"{len(auths)} entr{'y' if len(auths) == 1 else 'ies'}, "
                f"{copiedCount} copied from the source Secret, "
                f"{producedCount} produced by this controller",
                event=PULL_DOCUMENT_COMPOSED_EVENT,
                attrs={
                    "entry_count": len(auths),
                    "copied_count": copiedCount,
                    "produced_count": producedCount,
                    "lore_entry": token is not None,
                    "mapping_count": len(mappings),
                    # Against what was placed, not what the provider
                    # answered: an expired entry is dropped above.
                    "mapping_without_entry_count": len(
                        mappedPrefixes - placedRegistryPrefixes
                    ),
                    "digest": document.digest[:12],
                    "token_jti": None if token is None else str(token.token_id),
                },
            )
        return document

    # ------------------------------------------------------------- internals

    def _nowUnix(self) -> int:
        return int(self._clock().timestamp())

    def _renderDocument(
        self, *, auths: Mapping[str, Any], copiedCount: int
    ) -> ComposedDocument:
        """The one rendering of an `auths` mapping into the pull Secret."""
        payload = json.dumps(
            {"auths": dict(auths)}, sort_keys=True, separators=(",", ":")
        )
        secret = Secret(
            name=self._secretName,
            type=DOCKERCONFIGJSON_SECRET_TYPE,
            data={DOCKERCONFIGJSON_KEY: _base64(payload)},
        )
        return ComposedDocument(
            secret=secret,
            digest=secretDigest(secret),
            entry_count=len(auths),
            copied_count=copiedCount,
        )

    def _holdSource(self, source: Secret | None) -> None:
        if source is None:
            self._sourceKnown = True
            self._sourceAuths = {}
            self._sourceState = "absent"
            self._sourceMalformedReason = ""
            return
        auths, reason = _parseSourceAuths(source)
        if auths is not None:
            self._sourceKnown = True
            self._sourceAuths = auths
            self._sourceState = "ok"
            self._sourceMalformedReason = ""
            return
        # Malformed: the cached copied entries of the last well-formed read
        # stay, and the ERROR is once per transition, re-armed when fixed.
        # `_sourceKnown` is left as it is: with no well-formed read or 404
        # held since restart there is no cache, and the pass is the residual.
        self._sourceState = "malformed"
        if reason != self._sourceMalformedReason:
            self._sourceMalformedReason = reason
            consequence = (
                f"{len(self._sourceAuths)} cached copied entr"
                f"{'y' if len(self._sourceAuths) == 1 else 'ies'} stay in use"
                if self._sourceKnown
                else "no source read result is held since restart, so nothing "
                "is written until one is"
            )
            structuredLogger.error(
                f"the image pull source Secret {source.name} is malformed: "
                f"{reason}; {consequence}",
                event=PULL_SOURCE_MALFORMED_EVENT,
                attrs={
                    "reason": reason,
                    "cached_copied_count": len(self._sourceAuths),
                    "source_known": self._sourceKnown,
                },
            )

    async def _async_registryEntries(
        self, *, mappings: Sequence[ImagePullConnection], nowUnix: int
    ) -> Mapping[str, PullEntry]:
        try:
            entries = await self._registryEntries.async_entries(
                mappings=mappings, now_unix=nowUnix
            )
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001 - each entry fails alone
            if not self._registryProviderFailed:
                self._registryProviderFailed = True
                structuredLogger.warning(
                    f"the registry pull entry provider failed "
                    f"({type(exc).__name__}); the mappings get no registry "
                    f"entry this pass, and the LORe entry and copied keys stand",
                    event=PULL_REGISTRY_PROVIDER_FAILED_EVENT,
                    attrs={
                        "cause": type(exc).__name__,
                        "mapping_count": len(mappings),
                    },
                )
            return {}
        self._registryProviderFailed = False
        return entries

    def _reportEmpty(self, *, mappingCount: int) -> None:
        if self._empty is True:
            return
        self._empty = True
        lorePresent = bool(self._loreRegistryHost)
        attrs = {
            "lore_registry_host_set": lorePresent,
            "mapping_count": mappingCount,
            "source_state": self._sourceState,
        }
        message = (
            f"the composed image pull Secret {self._secretName} has no entry "
            f"(LORe host {'set' if lorePresent else 'not set'}, "
            f"{mappingCount} mapping(s), source {self._sourceState}); "
            f"nothing is written, no reference is changed, and an earlier "
            f"Secret stays in place"
        )
        if self._composedNonEmptyOnce:
            structuredLogger.warning(message, event=PULL_DOCUMENT_EMPTY_EVENT, attrs=attrs)
        else:
            structuredLogger.info(message, event=PULL_DOCUMENT_EMPTY_EVENT, attrs=attrs)
