"""Acquire the registry pull entries from Cluster Manager.

Security Controller design §8.3, "The image pull credential", subsections "The
registry entry", "Acquisition budget", "Rotation" and "Each entry fails alone",
is the specification: its outcome table is the handling below, and the budget
is `ACQUISITION_BUDGET`. Each acquisition is one call of
`HttpxClusterManagerApiClient.async_acquireImagePullCredential`, Cluster
Manager's image-pull route (Cluster Manager design §5.1), which raises one of
that table's three outcome classes.

`RegistryEntries` is the composer's `RegistryEntryProvider`. It holds, per
mapping `repository_url_prefix`, the last usable entry with its acquisition
time and expiry, picks at most `ACQUISITION_BUDGET` mappings per pass in the
design's order, acquires them concurrently with one freshly minted
`image-puller` token, keeps a held entry through a failure until it expires,
and logs one line per transition. An empty `--cluster-manager-api-base-url`
skips every mapping, degraded, with no request and no mint.

What this module never logs: the bearer token, the login's `username` and
`password`, and the `auth` value. A refusal's `code`, a malformed answer's
reason (which can name the answer's `kind`, `format`, `expires_at` or
`registry_host`), the mapping `id` and the token's `jti` are logged; none is a
secret.
"""

from __future__ import annotations

import asyncio
import math
import time
import uuid
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from lumecode.base.python.logging import lumesof_logging
from lumecode.actgraph.security_controller.cluster_manager_api import (
    HttpxClusterManagerApiClient,
    ImagePullCredentialMalformed,
    ImagePullCredentialRefused,
    ImagePullCredentialTransient,
)
from lumecode.actgraph.security_controller.custody.store import IdentityMissing
from lumecode.actgraph.security_controller.health_report import MintedAccessToken
from lumecode.actgraph.security_controller.workload.image_pull_connections import (
    ImagePullConnection,
)
from lumecode.actgraph.security_controller.workload.pull_credential import (
    PullEntry,
    RegistryEntryProvider,
    TokenSource,
)

#: The most acquisitions one pass makes (design §8.3, "Acquisition budget").
ACQUISITION_BUDGET = 8

REGISTRY_ACQUIRED_EVENT = "lumesof.security_controller.registry_entry_acquired"
REGISTRY_CLUSTER_MANAGER_API_UNSET_EVENT = (
    "lumesof.security_controller.registry_cluster_manager_api_unset"
)
REGISTRY_ACQUIRE_RETRY_EVENT = "lumesof.security_controller.registry_acquire_retry"
REGISTRY_ACQUIRE_REFUSED_EVENT = "lumesof.security_controller.registry_acquire_refused"
REGISTRY_ACQUIRE_MALFORMED_EVENT = (
    "lumesof.security_controller.registry_acquire_malformed"
)
REGISTRY_TOKEN_UNAVAILABLE_EVENT = (
    "lumesof.security_controller.registry_token_unavailable"
)
REGISTRY_BUDGET_DEFERRED_EVENT = "lumesof.security_controller.registry_budget_deferred"

structuredLogger = lumesof_logging.getLogger(__name__)


# The design's acquisition order (§8.3, "Acquisition budget"): a lower rank
# is acquired first.
_RANK_NO_ENTRY = 0
_RANK_EXPIRED = 1
_RANK_PAST_MIDPOINT = 2


@dataclass
class _Held:
    """One mapping's part of the rotation record (design §8.3, "Rotation")."""

    mapping: ImagePullConnection
    entry: PullEntry | None = None
    acquired_at_unix: int = 0
    expires_at_unix: int = 0
    # Set when a held entry reached its expiry and was dropped; cleared by the
    # next acquisition. It ranks the mapping "expired", after "no entry".
    expired: bool = False
    # The monotonic instant of the last attempt, `None` before the first:
    # a never-attempted mapping counts as the oldest.
    last_attempt: float | None = None
    # The last failure logged, so each is one line per transition.
    failure: str | None = None
    # The last attempt raised; ranks the mapping behind every other.
    last_failed: bool = False


class RegistryEntries(RegistryEntryProvider):
    """The registry entries of the accepted mappings, keyed by prefix."""

    def __init__(
        self,
        *,
        client: HttpxClusterManagerApiClient,
        token_source: TokenSource,
        cluster_id: uuid.UUID,
        renew_at_fraction: float = 0.5,
        budget: int = ACQUISITION_BUDGET,
        monotonic: Callable[[], float] = time.monotonic,
    ) -> None:
        """`client` speaks to `--cluster-manager-api-base-url`; `token_source`
        is the `image-puller` manager's `async_mintAccessToken`; `cluster_id`
        is `args.cluster_id`, the path's cluster.

        `monotonic` orders attempts for the "oldest last attempt" ordering (the
        tie-break among mappings that did not fail, the first key among those
        that did); injected so a test can order them without waiting.
        """
        if not 0.0 < renew_at_fraction <= 1.0:
            raise ValueError("renew_at_fraction must be in (0, 1]")
        if budget < 1:
            raise ValueError("budget must be at least 1")
        self._client = client
        self._tokenSource = token_source
        self._clusterId = cluster_id
        self._renewAtFraction = float(renew_at_fraction)
        self._budget = int(budget)
        self._monotonic = monotonic
        self._held: dict[str, _Held] = {}
        # Provider-wide transitions: the empty base URL, and the mint.
        self._unsetReported = False
        self._tokenFailure: str | None = None
        self._deferredReported = 0

    async def async_entries(
        self, *, mappings: Sequence[ImagePullConnection], now_unix: int
    ) -> Mapping[str, PullEntry]:
        self._sync(mappings)
        if not mappings:
            self._unsetReported = False
            return {}
        if not self._client.baseUrl():
            # Every mapping skipped, degraded; nothing held, no request.
            if not self._unsetReported:
                self._unsetReported = True
                structuredLogger.error(
                    f"--cluster-manager-api-base-url is empty: {len(mappings)} "
                    f"image-pull mapping(s) are skipped, degraded, and get no "
                    f"registry entry; their copied keys stand in",
                    event=REGISTRY_CLUSTER_MANAGER_API_UNSET_EVENT,
                    attrs={"mapping_count": len(mappings)},
                )
            return {}

        for held in self._held.values():
            if held.entry is not None and now_unix >= held.expires_at_unix:
                # Past its expiry: dropped, never kept as a stale credential.
                held.entry = None
                held.expired = True

        candidates = self._candidates(mappings, now_unix)
        if candidates:
            await self._async_acquire(candidates, nowUnix=now_unix)
        return {
            held.mapping.repository_url_prefix: held.entry
            for held in (self._held[m.repository_url_prefix] for m in mappings)
            if held.entry is not None
        }

    # ------------------------------------------------------------- internals

    def _sync(self, mappings: Sequence[ImagePullConnection]) -> None:
        """Bring the record to the accepted set.

        The record is keyed by `repository_url_prefix`, which the reader makes
        unique; the `id` is not. A removed prefix drops its entry; a prefix
        whose `id` or `connection_reference` changed drops its old entry,
        since that entry was acquired for another mapping or connection.
        """
        present = {m.repository_url_prefix for m in mappings}
        for prefix in list(self._held):
            if prefix not in present:
                del self._held[prefix]
        for mapping in mappings:
            held = self._held.get(mapping.repository_url_prefix)
            if held is None or held.mapping != mapping:
                self._held[mapping.repository_url_prefix] = _Held(mapping=mapping)

    def _rank(self, held: _Held, nowUnix: int) -> int | None:
        """The design's rank of a mapping that needs an acquisition, else `None`."""
        if held.entry is None:
            return _RANK_EXPIRED if held.expired else _RANK_NO_ENTRY
        lifetime = held.expires_at_unix - held.acquired_at_unix
        if nowUnix >= held.acquired_at_unix + self._renewAtFraction * lifetime:
            return _RANK_PAST_MIDPOINT
        return None

    def _candidates(
        self, mappings: Sequence[ImagePullConnection], nowUnix: int
    ) -> list[_Held]:
        """The mappings needing an acquisition, in the design's order.

        First those whose last attempt did not fail: no usable entry, then
        expired, then past midpoint; ties by oldest last attempt, a
        never-attempted mapping first; then document order. Then those whose
        last attempt failed: oldest attempt first, then by rank, then document
        order. So a mapping whose last attempt failed never takes a slot from
        one whose last attempt did not, and failing mappings, however many, are
        each retried in turn.
        """
        ranked: list[tuple[tuple[int, float, float, int], _Held]] = []
        for index, mapping in enumerate(mappings):
            held = self._held[mapping.repository_url_prefix]
            rank = self._rank(held, nowUnix)
            if rank is None:
                continue
            lastAttempt = -math.inf if held.last_attempt is None else held.last_attempt
            if held.last_failed:
                key = (1, lastAttempt, float(rank), index)
            else:
                key = (0, float(rank), lastAttempt, index)
            ranked.append((key, held))
        ranked.sort(key=lambda item: item[0])
        return [item[1] for item in ranked]

    async def _async_acquire(self, candidates: list[_Held], *, nowUnix: int) -> None:
        # One token for the pass: nothing is acquired before `image-puller`
        # holds a certificate, and a failed mint makes no request at all.
        try:
            bearer = await self._tokenSource()
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001 - each entry fails alone
            self._reportTokenFailure(exc, candidateCount=len(candidates))
            return
        if self._tokenFailure is not None:
            structuredLogger.info(
                "minted the image-puller token for registry acquisition again",
                event=REGISTRY_TOKEN_UNAVAILABLE_EVENT,
                attrs={"state": "recovered", "token_jti": str(bearer.token_id)},
            )
            self._tokenFailure = None

        selected = candidates[: self._budget]
        deferred = len(candidates) - len(selected)
        if deferred != self._deferredReported:
            self._deferredReported = deferred
            structuredLogger.info(
                f"acquiring {len(selected)} registry pull entr"
                f"{'y' if len(selected) == 1 else 'ies'} this pass; {deferred} "
                f"mapping(s) wait for a later pass (budget {self._budget})",
                event=REGISTRY_BUDGET_DEFERRED_EVENT,
                attrs={
                    "selected_count": len(selected),
                    "deferred_count": deferred,
                    "budget": self._budget,
                },
            )
        attemptedAt = self._monotonic()
        for held in selected:
            held.last_attempt = attemptedAt
        # Concurrent, each under the client's deadline: a pass grows by about
        # one deadline, not one per mapping.
        await asyncio.gather(
            *(
                self._async_acquireOne(held, bearer=bearer, nowUnix=nowUnix)
                for held in selected
            )
        )

    async def _async_acquireOne(
        self, held: _Held, *, bearer: MintedAccessToken, nowUnix: int
    ) -> None:
        mapping = held.mapping
        try:
            login = await self._client.async_acquireImagePullCredential(
                bearer=bearer.token,
                cluster_id=self._clusterId,
                connection_id=mapping.connection_reference,
                target_resource=mapping.repository_url_prefix,
            )
            if login.expires_at_unix <= nowUnix:
                raise ImagePullCredentialMalformed("expires_at is not in the future")
        except asyncio.CancelledError:
            raise
        except ImagePullCredentialTransient as exc:
            held.last_failed = True
            self._reportOnce(
                held,
                key=f"transient:{exc.status}:{held.entry is not None}",
                level="warning",
                message=(
                    f"could not acquire the registry pull entry for mapping "
                    f"{mapping.id}: {exc}; {self._keptPhrase(held, nowUnix)}; "
                    f"retrying on a later pass"
                ),
                event=REGISTRY_ACQUIRE_RETRY_EVENT,
                attrs={
                    "mapping_id": mapping.id,
                    "status": exc.status,
                    "entry_kept": held.entry is not None,
                    "token_jti": str(bearer.token_id),
                },
            )
            return
        except ImagePullCredentialRefused as exc:
            held.last_failed = True
            self._reportOnce(
                held,
                key=f"refused:{exc.status}:{exc.code}:{held.entry is not None}",
                level="error",
                message=(
                    f"Cluster Manager refused the registry pull entry for mapping "
                    f"{mapping.id} with HTTP {exc.status} "
                    f"({exc.code or 'no error code'}); "
                    f"{self._keptPhrase(held, nowUnix)}; retrying on a later pass"
                ),
                event=REGISTRY_ACQUIRE_REFUSED_EVENT,
                attrs={
                    "mapping_id": mapping.id,
                    "status": exc.status,
                    "code": exc.code,
                    "entry_kept": held.entry is not None,
                    "token_jti": str(bearer.token_id),
                },
            )
            return
        except ImagePullCredentialMalformed as exc:
            held.last_failed = True
            self._reportOnce(
                held,
                key=f"malformed:{exc.reason}:{held.entry is not None}",
                level="error",
                message=(
                    f"refused the registry pull entry for mapping "
                    f"{mapping.id}: {exc.reason}; "
                    f"{self._keptPhrase(held, nowUnix)}"
                ),
                event=REGISTRY_ACQUIRE_MALFORMED_EVENT,
                attrs={
                    "mapping_id": mapping.id,
                    "reason": exc.reason,
                    "entry_kept": held.entry is not None,
                    "token_jti": str(bearer.token_id),
                },
            )
            return
        except Exception as exc:  # noqa: BLE001 - each entry fails alone
            # Anything else is treated as transient: this mapping keeps its
            # held entry and the others in the pass are unaffected. Only the
            # type is named; the message could carry a secret.
            held.last_failed = True
            self._reportOnce(
                held,
                key=f"unexpected:{type(exc).__name__}:{held.entry is not None}",
                level="warning",
                message=(
                    f"could not acquire the registry pull entry for mapping "
                    f"{mapping.id}: unexpected {type(exc).__name__}; "
                    f"{self._keptPhrase(held, nowUnix)}; retrying on a later pass"
                ),
                event=REGISTRY_ACQUIRE_RETRY_EVENT,
                attrs={
                    "mapping_id": mapping.id,
                    "status": None,
                    "cause": type(exc).__name__,
                    "entry_kept": held.entry is not None,
                },
            )
            return

        structuredLogger.info(
            f"acquired the registry pull entry for mapping {mapping.id} "
            f"({login.registry_host}), expiring in "
            f"{login.expires_at_unix - nowUnix}s",
            event=REGISTRY_ACQUIRED_EVENT,
            attrs={
                "mapping_id": mapping.id,
                "registry_host": login.registry_host,
                "expires_at_unix": login.expires_at_unix,
                "token_jti": str(bearer.token_id),
            },
        )
        held.entry = PullEntry(
            username=login.username,
            password=login.password,
            expires_at_unix=login.expires_at_unix,
        )
        held.acquired_at_unix = nowUnix
        held.expires_at_unix = login.expires_at_unix
        held.expired = False
        held.failure = None
        held.last_failed = False

    def _reportTokenFailure(self, exc: Exception, *, candidateCount: int) -> None:
        # `IdentityMissing` and `ValueError` are the manager's refusals before
        # `image-puller` is certified (design §8.3: nothing is acquired then).
        waiting = isinstance(exc, (IdentityMissing, ValueError))
        state = f"{'waiting' if waiting else 'failed'}:{type(exc).__name__}"
        if state == self._tokenFailure:
            return
        self._tokenFailure = state
        attrs = {
            "state": "waiting" if waiting else "failed",
            "cause": type(exc).__name__,
            "mapping_count": candidateCount,
        }
        if waiting:
            structuredLogger.info(
                f"no registry pull entry acquired yet: the image-puller token "
                f"cannot be minted before image-puller is certified "
                f"({type(exc).__name__}); {candidateCount} mapping(s) wait",
                event=REGISTRY_TOKEN_UNAVAILABLE_EVENT,
                attrs=attrs,
            )
        else:
            structuredLogger.warning(
                f"could not mint the image-puller token for registry acquisition "
                f"({type(exc).__name__}); no request is made this pass and every "
                f"held entry stays until it expires",
                event=REGISTRY_TOKEN_UNAVAILABLE_EVENT,
                attrs=attrs,
            )

    @staticmethod
    def _keptPhrase(held: _Held, nowUnix: int) -> str:
        if held.entry is None:
            return "the mapping has no registry entry and a copied key stands in"
        return (
            f"the held entry stays until it expires in "
            f"{held.expires_at_unix - nowUnix}s"
        )

    @staticmethod
    def _reportOnce(
        held: _Held,
        *,
        key: str,
        level: str,
        message: str,
        event: str,
        attrs: Mapping[str, Any],
    ) -> None:
        if held.failure == key:
            return
        held.failure = key
        getattr(structuredLogger, level)(message, event=event, attrs=attrs)
