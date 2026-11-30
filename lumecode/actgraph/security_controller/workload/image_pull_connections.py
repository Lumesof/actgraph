"""Read and validate the image pull connections ConfigMap.

Cluster Manager writes the cluster's attached image-pull connections as this
ConfigMap in the control namespace (Cluster Manager design §5); the Security
Controller only consumes it. Security Controller design §8.3, "Managed
credential attachments" and "Read and validation", is the specification: its
table is what `parseImagePullConnections` and `ImagePullConnectionsReader`
implement, row for row. Each object is a mapping of exactly three required
non-empty strings, `id`, `repository_url_prefix` and `connection_reference`;
there is no provider, no LORe object and no `scp-api` URL in the document.

Two pieces, kept apart on purpose:

- `parseImagePullConnections` is pure. It turns the ConfigMap's `data` into an
  `ImagePullConnectionsDocument` or raises `ImagePullConnectionsRejected`
  naming the field at fault. It holds no state and logs nothing.
- `ImagePullConnectionsReader` holds the accepted-set record: the last accepted
  document's version, its digest and its connections. One `async_read` per
  reconcile pass reads the ConfigMap once, applies the version and digest
  rules, sets aside a mapping whose key is the LORe registry host, and logs
  one line per *transition*, never one per pass.

What this module logs and does not: no `connection_reference` and no
credential bytes are logged; ids and prefixes are, bounded. A rejection reason
names the field and the object index, not the value, and a failed read names
the exception type, not its message. The only `id` and prefix logged are a
shadowed mapping's (design §8.3 names both), each cut to
`LOGGED_DOCUMENT_VALUE_MAX_CHARS` characters; the prefix equals the LORe host
the binary was deployed with.
"""

from __future__ import annotations

import asyncio
import enum
import hashlib
import json
from collections.abc import Mapping
from dataclasses import dataclass

from lumecode.base.python.logging import lumesof_logging
from lumecode.actgraph.runtime.v1.executor.kubernetes.kubernetes_api import (
    KubernetesApi,
    KubernetesApiConnectionError,
    KubernetesApiError,
    KubernetesApiTimeoutError,
)

# Equals `CONFIGMAP_NAME` in
# `//lumecode/platform/cluster_manager/control_plane/image_pull_configmap.py`
# (the writer) and `IMAGE_PULL_CONNECTIONS_CONFIG_MAP_NAME` in
# `//lumecode/actgraph/cluster/components.py` (the Role that scopes this
# controller's `get` to the name). Not imported: neither package is a
# dependency of the Security Controller, and the dependency would point the
# wrong way.
IMAGE_PULL_CONNECTIONS_CONFIG_MAP_NAME = "image-pull-connections"
VERSION_KEY = "version"
CONNECTIONS_KEY = "connections.json"

_ID_FIELD = "id"
_PREFIX_FIELD = "repository_url_prefix"
_CONNECTION_REFERENCE_FIELD = "connection_reference"
_REQUIRED_FIELDS = (_ID_FIELD, _PREFIX_FIELD, _CONNECTION_REFERENCE_FIELD)

IMAGE_PULL_CONNECTIONS_ACCEPTED_EVENT = (
    "lumesof.security_controller.image_pull_connections_accepted"
)
IMAGE_PULL_CONNECTIONS_ABSENT_EVENT = (
    "lumesof.security_controller.image_pull_connections_absent"
)
IMAGE_PULL_CONNECTIONS_REJECTED_EVENT = (
    "lumesof.security_controller.image_pull_connections_rejected"
)
IMAGE_PULL_CONNECTIONS_IGNORED_EVENT = (
    "lumesof.security_controller.image_pull_connections_ignored_lower_version"
)
IMAGE_PULL_CONNECTIONS_UNREADABLE_EVENT = (
    "lumesof.security_controller.image_pull_connections_unreadable"
)
IMAGE_PULL_CONNECTIONS_SHADOWED_BY_LORE_EVENT = (
    "lumesof.security_controller.image_pull_connections_shadowed_by_lore"
)

# A shadowed mapping's `id` and prefix are document values the parser bounds
# only as non-empty strings; this is the most of either a log line carries.
LOGGED_DOCUMENT_VALUE_MAX_CHARS = 128

structuredLogger = lumesof_logging.getLogger(__name__)


def _bounded(value: str) -> str:
    return value[:LOGGED_DOCUMENT_VALUE_MAX_CHARS]


@dataclass(frozen=True)
class ImagePullConnection:
    """One mapping of an accepted document: a registry prefix to a connection.

    All three are non-empty strings. Cluster Manager writes UUIDs for `id` and
    `connection_reference`, and nothing here depends on that: the reference is
    passed to `scp-api` as is, which picks the mint from the connection.
    """

    id: str
    repository_url_prefix: str
    connection_reference: str


class ImagePullConnectionsRejected(ValueError):
    """The document is rejected whole. `reason` names the field at fault."""

    def __init__(self, reason: str) -> None:
        super().__init__(reason)
        self.reason = reason


@dataclass(frozen=True)
class ImagePullConnectionsDocument:
    """A parsed, valid document.

    `connections` holds every mapping, in document order. `digest` is over the
    raw strings as read, so any byte change -- a new `connection_reference` at
    the same version included -- is a new digest.
    """

    version: int
    digest: str
    connections: tuple[ImagePullConnection, ...]


def _documentDigest(*, version: str, connectionsJson: str) -> str:
    return hashlib.sha256(
        version.encode() + b"\n" + connectionsJson.encode()
    ).hexdigest()


def _rawStrings(data: Mapping[str, str]) -> tuple[str, str] | None:
    """`(version, connections.json)` when both are present as strings."""
    version = data.get(VERSION_KEY)
    connectionsJson = data.get(CONNECTIONS_KEY)
    if not isinstance(version, str) or not isinstance(connectionsJson, str):
        return None
    return version, connectionsJson


def parseImagePullConnections(data: Mapping[str, str]) -> ImagePullConnectionsDocument:
    """Parse and validate the ConfigMap's `data`.

    Raises `ImagePullConnectionsRejected` for every whole-document rejection of
    design §8.3 "Read and validation": any of the three fields missing, empty
    or not a string rejects the document, so a document in the older shape
    (with `provider`, and no `connection_reference`) is rejected whole. Unknown
    fields are ignored; overlapping but unequal prefixes are accepted, since
    the kubelet resolves by longest key. Which mapping the LORe key shadows is
    the reader's business, not the parser's: it depends on a flag.
    """
    version = data.get(VERSION_KEY)
    if version is None:
        raise ImagePullConnectionsRejected(f"{VERSION_KEY} is missing")
    # `isdigit` alone admits non-ASCII digits `int` refuses; `isascii` keeps the
    # rule to what Cluster Manager writes. A sign, a decimal point or any
    # whitespace is refused, so `"+1"`, `"1.0"` and `" 1"` are all rejected.
    if not isinstance(version, str) or not (version.isascii() and version.isdigit()):
        raise ImagePullConnectionsRejected(
            f"{VERSION_KEY} is not a non-negative decimal integer"
        )
    # A set version is a database integer; 20 digits covers 64 bits. Bounding
    # it also keeps `int` below its digit limit, past which it raises.
    if len(version) > 20:
        raise ImagePullConnectionsRejected(f"{VERSION_KEY} is longer than 20 digits")
    connectionsJson = data.get(CONNECTIONS_KEY)
    if connectionsJson is None:
        raise ImagePullConnectionsRejected(f"{CONNECTIONS_KEY} is missing")
    if not isinstance(connectionsJson, str):
        raise ImagePullConnectionsRejected(f"{CONNECTIONS_KEY} is not a string")
    try:
        parsed = json.loads(connectionsJson)
    except ValueError as exc:
        # The decoder's message carries a position, never the document text.
        raise ImagePullConnectionsRejected(
            f"{CONNECTIONS_KEY} is not valid JSON ({exc})"
        ) from None
    if not isinstance(parsed, list):
        raise ImagePullConnectionsRejected(f"{CONNECTIONS_KEY} is not a JSON array")

    connections: list[ImagePullConnection] = []
    # Two `auths` keys cannot be equal, so a duplicate is a broken document.
    indexByPrefix: dict[str, int] = {}
    for index, element in enumerate(parsed):
        where = f"{CONNECTIONS_KEY}[{index}]"
        if not isinstance(element, dict):
            raise ImagePullConnectionsRejected(f"{where} is not an object")
        for fieldName in _REQUIRED_FIELDS:
            if fieldName not in element:
                raise ImagePullConnectionsRejected(f"{where}.{fieldName} is missing")
            value = element[fieldName]
            if not isinstance(value, str) or not value:
                raise ImagePullConnectionsRejected(
                    f"{where}.{fieldName} is not a non-empty string"
                )
        prefix = element[_PREFIX_FIELD]
        if prefix in indexByPrefix:
            raise ImagePullConnectionsRejected(
                f"{where}.{_PREFIX_FIELD} duplicates "
                f"{CONNECTIONS_KEY}[{indexByPrefix[prefix]}].{_PREFIX_FIELD}"
            )
        indexByPrefix[prefix] = index
        connections.append(
            ImagePullConnection(
                id=element[_ID_FIELD],
                repository_url_prefix=prefix,
                connection_reference=element[_CONNECTION_REFERENCE_FIELD],
            )
        )
    return ImagePullConnectionsDocument(
        version=int(version),
        digest=_documentDigest(version=version, connectionsJson=connectionsJson),
        connections=tuple(connections),
    )


class ReadState(enum.Enum):
    """What one `async_read` found."""

    ABSENT = "absent"
    ACCEPTED = "accepted"
    UNCHANGED = "unchanged"
    REJECTED = "rejected"
    IGNORED_LOWER_VERSION = "ignored_lower_version"
    UNREADABLE = "unreadable"


@dataclass(frozen=True)
class ImagePullConnectionsOutcome:
    """One pass's result.

    `accepted` is always the last accepted set (empty before any accept and
    after an absence) less any mapping the LORe key shadows; `shadowed` holds
    those, and a non-empty `shadowed` is a degraded pass (design §8.3: the
    LORe entry wins its key). `version` is the held accepted version, which an
    absence does not reset. `changed` is true only when the held set was
    replaced this pass: an `ACCEPTED` with a new digest, or an `ABSENT` that
    emptied a non-empty `accepted` or `shadowed`.

    `known` is false until this reader's first `ACCEPTED` or `ABSENT` since
    restart, then true for the life of the reader. An `ABSENT` counts: it is
    an observed set, the empty one. So with `known` false, `accepted` is the
    empty default of a reader that has observed nothing (design §8.3: the pass
    writes nothing); with it true, `accepted` is the set in force, even after
    a later `REJECTED` or `UNREADABLE`.
    """

    state: ReadState
    accepted: tuple[ImagePullConnection, ...]
    version: int | None
    changed: bool
    known: bool
    reason: str = ""
    shadowed: tuple[ImagePullConnection, ...] = ()


class ImagePullConnectionsReader:
    """The accepted-set record and the one ConfigMap read per pass."""

    def __init__(
        self,
        *,
        api: KubernetesApi,
        control_namespace: str,
        lore_registry_host: str,
        name: str = IMAGE_PULL_CONNECTIONS_CONFIG_MAP_NAME,
    ) -> None:
        """`lore_registry_host` is `--lore-registry-host` as the binary parsed it.

        Already normalized (bare host[:port], lower-cased), so a mapping is
        compared to it exactly. Empty means no LORe entry, and then no mapping
        is shadowed.
        """
        if not control_namespace:
            raise ValueError("control_namespace must be provided")
        if not name:
            raise ValueError("name must be provided")
        self._api = api
        self._controlNamespace = control_namespace
        self._name = name
        self._loreRegistryHost = lore_registry_host
        # Cluster Manager's set version is monotonic. An absence carries no
        # version, so it does not reset this: an older document must not come
        # back in after the ConfigMap is deleted and re-created.
        self._acceptedVersion: int | None = None
        self._appliedDigest = ""
        self._accepted: tuple[ImagePullConnection, ...] = ()
        self._shadowed: tuple[ImagePullConnection, ...] = ()
        # Set by the first ACCEPTED or ABSENT and never cleared: a later
        # failed read or rejected document leaves the held set in force.
        self._known = False
        self._lastState: ReadState | None = None
        self._lastReason = ""
        # `(id, repository_url_prefix)` of shadowed mappings already reported.
        # Forgotten once an accepted document no longer carries the mapping,
        # so its return is reported again.
        self._reportedShadowed: set[tuple[str, str]] = set()

    async def async_read(self) -> ImagePullConnectionsOutcome:
        """Read the ConfigMap once and apply design §8.3's rules.

        Never raises for a failed read: an API status, a timeout, a failed
        connection or any other exception from the `get` is `UNREADABLE` and
        the held set stays.
        Cancellation propagates.
        """
        try:
            configMap = await self._api.async_getConfigMap(
                namespace=self._controlNamespace, name=self._name
            )
        except asyncio.CancelledError:
            raise
        except KubernetesApiConnectionError:
            # No HTTP answer, so no status to quote.
            return self._finish(
                ReadState.UNREADABLE,
                changed=False,
                reason="the connection to the API server failed",
            )
        except KubernetesApiError as exc:
            return self._finish(
                ReadState.UNREADABLE,
                changed=False,
                reason=f"HTTP {exc.status} {exc.reason}".strip(),
            )
        except KubernetesApiTimeoutError as exc:
            return self._finish(
                ReadState.UNREADABLE,
                changed=False,
                reason=f"timed out after {exc.timeoutSeconds:g}s",
            )
        except Exception as exc:
            # Design §8.3 lists "transport" in the read-failure row. The type
            # names the failure; the message may carry bytes, so it is left out.
            return self._finish(
                ReadState.UNREADABLE,
                changed=False,
                reason=f"the read failed ({type(exc).__name__})",
            )

        if configMap is None:
            changed = bool(self._accepted or self._shadowed)
            self._accepted = ()
            self._shadowed = ()
            self._appliedDigest = ""
            # No document holds any mapping, so nothing shadowed is still
            # reported; a reappearance reports again.
            self._reportedShadowed.clear()
            self._known = True
            return self._finish(ReadState.ABSENT, changed=changed)

        # The digest is over the raw strings, so a document identical to the
        # applied one is recognized before it is parsed: an unchanged document
        # costs no parse. Equivalent to parsing first, since the applied
        # digest is only ever that of a document that parsed and was accepted.
        raw = _rawStrings(configMap.data)
        if raw is not None and self._appliedDigest:
            if _documentDigest(version=raw[0], connectionsJson=raw[1]) == (
                self._appliedDigest
            ):
                return self._finish(ReadState.UNCHANGED, changed=False)

        try:
            document = parseImagePullConnections(configMap.data)
        except ImagePullConnectionsRejected as exc:
            return self._finish(ReadState.REJECTED, changed=False, reason=exc.reason)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            # The backstop for design §8.3's "rejected whole": a document the
            # parser fails on in a way it does not name (a decoder recursion
            # limit, say) is still a rejection, never an exception out of the
            # pass. The type names the failure; the message may carry text.
            return self._finish(
                ReadState.REJECTED,
                changed=False,
                reason=f"the document could not be parsed ({type(exc).__name__})",
            )

        if self._acceptedVersion is not None and document.version < self._acceptedVersion:
            return self._finish(
                ReadState.IGNORED_LOWER_VERSION,
                changed=False,
                reason=(
                    f"document version {document.version} is lower than the "
                    f"held version {self._acceptedVersion}"
                ),
                documentVersion=document.version,
            )

        self._acceptedVersion = document.version
        self._appliedDigest = document.digest
        # Design §8.3: the LORe entry wins its key. Cluster Manager refuses
        # such an attachment, so this is a mapping from before the refusal or
        # a LORe host changed under it; it is set aside, not rejected.
        self._accepted = tuple(
            connection
            for connection in document.connections
            if not self._isShadowed(connection)
        )
        self._shadowed = tuple(
            connection
            for connection in document.connections
            if self._isShadowed(connection)
        )
        self._reportShadowed(document)
        self._known = True
        return self._finish(ReadState.ACCEPTED, changed=True, document=document)

    # ------------------------------------------------------------- internals

    def _isShadowed(self, connection: ImagePullConnection) -> bool:
        return bool(self._loreRegistryHost) and (
            connection.repository_url_prefix == self._loreRegistryHost
        )

    def _reportShadowed(self, document: ImagePullConnectionsDocument) -> None:
        current = {
            (connection.id, connection.repository_url_prefix)
            for connection in self._shadowed
        }
        for connection in self._shadowed:
            if (connection.id, connection.repository_url_prefix) in (
                self._reportedShadowed
            ):
                continue
            connectionId = _bounded(connection.id)
            prefix = _bounded(connection.repository_url_prefix)
            structuredLogger.error(
                f"image-pull connection {connectionId} maps prefix "
                f"{prefix}, the LORe registry key; "
                f"the LORe entry wins it and this mapping is skipped",
                event=IMAGE_PULL_CONNECTIONS_SHADOWED_BY_LORE_EVENT,
                attrs={
                    "connection_id": connectionId,
                    "repository_url_prefix": prefix,
                    "config_map_version": document.version,
                },
            )
        self._reportedShadowed = current

    def _finish(
        self,
        state: ReadState,
        *,
        changed: bool,
        reason: str = "",
        document: ImagePullConnectionsDocument | None = None,
        documentVersion: int | None = None,
    ) -> ImagePullConnectionsOutcome:
        # An ACCEPTED always replaced the set, so it is always a transition;
        # anything else logs only when `(state, reason)` moved.
        transition = state is ReadState.ACCEPTED or (state, reason) != (
            self._lastState,
            self._lastReason,
        )
        self._lastState = state
        self._lastReason = reason
        if transition:
            self._logTransition(
                state,
                reason=reason,
                document=document,
                documentVersion=documentVersion,
            )
        return ImagePullConnectionsOutcome(
            state=state,
            accepted=self._accepted,
            version=self._acceptedVersion,
            changed=changed,
            known=self._known,
            reason=reason,
            shadowed=self._shadowed,
        )

    def _logTransition(
        self,
        state: ReadState,
        *,
        reason: str,
        document: ImagePullConnectionsDocument | None,
        documentVersion: int | None,
    ) -> None:
        where = f"{self._controlNamespace}/{self._name}"
        if state is ReadState.ACCEPTED and document is not None:
            structuredLogger.info(
                f"accepted the image-pull connections in ConfigMap {where} at "
                f"version {document.version}: {len(self._accepted)} "
                f"connection(s), {len(self._shadowed)} shadowed by the LORe key",
                event=IMAGE_PULL_CONNECTIONS_ACCEPTED_EVENT,
                attrs={
                    "config_map_version": document.version,
                    "connection_count": len(self._accepted),
                    "shadowed_count": len(self._shadowed),
                    "digest": document.digest[:12],
                },
            )
        elif state is ReadState.ABSENT:
            structuredLogger.info(
                f"ConfigMap {where} does not exist; the cluster has no "
                f"image-pull connections",
                event=IMAGE_PULL_CONNECTIONS_ABSENT_EVENT,
                attrs={"held_version": self._acceptedVersion},
            )
        elif state is ReadState.REJECTED:
            structuredLogger.error(
                f"rejected ConfigMap {where}: {reason}; the last accepted "
                f"image-pull connections stay in force",
                event=IMAGE_PULL_CONNECTIONS_REJECTED_EVENT,
                attrs={"reason": reason, "held_version": self._acceptedVersion},
            )
        elif state is ReadState.IGNORED_LOWER_VERSION:
            structuredLogger.warning(
                f"ignored ConfigMap {where}: {reason}; the last accepted "
                f"image-pull connections stay in force",
                event=IMAGE_PULL_CONNECTIONS_IGNORED_EVENT,
                attrs={
                    "config_map_version": documentVersion,
                    "held_version": self._acceptedVersion,
                },
            )
        elif state is ReadState.UNREADABLE:
            structuredLogger.error(
                f"could not read ConfigMap {where} ({reason}); the last accepted "
                f"image-pull connections stay in force. A 403 is expected until "
                f"the Security Controller Role's ConfigMap get is applied",
                event=IMAGE_PULL_CONNECTIONS_UNREADABLE_EVENT,
                attrs={"reason": reason, "held_version": self._acceptedVersion},
            )
