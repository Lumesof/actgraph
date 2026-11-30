"""Where operator images are pushed, how they are named, and the labels they carry.

`RegistryTarget` is the registry a build pushes to, and `ImageOptions` names
and tags one image (lumesof/OPERATOR_IMAGE_BUILD_DESIGN.md sections 5.1 and
5.2). Every image carries the port labels and `lore.lumeflow.min_version`; the
target's and the image's labels are added to them, and a key from more than
one source fails (section 5.3). `loreTarget` and `loreImage` give the
arguments LORe needs (section 5.4). `parseImageReference` and
`portsPayloadFromLabels` read the address and the ports of a published image
(section 4.5).

Standard library only: `Graph` imports `ImageOptions`, and `lumesof.actgraph`
imports this module.
"""

from __future__ import annotations

import dataclasses
import json
import re
import urllib.parse
from collections.abc import Mapping
from typing import Any

# The OCI distribution spec's grammar for a repository name. The builder checks
# repositories with it, and `RegistryTarget` checks the `pullUrl` path.
REPOSITORY_NAME_RE = re.compile(r"[a-z0-9]+((\.|_|__|-+)[a-z0-9]+)*(/[a-z0-9]+((\.|_|__|-+)[a-z0-9]+)*)*")
# A host name (letters, digits, dots and dashes) or a bracketed IPv6 address,
# with an optional numeric port.
_PULL_HOST_RE = re.compile(r"([A-Za-z0-9-]+(\.[A-Za-z0-9-]+)*|\[[0-9A-Fa-f:.]+\])(:[0-9]+)?")
# The OCI distribution spec's grammar for a tag.
TAG_RE = re.compile(r"[a-zA-Z0-9_][a-zA-Z0-9._-]{0,127}")
_DIGEST_RE = re.compile(r"sha256:[0-9a-f]{64}")

# Copied from `_SEMVER_RE` in bazel/lore/validate_semver.py; the SDK cannot import `bazel/`.
_SEMVER_RE = re.compile(r"^(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)$")
# The values `lore_operator` in bazel/lore/rules.bzl accepts.
_VISIBILITIES = ("public", "private")

# LORe splits `lore.ports.ingress` and `lore.ports.egress` on `,` and each entry
# on `:`, and strips spaces from each part
# (lumecode/lumesof/lore/v1/core/operator_port_labels.py).
_PORT_NAME_REFUSED = (",", ":")

# LORe ignores the Basic username and reads the token from the password
# (lumecode/lumesof/lore/v1/LORE_API_DESIGN.md, Authentication Model).
_LORE_USERNAME = "_token"


@dataclasses.dataclass(frozen=True)
class RegistryTarget:
    """A registry to push operator images to.

    `url` is `http://` or `https://`, a host with an optional port, and an
    optional path prefix. An image goes to `<url path>/<image name>`. The DAG
    gets `<pullUrl>/<image name>@sha256:...`; `pullUrl` is `host[:port]`
    with an optional path, and defaults to `url` without the scheme.
    `username` and `password` are sent as Basic auth, and are given together
    or not at all. `labels` are put on every image pushed here; `None` means
    none. Every field after `url` is keyword-only.
    """

    url: str
    _: dataclasses.KW_ONLY
    pullUrl: str | None = None
    username: str | None = None
    password: str | None = dataclasses.field(default=None, repr=False)
    labels: Mapping[str, str] | None = None

    def __post_init__(self) -> None:
        parts = urllib.parse.urlsplit(self.url)
        if parts.scheme not in ("http", "https") or not parts.hostname:
            raise ValueError(f"RegistryTarget.url must start with http:// or https:// and name a host, got {self.url!r}")
        if parts.username is not None or parts.password is not None:
            raise ValueError("RegistryTarget.url must not carry a user or password; pass username= and password=")
        if parts.query or parts.fragment or self.url.endswith(("?", "#")):
            raise ValueError(f"RegistryTarget.url must have no query or fragment, got {self.url!r}")
        if (self.username is None) != (self.password is None):
            raise ValueError("RegistryTarget.username and password must be given together or not at all")
        if self.pullUrl is not None:
            _checkPullUrl(self.pullUrl)
        object.__setattr__(self, "labels", _checkedLabels(self.labels, "RegistryTarget.labels"))

    def _registryBaseUrl(self) -> str:
        """Return `<scheme>://<host>[:<port>]`, where the registry's `/v2/` is."""
        parts = urllib.parse.urlsplit(self.url)
        return f"{parts.scheme}://{parts.netloc}"

    def _pathPrefix(self) -> str:
        """Return the URL path without its leading and trailing slashes, or ""."""
        return urllib.parse.urlsplit(self.url).path.strip("/")

    def _pullPrefix(self) -> str:
        """Return the host and path prefix the DAG addresses start with."""
        if self.pullUrl is not None:
            return self.pullUrl.rstrip("/")
        parts = urllib.parse.urlsplit(self.url)
        return f"{parts.netloc}{parts.path}".rstrip("/")


@dataclasses.dataclass(frozen=True)
class ImageOptions:
    """How one operator image is named, tagged and labelled.

    `name` is the image name; the default is the class name in kebab-case.
    `tag` is pushed in addition to the digest. `labels` are put on this image.
    """

    name: str | None = None
    tag: str | None = None
    labels: Mapping[str, str] | None = None

    def __post_init__(self) -> None:
        object.__setattr__(self, "labels", _checkedLabels(self.labels, "ImageOptions.labels"))


def _checkPullUrl(pullUrl: str) -> None:
    """Raise `ValueError` unless `pullUrl` is `host[:port]` with an optional path, and nothing else.

    The host is a host name (letters, digits, dots and dashes) or a bracketed
    IPv6 address; the port is digits. The path, without one trailing slash,
    must match the repository-name grammar, so a scheme, a user, a query, a
    fragment, spaces, capitals and empty path segments are all refused.
    """
    host, slash, path = pullUrl.partition("/")
    if slash:
        path = path.removesuffix("/")
    if not _PULL_HOST_RE.fullmatch(host) or (slash and not REPOSITORY_NAME_RE.fullmatch(path)):
        raise ValueError(
            f"RegistryTarget.pullUrl must be host[:port] with an optional path of lowercase repository "
            f"name parts and no scheme, got {pullUrl!r}"
        )


def _checkedLabels(labels: Mapping[str, str] | None, field: str) -> dict[str, str]:
    """Return `labels` as a dict (`None` is empty); raise `TypeError` for a key or value that is not a `str`."""
    if labels is None:
        return {}
    for key, value in labels.items():
        if not isinstance(key, str) or not isinstance(value, str):
            raise TypeError(f"{field} keys and values must be str, got {key!r}: {value!r}")
    return dict(labels)


def loreTarget(url: str, token: str, publisher: str) -> RegistryTarget:
    """Return the target for the LORe instance at `url`: `<url>/operators`, with `token` and `lore.publisher`."""
    return RegistryTarget(
        url=f"{url.rstrip('/')}/operators",
        username=_LORE_USERNAME,
        password=token,
        labels={"lore.publisher": publisher},
    )


def loreImage(
    slug: str,
    version: str,
    description: str,
    category: str,
    visibility: str,
    changelog: str = "",
) -> ImageOptions:
    """Return the options of a LORe operator: named `slug`, tagged `version`, with the other `lore.*` labels.

    `version` must be MAJOR.MINOR.PATCH and `visibility` `public` or `private`;
    otherwise `ValueError`.
    """
    if not _SEMVER_RE.fullmatch(version):
        raise ValueError(f"loreImage version must be MAJOR.MINOR.PATCH, got {version!r}")
    if visibility not in _VISIBILITIES:
        raise ValueError(f"loreImage visibility must be one of {list(_VISIBILITIES)}, got {visibility!r}")
    return ImageOptions(
        name=slug,
        tag=version,
        labels={
            "lore.category": category,
            "lore.changelog": changelog,
            "lore.description": description,
            "lore.slug": slug,
            "lore.version": version,
            "lore.visibility": visibility,
        },
    )


# The next functions copy the formatting of `_buildPortLabel`,
# `_compactCanonicalJson` and `_buildLoreLabels` in bazel/lore/build_labels.py,
# without its input checks: the payload here comes from a validated
# `@operator_ports` contract. registry_target_test checks both give the same labels.
def _buildPortLabel(*, payload: dict[str, Any], key: str) -> str:
    entries = sorted(payload[key], key=lambda entry: entry["name"])
    return ",".join(
        f"{entry['name']}:{entry['serialization_format']}:{entry['type_url']}" for entry in entries
    )


def _compactCanonicalJson(value: Any) -> str:
    return json.dumps(value, separators=(",", ":"), sort_keys=True)


def _scatterGatherEntries(*, payload: dict[str, Any], key: str, subportKey: str) -> list[dict[str, Any]]:
    return sorted(
        (
            {"name": entry["name"], subportKey: sorted(entry[subportKey], key=lambda subport: subport["name"])}
            for entry in payload.get(key, [])
        ),
        key=lambda entry: entry["name"],
    )


def _callPortEntries(*, payload: dict[str, Any], key: str) -> list[dict[str, Any]]:
    return sorted(
        (
            {
                "name": entry["name"],
                "request": dict(entry["request"]),
                "response": dict(entry["response"]),
                **({"description": entry["description"]} if "description" in entry else {}),
            }
            for entry in payload.get(key, [])
        ),
        key=lambda entry: entry["name"],
    )


def _checkPortNames(portsPayload: dict[str, Any]) -> None:
    """Raise `ValueError` for an ingress or egress port name LORe cannot parse back from its label."""
    for direction in ("ingress", "egress"):
        for entry in portsPayload[direction]:
            name = entry["name"]
            if any(character in name for character in _PORT_NAME_REFUSED) or name != name.strip():
                raise ValueError(
                    f"{direction} port {name!r} could not be read back from the image's port labels, "
                    "which LORe parses: a port name must not contain "
                    f"{' or '.join(repr(character) for character in _PORT_NAME_REFUSED)} "
                    "or start or end with a space"
                )


def builderLabels(*, portsPayload: dict[str, Any], sdkVersion: str) -> dict[str, str]:
    """Return the labels the builder puts on every image: the eight `lore.ports.*` labels and the SDK version."""
    _checkPortNames(portsPayload)
    return {
        "lore.lumeflow.min_version": sdkVersion,
        "lore.ports.egress": _buildPortLabel(payload=portsPayload, key="egress"),
        "lore.ports.ingress": _buildPortLabel(payload=portsPayload, key="ingress"),
        "lore.ports.scatter": _compactCanonicalJson(_scatterGatherEntries(payload=portsPayload, key="scatter", subportKey="egress")),
        # The SDK has no scatter-gather bindings to declare; the Bazel path writes none either.
        "lore.ports.scatter_gather_bindings": _compactCanonicalJson([]),
        "lore.ports.gather": _compactCanonicalJson(
            _scatterGatherEntries(payload=portsPayload, key="gather", subportKey="ingress")
        ),
        # Dataflow model §7.1: CALL and SERVICE ports with their request and response types.
        "lore.ports.call": _compactCanonicalJson(_callPortEntries(payload=portsPayload, key="call")),
        "lore.ports.service": _compactCanonicalJson(_callPortEntries(payload=portsPayload, key="service")),
        # Dataflow model §6.1: the declared KV store names.
        "lore.ports.kv": _compactCanonicalJson(sorted(portsPayload.get("kv", []))),
    }


def imageLabels(
    *, portsPayload: dict[str, Any], sdkVersion: str, target: RegistryTarget, image: ImageOptions
) -> dict[str, str]:
    """Return the builder's labels, the target's and the image's; a key from more than one raises `ValueError`."""
    sources = [
        ("the builder", builderLabels(portsPayload=portsPayload, sdkVersion=sdkVersion)),
        ("RegistryTarget.labels", dict(target.labels)),
        ("ImageOptions.labels", dict(image.labels)),
    ]
    labels: dict[str, str] = {}
    sourceOf: dict[str, str] = {}
    for sourceName, sourceLabels in sources:
        for key, value in sourceLabels.items():
            if key in sourceOf:
                raise ValueError(f"label {key!r} is set by both {sourceOf[key]} and {sourceName}; set it in one place")
            sourceOf[key] = sourceName
            labels[key] = value
    return labels


_INGRESS_LABEL = "lore.ports.ingress"
_EGRESS_LABEL = "lore.ports.egress"


def _parsePortLabel(labels: Mapping[str, str], key: str) -> list[dict[str, str]]:
    """Return the entries of the `name:serialization_format:type_url,...` label `key`; a missing label has none."""
    value = labels.get(key, "")
    if not value:
        return []
    entries = []
    for rawEntry in value.split(","):
        parts = rawEntry.split(":", 2)
        if len(parts) != 3 or not all(parts):
            raise ValueError(f"label {key} entry {rawEntry!r} is not name:serialization_format:type_url")
        entries.append({"name": parts[0], "serialization_format": parts[1], "type_url": parts[2]})
    return entries


def _parseJsonLabel(labels: Mapping[str, str], key: str) -> list[Any]:
    """Return the JSON list in the label `key`; a missing label is an empty list."""
    value = labels.get(key)
    if value is None:
        return []
    try:
        parsed = json.loads(value)
    except json.JSONDecodeError as error:
        raise ValueError(f"label {key} is not JSON: {error}") from error
    if not isinstance(parsed, list):
        raise ValueError(f"label {key} must be a JSON list, got {value!r}")
    return parsed


#: Port labels an image built before the scatter/gather rename carries instead of
#: `lore.ports.scatter` / `lore.ports.gather`. Nothing reads them: such an image
#: is rebuilt, not translated.
_PRE_SCATTER_GATHER_LABELS = ("lore.ports.map", "lore.ports.reduce")


class PreScatterGatherImageError(ValueError):
    """The image's port labels predate the scatter/gather rename; it must be rebuilt."""


def portsPayloadFromLabels(labels: Mapping[str, str], *, image: str | None = None) -> dict[str, Any]:
    """Return the schema version 2 ports payload the eight `lore.ports.*` labels hold; the inverse of `builderLabels`.

    A `lore.ports.scatter_gather_bindings` label with entries is read too, so the
    label format round trips. No builder writes bindings today: `builderLabels`
    writes `[]`, and `bazel/lore/extract_ports.py` never writes them. Raises
    `PreScatterGatherImageError`, naming `image`, when the labels carry
    `lore.ports.map` or `lore.ports.reduce`, and `ValueError` when neither
    `lore.ports.ingress` nor `lore.ports.egress` is present, or when a label does
    not parse. A missing `lore.ports.call` or `lore.ports.service` label, on an
    image built before call ports existed, reads as no such ports; a missing
    `lore.ports.kv` label reads as no KV stores.
    """
    if any(label in labels for label in _PRE_SCATTER_GATHER_LABELS):
        raise PreScatterGatherImageError(f"image {image or '(unnamed)'} was built before scatter/gather; rebuild it")
    if _INGRESS_LABEL not in labels and _EGRESS_LABEL not in labels:
        raise ValueError(f"the labels have neither {_INGRESS_LABEL} nor {_EGRESS_LABEL}")
    return {
        "schema_version": 2,
        "ingress": _parsePortLabel(labels, _INGRESS_LABEL),
        "egress": _parsePortLabel(labels, _EGRESS_LABEL),
        "scatter": _parseJsonLabel(labels, "lore.ports.scatter"),
        "gather": _parseJsonLabel(labels, "lore.ports.gather"),
        "scatter_gather_bindings": _parseJsonLabel(labels, "lore.ports.scatter_gather_bindings"),
        "call": _parseJsonLabel(labels, "lore.ports.call"),
        "service": _parseJsonLabel(labels, "lore.ports.service"),
        "kv": _parseJsonLabel(labels, "lore.ports.kv"),
    }


@dataclasses.dataclass(frozen=True)
class ImageReference:
    """A full image reference: `<host>/<repository>` and a tag or a `sha256:` digest."""

    host: str
    repository: str
    reference: str


def parseImageReference(image: str) -> ImageReference:
    """Parse `<host>[:port]/<repository>:<tag>` or `<host>[:port]/<repository>@sha256:<64 hex>`.

    The host must have a dot or a port, or be `localhost`, so that a Docker Hub
    short name such as `library/ubuntu:22.04` is not read as a host. Raises
    `ValueError` for anything else.
    """
    usage = (
        f"image must be <host>[:port]/<repository>:<tag> or <host>[:port]/<repository>@sha256:<64 hex>, "
        f"got {image!r}"
    )
    if not isinstance(image, str):
        raise TypeError(f"image must be a str, got {type(image).__name__}")
    host, slash, rest = image.partition("/")
    hostIsRegistry = "." in host or ":" in host or host == "localhost"
    if not slash or not hostIsRegistry or not _PULL_HOST_RE.fullmatch(host):
        raise ValueError(usage)
    if "@" in rest:
        repository, _, reference = rest.partition("@")
        referenceValid = bool(_DIGEST_RE.fullmatch(reference))
    else:
        repository, colon, reference = rest.rpartition(":")
        referenceValid = bool(colon) and bool(TAG_RE.fullmatch(reference))
    if not referenceValid or not REPOSITORY_NAME_RE.fullmatch(repository):
        raise ValueError(usage)
    return ImageReference(host=host, repository=repository, reference=reference)
