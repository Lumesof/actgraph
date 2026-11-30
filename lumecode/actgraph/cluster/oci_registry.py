from __future__ import annotations

from collections.abc import Mapping
import os
import re
import urllib.parse


LUMEFLOW_CLUSTER_PROD_OCI_REGISTRY_ENV = "LUMEFLOW_CLUSTER_PROD_OCI_REGISTRY"
LUMEFLOW_CLUSTER_DEV_OCI_REGISTRY_ENV = "LUMEFLOW_CLUSTER_DEV_OCI_REGISTRY"

DEFAULT_LUMEFLOW_CLUSTER_PROD_OCI_REGISTRY = "us-central1-docker.pkg.dev/lumesof-sdk-infra/sdk-docker-registry"
# A `--build` deploy pushes the images it builds to your own registry; the
# public build's .bazelrc publishes to the same one.
DEFAULT_LUMEFLOW_CLUSTER_DEV_OCI_REGISTRY = "localhost:5000"


def resolveClusterOciRegistryBase(*, build: bool, environ: Mapping[str, str] | None = None) -> str:
    env = environ if environ is not None else os.environ
    env_name = LUMEFLOW_CLUSTER_DEV_OCI_REGISTRY_ENV if build else LUMEFLOW_CLUSTER_PROD_OCI_REGISTRY_ENV
    default_registry = (
        DEFAULT_LUMEFLOW_CLUSTER_DEV_OCI_REGISTRY if build else DEFAULT_LUMEFLOW_CLUSTER_PROD_OCI_REGISTRY
    )
    resolved_registry = str(env.get(env_name, default_registry)).strip()
    return resolved_registry or default_registry


def joinRegistryImage(*, registry_base: str, image_path: str, image_tag: str) -> str:
    normalized_registry_base = str(registry_base).rstrip("/")
    normalized_image_path = str(image_path).lstrip("/")
    normalized_image_tag = str(image_tag)
    return f"{normalized_registry_base}/{normalized_image_path}:{normalized_image_tag}"


# A registry host[:port]: DNS labels joined by `.`, then an optional port.
# Textually identical to the copy in
# `//lumecode/actgraph/security_controller/security_controller_main.py`, which
# must not import cluster code; change both together.
_REGISTRY_HOST_LABEL = "[a-z0-9]([a-z0-9-]*[a-z0-9])?"
_REGISTRY_HOST_PATTERN = re.compile(
    rf"{_REGISTRY_HOST_LABEL}(\.{_REGISTRY_HOST_LABEL})*(:(?P<port>[0-9]+))?",
    re.ASCII | re.IGNORECASE,
)


def _isRegistryHostPort(value: str) -> bool:
    """Whether `value` is `host[:port]`, a DNS name and a port in 1..65535.

    Nothing else passes: no scheme, path, userinfo, query, fragment,
    whitespace, empty port or extra colon.
    """
    match = _REGISTRY_HOST_PATTERN.fullmatch(value)
    if match is None:
        return False
    port = match.group("port")
    return port is None or 1 <= int(port) <= 65535


def validateOciRegistryLoreHost(value: str) -> str:
    """`--oci-registry-lore-host`, stripped, or refused if it is not a bare host.

    The value becomes the Security Controller's `--lore-registry-host`, the
    key of the LORe entry in the pull Secret it composes (Security Controller
    design section 8.3), which the kubelet matches against image references,
    so anything but `host[:port]` would match nothing. The binary applies the
    same rule (`_isRegistryHostPort`). Empty passes: the flag is omitted.
    """
    stripped = value.strip()
    if not stripped:
        return ""
    if not _isRegistryHostPort(stripped):
        raise ValueError(
            f"--oci-registry-lore-host must be a bare registry host[:port], a "
            f"DNS name and a port in 1..65535, with no scheme, path, userinfo "
            f"or whitespace: {stripped!r}"
        )
    return stripped


# Textually identical to the copy in
# `//lumecode/actgraph/security_controller/security_controller_main.py`, which
# must not import cluster code; change both together. Cluster Manager checks
# its `--cm-api-base-url`, the Security Controller's
# `--cluster-manager-api-base-url`, with this copy.
def normalizeHttpsBaseUrl(value: str) -> str:
    """An https base URL without its trailing slash, or `ValueError`.

    Empty passes: the flag carrying it is then omitted or unset. Otherwise an
    absolute `https://` URL with a host, no whitespace, no userinfo, a port
    (if any) in 1..65535 and no query or fragment, because callers append a
    path to it. `http://` is refused: the requests sent to it carry a bearer
    token and their responses may carry credentials, so neither may travel in
    plaintext.
    """
    stripped = value.strip()
    if not stripped:
        return ""
    if any(ch.isspace() for ch in stripped):
        raise ValueError(f"must not contain whitespace: {stripped!r}")
    parts = urllib.parse.urlsplit(stripped)
    if parts.scheme != "https":
        raise ValueError(f"must be an absolute https:// URL: {stripped!r}")
    if not parts.hostname:
        raise ValueError(f"must name a host: {stripped!r}")
    if "@" in parts.netloc:
        raise ValueError(f"must carry no userinfo: {stripped!r}")
    try:
        port = parts.port
    except ValueError:
        port = 0
    if parts.netloc.endswith(":") or (port is not None and not 1 <= port <= 65535):
        raise ValueError(f"must carry a port in 1..65535, if any: {stripped!r}")
    if parts.query or parts.fragment or "?" in stripped or "#" in stripped:
        raise ValueError(f"must carry no query or fragment: {stripped!r}")
    return stripped.rstrip("/")
