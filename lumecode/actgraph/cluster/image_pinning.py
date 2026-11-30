"""Resolve image tags to digests at deploy (RELEASE_DESIGN.md §5).

One anonymous HTTPS HEAD per image on the registry manifest URL, reading the
`Docker-Content-Digest` response header. The SDK registry is public, so no
token is needed. A 404 means the tag does not exist; the caller stops. Any
other failure means the registry could not answer; the caller keeps the tag.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
import dataclasses
import enum
import urllib.error
import urllib.request

# Accept both OCI and Docker manifests and indexes, so the registry returns the
# digest of what a node pulls for a multi-platform image.
MANIFEST_ACCEPT = (
    "application/vnd.oci.image.index.v1+json, "
    "application/vnd.oci.image.manifest.v1+json, "
    "application/vnd.docker.distribution.manifest.list.v2+json, "
    "application/vnd.docker.distribution.manifest.v2+json"
)

_DIGEST_HEADER = "Docker-Content-Digest"
_DIGEST_PREFIX = "sha256:"



class LookupOutcome(enum.Enum):
    FOUND = "found"  # digest resolved
    MISSING = "missing"  # the registry answered 404: no such tag
    UNREACHABLE = "unreachable"  # any other failure


@dataclasses.dataclass(frozen=True)
class ImageLookup:
    outcome: LookupOutcome
    digest: str | None = None
    reason: str = ""  # why an UNREACHABLE lookup failed, for the warning


@dataclasses.dataclass(frozen=True)
class PinResult:
    pinned: dict[str, str]  # key -> host/path@sha256:...
    missing: tuple[tuple[str, str], ...]  # (key, ref) that answered 404
    unreachable: tuple[tuple[str, str], ...]  # (key, ref) that failed otherwise


ImageDigestResolver = Callable[[str], ImageLookup]


def _splitRef(ref: str) -> tuple[str, str, str] | None:
    """Split `host/path:tag` into its three parts, or None when it has no tag."""
    host, separator, rest = str(ref).strip().partition("/")
    if not separator or not host or not rest:
        return None
    path, colon, tag = rest.rpartition(":")
    if not colon or not path or not tag or "/" in tag:
        return None
    return host, path, tag


def _unreachable(reason: str) -> ImageLookup:
    return ImageLookup(LookupOutcome.UNREACHABLE, reason=reason)


def unreachableWarning(*, ref: str, key: str, reason: str) -> str:
    """The warning printed when `ref` could not be resolved and `key` keeps its tag."""
    return f"==> WARNING: could not resolve {ref} to a digest ({reason}); {key} uses the tag."


def resolveImageDigest(
    ref: str,
    *,
    opener: Callable[..., object] = urllib.request.urlopen,
    timeout_seconds: float = 10,
) -> ImageLookup:
    """Look up the `sha256:...` digest `ref` names.

    A ref that already carries `@sha256:` is FOUND with that digest and makes
    no request. A 404 is MISSING. Any other error, a missing digest header, or
    a header without the `sha256:` prefix is UNREACHABLE, with `reason` saying
    which.
    """
    _, at, digest = str(ref).partition("@")
    if at:
        if digest.startswith(_DIGEST_PREFIX):
            return ImageLookup(LookupOutcome.FOUND, digest)
        return _unreachable("digest is not sha256")
    parts = _splitRef(ref)
    if parts is None:
        return _unreachable("ref has no tag")
    host, path, tag = parts
    request = urllib.request.Request(
        f"https://{host}/v2/{path}/manifests/{tag}",
        method="HEAD",
        headers={"Accept": MANIFEST_ACCEPT},
    )
    try:
        with opener(request, timeout=timeout_seconds) as response:
            # Header names are case-insensitive.
            digest = next(
                (
                    value
                    for name, value in response.headers.items()
                    if name.lower() == _DIGEST_HEADER.lower()
                ),
                None,
            )
    except urllib.error.HTTPError as error:
        if error.code == 404:
            return ImageLookup(LookupOutcome.MISSING)
        return _unreachable(f"HTTP {error.code}")
    except Exception as error:  # noqa: BLE001 - any other failure means "keep the tag"
        return _unreachable(type(error).__name__)
    digest = str(digest or "").strip()
    if not digest:
        return _unreachable(f"no {_DIGEST_HEADER} header")
    if digest.startswith(_DIGEST_PREFIX):
        return ImageLookup(LookupOutcome.FOUND, digest)
    return _unreachable("digest is not sha256")


def pinImageRefs(
    refs: Mapping[str, str],
    *,
    resolver: ImageDigestResolver = resolveImageDigest,
    warn: Callable[[str], None] = print,
) -> PinResult:
    """Look up each ref in `refs` and sort the keys by outcome.

    A FOUND key maps to `host/path@sha256:...` in `pinned`. A MISSING key is
    listed in `missing` with no warning; the caller raises. An UNREACHABLE key
    is listed in `unreachable` and gets one warning, and the caller renders
    its tag ref.
    """
    pinned: dict[str, str] = {}
    missing: list[tuple[str, str]] = []
    unreachable: list[tuple[str, str]] = []
    for key, ref in refs.items():
        lookup = resolver(ref)
        if lookup.outcome is LookupOutcome.MISSING:
            missing.append((key, ref))
            continue
        if lookup.outcome is not LookupOutcome.FOUND:
            warn(unreachableWarning(ref=ref, key=key, reason=lookup.reason))
            unreachable.append((key, ref))
            continue
        repository = str(ref).partition("@")[0]
        parts = _splitRef(repository)
        if parts is not None:
            repository = f"{parts[0]}/{parts[1]}"
        pinned[key] = f"{repository}@{lookup.digest}"
    return PinResult(pinned, tuple(missing), tuple(unreachable))


def missingReleaseTagMessage(*, release_tag: str, missing: tuple[tuple[str, str], ...]) -> str:
    """The error a deploy raises when the registry has no image for `release_tag`."""
    lines = [f"The SDK registry has no image for release tag '{release_tag}':"]
    lines.extend(f"  {key}: {ref}" for key, ref in missing)
    lines.append(
        "Pass --release <tag> for a release that exists, or --image-tag <tag> to deploy a developer tag."
    )
    return "\n".join(lines)
