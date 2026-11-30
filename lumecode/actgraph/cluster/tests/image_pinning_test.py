"""Tests for the deploy-time digest lookup (RELEASE_DESIGN.md §5)."""

from __future__ import annotations

import logging
import unittest
import urllib.error
import urllib.request

from lumecode.actgraph.cluster.image_pinning import (
    MANIFEST_ACCEPT,
    ImageLookup,
    LookupOutcome,
    PinResult,
    pinImageRefs,
    resolveImageDigest,
)


logging.basicConfig(level=logging.INFO)

_DIGEST = "sha256:" + "ab" * 32
_REF = (
    "us-central1-docker.pkg.dev/lumesof-sdk-infra/sdk-docker-registry/"
    "lumecode-lumeflow-runtime-v1-flow_server-flow_server_oci_image:1.1.0"
)


class _Response:
    """The parts of an `http.client.HTTPResponse` the lookup reads."""

    def __init__(self, headers: dict[str, str]) -> None:
        self.headers = headers

    def __enter__(self) -> "_Response":
        return self

    def __exit__(self, *exc_info) -> None:
        return None


class _RecordingOpener:
    """Stands in for `urllib.request.urlopen` and records each request."""

    def __init__(self, *, headers: dict[str, str] | None = None, error: Exception | None = None) -> None:
        self._headers = dict(headers or {})
        self._error = error
        self.requests: list[tuple[urllib.request.Request, float]] = []

    def __call__(self, request: urllib.request.Request, *, timeout: float) -> _Response:
        self.requests.append((request, timeout))
        if self._error is not None:
            raise self._error
        return _Response(self._headers)


class ResolveImageDigestTest(unittest.TestCase):
    def test_sendsOneHeadToTheManifestUrlAndReturnsTheDigest(self) -> None:
        # A recorded Artifact Registry answer spells the header in lower case.
        opener = _RecordingOpener(
            headers={"content-type": "application/vnd.oci.image.index.v1+json", "docker-content-digest": _DIGEST}
        )

        lookup = resolveImageDigest(_REF, opener=opener)

        self.assertEqual(ImageLookup(LookupOutcome.FOUND, _DIGEST), lookup)
        self.assertEqual(1, len(opener.requests))
        request, timeout = opener.requests[0]
        self.assertEqual("HEAD", request.get_method())
        self.assertEqual(
            "https://us-central1-docker.pkg.dev/v2/lumesof-sdk-infra/sdk-docker-registry/"
            "lumecode-lumeflow-runtime-v1-flow_server-flow_server_oci_image/manifests/1.1.0",
            request.full_url,
        )
        self.assertEqual(MANIFEST_ACCEPT, request.get_header("Accept"))
        self.assertIsNone(request.get_header("Authorization"))
        self.assertEqual(10, timeout)

    def test_theAcceptHeaderNamesOciAndDockerIndexesAndManifests(self) -> None:
        for media_type in (
            "application/vnd.oci.image.index.v1+json",
            "application/vnd.oci.image.manifest.v1+json",
            "application/vnd.docker.distribution.manifest.list.v2+json",
            "application/vnd.docker.distribution.manifest.v2+json",
        ):
            self.assertIn(media_type, MANIFEST_ACCEPT)

    def test_a404IsMissing(self) -> None:
        opener = _RecordingOpener(
            error=urllib.error.HTTPError(
                url="https://example", code=404, msg="Not Found", hdrs=None, fp=None
            )
        )

        self.assertEqual(ImageLookup(LookupOutcome.MISSING), resolveImageDigest(_REF, opener=opener))
        self.assertEqual(1, len(opener.requests))

    def test_a500IsUnreachable(self) -> None:
        opener = _RecordingOpener(
            error=urllib.error.HTTPError(
                url="https://example", code=500, msg="Server Error", hdrs=None, fp=None
            )
        )

        self.assertEqual(
            ImageLookup(LookupOutcome.UNREACHABLE, reason="HTTP 500"),
            resolveImageDigest(_REF, opener=opener),
        )

    def test_aNetworkErrorIsUnreachable(self) -> None:
        opener = _RecordingOpener(error=urllib.error.URLError("no route to host"))

        self.assertEqual(
            ImageLookup(LookupOutcome.UNREACHABLE, reason="URLError"),
            resolveImageDigest(_REF, opener=opener),
        )

    def test_aMissingDigestHeaderIsUnreachable(self) -> None:
        opener = _RecordingOpener(headers={"Content-Type": "application/json"})

        self.assertEqual(
            ImageLookup(LookupOutcome.UNREACHABLE, reason="no Docker-Content-Digest header"),
            resolveImageDigest(_REF, opener=opener),
        )

    def test_aHeaderWithoutTheSha256PrefixIsUnreachable(self) -> None:
        opener = _RecordingOpener(headers={"Docker-Content-Digest": "md5:abc"})

        self.assertEqual(
            ImageLookup(LookupOutcome.UNREACHABLE, reason="digest is not sha256"),
            resolveImageDigest(_REF, opener=opener),
        )

    def test_aRefWithoutATagIsUnreachableWithNoRequest(self) -> None:
        opener = _RecordingOpener(error=AssertionError("no request expected"))

        self.assertEqual(
            ImageLookup(LookupOutcome.UNREACHABLE, reason="ref has no tag"),
            resolveImageDigest("registry.example/team/image", opener=opener),
        )
        self.assertEqual([], opener.requests)

    def test_aRefThatCarriesADigestIsFoundWithNoRequest(self) -> None:
        opener = _RecordingOpener(error=AssertionError("no request expected"))
        ref = f"registry.example/team/image@{_DIGEST}"

        self.assertEqual(
            ImageLookup(LookupOutcome.FOUND, _DIGEST), resolveImageDigest(ref, opener=opener)
        )
        self.assertEqual([], opener.requests)


class PinImageRefsTest(unittest.TestCase):
    def test_splitsKeysByOutcomeAndWarnsOnlyForUnreachable(self) -> None:
        refs = {
            "flow_server": "registry.example/sdk/flow-server:1.1.0",
            "flow_db": "registry.example/sdk/postgres:1.1.0",
            "opnet_server": "registry.example/sdk/opnet-server:1.1.0",
        }
        answers = {
            "registry.example/sdk/flow-server:1.1.0": ImageLookup(LookupOutcome.FOUND, _DIGEST),
            "registry.example/sdk/postgres:1.1.0": ImageLookup(LookupOutcome.MISSING),
            "registry.example/sdk/opnet-server:1.1.0": ImageLookup(
                LookupOutcome.UNREACHABLE, reason="HTTP 503"
            ),
        }
        warnings: list[str] = []

        result = pinImageRefs(refs, resolver=answers.__getitem__, warn=warnings.append)

        self.assertEqual(
            PinResult(
                pinned={"flow_server": f"registry.example/sdk/flow-server@{_DIGEST}"},
                missing=(("flow_db", "registry.example/sdk/postgres:1.1.0"),),
                unreachable=(("opnet_server", "registry.example/sdk/opnet-server:1.1.0"),),
            ),
            result,
        )
        self.assertEqual(
            [
                "==> WARNING: could not resolve registry.example/sdk/opnet-server:1.1.0 "
                "to a digest (HTTP 503); opnet_server uses the tag."
            ],
            warnings,
        )

    def test_pinsThroughTheRealLookupWithARecordedResponse(self) -> None:
        opener = _RecordingOpener(headers={"Docker-Content-Digest": _DIGEST})
        warnings: list[str] = []

        result = pinImageRefs(
            {"flow_server": _REF},
            resolver=lambda ref: resolveImageDigest(ref, opener=opener),
            warn=warnings.append,
        )

        self.assertEqual(
            {"flow_server": _REF.rpartition(":")[0] + f"@{_DIGEST}"},
            result.pinned,
        )
        self.assertEqual((), result.missing)
        self.assertEqual((), result.unreachable)
        self.assertEqual([], warnings)


if __name__ == "__main__":
    unittest.main()
