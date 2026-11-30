"""Tests for `RegistryTarget`, `ImageOptions`, the image labels, and the LORe helpers
(lumesof/OPERATOR_IMAGE_BUILD_DESIGN.md sections 5.1-5.4, test 10).

Images are built for real and pushed through `SyncRegistryClient` to a real
`distribution` registry. A `distribution` registry with htpasswd auth for
user `_token` is used in place of LORe. The label parity test runs the Bazel path's own
`extract_ports` and `build_labels` binaries on the same operator source.
"""

from __future__ import annotations

import asyncio
import base64
import functools
import hashlib
import importlib
import json
import logging
import os
import subprocess
import sys
import tempfile
import threading
import unittest
import uuid
import zipfile
from pathlib import Path

import httpx
from python.runfiles import Runfiles

from lumecode.base.python.oci.registry_client import RegistryError, SyncRegistryClient
from lumecode.actgraph.runtime.v1.image_build.base_image import fetchBaseImage
from lumecode.actgraph.runtime.v1.image_build.operator_image_builder import (
    _BaseSource,
    _buildOperatorImage,
    _DependencyOptions,
    _descriptorFromPayload,
    operatorPortsPayload,
)
from lumecode.actgraph.runtime.v1.image_build.registry_target import (
    ImageOptions,
    RegistryTarget,
    ImageReference,
    builderLabels,
    imageLabels,
    loreImage,
    loreTarget,
    parseImageReference,
    PreScatterGatherImageError,
    portsPayloadFromLabels,
)
from lumecode.actgraph.runtime.v1.image_build.tests.registry_fixture import RegistryFixture, pushTestBase
from lumecode.lumesof.lore.v1.core.operator_port_labels import LoreOperatorPort, operatorPortsFromImageLabels

logging.basicConfig(level=logging.INFO)

_SDK_VERSION = "0.0.0-test"
# Basic auth for the registry used in place of LORe: user `_token` (what
# `loreTarget` sends) with password `t`. Made with
# `bcrypt.hashpw(b"t", bcrypt.gensalt(rounds=4))`.
_TOKEN = "t"
_HTPASSWD = "_token:$2b$04$cHhb/0mhm2adq8BkYQ.Ty.DlkuTyM15MKFngISi7qHEeABx7GG8ES\n"
# Nothing listens on port 1: a check or push, if one were reached, would fail to connect.
_UNREACHABLE_URL = "http://127.0.0.1:1"

_OPERATOR_SOURCE = """\
from lumecode.actgraph.runtime.v1.operator.operator import Operator, operator_ports


@operator_ports(
    {
        "ingress": [
            {"name": "numbers", "serialization_format": "PROTO", "type_url": "pkg.Number"},
            {"name": "control", "serialization_format": "PROTO", "type_url": "type.googleapis.com/pkg.Control"},
        ],
        "egress": [
            {"name": "verdict", "serialization_format": "PROTO", "type_url": "pkg.Verdict"},
            {"name": "audit", "serialization_format": "PROTO", "type_url": "pkg.Audit"},
        ],
        "scatter": [
            {
                "name": "fanout",
                "egress": [
                    {"name": "right", "serialization_format": "PROTO", "type_url": "pkg.Right"},
                    {"name": "left", "serialization_format": "PROTO", "type_url": "pkg.Left"},
                ],
            },
        ],
        "gather": [
            {
                "name": "fanin",
                "ingress": [
                    {"name": "right", "serialization_format": "PROTO", "type_url": "pkg.Right"},
                    {"name": "left", "serialization_format": "PROTO", "type_url": "pkg.Left"},
                ],
            },
        ],
        "call": [
            {
                "name": "lookup",
                "request": {"serialization_format": "PROTO", "type_url": "pkg.LookupRequest"},
                "response": {"serialization_format": "PROTO", "type_url": "type.googleapis.com/pkg.LookupResponse"},
                "description": "Looks a number up.",
            },
        ],
        "service": [
            {
                "name": "classify",
                "request": {"serialization_format": "PROTO", "type_url": "pkg.ClassifyRequest"},
                "response": {"serialization_format": "PROTO", "type_url": "pkg.ClassifyResponse"},
            },
        ],
        "kv": ["tallies", "seen"],
    }
)
class EvenOddSorter(Operator):
    @Operator.on_ingress("numbers")
    def handleNumbers(self, *, input_port, message):
        return None

    @Operator.on_ingress("control")
    def handleControl(self, *, input_port, message):
        return None
"""

_LORE_IMAGE_ARGS = {
    "slug": "even-odd-sorter",
    "version": "1.2.3",
    "description": "Sorts numbers.",
    "category": "examples",
    "visibility": "public",
    "changelog": "First release",
}

_PORT_LABELS = {
    "lore.ports.egress": "audit:PROTO:type.googleapis.com/pkg.Audit,verdict:PROTO:type.googleapis.com/pkg.Verdict",
    "lore.ports.ingress": (
        "control:PROTO:type.googleapis.com/pkg.Control,numbers:PROTO:type.googleapis.com/pkg.Number"
    ),
    "lore.ports.scatter": (
        '[{"egress":[{"name":"left","serialization_format":"PROTO",'
        '"type_url":"type.googleapis.com/pkg.Left"},{"name":"right","serialization_format":"PROTO",'
        '"type_url":"type.googleapis.com/pkg.Right"}],"name":"fanout"}]'
    ),
    "lore.ports.scatter_gather_bindings": "[]",
    "lore.ports.gather": (
        '[{"ingress":[{"name":"left","serialization_format":"PROTO",'
        '"type_url":"type.googleapis.com/pkg.Left"},{"name":"right","serialization_format":"PROTO",'
        '"type_url":"type.googleapis.com/pkg.Right"}],"name":"fanin"}]'
    ),
    "lore.ports.call": (
        '[{"description":"Looks a number up.","name":"lookup","request":{"serialization_format":"PROTO","type_url":"type.googleapis.com/pkg.LookupRequest"},'
        '"response":{"serialization_format":"PROTO","type_url":"type.googleapis.com/pkg.LookupResponse"}}]'
    ),
    "lore.ports.service": (
        '[{"name":"classify","request":{"serialization_format":"PROTO","type_url":"type.googleapis.com/pkg.ClassifyRequest"},'
        '"response":{"serialization_format":"PROTO","type_url":"type.googleapis.com/pkg.ClassifyResponse"}}]'
    ),
    "lore.ports.kv": '["seen","tallies"]',
}


def _loreImage(**changes: str) -> ImageOptions:
    return loreImage(**{**_LORE_IMAGE_ARGS, **changes})


def _recordHash(data: bytes) -> str:
    return base64.urlsafe_b64encode(hashlib.sha256(data).digest()).rstrip(b"=").decode()


def _writeWheel(directory: Path, name: str) -> None:
    """Write a pure-Python `<name>-1.0-py3-none-any.whl` holding `<name>/__init__.py`."""
    distInfo = f"{name}-1.0.dist-info"
    files = {
        f"{name}/__init__.py": f"NAME = {name!r}\n".encode(),
        f"{distInfo}/METADATA": f"Metadata-Version: 2.1\nName: {name}\nVersion: 1.0\n".encode(),
        f"{distInfo}/WHEEL": b"Wheel-Version: 1.0\nGenerator: test\nRoot-Is-Purelib: true\nTag: py3-none-any\n",
    }
    record = [f"{path},sha256={_recordHash(data)},{len(data)}" for path, data in files.items()]
    record.append(f"{distInfo}/RECORD,,")
    files[f"{distInfo}/RECORD"] = ("\n".join(record) + "\n").encode()
    with zipfile.ZipFile(directory / f"{name}-1.0-py3-none-any.whl", "w") as wheel:
        for path, data in files.items():
            wheel.writestr(path, data)


def _runBazelTool(envName: str, arguments: list[str]) -> None:
    tool = Runfiles.Create().Rlocation(os.environ[envName])
    completed = subprocess.run([tool, *arguments], capture_output=True, text=True, check=False)
    if completed.returncode != 0:
        raise AssertionError(f"{tool} failed ({completed.returncode}):\n{completed.stdout}\n{completed.stderr}")




class RegistryTargetFieldsTest(unittest.TestCase):
    def test_credentialsComeTogether(self) -> None:
        for username, password in (("user", None), (None, "secret")):
            with self.subTest(username=username, password=password):
                with self.assertRaises(ValueError) as raised:
                    RegistryTarget("https://registry.example", username=username, password=password)
                self.assertIn("together or not at all", str(raised.exception))
        target = RegistryTarget("https://registry.example", username="user", password="secret")
        self.assertNotIn("secret", repr(target))

    def test_urlRules(self) -> None:
        for url in (
            "registry.example/operators",
            "ftp://registry.example",
            "https://",
            "https://user:secret@registry.example",
            "https://registry.example/operators?x=1",
            "https://registry.example/operators?",
            "https://registry.example/operators#top",
        ):
            with self.subTest(url=url):
                with self.assertRaises(ValueError):
                    RegistryTarget(url)
        target = RegistryTarget("https://registry.example:8443/team/operators/")
        self.assertEqual(target._registryBaseUrl(), "https://registry.example:8443")
        self.assertEqual(target._pathPrefix(), "team/operators")
        self.assertEqual(target._pullPrefix(), "registry.example:8443/team/operators")
        self.assertEqual(RegistryTarget("http://127.0.0.1:5000")._pathPrefix(), "")

    def test_pullUrlRules(self) -> None:
        for pullUrl in (
            "",
            "http://host.minikube.internal:5000/operators",
            "user@host.minikube.internal:5000/operators",
            "host.minikube.internal:5000/operators?x=1",
            "host.minikube.internal:5000/operators#top",
            "/operators",
            ":5000/operators",
            "localhost:port/operators",
            "host.minikube.internal:5000/my operators",
            "host.minikube.internal:5000/Operators",
            "host.minikube.internal:5000//x",
            "host with space:1/x",
        ):
            with self.subTest(pullUrl=pullUrl):
                with self.assertRaises(ValueError) as raised:
                    RegistryTarget("http://127.0.0.1:5000", pullUrl=pullUrl)
                self.assertIn("RegistryTarget.pullUrl must be host[:port]", str(raised.exception))
        for pullUrl in ("host.minikube.internal:5000/operators", "registry.example", "[::1]:5000/team/operators"):
            with self.subTest(pullUrl=pullUrl):
                self.assertEqual(RegistryTarget("http://127.0.0.1:5000", pullUrl=pullUrl)._pullPrefix(), pullUrl)

    def test_fieldsAfterUrlAreKeywordOnly(self) -> None:
        with self.assertRaises(TypeError):
            RegistryTarget("http://127.0.0.1:5000", "host.minikube.internal:5000/operators")

    def test_labelsNoneMeansNoLabels(self) -> None:
        self.assertEqual(RegistryTarget("http://127.0.0.1:5000").labels, {})
        self.assertEqual(RegistryTarget("http://127.0.0.1:5000", labels=None).labels, {})
        self.assertEqual(ImageOptions().labels, {})
        self.assertEqual(ImageOptions(labels=None).labels, {})

    def test_labelsMustBeStrings(self) -> None:
        with self.assertRaises(TypeError) as raised:
            RegistryTarget("http://127.0.0.1:5000", labels={"team": 3})
        self.assertIn("RegistryTarget.labels keys and values must be str", str(raised.exception))
        with self.assertRaises(TypeError) as raised:
            ImageOptions(labels={1: "one"})
        self.assertIn("ImageOptions.labels keys and values must be str", str(raised.exception))

    def test_loreTargetSendsTheTokenAsTheTokenUser(self) -> None:
        target = loreTarget("https://lore.example/acme/", "secret-token", "acme")
        self.assertEqual(
            target,
            RegistryTarget(
                url="https://lore.example/acme/operators",
                username="_token",
                password="secret-token",
                labels={"lore.publisher": "acme"},
            ),
        )


class LoreImageTest(unittest.TestCase):
    def test_loreImageRejectsBadSemver(self) -> None:
        # "1٢.0.0" has an Arabic-Indic digit, which `\d` would accept.
        for version in ("1.2", "1.2.3-rc1", "v1.2.3", "01.2.3", "1.2.3.4", "1٢.0.0"):
            with self.subTest(version=version):
                with self.assertRaises(ValueError) as raised:
                    _loreImage(version=version)
                self.assertIn("MAJOR.MINOR.PATCH", str(raised.exception))
        self.assertEqual(_loreImage(version="10.0.1").tag, "10.0.1")

    def test_loreImageRejectsUnknownVisibility(self) -> None:
        with self.assertRaises(ValueError) as raised:
            _loreImage(visibility="unlisted")
        self.assertIn("['public', 'private']", str(raised.exception))


class _OperatorPackageTest(unittest.TestCase):
    """Writes the operator package and a folder of wheels, and imports the operator class."""

    def setUp(self) -> None:
        self._tempDir = tempfile.TemporaryDirectory()
        self.addCleanup(self._tempDir.cleanup)
        self.root = Path(self._tempDir.name)
        self.wheels = self.root / "wheels"
        self.wheels.mkdir()
        _writeWheel(self.wheels, "alphadep")

        package = f"targetpkg_{uuid.uuid4().hex[:8]}"
        packageDir = self.root / "src" / package
        packageDir.mkdir(parents=True)
        (packageDir / "__init__.py").write_text("")
        (packageDir / "requirements.txt").write_text("alphadep\n")
        self.operatorSource = packageDir / "ops.py"
        self.operatorSource.write_text(_OPERATOR_SOURCE)
        savedPath = list(sys.path)
        sys.path.insert(0, str(self.root / "src"))
        importlib.invalidate_caches()
        self.addCleanup(self._restoreImports, savedPath, package)
        self.operatorClass = importlib.import_module(f"{package}.ops").EvenOddSorter

    @staticmethod
    def _restoreImports(savedPath: list[str], package: str) -> None:
        # Only the test package is dropped. Dropping every module imported
        # during the test would also drop httpcore, which httpx imports on first
        # use, and httpx would then no longer map its errors.
        sys.path[:] = savedPath
        for name in [name for name in sys.modules if name == package or name.startswith(f"{package}.")]:
            del sys.modules[name]

    def _startRegistry(self, *, htpasswd: str | None = None) -> RegistryFixture:
        fixture = RegistryFixture(htpasswd=htpasswd)
        self.addCleanup(fixture.stop)
        return fixture

    def _client(self, fixture: RegistryFixture, **credentials: str) -> SyncRegistryClient:
        client = SyncRegistryClient(f"http://{fixture.address}", **credentials)
        self.addCleanup(client.close)
        return client

    def _build(self, baseFixture: RegistryFixture):
        """Return `_buildOperatorImage` on a test base in `baseFixture`, from the local wheels."""
        client = self._client(baseFixture)
        baseDigest = pushTestBase(client)
        image, _ = fetchBaseImage(client, "base", baseDigest)
        return functools.partial(
            _buildOperatorImage,
            requirements="requirements.txt",
            sdkVersion=_SDK_VERSION,
            baseImage=_BaseSource(image=image, client=client, repository="base"),
            dependencyOptions=_DependencyOptions(findLinks=[str(self.wheels)], noIndex=True, pinSdk=False),
        )

    def _loreLabels(self, client: SyncRegistryClient, imageUrl: str, address: str) -> dict[str, str]:
        """Return the `lore.*` labels of the image at `imageUrl`, read through `client`."""
        repository, _, digest = imageUrl.removeprefix(f"{address}/").partition("@")
        manifestBytes, _, manifestDigest = client.fetchManifest(repository=repository, reference=digest)
        self.assertEqual(manifestDigest, digest)
        manifest = json.loads(manifestBytes)
        config = json.loads(client.fetchBlob(repository=repository, digest=manifest["config"]["digest"]))
        return {key: value for key, value in config["config"]["Labels"].items() if key.startswith("lore.")}


class ImageReferenceTest(unittest.TestCase):
    def test_fullReferencesParse(self) -> None:
        digest = f"sha256:{'a' * 64}"
        cases = {
            "host.minikube.internal:5000/operators/even-odd-sorter:sdk-smoke": (
                "host.minikube.internal:5000",
                "operators/even-odd-sorter",
                "sdk-smoke",
            ),
            "registry.example/sorter:1.0.0": ("registry.example", "sorter", "1.0.0"),
            f"127.0.0.1:5000/a/b@{digest}": ("127.0.0.1:5000", "a/b", digest),
            "localhost/sorter:latest": ("localhost", "sorter", "latest"),
        }
        for image, (host, repository, reference) in cases.items():
            with self.subTest(image=image):
                self.assertEqual(parseImageReference(image), ImageReference(host, repository, reference))

    def test_otherReferencesAreRefused(self) -> None:
        for image in (
            "sorter:1.0.0",
            "library/ubuntu:22.04",
            "registry.example/sorter",
            "registry.example/sorter:",
            "registry.example/Sorter:1.0.0",
            "registry.example/sorter:v1/beta",
            f"registry.example/sorter@sha256:{'a' * 63}",
            f"registry.example/sorter@sha512:{'a' * 64}",
            f"registry.example/sorter:1.0.0@sha256:{'a' * 64}",
            "http://registry.example/sorter:1.0.0",
            "",
        ):
            with self.subTest(image=image):
                with self.assertRaises(ValueError) as raised:
                    parseImageReference(image)
                self.assertIn(f"got {image!r}", str(raised.exception))


class LabelsTest(_OperatorPackageTest):
    def test_labelKeyClashFails(self) -> None:
        cases = [
            ({"lore.ports.ingress": "x"}, {}, "both the builder and RegistryTarget.labels"),
            ({}, {"lore.lumeflow.min_version": "1.0.0"}, "both the builder and ImageOptions.labels"),
            ({"team": "a"}, {"team": "b"}, "both RegistryTarget.labels and ImageOptions.labels"),
        ]
        for targetLabels, imageLabelsGiven, sources in cases:
            with self.subTest(sources=sources):
                built: list[type] = []
                with self.assertRaises(ValueError) as raised:
                    _buildOperatorImage(
                        self.operatorClass,
                        requirements="requirements.txt",
                        target=RegistryTarget(_UNREACHABLE_URL, labels=targetLabels),
                        image=ImageOptions(labels=imageLabelsGiven),
                        sdkVersion=_SDK_VERSION,
                        afterBuild=built.append,
                    )
                self.assertIn(sources, str(raised.exception))
                self.assertIn(repr(next(iter({**targetLabels, **imageLabelsGiven}))), str(raised.exception))
                self.assertEqual(built, [])

    def test_sdkLabelsParseWithLoresParser(self) -> None:
        payload = operatorPortsPayload(self.operatorClass)
        labels = builderLabels(portsPayload=payload, sdkVersion=_SDK_VERSION)

        parsed = operatorPortsFromImageLabels(labels)

        expected = [
            LoreOperatorPort(port_name=entry["name"], direction=direction.upper(), message_type=entry["type_url"])
            for direction in ("ingress", "egress")
            for entry in payload[direction]
        ]
        self.assertEqual(sorted(parsed, key=repr), sorted(expected, key=repr))
        self.assertEqual(len(parsed), 4)

    def test_portLabelsReadBackToThePayload(self) -> None:
        payload = operatorPortsPayload(self.operatorClass)
        payload["scatter_gather_bindings"] = []
        # The labels keep entries sorted by name, so sort the payload first.
        for key in ("ingress", "egress", "scatter", "gather", "call", "service"):
            payload[key] = sorted(payload[key], key=lambda entry: entry["name"])
        for entry in payload["scatter"]:
            entry["egress"] = sorted(entry["egress"], key=lambda subport: subport["name"])
        for entry in payload["gather"]:
            entry["ingress"] = sorted(entry["ingress"], key=lambda subport: subport["name"])
        self.assertTrue(all(payload[key] for key in ("ingress", "egress", "scatter", "gather", "call", "service")))

        labels = builderLabels(portsPayload=payload, sdkVersion=_SDK_VERSION)

        self.assertEqual(portsPayloadFromLabels(labels), payload)
        # A published image's call and service ports reach the descriptor the graph wires.
        descriptor = _descriptorFromPayload(portsPayloadFromLabels(labels), f"registry.example.com/op@sha256:{'0' * 64}")
        self.assertEqual(
            descriptor.callPorts,
            (
                {
                    "name": "lookup",
                    "request": {"serialization_format": "PROTO", "type_url": "type.googleapis.com/pkg.LookupRequest"},
                    "response": {"serialization_format": "PROTO", "type_url": "type.googleapis.com/pkg.LookupResponse"},
                    "description": "Looks a number up.",
                },
            ),
        )
        self.assertNotIn("description", descriptor.servicePorts[0])
        self.assertEqual([port["name"] for port in descriptor.servicePorts], ["classify"])
        # Dataflow model §6.1: the declared KV stores reach the descriptor too.
        self.assertEqual(labels["lore.ports.kv"], '["seen","tallies"]')
        self.assertEqual(descriptor.kvStores, ("seen", "tallies"))
        # The reader accepts a bindings label so the label format round trips. No builder
        # writes bindings today (bazel/lore/extract_ports.py never writes them).
        labels["lore.ports.scatter_gather_bindings"] = '[{"scatter_port":"fanout","gather_port":"fanin"}]'
        self.assertEqual(
            portsPayloadFromLabels(labels)["scatter_gather_bindings"], [{"scatter_port": "fanout", "gather_port": "fanin"}]
        )

    def test_labelsWithoutIngressOrEgressAreRefused(self) -> None:
        labels = builderLabels(portsPayload=operatorPortsPayload(self.operatorClass), sdkVersion=_SDK_VERSION)
        del labels["lore.ports.ingress"]
        del labels["lore.ports.egress"]
        with self.assertRaises(ValueError) as raised:
            portsPayloadFromLabels(labels)
        self.assertEqual(str(raised.exception), "the labels have neither lore.ports.ingress nor lore.ports.egress")
        # An operator with only ingress ports has an empty egress label.
        self.assertEqual(portsPayloadFromLabels({"lore.ports.ingress": "", "lore.ports.egress": ""})["egress"], [])

    def test_labelsFromBeforeScatterGatherAskForARebuild(self) -> None:
        image = "registry.example.com/operators/fanout:1.0.0"
        for oldLabel in ("lore.ports.map", "lore.ports.reduce"):
            with self.subTest(label=oldLabel):
                # An image built before the rename: its labels name the old sections,
                # next to the ingress and egress labels every image carries.
                labels = builderLabels(portsPayload=operatorPortsPayload(self.operatorClass), sdkVersion=_SDK_VERSION)
                del labels["lore.ports.scatter"]
                del labels["lore.ports.gather"]
                labels[oldLabel] = "[]"
                with self.assertRaises(PreScatterGatherImageError) as raised:
                    portsPayloadFromLabels(labels, image=image)
                self.assertEqual(str(raised.exception), f"image {image} was built before scatter/gather; rebuild it")
                self.assertIsInstance(raised.exception, ValueError)

    def test_portNamesLoreCannotParseAreRefused(self) -> None:
        for direction in ("ingress", "egress"):
            for badName in ("num:bers", "num,bers", " numbers", "numbers "):
                with self.subTest(direction=direction, name=badName):
                    payload = operatorPortsPayload(self.operatorClass)
                    payload[direction][0] = {**payload[direction][0], "name": badName}
                    with self.assertRaises(ValueError) as raised:
                        builderLabels(portsPayload=payload, sdkVersion=_SDK_VERSION)
                    self.assertIn(f"{direction} port {badName!r}", str(raised.exception))

    def test_portLabelsMatchTheBazelPath(self) -> None:
        portsJson = self.root / "ports.json"
        labelsTxt = self.root / "labels.txt"
        _runBazelTool(
            "EXTRACT_PORTS_BINARY",
            ["--source", str(self.operatorSource), "--class", "EvenOddSorter", "--output", str(portsJson)],
        )
        _runBazelTool(
            "BUILD_LABELS_BINARY",
            [
                "--ports-json", str(portsJson),
                "--output", str(labelsTxt),
                "--publisher", "acme",
                "--slug", _LORE_IMAGE_ARGS["slug"],
                "--description", _LORE_IMAGE_ARGS["description"],
                "--version", _LORE_IMAGE_ARGS["version"],
                "--category", _LORE_IMAGE_ARGS["category"],
                "--visibility", _LORE_IMAGE_ARGS["visibility"],
                "--lumeflow-min-version", _SDK_VERSION,
                "--changelog", _LORE_IMAGE_ARGS["changelog"],
            ],
        )
        bazelLabels = dict(line.split("=", 1) for line in labelsTxt.read_text().splitlines())
        sdkLabels = imageLabels(
            portsPayload=operatorPortsPayload(self.operatorClass),
            sdkVersion=_SDK_VERSION,
            target=loreTarget(_UNREACHABLE_URL, "t", "acme"),
            image=_loreImage(),
        )
        self.assertIn("lore.ports.scatter", bazelLabels)
        self.assertNotEqual(bazelLabels["lore.ports.gather"], "[]")
        self.assertEqual(bazelLabels["lore.ports.call"], _PORT_LABELS["lore.ports.call"])
        self.assertEqual(bazelLabels["lore.ports.service"], _PORT_LABELS["lore.ports.service"])
        self.assertEqual(bazelLabels["lore.ports.kv"], _PORT_LABELS["lore.ports.kv"])
        self.assertEqual(sdkLabels, bazelLabels)


class PushTest(_OperatorPackageTest):
    def test_loreHelpersStampEveryLoreLabel(self) -> None:
        baseFixture = self._startRegistry()
        loreFixture = self._startRegistry(htpasswd=_HTPASSWD)
        target = loreTarget(f"http://{loreFixture.address}/acme", _TOKEN, "acme")

        imageUrl = self._build(baseFixture)(self.operatorClass, target=target, image=_loreImage())

        repository = "acme/operators/even-odd-sorter"
        self.assertTrue(imageUrl.startswith(f"{loreFixture.address}/{repository}@sha256:"), imageUrl)
        client = self._client(loreFixture, username="_token", password=_TOKEN)
        self.assertEqual(
            self._loreLabels(client, imageUrl, loreFixture.address),
            {
                "lore.category": "examples",
                "lore.changelog": "First release",
                "lore.description": "Sorts numbers.",
                "lore.lumeflow.min_version": "0.0.0-test",
                **_PORT_LABELS,
                "lore.publisher": "acme",
                "lore.slug": "even-odd-sorter",
                "lore.version": "1.2.3",
                "lore.visibility": "public",
            },
        )
        # The manifest is also at the version tag, as the Bazel path publishes it.
        _, _, taggedDigest = client.fetchManifest(repository=repository, reference="1.2.3")
        self.assertEqual(taggedDigest, imageUrl.rpartition("@")[2])
        # The registry refuses a read without the token.
        with self.assertRaises(RegistryError) as refused:
            self._client(loreFixture).fetchManifest(repository=repository, reference="1.2.3")
        self.assertEqual(refused.exception.status, 401)

    def test_plainTargetCarriesThePortAndVersionLabelsOnly(self) -> None:
        fixture = self._startRegistry()
        target = RegistryTarget(f"http://{fixture.address}/operators")

        imageUrl = self._build(fixture)(self.operatorClass, target=target, image=None)

        # The repository is the URL path and the kebab-case class name; the
        # pull address is the URL without its scheme.
        self.assertTrue(imageUrl.startswith(f"{fixture.address}/operators/even-odd-sorter@sha256:"), imageUrl)
        self.assertEqual(
            self._loreLabels(self._client(fixture), imageUrl, fixture.address),
            {"lore.lumeflow.min_version": "0.0.0-test", **_PORT_LABELS},
        )

    def test_imageNameAndPullUrl(self) -> None:
        fixture = self._startRegistry()
        target = RegistryTarget(
            f"http://{fixture.address}/team/operators", pullUrl="host.minikube.internal:5000/operators/"
        )

        imageUrl = self._build(fixture)(self.operatorClass, target=target, image=ImageOptions(name="sorter"))

        self.assertTrue(imageUrl.startswith("host.minikube.internal:5000/operators/sorter@sha256:"), imageUrl)
        digest = imageUrl.rpartition("@")[2]
        _, _, pushedDigest = self._client(fixture).fetchManifest(repository="team/operators/sorter", reference=digest)
        self.assertEqual(pushedDigest, digest)

    def test_checkBeforeBuildFails(self) -> None:
        baseFixture = self._startRegistry()
        loreFixture = self._startRegistry(htpasswd=_HTPASSWD)
        target = loreTarget(f"http://{loreFixture.address}/acme", "wrong", "acme")
        built: list[type] = []

        with self.assertRaises(RegistryError) as raised:
            self._build(baseFixture)(self.operatorClass, target=target, image=_loreImage(), afterBuild=built.append)

        self.assertIn("the registry refused the credentials", str(raised.exception))
        self.assertIn(f"GET http://{loreFixture.address}/v2/", str(raised.exception))
        self.assertEqual(raised.exception.status, 401)
        self.assertEqual(built, [])

    def test_pushFromInsideARunningLoop(self) -> None:
        """A caller inside a running event loop, such as a notebook, can still push."""
        fixture = self._startRegistry()
        build = self._build(fixture)
        target = RegistryTarget(f"http://{fixture.address}/operators")

        async def main() -> str:
            return build(self.operatorClass, target=target, image=None)

        imageUrl = asyncio.run(main())

        self.assertTrue(imageUrl.startswith(f"{fixture.address}/operators/even-odd-sorter@sha256:"), imageUrl)

    def test_clientIsClosedAfterAFailedPush(self) -> None:
        fixture = self._startRegistry()
        build = self._build(fixture)
        target = RegistryTarget(f"http://{fixture.address}/operators")
        threadsBefore = threading.active_count()

        # The registry stops after the image is built and before the push.
        # The first push request, the probe of the first blob, cannot connect.
        # That error is the one raised, not one from closing the client.
        with self.assertRaises(RegistryError) as raised:
            build(self.operatorClass, target=target, image=None, afterBuild=lambda operatorClass: fixture.stop())

        self.assertEqual(raised.exception.stage, "probe_blob")
        self.assertIsInstance(raised.exception.__cause__, httpx.ConnectError)
        self.assertEqual(threading.active_count(), threadsBefore)


if __name__ == "__main__":
    unittest.main()
