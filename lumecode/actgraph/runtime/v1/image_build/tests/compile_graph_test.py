"""Tests for `compileGraph`, `buildOperatorImage` and `Graph.createOperatorFromImage`
(lumesof/OPERATOR_IMAGE_BUILD_DESIGN.md sections 4.1-4.5, tests 8, 9, 16, 17, 18 and 19).

The images are built for real and pushed through a `RegistryTarget` to a real
`distribution` registry.
The dependency layer resolves against a local folder of small wheels written
here, with no package index, so no network is used. The operators' package
holds the requirements files `alpha.txt` (alphadep), `beta.txt` (betadep) and
`both.txt` (both). The base image is a small test image pushed to the same
registry. Image nodes are read from the registry the earlier build pushed to,
by the same `compileGraph` code a user runs.
"""

from __future__ import annotations

import base64
import gzip
import hashlib
import importlib
import io
import json
import logging
import os
import sys
import tarfile
import tempfile
import types
import unittest
import urllib.request
import uuid
import zipfile
from pathlib import Path

from lumecode.base.python.oci.registry_client import RegistryError, SyncRegistryClient
from lumecode.actgraph.runtime.v1.flow_server import dag_pb2
from lumecode.actgraph.runtime.v1.graph.graph import (
    Graph,
    GraphNotCompiledError,
    graph_type,
    materialize,
)
from lumecode.actgraph.runtime.v1.image_build.base_image import fetchBaseImage
from lumecode.actgraph.runtime.v1.image_build.oci_image_writer import MANIFEST_MEDIA_TYPE, canonicalJson
from lumecode.actgraph.runtime.v1.image_build.operator_image_builder import (
    SdkVersionError,
    compileGraph,
    _BaseSource,
    _buildOperatorImage,
    _compileGraph,
    _DependencyOptions,
    kebabCase,
    operatorImageDescriptorFor,
)
from lumecode.actgraph.runtime.v1.image_build.operator_image_spec import operatorEntrypoint
from lumecode.actgraph.runtime.v1.image_build.registry_target import ImageOptions, RegistryTarget
from lumecode.actgraph.runtime.v1.image_build.source_capture import SourceCaptureError
from lumecode.actgraph.runtime.v1.image_build.tests.registry_fixture import RegistryFixture, pushTestBase
from lumecode.actgraph.runtime.v1.operator.operator import Operator, operator_ports
from lumecode.actgraph.runtime.v1.operator.operator_image_descriptor import (
    OperatorImageDescriptor,
    OperatorPortDescriptor,
)

logging.basicConfig(level=logging.INFO)

_PAYLOAD = "lumecode.test.Payload"
_CANONICAL_PAYLOAD = f"type.googleapis.com/{_PAYLOAD}"
_SINK_IMAGE = f"registry.example/sink@sha256:{'a' * 64}"
_SDK_VERSION = "0.0.0-test"
_IDENTITY = "service:scatterer@3f2504e0-4f89-11d3-9a0c-0305e82c3301-workloads.lumesof.dev"

_OPERATORS_SOURCE = f"""\
from lumecode.actgraph.runtime.v1.operator.operator import Operator, operator_ports


def _port(name):
    return {{"name": name, "serialization_format": "PROTO", "type_url": "{_PAYLOAD}"}}


@operator_ports({{"ingress": [_port("input")], "egress": [_port("even_out"), _port("odd_out")]}})
class EvenOddSorter(Operator):
    @Operator.on_ingress("input")
    def handle(self, *, input_port, message):
        return None


@operator_ports({{"ingress": [_port("even_in"), _port("odd_in")], "egress": [_port("output")]}})
class ParityVerifier(Operator):
    @Operator.on_ingress("even_in")
    def handleEven(self, *, input_port, message):
        return None

    @Operator.on_ingress("odd_in")
    def handleOdd(self, *, input_port, message):
        return None


@operator_ports({{"ingress": [_port("input")], "egress": []}})
class Spare(Operator):
    @Operator.on_ingress("input")
    def handle(self, *, input_port, message):
        return None


@operator_ports(
    {{
        "ingress": [_port("input")],
        "egress": [],
        "scatter": [{{"name": "fanout", "egress": [_port("right"), _port("left")]}}],
    }}
)
class Scatterer(Operator):
    @Operator.on_ingress("input")
    def handle(self, *, input_port, message):
        return None


@operator_ports({{"ingress": [_port("bridge_in")], "egress": [_port("bridge_out")]}})
class Bridge(Operator):
    @Operator.on_ingress("bridge_in")
    def handle(self, *, input_port, message):
        return None


@operator_ports(
    {{
        "ingress": [],
        "egress": [_port("output")],
        "gather": [{{"name": "fanin", "ingress": [_port("left"), _port("right")]}}],
    }}
)
class Gatherer(Operator):
    @Operator.on_gather("fanin")
    async def handleGather(self, *, input_port, message):
        return None
"""


def _testPort(name: str) -> dict[str, str]:
    return {"name": name, "serialization_format": "PROTO", "type_url": _PAYLOAD}


# Defined in the test's `__main__`, so its source cannot be captured. Its ports
# are `ParityVerifier`'s, so it can take that node's place.
@operator_ports({"ingress": [_testPort("even_in"), _testPort("odd_in")], "egress": [_testPort("output")]})
class MainModuleOperator(Operator):
    @Operator.on_ingress("even_in")
    def handleEven(self, *, input_port, message):
        return None

    @Operator.on_ingress("odd_in")
    def handleOdd(self, *, input_port, message):
        return None


@operator_ports({"ingress": [], "egress": []})
class _Sorter(Operator):
    pass


def _recordHash(data: bytes) -> str:
    return base64.urlsafe_b64encode(hashlib.sha256(data).digest()).rstrip(b"=").decode()


def _writeWheel(directory: Path, name: str, version: str = "1.0") -> None:
    """Write a pure-Python `<name>-<version>-py3-none-any.whl` holding `<name>/__init__.py`."""
    distInfo = f"{name}-{version}.dist-info"
    files = {
        f"{name}/__init__.py": f"NAME = {name!r}\n".encode(),
        f"{distInfo}/METADATA": f"Metadata-Version: 2.1\nName: {name}\nVersion: {version}\n".encode(),
        f"{distInfo}/WHEEL": b"Wheel-Version: 1.0\nGenerator: test\nRoot-Is-Purelib: true\nTag: py3-none-any\n",
    }
    record = [f"{path},sha256={_recordHash(data)},{len(data)}" for path, data in files.items()]
    record.append(f"{distInfo}/RECORD,,")
    files[f"{distInfo}/RECORD"] = ("\n".join(record) + "\n").encode()
    with zipfile.ZipFile(directory / f"{name}-{version}-py3-none-any.whl", "w") as wheel:
        for path, data in files.items():
            wheel.writestr(path, data)


def _sinkDescriptor() -> OperatorImageDescriptor:
    return OperatorImageDescriptor(
        imageUrl=_SINK_IMAGE,
        ports=(
            OperatorPortDescriptor(name="input", direction="ingress", serializationFormat="PROTO", typeUrl=_PAYLOAD),
            OperatorPortDescriptor(name="done", direction="egress", serializationFormat="PROTO", typeUrl=_PAYLOAD),
        ),
    )


@graph_type("sync")
class _MixedGraph(Graph):
    """Two class nodes (two classes) feeding one descriptor node."""

    def __init__(
        self, *, sorterClass: type, verifierClass: type, verifierRequirements: str | None = "beta.txt"
    ) -> None:
        self._sorterClass = sorterClass
        self._verifierClass = verifierClass
        self._verifierRequirements = verifierRequirements

    @materialize
    def buildDag(self) -> dag_pb2.Dag:
        self.setDagName("compile-graph-test")
        self.createOperatorFromClass("sorter", self._sorterClass, requirements="alpha.txt")
        self.createOperatorFromClass("verifier", self._verifierClass, requirements=self._verifierRequirements)
        self.createOperatorFromImageDescriptor(name="sink", descriptor=_sinkDescriptor())
        self.setIngress(to={"operator_name": "sorter", "port_name": "input"}, linkName="ingress")
        self.connect(
            from_={"operator_name": "sorter", "port_name": "even_out"},
            to={"operator_name": "verifier", "port_name": "even_in"},
        )
        self.connect(
            from_={"operator_name": "sorter", "port_name": "odd_out"},
            to={"operator_name": "verifier", "port_name": "odd_in"},
        )
        self.connect(
            from_={"operator_name": "verifier", "port_name": "output"},
            to={"operator_name": "sink", "port_name": "input"},
        )
        self.setEgress(from_={"operator_name": "sink", "port_name": "done"}, linkName="egress")
        return self.createDag()


@graph_type("sync")
class _ScatterGatherGraph(Graph):
    """A scatterer, two bridges of one class, and a gatherer.

    With `descriptors`, every operator is created from the descriptor given
    for its node name; without, from its class.
    """

    def __init__(self, *, classes: dict[str, type], descriptors: dict[str, OperatorImageDescriptor] | None) -> None:
        self._classes = classes
        self._descriptors = descriptors

    def _create(self, name: str, className: str, requirements: str, **options) -> None:
        if self._descriptors is None:
            self.createOperatorFromClass(name, self._classes[className], requirements=requirements, **options)
        else:
            self.createOperatorFromImageDescriptor(name=name, descriptor=self._descriptors[name], **options)

    @materialize
    def buildDag(self) -> dag_pb2.Dag:
        self.setDagName("compile-scatter-gather-test")
        self._create("scatterer", "Scatterer", "alpha.txt", init_args={"threshold": "0"}, workload_identity=_IDENTITY)
        self._create("left_bridge", "Bridge", "both.txt")
        self._create("right_bridge", "Bridge", "./both.txt")
        self._create("gatherer", "Gatherer", "beta.txt")
        self.defineScatterGather(
            scatterPort={"operator_name": "scatterer", "port_name": "fanout"},
            gatherPort={"operator_name": "gatherer", "port_name": "fanin"},
            scattererGroupName="scatterer-group",
            gathererGroupName="gatherer-group",
            gathererRootLinkName="gatherer-root",
        )
        self.setIngress(to={"operator_name": "scatterer", "port_name": "input"}, linkName="ingress")
        for side in ("left", "right"):
            self.connect(
                from_={"operator_name": "scatterer", "port_name": f"fanout/{side}"},
                to={"operator_name": f"{side}_bridge", "port_name": "bridge_in"},
                linkName=f"scatter-{side}",
            )
            self.connect(
                from_={"operator_name": f"{side}_bridge", "port_name": "bridge_out"},
                to={"operator_name": "gatherer", "port_name": f"fanin/{side}"},
            )
        self.setEgress(from_={"operator_name": "gatherer", "port_name": "output"}, linkName="egress")
        return self.createDag()


@graph_type("sync")
class _DescriptorOnlyGraph(Graph):
    @materialize
    def buildDag(self) -> dag_pb2.Dag:
        self.createOperatorFromImageDescriptor(name="sink", descriptor=_sinkDescriptor())
        self.setIngress(to={"operator_name": "sink", "port_name": "input"}, linkName="ingress")
        self.setEgress(from_={"operator_name": "sink", "port_name": "done"}, linkName="egress")
        return self.createDag()


@graph_type("sync")
class _SameClassTwiceGraph(Graph):
    def __init__(self, *, sorterClass: type, requirements: tuple[object, object]) -> None:
        self._sorterClass = sorterClass
        self._requirements = requirements

    @materialize
    def buildDag(self) -> dag_pb2.Dag:
        self.createOperatorFromClass("first", self._sorterClass, requirements=self._requirements[0])
        self.createOperatorFromClass("second", self._sorterClass, requirements=self._requirements[1])
        return self.createDag()


# Nothing listens on port 1: a check or push, if one were reached, would fail to connect.
_UNREACHABLE_TARGET = RegistryTarget("http://127.0.0.1:1/operators")
# The access log's user agent of `SyncRegistryClient` requests (httpx's default).
_CLIENT_AGENT = '"python-httpx/'


@graph_type("sync")
class _SameClassTwiceImageGraph(Graph):
    def __init__(self, *, sorterClass: type, images: tuple[object, object]) -> None:
        self._sorterClass = sorterClass
        self._images = images

    @materialize
    def buildDag(self) -> dag_pb2.Dag:
        self.createOperatorFromClass("first", self._sorterClass, requirements="alpha.txt", image=self._images[0])
        self.createOperatorFromClass("second", self._sorterClass, requirements="alpha.txt", image=self._images[1])
        return self.createDag()


@graph_type("sync")
class _TwoClassesOneImageGraph(Graph):
    """Two classes, each with the same `ImageOptions`."""

    def __init__(self, *, sorterClass: type, verifierClass: type, image: ImageOptions) -> None:
        self._sorterClass = sorterClass
        self._verifierClass = verifierClass
        self._image = image

    @materialize
    def buildDag(self) -> dag_pb2.Dag:
        self.createOperatorFromClass("sorter", self._sorterClass, requirements="alpha.txt", image=self._image)
        self.createOperatorFromClass("verifier", self._verifierClass, requirements="alpha.txt", image=self._image)
        return self.createDag()


@graph_type("sync")
class _PublishedSorterGraph(Graph):
    """The sorter from a published image, twice, and the verifier from its class (or none)."""

    def __init__(self, *, sorterImage: str, registry: RegistryTarget | None, verifierClass: type | None) -> None:
        self._sorterImage = sorterImage
        self._registry = registry
        self._verifierClass = verifierClass

    @materialize
    def buildDag(self) -> dag_pb2.Dag:
        self.setDagName("published-image-test")
        self.createOperatorFromImage("sorter", self._sorterImage, registry=self._registry, init_args={"threshold": "0"})
        self.createOperatorFromImage("spare_sorter", self._sorterImage, registry=self._registry)
        self.setIngress(to={"operator_name": "sorter", "port_name": "input"}, linkName="ingress")
        if self._verifierClass is None:
            return self.createDag()
        self.createOperatorFromClass("verifier", self._verifierClass, requirements="beta.txt")
        self.connect(
            from_={"operator_name": "sorter", "port_name": "even_out"},
            to={"operator_name": "verifier", "port_name": "even_in"},
        )
        self.connect(
            from_={"operator_name": "sorter", "port_name": "odd_out"},
            to={"operator_name": "verifier", "port_name": "odd_in"},
        )
        self.setEgress(from_={"operator_name": "verifier", "port_name": "output"}, linkName="egress")
        return self.createDag()


_OCI_INDEX_MEDIA_TYPE = "application/vnd.oci.image.index.v1+json"
# Pods pull from here in the smoke run; the fixture is reached only through the target's url.
_POD_PULL_URL = "host.minikube.internal:5000/operators"
# Basic auth for user `_token` with password `t`, made with
# `bcrypt.hashpw(b"t", bcrypt.gensalt(rounds=4))`.
_HTPASSWD = "_token:$2b$04$cHhb/0mhm2adq8BkYQ.Ty.DlkuTyM15MKFngISi7qHEeABx7GG8ES\n"


def _sortedPorts(descriptor: OperatorImageDescriptor) -> list[OperatorPortDescriptor]:
    return sorted(descriptor.ports, key=lambda port: (port.direction, port.name))


def _fixtureTarget(fixture: RegistryFixture) -> RegistryTarget:
    """Push to `operators/` in the fixture; Pods would pull from the same address."""
    return RegistryTarget(f"http://{fixture.address}/operators")


def _layerPaths(blob: bytes) -> set[str]:
    """Return the entry names of a gzip-compressed layer tar."""
    with tarfile.open(fileobj=io.BytesIO(gzip.decompress(blob)), mode="r:") as tar:
        return set(tar.getnames())


def _catalog(fixture: RegistryFixture) -> list[str]:
    with urllib.request.urlopen(f"http://{fixture.address}/v2/_catalog", timeout=10) as response:
        return json.loads(response.read())["repositories"]


class _CompileTestBase(unittest.TestCase):
    """Writes the operator package and a folder of wheels, and imports the operator classes."""

    def setUp(self) -> None:
        self._tempDir = tempfile.TemporaryDirectory()
        self.addCleanup(self._tempDir.cleanup)
        root = Path(self._tempDir.name)
        self.wheels = root / "wheels"
        self.wheels.mkdir()
        _writeWheel(self.wheels, "alphadep")
        _writeWheel(self.wheels, "betadep")

        # A fresh package name, so the captured code layer holds only this package.
        package = f"compilepkg_{uuid.uuid4().hex[:8]}"
        (root / "src" / package).mkdir(parents=True)
        (root / "src" / package / "__init__.py").write_text("")
        (root / "src" / package / "ops.py").write_text(_OPERATORS_SOURCE)
        self.packageDir = root / "src" / package
        (self.packageDir / "alpha.txt").write_text("alphadep\n")
        (self.packageDir / "beta.txt").write_text("betadep\n")
        (self.packageDir / "both.txt").write_text("alphadep\nbetadep\n")
        savedPath = list(sys.path)
        savedModules = set(sys.modules)
        sys.path.insert(0, str(root / "src"))
        importlib.invalidate_caches()
        self.addCleanup(self._restoreImports, savedPath, savedModules)
        self.module = importlib.import_module(f"{package}.ops")
        self.sorterClass = self.module.EvenOddSorter
        self.verifierClass = self.module.ParityVerifier

    @staticmethod
    def _restoreImports(savedPath: list[str], savedModules: set[str]) -> None:
        sys.path[:] = savedPath
        for name in set(sys.modules) - savedModules:
            del sys.modules[name]

    def _startRegistry(self) -> RegistryFixture:
        fixture = RegistryFixture()
        self.addCleanup(fixture.stop)
        return fixture

    def _client(self, fixture: RegistryFixture) -> SyncRegistryClient:
        client = SyncRegistryClient(f"http://{fixture.address}")
        self.addCleanup(client.close)
        return client

    def _testOptions(self, fixture: RegistryFixture) -> dict:
        """Options for a build on the fixture base, from the local wheels, without the SDK pin."""
        baseDigest = pushTestBase(fixture.client())
        client = self._client(fixture)
        image, _ = fetchBaseImage(client, "base", baseDigest)
        return {
            "sdkVersion": _SDK_VERSION,
            "baseImage": _BaseSource(image=image, client=client, repository="base"),
            "dependencyOptions": _DependencyOptions(findLinks=[str(self.wheels)], noIndex=True, pinSdk=False),
        }

    def _fetchImage(self, fixture: RegistryFixture, url: str) -> tuple[str, dict, dict]:
        """Return the repository, manifest and config of the image at `url` in the fixture."""
        repositoryAndDigest = url.removeprefix(f"{fixture.address}/")
        self.assertNotEqual(repositoryAndDigest, url, url)
        repository, _, digest = repositoryAndDigest.partition("@")
        client = self._client(fixture)
        manifestBytes, _, manifestDigest = client.fetchManifest(repository=repository, reference=digest)
        self.assertEqual(manifestDigest, digest)
        manifest = json.loads(manifestBytes)
        config = json.loads(client.fetchBlob(repository=repository, digest=manifest["config"]["digest"]))
        return repository, manifest, config


class CompileGraphTest(_CompileTestBase):
    def test_compiledGraphCarriesPushedImagesAndLeavesDescriptorNodes(self) -> None:
        fixture = self._startRegistry()
        graph = _MixedGraph(sorterClass=self.sorterClass, verifierClass=self.verifierClass)
        with self.assertRaises(GraphNotCompiledError) as raised:
            graph.materializeDag()
        self.assertEqual(
            str(raised.exception),
            "operator sorter names class EvenOddSorter; call compileGraph(graph, target=...) first",
        )

        compiled = _compileGraph(graph, target=_fixtureTarget(fixture), **self._testOptions(fixture))
        # The placeholder DAG of the discovery pass is gone: the compiled graph
        # holds no operators until it is materialized.
        unmaterialized = compiled.createDag()
        self.assertEqual(len(unmaterialized.operators), 0)
        self.assertNotIn("unbuilt.invalid", str(unmaterialized))

        dag = compiled.materializeDag()
        urls = {operator.name: operator.image_url for operator in dag.operators}
        self.assertEqual(set(urls), {"sorter", "verifier", "sink"})
        for url in urls.values():
            OperatorImageDescriptor(imageUrl=url)
        self.assertEqual(urls["sink"], _SINK_IMAGE)

        client = self._client(fixture)
        for name, operatorClass, dependency in [
            ("sorter", self.sorterClass, "alphadep"),
            ("verifier", self.verifierClass, "betadep"),
        ]:
            repository, manifest, config = self._fetchImage(fixture, urls[name])
            self.assertEqual(repository, f"operators/{kebabCase(operatorClass.__name__)}")
            # The base layer, the dependency layer and the code layer.
            self.assertEqual(len(manifest["layers"]), 3)
            self.assertEqual(
                config["config"]["Entrypoint"],
                operatorEntrypoint(operatorClass.__module__, operatorClass.__name__),
            )
            dependencyLayer = client.fetchBlob(repository=repository, digest=manifest["layers"][1]["digest"])
            self.assertIn(f"app/site-packages/{dependency}/__init__.py", _layerPaths(dependencyLayer))

        # The DAG is rebuilt on every materialize; the images stay.
        self.assertEqual({op.name: op.image_url for op in compiled.materializeDag().operators}, urls)
        # The input graph is not changed.
        with self.assertRaises(GraphNotCompiledError):
            graph.materializeDag()

        # A class the compile did not see gets its own message.
        compiled._verifierClass = self.module.Spare
        with self.assertRaises(GraphNotCompiledError) as raised:
            compiled.materializeDag()
        self.assertEqual(
            str(raised.exception),
            "class Spare was not seen when the graph was compiled; compile again after changing the graph",
        )

    def test_scatterGatherClassNodesCompileToTheHandWrittenDag(self) -> None:
        # Test 19a: a graph whose operators are all built from source.
        fixture = self._startRegistry()
        classes = {name: getattr(self.module, name) for name in ("Scatterer", "Bridge", "Gatherer")}

        compiled = _compileGraph(
            _ScatterGatherGraph(classes=classes, descriptors=None),
            target=_fixtureTarget(fixture),
            **self._testOptions(fixture),
        )
        compiledDag = compiled.materializeDag()
        urls = {operator.name: operator.image_url for operator in compiledDag.operators}
        # One class, one image: both bridges got the same build.
        self.assertEqual(urls["left_bridge"], urls["right_bridge"])
        self.assertEqual(len(set(urls.values())), 3)
        bridgeRepository, bridgeManifest, _ = self._fetchImage(fixture, urls["left_bridge"])
        bridgeDependencies = _layerPaths(
            self._client(fixture).fetchBlob(repository=bridgeRepository, digest=bridgeManifest["layers"][1]["digest"])
        )
        for dependency in ("alphadep", "betadep"):
            self.assertIn(f"app/site-packages/{dependency}/__init__.py", bridgeDependencies)

        def port(name: str, direction: str) -> OperatorPortDescriptor:
            return OperatorPortDescriptor(
                name=name, direction=direction, serializationFormat="PROTO", typeUrl=_CANONICAL_PAYLOAD
            )

        def subports(*names: str) -> list[dict[str, str]]:
            return [
                {"name": name, "serialization_format": "PROTO", "type_url": _CANONICAL_PAYLOAD} for name in names
            ]

        handWritten = {
            "scatterer": OperatorImageDescriptor(
                imageUrl=urls["scatterer"],
                ports=(port("input", "ingress"),),
                scatterPorts=({"name": "fanout", "egress": subports("left", "right")},),
            ),
            "left_bridge": OperatorImageDescriptor(
                imageUrl=urls["left_bridge"], ports=(port("bridge_in", "ingress"), port("bridge_out", "egress"))
            ),
            "right_bridge": OperatorImageDescriptor(
                imageUrl=urls["right_bridge"], ports=(port("bridge_in", "ingress"), port("bridge_out", "egress"))
            ),
            "gatherer": OperatorImageDescriptor(
                imageUrl=urls["gatherer"],
                ports=(port("output", "egress"),),
                gatherPorts=({"name": "fanin", "ingress": subports("left", "right")},),
            ),
        }
        handDag = _ScatterGatherGraph(classes=classes, descriptors=handWritten).materializeDag()
        self.assertEqual(compiledDag, handDag)
        scatterer = next(operator for operator in compiledDag.operators if operator.name == "scatterer")
        self.assertIn(_IDENTITY, str(scatterer))
        self.assertIn("threshold", str(scatterer))

    def test_sameClassTwiceWithDifferentRequirementsFails(self) -> None:
        alpha = os.path.realpath(self.packageDir / "alpha.txt")
        beta = os.path.realpath(self.packageDir / "beta.txt")
        for requirements, first, second in [
            (("alpha.txt", "beta.txt"), alpha, beta),
            (("alpha.txt", None), alpha, None),
        ]:
            with self.subTest(requirements=requirements):
                graph = _SameClassTwiceGraph(sorterClass=self.sorterClass, requirements=requirements)
                built: list[type] = []

                with self.assertRaises(ValueError) as raised:
                    # A base fetch, if one were reached, would go to a closed local port.
                    _compileGraph(
                        graph,
                        target=_UNREACHABLE_TARGET,
                        sdkVersion=_SDK_VERSION,
                        baseRepository="127.0.0.1:1/lumesof-base",
                        afterBuild=built.append,
                    )
                message = str(raised.exception)
                self.assertIn(f"operator second names class EvenOddSorter with requirements file {second} ", message)
                self.assertIn(f"another node names it with requirements file {first} ", message)
                self.assertIn("one class gets one image", message)
                self.assertEqual(built, [])

    def test_oneRequirementsFileInTwoSpellingsGivesOneImage(self) -> None:
        fixture = self._startRegistry()
        graph = _SameClassTwiceGraph(
            sorterClass=self.sorterClass, requirements=("alpha.txt", self.packageDir / "alpha.txt")
        )

        compiled = _compileGraph(graph, target=_fixtureTarget(fixture), **self._testOptions(fixture))

        urls = {operator.name: operator.image_url for operator in compiled.materializeDag().operators}
        self.assertEqual(urls["first"], urls["second"])
        repository, manifest, _ = self._fetchImage(fixture, urls["first"])
        dependencyLayer = _layerPaths(
            self._client(fixture).fetchBlob(repository=repository, digest=manifest["layers"][1]["digest"])
        )
        self.assertIn("app/site-packages/alphadep/__init__.py", dependencyLayer)

    def test_relativeRequirementsFileResolvesAgainstTheClassModule(self) -> None:
        fixture = self._startRegistry()
        # The working directory holds an `alpha.txt` that names betadep, so a
        # path resolved against it would install the wrong package.
        workDir = Path(self._tempDir.name) / "cwd"
        workDir.mkdir()
        (workDir / "alpha.txt").write_text("betadep\n")
        savedCwd = os.getcwd()
        os.chdir(workDir)
        self.addCleanup(os.chdir, savedCwd)

        url = _buildOperatorImage(
            self.sorterClass,
            requirements="alpha.txt",
            target=_fixtureTarget(fixture),
            image=None,
            **self._testOptions(fixture),
        )

        repository, manifest, _ = self._fetchImage(fixture, url)
        dependencyLayer = _layerPaths(
            self._client(fixture).fetchBlob(repository=repository, digest=manifest["layers"][1]["digest"])
        )
        self.assertIn("app/site-packages/alphadep/__init__.py", dependencyLayer)
        self.assertNotIn("app/site-packages/betadep/__init__.py", dependencyLayer)

    def test_missingRequirementsFileFailsBeforeAnyBuild(self) -> None:
        missing = os.path.realpath(self.packageDir / "missing.txt")
        built: list[type] = []
        with self.assertRaises(FileNotFoundError) as raised:
            # A target check, if one were reached, would fail to connect instead.
            _buildOperatorImage(
                self.sorterClass,
                requirements="missing.txt",
                target=_UNREACHABLE_TARGET,
                image=None,
                sdkVersion=_SDK_VERSION,
                afterBuild=built.append,
            )
        self.assertEqual(
            str(raised.exception), f"requirements file {missing} of class EvenOddSorter does not exist"
        )

        graph = _MixedGraph(sorterClass=self.sorterClass, verifierClass=self.verifierClass, verifierRequirements="missing.txt")
        with self.assertRaises(FileNotFoundError) as raised:
            _compileGraph(graph, target=_UNREACHABLE_TARGET, sdkVersion=_SDK_VERSION, afterBuild=built.append)
        self.assertEqual(
            str(raised.exception), f"requirements file {missing} of class ParityVerifier does not exist"
        )
        self.assertEqual(built, [])

    def test_badRequirementsPathFailsBeforeAnyBuild(self) -> None:
        class _BytesPath:
            def __fspath__(self) -> bytes:
                return b"alpha.txt"

        (self.packageDir / "subdir").mkdir()
        cases = [
            ("", ValueError, "requirements of class EvenOddSorter is an empty path"),
            (
                "subdir",
                ValueError,
                f"requirements file {os.path.realpath(self.packageDir / 'subdir')} of class EvenOddSorter is not a file",
            ),
            (b"alpha.txt", TypeError, "requirements must be a path to a requirements file or None, got bytes"),
            (_BytesPath(), TypeError, "requirements must be a str path, got a bytes path"),
        ]
        for requirements, error, message in cases:
            with self.subTest(requirements=requirements):
                built: list[type] = []
                with self.assertRaises(error) as raised:
                    _buildOperatorImage(
                        self.sorterClass,
                        requirements=requirements,
                        target=_UNREACHABLE_TARGET,
                        image=None,
                        sdkVersion=_SDK_VERSION,
                        afterBuild=built.append,
                    )
                self.assertEqual(str(raised.exception), message)
                self.assertEqual(built, [])

    def test_requirementsListRaisesTypeError(self) -> None:
        message = "requirements is a path to a requirements file, not a list of packages"
        with self.assertRaises(TypeError) as raised:
            _buildOperatorImage(
                self.sorterClass,
                requirements=["alphadep"],
                target=_UNREACHABLE_TARGET,
                image=None,
                sdkVersion=_SDK_VERSION,
            )
        self.assertEqual(str(raised.exception), message)

        graph = _SameClassTwiceGraph(sorterClass=self.sorterClass, requirements=(["alphadep"], ["alphadep"]))
        with self.assertRaises(TypeError) as raised:
            _compileGraph(graph, target=_UNREACHABLE_TARGET, sdkVersion=_SDK_VERSION)
        self.assertEqual(str(raised.exception), message)

    def test_relativeRequirementsFileOfAClassWithNoModuleFileFails(self) -> None:
        module = types.ModuleType(f"nofile_{uuid.uuid4().hex[:8]}")
        sys.modules[module.__name__] = module
        self.addCleanup(sys.modules.pop, module.__name__, None)
        operatorClass = type("NoFileSorter", (_Sorter,), {"__module__": module.__name__})

        with self.assertRaises(ValueError) as raised:
            _buildOperatorImage(
                operatorClass,
                requirements="alpha.txt",
                target=_UNREACHABLE_TARGET,
                image=None,
                sdkVersion=_SDK_VERSION,
            )
        self.assertIn("class NoFileSorter has no module file", str(raised.exception))

    def test_sameClassTwiceWithDifferentImageFails(self) -> None:
        graph = _SameClassTwiceImageGraph(
            sorterClass=self.sorterClass, images=(ImageOptions(tag="1.0.0"), ImageOptions(tag="2.0.0"))
        )

        with self.assertRaises(ValueError) as raised:
            _compileGraph(
                graph,
                target=_UNREACHABLE_TARGET,
                sdkVersion=_SDK_VERSION,
                baseRepository="127.0.0.1:1/lumesof-base",
            )
        message = str(raised.exception)
        self.assertIn("operator second names class EvenOddSorter", message)
        self.assertIn("tag='2.0.0'", message)
        self.assertIn("tag='1.0.0'", message)
        self.assertIn("one class gets one image", message)

    def test_sameRepositoryAndTagFromTwoClassesFails(self) -> None:
        graph = _TwoClassesOneImageGraph(
            sorterClass=self.sorterClass,
            verifierClass=self.verifierClass,
            image=ImageOptions(name="shared", tag="1.0.0"),
        )
        built: list[type] = []

        with self.assertRaises(ValueError) as raised:
            _compileGraph(graph, target=_UNREACHABLE_TARGET, sdkVersion=_SDK_VERSION, afterBuild=built.append)

        self.assertEqual(
            str(raised.exception),
            "classes EvenOddSorter and ParityVerifier would both be pushed to operators/shared:1.0.0; "
            "give them different ImageOptions.name or tag",
        )
        self.assertEqual(built, [])

    def test_twoClassesInOneRepositoryWithoutATagAreAllowed(self) -> None:
        fixture = self._startRegistry()
        graph = _TwoClassesOneImageGraph(
            sorterClass=self.sorterClass, verifierClass=self.verifierClass, image=ImageOptions(name="shared")
        )

        compiled = _compileGraph(graph, target=_fixtureTarget(fixture), **self._testOptions(fixture))

        urls = {operator.name: operator.image_url for operator in compiled.materializeDag().operators}
        self.assertNotEqual(urls["sorter"], urls["verifier"])
        for url in urls.values():
            self.assertTrue(url.startswith(f"{fixture.address}/operators/shared@sha256:"), url)

    def test_badTagFailsBeforeAnyBuild(self) -> None:
        for tag in ("v1/beta", "", ".hidden", "x" * 129):
            with self.subTest(tag=tag):
                built: list[type] = []
                with self.assertRaises(ValueError) as raised:
                    _buildOperatorImage(
                        self.sorterClass,
                        requirements="alpha.txt",
                        target=_UNREACHABLE_TARGET,
                        image=ImageOptions(tag=tag),
                        sdkVersion=_SDK_VERSION,
                        afterBuild=built.append,
                    )
                self.assertIn(f"ImageOptions.tag {tag!r} of class EvenOddSorter is not a valid tag", str(raised.exception))
                self.assertEqual(built, [])

    def test_imageMustBeImageOptions(self) -> None:
        graph = _SameClassTwiceImageGraph(sorterClass=self.sorterClass, images=("even-odd", "even-odd"))

        with self.assertRaises(TypeError) as raised:
            _compileGraph(graph, target=_UNREACHABLE_TARGET, sdkVersion=_SDK_VERSION)
        self.assertEqual(str(raised.exception), "image must be an ImageOptions or None, got str")

    def test_imageOptionsNameTheImageTagItAndLabelIt(self) -> None:
        fixture = self._startRegistry()
        image = ImageOptions(name="sorter-image", tag="1.0.0", labels={"team": "numbers"})
        graph = _SameClassTwiceImageGraph(sorterClass=self.sorterClass, images=(image, image))

        compiled = _compileGraph(graph, target=_fixtureTarget(fixture), **self._testOptions(fixture))

        urls = {operator.name: operator.image_url for operator in compiled.materializeDag().operators}
        self.assertEqual(urls["first"], urls["second"])
        self.assertTrue(urls["first"].startswith(f"{fixture.address}/operators/sorter-image@sha256:"), urls)
        repository, _, config = self._fetchImage(fixture, urls["first"])
        self.assertEqual(repository, "operators/sorter-image")
        self.assertEqual(config["config"]["Labels"]["team"], "numbers")
        _, _, taggedDigest = self._client(fixture).fetchManifest(repository=repository, reference="1.0.0")
        self.assertEqual(taggedDigest, urls["first"].rpartition("@")[2])

    def test_checkBeforeEveryBuildAndPushAfterEveryBuild(self) -> None:
        fixture = self._startRegistry()
        graph = _MixedGraph(sorterClass=self.sorterClass, verifierClass=self.verifierClass)
        options = self._testOptions(fixture)
        logStart = fixture.markLog()
        logsAtBuild: list[tuple[str, str]] = []

        def recordBuild(operatorClass: type) -> None:
            logsAtBuild.append((operatorClass.__name__, fixture.logText()[logStart : fixture.markLog()]))

        _compileGraph(graph, target=_fixtureTarget(fixture), afterBuild=recordBuild, **options)

        self.assertEqual([name for name, _ in logsAtBuild], ["EvenOddSorter", "ParityVerifier"])
        for name, log in logsAtBuild:
            clientLines = [line for line in log.splitlines() if _CLIENT_AGENT in line]
            # The check, and nothing else, reached the target before this build.
            self.assertEqual(len(clientLines), 1, (name, clientLines))
            self.assertIn('"GET /v2/ HTTP/1.1"', clientLines[0])
        pushLog = fixture.logText()[logStart:]
        self.assertIn("/v2/operators/even-odd-sorter/", pushLog)
        self.assertIn("/v2/operators/parity-verifier/", pushLog)

    def test_secondCompileUploadsNoBlob(self) -> None:
        fixture = self._startRegistry()
        graph = _MixedGraph(sorterClass=self.sorterClass, verifierClass=self.verifierClass)
        options = self._testOptions(fixture)
        first = _compileGraph(graph, target=_fixtureTarget(fixture), **options)
        firstUrls = {operator.name: operator.image_url for operator in first.materializeDag().operators}
        logStart = fixture.markLog()

        second = _compileGraph(graph, target=_fixtureTarget(fixture), **options)

        secondLog = fixture.logText()[logStart : fixture.markLog()]
        self.assertEqual({operator.name: operator.image_url for operator in second.materializeDag().operators}, firstUrls)
        # Every blob was asked for, and none was uploaded.
        self.assertIn('"HEAD /v2/operators/even-odd-sorter/blobs/sha256:', secondLog)
        self.assertIn('"HEAD /v2/operators/parity-verifier/blobs/sha256:', secondLog)
        for method in ("POST", "PATCH", "PUT"):
            self.assertNotIn(f'"{method} /v2/operators/even-odd-sorter/blobs/', secondLog)
            self.assertNotIn(f'"{method} /v2/operators/parity-verifier/blobs/', secondLog)

    def test_graphWithOnlyDescriptorNodesNeedsNoSdk(self) -> None:
        # Under Bazel the lumesof-actgraph distribution is not installed.
        compiled = compileGraph(_DescriptorOnlyGraph(), target=_UNREACHABLE_TARGET)

        self.assertEqual([operator.image_url for operator in compiled.materializeDag().operators], [_SINK_IMAGE])

    def test_nonGraphRaisesTypeError(self) -> None:
        with self.assertRaises(TypeError) as raised:
            compileGraph("not a graph", target=_UNREACHABLE_TARGET)
        self.assertEqual(str(raised.exception), "compileGraph needs a Graph, got str")

    def test_badSourceFailsBeforeAnyPush(self) -> None:
        fixture = self._startRegistry()
        graph = _MixedGraph(sorterClass=self.sorterClass, verifierClass=MainModuleOperator, verifierRequirements=None)
        logStart = fixture.markLog()

        with self.assertRaises(SourceCaptureError) as raised:
            # No base is pushed: a base fetch would fail with SdkVersionError instead.
            _compileGraph(
                graph,
                target=_fixtureTarget(fixture),
                sdkVersion=_SDK_VERSION,
                baseRepository=f"{fixture.address}/lumesof-base",
                dependencyOptions=_DependencyOptions(findLinks=[str(self.wheels)], noIndex=True, pinSdk=False),
            )
        self.assertIn("MainModuleOperator", str(raised.exception))
        self.assertIn("__main__", str(raised.exception))
        # Not even the check reached the target.
        self.assertNotIn(_CLIENT_AGENT, fixture.logText()[logStart : fixture.markLog()])
        self.assertEqual(_catalog(fixture), [])

    def test_classNameThatIsNoRepositoryNameFails(self) -> None:
        with self.assertRaises(ValueError) as raised:
            # The name is checked before the target is used, so no cluster is needed.
            _buildOperatorImage(
                _Sorter,
                requirements=None,
                target=_UNREACHABLE_TARGET,
                image=None,
                sdkVersion=_SDK_VERSION,
            )
        self.assertIn(
            "class _Sorter with the URL path 'operators' gives the repository name 'operators/_sorter', "
            "which registries refuse; rename the class",
            str(raised.exception),
        )
        self.assertIn("or set ImageOptions.name", str(raised.exception))

    def test_imageNameThatIsNoRepositoryNameFails(self) -> None:
        with self.assertRaises(ValueError) as raised:
            # The name is checked before the target is used.
            _buildOperatorImage(
                self.sorterClass,
                requirements=None,
                target=RegistryTarget("http://127.0.0.1:1/Team"),
                image=ImageOptions(name="sorter"),
                sdkVersion=_SDK_VERSION,
            )
        self.assertIn(
            "ImageOptions.name 'sorter' with the URL path 'Team' gives the repository name 'Team/sorter'",
            str(raised.exception),
        )

    def test_publicPathResolvesTheBaseTagAndPinsTheSdk(self) -> None:
        fixture = self._startRegistry()
        client = fixture.client()
        baseDigest = pushTestBase(client, repository="lumesof-base")
        baseManifestBytes, _, _ = client.fetchManifest(repository="lumesof-base", reference=baseDigest)
        client.pushManifest(
            repository="lumesof-base", reference="9.9.9", manifestBytes=baseManifestBytes, mediaType=MANIFEST_MEDIA_TYPE
        )
        baseManifest = json.loads(baseManifestBytes)
        _writeWheel(self.wheels, "lumesof_actgraph", "9.9.9")

        url = _buildOperatorImage(
            self.sorterClass,
            requirements="alpha.txt",
            target=_fixtureTarget(fixture),
            image=None,
            sdkVersion="9.9.9",
            baseRepository=f"{fixture.address}/lumesof-base",
            dependencyOptions=_DependencyOptions(findLinks=[str(self.wheels)], noIndex=True),
        )

        repository, manifest, config = self._fetchImage(fixture, url)
        self.assertEqual(manifest["layers"][: len(baseManifest["layers"])], baseManifest["layers"])
        baseConfig = json.loads(client.fetchBlob(repository="lumesof-base", digest=baseManifest["config"]["digest"]))
        self.assertEqual(
            config["rootfs"]["diff_ids"][: len(baseConfig["rootfs"]["diff_ids"])], baseConfig["rootfs"]["diff_ids"]
        )
        dependencyLayer = _layerPaths(
            self._client(fixture).fetchBlob(repository=repository, digest=manifest["layers"][1]["digest"])
        )
        self.assertIn("app/site-packages/lumesof_actgraph-9.9.9.dist-info", dependencyLayer)
        self.assertIn("app/site-packages/alphadep/__init__.py", dependencyLayer)

    def test_missingBaseTagRaisesSdkVersionError(self) -> None:
        fixture = self._startRegistry()
        pushTestBase(fixture.client(), repository="lumesof-base")

        with self.assertRaises(SdkVersionError) as raised:
            _buildOperatorImage(
                self.sorterClass,
                requirements="alpha.txt",
                target=_fixtureTarget(fixture),
                image=None,
                sdkVersion="8.8.8",
                baseRepository=f"{fixture.address}/lumesof-base",
            )
        self.assertEqual(
            str(raised.exception),
            "the SDK registry has no lumesof-base:8.8.8; "
            "building operator images needs a released lumesof-actgraph version",
        )


class PublishedImageTest(_CompileTestBase):
    """`Graph.createOperatorFromImage` nodes, read by `compileGraph` from a real registry."""

    def _pushSorter(self, target: RegistryTarget, options: dict) -> str:
        """Build the sorter alone, push it to `target` tagged `t1`, and return its pull address."""
        return _buildOperatorImage(
            self.sorterClass, requirements="alpha.txt", target=target, image=ImageOptions(tag="t1"), **options
        )

    def test_mixedGraphPullsAPushedImageByTag(self) -> None:
        # Test 19b, and test 17's tag-to-digest and labels-to-ports.
        fixture = self._startRegistry()
        options = self._testOptions(fixture)
        target = RegistryTarget(f"http://{fixture.address}/operators", pullUrl=_POD_PULL_URL)
        sorterUrl = self._pushSorter(target, options)
        self.assertTrue(sorterUrl.startswith(f"{_POD_PULL_URL}/even-odd-sorter@sha256:"), sorterUrl)
        graph = _PublishedSorterGraph(
            sorterImage=f"{_POD_PULL_URL}/even-odd-sorter:t1", registry=target, verifierClass=self.verifierClass
        )
        logStart = fixture.markLog()

        compiled = _compileGraph(graph, target=target, **options)

        compileLog = fixture.logText()[logStart : fixture.markLog()]
        # The tag was read once for the two nodes that name it, and the sorter was not pushed again.
        self.assertEqual(compileLog.count('"GET /v2/operators/even-odd-sorter/manifests/t1 '), 1, compileLog)
        self.assertNotIn('"PUT /v2/operators/even-odd-sorter/manifests/', compileLog)
        dag = compiled.materializeDag()
        urls = {operator.name: operator.image_url for operator in dag.operators}
        self.assertEqual(urls["sorter"], sorterUrl)
        self.assertEqual(urls["spare_sorter"], sorterUrl)
        self.assertTrue(urls["verifier"].startswith(f"{_POD_PULL_URL}/parity-verifier@sha256:"), urls)
        sorter = next(operator for operator in dag.operators if operator.name == "sorter")
        self.assertEqual(dict(sorter.init_args), {"threshold": "0"})
        # The ports read from the labels are the class's contract.
        expected = operatorImageDescriptorFor(self.sorterClass, sorterUrl)
        resolved = compiled._operatorDescriptors["sorter"]
        self.assertEqual(resolved.imageUrl, sorterUrl)
        self.assertEqual(_sortedPorts(resolved), _sortedPorts(expected))
        self.assertEqual((resolved.scatterPorts, resolved.gatherPorts), (expected.scatterPorts, expected.gatherPorts))
        # Materializing again reads nothing.
        logStart = fixture.markLog()
        self.assertEqual(compiled.materializeDag(), dag)
        self.assertNotIn("/v2/operators/even-odd-sorter/", fixture.logText()[logStart : fixture.markLog()])

    def test_imageNodesOnlyNeedNoTargetAndReadTheImageHostWithNoLogin(self) -> None:
        # Test 18, without `registry`: the public `compileGraph`, with no SDK installed and no target.
        fixture = self._startRegistry()
        sorterUrl = self._pushSorter(_fixtureTarget(fixture), self._testOptions(fixture))
        graph = _PublishedSorterGraph(
            sorterImage=f"{fixture.address}/operators/even-odd-sorter:t1", registry=None, verifierClass=None
        )

        compiled = compileGraph(graph)

        self.assertEqual(
            {operator.image_url for operator in compiled.materializeDag().operators},
            {sorterUrl},
        )
        self.assertTrue(sorterUrl.startswith(f"{fixture.address}/operators/even-odd-sorter@sha256:"), sorterUrl)

    def test_registryLoginIsUsedForTheRead(self) -> None:
        # Test 18, with `registry`: the read goes through its url with its login.
        baseFixture = self._startRegistry()
        options = self._testOptions(baseFixture)
        authFixture = RegistryFixture(htpasswd=_HTPASSWD)
        self.addCleanup(authFixture.stop)
        target = RegistryTarget(
            f"http://{authFixture.address}/operators", pullUrl=_POD_PULL_URL, username="_token", password="t"
        )
        sorterUrl = self._pushSorter(target, options)
        image = f"{_POD_PULL_URL}/even-odd-sorter:t1"

        compiled = compileGraph(_PublishedSorterGraph(sorterImage=image, registry=target, verifierClass=None))
        self.assertEqual({operator.image_url for operator in compiled.materializeDag().operators}, {sorterUrl})

        # The same registry with no login refuses the read.
        noLogin = RegistryTarget(f"http://{authFixture.address}/operators", pullUrl=_POD_PULL_URL)
        with self.assertRaises(RegistryError) as raised:
            compileGraph(_PublishedSorterGraph(sorterImage=image, registry=noLogin, verifierClass=None))
        self.assertEqual(raised.exception.status, 401)

    def test_imageNotUnderTheRegistryPullAddressFails(self) -> None:
        # Test 18: with `registry`, `image` must start with its pull address; nothing is read.
        fixture = self._startRegistry()
        target = RegistryTarget(f"http://{fixture.address}/operators", pullUrl=_POD_PULL_URL)
        for image in (
            f"{fixture.address}/operators/even-odd-sorter:t1",
            "host.minikube.internal:5000/operators-old/even-odd-sorter:t1",
            "host.minikube.internal:5000/even-odd-sorter:t1",
        ):
            with self.subTest(image=image):
                logStart = fixture.markLog()
                with self.assertRaises(ValueError) as raised:
                    compileGraph(_PublishedSorterGraph(sorterImage=image, registry=target, verifierClass=None))
                self.assertEqual(
                    str(raised.exception),
                    f"image {image} does not start with {_POD_PULL_URL}/, the pull address of the "
                    f"RegistryTarget with url http://{fixture.address}/operators",
                )
                self.assertNotIn(_CLIENT_AGENT, fixture.logText()[logStart : fixture.markLog()])

    def test_imageWithoutPortLabelsFailsNamingIt(self) -> None:
        # Test 17: the test base carries no lore.ports labels.
        fixture = self._startRegistry()
        pushTestBase(fixture.client(), repository="plain")
        image = f"{fixture.address}/plain:latest"

        with self.assertRaises(ValueError) as raised:
            compileGraph(_PublishedSorterGraph(sorterImage=image, registry=None, verifierClass=None))

        self.assertEqual(
            str(raised.exception),
            f"image {image} has no lore.ports labels; it was not built by compileGraph or lore_operator",
        )

    def test_classNodeWithoutTargetFailsBeforeAnyBuild(self) -> None:
        fixture = self._startRegistry()
        self._pushSorter(_fixtureTarget(fixture), self._testOptions(fixture))
        graph = _PublishedSorterGraph(
            sorterImage=f"{fixture.address}/operators/even-odd-sorter:t1", registry=None, verifierClass=self.verifierClass
        )
        built: list[type] = []

        with self.assertRaises(ValueError) as raised:
            _compileGraph(graph, sdkVersion=_SDK_VERSION, afterBuild=built.append)

        self.assertEqual(
            str(raised.exception), "compileGraph needs target= for operators created from a class (ParityVerifier)"
        )
        self.assertEqual(built, [])

    def test_imageNodeNeedsCompileAndACompiledGraphKnowsOnlyItsImages(self) -> None:
        fixture = self._startRegistry()
        sorterUrl = self._pushSorter(_fixtureTarget(fixture), self._testOptions(fixture))
        image = f"{fixture.address}/operators/even-odd-sorter:t1"
        graph = _PublishedSorterGraph(sorterImage=image, registry=None, verifierClass=None)

        with self.assertRaises(GraphNotCompiledError) as raised:
            graph.materializeDag()
        self.assertEqual(
            str(raised.exception), f"operator sorter names image {image}; call compileGraph(graph) first"
        )

        compiled = compileGraph(graph)
        compiled._sorterImage = sorterUrl
        with self.assertRaises(GraphNotCompiledError) as raised:
            compiled.materializeDag()
        self.assertEqual(
            str(raised.exception),
            f"image {sorterUrl} was not seen when the graph was compiled; compile again after changing the graph",
        )

        # A graph compiled from image nodes alone still refuses a class it did not see.
        compiled._sorterImage = image
        compiled._verifierClass = self.verifierClass
        with self.assertRaises(GraphNotCompiledError) as raised:
            compiled.materializeDag()
        self.assertEqual(
            str(raised.exception),
            "class ParityVerifier was not seen when the graph was compiled; compile again after changing the graph",
        )

    def _pushSorterIndex(self, fixture: RegistryFixture, sorterUrl: str, *, tag: str, architecture: str) -> str:
        """Push an image index with the sorter's manifest as its one `linux/<architecture>` entry; return its digest."""
        client = self._client(fixture)
        manifestBytes, _, manifestDigest = client.fetchManifest(
            repository="operators/even-odd-sorter", reference=sorterUrl.rpartition("@")[2]
        )
        index = canonicalJson(
            {
                "schemaVersion": 2,
                "mediaType": _OCI_INDEX_MEDIA_TYPE,
                "manifests": [
                    {
                        "mediaType": MANIFEST_MEDIA_TYPE,
                        "digest": manifestDigest,
                        "size": len(manifestBytes),
                        "platform": {"os": "linux", "architecture": architecture},
                    }
                ],
            }
        )
        return client.pushManifest(
            repository="operators/even-odd-sorter", reference=tag, manifestBytes=index, mediaType=_OCI_INDEX_MEDIA_TYPE
        )

    def test_tagNamingAnIndexKeepsTheIndexDigest(self) -> None:
        fixture = self._startRegistry()
        sorterUrl = self._pushSorter(_fixtureTarget(fixture), self._testOptions(fixture))
        indexDigest = self._pushSorterIndex(fixture, sorterUrl, tag="multi", architecture="amd64")
        self.assertNotEqual(indexDigest, sorterUrl.rpartition("@")[2])

        compiled = compileGraph(
            _PublishedSorterGraph(
                sorterImage=f"{fixture.address}/operators/even-odd-sorter:multi", registry=None, verifierClass=None
            )
        )

        self.assertEqual(
            {operator.image_url for operator in compiled.materializeDag().operators},
            {f"{fixture.address}/operators/even-odd-sorter@{indexDigest}"},
        )
        # The ports come from the linux/amd64 config.
        expected = operatorImageDescriptorFor(self.sorterClass, sorterUrl)
        self.assertEqual(_sortedPorts(compiled._operatorDescriptors["sorter"]), _sortedPorts(expected))

    def test_indexWithoutLinuxAmd64FailsNamingTheImage(self) -> None:
        fixture = self._startRegistry()
        target = RegistryTarget(f"http://{fixture.address}/operators", pullUrl=_POD_PULL_URL)
        sorterUrl = self._pushSorter(target, self._testOptions(fixture))
        self._pushSorterIndex(fixture, sorterUrl, tag="arm-only", architecture="arm64")
        image = f"{_POD_PULL_URL}/even-odd-sorter:arm-only"

        with self.assertRaises(ValueError) as raised:
            compileGraph(_PublishedSorterGraph(sorterImage=image, registry=target, verifierClass=None))

        self.assertEqual(str(raised.exception), f"image {image} is an image index with no linux/amd64 manifest")

    def test_labelsThatMakeNoDescriptorFailNamingTheImage(self) -> None:
        fixture = self._startRegistry()
        sorterUrl = self._pushSorter(_fixtureTarget(fixture), self._testOptions(fixture))
        client = self._client(fixture)
        repository = "operators/even-odd-sorter"
        manifestBytes, _, _ = client.fetchManifest(repository=repository, reference=sorterUrl.rpartition("@")[2])
        manifest = json.loads(manifestBytes)
        config = json.loads(client.fetchBlob(repository=repository, digest=manifest["config"]["digest"]))
        config["config"]["Labels"]["lore.ports.scatter"] = "[1]"
        configBytes = canonicalJson(config)
        configDigest = f"sha256:{hashlib.sha256(configBytes).hexdigest()}"
        client.uploadBlob(repository=repository, digest=configDigest, source=configBytes)
        manifest["config"] = {**manifest["config"], "digest": configDigest, "size": len(configBytes)}
        client.pushManifest(
            repository=repository, reference="bad-scatter", manifestBytes=canonicalJson(manifest), mediaType=MANIFEST_MEDIA_TYPE
        )
        image = f"{fixture.address}/{repository}:bad-scatter"

        with self.assertRaises(ValueError) as raised:
            compileGraph(_PublishedSorterGraph(sorterImage=image, registry=None, verifierClass=None))

        self.assertTrue(
            str(raised.exception).startswith(f"image {image} has lore.ports labels that do not parse: "),
            str(raised.exception),
        )

    def test_anImageBuiltBeforeScatterGatherIsRefusedNamingIt(self) -> None:
        fixture = self._startRegistry()
        sorterUrl = self._pushSorter(_fixtureTarget(fixture), self._testOptions(fixture))
        client = self._client(fixture)
        repository = "operators/even-odd-sorter"
        manifestBytes, _, _ = client.fetchManifest(repository=repository, reference=sorterUrl.rpartition("@")[2])
        manifest = json.loads(manifestBytes)
        config = json.loads(client.fetchBlob(repository=repository, digest=manifest["config"]["digest"]))
        # The labels an image built before the rename carries.
        labels = config["config"]["Labels"]
        labels["lore.ports.map"] = labels.pop("lore.ports.scatter")
        labels["lore.ports.reduce"] = labels.pop("lore.ports.gather")
        configBytes = canonicalJson(config)
        configDigest = f"sha256:{hashlib.sha256(configBytes).hexdigest()}"
        client.uploadBlob(repository=repository, digest=configDigest, source=configBytes)
        manifest["config"] = {**manifest["config"], "digest": configDigest, "size": len(configBytes)}
        client.pushManifest(
            repository=repository, reference="pre-rename", manifestBytes=canonicalJson(manifest), mediaType=MANIFEST_MEDIA_TYPE
        )
        image = f"{fixture.address}/{repository}:pre-rename"

        with self.assertRaises(ValueError) as raised:
            compileGraph(_PublishedSorterGraph(sorterImage=image, registry=None, verifierClass=None))

        self.assertEqual(str(raised.exception), f"image {image} was built before scatter/gather; rebuild it")

    def test_digestReferenceIsKept(self) -> None:
        fixture = self._startRegistry()
        sorterUrl = self._pushSorter(_fixtureTarget(fixture), self._testOptions(fixture))

        compiled = compileGraph(_PublishedSorterGraph(sorterImage=sorterUrl, registry=None, verifierClass=None))

        self.assertEqual({operator.image_url for operator in compiled.materializeDag().operators}, {sorterUrl})


if __name__ == "__main__":
    unittest.main()
