"""Build an operator image from its class, push it, and compile graphs of class and image nodes.

`buildOperatorImage` captures the class's source, installs its requirements
and the installed SDK with `uv`, writes the image on `lumesof-base`, and pushes
it to a `RegistryTarget` (lumesof/OPERATOR_IMAGE_BUILD_DESIGN.md sections 4
and 5). `compileGraph` does that for every node a graph creates with
`Graph.createOperatorFromClass`, and reads the digest and ports of every image
a graph names with `Graph.createOperatorFromImage` (section 4.5).

Every push and read goes through `SyncRegistryClient`
(`//lumecode/base/python/oci:registry_client`). It is imported where it is
used: `lumesof.actgraph` imports this module, and Bazel apps that import the
SDK do not carry httpx in their locks.
"""

from __future__ import annotations

import contextlib
import copy
import dataclasses
import importlib.metadata
import logging
import os
import re
from collections.abc import Callable, Iterator, Sequence
from typing import TYPE_CHECKING, Any

from lumecode.actgraph.runtime.v1.graph.graph import Graph
from lumecode.actgraph.runtime.v1.image_build.base_image import (
    BaseImageError,
    fetchBaseImage,
    fetchImageConfig,
    registryBaseUrl,
)
from lumecode.actgraph.runtime.v1.image_build.dependency_layer import buildDependencyLayer
from lumecode.actgraph.runtime.v1.image_build.oci_image_writer import MANIFEST_MEDIA_TYPE, BaseImage, BuiltImage, buildImage
from lumecode.actgraph.runtime.v1.image_build.operator_image_spec import (
    USER,
    WORKDIR,
    buildCodeLayer,
    operatorEntrypoint,
    operatorEnv,
)
from lumecode.actgraph.runtime.v1.image_build.registry_target import (
    REPOSITORY_NAME_RE,
    TAG_RE,
    ImageOptions,
    PreScatterGatherImageError,
    RegistryTarget,
    imageLabels,
    parseImageReference,
    portsPayloadFromLabels,
)
from lumecode.actgraph.runtime.v1.image_build.requirements_file import resolveRequirementsFile
from lumecode.actgraph.runtime.v1.image_build.source_capture import (
    CapturedSource,
    captureOperatorSource,
    printFileList,
)
from lumecode.actgraph.runtime.v1.operator.operator import Operator
from lumecode.actgraph.runtime.v1.operator.operator_image_descriptor import (
    OperatorImageDescriptor,
    OperatorPortDescriptor,
)

if TYPE_CHECKING:
    from lumecode.base.python.oci.registry_client import SyncRegistryClient

_LOGGER = logging.getLogger(__name__)

SDK_DISTRIBUTION = "lumesof-actgraph"
# Every release mirrors `lumesof-base` here, tagged with the release version
# (lumecode/sdk_artifacts/RELEASE_DESIGN.md section 2).
BASE_REPOSITORY = "us-central1-docker.pkg.dev/lumesof-sdk-infra/sdk-docker-registry/lumesof-base"

# The image address of a class node while compileGraph collects the class nodes.
_UNBUILT_REGISTRY = "unbuilt.invalid"
_UNBUILT_DIGEST = f"sha256:{'0' * 64}"


class SdkVersionError(Exception):
    """The installed SDK version cannot be used: the distribution is not installed, or it has no `lumesof-base` tag."""


@dataclasses.dataclass(frozen=True)
class _BaseSource:
    """A fetched base image, and the client and repository its layers are read from.

    The client belongs to whoever made it, who closes it.
    """

    image: BaseImage
    client: SyncRegistryClient
    repository: str


@dataclasses.dataclass(frozen=True)
class _DependencyOptions:
    """How the dependency layer is resolved. Tests use a local wheel folder and no SDK pin."""

    findLinks: Sequence[str] = ()
    noIndex: bool = False
    pinSdk: bool = True


def installedSdkVersion() -> str:
    """Return the version of the installed `lumesof-actgraph` distribution."""
    try:
        return importlib.metadata.version(SDK_DISTRIBUTION)
    except importlib.metadata.PackageNotFoundError as error:
        raise SdkVersionError(
            f"the {SDK_DISTRIBUTION} distribution is not installed; install the wheel to build images"
        ) from error


@contextlib.contextmanager
def _openSdkBase(baseRepository: str, sdkVersion: str) -> Iterator[_BaseSource]:
    """Yield `<baseRepository>:<sdkVersion>`, pinned to the digest the tag names now; close its client on exit.

    `baseRepository` is `<registry host>/<repository path>`. It is read with no login.
    """
    from lumecode.base.python.oci.registry_client import RegistryError, SyncRegistryClient

    registry, _, repository = baseRepository.partition("/")
    with SyncRegistryClient(registryBaseUrl(registry)) as client:
        try:
            image, digest = fetchBaseImage(client, repository, sdkVersion)
        except RegistryError as error:
            if error.status != 404:
                raise
            raise SdkVersionError(
                f"the SDK registry has no lumesof-base:{sdkVersion}; "
                "building operator images needs a released lumesof-actgraph version"
            ) from error
        _LOGGER.info(f"base image {baseRepository}:{sdkVersion} is {digest}")
        yield _BaseSource(image=image, client=client, repository=repository)


def kebabCase(name: str) -> str:
    """Return a class name in kebab-case: `EvenOddSorter` is `even-odd-sorter`, `HTTPServer` is `http-server`."""
    name = re.sub(r"(?<=[a-z0-9])(?=[A-Z])", "-", name)
    name = re.sub(r"(?<=[A-Z])(?=[A-Z][a-z])", "-", name)
    return name.lower()


def _portEntry(spec: dict[str, Any]) -> dict[str, str]:
    return {
        "name": spec["name"],
        "serialization_format": spec["serialization_format_name"],
        "type_url": spec["type_url"],
    }


def _callPortEntry(spec: dict[str, Any]) -> dict[str, Any]:
    entry: dict[str, Any] = {
        "name": spec["name"],
        **{
            payloadKey: {
                "serialization_format": spec[payloadKey]["serialization_format_name"],
                "type_url": spec[payloadKey]["type_url"],
            }
            for payloadKey in ("request", "response")
        },
    }
    if "description" in spec:
        entry["description"] = spec["description"]
    return entry


def operatorPortsPayload(operatorClass: type) -> dict[str, Any]:
    """Return the `@operator_ports` contract of `operatorClass` as a schema version 2 ports payload.

    The shape is the one `bazel/lore/extract_ports.py` writes: `ingress` and
    `egress` lists of `{name, serialization_format, type_url}`, `scatter` and
    `gather` lists of `{name, egress|ingress: [...]}`, and `call` and `service`
    lists of `{name, request, response}` (dataflow model §7.1), a call entry with
    its `description` when it has one, and `kv`, the declared KV store names
    (dataflow model §6.1).
    """
    if not (isinstance(operatorClass, type) and issubclass(operatorClass, Operator)):
        raise TypeError(f"{operatorClass!r} is not an Operator subclass")
    contract = operatorClass._operatorPortContract()
    return {
        "schema_version": 2,
        "ingress": [_portEntry(spec) for spec in contract["ingress"].values()],
        "egress": [_portEntry(spec) for spec in contract["egress"].values()],
        "scatter": [
            {"name": port["name"], "egress": [_portEntry(spec) for spec in port["egress"].values()]}
            for port in contract["scatter"].values()
        ],
        "gather": [
            {"name": port["name"], "ingress": [_portEntry(spec) for spec in port["ingress"].values()]}
            for port in contract["gather"].values()
        ],
        "call": [_callPortEntry(spec) for spec in contract["call"].values()],
        "service": [_callPortEntry(spec) for spec in contract["service"].values()],
        "kv": list(contract["kv"]),
    }


def operatorImageDescriptorFor(operatorClass: type, imageUrl: str) -> OperatorImageDescriptor:
    """Return the descriptor of `operatorClass` at `imageUrl`, with ports from its `@operator_ports` contract."""
    return _descriptorFromPayload(operatorPortsPayload(operatorClass), imageUrl)


def _descriptorFromPayload(payload: dict[str, Any], imageUrl: str) -> OperatorImageDescriptor:
    """Return the descriptor of the image at `imageUrl` whose ports are the schema version 2 `payload`."""
    ports = [
        OperatorPortDescriptor(
            name=entry["name"],
            direction=direction,
            serializationFormat=entry["serialization_format"],
            typeUrl=entry["type_url"],
        )
        for direction in ("ingress", "egress")
        for entry in payload[direction]
    ]
    return OperatorImageDescriptor(
        imageUrl=imageUrl,
        ports=tuple(ports),
        scatterPorts=tuple(payload["scatter"]),
        gatherPorts=tuple(payload["gather"]),
        scatterGatherBindings=tuple(payload.get("scatter_gather_bindings", ())),
        callPorts=tuple(payload.get("call", ())),
        servicePorts=tuple(payload.get("service", ())),
        kvStores=tuple(payload.get("kv", ())),
    )


@dataclasses.dataclass(frozen=True)
class _PreparedClass:
    """A class checked and captured before any image is built."""

    operatorClass: type
    requirementsFile: str | None
    name: str
    repository: str
    labels: dict[str, str]
    tag: str | None
    captured: CapturedSource


def _repositoryFor(operatorClass: type, name: str, *, target: RegistryTarget, image: ImageOptions) -> str:
    """Return `<url path>/<name>`; raise `ValueError` when registries would refuse it."""
    prefix = target._pathPrefix()
    repository = f"{prefix}/{name}" if prefix else name
    if not REPOSITORY_NAME_RE.fullmatch(repository):
        if image.name is not None:
            source = f"ImageOptions.name {image.name!r}"
            fix = "use only a-z, 0-9 and single dashes between words in the name and the URL path"
        else:
            source = f"class {operatorClass.__name__}"
            fix = (
                "rename the class so its kebab-case name has only a-z, 0-9 and single dashes between words, "
                "or set ImageOptions.name"
            )
        raise ValueError(
            f"{source} with the URL path {prefix!r} gives the repository name {repository!r}, "
            f"which registries refuse; {fix}"
        )
    return repository


def _prepareClass(
    operatorClass: type,
    *,
    requirements: str | os.PathLike | None,
    target: RegistryTarget,
    image: ImageOptions | None,
    sdkVersion: str,
) -> _PreparedClass:
    """Check the requirements file, the repository name and the labels, and capture the source of `operatorClass`.

    All of these fail before the target is used.
    """
    if not isinstance(target, RegistryTarget):
        raise TypeError(f"target must be a RegistryTarget, got {type(target).__name__}")
    if image is None:
        image = ImageOptions()
    if not isinstance(image, ImageOptions):
        raise TypeError(f"image must be an ImageOptions or None, got {type(image).__name__}")
    requirementsFile = resolveRequirementsFile(operatorClass, requirements)
    if image.tag is not None and not TAG_RE.fullmatch(image.tag):
        raise ValueError(
            f"ImageOptions.tag {image.tag!r} of class {operatorClass.__name__} is not a valid tag: "
            "use 1 to 128 of a-z, A-Z, 0-9, '_', '.' and '-', not starting with '.' or '-'"
        )
    name = image.name if image.name is not None else kebabCase(operatorClass.__name__)
    repository = _repositoryFor(operatorClass, name, target=target, image=image)
    labels = imageLabels(
        portsPayload=operatorPortsPayload(operatorClass), sdkVersion=sdkVersion, target=target, image=image
    )
    captured = captureOperatorSource(operatorClass)
    printFileList(captured)
    return _PreparedClass(
        operatorClass=operatorClass,
        requirementsFile=requirementsFile,
        name=name,
        repository=repository,
        labels=labels,
        tag=image.tag,
        captured=captured,
    )


def _checkDistinctTags(prepared: Sequence[_PreparedClass]) -> None:
    """Raise `ValueError` when two classes would put the same tag in the same repository."""
    classByTag: dict[tuple[str, str], type] = {}
    for entry in prepared:
        if entry.tag is None:
            continue
        key = (entry.repository, entry.tag)
        other = classByTag.setdefault(key, entry.operatorClass)
        if other is not entry.operatorClass:
            raise ValueError(
                f"classes {other.__name__} and {entry.operatorClass.__name__} would both be pushed to "
                f"{entry.repository}:{entry.tag}; give them different ImageOptions.name or tag"
            )


def _ensureBlob(
    client: SyncRegistryClient, repository: str, digest: str, readData: Callable[[], bytes]
) -> None:
    if client.blobExists(repository=repository, digest=digest):
        _LOGGER.info(f"{client.baseUrl}/{repository} already holds {digest}")
        return
    data = readData()
    _LOGGER.info(f"uploading {digest} ({len(data)} bytes) to {client.baseUrl}/{repository}")
    client.uploadBlob(repository=repository, digest=digest, source=data)


def _pushImage(
    client: SyncRegistryClient, *, repository: str, image: BuiltImage, tag: str | None, base: _BaseSource
) -> str:
    """Push `image` to `repository` through `client` and return the manifest digest.

    Each blob is uploaded only when the registry lacks it. A missing base layer
    is read from the base's registry. The manifest is put by digest, then at
    `tag`, which must name the same digest.
    """
    from lumecode.base.python.oci.registry_client import STAGE_PUSH_MANIFEST, RegistryError

    for descriptor in image.baseLayers:
        digest = descriptor["digest"]
        _ensureBlob(
            client,
            repository,
            digest,
            lambda: base.client.fetchBlob(repository=base.repository, digest=digest),
        )
    for layer in image.layers:
        _ensureBlob(client, repository, layer.digest, lambda: layer.blob)
    _ensureBlob(client, repository, image.configDigest, lambda: image.configBytes)
    digest = client.pushManifest(
        repository=repository,
        reference=image.manifestDigest,
        manifestBytes=image.manifestBytes,
        mediaType=MANIFEST_MEDIA_TYPE,
    )
    if tag is not None:
        tagDigest = client.pushManifest(
            repository=repository, reference=tag, manifestBytes=image.manifestBytes, mediaType=MANIFEST_MEDIA_TYPE
        )
        if tagDigest != digest:
            raise RegistryError(
                stage=STAGE_PUSH_MANIFEST,
                method="PUT",
                url=f"{client.baseUrl}/v2/{repository}/manifests/{tag}",
                status=201,
                detail=f"the tag names {tagDigest}, not the pushed manifest {digest}",
            )
    return digest


def _buildAndPush(
    prepared: Sequence[_PreparedClass],
    *,
    target: RegistryTarget,
    sdkVersion: str,
    baseImage: _BaseSource | None,
    baseRepository: str,
    dependencyOptions: _DependencyOptions,
    afterBuild: Callable[[type], None],
) -> list[str]:
    """Build every prepared class, then push them all through one client; return the pull addresses.

    The order is: check the target (`GET /v2/` with its credentials), fetch the
    base (unless `baseImage` is given), build every image in memory, then
    push. `afterBuild` is called with each class once its image is built.
    """
    from lumecode.base.python.oci.registry_client import SyncRegistryClient

    with contextlib.ExitStack() as stack:
        client = stack.enter_context(
            SyncRegistryClient(target._registryBaseUrl(), username=target.username, password=target.password)
        )
        client.checkAccess()
        if baseImage is None:
            baseImage = stack.enter_context(_openSdkBase(baseRepository, sdkVersion))
        images: list[BuiltImage] = []
        for entry in prepared:
            sdkPin = [f"{SDK_DISTRIBUTION}=={sdkVersion}"] if dependencyOptions.pinSdk else []
            dependencyLayer = buildDependencyLayer(
                entry.requirementsFile,
                sdkPin,
                findLinks=dependencyOptions.findLinks,
                noIndex=dependencyOptions.noIndex,
            )
            captured = entry.captured
            images.append(
                buildImage(
                    baseImage.image,
                    [dependencyLayer, buildCodeLayer(captured)],
                    entrypoint=operatorEntrypoint(captured.moduleName, captured.className),
                    env=operatorEnv(),
                    user=USER,
                    workingDir=WORKDIR,
                    labels=entry.labels,
                )
            )
            afterBuild(entry.operatorClass)
        imageUrls: list[str] = []
        for entry, image in zip(prepared, images):
            digest = _pushImage(client, repository=entry.repository, image=image, tag=entry.tag, base=baseImage)
            imageUrl = f"{target._pullPrefix()}/{entry.name}@{digest}"
            _LOGGER.info(f"pushed {entry.captured.moduleName}:{entry.captured.className} as {imageUrl}")
            imageUrls.append(imageUrl)
    return imageUrls


def _ignoreBuild(operatorClass: type) -> None:
    pass


def _buildOperatorImage(
    operatorClass: type,
    *,
    requirements: str | os.PathLike | None,
    target: RegistryTarget,
    image: ImageOptions | None,
    sdkVersion: str,
    baseImage: _BaseSource | None = None,
    baseRepository: str = BASE_REPOSITORY,
    dependencyOptions: _DependencyOptions = _DependencyOptions(),
    afterBuild: Callable[[type], None] = _ignoreBuild,
) -> str:
    """Build and push the image of `operatorClass`; return its pull address.

    The base is `<baseRepository>:<sdkVersion>` unless `baseImage` is given.
    `afterBuild` is called with the class once its image is built.
    """
    prepared = _prepareClass(
        operatorClass, requirements=requirements, target=target, image=image, sdkVersion=sdkVersion
    )
    return _buildAndPush(
        [prepared],
        target=target,
        sdkVersion=sdkVersion,
        baseImage=baseImage,
        baseRepository=baseRepository,
        dependencyOptions=dependencyOptions,
        afterBuild=afterBuild,
    )[0]


def buildOperatorImage(
    operatorClass: type,
    *,
    requirements: str | os.PathLike | None = None,
    target: RegistryTarget,
    image: ImageOptions | None = None,
) -> str:
    """Build the image of `operatorClass`, push it to `target`, and return its digest-pinned address.

    The image holds what the requirements file `requirements` lists plus
    `lumesof-actgraph==<installed version>` on `lumesof-base:<installed version>`.
    A relative `requirements` is resolved against the directory of the file
    that defines `operatorClass`; a missing file raises `FileNotFoundError`
    before any build. Raises `SdkVersionError` when the
    `lumesof-actgraph` distribution is not installed or the SDK registry has
    no `lumesof-base` for its version.
    """
    return _buildOperatorImage(
        operatorClass, requirements=requirements, target=target, image=image, sdkVersion=installedSdkVersion()
    )


def _placeholderDescriptor(operatorClass: type) -> OperatorImageDescriptor:
    return operatorImageDescriptorFor(
        operatorClass, f"{_UNBUILT_REGISTRY}/{kebabCase(operatorClass.__name__)}@{_UNBUILT_DIGEST}"
    )


def _readAddress(image: str, registry: RegistryTarget | None) -> tuple[str, str, str | None, str | None]:
    """Return the base URL, repository, username and password `image` is read with.

    With `registry`, `image` must start with its pull address; the repository
    is its URL path followed by the rest of `image`, so the read goes to the
    address the builder pushes to. Without it, the read goes to the image's own
    host with no login.
    """
    reference = parseImageReference(image)
    if registry is None:
        return registryBaseUrl(reference.host), reference.repository, None, None
    pullPrefix = registry._pullPrefix()
    if not image.startswith(f"{pullPrefix}/"):
        raise ValueError(
            f"image {image} does not start with {pullPrefix}/, the pull address of the RegistryTarget "
            f"with url {registry.url}"
        )
    pullPath = pullPrefix.partition("/")[2]
    rest = reference.repository.removeprefix(f"{pullPath}/") if pullPath else reference.repository
    pathPrefix = registry._pathPrefix()
    repository = f"{pathPrefix}/{rest}" if pathPrefix else rest
    return registry._registryBaseUrl(), repository, registry.username, registry.password


def _resolvePublishedImage(image: str, registry: RegistryTarget | None) -> OperatorImageDescriptor:
    """Return the descriptor of the published `image`: pinned to the digest it names now, with its labelled ports.

    Raises `ValueError`, naming `image`, when the image has no `lore.ports.*`
    labels, when they do not parse into a descriptor, or when `image` names an
    image index with no `linux/amd64` manifest.
    """
    from lumecode.base.python.oci.registry_client import SyncRegistryClient

    baseUrl, repository, username, password = _readAddress(image, registry)
    reference = parseImageReference(image)
    with SyncRegistryClient(baseUrl, username=username, password=password) as client:
        # For an image index this is the index's digest: the node pulls what the
        # tag named, and the kubelet picks the platform.
        try:
            config, digest = fetchImageConfig(client, repository, reference.reference)
        except BaseImageError as error:
            raise ValueError(f"image {image} is an image index with no linux/amd64 manifest") from error
    labels = config.get("config", {}).get("Labels") or {}
    if "lore.ports.ingress" not in labels and "lore.ports.egress" not in labels:
        raise ValueError(
            f"image {image} has no lore.ports labels; it was not built by compileGraph or lore_operator"
        )
    imageUrl = f"{reference.host}/{reference.repository}@{digest}"
    try:
        descriptor = _descriptorFromPayload(portsPayloadFromLabels(labels, image=image), imageUrl)
    except PreScatterGatherImageError:
        raise
    except ValueError as error:
        raise ValueError(f"image {image} has lore.ports labels that do not parse: {error}") from error
    _LOGGER.info(f"image {image} is {imageUrl}")
    return descriptor


def _compileGraph(
    graph: Graph,
    *,
    target: RegistryTarget | None = None,
    sdkVersion: str | None = None,
    baseImage: _BaseSource | None = None,
    baseRepository: str = BASE_REPOSITORY,
    dependencyOptions: _DependencyOptions = _DependencyOptions(),
    afterBuild: Callable[[type], None] = _ignoreBuild,
) -> Graph:
    """Return a copy of `graph` whose class nodes carry images built and pushed to `target`.

    The order is: find the class and image nodes, reading each image's digest
    and labels, read the SDK version (`sdkVersion`, or the installed one),
    check every repository name and label and capture every source, check the
    target, fetch the base once, build every image, then push them all. A graph
    with no class nodes needs no SDK and no target.
    """
    if not isinstance(graph, Graph):
        raise TypeError(f"compileGraph needs a Graph, got {type(graph).__name__}")
    compiled = copy.copy(graph)
    compiled._compiledImages = {}
    compiled._classNodes = {}
    compiled._resolvedImages = {}
    # Materializing with the hooks set records each class node's build inputs
    # and gives its operators placeholder images with the class's real ports,
    # and reads each image node's digest and ports, which `connect` needs.
    compiled._discoveryDescriptorFor = _placeholderDescriptor
    compiled._discoveryImageResolver = _resolvePublishedImage
    try:
        compiled.materializeDag()
    finally:
        compiled._discoveryDescriptorFor = None
        compiled._discoveryImageResolver = None
    # Drop the placeholder DAG, so the compiled graph never shows it.
    compiled._resetGraphState()
    compiled._compiled = True
    if not compiled._classNodes:
        return compiled
    if target is None:
        names = ", ".join(sorted(operatorClass.__name__ for operatorClass in compiled._classNodes))
        raise ValueError(f"compileGraph needs target= for operators created from a class ({names})")
    if sdkVersion is None:
        sdkVersion = installedSdkVersion()
    prepared = [
        _prepareClass(operatorClass, requirements=requirements, target=target, image=image, sdkVersion=sdkVersion)
        for operatorClass, (requirements, image) in compiled._classNodes.items()
    ]
    _checkDistinctTags(prepared)
    imageUrls = _buildAndPush(
        prepared,
        target=target,
        sdkVersion=sdkVersion,
        baseImage=baseImage,
        baseRepository=baseRepository,
        dependencyOptions=dependencyOptions,
        afterBuild=afterBuild,
    )
    for entry, imageUrl in zip(prepared, imageUrls):
        compiled._compiledImages[entry.operatorClass] = operatorImageDescriptorFor(entry.operatorClass, imageUrl)
    return compiled


def compileGraph(graph: Graph, *, target: RegistryTarget | None = None) -> Graph:
    """Build and push every operator `graph` creates from a class, and return a graph that uses those images.

    One image is built per class, pushed to `target`; a graph with class nodes
    and no `target` raises `ValueError`. Each image named with
    `createOperatorFromImage` is pinned to the digest its tag names now, with
    ports from its labels. Operators created from an image descriptor are
    unchanged. `graph` itself is not changed; submit the returned graph.
    """
    return _compileGraph(graph, target=target)
