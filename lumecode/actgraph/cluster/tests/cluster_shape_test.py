"""The Schema v1 shape loader against the real shape files (CLUSTER_SHAPE_SCHEMA_DESIGN.md §4-§11).

Every document here is a checked-in shape read through runfiles, exactly as the
library reads it, or that file edited in one place (as text, or as its parsed
mapping re-serialised as JSON), so each refusal is the one edit and nothing
else. Nothing in the loader is faked; a provider registry other than the
standard one is a small dict, as a provider would pass.
"""

import copy
import dataclasses
import hashlib
import json
import logging
import unittest

import yaml
from python.runfiles import Runfiles

from lumecode.actgraph.cluster import cluster_shape
from lumecode.actgraph.cluster.cluster_shape import (
    BUILTIN_SHAPE_NAMES,
    DEFAULT_SHAPE_NAME,
    ShapeError,
    VariableDeclaration,
    canonicalDocument,
    loadBuiltinShape,
    loadShapeDocument,
    resolveShape,
    shapeHash,
)
from lumecode.actgraph.cluster.shape_types import (
    STANDARD_IMAGE_SYMBOLS,
    STANDARD_PROVIDER_REGISTRY,
    Reference,
    ScalarType,
)

_GI = 2**30
_TI = 2**40
_SOURCE = "shapes/edited.yaml"


def _shapeText(name: str) -> str:
    path = Runfiles.Create().Rlocation(f"{cluster_shape.SHAPES_RUNFILES_DIRECTORY}/{name}.yaml")
    with open(path, encoding="utf-8") as handle:
        return handle.read()


def _edit(text: str, old: str, new: str) -> str:
    """`text` with the one occurrence of `old` replaced, so a test edits what it means to."""
    if text.count(old) != 1:
        raise AssertionError(f"expected exactly one {old!r} in the shape text, found {text.count(old)}")
    return text.replace(old, new)


def _document(name: str = "test") -> dict:
    """A built-in shape file's mapping, for an edit re-serialised as JSON."""
    return yaml.safe_load(_shapeText(name))


def _load(document: dict, **kwargs) -> cluster_shape.ClusterShape:
    return loadShapeDocument(json.dumps(document), source=_SOURCE, **kwargs)


def _setPath(document: dict, path: str, value) -> None:
    """Set `spec.a.b` (list items as `gpus.0`) in `document`, creating missing mappings."""
    parts = path.split(".")
    node = document
    for part in parts[:-1]:
        node = node[int(part)] if isinstance(node, list) else node.setdefault(part, {})
    if isinstance(node, list):
        node[int(parts[-1])] = value
    else:
        node[parts[-1]] = value


def _getPath(shape, path: str):
    node = shape
    for part in path.split("."):
        node = node[int(part)] if isinstance(node, tuple) else getattr(node, part)
    return node


def _withGpu(document: dict) -> dict:
    document["spec"]["operators"]["gpus"] = [{"type": "nvidia-tesla-t4", "maxCount": 1}]
    return document


class _QuotedDumper(yaml.SafeDumper):
    """Writes every string double-quoted, as v1 requires, and nothing else."""


_QuotedDumper.add_representer(
    str, lambda dumper, value: dumper.represent_scalar("tag:yaml.org,2002:str", value, style='"')
)


def _reversedKeys(value):
    if isinstance(value, dict):
        return {key: _reversedKeys(value[key]) for key in reversed(list(value))}
    if isinstance(value, list):
        return [_reversedKeys(item) for item in value]
    return value


class _RefusalAssertions(unittest.TestCase):
    def _assertRefused(self, text: str, *reasonFragments: str, **kwargs) -> ShapeError:
        with self.assertRaises(ShapeError) as caught:
            loadShapeDocument(text, source=_SOURCE, **kwargs)
        error = caught.exception
        logging.info("refused: %s", error)
        self.assertEqual(error.source, _SOURCE)
        self.assertTrue(str(error).startswith(f"{_SOURCE}: "), str(error))
        for fragment in reasonFragments:
            self.assertIn(fragment, error.reason)
        return error

    def _assertDocumentRefused(self, document: dict, *reasonFragments: str, **kwargs) -> ShapeError:
        return self._assertRefused(json.dumps(document), *reasonFragments, **kwargs)


class SyntaxRefusalTest(_RefusalAssertions):
    """Layer 1 (§8): what the parser refuses before the schema sees the document."""

    def setUp(self) -> None:
        self.testText = _shapeText("test")

    def test_unmodifiedTestShapeLoads(self) -> None:
        # The control for every edit below.
        self.assertEqual(loadShapeDocument(self.testText, source=_SOURCE).metadata.name, "test")

    def test_unquotedYamlStringIsRefusedNamingEveryPath(self) -> None:
        text = _edit(self.testText, 'machineType: "e2-standard-4"', "machineType: e2-standard-4")
        text = _edit(text, 'limits: {cpu: "500m", memory: "256Mi"}\n  images:', 'limits: {cpu: 500m, memory: "256Mi"}\n  images:')
        self._assertRefused(
            text,
            "string values must be quoted in v1",
            "spec.controlPool.machineType",
            "spec.components.securityController.limits.cpu",
        )

    def test_unquotedDescriptionIsRefused(self) -> None:
        text = _edit(
            self.testText, 'description: "trying things out, not production"', "description: trying things out"
        )
        self._assertRefused(text, "string values must be quoted in v1", "metadata.description")

    def test_unquotedReferenceIsRefused(self) -> None:
        # A plain `$$NAME` is a string value like any other: quoted or refused.
        text = _edit(self.testText, 'flowServer: "$$LUMESOF_FLOW_SERVER"', "flowServer: $$LUMESOF_FLOW_SERVER")
        self._assertRefused(text, "string values must be quoted in v1", "spec.images.flowServer")

    def test_jsonNeedsNoQuoteMarkers(self) -> None:
        # JSON strings are always quoted; the same content loads to the same model.
        shape = loadShapeDocument(json.dumps(_document("test")), source=_SOURCE)
        self.assertEqual(shape, loadBuiltinShape("test"))

    def test_leadingZeroIntegerIsAnUnquotedString(self) -> None:
        # YAML 1.1 reads 010 as octal 8; under the core-schema rules it is an
        # unquoted string, which v1 refuses.
        text = _edit(self.testText, "    zones: 1\n", "    zones: 010\n")
        self._assertRefused(text, "string values must be quoted in v1", "spec.controlPool.zones")

    def test_duplicateTopLevelKeyIsRefused(self) -> None:
        self._assertRefused(self.testText + 'kind: "ClusterShape"\n', "duplicate key 'kind'")

    def test_duplicateNestedKeyIsRefused(self) -> None:
        text = _edit(self.testText, "    zones: 1\n", "    zones: 1\n    zones: 3\n")
        self._assertRefused(text, "duplicate key 'zones'")

    def test_duplicateKeyInFlowMappingIsRefused(self) -> None:
        text = _edit(
            self.testText,
            'requests: {cpu: "200m", memory: "512Mi"}',
            'requests: {cpu: "200m", memory: "512Mi", cpu: "4"}',
        )
        self._assertRefused(text, "duplicate key 'cpu'")

    def test_mergeKeyIsRefused(self) -> None:
        text = _edit(
            self.testText,
            '    flowServer:\n      requests: {cpu: "200m", memory: "512Mi"}\n',
            '    flowServer:\n      <<: {requests: {cpu: "1", memory: "1Gi"}}\n      requests: {cpu: "200m", memory: "512Mi"}\n',
        )
        self._assertRefused(text, "merge keys")

    def test_secondDocumentIsRefused(self) -> None:
        self._assertRefused(self.testText + "---\n" + self.testText, "exactly one YAML document, found 2")

    def test_emptyTextIsRefused(self) -> None:
        self._assertRefused("# only a comment\n", "exactly one YAML document, found 0")

    def test_nonMappingIsRefused(self) -> None:
        self._assertRefused('- "test"\n- "small"\n', "must be a mapping, not list")
        self._assertRefused('"standard"\n', "must be a mapping, not YamlString")

    def test_pythonTagIsRefused(self) -> None:
        text = _edit(
            self.testText,
            'description: "trying things out, not production"',
            "description: !!python/object/apply:os.getcwd []",
        )
        self._assertRefused(text, "python/object/apply")

    def test_customTagIsRefused(self) -> None:
        text = _edit(self.testText, 'machineType: "e2-standard-4"', 'machineType: !machine "e2-standard-4"')
        self._assertRefused(text, "!machine")

    def test_duplicateKeyInJsonIsRefused(self) -> None:
        canonical = canonicalDocument(loadBuiltinShape("test"))
        self._assertRefused(canonical[:-1] + ',"kind":"ClusterShape"}', "not a valid JSON shape document", "duplicate key 'kind'")

    def test_nanInJsonIsRefused(self) -> None:
        canonical = canonicalDocument(loadBuiltinShape("test"))
        self._assertRefused(_edit(canonical, '"zones":1', '"zones":NaN'), "NaN is not a JSON number")

    def test_trailingTextAfterJsonIsRefused(self) -> None:
        canonical = canonicalDocument(loadBuiltinShape("test"))
        self._assertRefused(canonical + canonical, "not a valid JSON shape document", "Extra data")

    def test_loneSurrogateInJsonIsRefused(self) -> None:
        canonical = canonicalDocument(loadBuiltinShape("test"))
        text = _edit(canonical, '"description":"trying things out, not production"', '"description":"\\ud83d"')
        self._assertRefused(text, "metadata.description", "lone surrogate")

    def test_loneSurrogateInYamlIsRefused(self) -> None:
        text = _edit(self.testText, 'description: "trying things out, not production"', 'description: "\\ud83d"')
        self._assertRefused(text, "metadata.description", "lone surrogate")

    def test_anIntegerPastTheDigitLimitIsRefusedAsAShapeError(self) -> None:
        # PyYAML's int() raises ValueError past CPython's 4300-digit limit.
        text = _edit(self.testText, "    zones: 1\n", f"    zones: {'9' * 5000}\n")
        self._assertRefused(text, "not a valid shape document", "ValueError")

    def test_aSelfReferencingAliasIsRefusedAsAShapeError(self) -> None:
        # `[*x]` inside `&x` builds a list that contains itself; walking it recurses forever.
        text = _edit(self.testText, "spec:\n", "spec:\n  loop: &x [*x]\n")
        self._assertRefused(text, "not a valid shape document", "RecursionError")


class KeyRefusalTest(_RefusalAssertions):
    """Layer 3: the keys of the two keyed maps are whole-matched names, never other scalars."""

    _EXTENSION_BODY = (
        '      image: "registry.example/enterprise/authz:release-1"\n'
        "      resources:\n"
        '        requests: {cpu: "250m", memory: "256Mi"}\n'
        '        limits: {cpu: "1", memory: "512Mi"}\n'
    )

    def setUp(self) -> None:
        self.testText = _shapeText("test")

    def test_nonStringVariableKeysAreRefused(self) -> None:
        for key in ("1", "true", "null"):
            with self.subTest(key=key):
                text = _edit(
                    self.testText,
                    "spec:\n",
                    f'spec:\n  variables:\n    {key}:\n      type: "integer"\n      value: 1\n',
                )
                self._assertRefused(text, "spec.variables: the key", "is not a variable name")

    def test_aNonStringExtensionKeyIsRefused(self) -> None:
        text = _edit(self.testText, "spec:\n", f"spec:\n  extensions:\n    1:\n{self._EXTENSION_BODY}")
        self._assertRefused(text, "spec.extensions: the key 1 is not an extension id")

    def test_keysWithATrailingNewlineAreRefused(self) -> None:
        # The schema's searched `$` admits the newline; the whole-match does not.
        document = _document()
        document["spec"]["variables"] = {"A\n": {"type": "integer", "value": 1}}
        self._assertDocumentRefused(document, "spec.variables: the key 'A\\n' is not a variable name")
        document = _document()
        document["spec"]["extensions"] = {
            "a.b/v1\n": {
                "image": "registry.example/enterprise/authz:release-1",
                "resources": {"requests": {"cpu": "250m", "memory": "256Mi"}, "limits": {"cpu": "1", "memory": "512Mi"}},
            }
        }
        self._assertDocumentRefused(document, "spec.extensions: the key 'a.b/v1\\n' is not an extension id")


class StructureRefusalTest(_RefusalAssertions):
    """Layer 2 (§8): the closed structure, the inventories and the extension envelope."""

    def test_unknownSpecFieldIsRefused(self) -> None:
        document = _document()
        document["spec"]["privileged"] = True
        self._assertDocumentRefused(document, "spec", "'privileged' was unexpected")

    def test_unknownNestedFieldIsRefused(self) -> None:
        document = _document()
        document["spec"]["controlPool"]["diskSizeGb"] = 100
        self._assertDocumentRefused(document, "spec.controlPool", "diskSizeGb")

    def test_missingComponentIsRefused(self) -> None:
        document = _document()
        del document["spec"]["components"]["securityController"]
        self._assertDocumentRefused(document, "spec.components", "'securityController' is a required property")

    def test_missingLimitIsRefused(self) -> None:
        document = _document()
        del document["spec"]["components"]["securityController"]["limits"]
        self._assertDocumentRefused(document, "spec.components.securityController", "'limits' is a required property")

    def test_thirteenImagesAreRefused(self) -> None:
        document = _document()
        del document["spec"]["images"]["cloudNativePgOperator"]
        self._assertDocumentRefused(document, "spec.images", "'cloudNativePgOperator' is a required property")

    def test_aFifteenthImageRoleIsRefused(self) -> None:
        document = _document()
        document["spec"]["images"]["egressProbe"] = "$$LUMESOF_FLOW_SERVER"
        self._assertDocumentRefused(document, "spec.images", "'egressProbe' was unexpected")

    def test_missingStorageSizeIsRefused(self) -> None:
        document = _document()
        del document["spec"]["flowDb"]["storage"]
        self._assertDocumentRefused(document, "spec.flowDb", "'storage' is a required property")

    def test_wholeResourceObjectAsAVariableIsRefused(self) -> None:
        document = _document()
        document["spec"]["variables"] = {"RES": {"type": "string", "value": "x"}}
        document["spec"]["components"]["flowServer"] = "$RES"
        self._assertDocumentRefused(document, "spec.components.flowServer", "is not of type 'object'")

    def test_oldFormatDocumentIsRefused(self) -> None:
        # The clean break (§3): today's format had no images and no storage.
        document = _document()
        del document["spec"]["images"]
        del document["spec"]["flowDb"]["storage"]
        self._assertDocumentRefused(document, "is a required property")

    def test_validUnknownExtensionIsAcceptedGenerically(self) -> None:
        document = _document()
        document["spec"]["variables"] = {
            "AUTHZ_IMAGE": {"type": "ociImage", "value": "registry.example/enterprise/authz:release-1"}
        }
        document["spec"]["extensions"] = {
            "enterprise-authz.lumesof.dev/v1": {
                "image": "$AUTHZ_IMAGE",
                "resources": {"requests": {"cpu": "250m", "memory": "256Mi"}, "limits": {"cpu": "1", "memory": "512Mi"}},
            }
        }
        shape = _load(document)
        (extension,) = shape.spec.extensions
        self.assertEqual(extension.id, "enterprise-authz.lumesof.dev/v1")
        self.assertEqual(extension.image, Reference(provider=False, name="AUTHZ_IMAGE"))
        self.assertEqual(extension.resources.requests.cpu, "250m")
        self.assertEqual(resolveShape(shape).spec.extensions[0].image, "registry.example/enterprise/authz:release-1")

    def test_extraExtensionFieldIsRefused(self) -> None:
        document = _document()
        document["spec"]["extensions"] = {
            "enterprise-authz.lumesof.dev/v1": {
                "image": "registry.example/enterprise/authz:release-1",
                "resources": {"requests": {"cpu": "250m", "memory": "256Mi"}, "limits": {"cpu": "1", "memory": "512Mi"}},
                "privileged": True,
            }
        }
        self._assertDocumentRefused(document, "spec.extensions.enterprise-authz.lumesof.dev/v1", "'privileged' was unexpected")

    def test_thirtyThreeExtensionsAreRefused(self) -> None:
        entry = {
            "image": "registry.example/enterprise/authz:release-1",
            "resources": {"requests": {"cpu": "250m", "memory": "256Mi"}, "limits": {"cpu": "1", "memory": "512Mi"}},
        }
        document = _document()
        document["spec"]["extensions"] = {f"ext{index}.lumesof.dev/v1": copy.deepcopy(entry) for index in range(32)}
        self.assertEqual(len(_load(document).spec.extensions), 32)
        document["spec"]["extensions"]["ext32.lumesof.dev/v1"] = copy.deepcopy(entry)
        self._assertDocumentRefused(document, "spec.extensions", "has too many properties")

    def test_unversionedExtensionIdIsRefused(self) -> None:
        for extensionId in ("enterprise-authz.lumesof.dev", "enterprise-authz.lumesof.dev/v0", "Authz.lumesof.dev/v1", "authz/v1"):
            with self.subTest(extensionId=extensionId):
                document = _document()
                document["spec"]["extensions"] = {
                    extensionId: {
                        "image": "registry.example/enterprise/authz:release-1",
                        "resources": {
                            "requests": {"cpu": "250m", "memory": "256Mi"},
                            "limits": {"cpu": "1", "memory": "512Mi"},
                        },
                    }
                }
                self._assertDocumentRefused(document, "spec.extensions", "does not match")

    def test_extensionVersionsAlphaAndBetaAreAccepted(self) -> None:
        for extensionId in ("authz.lumesof.dev/v2alpha1", "authz.lumesof.dev/v1beta3"):
            with self.subTest(extensionId=extensionId):
                document = _document()
                document["spec"]["extensions"] = {
                    extensionId: {
                        "image": "registry.example/enterprise/authz:release-1",
                        "resources": {
                            "requests": {"cpu": "250m", "memory": "256Mi"},
                            "limits": {"cpu": "1", "memory": "512Mi"},
                        },
                    }
                }
                self.assertEqual(_load(document).spec.extensions[0].id, extensionId)

    def test_undeclaredTypeIdentifierIsRefused(self) -> None:
        document = _document()
        document["spec"]["variables"] = {"ZONES": {"type": "int", "value": 3}}
        self._assertDocumentRefused(document, "spec.variables.ZONES.type", "is not one of")

    def test_declarationWithExtraFieldIsRefused(self) -> None:
        document = _document()
        document["spec"]["variables"] = {"ZONES": {"type": "integer", "value": 3, "default": 1}}
        self._assertDocumentRefused(document, "spec.variables.ZONES", "'default' was unexpected")

    def test_unknownQuorumIsRefused(self) -> None:
        document = _document()
        document["spec"]["opnet"]["quorum"] = "2/2"
        self._assertDocumentRefused(document, "spec.opnet.quorum", "'2/2' is not a opnetQuorum")

    def test_unknownApiVersionIsRefused(self) -> None:
        text = _edit(_shapeText("test"), 'apiVersion: "shapes.lumesof.dev/v1"', 'apiVersion: "shapes.lumesof.dev/v2"')
        self._assertRefused(text, "apiVersion 'shapes.lumesof.dev/v2' has no schema")

    def test_missingApiVersionIsRefused(self) -> None:
        text = _edit(_shapeText("test"), 'apiVersion: "shapes.lumesof.dev/v1"\n', "")
        self._assertRefused(text, "apiVersion None has no schema")

    def test_wrongKindIsRefused(self) -> None:
        text = _edit(_shapeText("test"), 'kind: "ClusterShape"', 'kind: "NodeShape"')
        self._assertRefused(text, "kind", "'ClusterShape' was expected")

    def test_builtinLoadedUnderAnotherNameIsRefused(self) -> None:
        with self.assertRaises(ShapeError) as caught:
            cluster_shape._loadNamedShape(_shapeText("small"), source="shapes/test.yaml", name="test")
        self.assertEqual(caught.exception.source, "shapes/test.yaml")
        self.assertIn("metadata.name is 'small', but the shape was loaded as 'test'", caught.exception.reason)

    def test_unknownBuiltinNameIsRefused(self) -> None:
        with self.assertRaises(ShapeError) as caught:
            loadBuiltinShape("nope")
        self.assertEqual(caught.exception.source, "nope")
        self.assertIn("test, small, standard", caught.exception.reason)


@dataclasses.dataclass(frozen=True)
class _TypeRow:
    """One destination type (§5, §11): where it is, a literal of it, a literal that is not."""

    path: str
    scalarType: ScalarType
    literal: object
    canonical: object
    wrong: object
    wrongReason: str


# Every destination type of v1 at one of its fields. `string` and `boolean`
# have no v1 destination (§5); they are declared, and refused at a typed field.
_TYPE_ROWS = (
    _TypeRow("spec.controlPool.machineType", ScalarType.MACHINE_TYPE, "n2-standard-8", "n2-standard-8", 8, "expected machineType, got int"),
    _TypeRow("spec.controlPool.zones", ScalarType.INTEGER, 2, 2, "2", "expected integer, got str"),
    _TypeRow("spec.controlPool.nodesPerZone", ScalarType.INTEGER, 3, 3, True, "expected integer, got bool"),
    _TypeRow("spec.controlPool.kubelet.cpuManagerPolicy", ScalarType.CPU_MANAGER_POLICY, "static", "static", "dynamic", "'dynamic' is not a cpuManagerPolicy"),
    _TypeRow("spec.opnet.quorum", ScalarType.OPNET_QUORUM, "3/5", "3/5", "2/2", "'2/2' is not a opnetQuorum"),
    _TypeRow("spec.opnet.timing.reconnectAttemptDeadline", ScalarType.DURATION, "1500ms", "1500ms", "1.5s", "is not a duration"),
    _TypeRow("spec.opnet.timing.deliveryLease", ScalarType.DURATION, "120s", "2m", 120, "expected duration, got int"),
    _TypeRow("spec.flowDb.profile", ScalarType.FLOW_DB_PROFILE, "durable", "durable", "triple", "'triple' is not a flowDbProfile"),
    _TypeRow("spec.flowDb.storage.size", ScalarType.STORAGE_QUANTITY, "20480Mi", "20Gi", "0.5", "is not a whole number of bytes"),
    _TypeRow("spec.operators.autoProvisioning.maxCpu", ScalarType.CPU_QUANTITY, "0.5", "500m", 8, "expected cpuQuantity, got int"),
    _TypeRow("spec.operators.autoProvisioning.maxMemory", ScalarType.MEMORY_QUANTITY, "1Ki", "1024", "1Gb", "is not a quantity"),
    _TypeRow("spec.components.flowServer.requests.cpu", ScalarType.CPU_QUANTITY, "1", "1000m", "one", "is not a quantity"),
    _TypeRow("spec.components.flowServer.limits.memory", ScalarType.MEMORY_QUANTITY, "2Gi", str(2 * _GI), 2, "expected memoryQuantity, got int"),
    _TypeRow("spec.operators.gpus.0.type", ScalarType.GPU_TYPE, "nvidia-l4", "nvidia-l4", "", "a gpuType must not be empty"),
    _TypeRow("spec.operators.gpus.0.maxCount", ScalarType.INTEGER, 4, 4, 0, "below the minimum 1"),
    _TypeRow("spec.images.flowServer", ScalarType.OCI_IMAGE, "registry.example/team/service:release-1", "registry.example/team/service:release-1", "registry.example/team/service", "is not an ociImage"),
)

# A valid value of each type, for declaring a variable of that type.
_VALID_VALUE = {
    ScalarType.STRING: "500m",
    ScalarType.BOOLEAN: True,
    ScalarType.INTEGER: 2,
    ScalarType.CPU_QUANTITY: "500m",
    ScalarType.MEMORY_QUANTITY: "1Gi",
    ScalarType.STORAGE_QUANTITY: "10Gi",
    ScalarType.OCI_IMAGE: "registry.example/team/service:release-1",
    ScalarType.MACHINE_TYPE: "n2-standard-8",
    ScalarType.GPU_TYPE: "nvidia-l4",
    ScalarType.CPU_MANAGER_POLICY: "static",
    ScalarType.OPNET_QUORUM: "1/1",
    ScalarType.FLOW_DB_PROFILE: "ha",
    ScalarType.DURATION: "2s",
}


class TypesTest(_RefusalAssertions):
    """§11 per type: a positive literal, a positive compatible variable, a wrong-type case."""

    def _displayPath(self, path: str) -> str:
        return path.replace(".0.", "[0].")

    def test_aLiteralOfEachTypeLoadsCanonical(self) -> None:
        for row in _TYPE_ROWS:
            with self.subTest(path=row.path):
                document = _withGpu(_document())
                _setPath(document, row.path, row.literal)
                shape = _load(document)
                self.assertEqual(_getPath(shape, row.path), row.canonical)

    def test_aWrongTypeLiteralOfEachTypeIsRefused(self) -> None:
        for row in _TYPE_ROWS:
            with self.subTest(path=row.path):
                document = _withGpu(_document())
                _setPath(document, row.path, row.wrong)
                self._assertDocumentRefused(document, self._displayPath(row.path), row.wrongReason)

    def test_aCompatibleVariableOfEachTypeLoadsAndResolves(self) -> None:
        for row in _TYPE_ROWS:
            with self.subTest(path=row.path):
                document = _withGpu(_document())
                document["spec"]["variables"] = {"VALUE": {"type": row.scalarType.value, "value": row.literal}}
                _setPath(document, row.path, "$VALUE")
                shape = _load(document)
                self.assertEqual(_getPath(shape, row.path), Reference(provider=False, name="VALUE"))
                self.assertEqual(
                    shape.spec.variables, (VariableDeclaration(name="VALUE", type=row.scalarType, value=row.canonical),)
                )
                self.assertEqual(_getPath(resolveShape(shape), row.path), row.canonical)

    def test_aVariableOfAnyOtherTypeIsRefusedAtEachDestination(self) -> None:
        for row in _TYPE_ROWS:
            for otherType in ScalarType:
                if otherType is row.scalarType:
                    continue
                with self.subTest(path=row.path, variableType=otherType.value):
                    document = _withGpu(_document())
                    document["spec"]["variables"] = {
                        "OTHER": {"type": otherType.value, "value": _VALID_VALUE[otherType]}
                    }
                    _setPath(document, row.path, "$OTHER")
                    self._assertDocumentRefused(
                        document,
                        f"{self._displayPath(row.path)}: expected {row.scalarType.value}; "
                        f"variable OTHER has type {otherType.value}",
                    )

    def test_cpuFieldWithAStringVariableIsTheDesignsExample(self) -> None:
        document = _document()
        document["spec"]["variables"] = {"CONTROL_CPU": {"type": "string", "value": "500m"}}
        document["spec"]["components"]["flowServer"]["requests"]["cpu"] = "$CONTROL_CPU"
        self._assertDocumentRefused(
            document, "spec.components.flowServer.requests.cpu: expected cpuQuantity; variable CONTROL_CPU has type string"
        )

    def test_stringAndBooleanAreDeclarable(self) -> None:
        document = _document()
        document["spec"]["variables"] = {
            "NOTE": {"type": "string", "value": "hello"},
            "FLAG": {"type": "boolean", "value": False},
        }
        shape = _load(document)
        self.assertEqual(
            shape.spec.variables,
            (
                VariableDeclaration(name="FLAG", type=ScalarType.BOOLEAN, value=False),
                VariableDeclaration(name="NOTE", type=ScalarType.STRING, value="hello"),
            ),
        )

    def test_aDeclarationValueOfTheWrongTypeIsRefused(self) -> None:
        document = _document()
        document["spec"]["variables"] = {"ZONES": {"type": "integer", "value": "3"}}
        self._assertDocumentRefused(document, "spec.variables.ZONES.value", "expected integer, got str")

    def test_aDeclarationValueIsNeverAReference(self) -> None:
        # Literal-only: `$OTHER` is not interpreted, so it is not an integer.
        document = _document()
        document["spec"]["variables"] = {
            "OTHER": {"type": "integer", "value": 2},
            "ZONES": {"type": "integer", "value": "$OTHER"},
        }
        self._assertDocumentRefused(document, "spec.variables.ZONES.value", "expected integer, got str")

    def test_aJsonFloatIsNotAnInteger(self) -> None:
        document = _document()
        document["spec"]["controlPool"]["zones"] = 1.0
        self._assertDocumentRefused(document, "spec.controlPool.zones", "expected integer, got float")

    def test_aLiteralZeroZonesIsRefused(self) -> None:
        document = _document()
        document["spec"]["controlPool"]["zones"] = 0
        self._assertDocumentRefused(document, "spec.controlPool.zones: 0 is below the minimum 1")

    def test_overlongQuantityIsRefused(self) -> None:
        document = _document()
        document["spec"]["components"]["opnetSubstrate"]["requests"]["cpu"] = "9" * 5000
        self._assertDocumentRefused(document, "spec.components.opnetSubstrate.requests.cpu", "5000 characters long; at most 64")

    def test_sixtyFourDigitQuantityLoads(self) -> None:
        document = _document()
        document["spec"]["components"]["opnetSubstrate"]["requests"]["memory"] = "9" * 64
        self.assertEqual(_load(document).spec.components.opnetSubstrate.requests.memory, "9" * 64)

    def test_quantityWithTrailingNewlineIsRefused(self) -> None:
        document = _document()
        document["spec"]["components"]["opnetSubstrate"]["requests"]["cpu"] = "500m\n"
        self._assertDocumentRefused(document, "spec.components.opnetSubstrate.requests.cpu", "is not a quantity")


class ReferenceTest(_RefusalAssertions):
    """§6 and §11's reference rows: both authorities, names, declarations, sigil text."""

    def setUp(self) -> None:
        self.testText = _shapeText("test")

    def test_providerReferencesStaySymbols(self) -> None:
        shape = loadBuiltinShape("test")
        for role, symbol in STANDARD_IMAGE_SYMBOLS:
            with self.subTest(role=role):
                self.assertEqual(getattr(shape.spec.images, role), Reference(provider=True, name=symbol))
                self.assertEqual(getattr(resolveShape(shape).spec.images, role), Reference(provider=True, name=symbol))

    def test_userReferenceToAnUndeclaredNameIsRefused(self) -> None:
        document = _document()
        document["spec"]["controlPool"]["zones"] = "$ZONES"
        self._assertDocumentRefused(document, "spec.controlPool.zones: expected integer; variable ZONES is not declared")

    def test_unknownProviderNameIsRefused(self) -> None:
        document = _document()
        document["spec"]["images"]["flowServer"] = "$$LUMESOF_NOPE"
        self._assertDocumentRefused(
            document, "spec.images.flowServer: expected ociImage; provider variable LUMESOF_NOPE is not registered"
        )

    def test_providerSymbolMustHaveTheDestinationsType(self) -> None:
        registry = {**STANDARD_PROVIDER_REGISTRY, "LUMESOF_ZONES": ScalarType.INTEGER}
        document = _document()
        document["spec"]["controlPool"]["zones"] = "$$LUMESOF_ZONES"
        shape = _load(document, providerRegistry=registry)
        self.assertEqual(shape.spec.controlPool.zones, Reference(provider=True, name="LUMESOF_ZONES"))
        # The standard registry does not know it.
        self._assertDocumentRefused(document, "provider variable LUMESOF_ZONES is not registered")
        # And an integer symbol cannot fill an image.
        document = _document()
        document["spec"]["images"]["flowServer"] = "$$LUMESOF_ZONES"
        self._assertDocumentRefused(
            document,
            "spec.images.flowServer: expected ociImage; provider variable LUMESOF_ZONES has type integer",
            providerRegistry=registry,
        )

    def test_aRegistryWithoutTheImageSymbolsRefusesTheBuiltins(self) -> None:
        self._assertRefused(self.testText, "provider variable LUMESOF_FLOW_SERVER is not registered", providerRegistry={})

    def test_nameLengthSixtyFourIsAcceptedAndSixtyFiveRefused(self) -> None:
        name64 = "Z" * 64
        document = _document()
        document["spec"]["variables"] = {name64: {"type": "integer", "value": 2}}
        document["spec"]["controlPool"]["zones"] = f"${name64}"
        self.assertEqual(_load(document).spec.controlPool.zones, Reference(provider=False, name=name64))
        name65 = "Z" * 65
        document = _document()
        document["spec"]["controlPool"]["zones"] = f"${name65}"
        self._assertDocumentRefused(document, "spec.controlPool.zones", "is not a reference", "interpolation")
        document = _document()
        document["spec"]["variables"] = {name65: {"type": "integer", "value": 2}}
        self._assertDocumentRefused(document, "spec.variables", "does not match")

    def test_reservedNamesCannotBeDeclared(self) -> None:
        document = _document()
        document["spec"]["variables"] = {
            "LUMESOF_FLOW_SERVER": {"type": "ociImage", "value": "registry.example/team/service:release-1"}
        }
        self._assertDocumentRefused(document, "spec.variables.LUMESOF_FLOW_SERVER", "cannot declare or bind a provider variable")
        document["spec"]["variables"] = {"LUMESOF_ANYTHING": {"type": "integer", "value": 1}}
        self._assertDocumentRefused(document, "spec.variables.LUMESOF_ANYTHING", "reserved")
        # A registered provider name is reserved whatever it is called.
        document["spec"]["variables"] = {"REGION_ZONES": {"type": "integer", "value": 1}}
        self._assertDocumentRefused(
            document, "spec.variables.REGION_ZONES", "is a provider name", providerRegistry={"REGION_ZONES": ScalarType.INTEGER}
        )

    def test_everyQuoteStyleAndJsonIsAReference(self) -> None:
        withDeclaration = _edit(
            self.testText,
            "spec:\n",
            'spec:\n  variables:\n    CONTROL_CPU:\n      type: "cpuQuantity"\n      value: "300m"\n',
        )
        old = 'requests: {cpu: "200m", memory: "512Mi"}'
        double = _edit(withDeclaration, old, 'requests: {cpu: "$CONTROL_CPU", memory: "512Mi"}')
        single = _edit(withDeclaration, old, "requests: {cpu: '$CONTROL_CPU', memory: \"512Mi\"}")
        shapes = [loadShapeDocument(text, source=_SOURCE) for text in (double, single)]
        document = yaml.safe_load(double)
        shapes.append(_load(document))
        for shape in shapes:
            self.assertEqual(shape.spec.components.flowServer.requests.cpu, Reference(provider=False, name="CONTROL_CPU"))
        self.assertEqual(len({shapeHash(shape) for shape in shapes}), 1)

    def test_sigilTextInLiteralOnlyFieldsStaysLiteral(self) -> None:
        document = _document()
        document["metadata"]["description"] = "$X and $$Y"
        document["spec"]["variables"] = {"NOTE": {"type": "string", "value": "$X"}}
        shape = _load(document)
        self.assertEqual(shape.metadata.description, "$X and $$Y")
        self.assertEqual(shape.spec.variables[0].value, "$X")

    def test_literalSigilTextReachesAFieldOnlyThroughAVariable(self) -> None:
        document = _document()
        document["spec"]["variables"] = {"MACHINE": {"type": "machineType", "value": "$X"}}
        document["spec"]["controlPool"]["machineType"] = "$MACHINE"
        shape = _load(document)
        self.assertEqual(resolveShape(shape).spec.controlPool.machineType, "$X")
        reloaded = loadShapeDocument(canonicalDocument(shape), source="stored")
        self.assertEqual(reloaded, shape)
        self.assertEqual(resolveShape(reloaded).spec.controlPool.machineType, "$X")

    def test_interpolationIsRefused(self) -> None:
        document = _document()
        document["spec"]["variables"] = {"TAG": {"type": "string", "value": "release-1"}}
        document["spec"]["images"]["flowServer"] = "registry.example/app:$TAG"
        self._assertDocumentRefused(document, "spec.images.flowServer", "interpolation is not supported")

    def test_aReferenceInMetadataNameIsRefused(self) -> None:
        document = _document()
        document["metadata"]["name"] = "$NAME"
        self._assertDocumentRefused(document, "metadata.name", "does not match")


class StorageTest(_RefusalAssertions):
    """§5 and §11's storage vector."""

    def test_equivalentSpellingsAreOneCanonicalValueAndHash(self) -> None:
        hashes = set()
        for spelling in ("10Gi", "10240Mi", "10485760Ki", "10737418240"):
            with self.subTest(spelling=spelling):
                document = _document()
                document["spec"]["flowDb"]["storage"]["size"] = spelling
                shape = _load(document)
                self.assertEqual(shape.spec.flowDb.storage.size, "10Gi")
                hashes.add(shapeHash(shape))
        self.assertEqual(hashes, {shapeHash(loadBuiltinShape("test"))})

    def test_yamlSpellingOfTenTwoFortyMiHashesAsTheBuiltin(self) -> None:
        text = _edit(_shapeText("test"), 'size: "10Gi"', 'size: "10240Mi"')
        self.assertEqual(shapeHash(loadShapeDocument(text, source=_SOURCE)), shapeHash(loadBuiltinShape("test")))

    def test_fractionalBytesAreRefused(self) -> None:
        for spelling in ("0.5", "1500m"):
            with self.subTest(spelling=spelling):
                document = _document()
                document["spec"]["flowDb"]["storage"]["size"] = spelling
                self._assertDocumentRefused(document, "spec.flowDb.storage.size", "is not a whole number of bytes")

    def test_unitSelectionAndBase10Fallback(self) -> None:
        for spelling, canonical in (("1536Mi", "1536Mi"), ("1G", "1000000000"), ("2048Ki", "2Mi"), ("1000", "1000")):
            with self.subTest(spelling=spelling):
                document = _document()
                document["spec"]["flowDb"]["storage"]["size"] = spelling
                self.assertEqual(_load(document).spec.flowDb.storage.size, canonical)


class ResolveTest(_RefusalAssertions):
    """`resolveShape`: substitution, bounds after substitution, idempotence."""

    def _zonesFromVariable(self, value: int) -> dict:
        document = _document("small")
        document["spec"]["variables"] = {"Z": {"type": "integer", "value": value}}
        document["spec"]["controlPool"]["zones"] = "$Z"
        return document

    def test_resolveSubstitutesUserValuesAndKeepsProviderSymbols(self) -> None:
        shape = _load(self._zonesFromVariable(3))
        resolved = resolveShape(shape)
        self.assertEqual(shape.spec.controlPool.zones, Reference(provider=False, name="Z"))
        self.assertEqual(resolved.spec.controlPool.zones, 3)
        self.assertEqual(resolved.spec.variables, ())
        self.assertTrue(resolved.resolved)
        self.assertFalse(shape.resolved)
        self.assertEqual(resolved.spec.images.flowServer, Reference(provider=True, name="LUMESOF_FLOW_SERVER"))
        # Everything else is as loaded.
        self.assertEqual(resolved.spec.components, shape.spec.components)
        self.assertIs(resolveShape(resolved), resolved)

    def test_zonesFromAnIntegerVariableZeroIsRefused(self) -> None:
        # §11: "`zones` is an integer variable `0` | refuse: bound". A shape
        # that loads always resolves, so the load refuses it, naming the path.
        self._assertDocumentRefused(
            self._zonesFromVariable(0), "spec.controlPool.zones: 0 (variable Z) is below the minimum 1"
        )

    def test_resolveReChecksBoundsOnASymbolicShape(self) -> None:
        # The same bound on a symbolic model built without the loader.
        shape = _load(self._zonesFromVariable(3))
        zero = dataclasses.replace(
            shape,
            spec=dataclasses.replace(
                shape.spec, variables=(VariableDeclaration(name="Z", type=ScalarType.INTEGER, value=0),)
            ),
        )
        with self.assertRaises(ShapeError) as caught:
            resolveShape(zero)
        logging.info("refused: %s", caught.exception)
        self.assertIn("spec.controlPool.zones: 0 (variable Z) is below the minimum 1", str(caught.exception))

    def test_gpuMaxCountFromAVariableZeroIsRefused(self) -> None:
        document = _withGpu(_document())
        document["spec"]["variables"] = {"N": {"type": "integer", "value": 0}}
        document["spec"]["operators"]["gpus"][0]["maxCount"] = "$N"
        self._assertDocumentRefused(document, "spec.operators.gpus[0].maxCount: 0 (variable N) is below the minimum 1")

    def test_readingAQuantityOfAnUnresolvedReferenceFails(self) -> None:
        document = _document()
        document["spec"]["variables"] = {"CPU": {"type": "cpuQuantity", "value": "2"}}
        document["spec"]["components"]["flowServer"]["requests"]["cpu"] = "$CPU"
        shape = _load(document)
        with self.assertRaises(ValueError) as caught:
            shape.spec.components.flowServer.requests.cpuMillicores()
        self.assertIn("read a resolved shape", str(caught.exception))
        self.assertEqual(resolveShape(shape).spec.components.flowServer.requests.cpuMillicores(), 2000)


class OpnetTimingTest(_RefusalAssertions):
    """`spec.opnet.timing` (CLUSTER_SHAPE_SCHEMA_DESIGN.md §4.3): optional, closed, typed `duration`."""

    def test_absentTimingLeavesBothFieldsUnset(self) -> None:
        document = _document("small")
        del document["spec"]["opnet"]["timing"]
        timing = _load(document).spec.opnet.timing
        self.assertEqual((timing.reconnectAttemptDeadline, timing.deliveryLease), (None, None))
        self.assertIsNone(timing.reconnectAttemptDeadlineMillis())
        self.assertIsNone(timing.deliveryLeaseMillis())

    def test_eachFieldIsOptionalOnItsOwn(self) -> None:
        document = _document("small")
        document["spec"]["opnet"]["timing"] = {"reconnectAttemptDeadline": "750ms"}
        timing = _load(document).spec.opnet.timing
        self.assertEqual((timing.reconnectAttemptDeadline, timing.deliveryLease), ("750ms", None))
        document["spec"]["opnet"]["timing"] = {"deliveryLease": "20s"}
        timing = _load(document).spec.opnet.timing
        self.assertEqual((timing.reconnectAttemptDeadline, timing.deliveryLease), (None, "20s"))

    def test_emptyTimingObjectIsAccepted(self) -> None:
        document = _document("small")
        document["spec"]["opnet"]["timing"] = {}
        self.assertEqual(_load(document).spec.opnet.timing, cluster_shape.OpnetTiming())

    def test_timingIsNormalised(self) -> None:
        document = _document("small")
        document["spec"]["opnet"]["timing"] = {"reconnectAttemptDeadline": "2000ms", "deliveryLease": "60s"}
        timing = _load(document).spec.opnet.timing
        self.assertEqual((timing.reconnectAttemptDeadline, timing.deliveryLease), ("2s", "1m"))

    def test_unknownTimingFieldIsRefused(self) -> None:
        document = _document("small")
        document["spec"]["opnet"]["timing"]["electionTimeout"] = "2s"
        self._assertDocumentRefused(document, "spec.opnet.timing", "'electionTimeout' was unexpected")

    def test_timingThatIsNotAnObjectIsRefused(self) -> None:
        document = _document("small")
        document["spec"]["opnet"]["timing"] = "2s"
        self._assertDocumentRefused(document, "spec.opnet.timing", "is not of type 'object'")

    def test_malformedDurationsAreRefusedNamingThePath(self) -> None:
        for field in ("reconnectAttemptDeadline", "deliveryLease"):
            for value in ("0s", "2", "1.5s", "2h"):
                with self.subTest(field=field, value=value):
                    document = _document("small")
                    document["spec"]["opnet"]["timing"][field] = value
                    self._assertDocumentRefused(document, f"spec.opnet.timing.{field}", "is not a duration")

    def test_durationsAtTheirBoundsAreAccepted(self) -> None:
        document = _document("small")
        document["spec"]["opnet"]["timing"] = {"reconnectAttemptDeadline": "500ms", "deliveryLease": "3s"}
        timing = _load(document).spec.opnet.timing
        self.assertEqual((timing.reconnectAttemptDeadlineMillis(), timing.deliveryLeaseMillis()), (500, 3000))
        document["spec"]["opnet"]["timing"] = {"reconnectAttemptDeadline": "60s", "deliveryLease": "600s"}
        timing = _load(document).spec.opnet.timing
        self.assertEqual((timing.reconnectAttemptDeadlineMillis(), timing.deliveryLeaseMillis()), (60_000, 600_000))

    def test_durationsOutsideTheirBoundsAreRefused(self) -> None:
        for field, value, reason in (
            ("reconnectAttemptDeadline", "499ms", "499ms is below the minimum 500ms"),
            ("reconnectAttemptDeadline", "61s", "61s is above the maximum 1m"),
            ("deliveryLease", "2999ms", "2999ms is below the minimum 3s"),
            ("deliveryLease", "601s", "601s is above the maximum 10m"),
        ):
            with self.subTest(field=field, value=value):
                document = _document("small")
                document["spec"]["opnet"]["timing"][field] = value
                self._assertDocumentRefused(document, f"spec.opnet.timing.{field}: {reason}")

    def test_durationVariableOutsideItsBoundsIsRefused(self) -> None:
        document = _document("small")
        document["spec"]["variables"] = {"LEASE": {"type": "duration", "value": "2s"}}
        document["spec"]["opnet"]["timing"]["deliveryLease"] = "$LEASE"
        self._assertDocumentRefused(
            document, "spec.opnet.timing.deliveryLease: 2s (variable LEASE) is below the minimum 3s"
        )

    def test_nativeNumberIsRefused(self) -> None:
        document = _document("small")
        document["spec"]["opnet"]["timing"]["reconnectAttemptDeadline"] = 2000
        self._assertDocumentRefused(document, "spec.opnet.timing.reconnectAttemptDeadline", "expected duration")

    def test_unquotedYamlDurationIsRefused(self) -> None:
        text = _edit(_shapeText("small"), 'reconnectAttemptDeadline: "500ms"', "reconnectAttemptDeadline: 500ms")
        self._assertRefused(text, "string values must be quoted", "spec.opnet.timing.reconnectAttemptDeadline")

    def test_durationVariableIsResolved(self) -> None:
        document = _document("small")
        document["spec"]["variables"] = {"DEADLINE": {"type": "duration", "value": "3000ms"}}
        document["spec"]["opnet"]["timing"]["reconnectAttemptDeadline"] = "$DEADLINE"
        shape = _load(document)
        self.assertEqual(shape.spec.opnet.timing.reconnectAttemptDeadline, Reference(provider=False, name="DEADLINE"))
        self.assertEqual(resolveShape(shape).spec.opnet.timing.reconnectAttemptDeadlineMillis(), 3000)

    def test_variableOfAnotherTypeIsRefused(self) -> None:
        document = _document("small")
        document["spec"]["variables"] = {"ZONES": {"type": "integer", "value": 3}}
        document["spec"]["opnet"]["timing"]["deliveryLease"] = "$ZONES"
        self._assertDocumentRefused(
            document, "spec.opnet.timing.deliveryLease", "expected duration; variable ZONES has type integer"
        )

    def test_absentTimingKeepsTheHashOfAShapeWithoutIt(self) -> None:
        # A shape stored before `timing` existed hashes as it did: absent fields
        # are not materialised into the canonical form.
        document = _document("small")
        del document["spec"]["opnet"]["timing"]
        shape = _load(document)
        self.assertNotIn("timing", json.loads(canonicalDocument(shape))["spec"]["opnet"])
        document["spec"]["opnet"]["timing"] = {}
        self.assertEqual(shapeHash(_load(document)), shapeHash(shape))

    def test_timingChangesTheHashAndRoundTrips(self) -> None:
        document = _document("small")
        withTiming = _load(document)
        del document["spec"]["opnet"]["timing"]
        self.assertNotEqual(shapeHash(withTiming), shapeHash(_load(document)))
        canonical = json.loads(canonicalDocument(withTiming))
        self.assertEqual(canonical["spec"]["opnet"]["timing"], {"reconnectAttemptDeadline": "500ms", "deliveryLease": "15s"})
        self.assertEqual(loadShapeDocument(canonicalDocument(withTiming), source="stored"), withTiming)


class BuiltinShapeTest(unittest.TestCase):
    """The checked-in shapes, loaded by name through runfiles, hold the shapes design §5's values."""

    def test_builtinNamesAndDefault(self) -> None:
        self.assertEqual(BUILTIN_SHAPE_NAMES, ("test", "small", "standard"))
        self.assertEqual(DEFAULT_SHAPE_NAME, "test")
        for name in BUILTIN_SHAPE_NAMES:
            shape = loadBuiltinShape(name)
            self.assertEqual(shape.metadata.name, name)
            self.assertEqual((shape.spec.variables, shape.spec.extensions), ((), ()))
            for role, symbol in STANDARD_IMAGE_SYMBOLS:
                self.assertEqual(getattr(shape.spec.images, role), Reference(provider=True, name=symbol))

    def test_testShape(self) -> None:
        shape = loadBuiltinShape("test")
        spec = shape.spec
        self.assertEqual(shape.metadata.description, "trying things out, not production")
        self.assertEqual(
            (spec.controlPool.machineType, spec.controlPool.zones, spec.controlPool.nodesPerZone),
            ("e2-standard-4", 1, 1),
        )
        self.assertEqual(spec.controlPool.kubelet.cpuManagerPolicy, "none")
        self.assertEqual(spec.opnet.quorum, "1/1")
        self.assertEqual(spec.opnet.timing.reconnectAttemptDeadlineMillis(), 1000)
        self.assertEqual(spec.opnet.timing.deliveryLeaseMillis(), 15_000)
        self.assertEqual((spec.flowDb.profile, spec.flowDb.storage.size), ("single", "10Gi"))
        self.assertEqual(spec.operators.autoProvisioning.maxCpuMillicores(), 16_000)
        self.assertEqual(spec.operators.autoProvisioning.maxMemoryBytes(), 64 * _GI)
        self.assertEqual(spec.operators.defaultResources.requests.cpuMillicores(), 250)
        self.assertEqual(spec.operators.defaultResources.limits.memoryBytes(), 1 * _GI)
        self.assertEqual(spec.operators.gpus, ())
        substrate = spec.components.opnetSubstrate
        self.assertEqual((substrate.requests.cpu, substrate.requests.memoryBytes()), ("500m", 4 * _GI))
        self.assertEqual((substrate.limits.cpu, substrate.limits.memoryBytes()), ("2000m", 6 * _GI))
        self.assertEqual(spec.components.securityController.requests.cpuMillicores(), 100)
        self.assertEqual(spec.components.flowServer.requests.cpuMillicores(), 200)

    def test_smallShape(self) -> None:
        spec = loadBuiltinShape("small").spec
        self.assertEqual(
            (spec.controlPool.machineType, spec.controlPool.zones, spec.controlPool.nodesPerZone),
            ("n2-highmem-4", 3, 1),
        )
        self.assertEqual(spec.controlPool.kubelet.cpuManagerPolicy, "none")
        self.assertEqual(spec.opnet.quorum, "2/3")
        self.assertEqual(spec.opnet.timing.reconnectAttemptDeadlineMillis(), 500)
        self.assertEqual(spec.opnet.timing.deliveryLeaseMillis(), 15_000)
        self.assertEqual((spec.flowDb.profile, spec.flowDb.storage.size), ("durable", "25Gi"))
        self.assertEqual(spec.operators.autoProvisioning.maxCpuMillicores(), 1_024_000)
        self.assertEqual(spec.operators.autoProvisioning.maxMemoryBytes(), 4 * _TI)
        substrate = spec.components.opnetSubstrate
        self.assertEqual((substrate.requests.cpuMillicores(), substrate.requests.memoryBytes()), (1000, 16 * _GI))
        self.assertEqual((substrate.limits.cpuMillicores(), substrate.limits.memoryBytes()), (2000, 24 * _GI))
        self.assertEqual(spec.components.flowDb.requests.memoryBytes(), 2 * _GI)
        self.assertEqual(spec.components.clusterApiGateway.limits.cpuMillicores(), 1000)

    def test_standardShape(self) -> None:
        spec = loadBuiltinShape("standard").spec
        self.assertEqual(
            (spec.controlPool.machineType, spec.controlPool.zones, spec.controlPool.nodesPerZone),
            ("n2-highmem-16", 3, 1),
        )
        self.assertEqual(spec.controlPool.kubelet.cpuManagerPolicy, "static")
        self.assertEqual(spec.opnet.quorum, "2/3")
        self.assertEqual(spec.opnet.timing.reconnectAttemptDeadline, "500ms")
        self.assertEqual(spec.opnet.timing.reconnectAttemptDeadlineMillis(), 500)
        self.assertEqual(spec.opnet.timing.deliveryLeaseMillis(), 10_000)
        self.assertEqual((spec.flowDb.profile, spec.flowDb.storage.size), ("ha", "100Gi"))
        self.assertEqual(spec.operators.autoProvisioning.maxCpuMillicores(), 8_192_000)
        self.assertEqual(spec.operators.autoProvisioning.maxMemoryBytes(), 32 * _TI)
        defaults = spec.operators.defaultResources
        self.assertEqual((defaults.requests.cpuMillicores(), defaults.requests.memoryBytes()), (1000, 2 * _GI))
        self.assertEqual((defaults.limits.cpuMillicores(), defaults.limits.memoryBytes()), (4000, 8 * _GI))
        # Guaranteed with an integer CPU (shapes design §6.5): requests equal limits, 12 whole cores.
        substrate = spec.components.opnetSubstrate
        self.assertEqual(substrate.requests, substrate.limits)
        self.assertEqual((substrate.requests.cpuMillicores(), substrate.requests.memoryBytes()), (12_000, 48 * _GI))
        self.assertEqual(spec.components.securityController.limits.cpuMillicores(), 1000)

    def test_builtinRoundTripsThroughItsCanonicalDocument(self) -> None:
        for name in BUILTIN_SHAPE_NAMES:
            shape = loadBuiltinShape(name)
            reloaded = loadShapeDocument(canonicalDocument(shape), source=f"stored {name}")
            self.assertEqual(reloaded, shape)
            self.assertEqual(shapeHash(reloaded), shapeHash(shape))

    def test_builtinHashesDiffer(self) -> None:
        hashes = {shapeHash(loadBuiltinShape(name)) for name in BUILTIN_SHAPE_NAMES}
        self.assertEqual(len(hashes), 3)


class CanonicalFormTest(unittest.TestCase):
    """§10: what does not change the hash, and what does."""

    def setUp(self) -> None:
        self.standardText = _shapeText("standard")
        self.standard = loadShapeDocument(self.standardText, source="standard.yaml")
        self.standardHash = shapeHash(self.standard)

    def _hash(self, text: str) -> str:
        return shapeHash(loadShapeDocument(text, source="variant"))

    def _withControlCpu(self, value: str) -> dict:
        document = _document("standard")
        document["spec"]["variables"] = {"CONTROL_CPU": {"type": "cpuQuantity", "value": value}}
        document["spec"]["components"]["flowServer"]["requests"]["cpu"] = "$CONTROL_CPU"
        return document

    def test_canonicalDocumentIsSortedCompactAsciiWithDefaultsMaterialised(self) -> None:
        canonical = canonicalDocument(self.standard)
        reparsed = json.loads(canonical)
        self.assertEqual(json.dumps(reparsed, sort_keys=True, separators=(",", ":"), ensure_ascii=True), canonical)
        self.assertEqual(reparsed["apiVersion"], "shapes.lumesof.dev/v1")
        self.assertNotIn("resolved", reparsed)
        self.assertEqual(reparsed["spec"]["variables"], {})
        self.assertEqual(reparsed["spec"]["extensions"], {})
        self.assertEqual(reparsed["spec"]["controlPool"]["kubelet"], {"cpuManagerPolicy": "static"})
        self.assertEqual(reparsed["spec"]["operators"]["gpus"], [])
        self.assertEqual(reparsed["spec"]["flowDb"], {"profile": "ha", "storage": {"size": "100Gi"}})
        self.assertEqual(reparsed["spec"]["operators"]["autoProvisioning"], {"maxCpu": "8192000m", "maxMemory": str(32 * _TI)})
        self.assertEqual(reparsed["spec"]["components"]["flowDb"]["requests"], {"cpu": "500m", "memory": str(4 * _GI)})
        self.assertEqual(
            reparsed["spec"]["images"], {role: f"$${symbol}" for role, symbol in STANDARD_IMAGE_SYMBOLS}
        )

    def test_hashIsSha256OfCanonicalBytes(self) -> None:
        expected = hashlib.sha256(canonicalDocument(self.standard).encode("ascii")).hexdigest()
        self.assertEqual(self.standardHash, expected)
        self.assertRegex(self.standardHash, r"^[0-9a-f]{64}$")

    def test_keyOrderCommentsQuoteStyleAndJsonDoNotChangeTheHash(self) -> None:
        document = yaml.safe_load(self.standardText)
        reordered = yaml.dump(_reversedKeys(document), Dumper=_QuotedDumper, sort_keys=False, default_flow_style=False)
        self.assertNotEqual(reordered.splitlines()[0], self.standardText.splitlines()[0])
        withComments = "# a leading comment\n" + self.standardText.replace(
            '  flowDb:\n    profile: "ha"\n', '  flowDb:  # the Flow database\n    profile: "ha"  # three instances\n'
        )
        singleQuoted = self.standardText.replace('"', "'")
        asJson = json.dumps(document, indent=2)
        self.assertTrue(asJson.startswith("{"))
        for variant in (reordered, withComments, singleQuoted, asJson):
            self.assertEqual(self._hash(variant), self.standardHash)

    def test_omittedAndExplicitDefaultsHashAlike(self) -> None:
        document = _document("test")
        document["spec"]["variables"] = {}
        document["spec"]["extensions"] = {}
        document["spec"]["operators"]["gpus"] = []
        document["spec"]["controlPool"]["kubelet"] = {"cpuManagerPolicy": "none"}
        emptyKubelet = _document("test")
        emptyKubelet["spec"]["controlPool"]["kubelet"] = {}
        testHash = shapeHash(loadBuiltinShape("test"))
        self.assertEqual(shapeHash(_load(document)), testHash)
        self.assertEqual(shapeHash(_load(emptyKubelet)), testHash)
        self.assertIn('"kubelet":{"cpuManagerPolicy":"none"}', canonicalDocument(loadBuiltinShape("test")))

    def test_equivalentQuantitySpellingsDoNotChangeTheHash(self) -> None:
        text = _edit(self.standardText, 'limits: {cpu: "4", memory: "8Gi"}', 'limits: {cpu: "4000m", memory: "8192Mi"}')
        text = _edit(text, 'maxMemory: "32Ti"', 'maxMemory: "32768Gi"')
        text = _edit(text, 'maxCpu: "8192"', 'maxCpu: "8192.0"')
        text = _edit(text, 'size: "100Gi"', 'size: "102400Mi"')
        self.assertEqual(self._hash(text), self.standardHash)

    def test_oneValueChangedChangesTheHash(self) -> None:
        self.assertNotEqual(self._hash(_edit(self.standardText, "nodesPerZone: 1", "nodesPerZone: 2")), self.standardHash)
        self.assertNotEqual(
            self._hash(_edit(self.standardText, 'description: "production, serious jobs"', 'description: "production"')),
            self.standardHash,
        )
        self.assertNotEqual(self._hash(_edit(self.standardText, 'size: "100Gi"', 'size: "101Gi"')), self.standardHash)

    def test_userValueChangesTheHashUnlessItIsTheSameNormalisedValue(self) -> None:
        base = shapeHash(_load(self._withControlCpu("500m")))
        self.assertEqual(shapeHash(_load(self._withControlCpu("0.5"))), base)
        self.assertNotEqual(shapeHash(_load(self._withControlCpu("750m"))), base)

    def test_canonicalJsonWithAUserReferenceReparsesToTheSameModelAndHash(self) -> None:
        shape = _load(self._withControlCpu("500m"))
        canonical = canonicalDocument(shape)
        self.assertIn('"cpu":"$CONTROL_CPU"', canonical)
        self.assertIn('"variables":{"CONTROL_CPU":{"type":"cpuQuantity","value":"500m"}}', canonical)
        reloaded = loadShapeDocument(canonical, source="stored")
        self.assertEqual(reloaded, shape)
        self.assertEqual(shapeHash(reloaded), shapeHash(shape))

    def test_renamingAVariableChangesTheHash(self) -> None:
        original = _load(self._withControlCpu("500m"))
        renamed = self._withControlCpu("500m")
        renamed["spec"]["variables"] = {"FLOW_CPU": renamed["spec"]["variables"]["CONTROL_CPU"]}
        renamed["spec"]["components"]["flowServer"]["requests"]["cpu"] = "$FLOW_CPU"
        renamedShape = _load(renamed)
        self.assertEqual(resolveShape(renamedShape), resolveShape(original))
        self.assertNotEqual(shapeHash(renamedShape), shapeHash(original))

    def test_movingAValueBetweenALiteralAndAVariableChangesTheHash(self) -> None:
        literal = _document("standard")
        literal["spec"]["components"]["flowServer"]["requests"]["cpu"] = "500m"
        literalShape = _load(literal)
        variableShape = _load(self._withControlCpu("500m"))
        self.assertEqual(resolveShape(literalShape), resolveShape(variableShape))
        self.assertNotEqual(shapeHash(literalShape), shapeHash(variableShape))

    def test_providerSymbolsAreNeverExpandedIntoTheCanonicalForm(self) -> None:
        canonical = canonicalDocument(self.standard)
        self.assertIn('"flowServer":"$$LUMESOF_FLOW_SERVER"', canonical)
        self.assertNotIn("sha256:", canonical)

    def test_aResolvedShapeIsNeverHashedOrStored(self) -> None:
        resolved = resolveShape(self.standard)
        with self.assertRaises(ValueError) as caught:
            canonicalDocument(resolved)
        self.assertIn("resolved view", str(caught.exception))
        with self.assertRaises(ValueError):
            shapeHash(resolved)

    def test_fractionalCpuRoundsExactly(self) -> None:
        # 2.007 * 1000 in binary floating point is 2007.0000000000002, which a
        # float-based ceiling turns into 2008m.
        text = _edit(self.standardText, '    flowServer:\n      requests: {cpu: "500m"', '    flowServer:\n      requests: {cpu: "2.007"')
        shape = loadShapeDocument(text, source="variant")
        self.assertEqual(shape.spec.components.flowServer.requests.cpu, "2007m")
        spelledInMillicores = _edit(
            self.standardText, '    flowServer:\n      requests: {cpu: "500m"', '    flowServer:\n      requests: {cpu: "2007m"'
        )
        self.assertEqual(shapeHash(shape), self._hash(spelledInMillicores))

    def test_quantitiesRoundUp(self) -> None:
        text = _edit(
            self.standardText,
            '    securityController:\n      requests: {cpu: "250m", memory: "512Mi"}',
            '    securityController:\n      requests: {cpu: "0.0001", memory: "1.5"}',
        )
        shape = loadShapeDocument(text, source="variant")
        self.assertEqual(shape.spec.components.securityController.requests.cpu, "1m")
        self.assertEqual(shape.spec.components.securityController.requests.memory, "2")

    def test_largeQuantitiesAreExact(self) -> None:
        # 2^60 * 7 + a fraction: past float's 53-bit mantissa, exact in Decimal.
        text = _edit(self.standardText, 'maxMemory: "32Ti"', 'maxMemory: "7.000000000000000001Ei"')
        shape = loadShapeDocument(text, source="variant")
        self.assertEqual(shape.spec.operators.autoProvisioning.maxMemoryBytes(), 7 * 2**60 + 2)

    def test_nonAsciiDescriptionIsEscaped(self) -> None:
        text = _edit(self.standardText, 'description: "production, serious jobs"', 'description: "Produktion für Läufe ✓"')
        shape = loadShapeDocument(text, source="variant")
        canonical = canonicalDocument(shape)
        self.assertIn('"description":"Produktion f\\u00fcr L\\u00e4ufe \\u2713"', canonical)
        canonical.encode("ascii")
        self.assertEqual(loadShapeDocument(canonical, source="stored").metadata.description, "Produktion für Läufe ✓")

    def test_nonBmpDescriptionRoundTrips(self) -> None:
        # The canonical form writes U+1F680 as the surrogate pair 🚀;
        # read back it must be one character again, not two lone surrogates.
        for spelling in ('"fast \U0001F680"', '"fast \\U0001F680"'):
            text = _edit(self.standardText, 'description: "production, serious jobs"', f"description: {spelling}")
            shape = loadShapeDocument(text, source="variant")
            self.assertEqual(shape.metadata.description, "fast \U0001F680")
            canonical = canonicalDocument(shape)
            self.assertIn('"description":"fast \\ud83d\\ude80"', canonical)
            reloaded = loadShapeDocument(canonical, source="stored")
            self.assertEqual(reloaded, shape)
            self.assertEqual(reloaded.metadata.description.encode("utf-8"), "fast \U0001F680".encode("utf-8"))
            self.assertEqual(shapeHash(reloaded), shapeHash(shape))


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    unittest.main()
