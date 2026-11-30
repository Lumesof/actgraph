"""Tests for Schema v1's typed scalars, references and quote-preserving YAML (shape_types.py).

Pure functions against real PyYAML; nothing is faked.
"""

import copy
import dataclasses
import json
import logging
import pickle
import unittest

from lumecode.actgraph.cluster import cluster_shape
from lumecode.actgraph.cluster.shape_types import (
    Reference,
    ScalarType,
    ShapeError,
    YamlString,
    classifyReferenceCapable,
    loadYamlPreservingQuotes,
    parseLiteral,
    parseReference,
    durationMillis,
    storageBytes,
    unquotedStringValues,
)

_SOURCE = "test.yaml"
_PATH = "spec.field"
_DIGEST = "sha256:" + "0123456789abcdef" * 4
_NOT_A_QUANTITY = (
    "is not a quantity: expected a decimal number with an optional suffix (m, k, M, G, T, P, E, Ki, Mi, Gi, Ti, Pi, Ei)"
)


def _parse(scalarType: ScalarType, value: object) -> object:
    return parseLiteral(scalarType, value, source=_SOURCE, path=_PATH)


class _RefusalMixin(unittest.TestCase):
    def _assertRefused(self, scalarType: ScalarType, value: object, *fragments: str) -> ShapeError:
        with self.assertRaises(ShapeError) as caught:
            _parse(scalarType, value)
        error = caught.exception
        logging.info("refused %s %r: %s", scalarType.value, value, error)
        self.assertEqual(error.source, _SOURCE)
        self.assertTrue(error.reason.startswith(f"{_PATH}: "), error.reason)
        for fragment in fragments:
            self.assertIn(fragment, error.reason)
        return error


class ScalarTypeRegistryTest(unittest.TestCase):
    def test_registryIsExactlyTheThirteenDesignTypes(self) -> None:
        self.assertEqual(
            {scalarType.value for scalarType in ScalarType},
            {
                "string",
                "boolean",
                "integer",
                "cpuQuantity",
                "memoryQuantity",
                "ociImage",
                "machineType",
                "gpuType",
                "cpuManagerPolicy",
                "opnetQuorum",
                "flowDbProfile",
                "storageQuantity",
                "duration",
            },
        )

    def test_fromNameResolvesDeclaredSpelling(self) -> None:
        self.assertIs(ScalarType.fromName("cpuQuantity", source=_SOURCE, path=_PATH), ScalarType.CPU_QUANTITY)
        self.assertIs(ScalarType.fromName(YamlString("ociImage", quoted=True), source=_SOURCE, path=_PATH), ScalarType.OCI_IMAGE)

    def test_fromNameRefusesUnknownNames(self) -> None:
        for name in ("CpuQuantity", "float", "CPU_QUANTITY", "", 3, None):
            with self.subTest(name=name), self.assertRaises(ShapeError) as caught:
                ScalarType.fromName(name, source=_SOURCE, path="vars.X.type")
            self.assertTrue(caught.exception.reason.startswith("vars.X.type: "))
            self.assertIn("is not a type", caught.exception.reason)


class LiteralTest(_RefusalMixin):
    def test_string(self) -> None:
        self.assertEqual(_parse(ScalarType.STRING, "example text"), "example text")
        self.assertEqual(_parse(ScalarType.STRING, ""), "")
        self._assertRefused(ScalarType.STRING, 3, "expected string")
        self._assertRefused(ScalarType.STRING, True, "expected string")

    def test_stringResultIsPlainStr(self) -> None:
        result = _parse(ScalarType.STRING, YamlString("x", quoted=True))
        self.assertIs(type(result), str)

    def test_boolean(self) -> None:
        self.assertIs(_parse(ScalarType.BOOLEAN, True), True)
        self.assertIs(_parse(ScalarType.BOOLEAN, False), False)
        self._assertRefused(ScalarType.BOOLEAN, 1, "expected boolean")
        self._assertRefused(ScalarType.BOOLEAN, "true", "expected boolean")

    def test_integer(self) -> None:
        self.assertEqual(_parse(ScalarType.INTEGER, 3), 3)
        self._assertRefused(ScalarType.INTEGER, "3", "expected integer")
        self._assertRefused(ScalarType.INTEGER, True, "expected integer")
        self._assertRefused(ScalarType.INTEGER, 3.0, "expected integer")

    def test_cpuQuantity(self) -> None:
        self.assertEqual(_parse(ScalarType.CPU_QUANTITY, "0.5"), "500m")
        self.assertEqual(_parse(ScalarType.CPU_QUANTITY, "500m"), "500m")
        self.assertEqual(_parse(ScalarType.CPU_QUANTITY, "1"), "1000m")
        self._assertRefused(ScalarType.CPU_QUANTITY, 3, "expected cpuQuantity")
        self._assertRefused(ScalarType.CPU_QUANTITY, "1 core", _NOT_A_QUANTITY)

    def test_memoryQuantity(self) -> None:
        self.assertEqual(_parse(ScalarType.MEMORY_QUANTITY, "1Gi"), "1073741824")
        self.assertEqual(_parse(ScalarType.MEMORY_QUANTITY, "512Mi"), "536870912")
        self._assertRefused(ScalarType.MEMORY_QUANTITY, 1024, "expected memoryQuantity")
        self._assertRefused(ScalarType.MEMORY_QUANTITY, "1GB", _NOT_A_QUANTITY)

    def test_cpuAndMemoryMatchTheLoaderCanonicalForms(self) -> None:
        loaded = cluster_shape.parseResourceList({"cpu": "250m", "memory": "1.5Gi"}, source=_SOURCE)
        self.assertEqual(_parse(ScalarType.CPU_QUANTITY, "250m"), loaded.cpu)
        self.assertEqual(_parse(ScalarType.MEMORY_QUANTITY, "1.5Gi"), loaded.memory)

    def test_storageQuantityNormalisesToLargestExactBinaryUnit(self) -> None:
        cases = {
            "10240Mi": "10Gi",
            "10Gi": "10Gi",
            "1536Mi": "1536Mi",
            "1000": "1000",
            "1Ki": "1Ki",
            "1.5Ki": "1536",
            "3Mi": "3Mi",
            "1000m": "1",
        }
        for literal, canonical in cases.items():
            with self.subTest(literal=literal):
                self.assertEqual(_parse(ScalarType.STORAGE_QUANTITY, literal), canonical)

    def test_storageBytes(self) -> None:
        self.assertEqual(storageBytes(_parse(ScalarType.STORAGE_QUANTITY, "10240Mi")), 10737418240)
        self.assertEqual(storageBytes(_parse(ScalarType.STORAGE_QUANTITY, "10Gi")), 10737418240)
        self.assertEqual(storageBytes(_parse(ScalarType.STORAGE_QUANTITY, "1536Mi")), 1536 * 2**20)
        self.assertEqual(storageBytes(_parse(ScalarType.STORAGE_QUANTITY, "1.5Ki")), 1536)
        for canonical, byteCount in (("0", 0), ("1Gi", 2**30), ("1536", 1536), ("1000", 1000)):
            with self.subTest(canonical=canonical):
                self.assertEqual(storageBytes(canonical), byteCount)
        for notCanonical in ("1.5Gi", "0Gi", "1024Mi", "2048", "01Ki"):
            with self.subTest(notCanonical=notCanonical), self.assertRaises(ValueError):
                storageBytes(notCanonical)

    def test_storageQuantityRefusesFractionalBytes(self) -> None:
        self._assertRefused(ScalarType.STORAGE_QUANTITY, "0.5", "not a whole number of bytes")
        self._assertRefused(ScalarType.STORAGE_QUANTITY, "1500m", "not a whole number of bytes")

    def test_storageQuantityRefusesWrongTypeAndGrammar(self) -> None:
        self._assertRefused(ScalarType.STORAGE_QUANTITY, 10, "expected storageQuantity")
        self._assertRefused(ScalarType.STORAGE_QUANTITY, "10GB", _NOT_A_QUANTITY)
        self._assertRefused(ScalarType.STORAGE_QUANTITY, "1e3", _NOT_A_QUANTITY)
        self._assertRefused(ScalarType.STORAGE_QUANTITY, "+1", _NOT_A_QUANTITY)

    def test_ociImageAccepts(self) -> None:
        for image in (
            "registry.example/team/service:release-1",
            "ghcr.io/cloudnative-pg/postgresql:16.14",
            f"ghcr.io/cloudnative-pg/postgresql@{_DIGEST}",
            # A tag followed by a digest: the form CloudNativePG needs.
            f"ghcr.io/cloudnative-pg/postgresql:16.14@{_DIGEST}",
            f"r/x:1@{_DIGEST}",
            f"localhost:5000/a:b@{_DIGEST}",
            "localhost:5000/a:b",
            "localhost/a:b",
            "Registry.Example/app:1",
            "registry.example:5000/app:1",
            "busybox:1.36",
            "r/a__b/c-d.e:" + "t" * 128,
        ):
            with self.subTest(image=image):
                self.assertEqual(_parse(ScalarType.OCI_IMAGE, image), image)

    def test_ociImageRefuses(self) -> None:
        for image in (
            "registry.example/team/service",
            "r/x:1@sha256:abc",
            f"r/x@{_DIGEST}:1",
            "r/x:1:2",
            f"r/x:1@{_DIGEST}@{_DIGEST}",
            "r/x:@" + _DIGEST,
            "r/x:",
            "r/x@",
            "https://r/a:b",
            "user:pw@r/a:b",
            "r/A:b",
            "r/a:b?x",
            "r/a:b#f",
            "r/a@sha256:" + "0123456789ABCDEF" * 4,
            "r/a:" + "t" * 129,
            "Team/app:1",
            "registry.example:5000/app",
            "",
        ):
            with self.subTest(image=image):
                self._assertRefused(ScalarType.OCI_IMAGE, image, "is not an ociImage")
        self._assertRefused(ScalarType.OCI_IMAGE, 3, "expected ociImage")

    def test_machineAndGpuType(self) -> None:
        self.assertEqual(_parse(ScalarType.MACHINE_TYPE, "n2-standard-8"), "n2-standard-8")
        self.assertEqual(_parse(ScalarType.GPU_TYPE, "nvidia-tesla-t4"), "nvidia-tesla-t4")
        self._assertRefused(ScalarType.MACHINE_TYPE, 8, "expected machineType")
        self._assertRefused(ScalarType.GPU_TYPE, None, "expected gpuType")
        self._assertRefused(ScalarType.MACHINE_TYPE, "", "must not be empty")
        self._assertRefused(ScalarType.GPU_TYPE, "", "must not be empty")

    def test_enums(self) -> None:
        members = {
            ScalarType.CPU_MANAGER_POLICY: ("none", "static"),
            ScalarType.OPNET_QUORUM: ("1/1", "2/3", "3/5"),
            ScalarType.FLOW_DB_PROFILE: ("single", "durable", "ha"),
        }
        for scalarType, values in members.items():
            for value in values:
                with self.subTest(scalarType=scalarType, value=value):
                    self.assertEqual(_parse(scalarType, value), value)
        self._assertRefused(ScalarType.CPU_MANAGER_POLICY, "Static", "is not a cpuManagerPolicy")
        self._assertRefused(ScalarType.OPNET_QUORUM, "2/4", "is not a opnetQuorum")
        self._assertRefused(ScalarType.FLOW_DB_PROFILE, "HA", "is not a flowDbProfile")
        self._assertRefused(ScalarType.CPU_MANAGER_POLICY, True, "expected cpuManagerPolicy")
        self._assertRefused(ScalarType.OPNET_QUORUM, 1, "expected opnetQuorum")
        self._assertRefused(ScalarType.FLOW_DB_PROFILE, None, "expected flowDbProfile")


class DurationTest(_RefusalMixin):
    def test_durationNormalisesToTheLargestExactUnit(self) -> None:
        for value, canonical in (
            ("500ms", "500ms"),
            ("2000ms", "2s"),
            ("2s", "2s"),
            ("90s", "90s"),
            ("60s", "1m"),
            ("120000ms", "2m"),
            ("1440m", "1440m"),
        ):
            with self.subTest(value=value):
                self.assertEqual(_parse(ScalarType.DURATION, value), canonical)

    def test_durationMillis(self) -> None:
        self.assertEqual(durationMillis("500ms"), 500)
        self.assertEqual(durationMillis("2s"), 2000)
        self.assertEqual(durationMillis("1m"), 60_000)
        for notCanonical in ("2000ms", "60s", "0s", "2h", ""):
            with self.subTest(value=notCanonical), self.assertRaises(ValueError):
                durationMillis(notCanonical)

    def test_durationRefusesZeroFractionsUnknownUnitsAndOverADay(self) -> None:
        for value in ("0s", "0ms", "1.5s", "2h", "2", "s", "-1s", " 2s", "2 s", "2S", "02s"):
            with self.subTest(value=value):
                self._assertRefused(ScalarType.DURATION, value, "is not a duration")
        self._assertRefused(ScalarType.DURATION, "1441m", "longer than a day")
        self._assertRefused(ScalarType.DURATION, "99999999999999ms", "longer than a day")

    def test_durationRefusesANonString(self) -> None:
        for value in (2, 2.0, True, None):
            with self.subTest(value=value):
                self._assertRefused(ScalarType.DURATION, value, "expected duration")


class ReferenceTest(unittest.TestCase):
    def test_userAndProviderReferences(self) -> None:
        self.assertEqual(parseReference("$A"), Reference(provider=False, name="A"))
        provider = parseReference("$$LUMESOF_FLOW_SERVER")
        self.assertEqual(provider, Reference(provider=True, name="LUMESOF_FLOW_SERVER"))
        self.assertEqual(provider.text, "$$LUMESOF_FLOW_SERVER")
        self.assertEqual(Reference(provider=False, name="A").text, "$A")

    def test_nameLength(self) -> None:
        name64 = "A" + "B" * 63
        self.assertEqual(parseReference(f"${name64}"), Reference(provider=False, name=name64))
        self.assertIsNone(parseReference(f"${name64}C"))
        with self.assertRaises(ShapeError):
            classifyReferenceCapable(f"${name64}C", source=_SOURCE, path=_PATH)

    def test_notReferences(self) -> None:
        for text in ("$a", "$", "$$", "$$$A", "$1A", "A", " $A", "$A\n", 3, None):
            with self.subTest(text=text):
                self.assertIsNone(parseReference(text))

    def test_classifyReturnsReferenceInAnyQuoteStyle(self) -> None:
        for value in ("$CONTROL_CPU", YamlString("$CONTROL_CPU", quoted=False), YamlString("$CONTROL_CPU", quoted=True)):
            with self.subTest(value=value):
                self.assertEqual(
                    classifyReferenceCapable(value, source=_SOURCE, path=_PATH),
                    Reference(provider=False, name="CONTROL_CPU"),
                )

    def test_classifyPassesLiteralsThrough(self) -> None:
        for value in ("500m", 3, True, None):
            with self.subTest(value=value):
                self.assertIs(classifyReferenceCapable(value, source=_SOURCE, path=_PATH), value)

    def test_classifyRefusesInterpolation(self) -> None:
        for value in ("registry.example/app:$TAG", "$a", "${A}", "$A$B"):
            with self.subTest(value=value), self.assertRaises(ShapeError) as caught:
                classifyReferenceCapable(value, source=_SOURCE, path=_PATH)
            logging.info("refused %r: %s", value, caught.exception)
            self.assertTrue(caught.exception.reason.startswith(f"{_PATH}: "))
            self.assertIn("interpolation is not supported", caught.exception.reason)


_QUOTING_DOCUMENT = """\
apiVersion: "shapes.lumesof.dev/v1"
kind: ClusterShape
metadata:
  name: 'quoted-single'
  description: plain words
spec:
  zones: 3
  enabled: true
  nested:
    deep:
      plainLeaf: n2-standard-8
      quotedLeaf: "n2-standard-8"
  items:
    - "first"
    - second
    - 'third'
    - 7
    - name: plainInList
      other: "quotedInList"
  "quotedKey": 'value'
  plainKeyPlainValue: x
"""


class QuotingTest(unittest.TestCase):
    def test_unquotedStringValuesListsExactlyPlainStringValues(self) -> None:
        document = loadYamlPreservingQuotes(_QUOTING_DOCUMENT, source=_SOURCE)
        paths = unquotedStringValues(document)
        logging.info("unquoted: %s", paths)
        self.assertEqual(
            paths,
            [
                "kind",
                "metadata.description",
                "spec.nested.deep.plainLeaf",
                "spec.items[1]",
                "spec.items[4].name",
                "spec.plainKeyPlainValue",
            ],
        )

    def test_quoteStyleIsRecordedPerScalar(self) -> None:
        document = loadYamlPreservingQuotes(_QUOTING_DOCUMENT, source=_SOURCE)
        self.assertIsInstance(document["apiVersion"], YamlString)
        self.assertTrue(document["apiVersion"].quoted)
        self.assertTrue(document["metadata"]["name"].quoted)
        self.assertFalse(document["kind"].quoted)
        self.assertEqual(document["kind"], "ClusterShape")
        self.assertIs(type(document["spec"]["zones"]), int)
        self.assertIs(document["spec"]["enabled"], True)

    def test_prefix(self) -> None:
        document = loadYamlPreservingQuotes("a: b\nc: 'd'\n", source=_SOURCE)
        self.assertEqual(unquotedStringValues(document, prefix="spec"), ["spec.a"])

    def test_jsonNeverReports(self) -> None:
        document = json.loads('{"a": "b", "c": ["d", {"e": "f"}]}')
        self.assertEqual(unquotedStringValues(document), [])

    def test_coreSchemaResolversKept(self) -> None:
        document = loadYamlPreservingQuotes("octal: 010\nyes: yes\nsexagesimal: 1:30\n", source=_SOURCE)
        self.assertEqual(document, {"octal": "010", "yes": "yes", "sexagesimal": "1:30"})
        self.assertEqual(unquotedStringValues(document), ["octal", "yes", "sexagesimal"])

    def test_refusalsKept(self) -> None:
        cases = {
            "a: 'x'\na: 'y'\n": "duplicate key",
            "a: 'x'\n---\nb: 'y'\n": "exactly one YAML document",
            "base: &b {x: '1'}\nother:\n  <<: *b\n": "merge keys",
            "- 'x'\n": "must be a mapping",
        }
        for text, fragment in cases.items():
            with self.subTest(text=text), self.assertRaises(ShapeError) as caught:
                loadYamlPreservingQuotes(text, source=_SOURCE)
            logging.info("refused: %s", caught.exception)
            self.assertEqual(caught.exception.source, _SOURCE)
            self.assertIn(fragment, caught.exception.reason)

    def test_nonCoreTagsRefused(self) -> None:
        for tag, value in (
            ("pairs", "[{a: '1'}]"),
            ("omap", "[{a: '1'}]"),
            ("set", "{a: null}"),
            ("binary", "'aGVsbG8='"),
            ("timestamp", "'2026-01-01'"),
        ):
            with self.subTest(tag=tag), self.assertRaises(ShapeError) as caught:
                loadYamlPreservingQuotes(f"field: !!{tag} {value}\n", source=_SOURCE)
            logging.info("refused: %s", caught.exception)
            self.assertIn(f"tag:yaml.org,2002:{tag} is not part of YAML's core schema", caught.exception.reason)

    def test_plainDateIsAnUnquotedString(self) -> None:
        document = loadYamlPreservingQuotes("a: 2026-01-01\n", source=_SOURCE)
        self.assertIsInstance(document["a"], YamlString)
        self.assertEqual(document["a"], "2026-01-01")
        self.assertFalse(document["a"].quoted)
        self.assertEqual(unquotedStringValues(document), ["a"])

    def test_yamlStringRoundTripsThroughCopyAndPickle(self) -> None:
        document = loadYamlPreservingQuotes("a: plain\nb: 'quoted'\nc: [\"x\", y]\n", source=_SOURCE)
        for name, clone in (
            ("copy", {key: copy.copy(value) for key, value in document.items()}),
            ("deepcopy", copy.deepcopy(document)),
            ("pickle", pickle.loads(pickle.dumps(document))),
        ):
            with self.subTest(name=name):
                self.assertEqual(clone, {"a": "plain", "b": "quoted", "c": ["x", "y"]})
                self.assertIsInstance(clone["a"], YamlString)
                self.assertFalse(clone["a"].quoted)
                self.assertTrue(clone["b"].quoted)
                self.assertEqual(unquotedStringValues(clone), ["a", "c[1]"])

        @dataclasses.dataclass(frozen=True)
        class Holder:
            value: str
            items: tuple[str, ...]

        fromYaml = dataclasses.asdict(Holder(value=document["b"], items=tuple(document["c"])))
        plain = dataclasses.asdict(Holder(value="quoted", items=("x", "y")))
        self.assertEqual(json.dumps(fromYaml, sort_keys=True), json.dumps(plain, sort_keys=True))

    def test_loaderStillReturnsPlainStrings(self) -> None:
        # The quote-preserving composer is a separate loader; the shape loader's
        # model is unchanged.
        shape = cluster_shape.loadBuiltinShape("test")
        self.assertIs(type(shape.metadata.name), str)
        self.assertIs(cluster_shape.ShapeError, ShapeError)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    unittest.main()
