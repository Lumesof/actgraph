"""No map/reduce term comes back into the scatter/gather-renamed sources.

The sources are the scope of `rename_map_reduce_to_scatter_gather.py`
(`SCOPE_ROOTS` minus `EXCLUDED_PATHS` and documents), passed in as data by
package (`scatter_gather_terms_sources` filegroups). Two checks run over every
file: no old compound term (`mapper`, `map_reduce`, ...; `findOldTerms`) and no
bare `map`/`reduce` the script's second pass would rename (`dispatchReduce`,
`request.map`, `"map-left"`; `findBareTerms`). An occurrence passes only if the
script protects or excludes it (`endpointRemapper`, config maps, lookup tables)
or it is one of the script's `KEPT_OLD_LITERALS_BY_PATH`, with its reason.
"""

from __future__ import annotations

import logging
import os
import unittest

from python.runfiles import runfiles

from lumecode.actgraph.runtime.v1.tools import rename_map_reduce_to_scatter_gather as renamer

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

#: The Bazel packages under `SCOPE_ROOTS`, and the package that owns a scope
#: root with no BUILD file of its own, each wired into this test's data by its
#: `scatter_gather_terms_sources` filegroup. A package added under the scope
#: adds its filegroup to the BUILD data list and its path here.
_SCOPE_PACKAGES: frozenset[str] = frozenset(
    {
        "bazel/lore",
        "examples/actgraph/scatter_gather",
        "lumesof",
        "lumecode/test_apps/opnet_reliability_test",
        "lumecode/test_apps/scatter_gather_smoketest",
        "lumecode/actgraph/runtime/v1/cluster_api",
        "lumecode/actgraph/runtime/v1/config_query_server",
        "lumecode/actgraph/runtime/v1/demo",
        "lumecode/actgraph/runtime/v1/executor",
        "lumecode/actgraph/runtime/v1/executor/kubernetes",
        "lumecode/actgraph/runtime/v1/executor/local",
        "lumecode/actgraph/runtime/v1/flow_server",
        "lumecode/actgraph/runtime/v1/graph",
        "lumecode/actgraph/runtime/v1/identity",
        "lumecode/actgraph/runtime/v1/image_build",
        "lumecode/actgraph/runtime/v1/operator",
        "lumecode/actgraph/runtime/v1/opnet",
        "lumecode/actgraph/runtime/v1/opnet/braft_opnet",
        "lumecode/actgraph/runtime/v1/opnet/braft_opnet/sidecar",
        "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine",
        "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate",
        "lumecode/actgraph/runtime/v1/test_utils",
        "lumecode/actgraph/runtime/v1/tools",
    }
)


def _runfilesRoot() -> str:
    resolver = runfiles.Create()
    marker = resolver.Rlocation("_main/lumecode/actgraph/runtime/v1/tools/BUILD.bazel")
    if marker is None or not os.path.exists(marker):
        raise AssertionError("the tools package BUILD.bazel is missing from runfiles")
    return os.path.dirname(marker)[: -len("/lumecode/actgraph/runtime/v1/tools")]


def _owningPackage(root: str, relativeDirectory: str) -> str | None:
    """Return the nearest directory at or above `relativeDirectory` with a BUILD.bazel in runfiles."""
    directory = relativeDirectory
    while directory:
        if os.path.exists(os.path.join(root, directory, "BUILD.bazel")):
            return directory
        directory = os.path.dirname(directory)
    return None


def _packageOf(relativePath: str, packages: frozenset[str]) -> str | None:
    directory = os.path.dirname(relativePath)
    while directory:
        if directory in packages:
            return directory
        directory = os.path.dirname(directory)
    return None


class ScatterGatherTermsGuardTest(unittest.TestCase):
    """Scan the renamed scope for old terms."""

    def test_noMapReduceTermOutsideTheAllowList(self) -> None:
        root = _runfilesRoot()
        violations: list[str] = []
        for relativePath in renamer.iterScopeFiles(root):
            try:
                with open(os.path.join(root, relativePath), encoding="utf-8") as handle:
                    text = handle.read()
            except UnicodeDecodeError:
                continue
            for token in renamer.findOldTerms(text):
                violations.append(f"{relativePath}: {token}")
            for token in renamer.findBareTerms(text, relativePath):
                violations.append(f"{relativePath}: bare {token}")
            for match in renamer.MISRENAMED_PATTERN.finditer(text):
                violations.append(f"{relativePath}: misrenamed {match.group(0)}")
            if renamer.renameAll(relativePath) != relativePath:
                violations.append(f"{relativePath}: the file name carries an old term")

        self.assertEqual(
            violations,
            [],
            "map/reduce terms are back in the scatter/gather scope; rename them (see "
            "rename_map_reduce_to_scatter_gather.WORD_MAP, BARE_COMPONENT_MAP and BARE_CONTEXT_MAP) "
            "or, if the word is not the scatter/gather operation, exclude or keep it there with a reason",
        )

    def test_everyScopePackageIsWiredAndScanned(self) -> None:
        root = _runfilesRoot()
        wired = frozenset(
            os.path.relpath(directory, root)
            for scopeRoot in renamer.SCOPE_ROOTS
            for directory, _dirNames, fileNames in os.walk(os.path.join(root, scopeRoot))
            if "BUILD.bazel" in fileNames
        )
        # A scope root inside a package rather than at one is wired through the
        # package that owns its files.
        owners = frozenset(
            _owningPackage(root, os.path.dirname(relativePath)) for relativePath in renamer.iterScopeFiles(root)
        )
        wired |= frozenset(owner for owner in owners if owner is not None)
        self.assertEqual(sorted(wired), sorted(_SCOPE_PACKAGES), "the guard's data list and _SCOPE_PACKAGES disagree")

        scannedByPackage = {package: 0 for package in _SCOPE_PACKAGES}
        for relativePath in renamer.iterScopeFiles(root):
            package = _packageOf(relativePath, _SCOPE_PACKAGES)
            self.assertIsNotNone(package, f"{relativePath} is in no wired package")
            if os.path.basename(relativePath) != "BUILD.bazel":
                scannedByPackage[package] += 1
        logger.info("scanned files by package: %s", scannedByPackage)
        self.assertEqual([package for package, count in sorted(scannedByPackage.items()) if count == 0], [])

    def test_everyAllowListedLiteralIsStillThere(self) -> None:
        root = _runfilesRoot()
        for relativePath, literals in renamer.KEPT_OLD_LITERALS_BY_PATH.items():
            with open(os.path.join(root, relativePath), encoding="utf-8") as handle:
                text = handle.read()
            for literal in literals:
                self.assertIn(literal, text, f"{relativePath} no longer carries {literal}; drop its entry")


class RenameWordMapTest(unittest.TestCase):
    """The word map renames each spelling the runtime used, and nothing else."""

    def test_renamesEachSpelling(self) -> None:
        cases = {
            "defineMapReduce": "defineScatterGather",
            "GetOrCreateSyncMapReduceHandles": "GetOrCreateSyncScatterGatherHandles",
            "MULTI_QUEUE_MAP_REDUCE_VALIDATION_CODE_UNSPECIFIED": "MULTI_QUEUE_SCATTER_GATHER_VALIDATION_CODE_UNSPECIFIED",
            "tab_dag_map_reduce_group_bindings": "tab_dag_scatter_gather_group_bindings",
            "TabDagMapReduceGroupBindings": "TabDagScatterGatherGroupBindings",
            "REDUCER_SUBLINK": "GATHERER_SUBLINK",
            "MAPPER = 3": "SCATTERER = 3",
            "mapperKey.reducerId": "scattererKey.gathererId",
            "mapReducerKey": "mapGathererKey",
            "OPNET_SUBSTRATE_VALIDATION_ERROR_CODE_MAPPER_OR_REDUCER_BINDING_MISSING": (
                "OPNET_SUBSTRATE_VALIDATION_ERROR_CODE_SCATTERER_OR_GATHERER_BINDING_MISSING"
            ),
            "@Operator.on_reduce(": "@Operator.on_gather(",
            "missingOnReduce": "missingOnGather",
            "binding.map_port / binding.reduce_port": "binding.scatter_port / binding.gather_port",
            "_protoMapPort(mapPort, reducePort, _REDUCE_PORT_ENTRIES)": (
                "_protoScatterPort(scatterPort, gatherPort, _GATHER_PORT_ENTRIES)"
            ),
            "a map/reduce binding; Map/reduce; map-reduce": "a scatter/gather binding; Scatter/gather; scatter-gather",
            "//lumecode/test_apps/map_reduce_smoketest:map_reduce_standalone_driver_test": (
                "//lumecode/test_apps/scatter_gather_smoketest:scatter_gather_standalone_driver_test"
            ),
            "lumecode/test_apps/smoke_test/map_reduce_examples/fanout_mapper_operator.py": (
                "lumecode/test_apps/smoke_test/scatter_gather_examples/fanout_scatterer_operator.py"
            ),
        }
        for old, new in cases.items():
            self.assertEqual(renamer.renameText(old), new, old)
            self.assertEqual(renamer.findOldTerms(new), [], new)

    def test_leavesProtectedAndUnrelatedWordsAlone(self) -> None:
        for text in (
            "endpointRemapper",
            "resolveConnectionReduceRequest completion_reduce reduceResult",
        ):
            self.assertEqual(renamer.renameText(text), text, text)
            self.assertEqual(renamer.findOldTerms(text), [], text)

    def test_bareWordPassRenamesTheOperation(self) -> None:
        cases = {
            "self.dispatchReduce(port)": "self.dispatchGather(port)",
            "OpNetSubstrateMapRequest map = 9;": "OpNetSubstrateScatterRequest scatter = 9;",
            "OpNetSubstrateReduceRequest reduce = 10;": "OpNetSubstrateGatherRequest gather = 10;",
            "request.map.master_message_context": "request.scatter.master_message_context",
            "adapter_->reduce(connectionId)": "adapter_->gather(connectionId)",
            "absl::Status map(": "absl::Status scatter(",
            'operationName="reduce"': 'operationName="gather"',
            "OpNetPort::MAP || OpNetPort::REDUCE": "OpNetPort::SCATTER || OpNetPort::GATHER",
            '_PORT_KIND_MAP = "MAP"': '_PORT_KIND_SCATTER = "SCATTER"',
            'link_name="map-left", parent="reduce-root"': 'link_name="scatter-left", parent="gather-root"',
            "Reduce handler completed; unknown map port": "Gather handler completed; unknown scatter port",
            "kMapJobId currentEpochMapReceipts co_reduce": "kScatterJobId currentEpochScatterReceipts co_gather",
            "test_reduceOnceReturnsDeliveryForReducedOutcome": "test_gatherOnceReturnsDeliveryForGatheredOutcome",
        }
        for old, new in cases.items():
            self.assertEqual(renamer.renameAll(old), new, old)
            self.assertEqual(renamer.findBareTerms(new), [], new)
            self.assertNotEqual(renamer.findBareTerms(old), [], old)

    def test_bareWordPassLeavesOrdinaryMapsAlone(self) -> None:
        for text in (
            "V1ConfigMap configMap REGISTRY_CONFIG_MAP_NAME read_namespaced_config_map",
            "std::unordered_map<std::string, int> absl::flat_hash_map aliasMap applyReplayMap",
            "map<string, string> init_args = 6;",
            "`init_args` is a protobuf map, and map fields serialize in a random order",
            "the exchange maps it to a principal; Map a Deployment onto a status",
            "mapFlowError mapGrpcStatusCode _mapLinkClassToDb test_succeededPodMapsToExited",
            "for attr in TabFlowJobs.__mapper__.column_attrs",
            "the status mapper prefers last_state",
            "A UUID is reduced to the leading bytes; Reduce an id to a prefix",
            "Mapping MappingProxyType mapped unmapped",
        ):
            self.assertEqual(renamer.renameAll(text), text, text)
            self.assertEqual(renamer.findBareTerms(text), [], text)
            self.assertEqual(renamer.findOldTerms(text), [], text)

    def test_callsAreRenamedInCppOnly(self) -> None:
        jq = "jq -R -s -c 'split(\"\\n\") | map(select(. != \"\"))'"
        self.assertEqual(renamer.renameAll(jq, "lumecode/actgraph/runtime/v1/demo/tests/x_test.sh"), jq)
        self.assertEqual(renamer.findBareTerms(jq, "lumecode/actgraph/runtime/v1/demo/tests/x_test.sh"), [])
        self.assertEqual(renamer.renameAll("absl::Status map(", "x/y.h"), "absl::Status scatter(")

    def test_misrenamedNamesAreCaught(self) -> None:
        for text in ("TabFlowJobs.__scatterer__.column_attrs", "the status gatherer prefers", "Status scatterer"):
            self.assertIsNotNone(renamer.MISRENAMED_PATTERN.search(text), text)
        self.assertIsNone(renamer.MISRENAMED_PATTERN.search("scattererKeyStatus absl::Status scattererStatus"))

    def test_bareExclusionCanBeScopedToOneFile(self) -> None:
        path = "lumecode/actgraph/runtime/v1/executor/local/tests/local_workload_status_test.py"
        self.assertEqual(renamer.renameAll("self._map(container)", path), "self._map(container)")
        self.assertEqual(renamer.renameAll("self._map(request)"), "self._scatter(request)")

    def test_findOldTermsReportsTheWholeToken(self) -> None:
        self.assertEqual(renamer.findOldTerms("x = buildReducerKey(y)"), ["buildReducerKey"])


if __name__ == "__main__":
    unittest.main()
