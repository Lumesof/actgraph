"""Rename the map/reduce terms to scatter/gather in the ActGraph runtime sources.

Run once by `[ActGraph] Rename map/reduce to scatter/gather in protos and
runtime code` (#8807):

    bazel run //lumecode/actgraph/runtime/v1/tools:rename_map_reduce_to_scatter_gather

It rewrites file contents and renames files whose names carry an old term,
inside `SCOPE_ROOTS` minus `EXCLUDED_PATHS`, in two passes: `WORD_MAP`
(`mapper`, `map_reduce`, ...), then the bare words `map` and `reduce` where
they name the scatter or gather operation (`BARE_COMPONENT_MAP` inside
identifiers, `BARE_CONTEXT_MAP` outside them). The ports keys, lore labels and
handler-kind strings were edited by hand in the same PR.

The same word list backs
`//lumecode/actgraph/runtime/v1/tools:scatter_gather_terms_guard_test`, which
fails on any old term that comes back into the scope. Old terms are kept only
in this file (its word lists, `PROTECTED_PATTERNS`, `BARE_EXCLUDED_IDENTIFIERS`,
`BARE_EXCLUDED_IDENTIFIERS_BY_PATH`), in the literals of
`KEPT_OLD_LITERALS_BY_PATH`, and in that test's cases; everything the
protected and excluded lists name stays as it is.

Hand edits made after a run are not known to the script: re-running it can
undo them unless the word is protected or excluded first.
"""

from __future__ import annotations

import argparse
import logging
import os
import re
import sys
from dataclasses import dataclass
from typing import Iterable, Iterator

logger = logging.getLogger(__name__)

#: Repository-relative roots whose contents and file names are rewritten.
SCOPE_ROOTS: tuple[str, ...] = (
    "lumecode/actgraph/runtime/v1",
    "bazel/lore",
    "lumesof",
    # The smoke apps and examples renamed by `[Apps] Rename the map/reduce
    # smoke apps and examples` (plan PR 3), and the reliability test that runs
    # the scatter/gather smoke app as a workload.
    "lumecode/test_apps/scatter_gather_smoketest",
    "examples/actgraph/scatter_gather",
    "lumecode/test_apps/opnet_reliability_test",
)

#: Repository-relative paths (files or directory prefixes) never touched.
EXCLUDED_PATHS: tuple[str, ...] = (
    # This script and its word list, and the guard test's cases for that list.
    "lumecode/actgraph/runtime/v1/tools/rename_map_reduce_to_scatter_gather.py",
    "lumecode/actgraph/runtime/v1/tools/tests/scatter_gather_terms_guard_test.py",
    # Public documentation (plan PR 4).
    "lumesof/actgraph_documentation",
)

#: File suffixes never touched: documents (plan PR 4) and lockfiles.
EXCLUDED_SUFFIXES: tuple[str, ...] = (".md", ".lock")

#: Old-term spellings that stay: words that merely contain an old term.
PROTECTED_PATTERNS: tuple[str, ...] = (
    r"[Rr]emapper",
    # This script's own file and target names.
    r"rename_map_reduce_to_scatter_gather\w*",
    # Library and ordinary-sense names the bare-word pass must not touch.
    r"__mapper__",
    r"[Ss]tatus mapper",
    # The executors' workload-status mapper, named without "status".
    r"(?:[Aa]|[Tt]he) mapper(?= (?:that raised|stays pure|can be exercised|would set|prefers))",
    r"map-heavy",
    # braft_substrate_main's peer-to-target lookup table.
    r"auto map(?= = std::make_shared)",
)

#: The word map, applied in this order at each position (longest first). Each
#: entry is (old-term regex, replacement). Lookarounds keep a compound such as
#: `mapReducerKey` (map of reducer keys) from being split wrongly.
WORD_MAP: tuple[tuple[str, str], ...] = (
    (r"MapReduce(?!r)", "ScatterGather"),
    (r"mapReduce(?!r)", "scatterGather"),
    (r"map_reduce(?!r)", "scatter_gather"),
    (r"MAP_REDUCE(?!R)", "SCATTER_GATHER"),
    (r"map-reduce(?!r)", "scatter-gather"),
    (r"map/reduce(?!r)", "scatter/gather"),
    (r"Map/reduce(?!r)", "Scatter/gather"),
    (r"Map-reduce(?!r)", "Scatter-gather"),
    (r"MAP/REDUCE(?!R)", "SCATTER/GATHER"),
    (r"Mapper", "Scatterer"),
    (r"mapper", "scatterer"),
    (r"MAPPER", "SCATTERER"),
    (r"Reducer", "Gatherer"),
    (r"reducer", "gatherer"),
    (r"REDUCER", "GATHERER"),
    (r"(?<![A-Za-z0-9])on_reduce(?!r)", "on_gather"),
    (r"(?<=[a-z])OnReduce(?!r)", "OnGather"),
    (r"(?<![A-Za-z0-9])map_port", "scatter_port"),
    (r"(?<![A-Za-z0-9])mapPort", "scatterPort"),
    (r"MapPort", "ScatterPort"),
    (r"(?<![A-Z0-9])MAP_PORT", "SCATTER_PORT"),
    (r"(?<![A-Za-z0-9])reduce_port", "gather_port"),
    (r"(?<![A-Za-z0-9])reducePort", "gatherPort"),
    (r"ReducePort", "GatherPort"),
    (r"(?<![A-Z0-9])REDUCE_PORT", "GATHER_PORT"),
)

#: Names a careless rename produces from a library or ordinary-sense word
#: (`__mapper__`, "status mapper"); the guard test fails on any of them.
MISRENAMED_PATTERN = re.compile(r"__(?:scatterer|gatherer)__|[Ss]tatus (?:scatterer|gatherer)\b")

#: Any spelling of an old term, used by the guard test. Broader than
#: `WORD_MAP` on purpose, so an unmapped spelling is caught rather than missed.
#: Case-aware rather than case-blind: `reduceRequest` is not `reducer`.
OLD_TERM_PATTERN = re.compile(
    r"[Mm]ap[ _/-]?[Rr]educe|MAP[ _/-]?REDUCE"
    r"|[Mm]apper|MAPPER|[Rr]educer|REDUCER"
    r"|(?<![A-Za-z0-9])on_reduce|(?<=[a-z])OnReduce"
    r"|[Mm]ap_?[Pp]ort|MAP_PORT|[Rr]educe_?[Pp]ort|REDUCE_PORT"
)


#: Second pass: the bare words `map` and `reduce` where they name the scatter or
#: the gather operation, its request, result, message, delivery, subport,
#: receipt, port kind, handler, counter, or a test fixture of these.
#:
#: Inside a compound identifier (`dispatchReduce`, `kMapJobId`,
#: `OpNetSubstrateMapRequest`) each `map`/`reduce` component is renamed, case
#: kept, unless the identifier is in `BARE_EXCLUDED_IDENTIFIERS`: Kubernetes
#: config maps, container types, lookup tables named `*Map`, and `map` as the
#: verb "translate" (`mapFlowError`, `test_succeededPodMapsToExited`).
BARE_COMPONENT_MAP: tuple[tuple[str, str], ...] = (
    (r"(?<![A-Za-z])maps(?![a-z])", "scatters"),
    (r"(?<![A-Za-z])map(?![a-z])", "scatter"),
    (r"(?<![A-Z])Maps(?![a-z])", "Scatters"),
    (r"(?<![A-Z])Map(?![a-z])", "Scatter"),
    (r"(?<![A-Z])MAP(?![A-Z])", "SCATTER"),
    (r"(?<![A-Za-z])reduced(?![a-z])", "gathered"),
    (r"(?<![A-Za-z])reduce(?![a-z])", "gather"),
    (r"(?<![A-Z])Reduced(?![a-z])", "Gathered"),
    (r"(?<![A-Z])Reduce(?![a-z])", "Gather"),
    (r"(?<![A-Z])REDUCED(?![A-Z])", "GATHERED"),
    (r"(?<![A-Z])REDUCE(?![A-Z])", "GATHER"),
)

#: Compound identifiers whose `map`/`reduce` component is not the operation.
BARE_EXCLUDED_IDENTIFIERS: frozenset[str] = frozenset(
    {
        # Kubernetes ConfigMaps.
        "ConfigMap", "V1ConfigMap", "configMap", "configMaps", "putConfigMap", "async_getConfigMap",
        "_isRegistryConfigMap", "get_config_map", "read_namespaced_config_map", "v1_config_map",
        "REGISTRY_CONFIG_MAP_NAME", "OPERATION_GET_CONFIG_MAP",
        "test_getConfigMapReturnsNoneWhenAbsentAndRaisesOnAnythingElse", "test_getConfigMapReturnsTheDataVerbatim",
        # Container types.
        "unordered_map", "flat_hash_map", "btree_map", "EvictingCacheMap", "evicting_cache_map",
        # Lookup tables.
        "aliasMap", "applyReplayMap", "sectionMap", "initialMap", "expiringMap", "itemMap", "queueMap",
        "eraseWaiterFromQueueMap", "OutcomeMap", "info_map", "status_map", "executor_map", "result_map",
        "attributeMap", "attribute_map", "buildLeaderTargetMap", "merge_invariant_violation_map",
        "merge_claim_impact_mismatch_map",
        # `map` as "translate".
        "_mapDbLinkClassToProto", "_mapLinkClassToDb", "_mapOpnetStatus", "_mapQueueKindToSubstrate",
        "test_mapQueueKindToSubstrate", "mapFlowError", "MapFlowErrorTest", "mapGrpcStatusCode",
        "mapStatusCodeToResultCode", "mapValidationCodeToResultCode", "mapWorkloadStatus",
        "mapLocalWorkloadStatus", "test_applyMapsPromiseErrorsToResultCodes", "test_asyncDeleteJobMapsGrpcError",
        "test_asyncDeleteJobMapsTransportError", "test_asyncPersistHeartbeatsMapsMissingNodeReason",
        "test_asyncPersistHeartbeatsMapsSerializationExhaustedReason", "test_commandErrorsMapToPromiseErrors",
        "test_ensureSubstrateResultOkMapsResultCodeToGrpcStatus",
        "test_getJobInjectionMetadataMapsDatabaseErrorToInternal",
        "test_matchingObjectMapsPodStateIntoTheDetailMessage", "test_opnetFailuresMapToTheirEnvelopes",
        "test_putMapsAnyValueToOpNetMessage", "test_succeededPodMapsToExited",
        # A user's dict, and a graph of protobuf `map` fields.
        "test_userMapKeysNamedLikeServerFieldsStayInsideTheHash",
        "test_aTokenMintedInAnotherProcessOverAMapHeavyGraphIsAdmitted",
    }
)

_OLD_LABELS_REASON = "the port labels of an image built before scatter/gather, named only to refuse it"

#: Old-term literals kept on purpose, by repository-relative path, with the
#: reason. The bare-word pass leaves them alone in those files only, and the
#: guard test allows them there only.
KEPT_OLD_LITERALS_BY_PATH: dict[str, dict[str, str]] = {
    path: {"lore.ports.map": _OLD_LABELS_REASON, "lore.ports.reduce": _OLD_LABELS_REASON}
    for path in (
        "lumecode/actgraph/runtime/v1/image_build/registry_target.py",
        "lumecode/actgraph/runtime/v1/image_build/tests/registry_target_test.py",
        "lumecode/actgraph/runtime/v1/image_build/tests/compile_graph_test.py",
    )
}

#: Identifiers excluded in one file only, by repository-relative path.
BARE_EXCLUDED_IDENTIFIERS_BY_PATH: dict[str, frozenset[str]] = {
    # The local status mapper's helper, not the scatter operation.
    "lumecode/actgraph/runtime/v1/executor/local/tests/local_workload_status_test.py": frozenset({"_map"}),
}

#: Standalone `map`/`reduce` words outside identifiers, renamed only in the
#: contexts below; every other standalone use is ordinary English or a
#: protobuf `map<...>` field and stays.
_BARE_PHRASE_NOUNS = (
    "port|ports|request|requests|subport|subports|handler|handlers|delivery|deliveries|binding|bindings"
    "|receipt|receipts|replay|replays|worker|workers|stream|streams|session|sessions|result|results"
    "|payload|payloads|operation|operations|publish|dispatch|side|anchor|connection|connections|link|links"
    "|group|groups|ticket|tickets|message|messages|branch|branches|input_port|outcome|outcomes"
    "|transport|section|sections|spec|specs|begin|matched|got|carried|already|then|fanout|validation"
    "|timeout|readiness|loop|thread|threads|response|responses|telemetry|hello|endpoint"
    "|attempt|attempts|command|commands|deadline|merge|traffic|cycle|cycles|completed"
    "|start|failed|exception|threw|refused|accepted|merged-op|success|unknown|reply|coroutine|waiter|not"
    "|delivered|dequeue|dataplane|returned|retryable|non-retryable|transient|attach|count"
    "|subport_messages|subport_messages_size|subport_name|connection_id"
)
BARE_CONTEXT_MAP: tuple[tuple[str, str], ...] = (
    # Member access and calls: `request.map`, `adapter_->reduce(`, `multiQueue.map(`.
    (r"(?<=[.>])map\b", "scatter"),
    (r"(?<=[.>])reduce\b", "gather"),
    # C++ declarations and definitions: `absl::Status map(`, `::reduce(`.
    (r"(?<![A-Za-z0-9_.>])map(?=\()", "scatter"),
    (r"(?<![A-Za-z0-9_.>])reduce(?=\()", "gather"),
    # Proto fields and keyword arguments: `reduce = 10;`, `map=...`, `map={...}`.
    (r"(?<![A-Za-z0-9_])map(?=\s?=[^=])", "scatter"),
    (r"(?<![A-Za-z0-9_])reduce(?=\s?=[^=])", "gather"),
    # Operation names and port kinds as literals.
    (r"(?<=[\"'])map(?=[\"'])", "scatter"),
    (r"(?<=[\"'])reduce(?=[\"'])", "gather"),
    (r"(?<![A-Za-z0-9_])MAP(?![A-Za-z0-9_])", "SCATTER"),
    (r"(?<![A-Za-z0-9_])REDUCE(?![A-Za-z0-9_])", "GATHER"),
    # Literals that start with the operation: `"map-"`, `f"reduce-{index}"`, `"reduce:"`.
    (r"(?<=[\"'])map(?=[-:])", "scatter"),
    (r"(?<=[\"'])reduce(?=[-:])", "gather"),
    # Fixture names: `map-left`, `reduce-root`, `leader-loss-reduce-manager`.
    (r"(?<![A-Za-z0-9_-])map(?=-[A-Za-z0-9])", "scatter"),
    (r"(?<![A-Za-z0-9_-])reduce(?=-[A-Za-z0-9])", "gather"),
    (r"(?<=[A-Za-z0-9]-)map(?![A-Za-z0-9_])", "scatter"),
    (r"(?<=[A-Za-z0-9]-)reduce(?![A-Za-z0-9_])", "gather"),
    # Prose and log text naming the operation: "map port", "Reduce handler".
    (rf"(?<![A-Za-z0-9_-])map(?= (?:{_BARE_PHRASE_NOUNS})\b)", "scatter"),
    (rf"(?<![A-Za-z0-9_-])Map(?= (?:{_BARE_PHRASE_NOUNS})\b)", "Scatter"),
    (rf"(?<![A-Za-z0-9_-])reduce(?= (?:{_BARE_PHRASE_NOUNS})\b)", "gather"),
    (rf"(?<![A-Za-z0-9_-])Reduce(?= (?:{_BARE_PHRASE_NOUNS})\b)", "Gather"),
    (rf"(?<![A-Za-z0-9_-])reduced(?= (?:{_BARE_PHRASE_NOUNS})\b)", "gathered"),
)

_IDENTIFIER = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
_BARE_WORDS = frozenset({"map", "Map", "MAP", "maps", "Maps", "reduce", "Reduce", "REDUCE", "reduced", "Reduced"})
_BARE_COMPONENT_PATTERNS = tuple((re.compile(old), new) for old, new in BARE_COMPONENT_MAP)
_BARE_CONTEXT_PATTERN = re.compile(
    "|".join(f"(?P<c{index}>{old})" for index, (old, _new) in enumerate(BARE_CONTEXT_MAP))
)


def _compileRenamePattern() -> re.Pattern[str]:
    protected = "|".join(PROTECTED_PATTERNS)
    alternatives = "|".join(f"(?P<w{index}>{old})" for index, (old, _new) in enumerate(WORD_MAP))
    return re.compile(f"(?P<protected>{protected})|{alternatives}")


_RENAME_PATTERN = _compileRenamePattern()
_PROTECTED_PATTERN = re.compile("|".join(PROTECTED_PATTERNS))


def _replaceMatch(match: re.Match[str]) -> str:
    if match.group("protected") is not None:
        return match.group(0)
    for index, (_old, new) in enumerate(WORD_MAP):
        if match.group(f"w{index}") is not None:
            return new
    raise AssertionError(f"unmatched rename alternative: {match.group(0)!r}")


def renameText(text: str) -> str:
    """Return `text` with every old term in `WORD_MAP` replaced."""
    return _RENAME_PATTERN.sub(_replaceMatch, text)


def _isBareExcluded(identifier: str, relativePath: str | None) -> bool:
    if identifier in BARE_EXCLUDED_IDENTIFIERS:
        return True
    return relativePath is not None and identifier in BARE_EXCLUDED_IDENTIFIERS_BY_PATH.get(relativePath, frozenset())


def _renameIdentifier(identifier: str, relativePath: str | None) -> str:
    if identifier in _BARE_WORDS or _isBareExcluded(identifier, relativePath):
        return identifier
    renamed = identifier
    for pattern, new in _BARE_COMPONENT_PATTERNS:
        renamed = pattern.sub(new, renamed)
    return renamed


#: Files where `map(`/`reduce(` can be the scatter/gather method; everywhere
#: else (shell and its jq programs, Starlark, Python's builtin) they are left.
_CALL_RENAME_SUFFIXES = (".cc", ".h")
_CALL_PATTERN = re.compile(r"(?<![A-Za-z0-9_.>])(?:map|reduce)(?=\()")


def _protectedSpans(text: str, relativePath: str | None = None) -> list[tuple[int, int]]:
    spans = [match.span() for match in _PROTECTED_PATTERN.finditer(text)]
    if relativePath is not None and not relativePath.endswith(_CALL_RENAME_SUFFIXES):
        spans.extend(match.span() for match in _CALL_PATTERN.finditer(text))
    for literal in KEPT_OLD_LITERALS_BY_PATH.get(relativePath or "", {}):
        spans.extend(match.span() for match in re.finditer(re.escape(literal), text))
    return spans


def _inSpans(start: int, end: int, spans: list[tuple[int, int]]) -> bool:
    return any(spanStart <= start and end <= spanEnd for spanStart, spanEnd in spans)


def _bareEdits(text: str, relativePath: str | None) -> list[tuple[int, int, str, str]]:
    """Return (start, end, old, new) for every bare-word rename in `text`."""
    spans = _protectedSpans(text, relativePath)
    edits: list[tuple[int, int, str, str]] = []
    for match in _IDENTIFIER.finditer(text):
        if _inSpans(*match.span(), spans):
            continue
        renamed = _renameIdentifier(match.group(0), relativePath)
        if renamed != match.group(0):
            edits.append((match.start(), match.end(), match.group(0), renamed))
    for match in _BARE_CONTEXT_PATTERN.finditer(text):
        if _inSpans(*match.span(), spans):
            continue
        for index, (_old, new) in enumerate(BARE_CONTEXT_MAP):
            if match.group(f"c{index}") is not None:
                edits.append((match.start(), match.end(), match.group(0), new))
                break
    return sorted(edits)


def renameBareText(text: str, relativePath: str | None = None) -> str:
    """Return `text` with the bare-word pass (`BARE_COMPONENT_MAP`, `BARE_CONTEXT_MAP`) applied."""
    pieces: list[str] = []
    position = 0
    for start, end, _old, new in _bareEdits(text, relativePath):
        if start < position:
            continue
        pieces.append(text[position:start])
        pieces.append(new)
        position = end
    pieces.append(text[position:])
    return "".join(pieces)


def renameAll(text: str, relativePath: str | None = None) -> str:
    """Return `text` with both passes applied."""
    return renameBareText(renameText(text), relativePath)


def findBareTerms(text: str, relativePath: str | None = None) -> list[str]:
    """Return every bare `map`/`reduce` occurrence the bare-word pass would rename."""
    return [old for _start, _end, old, _new in _bareEdits(text, relativePath)]


def findOldTerms(text: str) -> list[str]:
    """Return every old-term occurrence in `text` outside `PROTECTED_PATTERNS`.

    Each item is the whole identifier-like token around the match, so the
    caller can report and allow-list it by name.
    """
    protectedSpans = [match.span() for match in _PROTECTED_PATTERN.finditer(text)]
    found: list[str] = []
    for match in OLD_TERM_PATTERN.finditer(text):
        start, end = match.span()
        if any(spanStart <= start and end <= spanEnd for spanStart, spanEnd in protectedSpans):
            continue
        tokenStart = start
        while tokenStart > 0 and (text[tokenStart - 1].isalnum() or text[tokenStart - 1] == "_"):
            tokenStart -= 1
        tokenEnd = end
        while tokenEnd < len(text) and (text[tokenEnd].isalnum() or text[tokenEnd] == "_"):
            tokenEnd += 1
        found.append(text[tokenStart:tokenEnd])
    return found


def isExcluded(relativePath: str) -> bool:
    """Return whether a repository-relative path is outside the rename."""
    if relativePath.endswith(EXCLUDED_SUFFIXES):
        return True
    return any(
        relativePath == excluded or relativePath.startswith(f"{excluded}/") for excluded in EXCLUDED_PATHS
    )


def iterScopeFiles(repoRoot: str) -> Iterator[str]:
    """Yield the repository-relative path of every file in the scope."""
    for root in SCOPE_ROOTS:
        for dirPath, dirNames, fileNames in os.walk(os.path.join(repoRoot, root)):
            dirNames[:] = sorted(name for name in dirNames if not name.startswith("."))
            for fileName in sorted(fileNames):
                relativePath = os.path.relpath(os.path.join(dirPath, fileName), repoRoot)
                if not isExcluded(relativePath):
                    yield relativePath


@dataclass(frozen=True)
class RenameResult:
    """What one run changed."""

    rewrittenFiles: tuple[str, ...]
    renamedPaths: tuple[tuple[str, str], ...]


def _readText(path: str) -> str | None:
    try:
        with open(path, encoding="utf-8") as handle:
            return handle.read()
    except UnicodeDecodeError:
        return None


def _rewriteContents(repoRoot: str, relativePaths: Iterable[str], dryRun: bool) -> list[str]:
    rewritten: list[str] = []
    for relativePath in relativePaths:
        absolutePath = os.path.join(repoRoot, relativePath)
        text = _readText(absolutePath)
        if text is None:
            logger.info("skipping non-text file %s", relativePath)
            continue
        renamed = renameAll(text, relativePath)
        if renamed == text:
            continue
        rewritten.append(relativePath)
        if not dryRun:
            with open(absolutePath, "w", encoding="utf-8") as handle:
                handle.write(renamed)
    return rewritten


def _renamePaths(repoRoot: str, relativePaths: Iterable[str], dryRun: bool) -> list[tuple[str, str]]:
    renamed: list[tuple[str, str]] = []
    for relativePath in relativePaths:
        newPath = renameAll(relativePath)
        if newPath == relativePath:
            continue
        renamed.append((relativePath, newPath))
        if not dryRun:
            os.makedirs(os.path.dirname(os.path.join(repoRoot, newPath)), exist_ok=True)
            os.rename(os.path.join(repoRoot, relativePath), os.path.join(repoRoot, newPath))
    return renamed


def runRename(repoRoot: str, dryRun: bool = False) -> RenameResult:
    """Rewrite contents, then rename files, in the scope under `repoRoot`."""
    relativePaths = list(iterScopeFiles(repoRoot))
    rewritten = _rewriteContents(repoRoot, relativePaths, dryRun)
    renamed = _renamePaths(repoRoot, relativePaths, dryRun)
    if not dryRun:
        _removeEmptyDirectories(repoRoot, [oldPath for oldPath, _newPath in renamed])
    return RenameResult(rewrittenFiles=tuple(rewritten), renamedPaths=tuple(renamed))


def _removeEmptyDirectories(repoRoot: str, oldPaths: Iterable[str]) -> None:
    for oldPath in oldPaths:
        directory = os.path.dirname(os.path.join(repoRoot, oldPath))
        while directory != repoRoot and os.path.isdir(directory) and not os.listdir(directory):
            os.rmdir(directory)
            directory = os.path.dirname(directory)


def _parseArgs(argv: list[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument(
        "--repo-root",
        default=os.environ.get("BUILD_WORKSPACE_DIRECTORY", os.getcwd()),
        help="Repository root (default: the workspace under `bazel run`, else the working directory).",
    )
    parser.add_argument("--dry-run", action="store_true", help="Report what would change without writing.")
    args = parser.parse_args(argv)
    args.repo_root = os.path.abspath(args.repo_root)
    if not os.path.isdir(os.path.join(args.repo_root, SCOPE_ROOTS[0])):
        parser.error(f"--repo-root {args.repo_root} has no {SCOPE_ROOTS[0]}")
    return args


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    args = _parseArgs(sys.argv[1:] if argv is None else argv)
    result = runRename(args.repo_root, dryRun=args.dry_run)
    for relativePath in result.rewrittenFiles:
        logger.info("rewrote %s", relativePath)
    for oldPath, newPath in result.renamedPaths:
        logger.info("renamed %s -> %s", oldPath, newPath)
    logger.info(
        "%s %d files, renamed %d paths",
        "would rewrite" if args.dry_run else "rewrote",
        len(result.rewrittenFiles),
        len(result.renamedPaths),
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
