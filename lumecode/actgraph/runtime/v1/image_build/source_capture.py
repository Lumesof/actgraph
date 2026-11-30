"""Capture an operator class's source for the code layer.

The rules are lumesof/OPERATOR_IMAGE_BUILD_DESIGN.md section 3: the top-level
package directory of the class's module, or the single module file when it is
not in a package. Dotfiles, dot-directories, `__pycache__` and `*.pyc` are
left out. A symlink is stored as its target's content when the target is
inside the root, is left out when its target is excluded, and fails the
capture when the target is outside the root. A class from
`__main__`, a nested class, a class not bound at module level under its own
name, a package that is not a directory on disk, and a namespace package
spread over more than one directory are refused.
"""

from __future__ import annotations

import dataclasses
import os
import stat
import sys
from typing import TextIO

from lumecode.actgraph.runtime.v1.image_build.oci_image_writer import LayerFile
from lumecode.actgraph.runtime.v1.image_build.operator_image_spec import SOURCE_DIR


class SourceCaptureError(Exception):
    """The operator's source cannot be captured."""


@dataclasses.dataclass(frozen=True)
class CapturedSource:
    """An operator class's source.

    `files` maps in-image paths under `/app/src` to file contents, sorted by
    path.
    """

    moduleName: str
    className: str
    files: dict[str, LayerFile]


def _isExcluded(name: str, isDirectory: bool) -> bool:
    if name.startswith(".") or name == "__pycache__":
        return True
    return not isDirectory and name.endswith(".pyc")


def _fileMode(statResult: os.stat_result) -> int:
    return 0o755 if statResult.st_mode & 0o111 else 0o644


def _isInside(path: str, root: str) -> bool:
    return path == root or path.startswith(root + os.sep)


def _error(label: str, reason: str) -> SourceCaptureError:
    return SourceCaptureError(f"cannot capture the source of {label}: {reason}")


def _targetIsExcluded(target: str, rootReal: str, isDirectory: bool) -> bool:
    """Return whether any component of `target`, relative to the root, is excluded."""
    relative = os.path.relpath(target, rootReal)
    if relative == os.curdir:
        return False
    parts = relative.split(os.sep)
    for index, part in enumerate(parts):
        if _isExcluded(part, isDirectory or index < len(parts) - 1):
            return True
    return False


class _Walker:
    """Collect the files under one package root."""

    def __init__(self, label: str, rootReal: str, imageRoot: str) -> None:
        self._label = label
        self._rootReal = rootReal
        self._imageRoot = imageRoot
        # Real paths of the directories on the current descent. A directory
        # seen again on another path (a symlink to a sibling) is walked again
        # under that path; one already on the descent is a loop.
        self._descent: set[str] = set()
        self.files: dict[str, LayerFile] = {}

    def walk(self, directory: str, relative: str) -> None:
        directoryReal = os.path.realpath(directory)
        if directoryReal in self._descent:
            raise _error(self._label, f"symlink {directory} makes a loop")
        self._descent.add(directoryReal)
        try:
            for entry in sorted(os.scandir(directory), key=lambda item: item.name):
                self._addEntry(entry, relative)
        finally:
            self._descent.remove(directoryReal)

    def _addEntry(self, entry: os.DirEntry, relative: str) -> None:
        path = entry.path
        isDirectory = os.path.isdir(path)
        if _isExcluded(entry.name, isDirectory):
            return
        if entry.is_symlink():
            target = os.path.realpath(path)
            if not _isInside(target, self._rootReal):
                raise _error(self._label, f"symlink {path} resolves to {target}, outside {self._rootReal}")
            if not os.path.exists(target):
                raise _error(self._label, f"symlink {path} points to {target}, which does not exist")
            if _targetIsExcluded(target, self._rootReal, isDirectory):
                return
        childRelative = f"{relative}/{entry.name}" if relative else entry.name
        if isDirectory:
            self.walk(path, childRelative)
            return
        statResult = os.stat(path)
        if not stat.S_ISREG(statResult.st_mode):
            raise _error(self._label, f"{path} is not a regular file")
        with open(path, "rb") as handle:
            data = handle.read()
        self.files[f"{self._imageRoot}/{childRelative}"] = LayerFile(data, mode=_fileMode(statResult))


def captureOperatorSource(operatorClass: type) -> CapturedSource:
    """Return the source files of `operatorClass` for the code layer.

    Raises `SourceCaptureError` naming the class and the reason when the
    source cannot be captured.
    """
    moduleName = operatorClass.__module__
    className = operatorClass.__qualname__
    label = f"{moduleName}:{className}"

    module = sys.modules.get(moduleName)
    if moduleName == "__main__" or (module is not None and module.__name__ == "__main__"):
        raise _error(label, "the class is defined in __main__, which the image cannot import; move it into a module")
    if module is None:
        raise _error(label, f"module {moduleName} is not imported")
    if "." in className:
        raise _error(label, "the class is nested; define it at module level")
    if getattr(module, className, None) is not operatorClass:
        raise _error(
            label,
            f"the class is not the module attribute {className}, so the image cannot import it; "
            "define it at module level under its own name",
        )

    topName = moduleName.partition(".")[0]
    topModule = sys.modules.get(topName)
    if topModule is None:
        raise _error(label, f"top-level module {topName} is not imported")

    topPaths = getattr(topModule, "__path__", None)
    if topPaths is None:
        moduleFile = getattr(topModule, "__file__", None)
        if not moduleFile or not moduleFile.endswith(".py") or not os.path.isfile(moduleFile):
            raise _error(label, f"module {topName} has no .py source file on disk")
        statResult = os.stat(moduleFile)
        with open(moduleFile, "rb") as handle:
            data = handle.read()
        files = {f"{SOURCE_DIR}/{topName}.py": LayerFile(data, mode=_fileMode(statResult))}
        return CapturedSource(moduleName=moduleName, className=className, files=files)

    paths = list(topPaths)
    if len(paths) != 1:
        raise _error(label, f"namespace package {topName} is spread over more than one directory: {paths}")
    rootReal = os.path.realpath(paths[0])
    if not os.path.isdir(rootReal):
        raise _error(label, f"package {topName} is not a directory on disk (for example a zip)")
    walker = _Walker(label, rootReal, f"{SOURCE_DIR}/{topName}")
    walker.walk(rootReal, "")
    files = dict(sorted(walker.files.items()))
    return CapturedSource(moduleName=moduleName, className=className, files=files)


def printFileList(captured: CapturedSource, stream: TextIO | None = None) -> None:
    """Write the code layer's file list: a header line, then one in-image path per line."""
    stream = stream if stream is not None else sys.stdout
    stream.write(f"Code layer for {captured.moduleName}:{captured.className} ({len(captured.files)} files):\n")
    for path in captured.files:
        stream.write(f"{path}\n")
