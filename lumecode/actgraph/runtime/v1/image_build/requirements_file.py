"""Resolve an operator's requirements file (lumesof/OPERATOR_IMAGE_BUILD_DESIGN.md section 4.1).

Standard library only: `//lumecode/actgraph/runtime/v1/graph` uses it to
compare the files two nodes of one class name.
"""

from __future__ import annotations

import os
import sys


def resolveRequirementsFile(operatorClass: type, requirements: str | os.PathLike | None) -> str | None:
    """Return the absolute real path of the requirements file of `operatorClass`, or `None` for `None`.

    A relative path is resolved against the directory of the file that defines
    the class; an absolute path is used as is. Raises `TypeError` for anything
    but a `str` path, an `os.PathLike` giving a `str`, or `None`. Raises
    `ValueError` for an empty path, for a relative path when the class's module
    has no file, and for a path that exists but is not a file. Raises
    `FileNotFoundError` when nothing exists at the path.
    """
    if requirements is None:
        return None
    if isinstance(requirements, (list, tuple)):
        raise TypeError("requirements is a path to a requirements file, not a list of packages")
    if not isinstance(requirements, (str, os.PathLike)):
        raise TypeError(f"requirements must be a path to a requirements file or None, got {type(requirements).__name__}")
    path = os.fspath(requirements)
    if not isinstance(path, str):
        raise TypeError(f"requirements must be a str path, got a {type(path).__name__} path")
    if not path:
        raise ValueError(f"requirements of class {operatorClass.__name__} is an empty path")
    if not os.path.isabs(path):
        module = sys.modules.get(operatorClass.__module__)
        moduleFile = getattr(module, "__file__", None)
        if not moduleFile:
            raise ValueError(
                f"class {operatorClass.__name__} has no module file to resolve the requirements file "
                f"{path!r} against; pass an absolute path"
            )
        path = os.path.join(os.path.dirname(os.path.abspath(moduleFile)), path)
    resolved = os.path.realpath(path)
    if os.path.exists(resolved) and not os.path.isfile(resolved):
        raise ValueError(f"requirements file {resolved} of class {operatorClass.__name__} is not a file")
    if not os.path.isfile(resolved):
        raise FileNotFoundError(f"requirements file {resolved} of class {operatorClass.__name__} does not exist")
    return resolved
