"""Build the operator image's dependency layer with `uv`.

`uv` resolves and installs the requirements for the image's platform, not the
host's: Linux x86_64 manylinux, CPython 3.12, binary wheels only, no `.pyc`
files, into `/app/site-packages` (lumesof/OPERATOR_IMAGE_BUILD_DESIGN.md
section 2, "Dependency layer"). Environment markers are evaluated for that
target, so a build on macOS picks the Linux dependencies. A wheel installed
from a local path or a `file://` index carries uv's `uv_cache.json` with the
wheel file's modification time, so touching such a wheel changes the digest.
"""

from __future__ import annotations

import logging
import os
import re
import shlex
import stat
import subprocess
import sys
import tempfile
from collections.abc import Sequence

from lumecode.actgraph.runtime.v1.image_build.oci_image_writer import Layer, LayerFile, buildLayer
from lumecode.actgraph.runtime.v1.image_build.operator_image_spec import SITE_PACKAGES_DIR

_LOGGER = logging.getLogger(__name__)

# The base image is Ubuntu 24.04, whose glibc is 2.39; uv offers that exact
# manylinux level, so wheels up to manylinux_2_39 are accepted.
DEFAULT_PLATFORM = "x86_64-manylinux_2_39"
DEFAULT_PYTHON_VERSION = "3.12"


class DependencyLayerError(Exception):
    """The requirements could not be resolved or installed for the image."""


def _uvCommand(
    requirementsFile: str | None,
    extra: Sequence[str],
    targetDir: str,
    *,
    indexUrl: str | None,
    findLinks: Sequence[str],
    noIndex: bool,
    pythonPlatform: str,
    pythonVersion: str,
) -> list[str]:
    # Imported here: `lumesof.actgraph` imports the builder, and Bazel apps that
    # import the SDK do not carry uv in their locks.
    from uv import find_uv_bin

    command = [
        find_uv_bin(),
        "pip",
        "install",
        # uv needs some interpreter to start, though not one of the target
        # version; the one running this code always exists.
        "--python",
        sys.executable,
        "--no-python-downloads",
        "--target",
        targetDir,
        "--python-platform",
        pythonPlatform,
        "--python-version",
        pythonVersion,
        "--only-binary",
        ":all:",
        "--no-compile-bytecode",
        # Copies, so a user's UV_LINK_MODE=symlink cannot leave links into
        # uv's cache in the layer.
        "--link-mode",
        "copy",
    ]
    if indexUrl is not None:
        command += ["--index-url", indexUrl]
    for link in findLinks:
        command += ["--find-links", link]
    if noIndex:
        command.append("--no-index")
    # uv reads the file itself, so pins, `-r` includes and `--hash` options on
    # a line work. `--require-hashes` does not: the SDK pin in `extra` has no
    # hash.
    if requirementsFile is not None:
        command += ["-r", requirementsFile]
    return command + ["--", *extra]


# Top-level entries of the install target that are not shipped: console
# scripts, whose shebangs name the build host's interpreter, and uv's lock file.
_SKIPPED_TOP_LEVEL = ("bin", ".lock")


def _uvEnv() -> dict[str, str]:
    """Return the environment for uv: the caller's, without `UV_COMPILE_BYTECODE`.

    That variable would conflict with `--no-compile-bytecode`. Every other
    variable, such as index settings, still applies.
    """
    env = dict(os.environ)
    env.pop("UV_COMPILE_BYTECODE", None)
    return env


def _redactArgument(argument: str) -> str:
    """Return `argument` with the user info of every URL in it replaced by `***`.

    It matches anywhere in the argument, so a URL inside a requirement such as
    `pkg @ https://user:token@host/pkg.whl` is redacted too.
    """
    return re.sub(r"(://)[^/@\s]+@", r"\1***@", argument)


def _collectFiles(targetDir: str) -> dict[str, LayerFile]:
    """Return the installed files under `targetDir` at their paths under `SITE_PACKAGES_DIR`.

    `__pycache__` directories and `*.pyc` files are left out, as in source
    capture, and so are the top-level `bin/` directory and `.lock` file.
    """
    files: dict[str, LayerFile] = {}
    for directory, dirNames, fileNames in os.walk(targetDir):
        isTop = directory == targetDir
        dirNames[:] = sorted(
            name for name in dirNames if name != "__pycache__" and not (isTop and name in _SKIPPED_TOP_LEVEL)
        )
        for name in sorted(fileNames):
            if name.endswith(".pyc") or (isTop and name in _SKIPPED_TOP_LEVEL):
                continue
            path = os.path.join(directory, name)
            statResult = os.lstat(path)
            if not stat.S_ISREG(statResult.st_mode):
                raise DependencyLayerError(f"uv installed {path}, which is not a regular file")
            relative = os.path.relpath(path, targetDir).replace(os.sep, "/")
            with open(path, "rb") as handle:
                data = handle.read()
            mode = 0o755 if statResult.st_mode & 0o111 else 0o644
            files[f"{SITE_PACKAGES_DIR}/{relative}"] = LayerFile(data, mode=mode)
    return files


def buildDependencyLayer(
    requirementsFile: str | None,
    extra: Sequence[str] = (),
    *,
    indexUrl: str | None = None,
    findLinks: Sequence[str] = (),
    noIndex: bool = False,
    pythonPlatform: str = DEFAULT_PLATFORM,
    pythonVersion: str = DEFAULT_PYTHON_VERSION,
) -> Layer:
    """Install the requirements file and `extra` for the image's platform and return them as a layer.

    `requirementsFile` is a requirements file or `None`; `extra` holds more
    requirement strings, such as the SDK pin. `pythonPlatform` and
    `pythonVersion` set the target the markers are evaluated for. A failed
    resolve or install raises `DependencyLayerError` with uv's stderr.

    With a file, uv runs in the file's directory, so a relative path in the
    file, such as `./vendor/pkg.whl`, is read from there, not from the
    caller's working directory.
    """
    workDir = None
    if requirementsFile is not None:
        requirementsFile = os.path.abspath(requirementsFile)
        workDir = os.path.dirname(requirementsFile)
    # Local paths are made absolute, since uv may run in another directory.
    findLinks = [link if "://" in link else os.path.abspath(link) for link in findLinks]
    with tempfile.TemporaryDirectory(prefix="site-packages-") as targetDir:
        command = _uvCommand(
            requirementsFile,
            extra,
            targetDir,
            indexUrl=indexUrl,
            findLinks=findLinks,
            noIndex=noIndex,
            pythonPlatform=pythonPlatform,
            pythonVersion=pythonVersion,
        )
        _LOGGER.info(f"running {shlex.join(_redactArgument(argument) for argument in command)}")
        result = subprocess.run(command, capture_output=True, text=True, env=_uvEnv(), cwd=workDir)
        if result.returncode != 0:
            raise DependencyLayerError(
                f"uv could not install the requirements for {pythonPlatform}, Python {pythonVersion} "
                f"(exit {result.returncode}):\n{result.stderr.strip()}"
            )
        _LOGGER.info(f"uv output:\n{result.stderr.strip()}")
        return buildLayer(_collectFiles(targetDir))
