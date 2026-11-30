"""Fixed settings of an SDK-built operator image, and its code layer.

The paths, user, workdir, entrypoint and env follow
lumesof/OPERATOR_IMAGE_BUILD_DESIGN.md section 2.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from lumecode.actgraph.runtime.v1.image_build.oci_image_writer import Layer, buildLayer

if TYPE_CHECKING:
    from lumecode.actgraph.runtime.v1.image_build.source_capture import CapturedSource

SOURCE_DIR = "/app/src"
SITE_PACKAGES_DIR = "/app/site-packages"
USER = "appuser"
WORKDIR = "/home/appuser"
RUNNER_MODULE = "lumecode.actgraph.runtime.v1.image_build.operator_runner"


def operatorEntrypoint(moduleName: str, className: str) -> list[str]:
    """Return the image entrypoint that runs `<moduleName>:<className>` through the runner."""
    return ["/usr/bin/tini", "--", "python3", "-m", RUNNER_MODULE, f"{moduleName}:{className}"]


def operatorEnv() -> dict[str, str]:
    """Return the env the image sets on top of the base env."""
    return {"PYTHONPATH": f"{SOURCE_DIR}:{SITE_PACKAGES_DIR}"}


def buildCodeLayer(captured: CapturedSource) -> Layer:
    """Return the code layer: the captured files at their paths under `SOURCE_DIR`."""
    return buildLayer(captured.files)
