"""YAML manifest bundle loading for config-query snapshot derivation."""

from __future__ import annotations

from pathlib import Path

import yaml


class ManifestBundleError(ValueError):
    """Raised when a manifest bundle cannot be loaded as YAML."""


def loadManifestBundle(bundlePath: str | Path) -> tuple[object, ...]:
    path = Path(bundlePath)
    if path.suffix.lower() == ".json":
        raise ManifestBundleError(f"JSON manifest bundles are not supported: {path}")

    try:
        rawText = path.read_text(encoding="utf-8")
    except OSError as exc:
        raise ManifestBundleError(f"Failed to read manifest bundle at {path}: {exc}") from exc

    strippedText = rawText.lstrip()
    if strippedText.startswith("{") or strippedText.startswith("["):
        raise ManifestBundleError(f"Manifest bundle must be YAML, JSON is not supported: {path}")

    try:
        documents = tuple(document for document in yaml.safe_load_all(rawText) if document is not None)
    except yaml.YAMLError as exc:
        raise ManifestBundleError(f"Failed to parse manifest bundle YAML at {path}: {exc}") from exc

    if not documents:
        raise ManifestBundleError(f"Manifest bundle at {path} did not contain any YAML documents.")
    return documents
