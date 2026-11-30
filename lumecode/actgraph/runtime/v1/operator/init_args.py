"""Shared validation and expansion helpers for operator ``init_args``.

``init_args`` travel from DAG authoring (``FlowGraph.createOperator``) through the
DAG proto and the flow server, and are finally expanded by the operator sidecar
into CLI flags appended to the operator container command. Because the expanded
flags land in the *operator's* argv, the reserved set below is what
``Operator.runMain`` owns -- not the sidecar's own flag namespace.

This module is intentionally dependency-free so every layer can import it.
"""

from __future__ import annotations

import json
from typing import Mapping

# Flags owned by Operator.runMain; init_args must never shadow them. The sidecar
# appends init_args after its own --sidecar-uri token, and argparse is
# last-wins, so an unchecked key here would redirect the operator's sidecar
# connection or make the container exit on --help.
RESERVED_INIT_ARG_FLAGS = frozenset({"--sidecar-uri", "--help", "-h"})


def normalizeInitArgFlag(key: str) -> str:
    """Return the CLI flag form of an ``init_args`` key.

    Keys may be written bare (``threshold``) or already flagged (``--threshold``).
    Single-dash keys are preserved so short flags do not become ``---h``.
    """
    return key if key.startswith("-") else f"--{key}"


def validateInitArgKey(key: str) -> str:
    """Validate one ``init_args`` key and return its normalized flag form.

    Raises:
        ValueError: If the key is empty, malformed, or reserved.
    """
    if not isinstance(key, str) or not key.strip():
        raise ValueError("init_args keys must be non-empty strings.")
    if key != key.strip():
        raise ValueError(f"init_args key must not have leading/trailing whitespace: {key!r}")
    if any(char.isspace() for char in key):
        raise ValueError(f"init_args key must not contain whitespace: {key!r}")
    if "=" in key:
        raise ValueError(
            f"init_args key must not contain '='; pass the value separately: {key!r}"
        )
    flag = normalizeInitArgFlag(key)
    if flag in RESERVED_INIT_ARG_FLAGS:
        reserved = ", ".join(sorted(RESERVED_INIT_ARG_FLAGS))
        raise ValueError(f"init_args key {key!r} maps to reserved flag {flag!r} (reserved: {reserved})")
    return flag


def validateInitArgs(init_args: Mapping[str, str], *, operatorName: str | None = None) -> None:
    """Validate an authoring-time ``init_args`` mapping.

    Values must already be strings because the DAG proto field is
    ``map<string, string>``; coercing here would hide the mismatch until
    proto serialization, which reports neither the operator nor the key.

    Raises:
        ValueError: If any key or value is unusable.
    """
    if init_args is None:
        return
    if not isinstance(init_args, Mapping):
        raise ValueError(f"init_args must be a mapping, got: {type(init_args).__name__}")
    where = f" for operator {operatorName!r}" if operatorName else ""
    for key, value in init_args.items():
        try:
            validateInitArgKey(key)
        except ValueError as exc:
            raise ValueError(f"{exc}{where}") from exc
        if not isinstance(value, str):
            raise ValueError(
                f"init_args value for key {key!r}{where} must be a string, "
                f"got {type(value).__name__}: {value!r}"
            )


def expandInitArgs(init_args_json: str) -> list[str]:
    """Deserialize an ``--operator-init-args`` JSON object into CLI tokens.

    Wire-side counterpart to :func:`validateInitArgs`. Values must be JSON
    strings: the only real producer is the flow server serializing the DAG's
    ``map<string, string>`` field, so anything else is a malformed payload.
    Requiring strings also keeps this byte-for-byte equivalent to the braft C++
    sidecar's expander, which must agree with it on the same wire format --
    coercion would diverge (Python ``str(True)`` is ``"True"``, folly's is
    ``"true"``).

    Returns:
        A flat ``[--key, value, ...]`` list, empty when the input is blank.

    Raises:
        ValueError: If the payload is not a JSON object, a key is reserved, or
            any value is not a JSON string.
    """
    if not init_args_json or not init_args_json.strip():
        return []
    try:
        mapping = json.loads(init_args_json)
    except json.JSONDecodeError as exc:
        raise ValueError(f"--operator-init-args is not valid JSON: {init_args_json!r}") from exc
    if not isinstance(mapping, dict):
        raise ValueError(
            f"--operator-init-args must be a JSON object, got: {type(mapping).__name__}"
        )
    result: list[str] = []
    for key, value in mapping.items():
        flag = validateInitArgKey(key)
        if not isinstance(value, str):
            raise ValueError(
                f"--operator-init-args value for key {key!r} must be a JSON string, "
                f"got {type(value).__name__}: {value!r}"
            )
        result.extend([flag, value])
    return result
