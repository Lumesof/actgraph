"""The declared KV store name rule (dataflow model §6.1).

The authoritative rule is the substrate state machine's
`KvStoreTable::validateKvName` (`braft_opnet/state_machine/kv_store_table.cc`),
which AttachKv applies: 1 to 128 bytes, each from A-Z, a-z, 0-9, '_', '.' and
'-'. Flow Server checks it at DAG submit and the OpNet server at CreateNodes,
so a name AttachKv would refuse never reaches a sidecar, whose startup it
would fail. Standard library only.
"""

from __future__ import annotations

import re
from collections.abc import Iterable

KV_STORE_NAME_PATTERN = re.compile(r"[A-Za-z0-9_.-]{1,128}")


def validateKvStoreNames(names: Iterable[str]) -> None:
    """Raise `ValueError` for the first invalid or repeated name in `names`.

    The message starts with "declares KV store", for the caller to prefix with
    the declaring operator or node.
    """

    seen: set[str] = set()
    for name in names:
        if not KV_STORE_NAME_PATTERN.fullmatch(name):
            raise ValueError(
                f"declares KV store {name!r}; a KV store name is 1 to 128 "
                "characters from A-Z, a-z, 0-9, '.', '_' and '-'."
            )
        if name in seen:
            raise ValueError(f'declares KV store "{name}" more than once.')
        seen.add(name)
