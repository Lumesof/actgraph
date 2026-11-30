"""Text from a server or the local state, fit to print in a table or a message.

`connections` and `auth list` show values another party chose (a connection's
name, a signed-in account's email); a control character in one could break a
table's columns or send the terminal an escape sequence.
"""

from __future__ import annotations

import unicodedata

# Unicode categories `printable` replaces: controls (escape sequences
# included), format characters (bidirectional overrides included), lone
# surrogates, and line and paragraph separators.
_UNPRINTABLE_CATEGORIES = frozenset({"Cc", "Cf", "Cs", "Zl", "Zp"})


def printable(text: str) -> str:
    """`text` with every control, format, surrogate and line or paragraph separator replaced by a space.

    Never truncated: a gateway instruction is shown whole.
    """
    return "".join(
        " " if unicodedata.category(character) in _UNPRINTABLE_CATEGORIES else character for character in text
    )
