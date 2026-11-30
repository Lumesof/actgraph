#!/usr/bin/env python3
"""PostgreSQL-aware SQLAlchemy model generation.

sqlacodegen turns a ``VARCHAR`` column carrying a ``CHECK (col IN (...))``
constraint into ``Enum(..., native_enum=False)``. Its detection regex only
matches the ``IN (...)`` spelling, which is what CockroachDB stores. PostgreSQL
normalises ``IN (list)`` into ``= ANY (ARRAY[...])`` at parse time, and
``pg_get_constraintdef`` returns that normalised form, so the stock generator
silently emits a plain ``String(n)`` instead.

This module drives sqlacodegen in process with a generator subclass that also
recognises the PostgreSQL rendering, so a schema keeps the same Python surface
whichever engine backs it. Working in the reflected ``Table`` metadata is the
same layer sqlacodegen itself operates at; it avoids post-processing generated
text.

The repository forbids native database enums (see
``lumecode/crdb/schemas/AGENTS.md``), so every enum this emits is
``native_enum=False``.
"""

from __future__ import annotations

import re
from typing import Any

_RE_ENUM_ITEM = re.compile(r"'(.*?)(?<!\\)'")

# Matches PostgreSQL's normalised form of an IN-list CHECK constraint, e.g.
#   status::text = ANY (ARRAY['A'::text::character varying, ...]::text[])
#   (status)::text = ANY ((ARRAY['A'::character varying, ...])::text[])
# Both renderings occur; tolerate the parentheses PostgreSQL adds around the
# column term and around the ARRAY expression.
_RE_PG_ENUM_CHECK = re.compile(
    r"^\(*\s*(?:[^\s.(]+\.)?\(?\"?([A-Za-z_][A-Za-z0-9_]*)\"?\)?\s*::\s*text"
    r"\s*=\s*ANY\s*\(+\s*\(?\s*ARRAY\s*\[(.+?)\]",
    re.DOTALL,
)


def buildPgDeclarativeGenerator():  # type: ignore[no-untyped-def]
    """Return a DeclarativeGenerator subclass that understands PostgreSQL enums.

    Imported lazily so that this module stays importable without sqlacodegen
    on the path.
    """
    from sqlalchemy import CheckConstraint, Enum, String, Table
    from sqlacodegen.generators import DeclarativeGenerator
    from sqlacodegen.utils import get_compiled_expression

    class PgDeclarativeGenerator(DeclarativeGenerator):  # type: ignore[misc]
        """DeclarativeGenerator that also detects PostgreSQL enum CHECKs."""

        def _convertPgEnumChecks(self, table: Table) -> None:
            """Turn PostgreSQL ``= ANY (ARRAY[...])`` CHECKs into Enum columns."""
            for constraint in table.constraints.copy():
                if not isinstance(constraint, CheckConstraint):
                    continue

                sqltext = get_compiled_expression(constraint.sqltext, self.bind)
                match = _RE_PG_ENUM_CHECK.match(sqltext.strip())
                if not match:
                    continue

                colname = match.group(1)
                if colname not in table.c:
                    continue

                column = table.c[colname]
                if not isinstance(column.type, String):
                    continue
                if isinstance(column.type, Enum):
                    continue

                options = _RE_ENUM_ITEM.findall(match.group(2))
                if not options:
                    continue

                # Preserve declaration order, drop duplicates that the
                # ``'X'::text::character varying`` double cast can introduce.
                seen: dict[str, None] = {}
                for option in options:
                    seen.setdefault(option, None)

                table.constraints.remove(constraint)
                column.type = Enum(*seen.keys(), native_enum=False)

        def fix_column_types(self, table: Table) -> None:
            # Run before the base implementation so the converted columns go
            # through the same type-adaptation pass the CockroachDB path uses.
            self._convertPgEnumChecks(table)
            super().fix_column_types(table)

        def render_column_type(self, coltype: Any) -> str:
            rendered = super().render_column_type(coltype)
            # sqlacodegen sets native_enum on the type object but never renders
            # it: Enum takes it through **kw, and the renderer only reflects
            # named __init__ parameters. Without this the emitted Enum would
            # default to a native PostgreSQL enum type.
            if isinstance(coltype, Enum) and "native_enum" not in rendered:
                if rendered.endswith(")"):
                    return rendered[:-1].rstrip() + ", native_enum=False)"
                return rendered + "(native_enum=False)"
            return rendered

    return PgDeclarativeGenerator


def generatePostgresModels(db_url: str, out_py: str) -> int:
    """Reflect ``db_url`` and write SQLAlchemy models to ``out_py``.

    Returns 0 on success, non-zero on failure.
    """
    import os
    import sys

    try:
        from sqlalchemy import MetaData
        from sqlalchemy.engine import create_engine
    except Exception as e:  # pragma: no cover - import guard
        print(f"Failed to import SQLAlchemy: {e}", file=sys.stderr)
        return 1

    try:
        generator_class = buildPgDeclarativeGenerator()
    except Exception as e:  # pragma: no cover - import guard
        print(f"Failed to load sqlacodegen: {e}", file=sys.stderr)
        return 1

    out_abs = os.path.abspath(out_py)
    os.makedirs(os.path.dirname(out_abs), exist_ok=True)

    try:
        engine = create_engine(db_url)
        metadata = MetaData()
        generator = generator_class(metadata, engine, set())
        metadata.reflect(engine, None, generator.views_supported, None)
        rendered = generator.generate()
    except Exception as e:
        print(f"Failed to generate PostgreSQL models: {e}", file=sys.stderr)
        return 1

    try:
        with open(out_abs, "w", encoding="utf-8") as f:
            f.write(rendered)
    except Exception as e:
        print(f"Failed to write {out_abs}: {e}", file=sys.stderr)
        return 1

    return 0
