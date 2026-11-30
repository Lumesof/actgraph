"""Keeps a lumectl test process's local state out of every shared directory.

Every lumectl test module ends with `runTests()` in place of `unittest.main()`.
Before any test runs it points `LUMESOF_CONFIG_DIR` at a fresh directory under
`TEST_TMPDIR`, and `HOME` at a fresh one, for the whole process and every
subprocess it starts. A test that sets its own `LUMESOF_CONFIG_DIR` still does;
it restores this one afterwards.

Why: with `LUMESOF_CONFIG_DIR` unset, or a code path handed an `environ`
without it, lumectl opens `~/.config/lumesof/lumectl.db`. On a CI host `HOME`
is shared by every job, so one branch's newer lumectl migrated that file and an
older branch's run then refused it (CI run 44968773681: local state schema
version 2 is newer than the version 1 this lumectl knows).

The guard has two halves:

- A tripwire. The default directory under the test `HOME` holds a real local
  state database whose schema version no lumectl knows, so any test that opens
  the default store -- to read or to write -- fails there with
  `UnknownSchemaVersionError` naming the file, the CI failure made certain.
  (A read of an absent file creates nothing and reports no session, so an
  empty `HOME` alone would let a stray read pass.)
- An audit hook. A test that catches the tripwire's error would otherwise
  pass, so every `sqlite3.connect` of the tripwire is recorded, and any one
  fails the run however the test handled it.
- A final check. After the tests the default directory must hold exactly the
  untouched tripwire; anything else fails the run, naming what was left.

As `unittest.main` does from Python 3.12, a run where no test ran and none was
skipped exits 5, before the guard is consulted.
"""

from __future__ import annotations

import logging
import os
import sqlite3
import sys
import tempfile
import unittest
import urllib.parse
from pathlib import Path

from lumecode.actgraph.local_state.local_state import (
    CONFIG_DIR_ENV_VAR,
    DATABASE_FILE_NAME,
    DEFAULT_CONFIG_DIR,
)

logger = logging.getLogger(__name__)

#: The tripwire's `user_version`: newer than any lumectl will ever know.
TRIPWIRE_SCHEMA_VERSION = 1_000_000

#: `unittest.main`'s exit status when no test ran and none was skipped.
NO_TESTS_EXIT_CODE = 5


def defaultConfigDirUnder(home: Path) -> Path:
    """Where lumectl's default config directory resolves with `HOME=home`."""
    return home / DEFAULT_CONFIG_DIR.relative_to("~")


def _schemaVersion(path: Path) -> int:
    connection = sqlite3.connect(f"{path.absolute().as_uri()}?mode=ro", uri=True)
    try:
        return int(connection.execute("PRAGMA user_version").fetchone()[0])
    finally:
        connection.close()


def plantTripwire(home: Path) -> Path:
    """The default store under `home`, at a schema version no lumectl opens."""
    directory = defaultConfigDirUnder(home)
    directory.mkdir(parents=True, mode=0o700)
    path = directory / DATABASE_FILE_NAME
    connection = sqlite3.connect(path)
    try:
        connection.execute(f"PRAGMA user_version = {TRIPWIRE_SCHEMA_VERSION}")
        connection.commit()
    finally:
        connection.close()
    return path


def isolateLocalState() -> tuple[Path, Path]:
    """Points `HOME` and `LUMESOF_CONFIG_DIR` at fresh directories under
    `TEST_TMPDIR` and plants the tripwire; returns `(home, configDir)`."""
    root = Path(tempfile.mkdtemp(prefix="lumectl_local_state_", dir=os.environ.get("TEST_TMPDIR")))
    home = root / "home"
    home.mkdir()
    configDir = root / "config"
    configDir.mkdir()
    tripwire = plantTripwire(home)
    os.environ["HOME"] = str(home)
    os.environ[CONFIG_DIR_ENV_VAR] = str(configDir)
    logger.info(
        f"lumectl local state isolated: HOME={home} {CONFIG_DIR_ENV_VAR}={configDir}; "
        f"tripwire {tripwire} (schema version {TRIPWIRE_SCHEMA_VERSION})"
    )
    return home, configDir


def defaultConfigDirLeak(home: Path) -> str | None:
    """What a test did to the default config directory under `home`, or `None`
    when it holds exactly the untouched tripwire."""
    directory = defaultConfigDirUnder(home)
    tripwire = directory / DATABASE_FILE_NAME
    entries = sorted(str(path.relative_to(directory)) for path in directory.rglob("*")) if directory.exists() else []
    problem = None
    if entries != [DATABASE_FILE_NAME]:
        problem = f"it holds {entries}, not only the tripwire {DATABASE_FILE_NAME}"
    else:
        version = _schemaVersion(tripwire)
        if version != TRIPWIRE_SCHEMA_VERSION:
            problem = f"the tripwire's schema version is {version}, not {TRIPWIRE_SCHEMA_VERSION}"
    if problem is None:
        return None
    return (
        f"a test touched the default lumectl config directory {directory}: {problem}; "
        f"pass the test's own {CONFIG_DIR_ENV_VAR} to every code path that reads local state"
    )


def _connectedPath(database: object) -> Path | None:
    """The file a `sqlite3.connect` argument names: a path or a `file:` URI."""
    try:
        text = os.fsdecode(os.fspath(database))
    except TypeError:
        return None
    if text.startswith("file:"):
        text = urllib.parse.unquote(urllib.parse.urlsplit(text).path)
    if not text or text == ":memory:":
        return None
    return Path(text).resolve()


class TripwireConnections:
    """Records every `sqlite3.connect` of the tripwire while armed.

    An audit hook cannot be removed, so `disarm()` stops the recording; the
    guard's own reads of the tripwire come after it.
    """

    def __init__(self, tripwire: Path) -> None:
        self._tripwire = tripwire.resolve()
        self._armed = False
        self.connections: list[str] = []

    def arm(self) -> None:
        self._armed = True

    def disarm(self) -> None:
        self._armed = False

    def auditHook(self, event: str, args: tuple) -> None:
        if not self._armed or event != "sqlite3.connect" or not args:
            return
        if _connectedPath(args[0]) == self._tripwire:
            self.connections.append(os.fsdecode(os.fspath(args[0])))

    def failure(self) -> str | None:
        if not self.connections:
            return None
        return (
            f"a test opened the tripwire {self._tripwire} in the default lumectl config "
            f"directory {len(self.connections)} time(s) ({self.connections}); pass the "
            f"test's own {CONFIG_DIR_ENV_VAR} to every code path that reads local state"
        )


def runTests() -> None:
    """`unittest.main()` with the local state isolated, then the guard."""
    # INFO by default (a no-op when the module configured logging already).
    logging.basicConfig(level=logging.INFO)
    home, _ = isolateLocalState()
    connections = TripwireConnections(defaultConfigDirUnder(home) / DATABASE_FILE_NAME)
    sys.addaudithook(connections.auditHook)
    connections.arm()
    program = unittest.main(exit=False)
    connections.disarm()
    result = program.result
    if result.testsRun == 0 and not result.skipped:
        sys.exit(NO_TESTS_EXIT_CODE)
    failures = [problem for problem in (connections.failure(), defaultConfigDirLeak(home)) if problem is not None]
    for problem in failures:
        logger.error(problem)
        print(f"FAILED (local state guard): {problem}", file=sys.stderr)
    if failures:
        sys.exit(1)
    sys.exit(0 if result.wasSuccessful() else 1)
