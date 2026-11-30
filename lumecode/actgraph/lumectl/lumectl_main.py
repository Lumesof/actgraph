from __future__ import annotations

import logging
import sys

from lumecode.actgraph.lumectl.core.cli_root import runCli
from lumecode.actgraph.lumectl.core.verbosity import DEFAULT_VERBOSITY, applyVerbosity


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    # The request loggers off the terminal from the start; `runCli` applies
    # `--verbosity` once it is parsed.
    applyVerbosity(DEFAULT_VERBOSITY)
    return runCli(argv)


if __name__ == "__main__":
    sys.exit(main())
