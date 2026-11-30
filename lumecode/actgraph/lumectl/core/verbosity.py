"""lumectl's `--verbosity`: which log records reach the terminal (lumectl design, Commands).

`lumectl_main.py` configures the root logger once (`logging.basicConfig`,
stderr, message only) and `runCli` applies the parsed flag with
`applyVerbosity`. The root level is the flag's. The request loggers
(`REQUEST_LOGGERS`: `httpx`, `httpcore` and CTS's own client, which logs
each mint) log a line per request at INFO, which is noise on a terminal;
they are kept at WARNING unless the flag is `debug`, when they log
everything.
"""

from __future__ import annotations

import logging

VERBOSITY_FLAG = "--verbosity"
VERBOSITIES = ("debug", "info", "warning", "error")
DEFAULT_VERBOSITY = "info"

#: The loggers that log every HTTP request lumectl makes, by logger name.
REQUEST_LOGGERS = (
    "httpx",
    "httpcore",
    "lumecode.iam.capability_token_service.api.client",
)


def applyVerbosity(verbosity: str) -> None:
    """Set the root logger to `verbosity`, and the request loggers to WARNING
    (or the root's level when that is higher), DEBUG under `debug`.

    Raises:
        ValueError: `verbosity` is not one of `VERBOSITIES`.
    """
    if verbosity not in VERBOSITIES:
        raise ValueError(f"unknown verbosity {verbosity!r}; expected one of {', '.join(VERBOSITIES)}")
    level = logging.getLevelName(verbosity.upper())
    logging.getLogger().setLevel(level)
    requestLevel = logging.DEBUG if level == logging.DEBUG else max(level, logging.WARNING)
    for name in REQUEST_LOGGERS:
        logging.getLogger(name).setLevel(requestLevel)
