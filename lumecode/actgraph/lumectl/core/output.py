from __future__ import annotations

import json
import re

from lumecode.actgraph.lumectl.core.errors import LumeCliError
from lumecode.actgraph.lumectl.core.types import CommandResponse


SUPPORTED_OUTPUTS = {"text", "json"}

_ANSI_RESET = "\x1b[0m"
_ANSI_CYAN = "\x1b[36m"
_ANSI_RED = "\x1b[31m"
_ANSI_GREEN = "\x1b[32m"
_UUID_RE = re.compile(r"\b[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}\b")


def _color(text: str, color: str) -> str:
    return f"{color}{text}{_ANSI_RESET}"


def _colorJobIds(message: str) -> str:
    return _UUID_RE.sub(lambda match: _color(match.group(0), _ANSI_GREEN), message)


def renderSuccess(response: CommandResponse, *, output: str) -> str:
    if output == "json":
        payload = {
            "command": response.command,
            "success": response.success,
            "message": response.message,
            "data": response.data,
        }
        return json.dumps(payload, sort_keys=True)
    tag = _color(f"[{response.command}]", _ANSI_CYAN)
    message = _colorJobIds(response.message)
    return f"{tag} {message}"


def renderError(error: LumeCliError, *, command: str, output: str) -> str:
    if output == "json":
        payload = {
            "command": command,
            "success": False,
            "error": {
                "code": error.code,
                "message": error.message,
            },
        }
        if error.details is not None:
            payload["error"]["details"] = error.details
        return json.dumps(payload, sort_keys=True)

    if error.details is None:
        message = error.message
    else:
        message = f"{error.message} details={error.details}"
    tag = _color(f"[{error.code}]", _ANSI_RED)
    return f"{tag} {_colorJobIds(message)}"
