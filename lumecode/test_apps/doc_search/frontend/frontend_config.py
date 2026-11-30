"""The front end's local config file (APP_DESIGN.md section 6).

A JSON object naming the cluster, the job and what deploying it needs::

    {
      "cluster": "demo",
      "provider": "lumesof",
      "appId": "doc-search",
      "dagFile": "doc_search_dag.json",
      "storageBucket": "doc-search-my-project",
      "initArgsOverrides": {"chat": {"connection_id": "conn-vertex", "project": "my-project"}},
      "progressDatabase": {
        "cloudSqlInstance": "my-project:us-central1:doc-search",
        "database": "doc_search",
        "dbUser": "me@example.com",
        "readWriteDbUsers": ["doc-search-index@my-project.iam", "doc-search-frontier@my-project.iam",
                             "doc-search-embed@my-project.iam"],
        "readDbUsers": ["doc-search-status@my-project.iam"]
      }
    }

`cluster` is a name or a UUID as `lumectl clusters list` shows it (a value
that parses as a UUID is matched against UUIDs only, as lumectl's `--cluster`
does); `provider` (optional) narrows it when two providers have a cluster of
that name. `dagFile` is the DAG as protobuf JSON, the file `lumectl jobs
submit --dag-file` reads, relative to the config file unless absolute.
`initArgsOverrides` maps an operator to its init-arg values, each sent as
`--init-args-override <operator>.<key>=<value>`. `progressDatabase` is the
customer's Cloud SQL instance the deploy step migrates as `dbUser`, the
user's own IAM database user; it then grants `readWriteDbUsers` (the IAM
database users of `index_tool`'s, `frontier`'s and `embed`'s connections)
read and write, and `readDbUsers` (`status_tool`'s) read, on the progress
tables. Each must already exist as a database user of the instance.
`storageBucket` (optional) is the app's bucket, the `--bucket` of `fetch`,
`extract`, `embed` and `search_tool`; `/reset` deletes the app's objects in it
and refuses to run without it.
"""

from __future__ import annotations

import json
import os
from dataclasses import dataclass, field
from typing import Any, Mapping


class ConfigError(ValueError):
    """The config file is missing, unreadable or malformed."""


@dataclass(frozen=True)
class ProgressDatabaseConfig:
    cloudSqlInstance: str
    database: str
    dbUser: str
    readWriteDbUsers: tuple[str, ...] = ()
    readDbUsers: tuple[str, ...] = ()


@dataclass(frozen=True)
class FrontendConfig:
    cluster: str
    appId: str
    dagFile: str
    progressDatabase: ProgressDatabaseConfig
    provider: str = ""
    initArgsOverrides: Mapping[str, Mapping[str, str]] = field(default_factory=dict)
    #: The app's bucket; "" when the config names none (`/reset` then refuses).
    storageBucket: str = ""

    def clusterArgs(self) -> list[str]:
        """The `--cluster` (and `--provider`) flags of a `lumectl jobs` command."""

        args = ["--cluster", self.cluster]
        if self.provider:
            args += ["--provider", self.provider]
        return args

    def initArgsOverrideArgs(self) -> list[str]:
        """One `--init-args-override <operator>.<key>=<value>` per value, in operator then key order."""

        args: list[str] = []
        for operator in sorted(self.initArgsOverrides):
            values = self.initArgsOverrides[operator]
            for key in sorted(values):
                args += ["--init-args-override", f"{operator}.{key}={values[key]}"]
        return args


def loadConfig(path: str) -> FrontendConfig:
    try:
        with open(path, encoding="utf-8") as handle:
            raw = json.load(handle)
    except OSError as exc:
        raise ConfigError(f"cannot read the config file {path}: {exc}") from exc
    except ValueError as exc:
        raise ConfigError(f"the config file {path} is not JSON: {exc}") from exc
    return parseConfig(raw, baseDir=os.path.dirname(os.path.abspath(path)))


def parseConfig(raw: Any, *, baseDir: str) -> FrontendConfig:
    if not isinstance(raw, dict):
        raise ConfigError("the config file must hold a JSON object")
    database = raw.get("progressDatabase")
    if not isinstance(database, dict):
        raise ConfigError("progressDatabase must be an object with cloudSqlInstance, database and dbUser")
    dagFile = _requireString(raw, "dagFile")
    return FrontendConfig(
        cluster=_requireString(raw, "cluster"),
        provider=_optionalString(raw, "provider"),
        appId=_requireString(raw, "appId"),
        dagFile=dagFile if os.path.isabs(dagFile) else os.path.join(baseDir, dagFile),
        progressDatabase=ProgressDatabaseConfig(
            cloudSqlInstance=_requireString(database, "cloudSqlInstance", prefix="progressDatabase."),
            database=_requireString(database, "database", prefix="progressDatabase."),
            dbUser=_requireString(database, "dbUser", prefix="progressDatabase."),
            readWriteDbUsers=_stringList(database, "readWriteDbUsers", prefix="progressDatabase."),
            readDbUsers=_stringList(database, "readDbUsers", prefix="progressDatabase."),
        ),
        initArgsOverrides=_parseOverrides(raw.get("initArgsOverrides", {})),
        storageBucket=_optionalString(raw, "storageBucket"),
    )


def _parseOverrides(raw: Any) -> dict[str, dict[str, str]]:
    if not isinstance(raw, dict):
        raise ConfigError("initArgsOverrides must map each operator to an object of init-arg values")
    overrides: dict[str, dict[str, str]] = {}
    for operator, values in raw.items():
        # lumectl splits `<operator>.<key>=<value>` on the first '=' and then the first '.'.
        if not operator or "." in operator or "=" in operator:
            raise ConfigError(f"initArgsOverrides: operator name {operator!r} must be non-empty, without '.' or '='")
        if not isinstance(values, dict):
            raise ConfigError(f"initArgsOverrides.{operator} must be an object of init-arg values")
        overrides[operator] = {}
        for key, value in values.items():
            if not key or "=" in key:
                raise ConfigError(f"initArgsOverrides.{operator}: key {key!r} must be non-empty, without '='")
            if not isinstance(value, str):
                raise ConfigError(f"initArgsOverrides.{operator}.{key} must be a string")
            overrides[operator][key] = value
    return overrides


def _requireString(raw: Mapping[str, Any], key: str, *, prefix: str = "") -> str:
    value = raw.get(key)
    if not isinstance(value, str) or not value.strip():
        raise ConfigError(f"{prefix}{key} must be a non-empty string")
    return value.strip()


def _stringList(raw: Mapping[str, Any], key: str, *, prefix: str = "") -> tuple[str, ...]:
    value = raw.get(key, [])
    if not isinstance(value, list) or not all(isinstance(item, str) and item.strip() for item in value):
        raise ConfigError(f"{prefix}{key} must be a list of non-empty strings")
    return tuple(item.strip() for item in value)


def _optionalString(raw: Mapping[str, Any], key: str) -> str:
    value = raw.get(key, "")
    if not isinstance(value, str):
        raise ConfigError(f"{key} must be a string")
    return value.strip()
