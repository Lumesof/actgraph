"""Fake `gcloud`, `lumectl`, `docker` and `bazel` executables for the setup script's tests.

`FakeCloud(root)` writes four executables into `<root>/bin`, each a shell
script that runs this module with its tool name. Every call appends its argv,
as one JSON array headed by the tool's name, to `<root>/calls.jsonl`, and
answers from `<root>/state.json`: the project's enabled APIs, Cloud SQL
instances with their databases and users, buckets and repositories with their
IAM policies and images, the project's IAM policy and service accounts, the
organization's Cloud Connections and managed clusters.

The answers follow the real tools where the script reads them: gcloud's
`--format=value(...)` and `--format=json` output and its `NOT_FOUND` errors;
lumectl's `--output json` envelope (`core/output.py`) and the fields of
`connections list` and `describe` (`connections/commands.py`) and of
`clusters list` (`clusters/direct_clusters.py`); `docker push`'s
`<tag>: digest: sha256:<hex> size: <n>` line; `oci_load`'s `Loaded image ID:`.
A connection's setup script, written by `connections setup-script`, creates
its service account through the fake `gcloud` and prints a
`LUMESOF-SETUP-...` line, as `gcp_setup.sh.tmpl` does. A create of something
that exists is refused as `ALREADY_EXISTS`, so a script that skipped a reuse
check fails. Switches in the state make the riskier paths happen:
`newConnectionSource` `CUSTOMER` makes new connections use the user's own
`customerServiceAccount`, which their setup script does not create;
`setupScriptFails` makes the setup script print a failure line and exit 1, as
`gcp_setup.sh.tmpl` does; `clusterCreateTimesOut` makes `clusters create` exit
13 after Cluster Manager has the cluster; `managedClusters` is `clusters
list`'s `managedClusters`; `clusterListWithoutConnections` drops
`cloudConnectionId` from its entries, as a lumectl older than that field does;
`instanceDescribeForbidden` makes `sql instances describe` answer gcloud's 403
text; `bucketRmObjectRace` makes `storage rm --recursive` log an object's 404
and then fail the bucket's delete with a 409, leaving the bucket.

Every gcloud error is printed as gcloud prints it, `ERROR: (<command>)
<message>`, in the Google Cloud SDK 591's own formats; see `_gcloudError` and
the texts beside it, each with the SDK file it comes from. `state["refuse"]` lists command prefixes (`"gcloud storage
buckets create"`) answered with `PERMISSION_DENIED`. Any command the fake does not
know exits 2, so the script cannot drift from what the fake checks.

`bazel run //lumecode/test_apps/doc_search/setup:write_app_config -- ...` runs the
real writer (`write_app_config.py`) with the interpreter and module path
named by `FAKE_CLOUD_PYTHON` and `FAKE_CLOUD_PYTHONPATH`.
"""

from __future__ import annotations

import fcntl
import hashlib
import json
import os
import shlex
import subprocess
import sys
import uuid
from typing import Any, Optional

TOOLS = ("gcloud", "lumectl", "docker", "bazel")

_BOOLEAN_FLAGS = {
    "--async",
    "--no-backup",
    "--uniform-bucket-level-access",
    "--quiet",
    "--recursive",
    "--delete-tags",
    "--all",
    "--enabled",
    "--yes",
    "--wait",
    "--password-stdin",
}


class FakeCloud:
    """The fake executables and their state under `root`."""

    def __init__(self, root: str, *, project: str, projectNumber: str, account: str) -> None:
        self.root = root
        self.binDir = os.path.join(root, "bin")
        self.statePath = os.path.join(root, "state.json")
        self.callsPath = os.path.join(root, "calls.jsonl")
        os.makedirs(self.binDir, exist_ok=True)
        self.saveState(
            {
                "project": project,
                "projectNumber": projectNumber,
                "account": account,
                "apis": [],
                "instances": {},
                "buckets": {},
                "repositories": {},
                "projectPolicy": [],
                "serviceAccounts": [],
                "connections": {},
                "clusters": [],
                "refuse": [],
                "managedClusters": "listed",
            }
        )
        module = os.path.abspath(__file__)
        for tool in TOOLS:
            path = os.path.join(self.binDir, tool)
            with open(path, "w", encoding="utf-8") as handle:
                handle.write(
                    "#!/bin/bash\n"
                    f"exec {shlex.quote(sys.executable)} {shlex.quote(module)} "
                    f"{shlex.quote(root)} {tool} \"$@\"\n"
                )
            os.chmod(path, 0o755)
        # The script's own JSON helpers run `python3`: the test's interpreter, not the host's.
        python3 = os.path.join(self.binDir, "python3")
        with open(python3, "w", encoding="utf-8") as handle:
            handle.write(f"#!/bin/bash\nexec {shlex.quote(sys.executable)} \"$@\"\n")
        os.chmod(python3, 0o755)

    def loadState(self) -> dict:
        with open(self.statePath, encoding="utf-8") as handle:
            return json.load(handle)

    def saveState(self, state: dict) -> None:
        with open(self.statePath, "w", encoding="utf-8") as handle:
            json.dump(state, handle, indent=1, sort_keys=True)

    def calls(self) -> list[list[str]]:
        if not os.path.exists(self.callsPath):
            return []
        with open(self.callsPath, encoding="utf-8") as handle:
            return [json.loads(line) for line in handle if line.strip()]

    def clearCalls(self) -> None:
        if os.path.exists(self.callsPath):
            os.remove(self.callsPath)

    def addConnection(self, name: str, *, purpose: str, project: str, projectNumber: str) -> dict:
        state = self.loadState()
        connection = _newConnection(name, purpose=purpose, project=project, projectNumber=projectNumber)
        connection["status"] = "ACTIVE"
        state["connections"][name] = connection
        state["serviceAccounts"].append(connection["service_account_email"])
        self.saveState(state)
        return connection

    def addInstance(self, name: str, *, region: str, iamAuthentication: bool = True) -> None:
        state = self.loadState()
        instance = _newInstance(state["project"], region, name)
        instance["state"] = "RUNNABLE"
        if not iamAuthentication:
            instance["settings"]["databaseFlags"] = []
        state["instances"][name] = instance
        self.saveState(state)

    def addCluster(self, name: str, *, connectionId: str) -> None:
        state = self.loadState()
        state["clusters"].append({"name": name, "connection": connectionId})
        self.saveState(state)

    def update(self, **values: Any) -> None:
        state = self.loadState()
        state.update(values)
        self.saveState(state)


class _Refused(Exception):
    def __init__(self, message: str, status: int = 1) -> None:
        super().__init__(message)
        self.status = status


class _CommittedRefusal(_Refused):
    """A failure after the change was made: the state is kept."""


def _newConnection(
    name: str, *, purpose: str, project: str, projectNumber: str, customerServiceAccount: str = ""
) -> dict:
    connectionId = str(uuid.uuid5(uuid.NAMESPACE_URL, f"connection/{name}"))
    return {
        "id": connectionId,
        "display_name": name,
        "status": "PENDING_SETUP",
        "purpose": purpose,
        "project_id": project,
        "project_number": int(projectNumber) if projectNumber else None,
        "service_account_email": customerServiceAccount
        or f"lumesof-{connectionId[:8]}@{project}.iam.gserviceaccount.com",
        "service_account_source": "CUSTOMER" if customerServiceAccount else "GENERATED",
    }


def _newInstance(project: str, region: str, name: str) -> dict:
    return {
        "state": "PENDING_CREATE",
        "connectionName": f"{project}:{region}:{name}",
        "databaseVersion": "POSTGRES_16",
        "settings": {"databaseFlags": [{"name": "cloudsql.iam_authentication", "value": "on"}]},
        "databases": [],
        "users": {},
    }


def _parse(argv: list[str]) -> tuple[list[str], dict[str, Any]]:
    """Positionals and flags; a flag given twice keeps its last value. `--` ends the flags."""

    positionals: list[str] = []
    flags: dict[str, Any] = {}
    index = 0
    while index < len(argv):
        token = argv[index]
        if token == "--":
            positionals.extend(argv[index + 1 :])
            break
        if token.startswith("--") or (token.startswith("-") and len(token) == 2):
            if "=" in token:
                key, value = token.split("=", 1)
                flags[key] = value
            elif token in _BOOLEAN_FLAGS or index + 1 >= len(argv):
                flags[token] = True
            else:
                flags[token] = argv[index + 1]
                index += 1
        else:
            positionals.append(token)
        index += 1
    return positionals, flags


# gcloud's command groups, longest first: the `(gcloud.<group>.<verb>)` of its error lines.
_GCLOUD_GROUPS = (
    ("artifacts", "docker", "images"),
    ("artifacts", "repositories"),
    ("iam", "service-accounts"),
    ("sql", "instances"),
    ("sql", "databases"),
    ("sql", "users"),
    ("storage", "buckets"),
    ("projects",),
    ("services",),
    ("storage",),
)


def _label(words: list[str]) -> str:
    for group in _GCLOUD_GROUPS:
        if tuple(words[: len(group)]) == group and len(words) > len(group):
            return ".".join(("gcloud", *group, words[len(group)]))
    return "gcloud"


def _gcloudError(words: list[str], message: str) -> _Refused:
    """`ERROR: (<command>) <message>`, as gcloud prints an error (`core/exceptions.py`)."""

    return _Refused(f"ERROR: ({_label(words)}) {message}")


# What gcloud prints for a missing or existing resource, in the SDK's own formats
# (Google Cloud SDK 591). `api_lib/util/exceptions.py` renders an API error as
# `<status>: <message>` when the error names its status (Artifact Registry, IAM)
# and as `HTTPError <code>: <message>` when it does not (Cloud SQL's v1beta4, a
# Cloud Storage conflict). The messages after the colon are the services'.
_SQL_INSTANCE_MISSING = "HTTPError 404: The Cloud SQL instance does not exist."
_SQL_INSTANCE_EXISTS = "HTTPError 409: The Cloud SQL instance already exists."
_SQL_MISSING = "HTTPError 404: Not Found"
_SQL_EXISTS = "HTTPError 409: Conflict"
_ENTITY_MISSING = "NOT_FOUND: Requested entity was not found."


def _notFound(words: list[str]) -> _Refused:
    if words[0] == "sql":
        return _gcloudError(words, _SQL_MISSING)
    return _gcloudError(words, _ENTITY_MISSING)


def _exists(words: list[str], what: str) -> _Refused:
    if words[0] == "sql":
        return _gcloudError(words, _SQL_EXISTS)
    return _gcloudError(words, f"ALREADY_EXISTS: {what} already exists.")


def _bucketMissing(words: list[str], bucket: str) -> _Refused:
    # `api_lib/storage/errors.py`, `GcsNotFoundError`: `gs://{instance_name} not found: {status_code}.`
    return _gcloudError(words, f"{bucket} not found: 404.")


def _formatValue(flags: dict[str, Any], record: dict[str, Any]) -> str:
    """`--format=value(a.b)` of one record."""

    fmt = flags.get("--format", "")
    if fmt == "json":
        return json.dumps(record) + "\n"
    if not fmt.startswith("value(") or not fmt.endswith(")"):
        raise _Refused(f"fake gcloud: unsupported --format {fmt!r}", status=2)
    value: Any = record
    for part in fmt[len("value(") : -1].split("."):
        value = value.get(part, "") if isinstance(value, dict) else ""
    return f"{value}\n"


def _policyJson(bindings: list[list[str]]) -> str:
    byRole: dict[str, list[str]] = {}
    for role, member in bindings:
        byRole.setdefault(role, []).append(member)
    return json.dumps({"bindings": [{"role": role, "members": members} for role, members in byRole.items()]})


def _addBinding(bindings: list[list[str]], flags: dict[str, Any]) -> None:
    pair = [flags["--role"], flags["--member"]]
    if pair not in bindings:
        bindings.append(pair)


def _removeBinding(words: list[str], bindings: list[list[str]], flags: dict[str, Any]) -> None:
    pair = [flags["--role"], flags["--member"]]
    if pair not in bindings:
        # `command_lib/iam/iam_util.py`: `--all`, `--condition`, and neither.
        if flags.get("--all"):
            message = "Policy bindings with the specified principal and role not found!"
        elif "--condition" in flags:
            message = "Policy binding with the specified principal, role, and condition not found!"
        else:
            message = "Policy binding with the specified principal and role not found!"
        raise _gcloudError(words, message)
    bindings.remove(pair)


def _gcloud(state: dict, words: list[str], flags: dict[str, Any]) -> str:
    project = state["project"]
    if "--project" in flags and flags["--project"] != project:
        raise _Refused(f"ERROR: (gcloud) PERMISSION_DENIED: project {flags['--project']}")
    joined = " ".join(words)
    if joined == "config get account":
        return f"{state['account']}\n"
    if joined == "auth print-access-token":
        return "fake-access-token\n"
    if words[:2] == ["projects", "describe"]:
        return _formatValue(flags, {"projectNumber": state["projectNumber"]})
    if joined == "services list":
        return "".join(f"{api}\n" for api in state["apis"])
    if words[:2] == ["services", "enable"]:
        for api in words[2:]:
            if api not in state["apis"]:
                state["apis"].append(api)
        return ""
    if words[:3] == ["sql", "instances", "describe"]:
        if state.get("instanceDescribeForbidden"):
            # `surface/sql/instances/describe.py`: what gcloud says for a 403 (FORBIDDEN).
            raise _gcloudError(
                words,
                f"There was no instance found at projects/{project}/instances/{words[3]} or you are not "
                "authorized to access it.",
            )
        instance = state["instances"].get(words[3])
        if instance is None:
            raise _gcloudError(words, _SQL_INSTANCE_MISSING)
        output = _formatValue(flags, instance)
        # A new instance is PENDING_CREATE for one more describe, then RUNNABLE.
        if instance["state"] == "PENDING_CREATE":
            instance["state"] = "RUNNABLE"
        return output
    if words[:3] == ["sql", "instances", "create"]:
        name = words[3]
        if name in state["instances"]:
            raise _gcloudError(words, _SQL_INSTANCE_EXISTS)
        if not flags.get("--async") or flags.get("--database-flags") != "cloudsql.iam_authentication=on":
            raise _Refused("fake gcloud: an instance create without --async or IAM authentication", status=2)
        state["instances"][name] = _newInstance(project, flags["--region"], name)
        return ""
    if words[:3] == ["sql", "instances", "delete"]:
        if state["instances"].pop(words[3], None) is None:
            raise _gcloudError(words, _SQL_INSTANCE_MISSING)
        return ""
    if words[:2] == ["sql", "databases"] or words[:2] == ["sql", "users"]:
        instance = state["instances"].get(flags.get("--instance", ""))
        if instance is None:
            raise _gcloudError(words, _SQL_INSTANCE_MISSING)
        verb = words[2]
        if words[1] == "databases":
            name = words[3]
            if verb == "describe":
                if name not in instance["databases"]:
                    raise _notFound(words)
                return _formatValue(flags, {"name": name})
            if verb == "create":
                if name in instance["databases"]:
                    raise _exists(words, name)
                instance["databases"].append(name)
                return ""
            if verb == "delete":
                if name not in instance["databases"]:
                    raise _notFound(words)
                instance["databases"].remove(name)
                return ""
        else:
            if verb == "list":
                return "".join(_formatValue(flags, {"name": name}) for name in instance["users"])
            name = words[3]
            if verb == "create":
                if name in instance["users"]:
                    raise _exists(words, name)
                instance["users"][name] = {"type": flags["--type"], "roles": []}
                return ""
            if verb == "assign-roles":
                user = instance["users"].get(name)
                if user is None or user["type"] != flags["--type"]:
                    raise _notFound(words)
                for role in flags["--database-roles"].split(","):
                    if role not in user["roles"]:
                        user["roles"].append(role)
                return ""
            if verb == "delete":
                if instance["users"].pop(name, None) is None:
                    raise _notFound(words)
                return ""
    if words[:2] == ["storage", "buckets"]:
        verb, name = words[2], words[3]
        bucket = state["buckets"].get(name)
        if verb == "create":
            if bucket is not None:
                # Cloud Storage's 409 to its own project's bucket, in `HTTPError <code>: <message>`.
                raise _gcloudError(
                    words,
                    "HTTPError 409: Your previous request to create the named bucket succeeded and you already own it.",
                )
            if not flags.get("--uniform-bucket-level-access"):
                raise _Refused("fake gcloud: a bucket without uniform bucket-level access", status=2)
            state["buckets"][name] = {"location": flags["--location"], "policy": []}
            return ""
        if bucket is None:
            raise _bucketMissing(words, name)
        if verb == "describe":
            return _formatValue(flags, {"name": name[len("gs://") :]})
        if verb == "get-iam-policy":
            return _policyJson(bucket["policy"])
        if verb == "add-iam-policy-binding":
            _addBinding(bucket["policy"], flags)
            return ""
        if verb == "remove-iam-policy-binding":
            _removeBinding(words, bucket["policy"], flags)
            return ""
    if words[:2] == ["storage", "rm"] and flags.get("--recursive"):
        if state.get("bucketRmObjectRace") and words[2] in state["buckets"]:
            # An object went away while rm listed it (`api_lib/storage/errors.py`,
            # an object's `gs://{instance_name} not found: {status_code}.`, logged and
            # passed over), and another was written, so the bucket's delete is
            # refused (a Cloud Storage conflict, `HTTPError <code>: <message>`).
            sys.stderr.write(f"ERROR: {words[2]}/docs/a.pdf not found: 404.\n")
            raise _gcloudError(words, "HTTPError 409: The bucket you tried to delete is not empty.")
        if state["buckets"].pop(words[2], None) is None:
            # `command_lib/storage/name_expansion.py`: the URL expanded to nothing.
            raise _gcloudError(words, f"The following URLs matched no objects or files:\n{words[2]}")
        return ""
    if words[:2] == ["artifacts", "repositories"]:
        verb, name = words[2], words[3]
        key = f"{flags['--location']}/{name}"
        repository = state["repositories"].get(key)
        if verb == "create":
            if repository is not None:
                raise _exists(words, f"the repository {name}")
            if flags.get("--repository-format") != "docker":
                raise _Refused("fake gcloud: a repository that is not docker", status=2)
            state["repositories"][key] = {"policy": [], "images": {}}
            return ""
        if repository is None:
            raise _notFound(words)
        if verb == "describe":
            return _formatValue(flags, {"name": f"projects/{project}/locations/{key.replace('/', '/repositories/')}"})
        if verb == "get-iam-policy":
            return _policyJson(repository["policy"])
        if verb == "add-iam-policy-binding":
            _addBinding(repository["policy"], flags)
            return ""
        if verb == "remove-iam-policy-binding":
            _removeBinding(words, repository["policy"], flags)
            return ""
        if verb == "delete":
            del state["repositories"][key]
            return ""
    if words[:3] == ["artifacts", "docker", "images"]:
        verb, url = words[3], words[4]
        image = url.split(":")[0] if verb == "describe" else url
        repository = state["repositories"].get(_repositoryKey(project, image))
        digest = None if repository is None else repository["images"].get(image)
        if digest is None:
            if verb == "describe":
                # `command_lib/artifacts/docker_util.py`, `_DOCKER_IMAGE_NOT_FOUND`.
                raise _gcloudError(
                    words,
                    "Image not found.\n\n"
                    "A valid container image can be referenced by tag or digest, has the format of\n"
                    "  LOCATION-docker.pkg.dev/PROJECT-ID/REPOSITORY-ID/IMAGE:tag\n"
                    "  LOCATION-docker.pkg.dev/PROJECT-ID/REPOSITORY-ID/IMAGE@sha256:digest",
                )
            raise _notFound(words)
        if verb == "describe":
            return _formatValue(flags, {"image_summary": {"digest": digest}})
        if verb == "delete":
            del repository["images"][image]
            return ""
    if words[:2] == ["projects", "get-iam-policy"]:
        return _policyJson(state["projectPolicy"])
    if words[:2] == ["projects", "add-iam-policy-binding"]:
        _addBinding(state["projectPolicy"], flags)
        return ""
    if words[:2] == ["projects", "remove-iam-policy-binding"]:
        _removeBinding(words, state["projectPolicy"], flags)
        return ""
    if words[:3] == ["iam", "service-accounts", "create"]:
        email = f"{words[3]}@{project}.iam.gserviceaccount.com"
        if email in state["serviceAccounts"]:
            raise _exists(words, f"Service account {words[3]}")
        state["serviceAccounts"].append(email)
        return ""
    if words[:3] == ["iam", "service-accounts", "delete"]:
        if words[3] not in state["serviceAccounts"]:
            raise _notFound(words)
        state["serviceAccounts"].remove(words[3])
        return ""
    raise _Refused(f"fake gcloud: unhandled command {words} {flags}", status=2)


def _repositoryKey(project: str, image: str) -> str:
    # <region>-docker.pkg.dev/<project>/<repository>/<image>
    host, imageProject, repository = image.split("/")[:3]
    if imageProject != project:
        return ""
    return f"{host[: -len('-docker.pkg.dev')]}/{repository}"


def _envelope(command: str, data: dict) -> str:
    return json.dumps({"command": command, "success": True, "message": "ok", "data": data}, sort_keys=True) + "\n"


def _connectionNamed(state: dict, name: str) -> dict:
    connection = state["connections"].get(name)
    if connection is None:
        raise _Refused(f"[config.error] No connection named {name!r}.", status=10)
    return connection


_LIST_FIELDS = ("id", "display_name", "status", "purpose", "project_id")


def _lumectl(state: dict, words: list[str], flags: dict[str, Any]) -> str:
    jsonOutput = flags.get("--output") == "json"
    if words[:2] == ["connections", "list"] and jsonOutput:
        connections = sorted(state["connections"].values(), key=lambda c: c["display_name"])
        rows = [{key: c[key] for key in _LIST_FIELDS} | {"last_validated_at": None} for c in connections]
        return _envelope("connections list", {"connections": rows})
    if words[:2] == ["connections", "describe"] and jsonOutput:
        connection = _connectionNamed(state, words[2])
        return _envelope("connections describe", dict(connection) | {"last_validation": None})
    if words[:2] == ["connections", "create"]:
        name = words[2]
        purpose = {"platform": "PLATFORM", "workload": "WORKLOAD"}[flags["--purpose"]]
        # lumectl prints a 409 as `[precondition.error] <the gateway's detail>`
        # (`core/errors.py`); the details are `cloud_connection_service.py`'s.
        if name in state["connections"]:
            raise _Refused(
                f"[precondition.error] a cloud connection named '{name}' already exists for this customer", status=15
            )
        if purpose == "PLATFORM" and any(
            c["purpose"] == "PLATFORM" and c["project_id"] == flags["--gcp-project"]
            for c in state["connections"].values()
        ):
            raise _Refused(
                "[precondition.error] a cloud connection with this display_name or GCP project already exists "
                "for this customer",
                status=15,
            )
        customer = ""
        if state.get("newConnectionSource") == "CUSTOMER":
            customer = state["customerServiceAccount"]
        state["connections"][name] = _newConnection(
            name,
            purpose=purpose,
            project=flags["--gcp-project"],
            projectNumber=state["projectNumber"],
            customerServiceAccount=customer,
        )
        return f"Created connection {name}.\n"
    if words[:2] == ["connections", "setup-script"]:
        connection = _connectionNamed(state, words[2])
        accountId = connection["service_account_email"].split("@")[0]
        script = "#!/bin/bash\nset -euo pipefail\n"
        if state.get("setupScriptFails"):
            script += (
                "echo 'Setup did not complete: PERMISSION_DENIED, the caller may not create service accounts'\n"
                f"echo 'LUMESOF-SETUP-1-PERMISSION_DENIED-{accountId}~iam.serviceAccounts.create'\n"
                "exit 1\n"
            )
        else:
            if connection["service_account_source"] == "GENERATED":
                script += f"gcloud iam service-accounts create {accountId} --project {connection['project_id']}\n"
            script += (
                "echo 'Setup succeeded.'\n"
                f"echo 'LUMESOF-SETUP-1-COMPLETE-{accountId}~pn.{connection['project_number']}'\n"
            )
        with open(flags["-o"], "w", encoding="utf-8") as handle:
            handle.write(script)
        return f"Saved the setup script to {flags['-o']}.\n"
    if words[:2] == ["connections", "validate"]:
        connection = _connectionNamed(state, words[2])
        accountId = connection["service_account_email"].split("@")[0]
        if not flags.get("--setup-code", "").startswith(f"LUMESOF-SETUP-1-COMPLETE-{accountId}"):
            raise _Refused("[validation] the setup code does not complete this connection", status=10)
        if connection["service_account_email"] not in state["serviceAccounts"]:
            raise _Refused("[validation] the connection's service account does not exist", status=10)
        connection["status"] = "ACTIVE"
        return "Validated: ACTIVE\n"
    if words[:2] == ["connections", "delete"] and flags.get("--yes"):
        _connectionNamed(state, words[2])
        del state["connections"][words[2]]
        return "Deleted.\n"
    if words[:2] == ["clusters", "list"] and jsonOutput:
        # `direct_clusters.py`: Cluster Manager's entries only when it answered (`listed`).
        clusters = []
        if state["managedClusters"] == "listed":
            for cluster in state["clusters"]:
                entry = {
                    "name": cluster["name"],
                    "provider": "lumesof",
                    "clusterUuid": str(uuid.uuid5(uuid.NAMESPACE_URL, cluster["name"])),
                    "clusterApiUrl": f"https://clusters.example/{cluster['name']}",
                    "shapeName": "small",
                    "state": "READY",
                }
                if not state.get("clusterListWithoutConnections"):
                    entry["cloudConnectionId"] = cluster["connection"]
                clusters.append(entry)
        return _envelope("clusters list", {"clusters": clusters, "managedClusters": state["managedClusters"]})
    if words[:2] == ["clusters", "create"] and flags.get("--provider") == "lumesof":
        name = words[2]
        if any(cluster["name"] == name for cluster in state["clusters"]):
            # `cluster_manager_service.py`'s detail.
            raise _Refused(f"[precondition.error] cluster '{name}' already exists", status=15)
        if flags.get("--connection") not in {c["id"] for c in state["connections"].values()}:
            raise _Refused("[config.error] no such connection", status=10)
        if not flags.get("--region"):
            raise _Refused("fake lumectl: a cluster create without --region", status=2)
        state["clusters"].append({"name": name, "connection": flags["--connection"]})
        if state.get("clusterCreateTimesOut"):
            # Cluster Manager goes on with the create; lumectl stops waiting (exit 13).
            raise _CommittedRefusal("[timeout.error] the create is still RUNNING after 3600 seconds", status=13)
        return f"Created cluster {name}.\n"
    if words[:2] == ["clusters", "delete"] and flags.get("--yolo-confirm") == f"lumesof:{words[2]}":
        remaining = [cluster for cluster in state["clusters"] if cluster["name"] != words[2]]
        if len(remaining) == len(state["clusters"]):
            raise _Refused(f"[precondition.error] No cluster {words[2]}.", status=15)
        state["clusters"] = remaining
        return "Deleted.\n"
    raise _Refused(f"fake lumectl: unhandled command {words} {flags}", status=2)


def _dockerEnvironment(state: dict, verb: str) -> None:
    """Records the Docker config and daemon a login or push ran with."""

    state.setdefault("dockerEnvironments", []).append(
        {"verb": verb, "DOCKER_CONFIG": os.environ.get("DOCKER_CONFIG"), "DOCKER_HOST": os.environ.get("DOCKER_HOST")}
    )


def _docker(state: dict, words: list[str], flags: dict[str, Any], stdin: str) -> str:
    if words[:2] == ["context", "inspect"] and flags.get("--format") == "{{.Endpoints.docker.Host}}":
        # The current context's endpoint; `dockerContextHost`, empty by default.
        return f"{state.get('dockerContextHost', '')}\n"
    if words[:1] == ["login"]:
        if stdin.strip() != "fake-access-token" or flags.get("-u") != "oauth2accesstoken":
            raise _Refused("Error: login failed", status=1)
        _dockerEnvironment(state, "login")
        return "Login Succeeded\n"
    if words[:1] == ["tag"]:
        source, target = words[1], words[2]
        if not source.startswith("sha256:"):
            raise _Refused(f"Error: No such image: {source}")
        state.setdefault("tags", {})[target] = source
        return ""
    if words[:1] == ["push"]:
        _dockerEnvironment(state, "push")
        target = words[1]
        source = state.get("tags", {}).get(target)
        if source is None:
            raise _Refused(f"An image does not exist locally with the tag: {target}")
        image, _, tag = target.rpartition(":")
        repository = state["repositories"].get(_repositoryKey(state["project"], image))
        if repository is None:
            raise _Refused(f"name unknown: Repository for {image} not found")
        digest = "sha256:" + hashlib.sha256(f"{image}/{source}".encode()).hexdigest()
        repository["images"][image] = digest
        return f"The push refers to repository [{image}]\n{tag}: digest: {digest} size: 1234\n"
    raise _Refused(f"fake docker: unhandled command {words} {flags}", status=2)


def _bazel(state: dict, argv: list[str]) -> tuple[str, Optional[list[str]]]:
    """bazel's stdout, or the writer's argv to run for `write_app_config`."""

    if argv[:1] != ["run"] or len(argv) < 2:
        raise _Refused(f"fake bazel: unhandled command {argv}", status=2)
    target = argv[1]
    prefix = "//lumecode/test_apps/doc_search:"
    if target.startswith(prefix) and target.endswith("_operator_test_load") and len(argv) == 2:
        imageId = "sha256:" + hashlib.sha256(target.encode()).hexdigest()
        return f"Loaded image ID: {imageId}\n", None
    if target == "//lumecode/test_apps/doc_search/setup:write_app_config" and argv[2:3] == ["--"]:
        return "", argv[3:]
    raise _Refused(f"fake bazel: unhandled target {target}", status=2)


def main(argv: list[str]) -> int:
    root, tool, args = argv[1], argv[2], argv[3:]
    # Read before the lock: the writer of this stdin may be another fake waiting for it.
    stdin = sys.stdin.read() if tool == "docker" and "--password-stdin" in args else ""
    # The script runs two fakes at once (`gcloud auth print-access-token | docker login`): one at a time on the state.
    with open(os.path.join(root, "state.lock"), "w", encoding="utf-8") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        output, status, writerArgv = _answer(root, tool, args, stdin)
    sys.stdout.write(output)
    sys.stdout.flush()
    if status != 0 or writerArgv is None:
        return status
    environ = dict(os.environ, PYTHONPATH=os.environ["FAKE_CLOUD_PYTHONPATH"])
    return subprocess.run(
        [os.environ["FAKE_CLOUD_PYTHON"], "-m", "lumecode.test_apps.doc_search.setup.write_app_config", *writerArgv],
        env=environ,
        check=False,
    ).returncode


def _answer(root: str, tool: str, args: list[str], stdin: str) -> tuple[str, int, Optional[list[str]]]:
    """The call's stdout, exit status and, for `write_app_config`, the writer's argv; logs it and keeps the state."""

    with open(os.path.join(root, "calls.jsonl"), "a", encoding="utf-8") as handle:
        handle.write(json.dumps([tool, *args]) + "\n")
    statePath = os.path.join(root, "state.json")
    with open(statePath, encoding="utf-8") as handle:
        state = json.load(handle)
    # lumectl's global `--output json` comes before the command words; flags parse alike anywhere.
    words, flags = _parse(args)
    writerArgv: Optional[list[str]] = None
    try:
        for prefix in state["refuse"]:
            if " ".join([tool, *words]).startswith(prefix):
                raise _Refused(f"ERROR: ({tool}) PERMISSION_DENIED: the caller may not run {prefix}.")

        def dispatch() -> tuple[str, Optional[list[str]]]:
            if tool == "gcloud":
                return _gcloud(state, words, flags), None
            if tool == "lumectl":
                return _lumectl(state, words, flags), None
            if tool == "docker":
                return _docker(state, words, flags, stdin), None
            return _bazel(state, args)

        output, writerArgv = dispatch()
    except _Refused as refusal:
        sys.stderr.write(f"{refusal}\n")
        if isinstance(refusal, _CommittedRefusal):
            with open(statePath, "w", encoding="utf-8") as handle:
                json.dump(state, handle, indent=1, sort_keys=True)
        return "", refusal.status, None
    with open(statePath, "w", encoding="utf-8") as handle:
        json.dump(state, handle, indent=1, sort_keys=True)
    return output, 0, writerArgv


if __name__ == "__main__":
    sys.exit(main(sys.argv))
