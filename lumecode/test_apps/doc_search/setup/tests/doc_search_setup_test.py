"""`doc_search_setup.sh` end to end: the real script, under bash, against fake gcloud, lumectl, docker and bazel.

The fakes (`fake_cloud.py`) keep the project's state between calls, so `up`
then `down` (or `up` twice) act on what the earlier run left, and a create of
something that exists fails as the real tools do. `up` writes the front end's
config with the real `write_app_config`, which the front end's own loader then
reads back.
"""

from __future__ import annotations

import json
import logging
import os
import subprocess
import sys
import tempfile
import unittest

from python.runfiles import Runfiles

from lumecode.test_apps.doc_search import doc_search_flow
from lumecode.test_apps.doc_search.frontend.frontend_config import loadConfig
from lumecode.test_apps.doc_search.setup.tests.fake_cloud import FakeCloud

_SCRIPT_RUNFILE = "_main/lumecode/test_apps/doc_search/setup/doc_search_setup.sh"
_PROJECT = "acme-docs"
_PROJECT_NUMBER = "424242"
_REGION = "us-central1"
_CALLER = "dana@example.com"
_REGISTRY = f"{_REGION}-docker.pkg.dev/{_PROJECT}/doc-search"
_OPERATOR_IMAGES = [f"{_REGISTRY}/{name}-operator" for name in doc_search_flow.OPERATORS]
_APIS = [
    "aiplatform.googleapis.com",
    "sqladmin.googleapis.com",
    "artifactregistry.googleapis.com",
    "storage.googleapis.com",
]
_WORKLOAD_ROLES = ["roles/aiplatform.user", "roles/cloudsql.client", "roles/cloudsql.instanceUser"]

logging.basicConfig(level=logging.INFO)
_LOG = logging.getLogger(__name__)


def _isMutation(call: list[str]) -> bool:
    """A call that creates, changes or deletes something in the project or the organization, its verb anywhere."""

    verbs = {
        "create",
        "enable",
        "delete",
        "add-iam-policy-binding",
        "remove-iam-policy-binding",
        "assign-roles",
        "rm",
        "push",
        "validate",
    }
    return any(word in verbs for word in call[1:])


class DocSearchSetupTest(unittest.TestCase):
    def setUp(self) -> None:
        self.root = tempfile.mkdtemp(prefix="doc_search_setup_test.")
        self.cloud = FakeCloud(
            os.path.join(self.root, "cloud"), project=_PROJECT, projectNumber=_PROJECT_NUMBER, account=_CALLER
        )
        self.out = os.path.join(self.root, "out")
        script = Runfiles.Create().Rlocation(_SCRIPT_RUNFILE)
        self.assertTrue(script and os.path.exists(script), f"{_SCRIPT_RUNFILE} is not in the runfiles")
        self.script = script

    def _run(
        self, *args: str, expectSuccess: bool = True, project: str = _PROJECT
    ) -> subprocess.CompletedProcess[str]:
        environ = {
            "PATH": f"{self.cloud.binDir}:/usr/bin:/bin",
            "HOME": self.root,
            "TMPDIR": self.root,
            "DOC_SEARCH_SETUP_POLL_SECONDS": "0",
            "FAKE_CLOUD_PYTHON": sys.executable,
            "FAKE_CLOUD_PYTHONPATH": os.pathsep.join(path for path in sys.path if path),
        }
        completed = subprocess.run(
            ["bash", self.script, *args, "--project", project, "--out", self.out],
            env=environ,
            capture_output=True,
            text=True,
            timeout=600,
            check=False,
        )
        _LOG.info(f"doc_search_setup.sh {' '.join(args)} exited {completed.returncode}:\n{completed.stderr}")
        if expectSuccess:
            self.assertEqual(completed.returncode, 0, completed.stderr)
        return completed

    def _ledger(self) -> list[list[str]]:
        """The ledger's resource lines, after its header."""

        with open(os.path.join(self.out, "ledger.txt"), encoding="utf-8") as handle:
            lines = handle.read().splitlines()
        self.assertEqual(lines[0], f"#\tproject={_PROJECT}\tregion={_REGION}\tname=doc-search")
        return [line.split("\t") for line in lines[1:]]

    def _ledgerStates(self) -> dict[tuple[str, str], str]:
        """Each resource's state as down reads it: `creating` or `created` since its last `deleted` is created."""

        states: dict[tuple[str, str], str] = {}
        for kind, identifier, state, _command in self._ledger():
            key = (kind, identifier)
            if state == "deleted":
                states[key] = "deleted"
            elif state in ("creating", "created"):
                states[key] = "created"
            elif states.get(key) in (None, "deleted"):
                states[key] = state
        return states

    def _mutations(self) -> list[list[str]]:
        return [call for call in self.cloud.calls() if _isMutation(call)]

    def _connection(self, name: str) -> dict:
        return self.cloud.loadState()["connections"][name]

    def test_upOnAnEmptyProjectCreatesEveryResourceInOrder(self) -> None:
        self._run("up")

        state = self.cloud.loadState()
        platform = self._connection("doc-search-platform")
        workload = self._connection("doc-search")
        workloadSa = workload["service_account_email"]
        workloadDbUser = workloadSa.removesuffix(".gserviceaccount.com")
        member = f"serviceAccount:{workloadSa}"
        puller = f"serviceAccount:{_PROJECT_NUMBER}-compute@developer.gserviceaccount.com"

        creates = [call for call in self.cloud.calls() if _isMutation(call)]
        expected = [
            ["gcloud", "services", "enable", *_APIS, "--project", _PROJECT],
            ["lumectl", "connections", "create", "--gcp-project", _PROJECT, "--purpose", "platform", "--",
             "doc-search-platform"],
            ["lumectl", "connections", "validate"],
            ["gcloud", "artifacts", "repositories", "create", "doc-search", "--repository-format", "docker",
             "--location", _REGION, "--project", _PROJECT],
            ["gcloud", "storage", "buckets", "create", f"gs://doc-search-{_PROJECT}", "--project", _PROJECT,
             "--location", _REGION, "--uniform-bucket-level-access"],
            ["gcloud", "sql", "instances", "create", "doc-search", "--project", _PROJECT, "--database-version",
             "POSTGRES_16", "--edition", "ENTERPRISE", "--tier", "db-custom-1-3840", "--storage-size", "10",
             "--database-flags", "cloudsql.iam_authentication=on", "--no-backup", "--region", _REGION, "--async"],
            ["gcloud", "sql", "users", "create", _CALLER, "--instance", "doc-search", "--type", "cloud_iam_user",
             "--project", _PROJECT],
            ["gcloud", "sql", "users", "assign-roles", _CALLER, "--instance", "doc-search", "--type",
             "cloud_iam_user", "--database-roles", "cloudsqlsuperuser", "--project", _PROJECT],
            ["lumectl", "connections", "create", "--gcp-project", _PROJECT, "--purpose", "workload", "--",
             "doc-search"],
            ["lumectl", "connections", "validate"],
            ["gcloud", "sql", "users", "create", workloadDbUser, "--instance", "doc-search", "--type",
             "cloud_iam_service_account", "--project", _PROJECT],
            ["gcloud", "sql", "databases", "create", "doc_search", "--instance", "doc-search", "--project", _PROJECT],
            *[
                ["gcloud", "projects", "add-iam-policy-binding", _PROJECT, "--member", member, "--role", role,
                 "--condition=None"]
                for role in _WORKLOAD_ROLES
            ],
            ["gcloud", "storage", "buckets", "add-iam-policy-binding", f"gs://doc-search-{_PROJECT}", "--member",
             member, "--role", "roles/storage.objectAdmin"],
            ["gcloud", "artifacts", "repositories", "add-iam-policy-binding", "doc-search", "--location", _REGION,
             "--project", _PROJECT, "--member", puller, "--role", "roles/artifactregistry.reader"],
            *[["docker", "push", f"{image}:latest"] for image in _OPERATOR_IMAGES],
        ]
        # The connection setup scripts create their service accounts between create and validate.
        creates = [call for call in creates if call[1:3] != ["iam", "service-accounts"]]
        self.assertEqual(len(creates), len(expected), json.dumps(creates, indent=1))
        for call, want in zip(creates, expected):
            if want[1:3] == ["connections", "validate"]:
                self.assertEqual(call[:3], want)
                self.assertTrue(call[4].startswith("LUMESOF-SETUP-1-COMPLETE-"), call)
            else:
                self.assertEqual(call, want)

        # What the fake project now holds.
        self.assertEqual(sorted(state["apis"]), sorted(_APIS))
        instance = state["instances"]["doc-search"]
        self.assertEqual(instance["state"], "RUNNABLE")
        self.assertEqual(instance["databases"], ["doc_search"])
        self.assertEqual(instance["users"][_CALLER], {"type": "cloud_iam_user", "roles": ["cloudsqlsuperuser"]})
        self.assertEqual(instance["users"][workloadDbUser]["type"], "cloud_iam_service_account")
        self.assertEqual(platform["status"], "ACTIVE")
        self.assertEqual(workload["status"], "ACTIVE")
        self.assertEqual(
            sorted(state["serviceAccounts"]), sorted([platform["service_account_email"], workloadSa])
        )
        self.assertEqual(sorted(state["projectPolicy"]), sorted([role, member] for role in _WORKLOAD_ROLES))
        self.assertEqual(
            state["buckets"][f"gs://doc-search-{_PROJECT}"]["policy"], [["roles/storage.objectAdmin", member]]
        )
        repository = state["repositories"][f"{_REGION}/doc-search"]
        self.assertEqual(repository["policy"], [["roles/artifactregistry.reader", puller]])
        self.assertEqual(sorted(repository["images"]), sorted(_OPERATOR_IMAGES))

        # Every resource is in the ledger as created, with the command that deletes it.
        states = self._ledgerStates()
        createdKinds = {
            ("api", api) for api in _APIS
        } | {
            ("connection", "doc-search-platform"),
            ("service-account", platform["service_account_email"]),
            ("repository", f"{_REGION}/doc-search"),
            ("bucket", f"gs://doc-search-{_PROJECT}"),
            ("sql-instance", "doc-search"),
            ("sql-database", "doc-search/doc_search"),
            ("sql-user", f"doc-search/{_CALLER}"),
            ("connection", "doc-search"),
            ("service-account", workloadSa),
            ("sql-user", f"doc-search/{workloadDbUser}"),
            *(("project-grant", f"{role} {member}") for role in _WORKLOAD_ROLES),
            ("bucket-grant", f"gs://doc-search-{_PROJECT} roles/storage.objectAdmin {member}"),
            ("repository-grant", f"{_REGION}/doc-search roles/artifactregistry.reader {puller}"),
            *(("image", image) for image in _OPERATOR_IMAGES),
        }
        self.assertEqual(states, {key: "created" for key in createdKinds})
        # Each create has its intent line before it and its outcome after.
        self.assertEqual(
            [state for kind, identifier, state, _command in self._ledger() if kind == "bucket"], ["creating", "created"]
        )
        commands = {(kind, identifier): command for kind, identifier, _state, command in self._ledger()}
        self.assertEqual(
            commands[("sql-instance", "doc-search")],
            f"gcloud sql instances delete doc-search --project {_PROJECT} --quiet",
        )

        # The front end's config, written by the real writer and read by the front end's loader.
        config = loadConfig(os.path.join(self.out, "doc_search.json"))
        self.assertEqual(config.cluster, "doc-search")
        self.assertEqual(config.provider, "lumesof")
        self.assertEqual(config.progressDatabase.cloudSqlInstance, f"{_PROJECT}:{_REGION}:doc-search")
        self.assertEqual(config.progressDatabase.dbUser, _CALLER)
        self.assertEqual(config.progressDatabase.readWriteDbUsers, (workloadDbUser,))
        with open(config.dagFile, encoding="utf-8") as handle:
            dag = json.load(handle)
        byName = {operator["name"]: operator for operator in dag["operators"]}
        for name in doc_search_flow.OPERATORS:
            image = f"{_REGISTRY}/{name}-operator"
            self.assertEqual(byName[name]["imageUrl"], f"{image}@{repository['images'][image]}")
            self.assertEqual(byName[name]["initArgs"]["connection_id"], workload["id"])
        # chat from Vertex AI's global location by default; the embeddings in the region.
        self.assertEqual(
            (byName["chat"]["initArgs"]["model"], byName["chat"]["initArgs"]["region"]), ("gemini-3.8-flash", "global")
        )
        self.assertEqual(byName["embed"]["initArgs"]["location"], _REGION)
        with open(os.path.join(self.out, "images.txt"), encoding="utf-8") as handle:
            self.assertEqual(len(handle.read().splitlines()), len(doc_search_flow.OPERATORS))

        # The registry token goes into the run's own Docker config, never the user's.
        dockerConfig = os.path.join(self.out, "docker")
        self.assertEqual(
            state["dockerEnvironments"],
            [{"verb": "login", "DOCKER_CONFIG": dockerConfig, "DOCKER_HOST": None}]
            + [{"verb": "push", "DOCKER_CONFIG": dockerConfig, "DOCKER_HOST": None}] * len(doc_search_flow.OPERATORS),
        )
        self.assertEqual(os.stat(dockerConfig).st_mode & 0o777, 0o700)

    def test_upTwiceReusesAndCreatesNothing(self) -> None:
        self._run("up")
        firstLedger = self._ledger()
        firstState = self.cloud.loadState()
        self.cloud.clearCalls()

        second = self._run("up")

        mutations = [call for call in self.cloud.calls() if _isMutation(call)]
        # A rerun pushes the current images again and re-asserts the caller's database role; it creates nothing.
        self.assertEqual(
            [call for call in mutations if call[0] != "docker" and call[1:4] != ["sql", "users", "assign-roles"]], []
        )
        self.assertEqual(self._ledger(), firstLedger)
        self.assertIn(f"reused bucket gs://doc-search-{_PROJECT} (created by an earlier up)", second.stderr)
        self.assertNotIn("doc_search_setup: created ", second.stderr)
        self.assertEqual(self.cloud.loadState()["buckets"], firstState["buckets"])
        self.assertEqual(self.cloud.loadState()["connections"], firstState["connections"])

    def test_downWithoutYesChangesNothing(self) -> None:
        self._run("up")
        stateAfterUp = self.cloud.loadState()
        ledgerAfterUp = self._ledger()
        self.cloud.clearCalls()

        down = self._run("down")

        self.assertEqual(self.cloud.calls(), [])
        self.assertEqual(self.cloud.loadState(), stateAfterUp)
        self.assertEqual(self._ledger(), ledgerAfterUp)
        self.assertIn(
            f"delete sql-instance doc-search: gcloud sql instances delete doc-search --project {_PROJECT} --quiet",
            down.stderr,
        )
        self.assertIn("run down again with --yes", down.stderr)

    def test_downDeletesOnlyWhatTheLedgerCreated(self) -> None:
        # The project already has the instance: up reuses it, so down must keep it.
        self.cloud.addInstance("doc-search", region=_REGION)
        self._run("up")
        self.assertEqual(self._ledgerStates()[("sql-instance", "doc-search")], "reused")
        workload = self._connection("doc-search")
        workloadDbUser = workload["service_account_email"].removesuffix(".gserviceaccount.com")
        self.cloud.clearCalls()

        self._run("down", "--yes")

        state = self.cloud.loadState()
        calls = self.cloud.calls()
        self.assertNotIn(
            ["gcloud", "sql", "instances", "delete", "doc-search", "--project", _PROJECT, "--quiet"], calls
        )
        instance = state["instances"]["doc-search"]
        # On a reused instance, down removes what up added to it, and only that.
        self.assertEqual(instance["databases"], [])
        self.assertEqual(instance["users"], {})
        self.assertEqual(state["connections"], {})
        self.assertEqual(state["serviceAccounts"], [])
        self.assertEqual(state["projectPolicy"], [])
        self.assertEqual(state["buckets"], {})
        self.assertEqual(state["repositories"], {})
        self.assertEqual(sorted(state["apis"]), sorted(_APIS))
        # Newest first: the workload connection's grants and account go before the connection.
        deletes = [call for call in calls if _isMutation(call)]
        position = {json.dumps(call): index for index, call in enumerate(deletes)}
        workloadSa = workload["service_account_email"]
        self.assertLess(
            position[
                json.dumps(
                    ["gcloud", "iam", "service-accounts", "delete", workloadSa, "--project", _PROJECT, "--quiet"]
                )
            ],
            position[json.dumps(["lumectl", "connections", "delete", "--yes", "--", "doc-search"])],
        )
        self.assertLess(
            position[json.dumps(["lumectl", "connections", "delete", "--yes", "--", "doc-search"])],
            position[json.dumps(["lumectl", "connections", "delete", "--yes", "--", "doc-search-platform"])],
        )
        self.assertIn(
            ["gcloud", "sql", "users", "delete", workloadDbUser, "--instance", "doc-search", "--project", _PROJECT,
             "--quiet"],
            calls,
        )
        # The ledger records each deletion, so a second down has nothing left to delete.
        self.cloud.clearCalls()
        again = self._run("down", "--yes")
        self.assertEqual([call for call in self.cloud.calls() if _isMutation(call)], [])
        self.assertIn("nothing to delete", again.stderr)

    def test_givenPlatformConnectionIsReused(self) -> None:
        platform = self.cloud.addConnection(
            "shared-platform", purpose="PLATFORM", project="infra-host", projectNumber="777"
        )
        self._run("up", "--platform-connection", platform["id"], "--with-cluster")

        calls = self.cloud.calls()
        connectionCreates = [call[-1] for call in calls if call[:3] == ["lumectl", "connections", "create"]]
        self.assertEqual(connectionCreates, ["doc-search"])
        self.assertIn(
            ["lumectl", "clusters", "create", "doc-search", "--provider", "lumesof", "--connection", platform["id"],
             "--shape", "small", "--region", _REGION],
            calls,
        )
        states = self._ledgerStates()
        self.assertEqual(states[("connection", "shared-platform")], "reused")
        self.assertEqual(states[("cluster", "doc-search")], "created")
        # The cluster's nodes pull as the platform project's default compute account.
        repository = self.cloud.loadState()["repositories"][f"{_REGION}/doc-search"]
        self.assertEqual(
            repository["policy"],
            [["roles/artifactregistry.reader", "serviceAccount:777-compute@developer.gserviceaccount.com"]],
        )

        self.cloud.clearCalls()
        self._run("down", "--yes")
        state = self.cloud.loadState()
        self.assertEqual(list(state["connections"]), ["shared-platform"])
        self.assertEqual(state["clusters"], [])

    def test_refusedStepStopsNamingTheCommand(self) -> None:
        state = self.cloud.loadState()
        state["refuse"] = ["gcloud storage buckets create"]
        self.cloud.saveState(state)

        refused = self._run("up", expectSuccess=False)

        self.assertEqual(refused.returncode, 1)
        self.assertIn(
            f"this command failed (exit 1): gcloud storage buckets create gs://doc-search-{_PROJECT}", refused.stderr
        )
        self.assertIn(f"the account {_CALLER} needs permission for it in project {_PROJECT}", refused.stderr)
        self.assertEqual(self.cloud.loadState()["instances"], {})
        # The rerun continues once the caller may create buckets.
        state = self.cloud.loadState()
        state["refuse"] = []
        self.cloud.saveState(state)
        self._run("up")
        self.assertEqual(self._ledgerStates()[("bucket", f"gs://doc-search-{_PROJECT}")], "created")

    def test_downRefusesALedgerWrittenForAnotherProject(self) -> None:
        self._run("up")
        stateAfterUp = self.cloud.loadState()
        self.cloud.clearCalls()

        refused = self._run("down", "--yes", project="other-project", expectSuccess=False)

        self.assertEqual(refused.returncode, 1)
        self.assertIn(f"was written for project={_PROJECT} region={_REGION} name=doc-search", refused.stderr)
        self.assertIn("not project=other-project", refused.stderr)
        self.assertEqual(self.cloud.calls(), [])
        self.assertEqual(self.cloud.loadState(), stateAfterUp)

    def test_downTreatsAResourceAlreadyGoneAsDeletedAndStopsOnAnyOtherFailure(self) -> None:
        self._run("up", "--with-cluster")
        # Removed by hand, or by a delete that timed out while finishing.
        state = self.cloud.loadState()
        state["clusters"] = []
        del state["buckets"][f"gs://doc-search-{_PROJECT}"]
        state["refuse"] = ["gcloud sql instances delete"]
        self.cloud.saveState(state)

        refused = self._run("down", "--yes", expectSuccess=False)

        self.assertIn("already gone: cluster doc-search", refused.stderr)
        self.assertIn("this command failed (exit 1): gcloud sql instances delete doc-search", refused.stderr)
        states = self._ledgerStates()
        self.assertEqual(states[("cluster", "doc-search")], "deleted")
        self.assertEqual(states[("sql-instance", "doc-search")], "created")
        self.assertEqual(states[("bucket", f"gs://doc-search-{_PROJECT}")], "created")
        self.assertIn("doc-search", self.cloud.loadState()["instances"])

        self.cloud.update(refuse=[])
        self._run("down", "--yes")

        states = self._ledgerStates()
        self.assertEqual(states[("bucket", f"gs://doc-search-{_PROJECT}")], "deleted")
        self.assertEqual(states[("sql-instance", "doc-search")], "deleted")
        self.assertEqual(self.cloud.loadState()["instances"], {})
        self.assertEqual(self.cloud.loadState()["connections"], {})

    def test_aClusterCreateThatStopsWaitingIsStillDeletedByDown(self) -> None:
        self.cloud.update(clusterCreateTimesOut=True)
        stopped = self._run("up", "--with-cluster", expectSuccess=False)
        self.assertIn("this command failed (exit 13): lumectl clusters create doc-search", stopped.stderr)
        self.assertEqual([cluster["name"] for cluster in self.cloud.loadState()["clusters"]], ["doc-search"])
        self.assertEqual(
            [state for kind, _identifier, state, _command in self._ledger() if kind == "cluster"], ["creating"]
        )

        # The rerun finds the cluster Cluster Manager finished: up's own, not reused.
        self.cloud.update(clusterCreateTimesOut=False)
        rerun = self._run("up", "--with-cluster")
        self.assertIn("created cluster doc-search (an earlier up's create finished)", rerun.stderr)
        self.assertEqual(self._ledgerStates()[("cluster", "doc-search")], "created")

        self._run("down", "--yes")
        self.assertEqual(self.cloud.loadState()["clusters"], [])

    def test_downRefusesWhileAClusterRunsOnAConnectionItWouldDelete(self) -> None:
        self._run("up")
        platform = self._connection("doc-search-platform")
        # The cluster the user made with the command up printed: not in the ledger.
        self.cloud.addCluster("hand-made", connectionId=platform["id"])
        stateWithCluster = self.cloud.loadState()
        self.cloud.clearCalls()

        refused = self._run("down", "--yes", expectSuccess=False)

        self.assertIn("clusters still run on the connections down would delete (", refused.stderr)
        self.assertIn("doc-search-platform): hand-made. Nothing was deleted", refused.stderr)
        self.assertIn("lumectl clusters delete hand-made --provider lumesof", refused.stderr)
        self.assertEqual(self._mutations(), [])
        self.assertEqual(self.cloud.loadState(), stateWithCluster)

        # A list without Cluster Manager's clusters, or without their connections, says nothing.
        self.cloud.update(managedClusters="unavailable")
        unknown = self._run("down", "--yes", expectSuccess=False)
        self.assertIn("did not list Cluster Manager's clusters (managedClusters=unavailable)", unknown.stderr)
        self.cloud.update(managedClusters="listed", clusterListWithoutConnections=True)
        old = self._run("down", "--yes", expectSuccess=False)
        self.assertIn("this lumectl does not report cluster connections; upgrade lumectl", old.stderr)
        self.assertEqual(self._mutations(), [])

        self.cloud.update(clusterListWithoutConnections=False, clusters=[])
        self._run("down", "--yes")
        self.assertEqual(self.cloud.loadState()["connections"], {})

    def test_aServiceAccountCallerIsRefusedUnlessAllowed(self) -> None:
        robot = f"ci-bot@{_PROJECT}.iam.gserviceaccount.com"
        self.cloud.update(account=robot)

        refused = self._run("up", expectSuccess=False)

        self.assertIn(f"gcloud's account is {robot}, a service account", refused.stderr)
        self.assertEqual(self._mutations(), [])

        self._run("up", "--allow-service-account")
        users = self.cloud.loadState()["instances"]["doc-search"]["users"]
        self.assertEqual(
            users[f"ci-bot@{_PROJECT}.iam"], {"type": "cloud_iam_service_account", "roles": ["cloudsqlsuperuser"]}
        )

    def test_downKeepsAReusedWorkloadConnectionAndItsAccount(self) -> None:
        workload = self.cloud.addConnection(
            "doc-search", purpose="WORKLOAD", project=_PROJECT, projectNumber=_PROJECT_NUMBER
        )
        self._run("up")
        states = self._ledgerStates()
        self.assertEqual(states[("connection", "doc-search")], "reused")
        self.assertEqual(states[("service-account", workload["service_account_email"])], "reused")

        self._run("down", "--yes")

        state = self.cloud.loadState()
        self.assertEqual(list(state["connections"]), ["doc-search"])
        self.assertEqual(state["serviceAccounts"], [workload["service_account_email"]])
        # The grants up made to it are its own to undo.
        self.assertEqual(state["projectPolicy"], [])

    def test_downKeepsACustomerServiceAccount(self) -> None:
        own = f"docs-runner@{_PROJECT}.iam.gserviceaccount.com"
        state = self.cloud.loadState()
        state.update(newConnectionSource="CUSTOMER", customerServiceAccount=own)
        state["serviceAccounts"].append(own)
        state["projectPolicy"].append(["roles/viewer", f"serviceAccount:{own}"])
        self.cloud.saveState(state)
        self._run("up")
        self.assertEqual(self._ledgerStates()[("service-account", own)], "reused")

        self._run("down", "--yes")

        state = self.cloud.loadState()
        self.assertEqual(state["connections"], {})
        self.assertEqual(state["serviceAccounts"], [own])
        self.assertEqual(state["projectPolicy"], [["roles/viewer", f"serviceAccount:{own}"]])

    def test_aFailingConnectionSetupScriptStopsAndTheRerunContinues(self) -> None:
        self.cloud.update(setupScriptFails=True)

        failed = self._run("up", expectSuccess=False)

        self.assertIn("LUMESOF-SETUP-1-PERMISSION_DENIED-", failed.stderr)
        self.assertIn("this command failed (exit 10): lumectl connections validate --setup-code", failed.stderr)
        self.assertEqual(self._connection("doc-search-platform")["status"], "PENDING_SETUP")
        self.assertEqual(self._ledgerStates()[("connection", "doc-search-platform")], "created")
        self.assertNotIn("repositories", {key for call in self.cloud.calls() for key in call})

        self.cloud.update(setupScriptFails=False)
        self._run("up")
        self.assertEqual(self._connection("doc-search-platform")["status"], "ACTIVE")
        self.assertEqual(self._ledgerStates()[("connection", "doc-search-platform")], "created")

    def test_aReusedInstanceWithoutIamAuthenticationIsRefused(self) -> None:
        self.cloud.addInstance("doc-search", region=_REGION, iamAuthentication=False)

        refused = self._run("up", expectSuccess=False)

        self.assertIn("is not PostgreSQL with cloudsql.iam_authentication=on", refused.stderr)
        self.assertNotIn(("sql-user", f"doc-search/{_CALLER}"), self._ledgerStates())

    def test_aPlatformConnectionWithoutAProjectNumberIsRefused(self) -> None:
        platform = self.cloud.addConnection(
            "shared-platform", purpose="PLATFORM", project="infra-host", projectNumber=""
        )

        refused = self._run("up", "--platform-connection", "shared-platform", expectSuccess=False)

        self.assertIn(f"the platform connection {platform['id']} reports no project number", refused.stderr)
        self.assertNotIn("repository-grant", {kind for kind, _identifier in self._ledgerStates()})

    def test_aNameThatCannotNameEveryResourceIsRefusedBeforeAnyCall(self) -> None:
        refused = self._run("up", "--name", "Doc Search", expectSuccess=False)

        self.assertIn("--name Doc Search must be 1-24 lowercase letters", refused.stderr)
        self.assertEqual(self.cloud.calls(), [])

    def test_aChatRegionOrModelThatCannotBeVertexAisIsRefusedBeforeAnyCall(self) -> None:
        cases = (
            (("--chat-region", "Global"), "--chat-region Global is neither global nor a region such as us-central1"),
            (("--chat-model", "Gemini 3.8"), "--chat-model Gemini 3.8 is not a model id"),
        )
        for flags, refusal in cases:
            with self.subTest(flags=flags):
                refused = self._run("up", *flags, expectSuccess=False)

                self.assertIn(refusal, refused.stderr)
                self.assertEqual(self.cloud.calls(), [])

    def test_aRefusedInstanceDescribeStopsUpWithoutAnIntentLine(self) -> None:
        # gcloud's 403 for a describe reads like a miss, but is a refusal: the instance may exist.
        self.cloud.addInstance("doc-search", region=_REGION)
        self.cloud.update(instanceDescribeForbidden=True)

        refused = self._run("up", expectSuccess=False)

        self.assertIn(
            f"There was no instance found at projects/{_PROJECT}/instances/doc-search or you are not authorized",
            refused.stderr,
        )
        self.assertIn("this command failed (exit 1): gcloud sql instances describe doc-search", refused.stderr)
        self.assertNotIn("sql-instance", {kind for kind, _identifier, _state, _command in self._ledger()})
        self.assertEqual([call for call in self._mutations() if "sql" in call], [])

    def test_aBucketWhoseDeleteFailsAfterAnObject404IsNotMarkedDeleted(self) -> None:
        self._run("up")
        self.cloud.update(bucketRmObjectRace=True)

        stopped = self._run("down", "--yes", expectSuccess=False)

        bucket = f"gs://doc-search-{_PROJECT}"
        self.assertIn(f"ERROR: {bucket}/docs/a.pdf not found: 404.", stopped.stderr)
        self.assertIn(f"this command failed (exit 1): gcloud storage rm --recursive {bucket}", stopped.stderr)
        self.assertIn(bucket, self.cloud.loadState()["buckets"])
        self.assertEqual(self._ledgerStates()[("bucket", bucket)], "created")

        self.cloud.update(bucketRmObjectRace=False)
        self._run("down", "--yes")
        self.assertEqual(self.cloud.loadState()["buckets"], {})

    def test_aSecondPlatformConnectionForTheProjectIsRefusedNamingTheFlag(self) -> None:
        self.cloud.addConnection("their-platform", purpose="PLATFORM", project=_PROJECT, projectNumber=_PROJECT_NUMBER)

        refused = self._run("up", expectSuccess=False)

        self.assertIn("already exists for this customer", refused.stderr)
        self.assertIn("pass --platform-connection <id or name> to use it", refused.stderr)
        self._run("up", "--platform-connection", "their-platform")
        self.assertEqual(self._ledgerStates()[("connection", "their-platform")], "reused")

    def test_theImageStepKeepsTheDaemonOfTheUsersDockerContext(self) -> None:
        # A fresh Docker config has no current context: the daemon the user's context names is kept.
        self.cloud.update(dockerContextHost="unix:///run/user/1000/docker.sock")

        self._run("up")

        environments = self.cloud.loadState()["dockerEnvironments"]
        pushes = [entry for entry in environments if entry["verb"] == "push"]
        self.assertEqual(len(pushes), len(doc_search_flow.OPERATORS))
        for entry in environments:
            self.assertEqual(entry["DOCKER_HOST"], "unix:///run/user/1000/docker.sock")
            self.assertEqual(entry["DOCKER_CONFIG"], os.path.join(self.out, "docker"))

    def test_chatModelAndRegionFlagsReachTheDag(self) -> None:
        self._run("up", "--chat-model", "gemini-9-pro", "--chat-region", "europe-west4")

        with open(os.path.join(self.out, "doc_search_dag.json"), encoding="utf-8") as handle:
            byName = {operator["name"]: operator["initArgs"] for operator in json.load(handle)["operators"]}
        self.assertEqual((byName["chat"]["model"], byName["chat"]["region"]), ("gemini-9-pro", "europe-west4"))
        self.assertEqual(byName["search-tool"]["location"], _REGION)


if __name__ == "__main__":
    unittest.main()
