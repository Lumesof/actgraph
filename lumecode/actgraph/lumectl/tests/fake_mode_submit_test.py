"""`lumectl jobs submit` against a `fake`-mode cluster: which token it sends.

This is `fake` mode as a developer runs it (Security Controller design §8.7),
with nothing between the parts that a real cluster does not have:

- the token is the one a `fake`-mode deploy generates -- the real
  `fake_authority_bootstrap.generateFixedCapabilityToken` -- recorded through
  the deploy's own `LocalStateDeployRecorder`, in the local state database the
  deploy writes it to and the submit path reads it from;
- the CLI is the real parser, the real profile resolution and the real
  `prepareSubmission` -- what `runJobSubmit` settles before it sends -- so the
  bearer the cluster API request carries is what a developer's command line
  would actually put there;
- and `--capability-token-file` is exercised with a real token from the real
  minter, bound to the exact submission the CLI is about to send, because that
  is the only other source of one and it must still win.

There is no authority in this test and no key: nothing signs a `fake`-mode
capability token any more. The bearer is 32 opaque bytes the Security
Controller compares against the copy it mounted, so what is worth checking here
is which string the submission carries and which refusals happen before
anything is sent. `//lumecode/actgraph/runtime/v1/flow_server:job_admission_integration_test`
drives the same token through the real Security Controller and the real
admitter, and `jobs_cluster_api_test` sends a prepared submission through the
real cluster API gateway.
"""

from __future__ import annotations

import asyncio
import contextlib
import io
import json
import logging
import os
import tempfile
import time
import unittest
import uuid
from pathlib import Path

import httpx
from lumesof.actgraph import Client

from lumecode.iam.job_capability_tokens.contract import jobSubmissionHashHex
from lumecode.iam.job_capability_tokens.minter import mintJobCapabilityToken
from lumecode.actgraph.cluster import fake_authority_bootstrap as fakeAuthorityBootstrap
from lumecode.actgraph.cluster.local_state_recorder import LocalStateDeployRecorder
from lumecode.actgraph.local_state import local_state
from lumecode.actgraph.lumectl.core.cli_root import buildParser, runCli
from lumecode.actgraph.lumectl.core.errors import ExitCode, LumeCliError
from lumecode.actgraph.lumectl.core.profiles import resolveRuntimeConfig
from lumecode.actgraph.lumectl.jobs.submit import (
    PreparedSubmission,
    async_sendSubmission,
    prepareSubmission,
)
from lumecode.actgraph.lumectl.tests.local_state_isolation import runTests
from lumecode.actgraph.runtime.v1.flow_server import dag_pb2
from lumecode.actgraph.runtime.v1.flow_server.capability_token_source import (
    ownerUserId,
)
from lumecode.iam.common.testing.token_env_fixture import TEST_CTS_ISSUER

logger = logging.getLogger(__name__)

_CLUSTER_ID = uuid.UUID("55555555-5555-4555-8555-555555555555")
_CLUSTER_DEFAULT_IDENTITY = (
    f"service:lumeflow-default@{_CLUSTER_ID}-cluster.lumesof.dev"
)
_ANNOTATED_IDENTITY = f"service:reporting@{_CLUSTER_ID}-cluster.lumesof.dev"
# Parsed, never dialed: everything these cases check is settled before a
# request.
_CLUSTER_API_URL = "unix:///nonexistent/cluster-api.sock"

# One operator carries an identity annotation and one does not, so the graph
# resolves to two principals. The fixed token grants neither by name -- it is
# opaque -- but the DAG is the one a real submission carries, and the Security
# Controller resolves the same set from the same bytes.
_DAG_JSON = json.dumps(
    {
        "name": "demo-flow",
        "graphType": "ASYNC",
        "dagIngress": {"operator": "source", "port": "in"},
        "operators": [
            {
                "name": "source",
                "imageUrl": "example.com/source:latest",
                "ports": [
                    {
                        "name": "in",
                        "direction": "INGRESS",
                        "payloadType": {
                            "serializationFormat": "PROTO",
                            "typeUrl": "type.googleapis.com/example.Msg",
                        },
                    },
                    {
                        "name": "out",
                        "direction": "EGRESS",
                        "payloadType": {
                            "serializationFormat": "PROTO",
                            "typeUrl": "type.googleapis.com/example.Msg",
                        },
                    },
                ],
            },
            {
                "name": "reporter",
                "imageUrl": "example.com/reporter:latest",
                "workloadIdentity": _ANNOTATED_IDENTITY,
                "ports": [
                    {
                        "name": "in",
                        "direction": "INGRESS",
                        "payloadType": {
                            "serializationFormat": "PROTO",
                            "typeUrl": "type.googleapis.com/example.Msg",
                        },
                    }
                ],
            },
        ],
        "links": [
            {
                "name": "inject",
                "linkType": "ASYNC_INJECTOR",
                "ingressOperator": "source",
                "ingressPort": "in",
                "payloadType": {
                    "serializationFormat": "PROTO",
                    "typeUrl": "type.googleapis.com/example.Msg",
                },
            },
            {
                "name": "forward",
                "linkType": "REGULAR",
                "egressEndpoints": [{"port": {"operator": "source", "port": "out"}}],
                "ingressOperator": "reporter",
                "ingressPort": "in",
                "payloadType": {
                    "serializationFormat": "PROTO",
                    "typeUrl": "type.googleapis.com/example.Msg",
                },
            },
        ],
    }
)


class FakeModeSubmitTest(unittest.TestCase):
    def setUp(self) -> None:
        logging.basicConfig(
            level=logging.INFO,
            format="%(asctime)s %(levelname)s %(name)s %(message)s",
        )
        self._tmpDir = tempfile.TemporaryDirectory(prefix="fake_mode_submit_test_")
        self.addCleanup(self._tmpDir.cleanup)

        # A throwaway config directory, so this test reads and writes exactly
        # what a developer's `~/.config/lumesof` would hold and nothing else.
        previous = os.environ.get(local_state.CONFIG_DIR_ENV_VAR)
        os.environ[local_state.CONFIG_DIR_ENV_VAR] = self._tmpDir.name

        def _restore() -> None:
            if previous is None:
                os.environ.pop(local_state.CONFIG_DIR_ENV_VAR, None)
            else:
                os.environ[local_state.CONFIG_DIR_ENV_VAR] = previous

        self.addCleanup(_restore)

        self._dagPath = Path(self._tmpDir.name) / "dag.json"
        self._dagPath.write_text(_DAG_JSON, encoding="utf-8")

    def _storeClusterToken(
        self,
        *,
        cluster_id: uuid.UUID = _CLUSTER_ID,
        name: str | None = None,
        provider: str = "local",
        clusterApiUrl: str = _CLUSTER_API_URL,
        authority: str = "fake",
    ) -> str:
        """Do what a `fake`-mode deploy does, with the deploy's own functions:
        record the cluster's row, then file its fixed token under it."""
        token = fakeAuthorityBootstrap.generateFixedCapabilityToken()
        recorder = LocalStateDeployRecorder(local_state.configDir())
        recorder.recordDeployStart(
            clusterUuid=str(cluster_id),
            name=name or f"fake-cluster-{cluster_id}",
            providerId=provider,
            kubeContext="minikube",
            namespace="lumeflow",
            clusterApiUrl=clusterApiUrl,
            serviceIdentityAuthority=authority,
            deployInputs={},
        )
        recorder.writeFixedCapabilityToken(clusterUuid=str(cluster_id), token=token)
        return token

    def _submit(
        self,
        *extraArgs: str,
        clusterId: uuid.UUID = _CLUSTER_ID,
        owner: str | None = "developer",
    ) -> PreparedSubmission:
        """Settle `jobs submit`'s submission through the real parser and profile resolution.

        `prepareSubmission` is what `runJobSubmit` runs before it sends; what
        it returns is exactly what the cluster API request carries
        (`async_sendSubmission`), and sending it runs against the real gateway
        in `jobs_cluster_api_test`.
        """
        args = buildParser().parse_args(
            [
                "--output",
                "json",
                "--cluster-id",
                str(clusterId),
                "--cluster-api-url",
                _CLUSTER_API_URL,
                "jobs",
                "submit",
                "--app-id",
                "fake-mode-app",
                "--dag-file",
                str(self._dagPath),
                *(("--owner", owner) if owner is not None else ()),
                "--cluster-default-workload-identity",
                _CLUSTER_DEFAULT_IDENTITY,
                *extraArgs,
            ]
        )
        runtimeConfig = resolveRuntimeConfig(args)
        self.assertEqual(runtimeConfig.profile.serviceIdentityAuthority, "fake")
        return prepareSubmission(args, runtimeConfig)

    # ---------------------------------------------------------------- tests

    def test_theSubmissionCarriesTheClustersStoredFixedToken(self) -> None:
        """The whole `fake`-mode submission path, checked where it is consumed.

        The token is the deploy's own -- generated by the function the deploy
        calls, stored through the module the deploy stores it with -- and what
        is asserted is the string the submission carries as its bearer, not a
        value this test recomputed. If the submit path stopped reading the
        store, or read another cluster's row, this is the assertion that fails.
        """
        token = self._storeClusterToken()

        submission = self._submit()

        self.assertEqual(submission.capabilityToken, token)
        # And the rest of the submission is what the token authorizes: the
        # owner Flow Server maps to a user id, and the DAG bytes the Security
        # Controller resolves identities from.
        self.assertEqual(submission.owner, "developer")
        self.assertTrue(submission.serializedDag)
        self.assertEqual(ownerUserId(submission.owner), ownerUserId("developer"))
        # The DAG file's `workloadIdentity` key is the proto JSON name of
        # `Operator.workload_identity`, so the annotation arrives on the
        # serialized graph exactly where the Security Controller reads it.
        sentDag = dag_pb2.Dag()
        sentDag.ParseFromString(submission.serializedDag)
        identityByOperator = {
            operator.name: operator.workload_identity for operator in sentDag.operators
        }
        self.assertEqual(
            identityByOperator, {"source": "", "reporter": _ANNOTATED_IDENTITY}
        )

    def test_withNoOwnerAFakeClustersJobIsOwnedByThisHostsLogin(self) -> None:
        """Flow Server refuses an empty owner; a fake cluster checks none, so
        lumectl fills in the developer form: this host's login name."""
        self._storeClusterToken()
        previous = os.environ.get("LOGNAME")
        os.environ["LOGNAME"] = "ada"
        try:
            submission = self._submit(owner=None)
        finally:
            if previous is None:
                os.environ.pop("LOGNAME", None)
            else:
                os.environ["LOGNAME"] = previous
        self.assertEqual(submission.owner, "ada")

    def test_aTokenFileWithNoOwnerIsRefusedBeforeAnyRequest(self) -> None:
        self._storeClusterToken()
        tokenPath = Path(self._tmpDir.name) / "token"
        tokenPath.write_text("opaque-token", encoding="utf-8")

        with self.assertRaises(LumeCliError) as caught:
            self._submit("--capability-token-file", str(tokenPath), owner=None)

        self.assertEqual(caught.exception.exitCode, ExitCode.validationError)
        self.assertIn("--owner", caught.exception.message)

    def test_initArgsOverridesReachTheClusterApiSubmitWithTheStoredToken(self) -> None:
        """`--init-args-override` from the command line to the `POST /v1/jobs` body.

        The real parser and `prepareSubmission` settle the submission, and
        `async_sendSubmission` sends it through the real SDK `Client`, as
        `runJobSubmit` does. The cluster API is `httpx.MockTransport`: it
        records the submit and answers the SDK's read-back and lumectl's status
        read with the job already started, so no start is sent. The body is the
        one the gateway parses into Flow Server's `operator_init_args_overrides`
        (`cluster_api/jobs_routes.py`), operator to `{"values": {...}}`.
        """
        token = self._storeClusterToken()
        jobId = str(uuid.uuid4())
        submits: list[httpx.Request] = []

        def handler(request: httpx.Request) -> httpx.Response:
            logger.info(f"cluster API got {request.method} {request.url}")
            if request.method == "POST" and request.url.path == "/v1/jobs":
                submits.append(request)
                return httpx.Response(200, json={"job_id": jobId, "state": "SUBMITTED"})
            if request.method == "GET" and request.url.path == "/v1/jobs":
                return httpx.Response(
                    200,
                    json={
                        "jobs": [
                            {
                                "job_id": jobId,
                                "status": "STARTED",
                                "owner": "developer",
                                "app_id": "fake-mode-app",
                                "job_type": "async",
                            }
                        ]
                    },
                )
            if request.method == "GET" and request.url.path == f"/v1/jobs/{jobId}":
                return httpx.Response(200, json={"job_id": jobId, "status": "STARTED", "message": ""})
            return httpx.Response(404, json={})

        submission = self._submit(
            "--init-args-override",
            "reporter.mode=fast",
            "--init-args-override",
            "reporter.table.name=daily",
            "--init-args-override",
            "source.empty=",
        )
        self.assertEqual(
            submission.operatorInitArgsOverrides,
            {"reporter": {"mode": "fast", "table.name": "daily"}, "source": {"empty": ""}},
        )

        async def async_send():
            http = httpx.AsyncClient(transport=httpx.MockTransport(handler))
            client = Client("http://cluster-api.invalid", http_client=http, timeout_seconds=30)
            try:
                return await async_sendSubmission(
                    client,
                    submission,
                    submitWaitTimeoutSeconds=30.0,
                    pollIntervalSeconds=1.0,
                    debugHoldSeconds=None,
                )
            finally:
                await client.async_close()
                await http.aclose()

        response = asyncio.run(async_send())

        self.assertEqual(response.data, {"jobId": jobId, "status": "JOB_STATUS_STARTED"})
        (submit,) = submits
        self.assertEqual(submit.headers["X-Lumesof-Capability-Token"], token)
        body = json.loads(submit.content)
        self.assertEqual(
            body["operator_init_args_overrides"],
            {
                "reporter": {"values": {"mode": "fast", "table.name": "daily"}},
                "source": {"values": {"empty": ""}},
            },
        )
        self.assertEqual(body["app_id"], "fake-mode-app")

    def test_aPreMintedTokenFileWinsOverTheStoredOne(self) -> None:
        """The only non-interim source of a token still takes precedence.

        Once the Capability Token Service exists, a submitter holds a real
        token and must be able to send it at a cluster that also has a fixed
        one. The file is a real token from the real minter, bound to the exact
        submission this CLI sends -- taken from the bytes of a first submit, so
        the binding is over what actually travels rather than over a second
        serialization of the same message.
        """
        self._storeClusterToken()
        sentBytes = self._submit().serializedDag

        signingKey = _generateSigningKey()
        preMinted = mintJobCapabilityToken(
            signing_key=signingKey,
            user_id=ownerUserId("developer"),
            cluster_id=_CLUSTER_ID,
            submission_hash=jobSubmissionHashHex(serialized_dag=sentBytes),
            service_principals=[_CLUSTER_DEFAULT_IDENTITY, _ANNOTATED_IDENTITY],
            now_unix=int(time.time()),
            issuer=TEST_CTS_ISSUER,
        ).token
        tokenPath = Path(self._tmpDir.name) / "pre-minted.token"
        tokenPath.write_text(preMinted, encoding="ascii")

        submission = self._submit("--capability-token-file", str(tokenPath))

        self.assertEqual(submission.capabilityToken, preMinted)

    def test_aClusterWithNoStoredTokenIsRefusedByName(self) -> None:
        """Nothing is submitted untokened, and the message says what to do.

        This is the developer who did not deploy the cluster: there is no
        database in their config directory and they passed no flag. The
        refusal names the cluster, the database and both ways out, nothing is
        sent, and the read creates no database.
        """
        args = self._parseSubmitWithoutAnUrl()

        with self.assertRaises(LumeCliError) as caught:
            prepareSubmission(args, resolveRuntimeConfig(args))

        message = caught.exception.message
        self.assertIn(str(_CLUSTER_ID), message)
        self.assertIn(str(Path(self._tmpDir.name) / local_state.DATABASE_FILE_NAME), message)
        self.assertIn("--capability-token-file", message)
        self.assertFalse((Path(self._tmpDir.name) / local_state.DATABASE_FILE_NAME).exists())

    def test_anotherClustersStoredTokenIsNotSent(self) -> None:
        """The store holds a token, but for a different cluster: refused by name.

        The lookup is keyed by the submitted cluster id, so a developer who
        deployed one `fake` cluster cannot send its token at another.
        """
        self._storeClusterToken(cluster_id=uuid.UUID("66666666-6666-4666-8666-666666666666"))
        args = self._parseSubmitWithoutAnUrl()

        with self.assertRaises(LumeCliError) as caught:
            prepareSubmission(args, resolveRuntimeConfig(args))

        message = caught.exception.message
        self.assertIn(f"no fixed capability token for cluster {_CLUSTER_ID}", message)
        self.assertIn(str(Path(self._tmpDir.name) / local_state.DATABASE_FILE_NAME), message)
        self.assertNotIn("66666666", message)

    def _parseSubmitWithoutAnUrl(self):
        return buildParser().parse_args(
            [
                "--output",
                "json",
                "--cluster-id",
                str(_CLUSTER_ID),
                "jobs",
                "submit",
                "--app-id",
                "fake-mode-app",
                "--dag-file",
                str(self._dagPath),
                "--owner",
                "developer",
                "--cluster-default-workload-identity",
                _CLUSTER_DEFAULT_IDENTITY,
            ]
        )

    def test_aLumesofClusterNeverGetsTheStoredFakeToken(self) -> None:
        """A stored `fake` token buys nothing against a managed cluster.

        The token is stored -- this developer deployed a `fake` cluster with
        the same id -- and it must still not be sent: a managed cluster's Security
        Controller has no fixed token to compare it against. lumectl mints one
        instead, which needs the signed-in user; this config directory has
        none, so the submit stops here naming `lumectl auth login`.
        """
        self._storeClusterToken()
        args = buildParser().parse_args(
            [
                "--output",
                "json",
                "--cluster-id",
                str(_CLUSTER_ID),
                "jobs",
                "submit",
                "--app-id",
                "fake-mode-app",
                "--dag-file",
                str(self._dagPath),
                "--owner",
                "developer",
                "--service-identity-authority",
                "lumesof",
                "--cluster-default-workload-identity",
                _CLUSTER_DEFAULT_IDENTITY,
            ]
        )
        runtimeConfig = resolveRuntimeConfig(args)
        self.assertEqual(
            runtimeConfig.profile.serviceIdentityAuthority, "lumesof"
        )

        with self.assertRaises(LumeCliError) as caught:
            prepareSubmission(args, runtimeConfig)

        message = caught.exception.message
        self.assertEqual(caught.exception.exitCode, ExitCode.preconditionError)
        self.assertIn("lumectl auth login", message)


class SubmitByClusterTest(unittest.TestCase):
    """`--cluster <name|uuid>`: the record supplies the URL, UUID, authority and token."""

    # The same throwaway config directory and deploy-written records; borrowed
    # rather than inherited so the cases above do not run twice.
    setUp = FakeModeSubmitTest.setUp
    _storeClusterToken = FakeModeSubmitTest._storeClusterToken

    _RECORDED_URL = "unix:///nonexistent/recorded-cluster-api.sock"

    def _parse(self, *argv: str):
        return buildParser().parse_args(["--output", "json", *argv])

    def _submitArgs(self, *globalFlags: str, cluster: str, extra: tuple[str, ...] = ()):
        return self._parse(
            *globalFlags,
            "jobs",
            "submit",
            "--app-id",
            "fake-mode-app",
            "--dag-file",
            str(self._dagPath),
            "--owner",
            "developer",
            "--cluster",
            cluster,
            *extra,
        )

    def test_submitByNameOrUuidSendsTheRecordsTokenToItsUrl(self) -> None:
        token = self._storeClusterToken(name="dev", clusterApiUrl=self._RECORDED_URL)
        # Another cluster's token, which must not be sent.
        self._storeClusterToken(
            cluster_id=uuid.UUID("66666666-6666-4666-8666-666666666666"), name="other"
        )

        for selector in ("dev", str(_CLUSTER_ID), str(_CLUSTER_ID).upper()):
            with self.subTest(selector=selector):
                args = self._submitArgs(cluster=selector)
                runtimeConfig = resolveRuntimeConfig(args)
                self.assertEqual(runtimeConfig.profile.clusterApiUrl, self._RECORDED_URL)
                self.assertEqual(runtimeConfig.profile.clusterId, str(_CLUSTER_ID))
                self.assertEqual(prepareSubmission(args, runtimeConfig).capabilityToken, token)

    def test_theUrlFlagAndVariableOverrideTheRecordsUrl(self) -> None:
        token = self._storeClusterToken(name="dev", clusterApiUrl=self._RECORDED_URL)
        override = "unix:///nonexistent/override.sock"

        args = self._submitArgs("--cluster-api-url", override, cluster="dev")
        runtimeConfig = resolveRuntimeConfig(args)
        self.assertEqual(runtimeConfig.profile.clusterApiUrl, override)
        self.assertEqual(prepareSubmission(args, runtimeConfig).capabilityToken, token)

        previous = os.environ.get("LUMECTL_CLUSTER_API_URL")
        os.environ["LUMECTL_CLUSTER_API_URL"] = override
        try:
            runtimeConfig = resolveRuntimeConfig(self._submitArgs(cluster="dev"))
        finally:
            if previous is None:
                os.environ.pop("LUMECTL_CLUSTER_API_URL", None)
            else:
                os.environ["LUMECTL_CLUSTER_API_URL"] = previous
        self.assertEqual(runtimeConfig.profile.clusterApiUrl, override)

    def test_aRecordedLumesofAuthorityIsHonoured(self) -> None:
        self._storeClusterToken(name="managed-ish", authority="lumesof")
        args = self._submitArgs(cluster="managed-ish")
        runtimeConfig = resolveRuntimeConfig(args)
        self.assertEqual(runtimeConfig.profile.serviceIdentityAuthority, "lumesof")

        # A lumesof cluster's token is minted for the signed-in user, never
        # read from the record; nobody is signed in here.
        with self.assertRaises(LumeCliError) as caught:
            prepareSubmission(args, runtimeConfig)
        self.assertIn("lumectl auth login", caught.exception.message)

    def test_clusterBesideAFlagItSuppliesIsRefused(self) -> None:
        self._storeClusterToken(name="dev")
        cases = {
            "--cluster-id": self._submitArgs("--cluster-id", str(_CLUSTER_ID), cluster="dev"),
            "--service-identity-authority": self._submitArgs(
                cluster="dev", extra=("--service-identity-authority", "fake")
            ),
        }
        for flag, args in cases.items():
            with self.subTest(flag=flag):
                with self.assertRaises(LumeCliError) as caught:
                    resolveRuntimeConfig(args)
                self.assertEqual(caught.exception.exitCode, ExitCode.validationError)
                self.assertIn("--cluster", caught.exception.message)
                self.assertIn(flag, caught.exception.message)

    def test_providerWithoutClusterIsRefused(self) -> None:
        args = self._parse("jobs", "list", "--provider", "local")
        with self.assertRaises(LumeCliError) as caught:
            resolveRuntimeConfig(args)
        self.assertEqual(caught.exception.exitCode, ExitCode.validationError)

    def test_theCliReachesTheRecordedUrlAndRefusesTheUnresolvable(self) -> None:
        """Through `runCli`: `jobs list --cluster` dials the record's URL; an
        ambiguous name exits 10 and an unknown one 11, before any request."""
        self._storeClusterToken(name="dev", clusterApiUrl=self._RECORDED_URL)
        self._storeClusterToken(
            cluster_id=uuid.UUID("66666666-6666-4666-8666-666666666666"),
            name="dev",
            provider="kubeconfig",
        )

        def run(*argv: str) -> tuple[int, dict]:
            out = io.StringIO()
            with contextlib.redirect_stdout(out):
                exitCode = runCli(["--output", "json", *argv])
            logger.info(f"lumectl {' '.join(argv)} -> {exitCode}: {out.getvalue().strip()}")
            return exitCode, json.loads(out.getvalue())

        exitCode, payload = run("jobs", "list", "--cluster", "dev", "--provider", "local")
        self.assertEqual(exitCode, ExitCode.dependencyError)
        self.assertEqual(payload["error"]["details"]["clusterApiUrl"], self._RECORDED_URL)

        exitCode, payload = run("jobs", "list", "--cluster", "dev")
        self.assertEqual(exitCode, ExitCode.validationError)
        self.assertIn("--provider", payload["error"]["message"])

        exitCode, payload = run("requests", "submit-sync", "--cluster", "nope",
                                "--app-id", "a", "--payload", "x", "--payload-type-url", "t")
        self.assertEqual(exitCode, ExitCode.configError)
        self.assertIn("lumectl clusters list", payload["error"]["message"])


def _generateSigningKey():
    """A real Ed25519 key, for the pre-minted token file only.

    Imported here rather than at module scope for the reason the submit path
    does the same: `cryptography` is only needed by the one case that mints.
    """
    from cryptography.hazmat.primitives.asymmetric import ed25519

    return ed25519.Ed25519PrivateKey.generate()


if __name__ == "__main__":
    runTests()
