"""`jobs submit`'s local half: the DAG and the capability token, settled before any request.

`prepareSubmission` is the real code `runJobSubmit` runs before it sends: it
reads and validates the DAG, serializes it once, and acquires the token bound
to those bytes. These cases check what it settles, and that every refusal it
makes happens before a request: the CLI cases point `--cluster-api-url` at a
socket nothing listens on, so a refusal that came after a request would be a
dependency error instead. Sending the prepared submission runs against the
real cluster API gateway in `jobs_cluster_api_test`.
"""

from __future__ import annotations

import argparse
import io
import json
import logging
import os
import tempfile
import time
import unittest
import uuid
from contextlib import redirect_stdout

from cryptography.hazmat.primitives.asymmetric import ed25519

from lumecode.iam.job_capability_tokens.contract import (
    CapabilityTokenVerifierConfig,
    jobSubmissionHashHex,
)
from lumecode.iam.job_capability_tokens.minter import mintJobCapabilityToken
from lumecode.iam.job_capability_tokens.verifier import (
    readJobCapabilityKeyReference,
    verifyJobCapabilityToken,
)
from lumecode.actgraph.lumectl.core.cli_root import buildParser, runCli
from lumecode.actgraph.lumectl.core.errors import ErrorType, ExitCode, LumeCliError
from lumecode.actgraph.lumectl.core.profiles import resolveRuntimeConfig
from lumecode.actgraph.lumectl.core.types import ProfileConfig, RuntimeConfig
from lumecode.actgraph.lumectl.jobs.shared import _readDagFromFile
from lumecode.actgraph.lumectl.jobs.submit import (
    parseInitArgsOverrides,
    prepareSubmission,
)
from lumecode.actgraph.local_state import local_state
from lumecode.actgraph.lumectl.tests.local_state_isolation import runTests
from lumecode.actgraph.runtime.v1.flow_server import dag_pb2

# The same mapping Flow Server refuses on, so this test compares the token's
# subject against the value the server will compute rather than a copy of it.
from lumecode.actgraph.runtime.v1.flow_server.owner_subject import ownerUserId
from lumecode.iam.common.testing.token_env_fixture import TEST_CTS_ISSUER

TEST_CLUSTER_DEFAULT_IDENTITY = (
    "service:default@22222222-2222-4222-8222-222222222222-workloads.lumesof.dev"
)
# The cluster every case submits against, and therefore the one whose fixed
# capability token `setUp` stores. The same value the default profile carries,
# so a case that builds its runtime config by hand and one that goes through
# the CLI parser look at the same stored token.
TEST_CLUSTER_ID = "11111111-1111-1111-1111-111111111111"

_VALID_DAG_JSON = """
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
          "payloadType": {"serializationFormat": "PROTO", "typeUrl": "type.googleapis.com/example.Msg"}
        }
      ]
    }
  ],
  "links": [
    {
      "name": "inject",
      "linkType": "ASYNC_INJECTOR",
      "ingressOperator": "source",
      "ingressPort": "in",
      "payloadType": {"serializationFormat": "PROTO", "typeUrl": "type.googleapis.com/example.Msg"}
    }
  ]
}
""".strip()


class JobSubmitTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        logging.basicConfig(level=logging.INFO, force=True)
        cls._logger = logging.getLogger("lumectl.tests.job_submit")
        # The key a pre-minted token file is signed with. Real, so the token
        # the tests hand the CLI is one a verifier can be pointed at; it stands
        # in for the Capability Token Service, which is the only thing that
        # will mint one for real.
        cls._signingKey = ed25519.Ed25519PrivateKey.generate()

    def setUp(self) -> None:
        # A `fake`-mode cluster's token lives in the developer's local state
        # database, recorded there by the deploy. Every case here submits
        # against `TEST_CLUSTER_ID`, so the store is the real one, in a
        # throwaway directory, holding the row and token a deploy records.
        self._configDir = tempfile.TemporaryDirectory(prefix="job_submit_test_")
        self.addCleanup(self._configDir.cleanup)
        previous = os.environ.get(local_state.CONFIG_DIR_ENV_VAR)
        os.environ[local_state.CONFIG_DIR_ENV_VAR] = self._configDir.name

        def _restore() -> None:
            if previous is None:
                os.environ.pop(local_state.CONFIG_DIR_ENV_VAR, None)
            else:
                os.environ[local_state.CONFIG_DIR_ENV_VAR] = previous

        self.addCleanup(_restore)
        self.fixedToken = "fixed-cluster-capability-token"
        with local_state.LocalStateStore.open() as store:
            store.upsertClusterForDeploy(
                clusterUuid=TEST_CLUSTER_ID,
                clusterName="job-submit-test-cluster",
                provider="local",
                kubeContext=None,
                namespace=None,
                clusterApiUrl=None,
                serviceIdentityAuthority="fake",
                provisionInputs={},
                deployInputs={},
                now=0,
            )
            store.writeFixedCapabilityToken(TEST_CLUSTER_ID, self.fixedToken)
        self.nowhere = f"unix://{os.path.join(self._configDir.name, 'nothing-listens.sock')}"

    def _logCase(self, message: str) -> None:
        self._logger.info(f"[JobSubmitTest] {message}")

    def _runtimeConfig(
        self,
        *,
        clusterId: str = TEST_CLUSTER_ID,
        serviceIdentityAuthority: str = "fake",
    ) -> RuntimeConfig:
        return RuntimeConfig(
            profile=ProfileConfig(
                name="local",
                namespace="lumeflow-local",
                kubeContext="minikube",
                clusterId=clusterId,
                executorControlTarget="tcp://127.0.0.1:50071",
                localManifestPath="/tmp/manifests",
                # The field `submit` reads off the profile directly: which
                # authority the cluster was deployed with.
                serviceIdentityAuthority=serviceIdentityAuthority,
                clusterApiUrl=self.nowhere,
            ),
            output="json",
        )

    def _submitArgs(
        self,
        *,
        dagFile: str,
        owner: str = "",
        appId: str = "submit-test-app",
        capabilityTokenFile: str = "",
        initArgsOverrides: list[str] | None = None,
    ) -> argparse.Namespace:
        """A namespace with every field the real `jobs submit` parser sets.

        `submit` reads the namespace directly, so a fixture missing one is a
        shape the real parser never returns: `owner` has a default,
        `app_id` is required, and
        `addCapabilityTokenArguments` adds the token fields. With no token
        file, a `fake`-mode submit sends the cluster's stored fixed token,
        which is what `setUp` wrote.
        """
        return argparse.Namespace(
            owner=owner,
            dag_file=dagFile,
            allow_loop=False,
            app_id=appId,
            capability_token_file=capabilityTokenFile,
            # `action="append"` with no default: None when the flag is absent.
            init_args_override=initArgsOverrides,
            service_identity_authority="fake",
            cluster_default_workload_identity=TEST_CLUSTER_DEFAULT_IDENTITY,
        )

    def _createDagFile(self, content: str = "{}") -> str:
        with tempfile.NamedTemporaryFile(
            "w", delete=False, encoding="utf-8", dir=self._configDir.name
        ) as dagFile:
            dagFile.write(content)
            return dagFile.name

    def _writeTokenFile(self, token: str) -> str:
        with tempfile.NamedTemporaryFile(
            "w", delete=False, encoding="ascii", dir=self._configDir.name
        ) as tokenFile:
            tokenFile.write(token)
            return tokenFile.name

    def _mint(self, *, submissionHash: str, userId: uuid.UUID | None = None) -> str:
        return mintJobCapabilityToken(
            signing_key=self._signingKey,
            user_id=userId if userId is not None else uuid.uuid4(),
            cluster_id=uuid.UUID(TEST_CLUSTER_ID),
            submission_hash=submissionHash,
            service_principals=[TEST_CLUSTER_DEFAULT_IDENTITY],
            now_unix=int(time.time()),
            issuer=TEST_CTS_ISSUER,
        ).token

    def _lumectl(self, *argv: str) -> tuple[int, dict]:
        stdout = io.StringIO()
        with redirect_stdout(stdout):
            exitCode = runCli(
                ["--output", "json", "--cluster-api-url", self.nowhere, "--cluster-id", TEST_CLUSTER_ID, *argv]
            )
        return exitCode, json.loads(stdout.getvalue().strip())

    # -------------------------------------------------------- the DAG

    def test_anUnreadableOrMalformedDagIsAValidationError(self) -> None:
        self._logCase("test_anUnreadableOrMalformedDagIsAValidationError")
        for dagFile in ("/tmp/does-not-exist-dag.json", self._createDagFile("{not-json")):
            with self.subTest(dagFile=dagFile):
                with self.assertRaises(LumeCliError) as raised:
                    prepareSubmission(self._submitArgs(dagFile=dagFile), self._runtimeConfig())
                self.assertEqual(raised.exception.code, "validation.error")

    def test_localValidationRefusesNoOperatorsAndMismatchedInstancePolicy(self) -> None:
        self._logCase("test_localValidationRefusesNoOperatorsAndMismatchedInstancePolicy")
        noOperators = self._createDagFile('{"name":"invalid","graphType":"ASYNC"}')
        mismatched = self._createDagFile(
            '{"name": "demo-flow", "graphType": "ASYNC", "operators": [{"name": "source", '
            '"imageUrl": "example.com/source:latest", '
            '"instancePolicy": {"numMinInstances": 1, "numMaxInstances": 2}}]}'
        )
        for dagFile in (noOperators, mismatched):
            with self.subTest(dagFile=dagFile):
                with self.assertRaises(LumeCliError) as raised:
                    prepareSubmission(self._submitArgs(dagFile=dagFile), self._runtimeConfig())
                self.assertEqual(raised.exception.code, "validation.error")
                self.assertIn("validationError", raised.exception.details)

    def test_aProfileClusterIdThatIsNotAUuidIsRefused(self) -> None:
        with self.assertRaises(LumeCliError) as raised:
            prepareSubmission(
                self._submitArgs(dagFile=self._createDagFile(_VALID_DAG_JSON)),
                self._runtimeConfig(clusterId="not-a-uuid"),
            )
        self.assertEqual(raised.exception.code, "validation.error")

    # ---------------------------------------------- what is settled

    def test_aFakeClusterSubmissionCarriesTheStoredTokenAndTheRequestFields(self) -> None:
        self._logCase("test_aFakeClusterSubmissionCarriesTheStoredTokenAndTheRequestFields")
        dagFile = self._createDagFile(_VALID_DAG_JSON)

        prepared = prepareSubmission(
            self._submitArgs(dagFile=dagFile, owner="developer", appId="orders"),
            self._runtimeConfig(),
        )

        self.assertEqual(prepared.capabilityToken, self.fixedToken)
        self.assertEqual(
            (prepared.owner, prepared.appId), ("developer", "orders")
        )
        # A job names no node pool (cluster shapes design §9).
        self.assertFalse(hasattr(prepared, "nodePool"))
        sent = dag_pb2.Dag()
        sent.ParseFromString(prepared.serializedDag)
        self.assertEqual([operator.name for operator in sent.operators], ["source"])
        self.assertFalse(sent.allow_loops)

    def test_aPreMintedTokenIsBoundToTheBytesThatAreSent(self) -> None:
        """The binding, checked the way the cluster checks it.

        A first preparation, with the cluster's own fixed token, learns the
        exact bytes this CLI sends; the token is minted over those bytes
        rather than over a second serialization of the same message,
        because `Operator.init_args` is a protobuf map and a second encoding is
        a second chance for the two to disagree. The token is verified with
        `verifyJobCapabilityToken` under the `kid` the Capability Token Service
        names its keys by -- the call the Security Controller's admitter makes
        -- and its hash compared with the one recomputed from the submission
        prepared with it.
        """
        self._logCase("test_aPreMintedTokenIsBoundToTheBytesThatAreSent")
        dagFile = self._createDagFile(_VALID_DAG_JSON)
        clusterId = uuid.UUID(TEST_CLUSTER_ID)
        first = prepareSubmission(
            self._submitArgs(dagFile=dagFile, owner="developer"),
            self._runtimeConfig(),
        )
        token = self._mint(
            submissionHash=jobSubmissionHashHex(serialized_dag=first.serializedDag),
            userId=ownerUserId(first.owner),
        )

        prepared = prepareSubmission(
            self._submitArgs(
                dagFile=dagFile,
                owner="developer",
                capabilityTokenFile=self._writeTokenFile(token),
            ),
            self._runtimeConfig(),
        )

        self.assertEqual(prepared.capabilityToken, token)
        verified = verifyJobCapabilityToken(
            prepared.capabilityToken,
            verification_keys={
                readJobCapabilityKeyReference(prepared.capabilityToken): (
                    self._signingKey.public_key()
                )
            },
            nowUnix=int(time.time()),
            config=CapabilityTokenVerifierConfig(
                expected_cluster_id=clusterId,
                issuer=TEST_CTS_ISSUER,
            ),
        )
        self.assertEqual(
            verified.submission_hash,
            jobSubmissionHashHex(serialized_dag=prepared.serializedDag),
        )
        self.assertEqual(verified.user_id, ownerUserId(prepared.owner))
        self.assertEqual(verified.cluster_id, clusterId)

    def test_aPreparedSubmissionsReprCarriesNoCapabilityToken(self) -> None:
        """The token is a bearer credential: rendering the submission omits it."""
        self._logCase("test_aPreparedSubmissionsReprCarriesNoCapabilityToken")
        dagFile = self._createDagFile(_VALID_DAG_JSON)
        first = prepareSubmission(
            self._submitArgs(dagFile=dagFile, owner="developer"), self._runtimeConfig()
        )
        token = self._mint(
            submissionHash=jobSubmissionHashHex(serialized_dag=first.serializedDag),
            userId=ownerUserId(first.owner),
        )

        prepared = prepareSubmission(
            self._submitArgs(
                dagFile=dagFile, owner="developer", capabilityTokenFile=self._writeTokenFile(token)
            ),
            self._runtimeConfig(),
        )

        self.assertEqual(prepared.capabilityToken, token)
        self.assertNotIn(token, repr(prepared))
        self.assertNotIn("capabilityToken", repr(prepared))
        self.assertIn("owner='developer'", repr(prepared))

    def test_aPreMintedTokenIsAcceptedAgainstALumesofCluster(self) -> None:
        self._logCase("test_aPreMintedTokenIsAcceptedAgainstALumesofCluster")
        dagFile = self._createDagFile(_VALID_DAG_JSON)
        dag = _readDagFromFile(dagFile)
        dag.allow_loops = False
        userId = uuid.uuid4()
        token = self._mint(
            submissionHash=jobSubmissionHashHex(serialized_dag=dag.SerializeToString()), userId=userId
        )

        # A token file needs the owner it was minted for (`--owner`).
        prepared = prepareSubmission(
            self._submitArgs(
                dagFile=dagFile, owner=f"user:{userId}", capabilityTokenFile=self._writeTokenFile(token)
            ),
            self._runtimeConfig(serviceIdentityAuthority="lumesof"),
        )

        self.assertEqual(prepared.capabilityToken, token)

    # ----------------------------------------- init-args overrides

    def test_initArgsOverridesParseIntoOperatorKeyValue(self) -> None:
        self._logCase("test_initArgsOverridesParseIntoOperatorKeyValue")
        self.assertEqual(parseInitArgsOverrides(None), {})
        self.assertEqual(parseInitArgsOverrides([]), {})
        self.assertEqual(
            parseInitArgsOverrides(
                ["source.mode=fast", "source.limit=10", "sink.path=", "a.b.c=x=y"]
            ),
            {
                "source": {"mode": "fast", "limit": "10"},
                "sink": {"path": ""},
                # The first `.` and the first `=` split.
                "a": {"b.c": "x=y"},
            },
        )

    def test_aMalformedOrRepeatedInitArgsOverrideIsRefusedNamingIt(self) -> None:
        self._logCase("test_aMalformedOrRepeatedInitArgsOverrideIsRefusedNamingIt")
        cases = {
            "no equals": (["x"], "x"),
            "no operator or key": (["=x"], "=x"),
            "no dot": (["opkey=v"], "opkey=v"),
            "empty operator": ([".k=v"], ".k=v"),
            "empty key": (["op.=v"], "op.=v"),
            "repeated key": (["op.k=1", "op.k=2"], "op.k=2"),
        }
        for name, (values, bad) in cases.items():
            with self.subTest(name):
                with self.assertRaises(LumeCliError) as raised:
                    parseInitArgsOverrides(values)
                self.assertEqual(raised.exception.code, "validation.error")
                self.assertIn(repr(bad), raised.exception.message)
                self.assertEqual(
                    raised.exception.details, {"flag": "--init-args-override", "value": bad}
                )

    def test_aMalformedInitArgsOverrideNeverLeavesTheMachine(self) -> None:
        """Through the real command line: refused with exit 10, not a dependency error
        from the socket nothing listens on."""
        self._logCase("test_aMalformedInitArgsOverrideNeverLeavesTheMachine")
        exitCode, payload = self._lumectl(
            "jobs",
            "submit",
            "--app-id",
            "submit-test-app",
            "--dag-file",
            self._createDagFile(_VALID_DAG_JSON),
            "--init-args-override",
            "source.mode=fast",
            "--init-args-override",
            "source.mode=slow",
        )
        self.assertEqual(exitCode, int(ExitCode.validationError), payload)
        self.assertIn("source.mode", payload["error"]["message"])

    def test_aPreMintedTokenIsBoundToTheInitArgsOverridesThatAreSent(self) -> None:
        """A token file minted over the DAG and the overrides is accepted with them,
        and refused without them: the overrides are part of what it is bound to."""
        self._logCase("test_aPreMintedTokenIsBoundToTheInitArgsOverridesThatAreSent")
        dagFile = self._createDagFile(_VALID_DAG_JSON)
        flags = ["source.mode=fast", "source.limit=10"]
        first = prepareSubmission(
            self._submitArgs(dagFile=dagFile, owner="developer", initArgsOverrides=flags),
            self._runtimeConfig(),
        )
        self.assertEqual(
            first.operatorInitArgsOverrides, {"source": {"mode": "fast", "limit": "10"}}
        )
        token = self._mint(
            submissionHash=jobSubmissionHashHex(
                serialized_dag=first.serializedDag,
                operator_init_args_overrides={"source": {"mode": "fast", "limit": "10"}},
            ),
            userId=ownerUserId(first.owner),
        )
        tokenFile = self._writeTokenFile(token)

        prepared = prepareSubmission(
            self._submitArgs(
                dagFile=dagFile,
                owner="developer",
                capabilityTokenFile=tokenFile,
                initArgsOverrides=flags,
            ),
            self._runtimeConfig(),
        )
        self.assertEqual(prepared.capabilityToken, token)
        self.assertEqual(prepared.operatorInitArgsOverrides, first.operatorInitArgsOverrides)

        with self.assertRaises(LumeCliError) as raised:
            prepareSubmission(
                self._submitArgs(dagFile=dagFile, owner="developer", capabilityTokenFile=tokenFile),
                self._runtimeConfig(),
            )
        self.assertEqual(raised.exception.code, "validation.error")
        self.assertIn("minted for a different submission", raised.exception.message)

    # ----------------------------------------- refused before a request

    def test_aLumesofClusterWithoutATokenFileAndNotSignedInIsToldToSignIn(self) -> None:
        """Without a token file lumectl mints, which needs the signed-in user.

        This config directory holds no account, so the mint stops at the user
        token, before any request, naming `lumectl auth login`.
        """
        self._logCase("test_aLumesofClusterWithoutATokenFileAndNotSignedInIsToldToSignIn")
        with self.assertRaises(LumeCliError) as raised:
            prepareSubmission(
                self._submitArgs(dagFile=self._createDagFile(_VALID_DAG_JSON)),
                self._runtimeConfig(serviceIdentityAuthority="lumesof"),
            )
        self.assertEqual(raised.exception.code, ErrorType.precondition.code)
        self.assertIn("Not signed in", raised.exception.message)
        self.assertIn("lumectl auth login", raised.exception.message)

    def test_aTokenMintedForAnotherSubmissionNeverLeavesTheMachine(self) -> None:
        """Refused locally, through the real command line, before any request.

        `--cluster-api-url` names a socket nothing listens on: had the CLI sent
        anything, the answer would be a dependency error, not this one.
        """
        self._logCase("test_aTokenMintedForAnotherSubmissionNeverLeavesTheMachine")
        userId = uuid.uuid4()
        foreign = self._mint(
            submissionHash=jobSubmissionHashHex(serialized_dag=b"a completely different graph"), userId=userId
        )

        exitCode, payload = self._lumectl(
            "jobs",
            "submit",
            "--app-id",
            "submit-test-app",
            "--dag-file",
            self._createDagFile(_VALID_DAG_JSON),
            # The owner the token was minted for, so the refusal is the token's.
            "--owner",
            f"user:{userId}",
            "--capability-token-file",
            self._writeTokenFile(foreign),
            f"--cluster-default-workload-identity={TEST_CLUSTER_DEFAULT_IDENTITY}",
        )

        self.assertEqual(exitCode, int(ExitCode.validationError), payload)
        self.assertIn("minted for a different submission", payload["error"]["message"])

    def test_aSubmitNamingNoClusterIsRefusedNamingClusterAndClusterId(self) -> None:
        """No default cluster: with neither `--cluster` nor `--cluster-id`, and no
        token file, there is no fixed token to read and nothing is sent."""
        stdout = io.StringIO()
        with redirect_stdout(stdout):
            exitCode = runCli(
                [
                    "--output", "json", "--cluster-api-url", self.nowhere,
                    "jobs", "submit", "--app-id", "submit-test-app",
                    "--dag-file", self._createDagFile(_VALID_DAG_JSON),
                ]
            )
        payload = json.loads(stdout.getvalue().strip())

        self.assertEqual(exitCode, int(ExitCode.validationError), payload)
        self.assertIn("--cluster <name|uuid>", payload["error"]["message"])
        self.assertIn("--cluster-id", payload["error"]["message"])

    def test_anInvalidDagNeverLeavesTheMachine(self) -> None:
        exitCode, payload = self._lumectl(
            "jobs",
            "submit",
            "--app-id",
            "submit-test-app",
            "--dag-file",
            self._createDagFile('{"name":"invalid"}'),
        )
        self.assertEqual(exitCode, int(ExitCode.validationError), payload)

    def test_theParserFeedsPrepareSubmissionTheNamespaceItExpects(self) -> None:
        """The hand-built namespace above is the shape the real parser returns."""
        dagFile = self._createDagFile(_VALID_DAG_JSON)
        args = buildParser().parse_args(
            [
                "--cluster-api-url",
                self.nowhere,
                "--cluster-id",
                TEST_CLUSTER_ID,
                "jobs",
                "submit",
                "--app-id",
                "submit-test-app",
                "--dag-file",
                dagFile,
            ]
        )
        self.assertTrue(
            set(vars(self._submitArgs(dagFile=dagFile))) <= set(vars(args)),
            sorted(set(vars(self._submitArgs(dagFile=dagFile))) - set(vars(args))),
        )
        prepared = prepareSubmission(args, resolveRuntimeConfig(args))
        self.assertEqual(prepared.capabilityToken, self.fixedToken)
        self.assertEqual(prepared.appId, "submit-test-app")


if __name__ == "__main__":
    runTests()
