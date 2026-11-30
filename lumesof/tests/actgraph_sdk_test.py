import asyncio
import json
import logging
import os
import shutil
import subprocess
import tempfile
import time
import unittest
import unittest.mock
import sys

import httpx

from lumecode.base.python.blob.checkpoint_blob_store import (
    BlobRef,
    CheckpointBlobStore,
    InMemoryCheckpointBlobStore,
)
from lumecode.base.python.gcp.gcs_checkpoint_blob_store import GcsCheckpointBlobStore
from lumecode.base.python.net.target_parser import NetTarget
from lumecode.actgraph.runtime.v1.config_query_server.config_query_server_client import (
    ConfigQueryClientError,
    async_getRequiredStringConfigValue,
)
from lumecode.actgraph.runtime.v1.flow_server import dag_pb2
from lumecode.actgraph.runtime.v1.flow_server import flow_server_pb2
from lumecode.actgraph.runtime.v1.flow_server.flow_server_client import FlowServerClientRpcError
from lumecode.actgraph.runtime.v1.graph.graph import Graph
from lumecode.actgraph.runtime.v1.identity.credentials import (
    Credentials,
    CredentialsRejected,
    CredentialsUnavailable,
)
from lumecode.actgraph.runtime.v1.graph.graph import graph_type
from lumecode.actgraph.runtime.v1.graph.graph import materialize
from lumecode.actgraph.runtime.v1.operator.operator_image_descriptor import (
    OperatorImageDescriptor,
    OperatorPortDescriptor,
)
from lumecode.actgraph.runtime.v1.opnet import opnet_types_pb2
from lumecode.actgraph.runtime.v1.operator import operator_pb2
from lumecode.actgraph.runtime.v1.operator.operator import Operator, OperatorPorts, operator_ports
from lumecode.actgraph.runtime.v1.operator import kv_store as kv_store_api
from lumecode.actgraph.runtime.v1.operator import promise as promise_api

import lumesof.actgraph as actgraph
import lumesof.pylib as pylib
import lumesof._actgraph_sdk as _actgraph_sdk_module
from lumesof._actgraph_sdk import AsyncJobClient
from lumesof._actgraph_sdk import CancelResult
from lumesof._actgraph_sdk import Client
from lumesof._actgraph_sdk import ClusterApiError
from lumesof._actgraph_sdk import InjectResult
from lumesof._actgraph_sdk import DeleteResult
from lumesof._actgraph_sdk import Job
from lumesof._actgraph_sdk import JobClientTypeError
from lumesof._actgraph_sdk import JobInfo
from lumesof._actgraph_sdk import JobResolutionError
from lumesof._actgraph_sdk import JobStatus
from lumesof._actgraph_sdk import JobTypeMismatchError
from lumesof._actgraph_sdk import SyncCallOutcomeUnknownError
from lumesof._actgraph_sdk import SyncJobClient
from lumesof._actgraph_sdk import Test as sdkTestNamespace
from lumesof._actgraph_sdk import test as sdkTest


class ActGraphPublicSurfaceTest(unittest.TestCase):
    def test_actgraphAllExportsExpectedNames(self) -> None:
        expectedNames = {
            "AsyncJobClient",
            "CancelResult",
            "Client",
            "ClusterApiError",
            "ConfigQueryClientError",
            "Credentials",
            "CredentialsRejected",
            "CredentialsUnavailable",
            "DeleteResult",
            "Future",
            "Promise",
            "PromiseBlobRef",
            "PromiseCallResult",
            "PromiseError",
            "PromiseErrorKind",
            "PromiseFailedError",
            "PromiseQuotaError",
            "StalePromiseError",
            "CallDeadlockError",
            "KvConflictError",
            "KvEntry",
            "KvKeyAbsentError",
            "KvKeyExistsError",
            "KvPage",
            "KvRequestError",
            "KvStore",
            "KvVersionMismatchError",
            "Graph",
            "GraphNotCompiledError",
            "ImageOptions",
            "InjectResult",
            "Job",
            "JobArtifactRef",
            "JobClientTypeError",
            "JobInfo",
            "JobResolutionError",
            "JobStatus",
            "JobTypeMismatchError",
            "Operator",
            "OperatorImageDescriptor",
            "OperatorPortDescriptor",
            "OperatorPorts",
            "Proto",
            "RegistryTarget",
            "SdkVersionError",
            "SyncCallOutcomeUnknownError",
            "SyncJobClient",
            "operator_ports",
            "googleCredentials",
            "graph_type",
            "materialize",
            "Test",
            "async_getRequiredStringConfigValue",
            "buildOperatorImage",
            "compileGraph",
            "dag_pb2",
            "loreImage",
            "loreTarget",
            "flow_server_pb2",
            "opnet_types_pb2",
            "operator_pb2",
            "test",
        }
        self.assertEqual(set(actgraph.__all__), expectedNames)
        self.assertEqual(len(actgraph.__all__), len(expectedNames))
        for name in expectedNames:
            self.assertTrue(hasattr(actgraph, name), f"Missing exported name: {name}")

    def test_operatorPortsImportsFromActgraph(self) -> None:
        from lumesof.actgraph import OperatorPorts as publicOperatorPorts

        self.assertIs(publicOperatorPorts, OperatorPorts)
        self.assertTrue(callable(actgraph.Operator.operatorPorts))

    def test_importingTheSdkNeedsNeitherUvNorHttpx(self) -> None:
        # Bazel apps import the SDK with locks that hold neither `uv` nor
        # `httpx`. The child refuses both the way a missing package does, then
        # imports the SDK.
        script = """
import sys


class _RefuseUvAndHttpx:
    def find_spec(self, name, path=None, target=None):
        top = name.partition(".")[0]
        if top in ("uv", "httpx"):
            raise ModuleNotFoundError(f"No module named '{top}'", name=top)
        return None


sys.meta_path.insert(0, _RefuseUvAndHttpx())
import lumesof.actgraph
print(lumesof.actgraph.compileGraph.__name__, lumesof.actgraph.RegistryTarget.__name__)
"""
        env = dict(os.environ)
        env["PYTHONPATH"] = os.pathsep.join(sys.path)
        completed = subprocess.run(
            [sys.executable, "-c", script],
            capture_output=True,
            text=True,
            env=env,
            check=False,
        )
        self.assertEqual(completed.returncode, 0, msg=completed.stderr)
        self.assertEqual(completed.stdout.strip(), "compileGraph RegistryTarget")

    def test_importingTheSdkLoadsNoGoogleAuth(self) -> None:
        # Operator images import `lumesof.actgraph` with locks that hold no
        # google-auth; `googleCredentials` loads it on its first call only.
        script = (
            "import sys\n"
            "import lumesof.actgraph\n"
            "lumesof.actgraph.googleCredentials\n"
            "names = [name for name in sys.modules if name == 'google.auth' or name.startswith('google.auth.')\n"
            "         or name == 'lumecode.actgraph.runtime.v1.identity.connection_credentials']\n"
            "print(sorted(names))\n"
        )
        completed = subprocess.run(
            [sys.executable, "-c", script],
            capture_output=True,
            text=True,
            env=dict(os.environ, PYTHONPATH=os.pathsep.join(sys.path)),
            check=False,
        )
        self.assertEqual(completed.returncode, 0, msg=completed.stderr)
        self.assertEqual(completed.stdout.strip(), "[]")

    def test_googleCredentialsCallsTheImplementation(self) -> None:
        # The implementation's own argument check answers through the
        # exported name.
        with self.assertRaisesRegex(ValueError, "connectionId must be a non-empty string"):
            actgraph.googleCredentials("  ")

    def test_promiseApiNamesImportFromActgraph(self) -> None:
        from lumesof.actgraph import (  # noqa: F401 - the import is the check
            CallDeadlockError,
            Future,
            Promise,
            PromiseBlobRef,
            PromiseCallResult,
            PromiseError,
            PromiseErrorKind,
            PromiseFailedError,
            PromiseQuotaError,
            StalePromiseError,
        )

        self.assertIs(actgraph.Future, promise_api.Future)
        self.assertIs(actgraph.Promise, promise_api.Promise)
        self.assertIs(actgraph.PromiseBlobRef, promise_api.PromiseBlobRef)
        self.assertIs(actgraph.PromiseCallResult, promise_api.PromiseCallResult)
        self.assertIs(actgraph.PromiseError, promise_api.PromiseError)
        self.assertIs(actgraph.PromiseFailedError, promise_api.PromiseFailedError)
        self.assertIs(actgraph.PromiseQuotaError, promise_api.PromiseQuotaError)
        self.assertIs(actgraph.StalePromiseError, promise_api.StalePromiseError)
        self.assertTrue(issubclass(actgraph.PromiseQuotaError, actgraph.PromiseError))
        self.assertTrue(issubclass(actgraph.StalePromiseError, actgraph.PromiseError))
        self.assertIs(actgraph.CallDeadlockError, promise_api.CallDeadlockError)
        self.assertIs(actgraph.PromiseErrorKind, promise_api.PromiseErrorKind)
        self.assertTrue(issubclass(actgraph.CallDeadlockError, actgraph.PromiseFailedError))
        self.assertEqual(
            [kind.name for kind in actgraph.PromiseErrorKind],
            ["APPLICATION", "DROPPED", "CANCELLED", "DEADLOCK"],
        )
        self.assertTrue(callable(actgraph.Operator.task))

    def test_kvStoreNamesImportFromActgraph(self) -> None:
        from lumesof.actgraph import (
            KvConflictError,
            KvEntry,
            KvKeyAbsentError,
            KvKeyExistsError,
            KvPage,
            KvRequestError,
            KvStore,
            KvVersionMismatchError,
        )

        # The same classes the Operator hands out and raises (dataflow model section 6.1).
        for name, publicClass in (
            ("KvConflictError", KvConflictError),
            ("KvEntry", KvEntry),
            ("KvKeyAbsentError", KvKeyAbsentError),
            ("KvKeyExistsError", KvKeyExistsError),
            ("KvPage", KvPage),
            ("KvRequestError", KvRequestError),
            ("KvStore", KvStore),
            ("KvVersionMismatchError", KvVersionMismatchError),
        ):
            self.assertIs(publicClass, getattr(kv_store_api, name), name)

        @actgraph.operator_ports({"ingress": [], "egress": [], "kv": ["threads"]})
        class _KvUser(actgraph.Operator):
            pass

        self.assertIsInstance(_KvUser().kv("threads"), KvStore)
        self.assertIs(type(_KvUser().kv("threads")), KvStore)
        for conflict in (KvKeyExistsError, KvKeyAbsentError, KvVersionMismatchError):
            self.assertTrue(issubclass(conflict, KvConflictError))
        self.assertFalse(issubclass(KvRequestError, KvConflictError))

    def test_expansionAndThreadApisAreGone(self) -> None:
        # Promise expansion and thread heads were removed (ActGraph dataflow
        # model section 4): nothing of either may stay on the public surface.
        for name in (
            "ManifestEntry",
            "ThreadActivation",
            "ThreadCheckpointRef",
            "ThreadError",
            "ThreadHeadView",
            "ThreadPendingTask",
            "ThreadRejection",
            "ThreadResult",
            "ThreadStatus",
            "ThreadWrite",
        ):
            self.assertFalse(hasattr(actgraph, name), msg=name)
            self.assertNotIn(name, actgraph.__all__)
        for name in (
            "driver",
            "async_expandPromise",
            "async_beginThread",
            "async_recordThreadWrites",
            "async_commitThread",
            "async_resumeThread",
            "async_deleteThread",
            "async_readThread",
            "currentThreadActivation",
            "THREAD_DRIVER_PORT",
        ):
            self.assertFalse(hasattr(actgraph.Operator, name), msg=name)
        self.assertFalse(hasattr(promise_api.Promise(rootId="r", index=0, epoch=0), "siblings"))

    def test_syncCallOutcomeUnknownErrorIsExportedAndDistinct(self) -> None:
        # The public surface must let a caller tell "the call did not happen"
        # apart from "the call may have happened", so this cannot collapse into
        # TimeoutError or a generic transport error.
        self.assertTrue(issubclass(actgraph.SyncCallOutcomeUnknownError, Exception))
        self.assertFalse(issubclass(actgraph.SyncCallOutcomeUnknownError, TimeoutError))
        # A gateway refusal like any other, so it carries the envelope.
        self.assertTrue(issubclass(actgraph.SyncCallOutcomeUnknownError, ClusterApiError))
        self.assertIs(
            actgraph.SyncCallOutcomeUnknownError, SyncCallOutcomeUnknownError
        )

    def test_actgraphAllExportsExpectedBindings(self) -> None:
        self.assertIs(actgraph.AsyncJobClient, AsyncJobClient)
        self.assertIs(actgraph.CancelResult, CancelResult)
        self.assertIs(actgraph.Client, Client)
        self.assertIs(actgraph.ClusterApiError, ClusterApiError)
        self.assertIs(actgraph.InjectResult, InjectResult)
        self.assertIs(actgraph.DeleteResult, DeleteResult)
        self.assertIs(actgraph.JobInfo, JobInfo)
        self.assertIs(actgraph.JobStatus, JobStatus)
        self.assertIs(actgraph.ConfigQueryClientError, ConfigQueryClientError)
        self.assertIs(actgraph.Credentials, Credentials)
        self.assertIs(actgraph.CredentialsRejected, CredentialsRejected)
        self.assertIs(actgraph.CredentialsUnavailable, CredentialsUnavailable)
        self.assertIs(actgraph.Graph, Graph)
        self.assertIs(actgraph.Job, Job)
        self.assertIs(actgraph.JobClientTypeError, JobClientTypeError)
        self.assertIs(actgraph.JobResolutionError, JobResolutionError)
        self.assertIs(actgraph.JobTypeMismatchError, JobTypeMismatchError)
        self.assertIs(actgraph.Operator, Operator)
        self.assertIs(actgraph.OperatorImageDescriptor, OperatorImageDescriptor)
        self.assertIs(actgraph.OperatorPortDescriptor, OperatorPortDescriptor)
        self.assertIs(actgraph.operator_ports, operator_ports)
        self.assertIs(actgraph.graph_type, graph_type)
        self.assertIs(actgraph.materialize, materialize)
        self.assertIs(actgraph.SyncJobClient, SyncJobClient)
        self.assertIs(
            actgraph.async_getRequiredStringConfigValue,
            async_getRequiredStringConfigValue,
        )
        self.assertIs(actgraph.dag_pb2, dag_pb2)
        self.assertIs(actgraph.flow_server_pb2, flow_server_pb2)
        self.assertIs(actgraph.opnet_types_pb2, opnet_types_pb2)
        self.assertIs(actgraph.operator_pb2, operator_pb2)
        self.assertIs(actgraph.Test, sdkTestNamespace)
        self.assertIs(actgraph.test, sdkTest)

    def test_protoNamespaceIsExported(self) -> None:
        self.assertIn("Proto", actgraph.__all__)

    def test_protoNamespaceExposesFlowServerModule(self) -> None:
        self.assertIs(actgraph.Proto.flow_server, flow_server_pb2)
        request = actgraph.Proto.flow_server.SubmitJobRequest(owner="owner")
        self.assertEqual(request.owner, "owner")

    def test_protoNamespaceExposesDagModule(self) -> None:
        self.assertIs(actgraph.Proto.dag, dag_pb2)
        dag = actgraph.Proto.dag.Dag(name="demo")
        self.assertEqual(dag.name, "demo")

    def test_protoNamespaceExposesOpNetModule(self) -> None:
        self.assertIs(actgraph.Proto.opnet_types, opnet_types_pb2)
        message = actgraph.Proto.opnet_types.OpNetMessage()
        self.assertIsInstance(message, opnet_types_pb2.OpNetMessage)

    def test_protoNamespaceExposesOperatorModule(self) -> None:
        self.assertIs(actgraph.Proto.operator, operator_pb2)
        deliver = actgraph.Proto.operator.DeliverRequest(port="p", message_id="m")
        self.assertEqual(deliver.port, "p")

    def test_operatorImageDescriptorCanBeConstructed(self) -> None:
        descriptor = actgraph.OperatorImageDescriptor(
            imageUrl="gcr.io/lumesof/operator@sha256:0123456789abcdef",
            ports=(
                actgraph.OperatorPortDescriptor(
                    name="chunk",
                    direction="ingress",
                    serializationFormat="PROTO",
                    typeUrl="type.googleapis.com/lumesof.ChunkRequest",
                ),
            ),
        )
        self.assertEqual(
            descriptor.imageUrl,
            "gcr.io/lumesof/operator@sha256:0123456789abcdef",
        )
        self.assertEqual(len(descriptor.ports), 1)

    def test_graphCreateOperatorFromImageDescriptorAcceptsInitArgs(self) -> None:
        @actgraph.graph_type("sync")
        class _G(actgraph.Graph):
            @actgraph.materialize
            def build(self): return self.createDag()

        descriptor = actgraph.OperatorImageDescriptor(
            imageUrl="gcr.io/lumesof/sorter@sha256:abc",
            ports=(
                actgraph.OperatorPortDescriptor(
                    name="in",
                    direction="ingress",
                    serializationFormat="PROTO",
                    typeUrl="type://example",
                ),
            ),
        )
        g = _G()
        op = g.createOperatorFromImageDescriptor(
            name="sorter",
            descriptor=descriptor,
            init_args={"threshold": "5", "mode": "strict"},
        )
        self.assertEqual(op.name, "sorter")

    def test_graphInitArgsRoundTripsViaCreateDag(self) -> None:
        @actgraph.graph_type("sync")
        class _G(actgraph.Graph):
            @actgraph.materialize
            def build(self): return self.createDag()

        entrypoint_descriptor = actgraph.OperatorImageDescriptor(
            imageUrl="gcr.io/lumesof/entrypoint@sha256:aaa",
            ports=(
                actgraph.OperatorPortDescriptor(
                    name="in",
                    direction="ingress",
                    serializationFormat="PROTO",
                    typeUrl="type://example",
                ),
                actgraph.OperatorPortDescriptor(
                    name="out",
                    direction="egress",
                    serializationFormat="PROTO",
                    typeUrl="type://example",
                ),
            ),
        )
        sorter_descriptor = actgraph.OperatorImageDescriptor(
            imageUrl="gcr.io/lumesof/sorter@sha256:abc",
            ports=(
                actgraph.OperatorPortDescriptor(
                    name="in",
                    direction="ingress",
                    serializationFormat="PROTO",
                    typeUrl="type://example",
                ),
            ),
        )
        g = _G()
        g.createOperatorFromImageDescriptor(name="entrypoint", descriptor=entrypoint_descriptor)
        g.createOperatorFromImageDescriptor(
            name="sorter", descriptor=sorter_descriptor, init_args={"threshold": "5"}
        )
        g.setIngress(to={"operator_name": "entrypoint", "port_name": "in"})
        g.connect(
            from_={"operator_name": "entrypoint", "port_name": "out"},
            to={"operator_name": "sorter", "port_name": "in"},
        )
        dag = g.createDag()
        sorter_op = next(op for op in dag.operators if op.name == "sorter")
        self.assertEqual(dict(sorter_op.init_args), {"threshold": "5"})
        entrypoint_op = next(op for op in dag.operators if op.name == "entrypoint")
        self.assertEqual(dict(entrypoint_op.init_args), {})

    def test_graphCreateOperatorFromImageDescriptorRejectsReservedInitArgKey(self) -> None:
        @actgraph.graph_type("sync")
        class _G(actgraph.Graph):
            @actgraph.materialize
            def build(self): return self.createDag()

        descriptor = actgraph.OperatorImageDescriptor(
            imageUrl="gcr.io/lumesof/sorter@sha256:abc",
            ports=(
                actgraph.OperatorPortDescriptor(
                    name="in",
                    direction="ingress",
                    serializationFormat="PROTO",
                    typeUrl="type://example",
                ),
            ),
        )
        g = _G()
        with self.assertRaises(ValueError) as ctx:
            g.createOperatorFromImageDescriptor(
                name="sorter",
                descriptor=descriptor,
                init_args={"sidecar-uri": "unix:///tmp/evil.sock"},
            )
        self.assertIn("reserved", str(ctx.exception))

    def test_graphCreateOperatorFromImageDescriptorRejectsNonStringInitArgValue(self) -> None:
        @actgraph.graph_type("sync")
        class _G(actgraph.Graph):
            @actgraph.materialize
            def build(self): return self.createDag()

        descriptor = actgraph.OperatorImageDescriptor(
            imageUrl="gcr.io/lumesof/sorter@sha256:abc",
            ports=(
                actgraph.OperatorPortDescriptor(
                    name="in",
                    direction="ingress",
                    serializationFormat="PROTO",
                    typeUrl="type://example",
                ),
            ),
        )
        g = _G()
        with self.assertRaises(ValueError) as ctx:
            g.createOperatorFromImageDescriptor(
                name="sorter",
                descriptor=descriptor,
                init_args={"threshold": 5},
            )
        message = str(ctx.exception)
        self.assertIn("sorter", message)
        self.assertIn("threshold", message)


class ActGraphTestNamespaceSurfaceTest(unittest.TestCase):
    """What `lumesof.actgraph.test` does and does not resolve.

    `_TestNamespace.__getattr__` imports lazily, so an attribute that is still
    listed but whose module is gone fails at *use* with `ModuleNotFoundError`
    rather than `AttributeError` -- a distinction a user hits in their own
    process, long after this build was green. These assert the resolution
    itself, by touching the attribute.
    """

    def test_standaloneOperatorSidecarIsNoLongerExported(self) -> None:
        # The packaged sidecar binary's entry point. Removed with the binary
        # and the app image; the sidecar the driver runs is hosted in the
        # caller's own process and needs no module handed to it.
        #
        # `AttributeError` specifically: it is the answer a caller can branch
        # on, and it is the one `__getattr__` gives for a name it does not
        # know. `ModuleNotFoundError` here would mean the name is still listed
        # and merely broken.
        with self.assertRaises(AttributeError):
            _ = actgraph.test.standalone_operator_sidecar
        with self.assertRaises(AttributeError):
            _ = actgraph.Test.standalone_operator_sidecar
        self.assertFalse(hasattr(actgraph.test, "standalone_operator_sidecar"))

    def test_theTestNamespaceStillResolvesTheDriverSurface(self) -> None:
        # The other half of the claim above: the removal is scoped to the one
        # name. Each of these is fetched, not merely spelled, so a lazy import
        # that no longer resolves fails here.
        from lumecode.actgraph.runtime.v1.test_utils.standalone_operator_test_driver import (
            EgressVerifier,
            IngressGenerator,
            StandaloneOperatorTestDriver,
        )
        from lumecode.actgraph.runtime.v1.test_utils.file_backed_opnet_proxy import (
            FileBackedOpNetProxy,
        )

        self.assertIs(actgraph.test.StandaloneOperatorTestDriver, StandaloneOperatorTestDriver)
        self.assertIs(actgraph.test.IngressGenerator, IngressGenerator)
        self.assertIs(actgraph.test.EgressVerifier, EgressVerifier)
        self.assertIs(actgraph.test.FileBackedOpNetProxy, FileBackedOpNetProxy)

    def test_anUnknownTestAttributeRaisesAttributeError(self) -> None:
        # Pins the namespace's default answer, so the assertion above is known
        # to be testing the removal and not a namespace that raises for
        # everything.
        with self.assertRaises(AttributeError):
            _ = actgraph.test.thisNameWasNeverExported

    def test_testDriverNamesExplainBazelFromTheWheel(self) -> None:
        # The wheel has no `python` package. Under Bazel `python/` comes from
        # path entries that hold a `python` directory (`rules_python+` for
        # `python/runfiles`, and the `protobuf+` root), so a child without
        # those entries imports the SDK the way a wheel install does.
        script = """
import importlib.util
import sys
if importlib.util.find_spec("python") is not None:
    print("setup error: the python package is still importable")
    sys.exit(0)
import lumesof.actgraph as actgraph
try:
    value = getattr(actgraph.Test, sys.argv[1])
except ImportError as exc:
    print(f"{type(exc).__name__}: {exc}")
else:
    print(f"resolved {value.__name__}")
"""
        env = dict(os.environ)
        env["PYTHONPATH"] = os.pathsep.join(
            entry for entry in sys.path if not os.path.isdir(os.path.join(entry, "python"))
        )

        def runWithoutRunfiles(name: str) -> str:
            # `-S`: with rules_python's script bootstrap the venv's
            # site-packages holds a `.pth` that puts every runfiles repository
            # root back on `sys.path`; the filtered PYTHONPATH alone must decide.
            completed = subprocess.run(
                [sys.executable, "-S", "-c", script, name],
                capture_output=True,
                text=True,
                env=env,
                check=False,
            )
            self.assertEqual(completed.returncode, 0, msg=completed.stderr)
            return completed.stdout.strip()

        driverOutput = runWithoutRunfiles("StandaloneGraphTestDriver")
        self.assertTrue(driverOutput.startswith("ImportError: "), msg=driverOutput)
        self.assertIn("Bazel", driverOutput)
        self.assertIn("lumesof.actgraph.Test.StandaloneGraphTestDriver", driverOutput)

        # A name that does not need runfiles still resolves without them.
        proxyOutput = runWithoutRunfiles("FileBackedOpNetProxy")
        self.assertEqual(proxyOutput, "resolved FileBackedOpNetProxy")


class PylibPublicSurfaceTest(unittest.TestCase):
    def test_pylibAllExportsExpectedNames(self) -> None:
        expectedNames = {"Net", "Blob"}
        self.assertEqual(set(pylib.__all__), expectedNames)
        self.assertEqual(len(pylib.__all__), len(expectedNames))
        for name in expectedNames:
            self.assertTrue(hasattr(pylib, name), f"Missing exported name: {name}")

    def test_pylibNetNamespaceExposesNetTarget(self) -> None:
        self.assertTrue(hasattr(pylib.Net, "NetTarget"))
        self.assertIs(pylib.Net.NetTarget, NetTarget)

    def test_pylibBlobNamespaceExposesExactlyTheCheckpointBlobStoreNames(self) -> None:
        # GcsCheckpointBlobStore is resolved by __getattr__, not stored on the class.
        publicNames = {name for name in vars(type(pylib.Blob)) if not name.startswith("_")}
        publicNames.add("GcsCheckpointBlobStore")
        self.assertEqual(
            publicNames,
            {
                "BlobRef",
                "CheckpointBlobStore",
                "InMemoryCheckpointBlobStore",
                "GcsCheckpointBlobStore",
            },
        )
        with self.assertRaises(AttributeError):
            pylib.Blob.NotABlobName
        self.assertIs(pylib.Blob.BlobRef, BlobRef)
        self.assertIs(pylib.Blob.CheckpointBlobStore, CheckpointBlobStore)
        self.assertIs(pylib.Blob.InMemoryCheckpointBlobStore, InMemoryCheckpointBlobStore)
        self.assertIs(pylib.Blob.GcsCheckpointBlobStore, GcsCheckpointBlobStore)

    def test_pylibImportDoesNotLoadGcsBlobStore(self) -> None:
        script = (
            "import sys\n"
            "from lumesof.pylib import Net\n"
            "Net.NetTarget\n"
            "names = ('lumecode.base.python.gcp.gcs_checkpoint_blob_store',\n"
            "         'google.cloud.storage', 'google.api_core')\n"
            "print(sorted(name for name in names if name in sys.modules))\n"
        )
        completed = subprocess.run(
            [sys.executable, "-c", script],
            capture_output=True,
            text=True,
            env=dict(os.environ, PYTHONPATH=os.pathsep.join(sys.path)),
            check=False,
        )
        self.assertEqual(completed.returncode, 0, msg=completed.stderr)
        self.assertEqual(completed.stdout.strip(), "[]")

    def test_pylibBlobInMemoryStoreRoundTrips(self) -> None:
        store = pylib.Blob.InMemoryCheckpointBlobStore()
        ref = store.put("thread-1/ckpt-0001", b"checkpoint")
        self.assertIsInstance(ref, pylib.Blob.BlobRef)
        self.assertEqual(store.get(ref), b"checkpoint")
        with self.assertRaises(pylib.Blob.CheckpointBlobStore.ConflictError):
            store.put("thread-1/ckpt-0001", b"other")


class DirectTargetConfigurationRefusedTest(unittest.TestCase):
    """The SDK that dialed Flow Server and Config Query is gone; its arguments say so."""

    def test_clientRefusesFlowServerAndConfigQueryTargetsNamingTheReplacement(self) -> None:
        with self.assertRaises(TypeError) as raised:
            Client(
                flowServerTarget="tcp://127.0.0.1:30070",
                configServiceTarget="tcp://127.0.0.1:30074",
            )
        message = str(raised.exception)
        self.assertIn("flowServerTarget", message)
        self.assertIn("configServiceTarget", message)
        self.assertIn("base_url", message)

        for legacy in ("tlsCaCertPath", "endpointRemapper"):
            with self.assertRaises(TypeError) as raised:
                Client("https://cluster.example", **{legacy: ""})
            self.assertIn(legacy, str(raised.exception))

    def test_clientRefusesAGrpcTargetAsItsBaseUrl(self) -> None:
        for target in ("tcp://127.0.0.1:30070", "unix:///tmp/flow.sock", "127.0.0.1:30070"):
            with self.assertRaises(ValueError) as raised:
                Client(target)
            self.assertIn("cluster API", str(raised.exception))
        with self.assertRaises(TypeError):
            Client()

    def test_syncJobClientRefusesTheOldTargetsNamingTheReplacement(self) -> None:
        with self.assertRaises(TypeError) as raised:
            SyncJobClient(
                appId="app",
                flowServerTarget="tcp://127.0.0.1:30070",
                configServiceTarget="tcp://127.0.0.1:30074",
            )
        self.assertIn("flowServerTarget", str(raised.exception))
        self.assertIn("Job.syncClient()", str(raised.exception))

    def test_aClientWithAnHttpUrlIsAccepted(self) -> None:
        client = Client("https://cluster.example/", http_client=object())  # type: ignore[arg-type]
        self.assertEqual(client.baseUrl(), "https://cluster.example")


_JOB_ID = "6f1c2d3e-4b5a-4978-8c1d-2e3f4a5b6c7d"
_MANIFEST_DIGEST = f"sha256:{'ab' * 32}"
_TERMINAL_JOB_ID = "0a1b2c3d-4e5f-4061-8728-394a5b6c7d8e"
_APP_ID = "orders"
_TYPE_URL = "type.googleapis.com/example.Request"
_TIMEOUT_HEADER = "x-lumesof-timeout-ms"


def _listedJob(jobId: str, status: str) -> dict:
    return {
        "job_id": jobId,
        "status": status,
        "owner": "owner@example.com",
        "app_id": "",
        "job_type": "ASYNCHRONOUS",
    }


class HttpAnswerMappingTest(unittest.IsolatedAsyncioTestCase):
    """What the SDK makes of each HTTP answer and transport failure.

    The `Client` sends through a real `httpx.AsyncClient` whose transport is
    `httpx.MockTransport`, httpx's own transport seam: each case's handler
    answers the request, or raises the transport error httpx would, and the
    SDK's mapping runs unchanged.
    """

    async def asyncSetUp(self) -> None:
        self.requests: list[httpx.Request] = []
        self.answer = None
        self.http = httpx.AsyncClient(transport=httpx.MockTransport(self._handle))
        self.client = Client("https://cluster.example", http_client=self.http)
        self.syncClient = SyncJobClient(rootClient=self.client, appId=_APP_ID)

    async def asyncTearDown(self) -> None:
        await self.http.aclose()

    def _handle(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        return self.answer(request)

    def _raise(self, errorClass: type) -> None:
        def answer(request: httpx.Request) -> httpx.Response:
            raise errorClass("injected transport failure", request=request)

        self.answer = answer

    def _respond(self, status: int, **kwargs) -> None:
        self.answer = lambda request: httpx.Response(status, **kwargs)

    async def _async_invoke(self):
        return await self.syncClient.async_call(
            payload=b"\x08\x01", payloadTypeUrl=_TYPE_URL, timeoutMs=1000
        )

    async def _async_list(self):
        return await self.client.async_listJobs()

    async def _async_inject(self):
        return await self.client.async_injectMessage(
            appId=_APP_ID, payload=b"\x08\x01", payloadTypeUrl=_TYPE_URL
        )

    async def _async_submit(self):
        return await self.client.async_submitJob(
            owner="owner@example.com",
            serializedDag=b"\x0a\x01x",
            capabilityToken="cap-token",
            appId="app-1",
        )

    async def _async_cancel(self):
        return await self.client.async_cancelJob(jobId=_JOB_ID, reason="done")

    async def test_aConnectFailureIsNeverAnUnknownOutcome(self) -> None:
        # Nothing was sent: no connection, no pooled connection free in time,
        # or the proxy refused the tunnel.
        for errorClass in (
            httpx.ConnectError,
            httpx.ConnectTimeout,
            httpx.PoolTimeout,
            httpx.ProxyError,
        ):
            self._raise(errorClass)
            for call in (
                self._async_invoke,
                self._async_inject,
                self._async_submit,
                self._async_cancel,
                self._async_list,
            ):
                with self.subTest(error=errorClass.__name__, call=call.__name__):
                    with self.assertRaises(ClusterApiError) as raised:
                        await call()
                    self.assertNotIsInstance(raised.exception, SyncCallOutcomeUnknownError)
                    self.assertEqual(
                        (
                            raised.exception.code,
                            raised.exception.retryable,
                            raised.exception.status,
                            raised.exception.request_id,
                        ),
                        ("CLUSTER_NOT_REACHABLE", False, 0, ""),
                    )

    async def test_aFailureAfterSendingAnInvokeIsAnUnknownOutcome(self) -> None:
        for errorClass in (httpx.ReadTimeout, httpx.RemoteProtocolError):
            self._raise(errorClass)
            with self.subTest(error=errorClass.__name__):
                with self.assertRaises(SyncCallOutcomeUnknownError) as raised:
                    await self._async_invoke()
                self.assertEqual(
                    (raised.exception.code, raised.exception.retryable, raised.exception.status),
                    ("OUTCOME_UNKNOWN", False, 0),
                )

    async def test_aFailureAfterSendingAnInjectIsAnUnknownOutcome(self) -> None:
        # The message may have been delivered: never "unreachable", never retryable.
        for errorClass in (
            httpx.ReadTimeout,
            httpx.ReadError,
            httpx.RemoteProtocolError,
            httpx.WriteError,
        ):
            self._raise(errorClass)
            with self.subTest(error=errorClass.__name__):
                with self.assertRaises(SyncCallOutcomeUnknownError) as raised:
                    await self._async_inject()
                self.assertEqual(
                    (raised.exception.code, raised.exception.retryable, raised.exception.status),
                    ("OUTCOME_UNKNOWN", False, 0),
                )
                self.assertEqual(self.requests[-1].url.path, f"/v1/apps/{_APP_ID}:inject")

    async def test_aProxyServerErrorOnAnInjectIsAnUnknownOutcome(self) -> None:
        for status in (500, 502, 503, 504, 524):
            self._respond(status, text="<html>bad gateway</html>", headers={"X-Request-Id": "r-3"})
            with self.subTest(status=status):
                with self.assertRaises(SyncCallOutcomeUnknownError) as raised:
                    await self._async_inject()
                self.assertEqual(
                    (
                        raised.exception.code,
                        raised.exception.retryable,
                        raised.exception.status,
                        raised.exception.request_id,
                    ),
                    ("OUTCOME_UNKNOWN", False, status, "r-3"),
                )

    async def test_aGatewayEnvelopeOnAnInjectKeepsItsCode(self) -> None:
        # The gateway's own answer says what happened; the SDK does not override it.
        self._respond(
            504,
            json={
                "error": {
                    "code": "DEADLINE_EXCEEDED",
                    "message": "opnet manager did not answer in time; the message may have been accepted",
                    "request_id": "r-4",
                    "retryable": True,
                }
            },
        )
        with self.assertRaises(ClusterApiError) as raised:
            await self._async_inject()
        self.assertNotIsInstance(raised.exception, SyncCallOutcomeUnknownError)
        self.assertEqual(
            (raised.exception.code, raised.exception.status, raised.exception.request_id),
            ("DEADLINE_EXCEEDED", 504, "r-4"),
        )

    async def test_aProxyClientErrorOnAnInjectIsNotAnUnknownOutcome(self) -> None:
        self._respond(403, text="forbidden by the edge")
        with self.assertRaises(ClusterApiError) as raised:
            await self._async_inject()
        self.assertNotIsInstance(raised.exception, SyncCallOutcomeUnknownError)
        self.assertEqual(raised.exception.code, "HTTP_403")

    async def test_aFailureAfterSendingASubmitOrACancelIsAnUnknownOutcome(self) -> None:
        # The job may have been made and started, or the cancellation recorded:
        # never "unreachable", never retryable.
        for call, path in (
            (self._async_submit, "/v1/jobs"),
            (self._async_cancel, f"/v1/jobs/{_JOB_ID}:cancel"),
        ):
            for errorClass in (
                httpx.ReadTimeout,
                httpx.ReadError,
                httpx.RemoteProtocolError,
                httpx.WriteError,
            ):
                self._raise(errorClass)
                with self.subTest(call=call.__name__, error=errorClass.__name__):
                    with self.assertRaises(SyncCallOutcomeUnknownError) as raised:
                        await call()
                    self.assertEqual(
                        (
                            raised.exception.code,
                            raised.exception.retryable,
                            raised.exception.status,
                        ),
                        ("OUTCOME_UNKNOWN", False, 0),
                    )
                    self.assertEqual(
                        (self.requests[-1].method, self.requests[-1].url.path), ("POST", path)
                    )

    async def test_aSubmitWithoutAnAppIdIsRefusedBeforeARequest(self) -> None:
        self._respond(200, json={"job_id": _JOB_ID, "state": "SUBMITTED"})
        with self.assertRaises(TypeError):
            await self.client.async_submitJob(  # type: ignore[call-arg]
                owner="owner@example.com", serializedDag=b"\x0a\x01x", capabilityToken="cap-token"
            )
        for appId in ("", "   "):
            with self.subTest(appId=appId):
                with self.assertRaises(ValueError) as raised:
                    await self.client.async_submitJob(
                        owner="owner@example.com",
                        serializedDag=b"\x0a\x01x",
                        capabilityToken="cap-token",
                        appId=appId,
                    )
                self.assertIn("appId is required", str(raised.exception))
        self.assertEqual(self.requests, [])

    async def test_theSubmitBodyCarriesTheAppId(self) -> None:
        def answer(request: httpx.Request) -> httpx.Response:
            if request.method == "POST":
                return httpx.Response(200, json={"job_id": _JOB_ID, "state": "SUBMITTED"})
            return httpx.Response(200, json={"jobs": [_listedJob(_JOB_ID, "SUBMITTED")]})

        self.answer = answer
        await self._async_submit()
        self.assertEqual(
            (self.requests[0].method, json.loads(self.requests[0].content)["app_id"]),
            ("POST", "app-1"),
        )

    async def test_theSubmitCarriesTheTokenInTheCapabilityHeaderNotAuthorization(self) -> None:
        # `Authorization` is the customer's (boundary design §10.1): the token
        # travels bare, stripped, in `X-Lumesof-Capability-Token` only.
        def answer(request: httpx.Request) -> httpx.Response:
            if request.method == "POST":
                return httpx.Response(200, json={"job_id": _JOB_ID, "state": "SUBMITTED"})
            return httpx.Response(200, json={"jobs": [_listedJob(_JOB_ID, "SUBMITTED")]})

        self.answer = answer
        await self.client.async_submitJob(
            owner="owner@example.com",
            serializedDag=b"\x0a\x01x",
            capabilityToken="  cap-token\n",
            appId="app-1",
        )
        submit = self.requests[0]
        self.assertEqual((submit.method, submit.url.path), ("POST", "/v1/jobs"))
        self.assertEqual(submit.headers["X-Lumesof-Capability-Token"], "cap-token")
        self.assertNotIn("Authorization", submit.headers)
        for request in self.requests:
            self.assertNotIn("Authorization", request.headers)

    def _answerSubmitThenList(self) -> None:
        def answer(request: httpx.Request) -> httpx.Response:
            if request.method == "POST":
                return httpx.Response(200, json={"job_id": _JOB_ID, "state": "SUBMITTED"})
            return httpx.Response(200, json={"jobs": [_listedJob(_JOB_ID, "SUBMITTED")]})

        self.answer = answer

    async def test_aReferenceSubmitSendsTheJobArtifactAndNoDagBytes(self) -> None:
        from lumesof.actgraph import JobArtifactRef

        self._answerSubmitThenList()
        info = await self.client.async_submitJob(
            owner="owner@example.com",
            jobArtifact=JobArtifactRef(
                loreInstance="acme", jobName="orders", manifestDigest=_MANIFEST_DIGEST
            ),
            capabilityToken="cap-token",
            appId="app-1",
        )

        submit = self.requests[0]
        self.assertEqual((submit.method, submit.url.path), ("POST", "/v1/jobs"))
        self.assertEqual(submit.headers["X-Lumesof-Capability-Token"], "cap-token")
        self.assertEqual(
            json.loads(submit.content),
            {
                "owner": "owner@example.com",
                "app_id": "app-1",
                "job_artifact": {
                    "lore_instance": "acme",
                    "job_name": "orders",
                    "manifest_digest": _MANIFEST_DIGEST,
                },
                "operator_init_args_overrides": {},
                "startup_policy": {},
            },
        )
        self.assertNotIn("serialized_dag_base64", json.loads(submit.content))
        self.assertEqual((info.jobId, info.status), (_JOB_ID, "SUBMITTED"))

    async def test_aSubmitNamingBothOrNeitherJobRaisesTypeErrorBeforeARequest(self) -> None:
        self._answerSubmitThenList()
        ref = actgraph.JobArtifactRef(
            loreInstance="acme", jobName="orders", manifestDigest=_MANIFEST_DIGEST
        )
        for name, jobArgs in (
            ("both", {"serializedDag": b"\x0a\x01x", "jobArtifact": ref}),
            ("neither", {}),
            ("both None", {"serializedDag": None, "jobArtifact": None}),
            (
                "a reference that is not a JobArtifactRef",
                {
                    "jobArtifact": {
                        "lore_instance": "acme",
                        "job_name": "orders",
                        "manifest_digest": _MANIFEST_DIGEST,
                    }
                },
            ),
        ):
            with self.subTest(case=name):
                with self.assertRaises(TypeError):
                    await self.client.async_submitJob(
                        owner="owner@example.com",
                        capabilityToken="cap-token",
                        appId="app-1",
                        **jobArgs,
                    )
        self.assertEqual(self.requests, [])

    def test_aJobArtifactRefNamesItsManifestByDigestOnly(self) -> None:
        for name, fields in (
            ("a tag", {"manifestDigest": "latest"}),
            ("upper-case hex", {"manifestDigest": f"sha256:{'AB' * 32}"}),
            ("a short digest", {"manifestDigest": f"sha256:{'ab' * 31}"}),
            ("another algorithm", {"manifestDigest": f"sha512:{'ab' * 64}"}),
            ("an empty instance", {"loreInstance": ""}),
            ("a blank job name", {"jobName": "  "}),
        ):
            with self.subTest(case=name):
                with self.assertRaises(ValueError):
                    actgraph.JobArtifactRef(
                        **{
                            "loreInstance": "acme",
                            "jobName": "orders",
                            "manifestDigest": _MANIFEST_DIGEST,
                            **fields,
                        }
                    )
        ref = actgraph.JobArtifactRef(
            loreInstance="acme", jobName="orders", manifestDigest=_MANIFEST_DIGEST
        )
        with self.assertRaises(AttributeError):
            ref.manifestDigest = "latest"  # type: ignore[misc]

    async def test_aReferenceSubmitWhoseReadBackFailsHasNoJobType(self) -> None:
        # The SDK never held the job's bytes, so it cannot read the type off
        # the DAG's links; the job exists and its submit's answer is returned.
        def answer(request: httpx.Request) -> httpx.Response:
            if request.method == "POST":
                return httpx.Response(200, json={"job_id": _JOB_ID, "state": "SUBMITTED"})
            raise httpx.ConnectError("injected transport failure", request=request)

        self.answer = answer
        with self.assertLogs("lumesof._actgraph_sdk", level="WARNING"):
            info = await self.client.async_submitJob(
                owner="owner@example.com",
                jobArtifact=actgraph.JobArtifactRef(
                    loreInstance="acme", jobName="orders", manifestDigest=_MANIFEST_DIGEST
                ),
                capabilityToken="cap-token",
                appId="app-1",
            )
        self.assertEqual(
            info,
            JobInfo(
                jobId=_JOB_ID,
                status="SUBMITTED",
                owner="owner@example.com",
                appId="app-1",
                jobType=None,
                createdAt=None,
                updatedAt=None,
            ),
        )

    async def test_aSubmitAnsweredWithAJobIdSurvivesAFailedReadBack(self) -> None:
        # The POST made the job; a read of it that fails afterwards must not
        # turn into "unreachable" or "retryable, applied nothing".
        def refused(request: httpx.Request) -> httpx.Response:
            raise httpx.ConnectError("injected transport failure", request=request)

        def timedOut(request: httpx.Request) -> httpx.Response:
            raise httpx.ReadTimeout("injected transport failure", request=request)

        def unavailable(request: httpx.Request) -> httpx.Response:
            return httpx.Response(
                503,
                json={
                    "error": {
                        "code": "UNAVAILABLE",
                        "message": "flow server unavailable",
                        "request_id": "r-6",
                        "retryable": True,
                    }
                },
            )

        def dagWith(*linkTypes: int) -> bytes:
            dag = dag_pb2.Dag(name="read-back")
            for index, linkType in enumerate(linkTypes):
                dag.links.add(name=f"link-{index}", link_type=linkType)
            return dag.SerializeToString()

        # Every job carries an app id; the DAG's links, not the app id, give
        # the type the fallback reports.
        dags = {
            "async": dagWith(dag_pb2.Link.ASYNC_INJECTOR),
            "sync": dagWith(dag_pb2.Link.SYNC_INJECTOR, dag_pb2.Link.SYNC_RETRIEVER),
        }
        for readAnswer in (refused, timedOut, unavailable):
            for appId, jobType in (("app-async", "async"), ("app-1", "sync")):

                def answer(request: httpx.Request, readAnswer=readAnswer) -> httpx.Response:
                    # The gateway's submit answer; without `startJob` the SDK
                    # starts nothing, and reads the job back at once.
                    if request.method == "POST":
                        return httpx.Response(200, json={"job_id": _JOB_ID, "state": "SUBMITTED"})
                    return readAnswer(request)

                self.answer = answer
                with self.subTest(read=readAnswer.__name__, appId=appId):
                    with self.assertLogs("lumesof._actgraph_sdk", level="WARNING") as logs:
                        info = await self.client.async_submitJob(
                            owner="owner@example.com",
                            serializedDag=dags[jobType],
                            capabilityToken="cap-token",
                            appId=appId,
                        )
                    self.assertEqual(
                        info,
                        JobInfo(
                            jobId=_JOB_ID,
                            # The submit's own answer: the read-back failed.
                            status="SUBMITTED",
                            owner="owner@example.com",
                            appId=appId,
                            jobType=jobType,
                            createdAt=None,
                            updatedAt=None,
                        ),
                    )
                    self.assertEqual(len(logs.records), 1)
                    self.assertIn(_JOB_ID, logs.output[0])
                    self.assertNotIn("cap-token", logs.output[0])
                    self.assertEqual(
                        [(r.method, r.url.path) for r in self.requests[-2:]],
                        [("POST", "/v1/jobs"), ("GET", "/v1/jobs")],
                    )

    async def test_aProxyServerErrorOnASubmitOrACancelIsAnUnknownOutcome(self) -> None:
        for call in (self._async_submit, self._async_cancel):
            for status in (500, 502, 503, 504, 524):
                self._respond(
                    status, text="<html>bad gateway</html>", headers={"X-Request-Id": "r-5"}
                )
                with self.subTest(call=call.__name__, status=status):
                    with self.assertRaises(SyncCallOutcomeUnknownError) as raised:
                        await call()
                    self.assertEqual(
                        (
                            raised.exception.code,
                            raised.exception.retryable,
                            raised.exception.status,
                            raised.exception.request_id,
                        ),
                        ("OUTCOME_UNKNOWN", False, status, "r-5"),
                    )

    async def test_aGatewayEnvelopeOnASubmitOrACancelKeepsItsCode(self) -> None:
        # The gateway's own answer says what happened; the SDK does not override it.
        self._respond(
            504,
            json={
                "error": {
                    "code": "DEADLINE_EXCEEDED",
                    "message": "the job did not start in time",
                    "request_id": "r-6",
                    "retryable": True,
                }
            },
        )
        for call in (self._async_submit, self._async_cancel):
            with self.subTest(call=call.__name__):
                with self.assertRaises(ClusterApiError) as raised:
                    await call()
                self.assertNotIsInstance(raised.exception, SyncCallOutcomeUnknownError)
                self.assertEqual(
                    (raised.exception.code, raised.exception.retryable, raised.exception.status),
                    ("DEADLINE_EXCEEDED", True, 504),
                )

    async def test_aFailureAfterSendingAListIsARetryableDeadlineExceeded(self) -> None:
        # A read sent and not answered: sending it again is safe.
        for errorClass in (httpx.ReadTimeout, httpx.RemoteProtocolError):
            self._raise(errorClass)
            with self.subTest(error=errorClass.__name__):
                with self.assertRaises(ClusterApiError) as raised:
                    await self._async_list()
                self.assertNotIsInstance(raised.exception, SyncCallOutcomeUnknownError)
                self.assertEqual(
                    (raised.exception.code, raised.exception.retryable, raised.exception.status),
                    ("DEADLINE_EXCEEDED", True, 0),
                )

    async def test_aProxyServerErrorOnAnInvokeIsAnUnknownOutcome(self) -> None:
        for status in (502, 503, 504, 520, 524):
            self._respond(status, text="<html>bad gateway</html>", headers={"X-Request-Id": "r-1"})
            with self.subTest(status=status):
                with self.assertRaises(SyncCallOutcomeUnknownError) as raised:
                    await self._async_invoke()
                self.assertEqual(
                    (
                        raised.exception.code,
                        raised.exception.retryable,
                        raised.exception.status,
                        raised.exception.request_id,
                    ),
                    ("OUTCOME_UNKNOWN", False, status, "r-1"),
                )

    async def test_aProxyClientErrorOnAnInvokeIsNotAnUnknownOutcome(self) -> None:
        self._respond(403, text="forbidden by the edge")
        with self.assertRaises(ClusterApiError) as raised:
            await self._async_invoke()
        self.assertNotIsInstance(raised.exception, SyncCallOutcomeUnknownError)
        self.assertEqual(raised.exception.code, "HTTP_403")

    async def test_aGatewayEnvelopeOnAnInvokeKeepsItsCode(self) -> None:
        self._respond(
            503,
            json={
                "error": {
                    "code": "UNAVAILABLE",
                    "message": "no session",
                    "request_id": "r-2",
                    "retryable": True,
                }
            },
        )
        with self.assertRaises(ClusterApiError) as raised:
            await self._async_invoke()
        self.assertNotIsInstance(raised.exception, SyncCallOutcomeUnknownError)
        self.assertEqual(
            (raised.exception.code, raised.exception.retryable, raised.exception.request_id),
            ("UNAVAILABLE", True, "r-2"),
        )

    async def test_aProxyServerErrorOnAListIsAnHttpStatusError(self) -> None:
        for status, retryable in ((502, True), (504, True), (524, False)):
            self._respond(status, text="<html>bad gateway</html>")
            with self.subTest(status=status):
                with self.assertRaises(ClusterApiError) as raised:
                    await self._async_list()
                self.assertNotIsInstance(raised.exception, SyncCallOutcomeUnknownError)
                self.assertEqual(
                    (raised.exception.code, raised.exception.retryable, raised.exception.status),
                    (f"HTTP_{status}", retryable, status),
                )

    async def test_aSuccessThatIsNotJsonIsAnInvalidResponse(self) -> None:
        self._respond(200, text="<html>hello</html>")
        for call in (self._async_invoke, self._async_list):
            with self.subTest(call=call.__name__):
                with self.assertRaises(ClusterApiError) as raised:
                    await call()
                self.assertEqual((raised.exception.code, raised.exception.status), ("INVALID_RESPONSE", 200))

    async def test_anInvokePayloadThatIsNotBase64IsAnInvalidResponse(self) -> None:
        self._respond(
            200,
            json={
                "payload_base64": "not base64!",
                "payload_type_url": _TYPE_URL,
                "payload_serialization_format": "PROTO",
            },
        )
        with self.assertRaises(ClusterApiError) as raised:
            await self._async_invoke()
        self.assertEqual(raised.exception.code, "INVALID_RESPONSE")

    async def test_anInvokeReturnsTheReplyPayloadBytes(self) -> None:
        self._respond(
            200,
            json={
                "payload_base64": "eyJhIjogMX0=",
                "payload_type_url": "example.Json",
                "payload_serialization_format": "JSON",
            },
        )
        self.assertEqual(await self._async_invoke(), b'{"a": 1}')

    async def test_anActiveJobIsFoundWithoutListingTerminalJobs(self) -> None:
        def answer(request: httpx.Request) -> httpx.Response:
            if request.url.params["include_terminal"] == "true":
                jobs = [_listedJob(_JOB_ID, "STARTED"), _listedJob(_TERMINAL_JOB_ID, "FINISHED")]
            else:
                jobs = [_listedJob(_JOB_ID, "STARTED")]
            return httpx.Response(200, json={"jobs": jobs})

        self.answer = answer
        info = await self.client.async_getJobInfo(jobId=_JOB_ID)
        self.assertEqual((info.jobId, info.status), (_JOB_ID, "STARTED"))
        self.assertEqual(
            [request.url.params["include_terminal"] for request in self.requests], ["false"]
        )

        # A terminal job is found by the second listing; an unknown one is not.
        self.requests.clear()
        info = await self.client.async_getJobInfo(jobId=_TERMINAL_JOB_ID)
        self.assertEqual((info.jobId, info.status), (_TERMINAL_JOB_ID, "FINISHED"))
        self.assertEqual(
            [request.url.params["include_terminal"] for request in self.requests],
            ["false", "true"],
        )
        with self.assertRaises(JobResolutionError):
            await self.client.async_getJobInfo(jobId="11111111-2222-4333-8444-555555555555")


def _envelope(code: str, message: str, *, retryable: bool) -> dict:
    return {"error": {"code": code, "message": message, "request_id": "r-x", "retryable": retryable}}


def _status(status: str, message: str = "") -> dict:
    return {"job_id": _JOB_ID, "status": status, "message": message}


class _RecordedGateway:
    """Answers the SDK's requests in order from a script, keeping each request.

    The `Client` under test is the real one, sending through a real
    `httpx.AsyncClient` whose transport is `httpx.MockTransport`; each step of
    the script answers one request (or raises the transport error httpx would)
    and checks it went where the step expects.
    """

    def __init__(self, testCase: unittest.TestCase, steps: list) -> None:
        self._testCase = testCase
        self._steps = list(steps)
        self.requests: list[httpx.Request] = []

    def handle(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        if not self._steps:
            self._testCase.fail(f"unexpected request {request.method} {request.url.path}")
        method, path, answer = self._steps.pop(0)
        self._testCase.assertEqual((request.method, request.url.path), (method, path))
        if isinstance(answer, type) and issubclass(answer, Exception):
            raise answer("injected transport failure", request=request)
        status, body = answer
        return httpx.Response(status, json=body)

    def done(self) -> bool:
        return not self._steps


_GET = ("GET", f"/v1/jobs/{_JOB_ID}")
_START = ("POST", f"/v1/jobs/{_JOB_ID}:start")
_NOT_STARTABLE = _envelope(
    "FAILED_PRECONDITION",
    "Job is not startable. If this is unexpected, please wait 30 seconds and try again",
    retryable=False,
)


class StartJobWhenReadyLoopTest(unittest.IsolatedAsyncioTestCase):
    """Each branch of the submit -> poll -> start loop, on the real `Client`."""

    async def _async_run(self, steps: list, **kwargs) -> tuple[JobStatus, _RecordedGateway]:
        gateway = _RecordedGateway(self, steps)
        async with httpx.AsyncClient(transport=httpx.MockTransport(gateway.handle)) as http:
            client = Client("https://cluster.example", http_client=http)
            try:
                status = await client.async_startJobWhenReady(jobId=_JOB_ID, **kwargs)
            finally:
                self.assertTrue(gateway.done(), "the script was not used up")
        return status, gateway

    async def test_aCreatedJobIsStartedAndReadBack(self) -> None:
        status, gateway = await self._async_run(
            [
                (*_GET, (200, _status("SUBMITTED"))),
                (*_GET, (200, _status("CREATED"))),
                (*_START, (200, {"job_id": _JOB_ID})),
                (*_GET, (200, _status("STARTED"))),
            ]
        )
        self.assertEqual(status, JobStatus(jobId=_JOB_ID, status="STARTED", message="", updatedAt=None))
        self.assertEqual(json.loads(gateway.requests[2].content), {"enable_debug": False})

    async def test_aNotStartableRefusalIsPolledAndStartedAgain(self) -> None:
        status, gateway = await self._async_run(
            [
                (*_GET, (200, _status("CREATED"))),
                (*_START, (409, _NOT_STARTABLE)),
                (*_GET, (200, _status("CREATED"))),
                (*_START, (200, {"job_id": _JOB_ID})),
                (*_GET, (200, _status("STARTED"))),
            ]
        )
        self.assertEqual(status.status, "STARTED")
        self.assertEqual(len([r for r in gateway.requests if r.method == "POST"]), 2)

    async def test_anUnansweredStartIsReadBackRatherThanAssumed(self) -> None:
        # The exchange broke after the start was sent: it may have started.
        for name, startAnswer in (
            ("read timeout", httpx.ReadTimeout),
            ("connection lost", httpx.RemoteProtocolError),
            ("the gateway's deadline", (504, _envelope("DEADLINE_EXCEEDED", "late", retryable=True))),
            ("a proxy", (502, {"not": "an envelope"})),
        ):
            with self.subTest(case=name):
                status, gateway = await self._async_run(
                    [
                        (*_GET, (200, _status("CREATED"))),
                        (*_START, startAnswer),
                        (*_GET, (200, _status("STARTED"))),
                    ]
                )
                self.assertEqual(status.status, "STARTED")

    async def test_aStartThatLandedButLostItsAnswerIsNotRefusedTwice(self) -> None:
        # The first start's answer was lost; the job is still CREATED on the
        # read, the second start is refused as not startable (it has started
        # meanwhile), and the read after says STARTED.
        status, _ = await self._async_run(
            [
                (*_GET, (200, _status("CREATED"))),
                (*_START, httpx.ReadTimeout),
                (*_GET, (200, _status("CREATED"))),
                (*_START, (409, _NOT_STARTABLE)),
                (*_GET, (200, _status("STARTED"))),
            ]
        )
        self.assertEqual(status.status, "STARTED")

    async def test_aJobPastStartingIsRefusedWithoutAStart(self) -> None:
        for terminal in ("FAILED", "CANCEL_PENDING", "CANCELLED", "FINISHED"):
            with self.subTest(status=terminal):
                gateway = _RecordedGateway(self, [(*_GET, (200, _status(terminal, "boom")))])
                async with httpx.AsyncClient(transport=httpx.MockTransport(gateway.handle)) as http:
                    client = Client("https://cluster.example", http_client=http)
                    with self.assertRaises(RuntimeError) as raised:
                        await client.async_startJobWhenReady(jobId=_JOB_ID)
                self.assertEqual(
                    str(raised.exception), f"Job {_JOB_ID} reached {terminal} before StartJob: boom"
                )

    async def test_anyOtherStartRefusalIsRaised(self) -> None:
        gateway = _RecordedGateway(
            self,
            [
                (*_GET, (200, _status("CREATED"))),
                (*_START, (404, _envelope("NOT_FOUND", "no such job", retryable=False))),
            ],
        )
        async with httpx.AsyncClient(transport=httpx.MockTransport(gateway.handle)) as http:
            client = Client("https://cluster.example", http_client=http)
            with self.assertRaises(ClusterApiError) as raised:
                await client.async_startJobWhenReady(jobId=_JOB_ID)
        self.assertEqual(raised.exception.code, "NOT_FOUND")

    async def test_theBudgetRunningOutIsATimeoutNamingTheLastStatus(self) -> None:
        reads = []

        def handle(request: httpx.Request) -> httpx.Response:
            reads.append(request)
            self.assertEqual((request.method, request.url.path), _GET)
            return httpx.Response(200, json=_status("SUBMITTED"))

        async with httpx.AsyncClient(transport=httpx.MockTransport(handle)) as http:
            client = Client("https://cluster.example", http_client=http)
            began = time.monotonic()
            # Long enough for more than one 0.5 s poll on a loaded runner.
            with self.assertRaises(TimeoutError) as raised:
                await client.async_startJobWhenReady(jobId=_JOB_ID, timeoutSeconds=20)
        self.assertGreaterEqual(time.monotonic() - began, 20.0)
        self.assertEqual(
            str(raised.exception),
            f"Timed out waiting for job {_JOB_ID} to reach CREATED (last_status=SUBMITTED)",
        )
        self.assertGreaterEqual(len(reads), 2)

    async def test_eachReadAndStartCarriesTheBudgetLeftAsItsDeadline(self) -> None:
        _, gateway = await self._async_run(
            [
                (*_GET, (200, _status("CREATED"))),
                (*_START, (200, {"job_id": _JOB_ID})),
                (*_GET, (200, _status("STARTED"))),
            ],
            timeoutSeconds=60,
        )
        deadlines = [int(r.headers[_TIMEOUT_HEADER]) for r in gateway.requests]
        self.assertEqual(len(deadlines), 3)
        for deadline in deadlines:
            self.assertGreater(deadline, 0)
            self.assertLessEqual(deadline, 60_000)
        self.assertEqual(deadlines, sorted(deadlines, reverse=True))
        # The SDK waits the deadline plus its margin for the answer.
        self.assertGreater(gateway.requests[0].extensions["timeout"]["read"], 60)

    async def test_theDebugHoldIsSentWithTheStart(self) -> None:
        for kwargs, expected in (
            ({"enableDebug": True}, {"enable_debug": True, "debug_hold_seconds": 3600}),
            ({"debugHoldSeconds": 0}, {"enable_debug": False, "debug_hold_seconds": 0}),
            (
                {"enableDebug": True, "debugHoldSeconds": 30},
                {"enable_debug": True, "debug_hold_seconds": 30},
            ),
        ):
            with self.subTest(kwargs=kwargs):
                _, gateway = await self._async_run(
                    [
                        (*_GET, (200, _status("CREATED"))),
                        (*_START, (200, {"job_id": _JOB_ID})),
                        (*_GET, (200, _status("STARTED"))),
                    ],
                    **kwargs,
                )
                self.assertEqual(json.loads(gateway.requests[1].content), expected)


    async def test_aConnectionErrorAfterTheSubmitIsPolledAgain(self) -> None:
        # The cluster API could not be reached for a read, or for a start:
        # nothing was sent, and the loop polls again within the budget.
        status, gateway = await self._async_run(
            [
                (*_GET, httpx.ConnectError),
                (*_GET, (200, _status("CREATED"))),
                (*_START, httpx.ConnectError),
                (*_GET, (200, _status("CREATED"))),
                (*_START, (200, {"job_id": _JOB_ID})),
                (*_GET, (200, _status("STARTED"))),
            ]
        )
        self.assertEqual(status.status, "STARTED")
        self.assertEqual(len([r for r in gateway.requests if r.method == "POST"]), 2)

    async def test_theErrorsTheLoopRaisesCarryTheJobAndItsLastStatus(self) -> None:
        gateway = _RecordedGateway(self, [(*_GET, (200, _status("FAILED", "image pull")))])
        async with httpx.AsyncClient(transport=httpx.MockTransport(gateway.handle)) as http:
            client = Client("https://cluster.example", http_client=http)
            with self.assertRaises(RuntimeError) as refused:
                await client.async_startJobWhenReady(jobId=_JOB_ID)
        self.assertEqual((refused.exception.jobId, refused.exception.lastStatus), (_JOB_ID, "FAILED"))

        def unreachable(request: httpx.Request) -> httpx.Response:
            raise httpx.ConnectError("injected transport failure", request=request)

        async with httpx.AsyncClient(transport=httpx.MockTransport(unreachable)) as http:
            client = Client("https://cluster.example", http_client=http)
            with self.assertRaises(TimeoutError) as timedOut:
                await client.async_startJobWhenReady(jobId=_JOB_ID, timeoutSeconds=1)
        self.assertIn(_JOB_ID, str(timedOut.exception))
        self.assertEqual((timedOut.exception.jobId, timedOut.exception.lastStatus), (_JOB_ID, "UNKNOWN"))

    async def test_noStartIsSentWithTooLittleBudgetLeft(self) -> None:
        requests = []
        clock = _AdvancedMonotonic()

        async def handle(request: httpx.Request) -> httpx.Response:
            requests.append(request)
            # The read is answered as the budget all but runs out: on the
            # SDK's clock, not the runner's, so load cannot move it.
            clock.advance(0.98)
            return httpx.Response(200, json=_status("CREATED"))

        async with httpx.AsyncClient(transport=httpx.MockTransport(handle)) as http:
            client = Client("https://cluster.example", http_client=http)
            with self.assertRaises(TimeoutError) as timedOut, unittest.mock.patch.object(
                _actgraph_sdk_module, "time", clock
            ):
                await client.async_startJobWhenReady(jobId=_JOB_ID, timeoutSeconds=1)
        self.assertEqual(timedOut.exception.lastStatus, "CREATED")
        self.assertEqual([r.method for r in requests], ["GET"])

    async def test_aSubmitWhoseStartTimesOutNamesTheJob(self) -> None:
        def handle(request: httpx.Request) -> httpx.Response:
            if request.method == "POST":
                return httpx.Response(200, json={"job_id": _JOB_ID, "state": "SUBMITTED"})
            return httpx.Response(200, json=_status("SUBMITTED"))

        async with httpx.AsyncClient(transport=httpx.MockTransport(handle)) as http:
            client = Client("https://cluster.example", http_client=http)
            with self.assertRaises(TimeoutError) as timedOut:
                await client.async_submitJob(
                    owner="owner@example.com",
                    serializedDag=b"\x0a\x01x",
                    capabilityToken="cap-token",
                    appId="app-1",
                    startJob=True,
                    startTimeoutSeconds=1,
                )
        self.assertIn(_JOB_ID, str(timedOut.exception))
        self.assertEqual(
            (timedOut.exception.jobId, timedOut.exception.lastStatus), (_JOB_ID, "SUBMITTED")
        )


class _SilentClusterApi:
    """A Unix-socket server that takes each connection and request and never answers."""

    def __init__(self, socketPath: str) -> None:
        self.socketPath = socketPath
        self.connections = 0
        self._release = asyncio.Event()
        self._server: asyncio.AbstractServer | None = None

    async def async_start(self) -> None:
        self._server = await asyncio.start_unix_server(self._async_serve, path=self.socketPath)

    async def async_stop(self) -> None:
        self._release.set()
        if self._server is not None:
            self._server.close()
            await self._server.wait_closed()

    async def _async_serve(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        self.connections += 1
        try:
            await self._release.wait()
        finally:
            writer.close()


class _AdvancedMonotonic:
    """The `time` module the SDK reads, with `monotonic` moved on by `advance`."""

    def __init__(self) -> None:
        self._offset = 0.0

    def advance(self, seconds: float) -> None:
        self._offset += seconds

    def monotonic(self) -> float:
        return time.monotonic() + self._offset

    def __getattr__(self, name: str):
        return getattr(time, name)


class WaitForStatusBoundTest(unittest.IsolatedAsyncioTestCase):
    async def test_aStatusReadThatIsNeverAnsweredEndsWithTheWait(self) -> None:
        workDir = tempfile.mkdtemp(prefix="sdk_wait_", dir="/tmp")
        self.addCleanup(shutil.rmtree, workDir, True)
        silent = _SilentClusterApi(os.path.join(workDir, "silent.sock"))
        await silent.async_start()
        self.addAsyncCleanup(silent.async_stop)
        async with httpx.AsyncClient(
            transport=httpx.AsyncHTTPTransport(uds=silent.socketPath)
        ) as http:
            client = Client("http://localhost", http_client=http)
            job = Job(rootClient=client, jobId=_JOB_ID, appId=_APP_ID, jobType="async")
            # The silent server is the gate. A read bounded by the SDK's own
            # request timeout instead of the wait would outlast the guard.
            with self.assertRaises(TimeoutError) as timedOut:
                await asyncio.wait_for(
                    job.async_waitForStatus(targetStatus="STARTED", timeoutSeconds=20), 60
                )
        self.assertIn(_JOB_ID, str(timedOut.exception))
        self.assertEqual(silent.connections, 1)


class _BreaksFirstReadClusterApi:
    """A cluster API on a Unix socket whose first connection reads the request
    and closes without answering; every later one answers the job `STARTED`."""

    def __init__(self, socketPath: str) -> None:
        self.socketPath = socketPath
        self.requestLines: list[bytes] = []
        self._server: asyncio.AbstractServer | None = None

    async def async_start(self) -> None:
        self._server = await asyncio.start_unix_server(self._async_serve, path=self.socketPath)

    async def async_stop(self) -> None:
        if self._server is not None:
            self._server.close()
            await self._server.wait_closed()

    async def _async_serve(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            head = await reader.readuntil(b"\r\n\r\n")
            self.requestLines.append(head.split(b"\r\n", 1)[0])
            if len(self.requestLines) == 1:
                # Sent, never answered: the connection breaks under the read.
                return
            body = json.dumps({"job_id": _JOB_ID, "status": "STARTED", "message": ""}).encode()
            writer.write(
                b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n"
                + f"Content-Length: {len(body)}\r\nConnection: close\r\n\r\n".encode()
                + body
            )
            await writer.drain()
        except (asyncio.IncompleteReadError, ConnectionError):
            pass
        finally:
            writer.close()


class WaitForStatusBrokenReadTest(unittest.IsolatedAsyncioTestCase):
    async def test_aStatusReadWhoseConnectionBreaksIsPolledAgainWithinTheWait(self) -> None:
        workDir = tempfile.mkdtemp(prefix="sdk_wait_", dir="/tmp")
        self.addCleanup(shutil.rmtree, workDir, True)
        server = _BreaksFirstReadClusterApi(os.path.join(workDir, "breaks.sock"))
        await server.async_start()
        self.addAsyncCleanup(server.async_stop)
        async with httpx.AsyncClient(
            transport=httpx.AsyncHTTPTransport(uds=server.socketPath)
        ) as http:
            client = Client("http://localhost", http_client=http)
            job = Job(rootClient=client, jobId=_JOB_ID, appId=_APP_ID, jobType="async")
            started = time.monotonic()
            status = await asyncio.wait_for(
                job.async_waitForStatus(
                    targetStatus="STARTED", timeoutSeconds=30, pollIntervalSeconds=0.5
                ),
                60,
            )
        self.assertEqual((status.jobId, status.status), (_JOB_ID, "STARTED"))
        self.assertEqual(server.requestLines, [f"GET /v1/jobs/{_JOB_ID} HTTP/1.1".encode()] * 2)
        # Polled again at once, not at the end of the budget.
        self.assertLess(time.monotonic() - started, 30)


class _SlowClusterApi:
    """A loopback TCP server that answers every request with an empty job list after `delaySeconds`.

    TCP, not a Unix socket: the HTTP client under test is the one the SDK
    makes for itself, which dials the base URL and takes no transport.
    """

    def __init__(self, delaySeconds: float) -> None:
        self.delaySeconds = delaySeconds
        self.port = 0
        self._server: asyncio.AbstractServer | None = None

    async def async_start(self) -> None:
        self._server = await asyncio.start_server(self._async_serve, host="127.0.0.1", port=0)
        self.port = self._server.sockets[0].getsockname()[1]

    async def async_stop(self) -> None:
        if self._server is not None:
            self._server.close()
            await self._server.wait_closed()

    async def _async_serve(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            await reader.readuntil(b"\r\n\r\n")
            await asyncio.sleep(self.delaySeconds)
            body = b'{"jobs": []}'
            writer.write(
                b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n"
                + f"Content-Length: {len(body)}\r\nConnection: close\r\n\r\n".encode()
                + body
            )
            await writer.drain()
        finally:
            writer.close()


class OwnHttpClientTest(unittest.IsolatedAsyncioTestCase):
    async def test_theSdksOwnClientWaitsForAnAnswerPastHttpxsDefault(self) -> None:
        slow = _SlowClusterApi(delaySeconds=7.0)
        await slow.async_start()
        self.addAsyncCleanup(slow.async_stop)
        client = Client(f"http://127.0.0.1:{slow.port}")
        self.addAsyncCleanup(client.async_close)
        jobs = await asyncio.wait_for(client.async_listJobs(), 60)
        self.assertEqual(list(jobs), [])


class WaitForStatusDeadlineAnswerTest(unittest.IsolatedAsyncioTestCase):
    async def test_aGatewayDeadlineAnswerAtTheEndOfTheWaitIsATimeout(self) -> None:
        requests: list[httpx.Request] = []

        async def async_handle(request: httpx.Request) -> httpx.Response:
            requests.append(request)
            # The gateway ends the read at the deadline it was sent, past the wait's end.
            await asyncio.sleep(1.2)
            return httpx.Response(
                504,
                json={
                    "error": {
                        "code": "DEADLINE_EXCEEDED",
                        "message": "Flow Server did not answer in time",
                        "request_id": "r-wait",
                        "retryable": True,
                    }
                },
            )

        async with httpx.AsyncClient(transport=httpx.MockTransport(async_handle)) as http:
            client = Client("https://cluster.example", http_client=http)
            job = Job(rootClient=client, jobId=_JOB_ID, appId=_APP_ID, jobType="async")
            with self.assertRaises(TimeoutError) as timedOut:
                await job.async_waitForStatus(targetStatus="STARTED", timeoutSeconds=1)
        self.assertIn(_JOB_ID, str(timedOut.exception))
        self.assertIsInstance(timedOut.exception.__cause__, ClusterApiError)
        (request,) = requests
        self.assertEqual(request.url.path, f"/v1/jobs/{_JOB_ID}")


class WaitForStatusPastTheCeilingTest(unittest.IsolatedAsyncioTestCase):
    async def test_aReadTheGatewayEndsAtItsCeilingIsPolledAgainWithinTheWait(self) -> None:
        # A read held to the cluster API's 90 s ceiling ends before a longer
        # wait does: the wait keeps the rest of its budget.
        answers = [
            httpx.Response(
                504,
                json=_envelope("DEADLINE_EXCEEDED", "flow server deadline exceeded", retryable=True),
            ),
            httpx.Response(200, json=_status("STARTED")),
        ]
        requests: list[httpx.Request] = []

        def handle(request: httpx.Request) -> httpx.Response:
            requests.append(request)
            return answers.pop(0)

        async with httpx.AsyncClient(transport=httpx.MockTransport(handle)) as http:
            client = Client("https://cluster.example", http_client=http)
            job = Job(rootClient=client, jobId=_JOB_ID, appId=_APP_ID, jobType="async")
            status = await job.async_waitForStatus(targetStatus="STARTED", timeoutSeconds=300)
        self.assertEqual(status.status, "STARTED")
        self.assertEqual(len(requests), 2)
        # Each read carried the ceiling, never the whole wait.
        self.assertEqual({r.headers[_TIMEOUT_HEADER] for r in requests}, {"90000"})


class WaitForStatusOwnReadTimeoutTest(unittest.IsolatedAsyncioTestCase):
    async def test_aReadTheSdkTimesOutWithBudgetLeftIsPolledAgainWithinTheWait(self) -> None:
        # The SDK's own read timeout is the 90 s ceiling, the instant the
        # gateway ends the read: it usually fires before the gateway's 504
        # arrives, and the wait keeps the rest of its budget all the same.
        requests: list[httpx.Request] = []

        def handle(request: httpx.Request) -> httpx.Response:
            requests.append(request)
            if len(requests) == 1:
                raise httpx.ReadTimeout("timed out", request=request)
            return httpx.Response(200, json=_status("STARTED"))

        async with httpx.AsyncClient(transport=httpx.MockTransport(handle)) as http:
            client = Client("https://cluster.example", http_client=http)
            job = Job(rootClient=client, jobId=_JOB_ID, appId=_APP_ID, jobType="async")
            status = await job.async_waitForStatus(
                targetStatus="STARTED", timeoutSeconds=300, pollIntervalSeconds=0.05
            )
        self.assertEqual((status.jobId, status.status), (_JOB_ID, "STARTED"))
        self.assertEqual(len(requests), 2)
        self.assertEqual({r.headers[_TIMEOUT_HEADER] for r in requests}, {"90000"})


class _SteppedWallClock:
    """The `time` module the SDK reads, with `time()` moved on by `advance`."""

    def __init__(self) -> None:
        self._offset = 0.0

    def advance(self, seconds: float) -> None:
        self._offset += seconds

    def time(self) -> float:
        return time.time() + self._offset

    def __getattr__(self, name: str):
        return getattr(time, name)


#: The opaque pin a 202 carries of the job the keyed call runs on (boundary design §11).
_IN_PROGRESS_JOB_PIN = "0b6f1e2a7c4d4e8f9a1b2c3d4e5f6a7b"


def _inProgress(jobPin: str | None = _IN_PROGRESS_JOB_PIN) -> tuple[int, dict]:
    """The gateway's 202 `CALL_IN_PROGRESS`, carrying `jobPin` as `job_pin` (none for None)."""
    body = _envelope(
        "CALL_IN_PROGRESS",
        "the call is still running; resend with the same idempotency_key",
        retryable=True,
    )
    if jobPin is not None:
        body["error"]["job_pin"] = jobPin
    return 202, body


_IN_PROGRESS = _inProgress()
_REPLY = (200, {"payload_base64": "CAE=", "payload_type_url": "", "payload_serialization_format": "PROTO"})
_UNAVAILABLE = (
    503,
    _envelope(
        "UNAVAILABLE",
        "the request reached the cluster API's ceiling before the call was sent; nothing was sent",
        retryable=True,
    ),
)


class _SteppedAsyncio:
    """The `asyncio` module the SDK reads, whose `sleep` records each pause and
    moves `clock` on by it instead of waiting."""

    def __init__(self, clock: _SteppedWallClock) -> None:
        self._clock = clock
        self.pauses: list[float] = []

    async def sleep(self, seconds: float) -> None:
        self.pauses.append(seconds)
        self._clock.advance(seconds)
        await asyncio.sleep(0)

    def __getattr__(self, name: str):
        return getattr(asyncio, name)


class KeyedCallInProgressTest(unittest.IsolatedAsyncioTestCase):
    """A keyed call past the cluster API's 90 s ceiling (boundary design §9, §11, §14).

    The real `Client` through a real `httpx.AsyncClient` on
    `httpx.MockTransport`, answering in order from `answers`; `clock` is the
    SDK module's `time`, moved by the test.
    """

    async def asyncSetUp(self) -> None:
        self.requests: list[httpx.Request] = []
        self.answers: list = []
        self.onRequest = None
        self.http = httpx.AsyncClient(transport=httpx.MockTransport(self._handle))
        self.client = Client("https://cluster.example", http_client=self.http)
        self.syncClient = SyncJobClient(rootClient=self.client, appId=_APP_ID)
        self.clock = _SteppedWallClock()
        self.stepped = _SteppedAsyncio(self.clock)
        realTime, realAsyncio = _actgraph_sdk_module.time, _actgraph_sdk_module.asyncio
        _actgraph_sdk_module.time = self.clock
        _actgraph_sdk_module.asyncio = self.stepped

        def restore() -> None:
            _actgraph_sdk_module.time = realTime
            _actgraph_sdk_module.asyncio = realAsyncio

        self.addCleanup(restore)

    async def asyncTearDown(self) -> None:
        await self.http.aclose()

    def _handle(self, request: httpx.Request) -> httpx.Response:
        """Answers `(status, body)`, `(status, body, headers)` or an `httpx.Response`
        as it is; an exception is raised as the transport's."""
        self.requests.append(request)
        if self.onRequest is not None:
            self.onRequest()
        answer = self.answers.pop(0)
        if isinstance(answer, httpx.Response):
            return answer
        if isinstance(answer, type) and issubclass(answer, Exception):
            raise answer("injected", request=request)
        status, body, *headers = answer
        return httpx.Response(status, json=body, headers=headers[0] if headers else None)

    def _bodies(self) -> list[dict]:
        return [json.loads(r.content) for r in self.requests]

    async def _async_keyedCall(self, **kwargs) -> bytes:
        return await self.syncClient.async_call(
            payload=b"\x08\x01",
            payloadTypeUrl=_TYPE_URL,
            idempotencyKey="order-1",
            **{"timeoutMs": 300_000, **kwargs},
        )

    async def test_aCallInProgressIsResentWithItsKeyAndTheTimeLeftUntilTheReply(self) -> None:
        self.answers = [_IN_PROGRESS, _IN_PROGRESS, _REPLY]
        # Each 202 comes after the request's 90 s ceiling.
        self.onRequest = lambda: self.clock.advance(90.0)

        reply = await self._async_keyedCall()

        self.assertEqual(reply, b"\x08\x01")
        bodies = self._bodies()
        self.assertEqual(len(bodies), 3)
        self.assertEqual({b["idempotency_key"] for b in bodies}, {"order-1"})
        # The first request carries no pin; every resend the one the 202 did.
        self.assertNotIn("expected_job_pin", bodies[0])
        self.assertEqual(
            [b.get("expected_job_pin") for b in bodies[1:]], [_IN_PROGRESS_JOB_PIN] * 2
        )
        # The time left to the one deadline fixed at the first attempt.
        timeouts = [b["timeout_ms"] for b in bodies]
        self.assertLessEqual(timeouts[0], 300_000)
        self.assertGreater(timeouts[0], 299_000)
        self.assertLessEqual(timeouts[1], timeouts[0] - 90_000)
        self.assertLessEqual(timeouts[2], timeouts[1] - 90_000)
        self.assertGreater(timeouts[2], 0)

    async def test_aCallStillInProgressWhenItsDeadlinePassesIsAnUnknownOutcome(self) -> None:
        self.answers = [_IN_PROGRESS]
        self.onRequest = lambda: self.clock.advance(120.0)

        with self.assertRaises(SyncCallOutcomeUnknownError) as raised:
            await self._async_keyedCall(timeoutMs=100_000)

        self.assertEqual(raised.exception.code, "OUTCOME_UNKNOWN")
        self.assertIs(raised.exception.retryable, False)
        # Nothing was resent once the deadline had passed.
        self.assertEqual(len(self.requests), 1)

    async def test_theGatewaysDeadlineOnAResendAfterA202IsAnUnknownOutcome(self) -> None:
        self.answers = [
            _IN_PROGRESS,
            (
                504,
                _envelope(
                    "DEADLINE_EXCEEDED",
                    "the deadline passed before the invocation was sent",
                    retryable=False,
                ),
            ),
        ]

        with self.assertRaises(SyncCallOutcomeUnknownError) as raised:
            await self._async_keyedCall()

        self.assertEqual(raised.exception.code, "OUTCOME_UNKNOWN")
        self.assertIsInstance(raised.exception.__cause__, ClusterApiError)
        self.assertEqual(len(self.requests), 2)

    async def test_aResendThatFailsRetryablyAfterA202IsResentWithItsKeyUntilTheReply(self) -> None:
        # The call runs on in the cluster: a resend that cannot connect, or is
        # rate limited, is resent after a pause, never reported as unsent.
        self.answers = [
            _IN_PROGRESS,
            httpx.ConnectError,
            (
                429,
                _envelope("RESOURCE_EXHAUSTED", "too many requests from 10.0.0.1", retryable=True),
                {"Retry-After": "1"},
            ),
            _REPLY,
        ]
        self.onRequest = lambda: self.clock.advance(90.0) if len(self.requests) == 1 else None

        reply = await self._async_keyedCall(timeoutMs=600_000)

        self.assertEqual(reply, b"\x08\x01")
        self.assertEqual(len(self.requests), 4)
        self.assertEqual({b["idempotency_key"] for b in self._bodies()}, {"order-1"})
        # 1 s after the connect failure; the 429's Retry-After (1 s), not the
        # doubled backoff (2 s), after it.
        self.assertEqual(self.stepped.pauses, [1.0, 1.0])
        # Each attempt waits for the gateway's answer within its 90 s ceiling
        # plus the margin, not the ten minutes left.
        for request in self.requests:
            self.assertLessEqual(request.extensions["timeout"]["read"], 90.0 + 15.0)

    async def test_aResendWhoseConnectionBreaksAfterSendingAfterA202IsResentUntilTheReply(self) -> None:
        # The 202 showed the call running: a resend that broke after it was
        # sent (a pod rolled under a held request) adds nothing unknown.
        self.answers = [_IN_PROGRESS, httpx.RemoteProtocolError, _REPLY]
        self.onRequest = lambda: self.clock.advance(90.0) if len(self.requests) == 1 else None

        reply = await self._async_keyedCall(timeoutMs=600_000)

        self.assertEqual(reply, b"\x08\x01")
        self.assertEqual(len(self.requests), 3)
        self.assertEqual({b["idempotency_key"] for b in self._bodies()}, {"order-1"})
        self.assertEqual(self.stepped.pauses, [1.0])

    async def test_aProxyServerErrorToAResendAfterA202IsResentUntilTheReply(self) -> None:
        # A plain-text 502 from something in front of the gateway is no
        # gateway answer about the call.
        self.answers = [
            _IN_PROGRESS,
            httpx.Response(502, text="<html>502 Bad Gateway</html>"),
            _REPLY,
        ]
        self.onRequest = lambda: self.clock.advance(90.0) if len(self.requests) == 1 else None

        reply = await self._async_keyedCall(timeoutMs=600_000)

        self.assertEqual(reply, b"\x08\x01")
        self.assertEqual(len(self.requests), 3)
        self.assertEqual({b["idempotency_key"] for b in self._bodies()}, {"order-1"})
        self.assertEqual(self.stepped.pauses, [1.0])

    async def test_theGatewaysOutcomeUnknownToAResendAfterA202IsRaisedAsItIs(self) -> None:
        # The gateway answers OUTCOME_UNKNOWN at the call's deadline: that ends the wait.
        self.answers = [
            _IN_PROGRESS,
            (504, _envelope("OUTCOME_UNKNOWN", "no reply before the deadline", retryable=False)),
        ]

        with self.assertRaises(SyncCallOutcomeUnknownError) as raised:
            await self._async_keyedCall()

        self.assertEqual((raised.exception.code, raised.exception.status), ("OUTCOME_UNKNOWN", 504))
        self.assertIsNone(raised.exception.__cause__)
        self.assertEqual(len(self.requests), 2)
        self.assertEqual(self.stepped.pauses, [])

    async def test_theGatewaysAnswerThatTheAppsJobChangedAfterA202IsAnUnknownOutcomeNotResent(
        self,
    ) -> None:
        # The resend named the 202's job; the app now resolves to another, so
        # the gateway sent nothing and answers 504 OUTCOME_UNKNOWN.
        self.answers = [
            _IN_PROGRESS,
            (
                504,
                _envelope(
                    "OUTCOME_UNKNOWN",
                    "the app's job changed while this keyed call was running; its outcome on "
                    "the earlier job is not known and it was not sent again",
                    retryable=False,
                ),
            ),
        ]
        self.onRequest = lambda: self.clock.advance(90.0) if len(self.requests) == 1 else None

        with self.assertRaises(SyncCallOutcomeUnknownError) as raised:
            await self._async_keyedCall(timeoutMs=600_000)

        self.assertEqual((raised.exception.code, raised.exception.status), ("OUTCOME_UNKNOWN", 504))
        self.assertIn("the app's job changed", raised.exception.message)
        self.assertEqual(len(self.requests), 2)
        self.assertEqual(self._bodies()[1]["expected_job_pin"], _IN_PROGRESS_JOB_PIN)
        self.assertEqual(self.stepped.pauses, [])

    async def test_thePinSurvivesRetryableUnavailableAnswersBetweenResends(self) -> None:
        # Between resends the cluster API answers 503 UNAVAILABLE, retryable,
        # twice: every resend after the 202 carries the 202's pin, the ones
        # after the refusals included. (The pin also lives outside the
        # attempt, so a ready-wait re-run could not drop it.)
        self.answers = [_IN_PROGRESS, _UNAVAILABLE, _UNAVAILABLE, _IN_PROGRESS, _REPLY]
        self.onRequest = lambda: self.clock.advance(90.0) if len(self.requests) in (1, 4) else None

        reply = await self._async_keyedCall(timeoutMs=900_000)

        self.assertEqual(reply, b"\x08\x01")
        bodies = self._bodies()
        self.assertEqual(len(bodies), 5)
        self.assertNotIn("expected_job_pin", bodies[0])
        self.assertEqual(
            [b.get("expected_job_pin") for b in bodies[1:]], [_IN_PROGRESS_JOB_PIN] * 4
        )

    async def test_a202WithNoValidPinOrAnotherPinIsAnInvalidResponse(self) -> None:
        cases = {
            "no job_pin": [_inProgress(None)],
            "not hex": [_inProgress("job-1")],
            "upper case": [_inProgress(_IN_PROGRESS_JOB_PIN.upper())],
            "a job id": [_inProgress("0b6f1e2a-7c4d-4e8f-9a1b-2c3d4e5f6a7b")],
            "another pin on a resend": [
                _IN_PROGRESS,
                _inProgress("9a8b7c6d5e4f4a3b8c2d1e0f9a8b7c6d"),
            ],
        }
        for name, answers in cases.items():
            with self.subTest(case=name):
                self.requests.clear()
                self.answers = list(answers)
                with self.assertRaises(ClusterApiError) as raised:
                    await self._async_keyedCall()
                self.assertNotIsInstance(raised.exception, SyncCallOutcomeUnknownError)
                self.assertEqual(
                    (raised.exception.code, raised.exception.status), ("INVALID_RESPONSE", 202)
                )
                self.assertEqual(len(self.requests), len(answers))

    async def test_aResendStillRefusedRetryablyWhenTheDeadlinePassesIsAnUnknownOutcome(self) -> None:
        self.answers = [_IN_PROGRESS] + [_UNAVAILABLE] * 200
        self.onRequest = lambda: self.clock.advance(90.0) if len(self.requests) == 1 else None

        with self.assertRaises(SyncCallOutcomeUnknownError) as raised:
            await self._async_keyedCall(timeoutMs=300_000)

        self.assertEqual(raised.exception.code, "OUTCOME_UNKNOWN")
        self.assertIn("UNAVAILABLE", raised.exception.message)
        self.assertIsInstance(raised.exception.__cause__, ClusterApiError)
        self.assertEqual(raised.exception.__cause__.code, "UNAVAILABLE")
        self.assertEqual({b["idempotency_key"] for b in self._bodies()}, {"order-1"})
        # 1 s doubling to at most 10 s, and never past the deadline: the
        # pauses fill the 210 s left after the 202.
        pauses = self.stepped.pauses
        self.assertEqual(pauses[:5], [1.0, 2.0, 4.0, 8.0, 10.0])
        self.assertLessEqual(max(pauses), 10.0)
        self.assertAlmostEqual(sum(pauses), 210.0, delta=1.0)
        self.assertEqual(len(self.requests), 1 + len(pauses))

    async def test_aNonRetryableAnswerToAResendAfterA202IsRaisedAsItIs(self) -> None:
        self.answers = [
            _IN_PROGRESS,
            (409, _envelope("FAILED_PRECONDITION", "the key's window has closed", retryable=False)),
        ]

        with self.assertRaises(ClusterApiError) as raised:
            await self._async_keyedCall()

        self.assertNotIsInstance(raised.exception, SyncCallOutcomeUnknownError)
        self.assertEqual((raised.exception.code, raised.exception.status), ("FAILED_PRECONDITION", 409))
        self.assertEqual(len(self.requests), 2)
        self.assertEqual(self.stepped.pauses, [])

    async def test_a202WithoutCallInProgressIsAnInvalidResponse(self) -> None:
        self.answers = [(202, {"accepted": True})]

        with self.assertRaises(ClusterApiError) as raised:
            await self._async_keyedCall()

        self.assertEqual((raised.exception.code, raised.exception.status), ("INVALID_RESPONSE", 202))
        self.assertEqual(len(self.requests), 1)

    async def test_anUnkeyedTimeoutPastTheCeilingIsRefusedBeforeSending(self) -> None:
        asyncClient = AsyncJobClient(rootClient=self.client, appId=_APP_ID)
        refusals = {
            "call": lambda: self.syncClient.async_call(
                payload=b"\x08\x01", payloadTypeUrl=_TYPE_URL, timeoutMs=90_001
            ),
            "call by absolute deadline": lambda: self.syncClient.async_call(
                payload=b"\x08\x01",
                payloadTypeUrl=_TYPE_URL,
                deadlineTsUnixMs=int(time.time() * 1000) + 120_000,
            ),
            "inject": lambda: asyncClient.async_injectMessage(
                payload=b"\x08\x01", payloadTypeUrl=_TYPE_URL, timeoutMs=90_001
            ),
        }
        for name, call in refusals.items():
            with self.subTest(call=name):
                with self.assertRaises(ValueError) as raised:
                    await call()
                self.assertEqual(
                    str(raised.exception),
                    "timeout_ms above 90000 needs an idempotency_key: a request is held at most 90 s",
                )
        self.assertEqual(self.requests, [])
        # 90 s itself, and a keyed call of any length, are sent.
        self.answers = [_REPLY, _REPLY]
        await self.syncClient.async_call(
            payload=b"\x08\x01", payloadTypeUrl=_TYPE_URL, timeoutMs=90_000
        )
        await self._async_keyedCall(timeoutMs=600_000)
        self.assertEqual([b["timeout_ms"] for b in self._bodies()][0], 90_000)
        self.assertEqual(len(self.requests), 2)


class LifecycleRequestTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.requests: list[httpx.Request] = []
        self.answer = lambda request: httpx.Response(200, json={"jobs": []})
        self.http = httpx.AsyncClient(transport=httpx.MockTransport(self._handle))

    async def asyncTearDown(self) -> None:
        await self.http.aclose()

    def _handle(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        return self.answer(request)

    async def test_theClientsTimeoutIsSentAsTheTimeoutHeader(self) -> None:
        client = Client("https://cluster.example", http_client=self.http, timeout_seconds=2)
        await client.async_listJobs()
        (request,) = self.requests
        self.assertEqual(request.headers[_TIMEOUT_HEADER], "2000")
        self.assertEqual(request.extensions["timeout"]["read"], 17.0)

    async def test_withoutATimeoutTheRequestCeilingIsSent(self) -> None:
        # The cluster API holds a request at most 90 s (boundary design §9):
        # with no client deadline, every lifecycle request carries that.
        async with httpx.AsyncClient(
            transport=httpx.MockTransport(self._handle), timeout=10
        ) as http:
            client = Client("https://cluster.example", http_client=http)
            await client.async_listJobs()
        (request,) = self.requests
        self.assertEqual(request.headers[_TIMEOUT_HEADER], "90000")
        self.assertEqual(request.extensions["timeout"]["read"], 105.0)

    async def test_aTimeoutAboveTheCeilingIsAcceptedAndEachRequestHeldToIt(self) -> None:
        client = Client("https://cluster.example", http_client=self.http, timeout_seconds=300)
        await client.async_listJobs()
        (request,) = self.requests
        self.assertEqual(request.headers[_TIMEOUT_HEADER], "90000")

    def test_aTimeoutThatIsNotPositiveIsRefused(self) -> None:
        for value in (0, -1):
            with self.assertRaises(ValueError):
                Client("https://cluster.example", http_client=self.http, timeout_seconds=value)

    async def test_submitWithoutStartJobStartsNothing(self) -> None:
        self.answer = lambda request: (
            httpx.Response(200, json={"job_id": _JOB_ID, "state": "SUBMITTED"})
            if request.method == "POST"
            else httpx.Response(200, json={"jobs": [_listedJob(_JOB_ID, "SUBMITTED")]})
        )
        client = Client("https://cluster.example", http_client=self.http)
        info = await client.async_submitJob(
            owner="owner@example.com",
            serializedDag=b"\x0a\x01x",
            capabilityToken="cap-token",
            appId="app-1",
        )
        self.assertEqual(info.status, "SUBMITTED")
        self.assertEqual(
            [(r.method, r.url.path) for r in self.requests],
            [("POST", "/v1/jobs"), ("GET", "/v1/jobs")],
        )

    async def test_submitWithStartJobStartsTheJobBeforeTheReadBack(self) -> None:
        statuses = iter(["CREATED", "STARTED"])

        def answer(request: httpx.Request) -> httpx.Response:
            if request.url.path == "/v1/jobs" and request.method == "POST":
                return httpx.Response(200, json={"job_id": _JOB_ID, "state": "SUBMITTED"})
            if request.url.path == f"/v1/jobs/{_JOB_ID}":
                return httpx.Response(200, json=_status(next(statuses)))
            if request.url.path.endswith(":start"):
                return httpx.Response(200, json={"job_id": _JOB_ID})
            return httpx.Response(200, json={"jobs": [_listedJob(_JOB_ID, "STARTED")]})

        self.answer = answer
        client = Client("https://cluster.example", http_client=self.http)
        info = await client.async_submitJob(
            owner="owner@example.com",
            serializedDag=b"\x0a\x01x",
            capabilityToken="cap-token",
            appId="app-1",
            startJob=True,
            debugHoldSeconds=30,
        )
        self.assertEqual(info.status, "STARTED")
        self.assertEqual(
            [(r.method, r.url.path) for r in self.requests],
            [
                ("POST", "/v1/jobs"),
                ("GET", f"/v1/jobs/{_JOB_ID}"),
                ("POST", f"/v1/jobs/{_JOB_ID}:start"),
                ("GET", f"/v1/jobs/{_JOB_ID}"),
                ("GET", "/v1/jobs"),
            ],
        )
        self.assertEqual(
            json.loads(self.requests[2].content), {"enable_debug": False, "debug_hold_seconds": 30}
        )

    async def test_debugOptionsWithoutAStartOrANegativeHoldAreRefusedBeforeARequest(self) -> None:
        client = Client("https://cluster.example", http_client=self.http)
        submit = dict(
            owner="owner@example.com",
            serializedDag=b"\x0a\x01x",
            capabilityToken="cap-token",
            appId="app-1",
        )
        for kwargs in ({"enableDebug": True}, {"debugHoldSeconds": 30}):
            with self.subTest(kwargs=kwargs):
                with self.assertRaises(ValueError):
                    await client.async_submitJob(**submit, **kwargs)
        with self.assertRaises(ValueError):
            await client.async_submitJob(**submit, startJob=True, debugHoldSeconds=-1)
        with self.assertRaises(ValueError):
            await client.async_startJob(jobId=_JOB_ID, debugHoldSeconds=-1)
        self.assertEqual(self.requests, [])

    async def test_startSendsOneStartWithItsBody(self) -> None:
        self.answer = lambda request: httpx.Response(200, json={"job_id": _JOB_ID})
        client = Client("https://cluster.example", http_client=self.http)
        self.assertIsNone(await client.async_startJob(jobId=_JOB_ID, enableDebug=True))
        self.assertIsNone(await client.async_startJob(jobId=_JOB_ID, debugHoldSeconds=0))
        self.assertEqual(
            [(r.method, r.url.path, json.loads(r.content)) for r in self.requests],
            [
                ("POST", f"/v1/jobs/{_JOB_ID}:start", {"enable_debug": True, "debug_hold_seconds": 3600}),
                ("POST", f"/v1/jobs/{_JOB_ID}:start", {"enable_debug": False, "debug_hold_seconds": 0}),
            ],
        )
        # A start that broke after it was sent may have started the job.
        def broken(request: httpx.Request) -> httpx.Response:
            raise httpx.ReadTimeout("injected transport failure", request=request)

        self.answer = broken
        with self.assertRaises(SyncCallOutcomeUnknownError):
            await client.async_startJob(jobId=_JOB_ID)

    async def test_deleteIsOnePostAndItsOutcomeMayBeUnknown(self) -> None:
        self.answer = lambda request: httpx.Response(200, json={"job_id": _JOB_ID})
        client = Client("https://cluster.example", http_client=self.http)
        self.assertEqual(await client.async_deleteJob(jobId=_JOB_ID), DeleteResult(jobId=_JOB_ID))
        job = Job(rootClient=client, jobId=_JOB_ID, appId=_APP_ID, jobType="async")
        self.assertEqual(await job.async_delete(), DeleteResult(jobId=_JOB_ID))
        self.assertEqual(
            [(r.method, r.url.path) for r in self.requests],
            [("POST", f"/v1/jobs/{_JOB_ID}:delete")] * 2,
        )

        def broken(request: httpx.Request) -> httpx.Response:
            raise httpx.ReadTimeout("injected transport failure", request=request)

        self.answer = broken
        with self.assertRaises(SyncCallOutcomeUnknownError):
            await client.async_deleteJob(jobId=_JOB_ID)


class DataPlaneCallTest(unittest.IsolatedAsyncioTestCase):
    """The invoke and inject bodies, their deadlines, and the `JOB_NOT_STARTED` retry."""

    async def asyncSetUp(self) -> None:
        self.requests: list[httpx.Request] = []
        # When each request arrived, in unix ms.
        self.arrivalsMs: list[int] = []
        self.answers: list = []
        self.http = httpx.AsyncClient(transport=httpx.MockTransport(self._handle))
        self.client = Client("https://cluster.example", http_client=self.http, timeout_seconds=2)

    async def asyncTearDown(self) -> None:
        await self.http.aclose()

    def _handle(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        self.arrivalsMs.append(int(time.time() * 1000))
        status, body = self.answers.pop(0) if len(self.answers) > 1 else self.answers[0]
        return httpx.Response(status, json=body)

    _NOT_STARTED = (409, _envelope("JOB_NOT_STARTED", "the app's job is not started yet", retryable=True))
    _INJECTED = (200, {"accepted": True, "trace_id": "t-1"})
    _INVOKED = (200, {"payload_base64": "CAE=", "payload_type_url": "", "payload_serialization_format": "PROTO"})

    async def test_callAndInjectSendTheSameBodyToTheAppsRoutes(self) -> None:
        self.answers = [self._INVOKED]
        reply = await SyncJobClient(rootClient=self.client, appId=_APP_ID).async_call(
            payload=b"\x08\x01",
            payloadTypeUrl=_TYPE_URL,
            payloadSerializationFormat=int(opnet_types_pb2.OpNetPayloadType.JSON),
            timeoutMs=1500,
        )
        self.assertEqual(reply, b"\x08\x01")
        self.answers = [self._INJECTED]
        deadline = int(time.time() * 1000) + 60_000
        injected = await AsyncJobClient(rootClient=self.client, appId=_APP_ID).async_injectMessage(
            payload=b"\x08\x01",
            payloadTypeUrl=_TYPE_URL,
            payloadSerializationFormat=int(opnet_types_pb2.OpNetPayloadType.JSON),
            deadlineTsUnixMs=deadline,
            timeoutMs=1500,
        )
        self.assertEqual(injected, InjectResult(accepted=True, traceId="t-1"))

        invoke, inject = self.requests
        self.assertEqual(
            (invoke.url.path, inject.url.path),
            (f"/v1/apps/{_APP_ID}:invoke", f"/v1/apps/{_APP_ID}:inject"),
        )
        body = {
            "payload_base64": "CAE=",
            "payload_type_url": _TYPE_URL,
            "payload_serialization_format": "JSON",
            "timeout_ms": 1500,
        }
        self.assertEqual(json.loads(invoke.content), body)
        injectBody = json.loads(inject.content)
        # With an absolute deadline, `timeout_ms` is the time left to it, and
        # the deadline itself is never sent (boundary design §9).
        self.assertEqual({**injectBody, "timeout_ms": 0}, {**body, "timeout_ms": 0})
        self.assertGreater(injectBody["timeout_ms"], 59_000)
        for request in (invoke, inject):
            # The body is the deadline, not the client's lifecycle header.
            self.assertNotIn(_TIMEOUT_HEADER, request.headers)
        # The SDK waits the call's own time plus its margin.
        self.assertGreater(invoke.extensions["timeout"]["read"], 15.0)
        self.assertLessEqual(invoke.extensions["timeout"]["read"], 16.5)
        self.assertGreater(inject.extensions["timeout"]["read"], 74.0)

    async def test_anAbsoluteDeadlineIsTheDeadlineNotTheDefaultTimeout(self) -> None:
        # main's shape: `timeoutMs` (60 s by default) applies only when no
        # absolute deadline is given.
        self.answers = [self._INVOKED]
        deadline = int(time.time() * 1000) + 90_000
        await SyncJobClient(rootClient=self.client, appId=_APP_ID).async_call(
            payload=b"\x08\x01", payloadTypeUrl=_TYPE_URL, deadlineTsUnixMs=deadline
        )
        (request,) = self.requests
        sent = json.loads(request.content)
        self.assertNotIn("deadline_unix_ms", sent)
        self.assertGreater(sent["timeout_ms"], 89_000)
        self.assertLessEqual(sent["timeout_ms"], 90_000)
        self.assertGreater(request.extensions["timeout"]["read"], 104.0)

    async def test_anEarlierAbsoluteDeadlineBoundsTheWait(self) -> None:
        self.answers = [self._INVOKED]
        await SyncJobClient(rootClient=self.client, appId=_APP_ID).async_call(
            payload=b"\x08\x01",
            payloadTypeUrl=_TYPE_URL,
            deadlineTsUnixMs=int(time.time() * 1000) + 100,
            timeoutMs=60_000,
        )
        self.assertLessEqual(self.requests[0].extensions["timeout"]["read"], 15.2)

    async def test_aFormatTheWireDoesNotCarryIsRefusedBeforeARequest(self) -> None:
        self.answers = [self._INJECTED]
        for value, error in (
            (int(opnet_types_pb2.OpNetPayloadType.SERIALIZATION_FORMAT_UNSPECIFIED), ValueError),
            (55, ValueError),
            ("PROTO", TypeError),
        ):
            with self.subTest(value=value):
                with self.assertRaises(error):
                    await self.client.async_injectMessage(
                        appId=_APP_ID,
                        payload=b"x",
                        payloadTypeUrl=_TYPE_URL,
                        payloadSerializationFormat=value,
                    )
        self.assertEqual(self.requests, [])

    async def test_jobNotStartedIsRaisedAtOnceWithoutAReadyWait(self) -> None:
        self.answers = [self._NOT_STARTED]
        with self.assertRaises(ClusterApiError) as raised:
            await self.client.async_injectMessage(appId=_APP_ID, payload=b"x", payloadTypeUrl=_TYPE_URL)
        self.assertEqual(raised.exception.code, "JOB_NOT_STARTED")
        self.assertEqual(len(self.requests), 1)

    async def test_jobNotStartedIsRetriedUntilTheJobStarts(self) -> None:
        for name, answer, call in (
            (
                "inject",
                self._INJECTED,
                lambda: self.client.async_injectMessage(
                    appId=_APP_ID, payload=b"x", payloadTypeUrl=_TYPE_URL, readyWaitSeconds=10
                ),
            ),
            (
                "invoke",
                self._INVOKED,
                lambda: SyncJobClient(rootClient=self.client, appId=_APP_ID).async_call(
                    payload=b"x", payloadTypeUrl=_TYPE_URL, readyWaitSeconds=10
                ),
            ),
        ):
            with self.subTest(call=name):
                self.requests.clear()
                self.answers = [self._NOT_STARTED, self._NOT_STARTED, answer]
                await call()
                self.assertEqual(len(self.requests), 3)

    async def test_jobNotStartedIsRaisedOnceTheReadyWaitRunsOut(self) -> None:
        self.answers = [self._NOT_STARTED]
        began = time.monotonic()
        with self.assertRaises(ClusterApiError) as raised:
            await SyncJobClient(rootClient=self.client, appId=_APP_ID).async_call(
                payload=b"x", payloadTypeUrl=_TYPE_URL, readyWaitSeconds=1.0
            )
        self.assertEqual(raised.exception.code, "JOB_NOT_STARTED")
        self.assertGreaterEqual(time.monotonic() - began, 1.0)
        self.assertGreaterEqual(len(self.requests), 3)

    def _impliedDeadlinesMs(self) -> list[int]:
        """Each request's deadline as the gateway takes it: arrival plus `timeout_ms`.

        The body carries no absolute deadline (boundary design §9). The SDK
        computes `timeout_ms` just before sending, so each value is its fixed
        deadline, later only by the time the request took to arrive.
        """
        return [
            arrivedMs + json.loads(request.content)["timeout_ms"]
            for request, arrivedMs in zip(self.requests, self.arrivalsMs)
        ]

    def _assertNoAbsoluteDeadlineSent(self) -> None:
        for request in self.requests:
            self.assertNotIn("deadline_unix_ms", json.loads(request.content))

    def _callsWithKey(self, key, *, readyWaitSeconds: float = 0.0, **extra):
        """The three public entry points, each sending one invoke or inject with `key`."""
        syncClient = SyncJobClient(rootClient=self.client, appId=_APP_ID)
        asyncClient = AsyncJobClient(rootClient=self.client, appId=_APP_ID)
        common = dict(
            payload=b"x",
            payloadTypeUrl=_TYPE_URL,
            readyWaitSeconds=readyWaitSeconds,
            idempotencyKey=key,
            **extra,
        )
        return (
            (
                "SyncJobClient.async_call",
                self._INVOKED,
                lambda: syncClient.async_call(**common),
            ),
            (
                "Client.async_injectMessage",
                self._INJECTED,
                lambda: self.client.async_injectMessage(appId=_APP_ID, **common),
            ),
            (
                "AsyncJobClient.async_injectMessage",
                self._INJECTED,
                lambda: asyncClient.async_injectMessage(**common),
            ),
        )

    async def test_anIdempotencyKeyOutsideTheGatewaysBoundIsRefusedBeforeARequest(self) -> None:
        badKeys = {
            "empty": ("", "1 to 256 bytes"),
            "257 bytes": ("k" * 257, "1 to 256 bytes"),
            # 129 characters, 258 bytes: the bound is on bytes, not characters.
            "258 bytes of two-byte characters": ("\u00e9" * 129, "1 to 256 bytes"),
            "a lone surrogate": ("\ud800", "valid UTF-8"),
            "bytes": (b"k", "str or None"),
            "an int": (7, "str or None"),
        }
        for name, (key, expected) in badKeys.items():
            for call, answer, send in self._callsWithKey(key):
                with self.subTest(key=name, call=call):
                    self.answers = [answer]
                    with self.assertRaises(ValueError) as raised:
                        await send()
                    self.assertIn("idempotencyKey", str(raised.exception))
                    self.assertIn(expected, str(raised.exception))
        self.assertEqual(self.requests, [])

    async def test_anIdempotencyKeyAtTheBoundIsSentAsIdempotencyKey(self) -> None:
        # 128 two-byte characters: exactly 256 bytes of UTF-8.
        longest = "\u00e9" * 128
        self.assertEqual(len(longest.encode("utf-8")), 256)
        for key in (longest, "k"):
            for call, answer, send in self._callsWithKey(key):
                with self.subTest(key=len(key), call=call):
                    self.requests.clear()
                    self.answers = [answer]
                    await send()
                    (request,) = self.requests
                    self.assertEqual(json.loads(request.content)["idempotency_key"], key)
        # Without a key the body carries no such field, not a null.
        self.requests.clear()
        for call, answer, send in self._callsWithKey(None):
            self.answers = [answer]
            await send()
        self.assertEqual(len(self.requests), 3)
        for request in self.requests:
            self.assertNotIn("idempotency_key", json.loads(request.content))

    async def test_aNonFiniteReadyWaitIsRefusedBeforeARequest(self) -> None:
        # inf would never end the ready-wait (and overflows the keyed
        # deadline); NaN slips past `< 0`. Both are refused, keyed or not.
        for value in (float("inf"), float("nan")):
            for key in ("order-46", None):
                for call, answer, send in self._callsWithKey(key, readyWaitSeconds=value):
                    with self.subTest(readyWaitSeconds=value, keyed=key is not None, call=call):
                        self.answers = [answer]
                        with self.assertRaises(ValueError) as raised:
                            await send()
                        self.assertIn("readyWaitSeconds", str(raised.exception))
        self.assertEqual(self.requests, [])

    async def test_everyReadyWaitRetryCarriesTheSameIdempotencyKey(self) -> None:
        # A `JOB_NOT_STARTED` retry is the same logical call: the body is
        # rebuilt per attempt, the key is not.
        for call, answer, send in self._callsWithKey("order-42", readyWaitSeconds=10):
            with self.subTest(call=call):
                self.requests.clear()
                self.answers = [self._NOT_STARTED, self._NOT_STARTED, answer]
                await send()
                self.assertEqual(
                    [json.loads(r.content)["idempotency_key"] for r in self.requests],
                    ["order-42"] * 3,
                )

    async def test_aKeyedCallSendsTheTimeLeftToOneDeadlineOnEveryReadyWaitAttempt(self) -> None:
        # With a key, the deadline is fixed once, before the first attempt, as
        # the ready-wait plus `timeoutMs`: it is also the key's replay window,
        # so a `JOB_NOT_STARTED` retry must not move it. Each attempt sends
        # only `timeout_ms`, the time left to it, which shrinks.
        for call, answer, send in self._callsWithKey("order-43", readyWaitSeconds=10):
            with self.subTest(call=call):
                self.requests.clear()
                self.arrivalsMs.clear()
                self.answers = [self._NOT_STARTED, self._NOT_STARTED, answer]
                before = int(time.time() * 1000)
                await send()
                bodies = [json.loads(r.content) for r in self.requests]
                self.assertEqual(len(bodies), 3)
                self._assertNoAbsoluteDeadlineSent()
                # One deadline: each attempt's arrival plus its `timeout_ms`
                # lands on it, give or take its time in flight.
                deadlines = self._impliedDeadlinesMs()
                self.assertLessEqual(max(deadlines) - min(deadlines), 1_000, deadlines)
                # The 10 s ready-wait plus the default `timeoutMs`, 60 s, from
                # just before the first attempt.
                self.assertGreaterEqual(min(deadlines), before + 10_000 + 60_000)
                self.assertLessEqual(max(deadlines), before + 10_000 + 60_000 + 1_000)
                timeouts = [body["timeout_ms"] for body in bodies]
                self.assertLessEqual(timeouts[0], 10_000 + 60_000)
                self.assertLess(timeouts[2], timeouts[0])

    async def test_aKeyedCallStillHasItsTimeoutAfterTheJobStartsLateInTheReadyWait(self) -> None:
        # The job is not started for about 2 s of a 5 s ready-wait, and the
        # call's own timeout is 1 s. The deadline, fixed before the first
        # attempt, is the ready-wait plus the timeout, so it has not passed
        # when the job starts: every attempt carries the same deadline, none
        # of them after it, and the call succeeds.
        for call, answer, send in self._callsWithKey(
            "order-45", readyWaitSeconds=5, timeoutMs=1_000
        ):
            with self.subTest(call=call):
                self.requests.clear()
                self.arrivalsMs.clear()
                # Five refusals, half a second apart: about 2 s not started.
                self.answers = [self._NOT_STARTED] * 5 + [answer]
                before = int(time.time() * 1000)
                await send()
                bodies = [json.loads(r.content) for r in self.requests]
                self.assertEqual(len(bodies), 6)
                self.assertGreaterEqual(self.arrivalsMs[-1] - before, 2_000)
                self._assertNoAbsoluteDeadlineSent()
                deadlines = self._impliedDeadlinesMs()
                self.assertLessEqual(max(deadlines) - min(deadlines), 1_000, deadlines)
                deadline = min(deadlines)
                self.assertGreaterEqual(deadline, before + 5_000 + 1_000)
                for arrivedMs in self.arrivalsMs:
                    self.assertLess(arrivedMs, deadline)
                # The attempt the started job answered still had at least
                # the call's own timeout left.
                self.assertGreaterEqual(bodies[-1]["timeout_ms"], 1_000)

    async def test_anAbsoluteDeadlineAlreadyPassedIsRefusedWithNothingSent(self) -> None:
        # The wire carries only the time left, so the SDK refuses a passed
        # deadline itself, as the gateway refuses one that passes before it
        # sends: retryable without a key, not with one.
        for key, retryable in (("order-47", False), (None, True)):
            for call, answer, send in self._callsWithKey(
                key, deadlineTsUnixMs=int(time.time() * 1000) - 1_000
            ):
                with self.subTest(key=key, call=call):
                    self.requests.clear()
                    self.answers = [answer]
                    with self.assertRaises(ClusterApiError) as raised:
                        await send()
                    self.assertEqual(
                        (raised.exception.code, raised.exception.status, raised.exception.retryable),
                        ("DEADLINE_EXCEEDED", 504, retryable),
                    )
                    self.assertEqual(self.requests, [])

    async def test_anAbsoluteDeadlineShorterThanTheReadyWaitEndsIt(self) -> None:
        # The ready-wait is 5 s; the caller's deadline is 1.5 s away. The
        # retry stops at the deadline and raises the last `JOB_NOT_STARTED`;
        # no attempt is sent once the deadline has passed. Keyed or not.
        for key in ("order-46", None):
            for index in range(3):
                deadline = int(time.time() * 1000) + 1_500
                call, _, send = self._callsWithKey(
                    key, readyWaitSeconds=5, deadlineTsUnixMs=deadline
                )[index]
                with self.subTest(key=key, call=call):
                    self.requests.clear()
                    self.arrivalsMs.clear()
                    self.answers = [self._NOT_STARTED]
                    began = time.monotonic()
                    with self.assertRaises(ClusterApiError) as raised:
                        await send()
                    elapsed = time.monotonic() - began
                    self.assertEqual(raised.exception.code, "JOB_NOT_STARTED")
                    self.assertGreaterEqual(len(self.requests), 2)
                    self._assertNoAbsoluteDeadlineSent()
                    for impliedMs, arrivedMs in zip(self._impliedDeadlinesMs(), self.arrivalsMs):
                        # `timeout_ms` is the time left to the caller's deadline.
                        self.assertGreaterEqual(impliedMs, deadline)
                        self.assertLessEqual(impliedMs, deadline + 1_000)
                        self.assertLess(arrivedMs, deadline)
                    # Ended by the deadline, well before the 5 s ready-wait.
                    self.assertGreaterEqual(elapsed, 1.0)
                    self.assertLess(elapsed, 4.0)

    async def test_anUnkeyedCallTakesItsTimeoutAfreshOnEveryReadyWaitAttempt(self) -> None:
        for call, answer, send in self._callsWithKey(None, readyWaitSeconds=10):
            with self.subTest(call=call):
                self.requests.clear()
                self.answers = [self._NOT_STARTED, self._NOT_STARTED, answer]
                await send()
                bodies = [json.loads(r.content) for r in self.requests]
                self.assertEqual(len(bodies), 3)
                for body in bodies:
                    self.assertNotIn("deadline_unix_ms", body)
                    self.assertEqual(body["timeout_ms"], 60_000)

    async def test_aKeyedCallSendsTheTimeLeftToTheCallersAbsoluteDeadline(self) -> None:
        deadline = int(time.time() * 1000) + 60_000
        syncClient = SyncJobClient(rootClient=self.client, appId=_APP_ID)
        common = dict(
            payload=b"x",
            payloadTypeUrl=_TYPE_URL,
            deadlineTsUnixMs=deadline,
            timeoutMs=1_000,
            readyWaitSeconds=10,
            idempotencyKey="order-44",
        )
        for call, answer, send in (
            ("invoke", self._INVOKED, lambda: syncClient.async_call(**common)),
            (
                "inject",
                self._INJECTED,
                lambda: self.client.async_injectMessage(appId=_APP_ID, **common),
            ),
        ):
            with self.subTest(call=call):
                self.requests.clear()
                self.arrivalsMs.clear()
                self.answers = [self._NOT_STARTED, answer]
                await send()
                self.assertEqual(len(self.requests), 2)
                self._assertNoAbsoluteDeadlineSent()
                for impliedMs in self._impliedDeadlinesMs():
                    self.assertGreaterEqual(impliedMs, deadline)
                    self.assertLessEqual(impliedMs, deadline + 1_000)

    async def test_noOtherRefusalIsRetried(self) -> None:
        self.answers = [(409, _envelope("FAILED_PRECONDITION", "not running", retryable=False))]
        with self.assertRaises(ClusterApiError):
            await self.client.async_injectMessage(
                appId=_APP_ID, payload=b"x", payloadTypeUrl=_TYPE_URL, readyWaitSeconds=10
            )
        self.answers = [(503, _envelope("UNAVAILABLE", "opnet down", retryable=True))]
        with self.assertRaises(ClusterApiError):
            await self.client.async_injectMessage(
                appId=_APP_ID, payload=b"x", payloadTypeUrl=_TYPE_URL, readyWaitSeconds=10
            )
        self.assertEqual(len(self.requests), 2)


class OperatorImportWithoutHttpxTest(unittest.TestCase):
    """`lumesof.actgraph` is the operator and graph surface too; their images carry no httpx.

    A child process whose import system refuses `httpx` imports the surface an
    operator image imports. A module-level `import httpx` in the SDK would
    fail it.
    """

    def test_theOperatorSurfaceImportsWithoutHttpx(self) -> None:
        script = """
import sys

class _NoHttpx:
    def find_spec(self, name, path=None, target=None):
        if name == "httpx" or name.startswith("httpx."):
            raise ModuleNotFoundError(f"No module named {name!r}", name=name)
        return None

sys.meta_path.insert(0, _NoHttpx())
from lumesof.actgraph import Graph, Operator, operator_ports
import lumesof.actgraph as actgraph
print("imported", Operator.__name__, Graph.__name__, actgraph.Client.__name__)
try:
    actgraph.Client("https://cluster.example")
except ModuleNotFoundError as exc:
    print("client needs", exc.name)
"""
        completed = subprocess.run(
            [sys.executable, "-c", script],
            capture_output=True,
            text=True,
            env=dict(os.environ, PYTHONPATH=os.pathsep.join(sys.path)),
            check=False,
        )
        self.assertEqual(completed.returncode, 0, msg=completed.stderr)
        self.assertEqual(
            completed.stdout.splitlines(),
            ["imported Operator Graph Client", "client needs httpx"],
        )



class OwnHttpClientKeepAliveTest(unittest.IsolatedAsyncioTestCase):
    async def test_theSdksOwnClientDropsIdleConnectionsBeforeTheGatewayClosesThem(self) -> None:
        # httpx's 5 s default equals uvicorn's keep-alive and races it: a request
        # sent on a connection the gateway is closing fails with a read error.
        client = actgraph.Client("https://cluster-api.example.com")
        try:
            pool = client._http._transport._pool
            self.assertEqual(pool._keepalive_expiry, _actgraph_sdk_module.POOL_KEEPALIVE_EXPIRY_SECONDS)
            self.assertGreater(pool._keepalive_expiry, 5.0)
        finally:
            await client.async_close()

if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    unittest.main()
