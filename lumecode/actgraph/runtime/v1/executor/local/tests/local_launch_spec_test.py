"""Unit tests for the local launch-spec renderer.

Several of these are regression guards rather than behaviour tests. They exist
because the invariants they pin look like tidiness -- an argv that could be
sorted, a flag that could be defaulted, a spelling that could be centralized --
and each one, if "simplified", breaks the backend in a way no other test here
would notice.
"""

from __future__ import annotations

import os
import unittest

from lumecode.actgraph.runtime.v1.executor.kubernetes import kubernetes_identity
from lumecode.actgraph.runtime.v1.executor.local import local_launch_spec
from lumecode.actgraph.runtime.v1.executor.local.docker_api import ContainerRunSpec
from lumecode.actgraph.runtime.v1.executor.local.local_launch_spec import (
    LocalExecutorConfig,
    LocalWorkloadValidationError,
)
from lumecode.actgraph.runtime.v1.executor.local.tests import local_workload_fixtures
from lumecode.actgraph.runtime.v1.flow_server import kubernetes_launch

_ROOT = "/tmp/local-executor-spec-test"


class SharedSpellingTests(unittest.TestCase):
    """The values this package restates must equal the ones it restates *from*.

    The library deliberately imports nothing from `executor/kubernetes/` or from
    Flow Server, so these constants are copies. A copy that drifts produces a
    sidecar that binds the wrong socket or a validator that accepts a workload
    the sidecar will refuse, and neither side's own tests would notice. The
    imports are here, in the test, precisely so the production dependency stays
    absent.
    """

    def test_podContractMountPathMatchesKubernetesIdentity(self) -> None:
        self.assertEqual(
            local_launch_spec.EXPECTED_OPNET_MOUNT_PATH,
            kubernetes_identity.OPNET_VOLUME_MOUNT_PATH,
        )

    def test_fixtureSocketTargetMatchesKubernetesIdentity(self) -> None:
        self.assertEqual(
            local_workload_fixtures.OPNET_SOCKET_TARGET,
            kubernetes_identity.OPNET_SOCKET_TARGET,
        )

    def test_sidecarFlagNamesMatchFlowServersRendering(self) -> None:
        rendered = kubernetes_launch.buildSidecarArgv(
            nodeId="n",
            sidecarJobId="j",
            opnetControllerTarget="tcp://ctl:1",
            nodeControlTarget="tcp://node:2",
            dataPlaneTarget="tcp://node:2",
            opnetPortSpecs=["in:1"],
        )
        joined = " ".join(rendered)
        self.assertIn(f"{local_launch_spec.SIDECAR_FLAG_BIND}=", joined)
        self.assertIn(f"{local_launch_spec.SIDECAR_FLAG_OPNET_PORTS}=", joined)

    def test_nodeBindTokenFlagMatchesTheKubernetesRendering(self) -> None:
        self.assertEqual(
            local_launch_spec.SIDECAR_FLAG_NODE_BIND_TOKEN_PATH,
            kubernetes_identity.SIDECAR_FLAG_NODE_BIND_TOKEN_PATH,
        )

    def test_flowServerSocketTargetIsParameterizable(self) -> None:
        """The one flag the local backend rewrites is a parameter upstream too.

        Without this the local backend would have to string-edit a value Flow
        Server hardcoded, which is exactly the coupling the parameter removes.
        """
        rendered = kubernetes_launch.buildSidecarArgv(
            nodeId="n",
            sidecarJobId="j",
            opnetControllerTarget="tcp://ctl:1",
            nodeControlTarget="tcp://node:2",
            dataPlaneTarget="tcp://node:2",
            opnetPortSpecs=["in:1"],
            socketTarget="unix:///tmp/elsewhere/sidecar.sock",
        )
        self.assertIn(
            f"{local_launch_spec.SIDECAR_FLAG_BIND}=unix:///tmp/elsewhere/sidecar.sock",
            rendered,
        )
        self.assertEqual(
            kubernetes_launch.buildOperatorArgv(
                socketTarget="unix:///tmp/elsewhere/sidecar.sock"
            ),
            ["--sidecar-uri=unix:///tmp/elsewhere/sidecar.sock"],
        )


class OperatorArgvOrderingTests(unittest.TestCase):
    """`buildOperatorArgv` must emit init_args in sorted key order.

    Guarded here, on the function itself, as well as at the Flow Server
    integration level. Both renderers -- Kubernetes and local -- call this one
    function, so this is the single place the property can be pinned in under a
    second rather than inside a multi-minute suite.

    Six keys, not two. `init_args` reaches this function as a protobuf map,
    which has no insertion order and which upb iterates in a per-process random
    order; with two keys a random order coincides with sorted order half the
    time, so a two-key assertion cannot fail reliably. Six makes that 1/720.

    What breaks if the order drifts: this argv becomes the operator container's
    `args`, the canonical spec hash serializes the rendered object as JSON with
    `sort_keys=True` (which canonicalizes mappings but preserves list order), so
    an unsorted argv means the same operator hashes differently across processes
    and a relaunch is misread as a divergent spec.
    """

    def test_initArgsAreEmittedInSortedKeyOrder(self) -> None:
        # A plain dict is passed rather than a proto map: the contract this
        # function offers is "sorted", and it must hold for any Mapping. The
        # insertion order below is reverse-sorted so the assertion fails for an
        # implementation that iterates the mapping instead of sorting it.
        initArgs = {
            "window_ms": "250",
            "threshold": "5",
            "retries": "3",
            "mode": "fast",
            "batch_size": "64",
            "alpha": "0.5",
        }
        self.assertEqual(
            kubernetes_launch.buildOperatorArgv(
                socketTarget="unix:///pod/sidecar.sock",
                initArgs=initArgs,
            ),
            [
                "--sidecar-uri=unix:///pod/sidecar.sock",
                "--alpha", "0.5",
                "--batch_size", "64",
                "--mode", "fast",
                "--retries", "3",
                "--threshold", "5",
                "--window_ms", "250",
            ],
        )

    def test_initArgsOrderIsIndependentOfMappingOrder(self) -> None:
        """Two mappings with the same pairs in different orders render alike.

        This is the property the spec hash actually depends on -- not that some
        particular order is produced, but that the order cannot vary with how
        the mapping was built.
        """
        pairs = [("b", "2"), ("a", "1"), ("d", "4"), ("c", "3"), ("f", "6"), ("e", "5")]
        forward = kubernetes_launch.buildOperatorArgv(initArgs=dict(pairs))
        reverse = kubernetes_launch.buildOperatorArgv(initArgs=dict(reversed(pairs)))
        self.assertEqual(forward, reverse)
        self.assertEqual(
            forward[1:],
            ["--a", "1", "--b", "2", "--c", "3", "--d", "4", "--e", "5", "--f", "6"],
        )


class BindFlagRewriteTests(unittest.TestCase):
    def test_equalsFormIsReplacedInPlace(self) -> None:
        argv = ["--a=1", "--braft_opnet_sidecar_bind=unix:///pod/s.sock", "--b=2"]
        self.assertEqual(
            local_launch_spec.rewriteSidecarBindFlag(argv, bindTarget="unix:///h/s.sock"),
            ["--a=1", "--braft_opnet_sidecar_bind=unix:///h/s.sock", "--b=2"],
        )

    def test_separateValueFormIsReplacedInPlace(self) -> None:
        argv = ["--a=1", "--braft_opnet_sidecar_bind", "unix:///pod/s.sock", "--b=2"]
        self.assertEqual(
            local_launch_spec.rewriteSidecarBindFlag(argv, bindTarget="unix:///h/s.sock"),
            ["--a=1", "--braft_opnet_sidecar_bind", "unix:///h/s.sock", "--b=2"],
        )

    def test_flagIsAppendedWhenAbsent(self) -> None:
        self.assertEqual(
            local_launch_spec.rewriteSidecarBindFlag(["--a=1"], bindTarget="unix:///h/s"),
            ["--a=1", "--braft_opnet_sidecar_bind=unix:///h/s"],
        )

    def test_everyOtherFlagPassesThroughInOrder(self) -> None:
        """The ports flag and the OpNet job id exist nowhere else in the payload.

        A rewrite that rebuilt the argv instead of copying it would drop them,
        and a sidecar with no ports flag binds nothing: the job then hangs at
        readiness with nothing naming the cause.
        """
        argv = local_workload_fixtures.buildSidecarArgv()
        rewritten = local_launch_spec.rewriteSidecarBindFlag(
            argv,
            bindTarget="unix:///h/s.sock",
        )
        preserved = [
            token
            for token in argv
            if not token.startswith(local_launch_spec.SIDECAR_FLAG_BIND)
        ]
        self.assertEqual(
            [
                token
                for token in rewritten
                if not token.startswith(local_launch_spec.SIDECAR_FLAG_BIND)
            ],
            preserved,
        )
        self.assertIn("--braft_opnet_sidecar_opnet_ports=in:1;out:2", rewritten)
        self.assertIn("--braft_opnet_sidecar_job_id=opnet-job-1", rewritten)


class ValidationTests(unittest.TestCase):
    def _build(self, **kwargs):
        return local_launch_spec.buildIntendedLocalWorkload(
            local_workload_fixtures.buildWorkload(**kwargs),
            config=LocalExecutorConfig(instanceRoot=_ROOT),
            socketGroupId="1000",
        )

    def test_missingOpnetPortsFlagIsRefused(self) -> None:
        with self.assertRaises(LocalWorkloadValidationError) as caught:
            self._build(
                sidecarArgv=local_workload_fixtures.buildSidecarArgv(opnetPorts=None)
            )
        self.assertIn("braft_opnet_sidecar_opnet_ports", str(caught.exception))

    def test_emptyOpnetPortsFlagIsRefused(self) -> None:
        with self.assertRaises(LocalWorkloadValidationError):
            self._build(
                sidecarArgv=local_workload_fixtures.buildSidecarArgv(opnetPorts="")
            )

    def test_tcpBindTargetIsRefused(self) -> None:
        with self.assertRaises(LocalWorkloadValidationError) as caught:
            self._build(bindTarget="tcp://127.0.0.1:5000")
        self.assertIn("unix:///", str(caught.exception))

    def test_bindTargetOutsideTheMountPathIsRefused(self) -> None:
        with self.assertRaises(LocalWorkloadValidationError) as caught:
            self._build(bindTarget="unix:///var/run/other/sidecar.sock")
        self.assertIn(local_launch_spec.EXPECTED_OPNET_MOUNT_PATH, str(caught.exception))

    def test_missingIdsAreRefused(self) -> None:
        with self.assertRaises(LocalWorkloadValidationError):
            self._build(jobId="")
        with self.assertRaises(LocalWorkloadValidationError):
            self._build(executorId="")

    def test_missingOperatorImageIsRefused(self) -> None:
        with self.assertRaises(LocalWorkloadValidationError):
            self._build(operatorImage="")

    def test_emptySidecarArgvIsRefused(self) -> None:
        with self.assertRaises(LocalWorkloadValidationError):
            self._build(sidecarArgv=[])


class RenderingTests(unittest.TestCase):
    def setUp(self) -> None:
        self.workload = local_workload_fixtures.buildWorkload()
        self.intended = local_launch_spec.buildIntendedLocalWorkload(
            self.workload,
            config=LocalExecutorConfig(instanceRoot=_ROOT),
            socketGroupId="1000",
        )

    def test_operatorArgvPassesThroughByteForByte(self) -> None:
        """The point of the whole backend. Not sorted, not extended, not filtered.

        An operator whose argv differs locally makes the harness noise rather
        than evidence, because the difference would first be observed in
        production.
        """
        self.assertEqual(
            list(self.intended.operatorRunSpec.command),
            list(self.workload.operator_container.argv),
        )

    def test_operatorArgvOrderIsPreservedForARepeatedFlag(self) -> None:
        workload = local_workload_fixtures.buildWorkload(
            operatorArgv=["--b", "2", "--a", "1", "--b", "3", "positional"],
        )
        intended = local_launch_spec.buildIntendedLocalWorkload(
            workload,
            config=LocalExecutorConfig(instanceRoot=_ROOT),
            socketGroupId="1000",
        )
        self.assertEqual(
            list(intended.operatorRunSpec.command),
            ["--b", "2", "--a", "1", "--b", "3", "positional"],
        )

    def test_operatorEnvPassesThroughUnmodified(self) -> None:
        self.assertEqual(
            dict(self.intended.operatorRunSpec.env),
            dict(self.workload.operator_container.env),
        )

    def test_operatorSocketPathIsTheContractPath(self) -> None:
        self.assertEqual(
            self.intended.containerSocketPath,
            "/var/run/lumeflow/opnet/sidecar.sock",
        )
        self.assertEqual(
            self.intended.containerMountPath,
            local_launch_spec.EXPECTED_OPNET_MOUNT_PATH,
        )

    def test_instanceDirectoryIsBindMountedAtTheContractPath(self) -> None:
        self.assertEqual(
            dict(self.intended.operatorRunSpec.binds),
            {self.intended.instanceDir: local_launch_spec.EXPECTED_OPNET_MOUNT_PATH},
        )

    def test_hostSocketLivesInTheInstanceDirectory(self) -> None:
        self.assertEqual(
            self.intended.hostSocketPath,
            os.path.join(self.intended.instanceDir, "sidecar.sock"),
        )

    def test_onlyTheBindFlagDiffersFromTheWorkloadArgv(self) -> None:
        """Bind rewritten in place; the token path appended; nothing else touched."""
        workloadArgv = list(self.workload.sidecar_container.argv)
        renderedArgv = list(self.intended.sidecarArgv)
        self.assertEqual(len(renderedArgv), len(workloadArgv) + 1)
        self.assertEqual(
            renderedArgv[-1],
            f"{local_launch_spec.SIDECAR_FLAG_NODE_BIND_TOKEN_PATH}="
            f"{self.intended.nodeBindTokenPath}",
        )
        renderedArgv = renderedArgv[:-1]
        differing = [
            (left, right)
            for left, right in zip(workloadArgv, renderedArgv)
            if left != right
        ]
        self.assertEqual(len(differing), 1)
        self.assertTrue(differing[0][0].startswith(local_launch_spec.SIDECAR_FLAG_BIND))
        self.assertEqual(
            differing[0][1],
            f"{local_launch_spec.SIDECAR_FLAG_BIND}=unix://{self.intended.hostSocketPath}",
        )

    def test_noExtraHostsByDefault(self) -> None:
        """Cluster parity is the default, and this is the field that could break it.

        A Pod provides no `host.docker.internal`, so an operator that resolved it
        would work locally and fail on a cluster -- and because the alias travels
        in neither argv nor environment, the byte-for-byte guarantee would not
        catch the difference.
        """
        self.assertEqual(dict(self.intended.operatorRunSpec.extraHosts), {})

    def test_theGatewayAliasIsAddedOnlyWhenSwitchedOn(self) -> None:
        """And when it is, it is exactly one entry."""
        intended = local_launch_spec.buildIntendedLocalWorkload(
            self.workload,
            config=LocalExecutorConfig(instanceRoot=_ROOT, hostGatewayAlias=True),
            socketGroupId="1000",
        )
        self.assertEqual(
            dict(intended.operatorRunSpec.extraHosts),
            {"host.docker.internal": "host-gateway"},
        )
        # And it changes the rendering, so two configs cannot collide on one
        # container: the spec hash has to move with it.
        self.assertNotEqual(
            intended.canonicalSpecHash,
            self.intended.canonicalSpecHash,
        )

    def test_groupAddCarriesTheSocketGid(self) -> None:
        self.assertEqual(list(self.intended.operatorRunSpec.groupAdd), ["1000"])

    def test_worldWritableFallbackAddsNoGroup(self) -> None:
        intended = local_launch_spec.buildIntendedLocalWorkload(
            self.workload,
            config=LocalExecutorConfig(instanceRoot=_ROOT),
            socketGroupId="",
        )
        self.assertEqual(list(intended.operatorRunSpec.groupAdd), [])

    def test_runSpecHasNoAutoRemove(self) -> None:
        """`ContainerRunSpec` must not grow an auto-remove knob.

        A self-removing container destroys the exit code, the OOM flag and the
        termination time at the instant they become interesting, and makes "the
        operator exited" indistinguishable from "someone ran `docker rm`" -- a
        distinction the status mapper's terminal-versus-pending decision is built
        on.
        """
        self.assertFalse(hasattr(self.intended.operatorRunSpec, "autoRemove"))
        self.assertFalse(hasattr(self.intended.operatorRunSpec, "auto_remove"))

    def test_runSpecHasNoUserOverride(self) -> None:
        """`--user` would override a customer image's own USER.

        Kubernetes never does that: a Pod adds a supplementary group and leaves
        the image's user alone. Passing a uid locally would produce an image that
        works in exactly one of the two places.
        """
        self.assertFalse(hasattr(self.intended.operatorRunSpec, "user"))

    def test_identityLabelsCarryFullIds(self) -> None:
        labels = dict(self.intended.operatorRunSpec.labels)
        self.assertEqual(
            labels[local_launch_spec.LABEL_JOB_ID_KEY],
            local_workload_fixtures.DEFAULT_JOB_ID,
        )
        self.assertEqual(
            labels[local_launch_spec.LABEL_EXECUTOR_ID_KEY],
            local_workload_fixtures.DEFAULT_EXECUTOR_ID,
        )
        self.assertEqual(
            labels[local_launch_spec.LABEL_SPEC_HASH_KEY],
            self.intended.canonicalSpecHash,
        )

    def test_containerNameIsDeterministic(self) -> None:
        again = local_launch_spec.buildIntendedLocalWorkload(
            local_workload_fixtures.buildWorkload(),
            config=LocalExecutorConfig(instanceRoot=_ROOT),
            socketGroupId="1000",
        )
        self.assertEqual(again.containerName, self.intended.containerName)
        self.assertEqual(again.canonicalSpecHash, self.intended.canonicalSpecHash)


class SpecHashTests(unittest.TestCase):
    def _hash(self, **kwargs) -> str:
        return local_launch_spec.buildIntendedLocalWorkload(
            local_workload_fixtures.buildWorkload(**kwargs),
            config=LocalExecutorConfig(instanceRoot=_ROOT),
            socketGroupId="1000",
        ).canonicalSpecHash

    def test_ignoredFieldsDoNotChangeTheHash(self) -> None:
        """A field this backend ignores must not make a relaunch conflict.

        The sidecar image is meaningless here -- the sidecar is a subprocess --
        so two workloads that differ only in it describe the same local instance,
        and a relaunch has to adopt rather than refuse.
        """
        self.assertEqual(
            self._hash(sidecarImage="a:1"),
            self._hash(sidecarImage="b:2"),
        )

    def test_operatorImageChangesTheHash(self) -> None:
        self.assertNotEqual(
            self._hash(operatorImage="op:1"),
            self._hash(operatorImage="op:2"),
        )

    def test_operatorArgvChangesTheHash(self) -> None:
        self.assertNotEqual(
            self._hash(operatorArgv=["--a"]),
            self._hash(operatorArgv=["--b"]),
        )


class ManagedByLabelTests(unittest.TestCase):
    """The run-token label, and the exclusion that stops it poisoning the hash.

    `LABEL_MANAGED_BY_KEY` is the one label whose value is different in every
    interpreter. Everything here is about keeping that fact contained: it must
    reach the container when a caller asks for it, so a crash sweep can find it;
    it must not appear when no caller asked, because that value is the sole
    input to what a sweep believes it may delete; and it must not reach
    `computeCanonicalSpecHash`, so a relaunch from a *second* process still
    adopts the container the first one made.
    """

    def _intended(self, *, managedByToken: str | None = None):
        """Render the fixture workload, passing the keyword only when asked.

        `None` means "do not pass the argument at all". That distinction is not
        pedantry: a helper that always passed the keyword would make the
        production default unreachable from every test in this file, and the
        default is the entire purity claim. With that helper, changing the
        signature to `managedByToken: str = PROCESS_RUN_TOKEN` left all 45 tests
        in this package green.
        """
        kwargs = {} if managedByToken is None else {"managedByToken": managedByToken}
        return local_launch_spec.buildIntendedLocalWorkload(
            local_workload_fixtures.buildWorkload(),
            config=LocalExecutorConfig(instanceRoot=_ROOT),
            socketGroupId="1000",
            **kwargs,
        )

    def test_theLabelIsAbsentWhenNoTokenIsGiven(self) -> None:
        """Absent, not blank -- and absent by *default*, not only when asked.

        The `None` case calls the production function with no `managedByToken`
        at all, which is how every caller in the repository calls it today. The
        two string cases cover a caller that passes an empty or whitespace
        token; a blank value would be a label a label-scoped listing could match
        on, turning "attributed to nobody" into "attributed to whoever else also
        has no token".
        """
        for token in (None, "", "   "):
            with self.subTest(token=token):
                labels = dict(self._intended(managedByToken=token).operatorRunSpec.labels)
                self.assertNotIn(local_launch_spec.LABEL_MANAGED_BY_KEY, labels)

    def test_theLabelCarriesTheTokenItWasGiven(self) -> None:
        intended = self._intended(managedByToken="4242-deadbeefcafe")
        self.assertEqual(
            intended.operatorRunSpec.labels[local_launch_spec.LABEL_MANAGED_BY_KEY],
            "4242-deadbeefcafe",
        )
        # Also on `identityLabels`, which is what the reconcile snapshot and the
        # ownership checks read; the two must not diverge.
        self.assertEqual(
            intended.identityLabels[local_launch_spec.LABEL_MANAGED_BY_KEY],
            "4242-deadbeefcafe",
        )

    def test_theProductionDefaultAttributesTheContainerToNobody(self) -> None:
        """Both renderers, called exactly as production calls them: bare.

        The consequence of losing this is not a hash problem -- the hash
        excludes the label, so a defaulted token would leave every hash
        correct and every other test in this file green. The consequence is that
        every locally rendered container would carry a run token no caller asked
        for, and that token is the sole input to what a crash sweep believes it
        is allowed to delete. `local_cleanup`'s module docstring calls the
        per-run scoping load-bearing and cites a bug already paid for once: a
        sweep that reasoned "these look like ours" deleted a concurrently
        running stack's live registry. This is the assertion standing behind it.
        """
        bareLabels = local_launch_spec.buildIdentityLabels(
            jobId=local_workload_fixtures.DEFAULT_JOB_ID,
            executorId=local_workload_fixtures.DEFAULT_EXECUTOR_ID,
            operatorName=local_workload_fixtures.DEFAULT_OPERATOR_NAME,
        )
        self.assertNotIn(local_launch_spec.LABEL_MANAGED_BY_KEY, bareLabels)

        bareIntended = local_launch_spec.buildIntendedLocalWorkload(
            local_workload_fixtures.buildWorkload(),
            config=LocalExecutorConfig(instanceRoot=_ROOT),
            socketGroupId="1000",
        )
        self.assertNotIn(
            local_launch_spec.LABEL_MANAGED_BY_KEY,
            dict(bareIntended.operatorRunSpec.labels),
        )
        self.assertNotIn(
            local_launch_spec.LABEL_MANAGED_BY_KEY,
            dict(bareIntended.identityLabels),
        )

    def test_theRendererDoesNotReadProcessState(self) -> None:
        """The default rendering is exactly the five labels it was before.

        Asserted as a set rather than as five `assertNotIn`s so that *any* label
        this module learns to add without a caller asking for it -- not just the
        managed-by one -- shows up here, in the file that claims this renderer is
        pure.
        """
        labels = dict(self._intended().operatorRunSpec.labels)
        self.assertEqual(
            set(labels),
            {
                local_launch_spec.LABEL_APP_KEY,
                local_launch_spec.LABEL_JOB_ID_KEY,
                local_launch_spec.LABEL_EXECUTOR_ID_KEY,
                local_launch_spec.LABEL_OPERATOR_NAME_KEY,
                local_launch_spec.LABEL_SPEC_HASH_KEY,
            },
        )

    def test_theCanonicalHashIsEqualUnderDifferentRunTokens(self) -> None:
        """The most important assertion in this file.

        Two processes render the same workload. Their run tokens differ, because
        run tokens always differ. If the token reached the hash, the second
        process's `intended.canonicalSpecHash` would not equal the
        `lumeflow-spec-hash` label the first one wrote, and
        `LocalExecutor._requireMatchingContainer` would raise
        `LocalSpecConflictError` -- reporting a spec conflict for a workload that
        did not change, in a message that names two hashes and no reason. The
        failure would first be seen on a relaunch, long after this code.
        """
        first = self._intended(managedByToken="1111-aaaaaaaaaaaa")
        second = self._intended(managedByToken="2222-bbbbbbbbbbbb")
        # A `KeyError` guard and nothing more: it compares two literals this
        # test just passed in. It is here so that a rendering that dropped the
        # label entirely fails as a missing key rather than as a hash equality
        # that holds for the wrong reason.
        self.assertNotEqual(
            first.operatorRunSpec.labels[local_launch_spec.LABEL_MANAGED_BY_KEY],
            second.operatorRunSpec.labels[local_launch_spec.LABEL_MANAGED_BY_KEY],
        )
        self.assertEqual(first.canonicalSpecHash, second.canonicalSpecHash)
        # And equal to the no-token rendering, so a container created before the
        # label existed still adopts.
        self.assertEqual(self._intended().canonicalSpecHash, first.canonicalSpecHash)

    def test_theHashIgnoresTheLabelAtTheFunctionBoundaryToo(self) -> None:
        """The same claim about `computeCanonicalSpecHash` itself.

        Asserted directly on the function rather than only through the workload
        builder, because the exclusion lives in the function and a caller-side
        filter that happened to produce the same answer would not be the same
        guarantee.
        """
        baseLabels = {
            local_launch_spec.LABEL_APP_KEY: local_launch_spec.LABEL_APP_VALUE,
        }
        runSpec = ContainerRunSpec(name="c", image="i:1", labels=dict(baseLabels))
        tokenSpec = ContainerRunSpec(
            name="c",
            image="i:1",
            labels={
                **baseLabels,
                local_launch_spec.LABEL_MANAGED_BY_KEY: "9999-cccccccccccc",
                local_launch_spec.LABEL_SPEC_HASH_KEY: "whatever-was-there-before",
            },
        )
        self.assertEqual(
            local_launch_spec.computeCanonicalSpecHash(
                sidecarArgv=["--a"], sidecarEnv={}, runSpec=runSpec
            ),
            local_launch_spec.computeCanonicalSpecHash(
                sidecarArgv=["--a"], sidecarEnv={}, runSpec=tokenSpec
            ),
        )

    def test_theHashStillCoversEveryOtherLabel(self) -> None:
        """The exclusion is two keys, not "labels are ignored".

        `operator_name` reaches the rendered spec through its label and nowhere
        else, so this is the assertion that goes red if the exclusion set is
        ever widened into a filter that drops the labels wholesale -- which
        would make an ownership-relevant change invisible to adoption.
        """
        def hashFor(operatorName: str) -> str:
            return local_launch_spec.buildIntendedLocalWorkload(
                local_workload_fixtures.buildWorkload(operatorName=operatorName),
                config=LocalExecutorConfig(instanceRoot=_ROOT),
                socketGroupId="1000",
                managedByToken="1111-aaaaaaaaaaaa",
            ).canonicalSpecHash

        self.assertNotEqual(hashFor("sorter"), hashFor("counter"))


class ShutdownGraceTests(unittest.TestCase):
    def test_defaultIsTheSidecarsOwnDefault(self) -> None:
        self.assertEqual(
            local_launch_spec.resolveSidecarShutdownGraceMs(["--x=1"]),
            local_launch_spec.DEFAULT_SIDECAR_SHUTDOWN_GRACE_MS,
        )

    def test_configuredValueIsHonoured(self) -> None:
        self.assertEqual(
            local_launch_spec.resolveSidecarShutdownGraceMs(
                local_workload_fixtures.buildSidecarArgv(shutdownGraceMs=42000)
            ),
            42000,
        )

    def test_malformedValueFallsBackToTheDefault(self) -> None:
        self.assertEqual(
            local_launch_spec.resolveSidecarShutdownGraceMs(
                ["--braft_opnet_sidecar_shutdown_grace_ms=not-a-number"]
            ),
            local_launch_spec.DEFAULT_SIDECAR_SHUTDOWN_GRACE_MS,
        )


class NodeBindTokenRenderingTests(unittest.TestCase):
    """Design §5, §10.6: a host file outside every operator mount, by path only."""

    def _render(self, workload):
        return local_launch_spec.buildIntendedLocalWorkload(
            workload,
            config=LocalExecutorConfig(instanceRoot=_ROOT),
            socketGroupId="1000",
        )

    def test_theTokenFileIsOutsideEveryOperatorBindMount(self) -> None:
        intended = self._render(local_workload_fixtures.buildWorkload())
        self.assertEqual(
            intended.nodeBindTokenPath,
            os.path.join(intended.nodeBindTokenDir, "token"),
        )
        self.assertEqual(os.path.dirname(intended.nodeBindTokenDir), _ROOT)
        for hostPath in intended.operatorRunSpec.binds:
            normalizedHost = os.path.normpath(hostPath)
            self.assertNotEqual(os.path.normpath(intended.nodeBindTokenDir), normalizedHost)
            self.assertFalse(
                os.path.normpath(intended.nodeBindTokenPath).startswith(f"{normalizedHost}/"),
                f"token file {intended.nodeBindTokenPath} is under bind mount {hostPath}",
            )

    def test_theSidecarIsPointedAtTheFileAndNeverGivenTheValue(self) -> None:
        workload = local_workload_fixtures.buildWorkload()
        intended = self._render(workload)
        self.assertIn(
            f"--braft_opnet_sidecar_node_bind_token_path={intended.nodeBindTokenPath}",
            intended.sidecarArgv,
        )
        token = workload.node_bind_token
        self.assertNotIn(token, " ".join(intended.sidecarArgv))
        self.assertNotIn(token, " ".join(intended.sidecarEnv.values()))
        self.assertNotIn(token, " ".join(intended.operatorRunSpec.command))
        self.assertNotIn(token, " ".join(intended.operatorRunSpec.env.values()))
        self.assertNotIn(token, repr(intended))
        self.assertNotIn(token, intended.renderInstanceRecord())

    def test_theSpecHashDoesNotMoveWithTheTokenValue(self) -> None:
        first = self._render(local_workload_fixtures.buildWorkload(nodeBindToken="token-one"))
        second = self._render(local_workload_fixtures.buildWorkload(nodeBindToken="token-two"))
        self.assertEqual(first.canonicalSpecHash, second.canonicalSpecHash)

    def test_aWorkloadWithoutATokenIsRefused(self) -> None:
        with self.assertRaises(LocalWorkloadValidationError) as ctx:
            self._render(local_workload_fixtures.buildWorkload(nodeBindToken=""))
        self.assertIn("node_bind_token", str(ctx.exception))

    def test_aSidecarArgvAlreadyNamingTheTokenPathIsRefused(self) -> None:
        argv = local_workload_fixtures.buildSidecarArgv()
        argv.append("--braft_opnet_sidecar_node_bind_token_path=/tmp/elsewhere")
        with self.assertRaises(LocalWorkloadValidationError):
            self._render(local_workload_fixtures.buildWorkload(sidecarArgv=argv))


class InstanceRootTests(unittest.TestCase):
    def test_defaultRootIsTmpAndNotTestTmpdir(self) -> None:
        """The Docker daemon has to resolve this path, and it is not in the sandbox.

        Anchoring the instance directory under TEST_TMPDIR produces a backend
        that works under `bazel run` and fails under `bazel test`, because the
        bind mount then either fails outright or silently mounts an empty
        directory on a daemon that cannot see the sandbox.
        """
        self.assertEqual(local_launch_spec.DEFAULT_INSTANCE_ROOT, "/tmp")
        self.assertNotIn("TEST_TMPDIR", local_launch_spec.DEFAULT_INSTANCE_ROOT)


if __name__ == "__main__":
    unittest.main()
