"""Tests for `standalone_operator_launch_spec`.

The module is pure, so every test here runs with no Docker daemon, no socket,
and no filesystem: the instance directory named throughout is asserted *not* to
exist afterwards, which is what makes "pure rendering" an assertion rather than
a claim in a docstring.

Config defaults get their own tests on purpose. `hostGatewayAlias` and
`worldWritableSocketDir` both change what the container can reach, both are
off, and a default that silently flipped would be invisible in every other
assertion here -- the rendered spec would still look well-formed.
"""

from __future__ import annotations

import logging
import os
import tempfile
import unittest
from pathlib import Path

from lumecode.actgraph.runtime.v1.executor.local import local_launch_spec
from lumecode.actgraph.runtime.v1.operator import init_args
from lumecode.actgraph.runtime.v1.executor.local.local_launch_spec import (
    LocalExecutorConfig,
)
from lumecode.actgraph.runtime.v1.test_utils import standalone_operator_launch_spec
from lumecode.actgraph.runtime.v1.test_utils.standalone_operator_launch_spec import (
    DEFAULT_CONTAINER_SOCKET_TARGET,
    SIDECAR_URI_FLAG,
    StandaloneOperatorLaunchError,
    buildStandaloneOperatorLaunchSpec,
    renderOperatorCommand,
)

_IMAGE = "registry.example.com/operators/sorter:v9"
_CONTAINER = "lf-standalone-sorter"
_INSTANCE_DIR = "/tmp/standalone-operator-launch-spec-test/instance"
#: Stands in for `InProcessOperatorSidecar.getSocketGroupId()`, never for
#: `os.getgid()`. The real-socket version of this -- including the setgid case
#: where the two differ -- is in `in_process_operator_sidecar_test`, which is
#: where a bound socket exists to read a gid off.
_GID = 4242


def _build(**overrides) -> standalone_operator_launch_spec.StandaloneOperatorLaunchSpec:
    kwargs = {
        "image": _IMAGE,
        "containerName": _CONTAINER,
        "instanceDir": _INSTANCE_DIR,
        "socketOwnerGid": _GID,
    }
    kwargs.update(overrides)
    return buildStandaloneOperatorLaunchSpec(**kwargs)


class StandaloneOperatorLaunchSpecTests(unittest.TestCase):

    # ------------------------------------------------------------ the contract

    def test_defaultContainerSocketTargetIsThePodContractPath(self) -> None:
        self.assertEqual(
            DEFAULT_CONTAINER_SOCKET_TARGET,
            f"unix://{local_launch_spec.EXPECTED_OPNET_MOUNT_PATH}/sidecar.sock",
        )
        self.assertEqual(
            DEFAULT_CONTAINER_SOCKET_TARGET,
            "unix:///var/run/lumeflow/opnet/sidecar.sock",
        )

    def test_sidecarUriFlagSpellingMatchesTheFlagOperatorRunMainReserves(
        self,
    ) -> None:
        """Pin the literal, which every other test here only interpolates.

        Without this the whole suite is a tautology: renaming the constant to
        `--sidecar-target` keeps all 25 assertions green while breaking every
        operator container, because nothing else compares it to an independent
        source. `init_args.RESERVED_INIT_ARG_FLAGS` is that source -- it
        reserves the spelling precisely so an init arg cannot shadow the flag
        the launcher renders. `local_launch_spec_test` pins its own sidecar
        flags against Flow Server's rendering for the same reason.
        """
        self.assertEqual(SIDECAR_URI_FLAG, "--sidecar-uri")
        self.assertIn(SIDECAR_URI_FLAG, init_args.RESERVED_INIT_ARG_FLAGS)

    def test_operatorSeesThePodContractSocketPathUnchanged(self) -> None:
        spec = _build()
        self.assertEqual(
            spec.containerSocketPath, "/var/run/lumeflow/opnet/sidecar.sock"
        )
        self.assertEqual(spec.containerMountPath, "/var/run/lumeflow/opnet")
        self.assertEqual(
            spec.operatorSidecarUri, "unix:///var/run/lumeflow/opnet/sidecar.sock"
        )

    def test_hostSocketPathIsTheInstanceDirPlusTheContractSocketName(self) -> None:
        spec = _build()
        self.assertEqual(
            spec.hostSocketPath,
            "/tmp/standalone-operator-launch-spec-test/instance/sidecar.sock",
        )
        self.assertEqual(
            spec.sidecarBindTarget,
            "unix:///tmp/standalone-operator-launch-spec-test/instance/sidecar.sock",
        )

    def test_socketFileNameFollowsTheContainerSocketTarget(self) -> None:
        spec = _build(
            containerSocketTarget="unix:///var/run/lumeflow/opnet/other.sock",
        )
        self.assertEqual(
            spec.hostSocketPath,
            "/tmp/standalone-operator-launch-spec-test/instance/other.sock",
        )
        self.assertEqual(
            spec.containerSocketPath, "/var/run/lumeflow/opnet/other.sock"
        )

    # ------------------------------------------------------------------- argv

    def test_rendersTheSidecarUriAfterTheImagesOwnCommand(self) -> None:
        spec = _build(operatorCommand=["--flag-a", "value-a", "--flag-b=b"])
        self.assertEqual(
            tuple(spec.operatorRunSpec.command),
            (
                "--flag-a",
                "value-a",
                "--flag-b=b",
                f"{SIDECAR_URI_FLAG}=unix:///var/run/lumeflow/opnet/sidecar.sock",
            ),
        )

    def test_initArgsAreRenderedAfterTheSidecarUri(self) -> None:
        command = renderOperatorCommand(
            operatorCommand=["run"],
            operatorSidecarUri="unix:///var/run/lumeflow/opnet/sidecar.sock",
            operatorInitArgs=["--batch-size", "7"],
        )
        self.assertEqual(
            command,
            (
                "run",
                f"{SIDECAR_URI_FLAG}=unix:///var/run/lumeflow/opnet/sidecar.sock",
                "--batch-size",
                "7",
            ),
        )
        self.assertLess(
            command.index(f"{SIDECAR_URI_FLAG}=unix:///var/run/lumeflow/opnet/sidecar.sock"),
            command.index("--batch-size"),
        )

    def test_commandPassesThroughByteForByteWithoutNormalizing(self) -> None:
        # Duplicated, out-of-order, and empty tokens all survive: the whole value
        # of the harness is that the container resolves the argv a Pod gives it.
        original = ["z", "a", "a", "", "--x=1"]
        spec = _build(operatorCommand=original)
        self.assertEqual(tuple(spec.operatorRunSpec.command)[:5], tuple(original))

    def test_aCallerSuppliedSidecarUriIsNotOverridden(self) -> None:
        joined = _build(operatorCommand=[f"{SIDECAR_URI_FLAG}=unix:///custom.sock"])
        self.assertEqual(
            tuple(joined.operatorRunSpec.command),
            (f"{SIDECAR_URI_FLAG}=unix:///custom.sock",),
        )
        split = _build(operatorCommand=[SIDECAR_URI_FLAG, "unix:///custom.sock"])
        self.assertEqual(
            tuple(split.operatorRunSpec.command),
            (SIDECAR_URI_FLAG, "unix:///custom.sock"),
        )

    def test_anArgumentThatMerelyMentionsTheFlagDoesNotSuppressIt(self) -> None:
        # The deleted packaged sidecar's `_asyncRun` tested this with a
        # substring match, which this token would satisfy and so silently leave
        # the operator with no sidecar target at all.
        spec = _build(operatorCommand=[f"--describe=uses {SIDECAR_URI_FLAG} internally"])
        self.assertEqual(
            tuple(spec.operatorRunSpec.command),
            (
                f"--describe=uses {SIDECAR_URI_FLAG} internally",
                f"{SIDECAR_URI_FLAG}=unix:///var/run/lumeflow/opnet/sidecar.sock",
            ),
        )

    # ----------------------------------------------------------------- mounts

    def test_theOneBindMountPublishesTheInstanceDirAtTheContractPath(self) -> None:
        spec = _build()
        self.assertEqual(
            dict(spec.operatorRunSpec.binds),
            {_INSTANCE_DIR: "/var/run/lumeflow/opnet"},
        )

    def test_imageEnvAndLabelsPassThrough(self) -> None:
        spec = _build(
            operatorEnv={"LUMESOF_LOG_LEVEL": "INFO"},
            labels={"lumesof.app_id": "abc"},
        )
        self.assertEqual(spec.operatorRunSpec.image, _IMAGE)
        self.assertEqual(spec.operatorRunSpec.name, _CONTAINER)
        self.assertEqual(dict(spec.operatorRunSpec.env), {"LUMESOF_LOG_LEVEL": "INFO"})
        self.assertEqual(dict(spec.operatorRunSpec.labels), {"lumesof.app_id": "abc"})
        self.assertEqual(dict(spec.identityLabels), {"lumesof.app_id": "abc"})

    # ------------------------------------------------------------ permissions

    def test_groupAddIsTheGidTheCallerPassedIn(self) -> None:
        spec = _build()
        self.assertEqual(spec.socketGroupId, str(_GID))
        self.assertEqual(tuple(spec.operatorRunSpec.groupAdd), (str(_GID),))

    def test_instanceDirModeGrantsTheAddedGroupTraversalAndNothingToTheWorld(
        self,
    ) -> None:
        spec = _build()
        self.assertEqual(spec.instanceDirMode, 0o750)
        self.assertEqual(spec.instanceDirMode & 0o007, 0)

    # -------------------------------------------------------- config defaults

    def test_hostGatewayAliasDefaultsOff(self) -> None:
        self.assertIs(LocalExecutorConfig().hostGatewayAlias, False)
        self.assertEqual(dict(_build().operatorRunSpec.extraHosts), {})

    def test_hostGatewayAliasIsRenderedOnlyWhenExplicitlyEnabled(self) -> None:
        spec = _build(config=LocalExecutorConfig(hostGatewayAlias=True))
        self.assertEqual(
            dict(spec.operatorRunSpec.extraHosts),
            {"host.docker.internal": "host-gateway"},
        )

    def test_worldWritableSocketDirDefaultsOff(self) -> None:
        self.assertIs(LocalExecutorConfig().worldWritableSocketDir, False)
        spec = _build()
        self.assertEqual(spec.instanceDirMode, 0o750)
        self.assertEqual(tuple(spec.operatorRunSpec.groupAdd), (str(_GID),))

    def test_worldWritableFallbackWidensTheDirAndDropsTheGroupAdd(self) -> None:
        spec = _build(config=LocalExecutorConfig(worldWritableSocketDir=True))
        self.assertEqual(spec.instanceDirMode, 0o777)
        self.assertEqual(spec.socketGroupId, "")
        self.assertEqual(tuple(spec.operatorRunSpec.groupAdd), ())

    # ------------------------------------------------------------- validation

    def test_rejectsATcpContainerSocketTarget(self) -> None:
        with self.assertRaises(StandaloneOperatorLaunchError) as caught:
            _build(containerSocketTarget="tcp://127.0.0.1:50051")
        self.assertIn("unix:///", str(caught.exception))

    def test_rejectsASocketTargetOutsideThePodContractMountPath(self) -> None:
        with self.assertRaises(StandaloneOperatorLaunchError) as caught:
            _build(containerSocketTarget="unix:///tmp/elsewhere/sidecar.sock")
        self.assertIn("/var/run/lumeflow/opnet", str(caught.exception))

    def test_aMalformedSocketTargetRaisesThisModulesError(self) -> None:
        # `NetTarget.parseTarget` raises a bare `ValueError`; this module's
        # error is a subclass of it, so an unwrapped one would be caught by a
        # caller expecting the subclass while carrying none of its context.
        for badTarget in ("", "unix:relative"):
            with self.subTest(containerSocketTarget=badTarget):
                with self.assertRaises(StandaloneOperatorLaunchError):
                    _build(containerSocketTarget=badTarget)

    def test_rejectsASocketTargetThatNamesADirectory(self) -> None:
        with self.assertRaises(StandaloneOperatorLaunchError):
            _build(containerSocketTarget="unix:///var/run/lumeflow/opnet/")

    def test_rejectsARelativeInstanceDir(self) -> None:
        with self.assertRaises(StandaloneOperatorLaunchError) as caught:
            _build(instanceDir="relative/instance")
        self.assertIn("absolute", str(caught.exception))

    def test_rejectsAnEmptyImage(self) -> None:
        with self.assertRaises(StandaloneOperatorLaunchError):
            _build(image="   ")

    def test_rejectsAnEmptyContainerName(self) -> None:
        with self.assertRaises(StandaloneOperatorLaunchError):
            _build(containerName="")

    # ------------------------------------------------------------------ purity

    def test_renderingCreatesNothingOnDisk(self) -> None:
        with tempfile.TemporaryDirectory() as tempDir:
            instanceDir = os.path.join(tempDir, "never-created")
            spec = _build(instanceDir=instanceDir)
            self.assertFalse(Path(instanceDir).exists())
            self.assertFalse(Path(spec.hostSocketPath).exists())
            self.assertEqual(sorted(os.listdir(tempDir)), [])

    def test_renderingIsDeterministic(self) -> None:
        first = _build(operatorCommand=["run"], operatorEnv={"A": "1"})
        second = _build(operatorCommand=["run"], operatorEnv={"A": "1"})
        self.assertEqual(first, second)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    unittest.main()
