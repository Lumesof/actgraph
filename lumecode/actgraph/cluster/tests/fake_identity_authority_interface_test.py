"""The deployment contract between the cluster and the fake authority binary.

Two packages that cannot import each other own the two halves: `components.py`
renders the Deployment's argv, its mount path and its port, and
`fake_authority_main.py` parses that argv, reads those files and binds that
port. Nothing else compares them. A flag renamed on either side is a pod that
starts, exits in argparse, and shows up as a `fake-identity-authority` in
CrashLoopBackOff -- which, from the Security Controller's side, is
indistinguishable from an identity backend that is merely slow to come up.

So this test parses the *rendered* argv with the binary's *own* parser rather
than asserting either side against a copy of the other's strings.
"""

from __future__ import annotations

import unittest
import uuid

from lumecode.iam.service_identity_manager.fake_authority import fake_authority_main
from lumecode.actgraph.cluster.components import (
    FAKE_IDENTITY_AUTHORITY_COMPONENT_ID,
    FAKE_IDENTITY_AUTHORITY_KEYS_MOUNT_PATH,
    FAKE_IDENTITY_AUTHORITY_PORT,
    FAKE_IDENTITY_AUTHORITY_ROOT_KEY_FILE,
    FakeIdentityAuthorityComponent,
)
from lumecode.actgraph.cluster.fake_authority_identity import FAKE_TOKEN_ENV
from lumecode.actgraph.cluster.models import BuildContext
from lumecode.actgraph.cluster.providers import LocalProvider

_CLUSTER_ID = "11111111-1111-1111-1111-111111111111"
_ORGANIZATION_ID = "33333333-3333-3333-3333-333333333333"


class FakeIdentityAuthorityInterfaceTest(unittest.TestCase):
    def test_theRenderedArgvParsesWithTheBinarysOwnParser(self) -> None:
        args = fake_authority_main.buildParser().parse_args(self._renderedArgs())

        self.assertEqual(args.cluster_id, uuid.UUID(_CLUSTER_ID))
        self.assertEqual(args.organization_id, uuid.UUID(_ORGANIZATION_ID))
        self.assertEqual(
            args.root_key_path,
            f"{FAKE_IDENTITY_AUTHORITY_KEYS_MOUNT_PATH}/"
            f"{FAKE_IDENTITY_AUTHORITY_ROOT_KEY_FILE}",
        )
        # The token environment, read by the binary's own reader from the
        # container's rendered `env`: the fake set's SIM issuer and ordinary
        # and services audiences, the values the Security Controller beside it
        # is rendered with (SIM design §5; unified design §4.5).
        renderedEnvironment = {
            entry["name"]: entry["value"]
            for entry in self._container()["env"]
            if "value" in entry
        }
        tokenEnv = fake_authority_main.readAuthorityTokenEnv(renderedEnvironment)
        self.assertEqual(tokenEnv.simIssuer, FAKE_TOKEN_ENV.simIssuer)
        self.assertEqual(tokenEnv.ordinaryAudience, FAKE_TOKEN_ENV.ordinaryAudience)
        self.assertEqual(tokenEnv.servicesAudience, FAKE_TOKEN_ENV.servicesAudience)

    def test_theRenderedBindTargetIsThePortTheServiceAndProbesName(self) -> None:
        """One port, four places: argv, container port, Service, and probes.

        The binary's own default is the fifth. A rendered bind on another port
        would answer nothing the Service routes to and fail every probe.
        """
        args = fake_authority_main.buildParser().parse_args(self._renderedArgs())
        bindTarget = fake_authority_main.parseBindTarget(args.bind)

        self.assertEqual(bindTarget.getPort(), FAKE_IDENTITY_AUTHORITY_PORT)
        self.assertEqual(
            fake_authority_main.parseBindTarget(
                fake_authority_main.DEFAULT_BIND
            ).getPort(),
            FAKE_IDENTITY_AUTHORITY_PORT,
        )

        container = self._container()
        self.assertEqual(
            [port["containerPort"] for port in container["ports"]],
            [FAKE_IDENTITY_AUTHORITY_PORT],
        )
        for probe in ("readinessProbe", "livenessProbe"):
            self.assertEqual(
                container[probe]["httpGet"]["port"], FAKE_IDENTITY_AUTHORITY_PORT
            )

    def test_theMountPathIsTheDirectoryTheKeyFlagPointsInto(self) -> None:
        """A mount the flag does not point into is a pod that cannot read a key.

        `loadEd25519PrivateKey` exits the process on an unreadable file, which
        is the right behaviour and also the least debuggable one from outside.
        """
        container = self._container()
        mount = container["volumeMounts"][0]
        args = fake_authority_main.buildParser().parse_args(self._renderedArgs())

        self.assertTrue(
            args.root_key_path.startswith(f"{mount['mountPath']}/"),
            msg=(
                f"{args.root_key_path} is not under the mounted directory "
                f"{mount['mountPath']}"
            ),
        )
        self.assertTrue(mount["readOnly"])

    def _renderedArgs(self) -> list[str]:
        return list(self._container()["args"])

    def _container(self) -> dict:
        resources = FakeIdentityAuthorityComponent().buildResources(
            BuildContext(
                provider=LocalProvider(),
                cluster_id=_CLUSTER_ID,
                cluster_name="lumeflow-local-cluster",
                namespace="lumeflow-local",
                config={"cluster.organization_id": _ORGANIZATION_ID},
            )
        )
        for resource in resources:
            metadata = resource.get("metadata", {})
            if resource.get("kind") == "Deployment" and metadata.get("name") == (
                FAKE_IDENTITY_AUTHORITY_COMPONENT_ID
            ):
                return resource["spec"]["template"]["spec"]["containers"][0]
        raise AssertionError("the component rendered no fake-identity-authority Deployment")


if __name__ == "__main__":
    unittest.main()
