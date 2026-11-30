"""Flag handling for the fake identity authority binary.

The interesting behaviour is what the binary refuses. Every one of these is a
deploy that put the wrong thing where the pod expects a key, and every one of
them has to stop the process rather than fall back to a generated key: an
authority that quietly generated its own root would serve a cluster whose
pinned anchors no longer verify anything it issues.
"""

from __future__ import annotations

import os
import tempfile
import unittest
import uuid

from cryptography.hazmat.primitives.asymmetric import ed25519, rsa
from cryptography.hazmat.primitives.serialization import (
    Encoding,
    NoEncryption,
    PrivateFormat,
)

from lumecode.iam.common.token_env import (
    ORDINARY_AUDIENCE_ENV,
    SERVICES_AUDIENCE_ENV,
    SIM_ISSUER_ENV,
)
from lumecode.iam.service_identity_manager.fake_authority.fake_authority_main import (
    DEFAULT_BIND,
    buildConfig,
    buildParser,
    buildUvicornBindArgs,
    loadEd25519PrivateKey,
    parseBindTarget,
)


# The consistent fake set of unified design §4.5, as the cluster renderer passes
# the three variables this binary reads.
_FAKE_ENVIRONMENT = {
    SIM_ISSUER_ENV: "https://sim.api.fake.lumesof.dev",
    ORDINARY_AUDIENCE_ENV: "fake.lumesof.dev",
    SERVICES_AUDIENCE_ENV: "services.fake.lumesof.dev",
}


def _writePem(directory: str, name: str, key) -> str:
    path = os.path.join(directory, name)
    with open(path, "wb") as handle:
        handle.write(
            key.private_bytes(
                Encoding.PEM, PrivateFormat.PKCS8, NoEncryption()
            )
        )
    return path


class FakeAuthorityMainTest(unittest.TestCase):
    def setUp(self) -> None:
        self._tmpDir = tempfile.TemporaryDirectory(prefix="fake_authority_main_test_")
        self.addCleanup(self._tmpDir.cleanup)
        self._rootKey = ed25519.Ed25519PrivateKey.generate()
        self._rootPath = _writePem(self._tmpDir.name, "root.pem", self._rootKey)
        self._clusterId = uuid.uuid4()
        self._organizationId = uuid.uuid4()

    def _parse(self, *extra: str):
        return buildParser().parse_args(
            [
                f"--root-key-path={self._rootPath}",
                f"--cluster-id={self._clusterId}",
                f"--organization-id={self._organizationId}",
                *extra,
            ]
        )

    def test_theConfigCarriesTheRootKeyFromItsFile(self) -> None:
        config = buildConfig(self._parse(), environ=_FAKE_ENVIRONMENT)

        self.assertEqual(config.cluster_id, self._clusterId)
        self.assertEqual(config.organization_id, self._organizationId)
        self.assertEqual(
            config.root_key.public_key().public_bytes_raw(),
            self._rootKey.public_key().public_bytes_raw(),
        )

    def test_theConfigCarriesTheTokenEnvironment(self) -> None:
        config = buildConfig(self._parse(), environ=_FAKE_ENVIRONMENT)

        self.assertEqual(config.token_env.simIssuer, "https://sim.api.fake.lumesof.dev")
        self.assertEqual(config.token_env.ordinaryAudience, "fake.lumesof.dev")
        self.assertEqual(config.token_env.servicesAudience, "services.fake.lumesof.dev")

    def test_eachMissingVariableStopsTheProcessNamingIt(self) -> None:
        for name in _FAKE_ENVIRONMENT:
            with self.subTest(missing=name):
                environ = {k: v for k, v in _FAKE_ENVIRONMENT.items() if k != name}
                with self.assertRaises(SystemExit) as caught:
                    buildConfig(self._parse(), environ=environ)
                self.assertIn(f"{name} is required", str(caught.exception))

    def test_anInconsistentServicesAudienceStopsTheProcess(self) -> None:
        for value in ("services.lumesof.dev", "https://services.fake.lumesof.dev"):
            with self.subTest(value=value):
                with self.assertRaises(SystemExit) as caught:
                    buildConfig(
                        self._parse(), environ={**_FAKE_ENVIRONMENT, SERVICES_AUDIENCE_ENV: value}
                    )
                self.assertIn(SERVICES_AUDIENCE_ENV, str(caught.exception))

    def test_theServicesAudienceFlagIsRefused(self) -> None:
        """The value is the token environment's now; a manifest still passing
        the flag is a stale render, and the pod stops in argparse."""
        with self.assertRaises(SystemExit):
            self._parse("--services-audience=services.fake.lumesof.dev")

    def test_theDefaultBindIsTheDocumentedPort(self) -> None:
        self.assertEqual(self._parse().bind, DEFAULT_BIND)
        self.assertEqual(
            buildUvicornBindArgs(parseBindTarget(DEFAULT_BIND)),
            {"host": "0.0.0.0", "port": 50077},
        )

    def test_aUnixBindBecomesAUdsArgument(self) -> None:
        self.assertEqual(
            buildUvicornBindArgs(parseBindTarget("unix:///tmp/authority.sock")),
            {"uds": "/tmp/authority.sock"},
        )

    def test_anUnparseableBindStopsTheProcess(self) -> None:
        with self.assertRaises(SystemExit):
            parseBindTarget("http://authority:50077")

    def test_aMissingKeyFileStopsTheProcess(self) -> None:
        with self.assertRaises(SystemExit) as caught:
            loadEd25519PrivateKey(
                os.path.join(self._tmpDir.name, "absent.pem"), flag="--root-key-path"
            )
        self.assertIn("--root-key-path", str(caught.exception))

    def test_aFileThatIsNotAKeyStopsTheProcess(self) -> None:
        path = os.path.join(self._tmpDir.name, "garbage.pem")
        with open(path, "wb") as handle:
            handle.write(b"not a pem")

        with self.assertRaises(SystemExit) as caught:
            loadEd25519PrivateKey(path, flag="--root-key-path")
        self.assertIn("--root-key-path", str(caught.exception))

    def test_aNonEd25519KeyStopsTheProcess(self) -> None:
        """Every signature this authority produces is EdDSA and only EdDSA."""
        path = _writePem(
            self._tmpDir.name,
            "rsa.pem",
            rsa.generate_private_key(public_exponent=65537, key_size=2048),
        )

        with self.assertRaises(SystemExit) as caught:
            loadEd25519PrivateKey(path, flag="--root-key-path")
        self.assertIn("Ed25519", str(caught.exception))

    def test_theRootKeyFlagIsRequired(self) -> None:
        with self.assertRaises(SystemExit):
            buildParser().parse_args(
                [
                    f"--cluster-id={self._clusterId}",
                    f"--organization-id={self._organizationId}",
                ]
            )

    def test_theCapabilityKeyFlagIsRefused(self) -> None:
        """The capability half is gone, and an old deploy must not start.

        `lumectl` used to pass `--capability-key-path`. There is no capability
        key here any more, so a manifest still passing one is a stale deploy:
        argparse rejects the unknown flag and the pod stops rather than coming
        up half-configured.
        """
        with self.assertRaises(SystemExit):
            buildParser().parse_args(
                [
                    f"--root-key-path={self._rootPath}",
                    f"--capability-key-path={self._rootPath}",
                    f"--cluster-id={self._clusterId}",
                    f"--organization-id={self._organizationId}",
                ]
            )


if __name__ == "__main__":
    unittest.main()
