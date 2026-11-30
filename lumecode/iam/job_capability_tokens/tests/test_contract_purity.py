"""`contract.py` must stay importable, and usable, without `cryptography`.

This is a build-shape test with a real consequence. `server_lib` of Flow Server
depends on `:contract` for the job-submission hash and for
`readUnverifiedSubmissionBinding`, the SDK wheel embeds `server_lib`, and
`//lumesof:wheel_requirements_golden_test` fails the moment the wheel's
`Requires-Dist` gains a package the SDK does not need. The SDK client verifies
nothing, so it must not ship a crypto wheel; anything in this library that does
need one belongs in `:minter` or `:verifier`.

The check is a *fresh interpreter*, not a scan of this module's `import`
statements, because a transitive import is exactly as fatal to the wheel and a
source scan would not see one. The child process imports `contract`, calls
`readUnverifiedSubmissionBinding` on a token the real `:minter` signed with a
real Ed25519 key, and reports both the answer and every `cryptography` module
that
ended up in its `sys.modules`. `cryptography` is on the child's path -- this
test target links `:minter`, so the wheel is installed -- which is what makes
the assertion able to fail rather than passing because the package is absent.
"""

from __future__ import annotations

import json
import logging
import os
import subprocess
import sys
import unittest
import uuid

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

from lumecode.iam.job_capability_tokens.contract import jobSubmissionHashHex
from lumecode.iam.job_capability_tokens.minter import mintJobCapabilityToken
from lumecode.iam.common.testing.token_env_fixture import TEST_ISSUER

_CLUSTER_ID = uuid.UUID("0d1f9a1c-3a24-4f4c-9a1b-5c7a2b4d6e8f")
_ORGANIZATION_ID = uuid.UUID("8ac4df1e-6977-40b8-8ff0-cc9e8f413b53")
_USER_ID = uuid.UUID("e7b43f3e-bb4d-4c9f-8965-72af781334ad")
_DAG_BYTES = b"\x0a\x07trainer\x12\x08reporter"
_NOW_UNIX = 1_800_000_000
_PRINCIPAL = f"service:trainer@{_ORGANIZATION_ID}-workloads.lumesof.dev"

# Runs in a child interpreter that has imported nothing but the standard
# library. `sys.argv[1]` is the minted token.
_CHILD_PROGRAM = """
import json
import sys

from lumecode.iam.job_capability_tokens.contract import readUnverifiedSubmissionBinding

binding = readUnverifiedSubmissionBinding(sys.argv[1])
cryptoModules = sorted(
    name
    for name in sys.modules
    if name == "cryptography" or name.startswith("cryptography.")
)
print(
    json.dumps(
        {
            "submission_hash": binding.submission_hash,
            "user_id": str(binding.user_id),
            "crypto_modules": cryptoModules,
        }
    )
)
"""


class ContractPurityTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        logging.basicConfig(level=logging.INFO)

    def test_readUnverifiedSubmissionBindingWorksWithoutLoadingCryptography(self) -> None:
        token = mintJobCapabilityToken(
            signing_key=Ed25519PrivateKey.generate(),
            user_id=_USER_ID,
            cluster_id=_CLUSTER_ID,
            submission_hash=jobSubmissionHashHex(serialized_dag=_DAG_BYTES),
            service_principals=[_PRINCIPAL],
            now_unix=_NOW_UNIX,
            issuer=TEST_ISSUER,
        ).token

        result = self._runInFreshInterpreter(token)

        self.assertEqual(
            result["submission_hash"],
            jobSubmissionHashHex(serialized_dag=_DAG_BYTES),
        )
        self.assertEqual(result["user_id"], str(_USER_ID))
        self.assertEqual(
            result["crypto_modules"],
            [],
            "importing lumecode.iam.job_capability_tokens.contract pulled "
            "cryptography into a fresh interpreter; the SDK wheel embeds "
            "Flow Server's server_lib, which depends on this module, so this "
            "puts cryptography in the wheel's Requires-Dist",
        )

    def test_cryptographyIsAvailableToTheChild(self) -> None:
        """The guard on the guard: prove the child could have loaded it."""
        completed = self._run(["-c", "import cryptography; print('present')"])
        self.assertEqual(completed.stdout.strip(), "present")

    def _runInFreshInterpreter(self, token: str) -> dict[str, object]:
        completed = self._run(["-c", _CHILD_PROGRAM, token])
        return json.loads(completed.stdout)

    def _run(self, arguments: list[str]) -> subprocess.CompletedProcess[str]:
        environment = dict(os.environ)
        # The child is a bare interpreter, so it does not inherit the runfiles
        # path this test was launched with; hand it this process's own.
        environment["PYTHONPATH"] = os.pathsep.join(
            path for path in sys.path if path
        )
        completed = subprocess.run(
            [sys.executable, *arguments],
            capture_output=True,
            text=True,
            env=environment,
            check=False,
        )
        logging.info("child stdout: %s", completed.stdout)
        logging.info("child stderr: %s", completed.stderr)
        self.assertEqual(
            completed.returncode,
            0,
            f"child interpreter failed: {completed.stderr}",
        )
        return completed


if __name__ == "__main__":
    unittest.main()
