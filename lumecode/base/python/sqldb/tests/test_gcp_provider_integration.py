from __future__ import annotations

"""
Manual integration test for Google Secret Manager access.

This test uses ADC by default or a short-lived Google access token provided at runtime.
To use a token (valid for ~1 hour):
    export GCLOUD_ACCESS_TOKEN="$(gcloud auth print-access-token)"

How to run manually via Bazel (token is passed through the action env):
    bazel test //lumecode/base/python/sqldb:gcp_provider_integration_test \\
        --action_env=GCLOUD_ACCESS_TOKEN

Prerequisites:
- Ensure IAM access to the target secret in the active project.
- This test is for manual verification only and is tagged manual/integration.
"""

import json
import os
import unittest
from lumecode.base.python.sqldb.credentials import crdb_credential_provider
from lumecode.base.python.sqldb.credentials.crdb_credential_provider import (
    CrdbCredentialProvider,
)


class GcpProviderIntegrationTests(unittest.TestCase):
    def _shouldRunIntegrationTests(self) -> bool:
        return os.getenv("RUN_GCP_INTEGRATION_TESTS", "").lower() in {"1", "true", "yes"}

    def _runDatabaseCheck(self, databaseName: str) -> None:
        project_id = crdb_credential_provider.defaultProjectId

        try:
            provider = CrdbCredentialProvider(
                database=databaseName,
                projectId=project_id,
            )
        except Exception as exc:
            raise RuntimeError(
                "Failed to construct CrdbCredentialProvider."
            ) from exc

        try:
            secret_payload = provider.getCredentials()
        except Exception as exc:
            message = str(exc)
            lower = message.lower()
            if "default credentials" in lower or "adc" in lower:
                raise RuntimeError(
                    f"Credentials are not configured. Use ADC or set GCLOUD_ACCESS_TOKEN:\n"
                    f"  export GCLOUD_ACCESS_TOKEN=\"$(gcloud auth print-access-token)\""
                ) from exc
            if "permission" in lower or "denied" in lower or "403" in lower:
                raise RuntimeError(
                    f"Secret access denied for database={databaseName!r}. "
                    f"Check IAM permissions on the secret."
                ) from exc
            if "not found" in lower or "404" in lower:
                raise RuntimeError(
                    f"Secret not found for the given database mapping. "
                    f"Check the database name, mapping, and project."
                ) from exc
            raise RuntimeError(
                f"Failed to access secret for database={databaseName!r} via ADC."
            ) from exc

        try:
            parsed = json.loads(secret_payload)
        except Exception as exc:
            raise RuntimeError(
                "Secret payload is not valid JSON. Ensure the secret stores JSON."
            ) from exc

        required_keys = {"user", "password", "database"}
        missing = required_keys - set(parsed.keys())
        if missing:
            raise RuntimeError(
                f"Secret payload is missing required keys: {sorted(missing)}"
            )

        password = parsed["password"]
        masked_password = f"{password[:4]}{'*' * max(len(password) - 4, 0)}"
        masked_url = (
            f"cockroachdb://{parsed['user']}:{masked_password}"
            "@dev-cluster-8206.jxf.gcp-us-central1.cockroachlabs.cloud:26257/"
            f"{parsed['database']}?sslmode=verify-full"
        )
        print(
            f"Retrieved CRDB secret for user={parsed['user']!r} "
            f"database={parsed['database']!r} "
            f"password_prefix={masked_password!r}"
        )
        print(f"Masked DATABASE_URL: {masked_url}")

    def test_flowDatabaseSecretAccess(self) -> None:
        if not self._shouldRunIntegrationTests():
            self.skipTest("Skipping by default; set RUN_GCP_INTEGRATION_TESTS=1 to enable.")
        self._runDatabaseCheck("flow")

    def test_vmLifecycleDatabaseSecretAccess(self) -> None:
        if not self._shouldRunIntegrationTests():
            self.skipTest("Skipping by default; set RUN_GCP_INTEGRATION_TESTS=1 to enable.")
        self._runDatabaseCheck("vm_lifecycle")

    def test_testDbDatabaseSecretAccess(self) -> None:
        if not self._shouldRunIntegrationTests():
            self.skipTest("Skipping by default; set RUN_GCP_INTEGRATION_TESTS=1 to enable.")
        self._runDatabaseCheck("test_db")

    def test_spicedbDatabaseSecretAccess(self) -> None:
        if not self._shouldRunIntegrationTests():
            self.skipTest("Skipping by default; set RUN_GCP_INTEGRATION_TESTS=1 to enable.")
        self._runDatabaseCheck("spicedb")


if __name__ == "__main__":
    unittest.main()
