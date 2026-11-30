from __future__ import annotations

import json
import os
import socket
import tempfile
import unittest
from unittest import mock
from urllib.parse import parse_qs, urlparse

from bazel.sql import sql_tool


class SqlToolTest(unittest.TestCase):
    def test_buildDbUrlUsesResolvedCaCertificateOverride(self) -> None:
        with tempfile.TemporaryDirectory(prefix="sql_tool_test_") as tempDir:
            configPath = os.path.join(tempDir, "connection.json")
            resolvedCaPath = os.path.join(tempDir, "root.crt")
            with open(configPath, "w", encoding="utf-8") as configFile:
                json.dump(
                    {
                        "cluster": "staging",
                        "host": "staging.example.com",
                        "user": "about_db_writer",
                        "port": "26257",
                        "project": "example-project",
                        "ca_cert": "workspace/relative/root.crt",
                        "database": "about_db",
                    },
                    configFile,
                )

            with mock.patch.object(
                sql_tool,
                "SecretKeeper",
            ) as secretKeeper:
                secretKeeper.return_value.get.return_value = "password"
                url = sql_tool.buildDbUrl(
                    configPath,
                    "access-token",
                    resolvedCaPath,
                )

            query = parse_qs(urlparse(url).query)
            self.assertEqual(query["sslrootcert"], [resolvedCaPath])
            secretKeeper.assert_called_once_with(
                project="example-project",
                access_token="access-token",
            )

    def test_buildUdsUrlUsesSocketDirectory(self) -> None:
        url = sql_tool._buildUdsUrl("/tmp/crdb-sock", 25432, database="flow")

        self.assertEqual(
            url,
            "postgresql://root@/flow?host=/tmp/crdb-sock&port=25432&sslmode=disable",
        )

    def test_discoverUdsPortFindsPostgresSocket(self) -> None:
        with tempfile.TemporaryDirectory(prefix="sql_tool_test_") as socketDir:
            socketPath = os.path.join(socketDir, ".s.PGSQL.25432")
            serverSocket = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            try:
                serverSocket.bind(socketPath)

                self.assertEqual(sql_tool._discoverUdsPort(socketDir), 25432)
            finally:
                serverSocket.close()

    def test_waitForCrdbReadyProbesOverUds(self) -> None:
        with tempfile.TemporaryDirectory(prefix="sql_tool_test_") as socketDir:
            socketPath = os.path.join(socketDir, ".s.PGSQL.25432")
            serverSocket = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            try:
                serverSocket.bind(socketPath)
                completedProcess = mock.Mock(returncode=0)
                with mock.patch.object(sql_tool.subprocess, "run", return_value=completedProcess) as runMock:
                    port = sql_tool._waitForCrdbReady(
                        "/tools/cockroach",
                        socketDir,
                        timeoutSecs=1.0,
                    )

                self.assertEqual(port, 25432)
                runMock.assert_called_once_with(
                    [
                        "/tools/cockroach",
                        "sql",
                        "--url",
                        sql_tool._buildUdsUrl(socketDir, 25432),
                        "-e",
                        "select 1",
                    ],
                    check=False,
                    stdout=sql_tool.subprocess.DEVNULL,
                    stderr=sql_tool.subprocess.DEVNULL,
                )
            finally:
                serverSocket.close()


if __name__ == "__main__":
    unittest.main()
