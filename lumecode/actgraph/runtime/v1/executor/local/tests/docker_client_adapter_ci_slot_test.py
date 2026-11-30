"""Every container the adapter creates carries the CI-slot label.

End to end through the real Docker SDK: the adapter drives a real
`docker.DockerClient` over a Unix socket this test owns, and the socket's server
records the `POST /containers/create` body the SDK actually sent. The label is
asserted on the wire, so a label merged into the wrong keyword argument -- or
dropped by the SDK -- fails here. No Docker daemon is involved.
"""

from __future__ import annotations

import http.server
import json
import logging
import os
import shutil
import socketserver
import tempfile
import threading
import unittest

import docker

from lumecode.actgraph.runtime.v1.executor.local.ci_slot_label import (
    CI_SLOT_LABEL,
    CI_SLOT_OVERRIDE_ENV,
)
from lumecode.actgraph.runtime.v1.executor.local.docker_api import ContainerRunSpec
from lumecode.actgraph.runtime.v1.executor.local.docker_client_adapter import (
    DockerClientAdapter,
)

_SLOT = "dev-ci-3-s1"
_CONTAINER_ID = "c0ffee" * 10 + "0123"
# The labels a real launch carries (`local_launch_spec`'s managed labels).
_MANAGED_LABELS = {
    "lumeflow.managed-by": "lumeflow-local-executor",
    "lumeflow.run-token": "run-token-1",
}


class _UnixHttpServer(socketserver.ThreadingMixIn, socketserver.UnixStreamServer):
    daemon_threads = True


class _RecordingDaemonHandler(http.server.BaseHTTPRequestHandler):
    """Answers create and inspect the way a daemon does, and records creates."""

    def address_string(self) -> str:
        return "unix"

    def _reply(self, status: int, payload: dict) -> None:
        body = json.dumps(payload).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_POST(self) -> None:  # noqa: N802 - BaseHTTPRequestHandler's name
        length = int(self.headers.get("Content-Length") or 0)
        body = json.loads(self.rfile.read(length) or b"{}")
        if "/containers/create" in self.path:
            self.server.creates.append(body)
            self._reply(201, {"Id": _CONTAINER_ID, "Warnings": []})
            return
        self._reply(404, {"message": "page not found"})

    def do_GET(self) -> None:  # noqa: N802
        if self.path.endswith(f"/containers/{_CONTAINER_ID}/json"):
            labels = self.server.creates[-1].get("Labels", {}) if self.server.creates else {}
            self._reply(
                200,
                {"Id": _CONTAINER_ID, "Name": "/probe", "Config": {"Labels": labels}, "State": {}},
            )
            return
        self._reply(404, {"message": "page not found"})

    def log_message(self, *args: object) -> None:
        return


class DockerClientAdapterCiSlotTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        socketDir = tempfile.mkdtemp(prefix="ci-slot-daemon-")
        self.addCleanup(shutil.rmtree, socketDir, True)
        socketPath = os.path.join(socketDir, "docker.sock")
        self.server = _UnixHttpServer(socketPath, _RecordingDaemonHandler)
        self.server.creates = []
        thread = threading.Thread(target=self.server.serve_forever, name="recording-daemon", daemon=True)
        thread.start()
        self.addCleanup(thread.join, 30.0)
        self.addCleanup(self.server.server_close)
        self.addCleanup(self.server.shutdown)

        savedEnv = {name: os.environ.get(name) for name in ("TEST_TMPDIR", CI_SLOT_OVERRIDE_ENV)}

        def restoreEnv() -> None:
            for name, value in savedEnv.items():
                if value is None:
                    os.environ.pop(name, None)
                else:
                    os.environ[name] = value

        self.addCleanup(restoreEnv)
        # "/" names no slot; in CI this test's own working directory sits under
        # the slot's output base, which the cwd fallback would otherwise find.
        savedCwd = os.getcwd()
        self.addCleanup(os.chdir, savedCwd)
        os.chdir("/")
        os.environ.pop(CI_SLOT_OVERRIDE_ENV, None)

        # Pinned version, so constructing the client does not probe `/version`.
        client = docker.DockerClient(base_url=f"unix://{socketPath}", version="1.41")
        self.adapter = DockerClientAdapter(client=client, requestTimeoutSeconds=60.0)
        self.addAsyncCleanup(self.adapter.async_close)

    def _setSlot(self, slot: str) -> None:
        if slot:
            os.environ["TEST_TMPDIR"] = f"/home/ci/.cache/bazel/output-bases/{slot}/execroot/_main/_tmp/t"
        else:
            os.environ["TEST_TMPDIR"] = "/home/dev/.cache/bazel/_bazel_dev/abc/execroot/_main/_tmp/t"

    async def test_aCreateInACiSlotCarriesTheSlotLabel(self) -> None:
        self._setSlot(_SLOT)
        containerId = await self.adapter.async_createContainer(
            spec=ContainerRunSpec(name="probe", image="probe:1", labels=_MANAGED_LABELS)
        )
        self.assertEqual(containerId, _CONTAINER_ID)
        self.assertEqual(len(self.server.creates), 1)
        self.assertEqual(self.server.creates[0]["Labels"], {**_MANAGED_LABELS, CI_SLOT_LABEL: _SLOT})

    async def test_aCreateOutsideCiCarriesOnlyItsOwnLabels(self) -> None:
        self._setSlot("")
        await self.adapter.async_createContainer(
            spec=ContainerRunSpec(name="probe", image="probe:1", labels=_MANAGED_LABELS)
        )
        self.assertEqual(self.server.creates[0]["Labels"], _MANAGED_LABELS)

    async def test_theSameSlotValueFromTheCallerIsAccepted(self) -> None:
        self._setSlot(_SLOT)
        await self.adapter.async_createContainer(
            spec=ContainerRunSpec(
                name="probe", image="probe:1", labels={**_MANAGED_LABELS, CI_SLOT_LABEL: _SLOT}
            )
        )
        self.assertEqual(self.server.creates[0]["Labels"][CI_SLOT_LABEL], _SLOT)

    async def test_aConflictingSlotLabelIsRefusedBeforeAnythingIsCreated(self) -> None:
        self._setSlot(_SLOT)
        with self.assertRaises(ValueError) as caught:
            await self.adapter.async_createContainer(
                spec=ContainerRunSpec(
                    name="probe",
                    image="probe:1",
                    labels={**_MANAGED_LABELS, CI_SLOT_LABEL: "another-slot"},
                )
            )
        self.assertIn("another-slot", str(caught.exception))
        self.assertEqual(self.server.creates, [])


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    unittest.main()
