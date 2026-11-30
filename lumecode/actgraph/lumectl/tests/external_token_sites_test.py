"""`--external-token` reaches every caller-token site, from real argv through the real parser.

Each site lumectl builds a caller token at -- Cluster Manager's access
(`ClusterManagerAccess.fromArgs`), the connections commands' io
(`connections.parsers._io`), the launch mint's (`jobs/capability_token.py`
`signedInUserToken`) and the reusable cluster capability
(`jobs/cluster_capability.py` `ClusterCapabilitySource`) -- is built from
`buildParser().parse_args` of a command line carrying `--external-token -`,
`--workload-identity` and `--identity-api-url`, with the external token on
the process's stdin. Each must hand back an `external_token` source that
exchanges once, sending the selector as `resource`.

What stands at `--identity-api-url` is a loopback HTTP endpoint that answers
`POST /token` as oidc-api does, counting each exchange and recording its form:
these tests are about lumectl's plumbing at each site. The exchange against
the real oidc-api and oidc-grpc is
`//lumecode/iam/oidc/oidc_api:lumectl_cred_file_signin_test`.
"""

from __future__ import annotations

import base64
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import io
import json
import logging
import os
from pathlib import Path
import sys
import tempfile
import threading
import unittest
from urllib.parse import parse_qs
import uuid

from lumecode.actgraph.local_state.local_state import CONFIG_DIR_ENV_VAR
from lumecode.actgraph.lumectl.auth.external_account import forgetInvocationState
from lumecode.actgraph.lumectl.connections import parsers as connections_parsers
from lumecode.actgraph.lumectl.connections.commands import _openGateway
from lumecode.actgraph.lumectl.core.cli_root import buildParser
from lumecode.actgraph.lumectl.core.cluster_manager_client import ClusterManagerAccess
from lumecode.actgraph.lumectl.jobs.capability_token import signedInUserToken
from lumecode.actgraph.lumectl.jobs.cluster_capability import ClusterCapabilitySource
from lumecode.actgraph.lumectl.tests.local_state_isolation import runTests

logger = logging.getLogger(__name__)

_IDENTITY = str(uuid.UUID("6f1d2c3b-4a5e-4f60-8172-839405a6b7c8"))
_ORGANIZATION = str(uuid.UUID("0b6c2f4e-5d1a-4c8e-9f3b-2a7d6e1c9b40"))
_EXTERNAL_TOKEN = "eyJhbGciOiJSUzI1NiJ9.eyJzdWIiOiJyZXBvOmFjbWUvYXBwIn0.c2lnbmF0dXJl"


def _segment(value: dict) -> str:
    return base64.urlsafe_b64encode(json.dumps(value).encode("utf-8")).rstrip(b"=").decode("ascii")


class _TokenEndpoint:
    """`POST /token` answered as oidc-api answers an inbound exchange; records each form."""

    def __init__(self) -> None:
        self.forms: list[dict[str, list[str]]] = []
        owner = self

        class _Handler(BaseHTTPRequestHandler):
            def do_POST(self) -> None:  # noqa: N802 - http.server's name
                body = self.rfile.read(int(self.headers.get("Content-Length", "0"))).decode("ascii")
                owner.forms.append(parse_qs(body))
                token = ".".join([
                    _segment({"alg": "EdDSA", "typ": "lumesof-service-access+jwt"}),
                    _segment({
                        "sub": f"service:{_IDENTITY}",
                        "organization_id": _ORGANIZATION,
                        "email": f"ci@{_ORGANIZATION}-workloads.lumesof.dev",
                        "binding": "federated",
                    }),
                    "c2lnbmF0dXJl",
                ])
                answer = json.dumps({
                    "access_token": token,
                    "issued_token_type": "urn:ietf:params:oauth:token-type:access_token",
                    "token_type": "Bearer",
                    "expires_in": 3600,
                }).encode("ascii")
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(answer)))
                self.end_headers()
                self.wfile.write(answer)

            def log_message(self, format: str, *args: object) -> None:  # noqa: A002
                logger.info(f"token endpoint: {format % args}")

        self._server = ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
        self.origin = f"http://127.0.0.1:{self._server.server_address[1]}"
        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._server.shutdown()
        self._server.server_close()


class ExternalTokenSitesTest(unittest.TestCase):
    def setUp(self) -> None:
        logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
        # Each test is one invocation: no stdin token or exchange carried over.
        forgetInvocationState()
        self.endpoint = _TokenEndpoint()
        self.addCleanup(self.endpoint.stop)
        tmp = tempfile.TemporaryDirectory(prefix="external_token_sites_")
        self.addCleanup(tmp.cleanup)
        self.configDir = Path(tmp.name) / "config"
        self.environ = {CONFIG_DIR_ENV_VAR: str(self.configDir)}
        # `connections.parsers._io` reads the process's environment, as lumectl does.
        previousConfig = os.environ.get(CONFIG_DIR_ENV_VAR)
        os.environ[CONFIG_DIR_ENV_VAR] = str(self.configDir)
        self.addCleanup(
            (lambda: os.environ.pop(CONFIG_DIR_ENV_VAR, None))
            if previousConfig is None
            else (lambda: os.environ.__setitem__(CONFIG_DIR_ENV_VAR, previousConfig))
        )
        previousStdin = sys.stdin
        sys.stdin = io.StringIO(f"{_EXTERNAL_TOKEN}\n")
        self.addCleanup(setattr, sys, "stdin", previousStdin)

    def _args(self, *command: str):
        return buildParser().parse_args([
            "--external-token", "-", "--workload-identity", _IDENTITY,
            "--identity-api-url", self.endpoint.origin, *command,
        ])

    def _assertOneExchangeAsTheWorkload(self, source) -> None:
        self.assertEqual(source.kind, "external_token")
        first = source.getToken()
        second = source.getToken()
        self.assertTrue(first is second, "the exchanged token is held for the invocation")
        self.assertEqual(first.subject, f"service:{_IDENTITY}")
        (form,) = self.endpoint.forms
        self.assertEqual(form["resource"], [f"service:{_IDENTITY}"])
        self.assertEqual(form["subject_token"], [_EXTERNAL_TOKEN])
        self.assertEqual(form["audience"], ["identity.lumesof.dev"])
        # Nothing stored: no local state at all.
        self.assertFalse(self.configDir.exists())

    def test_clusterManagerAccessFromArgs(self) -> None:
        access = ClusterManagerAccess.fromArgs(self._args("clusters", "list"), environ=self.environ)
        self.assertTrue(access.accountState().usable)
        self._assertOneExchangeAsTheWorkload(access.requireClient().tokenSource)

    def test_theConnectionsCommandsIo(self) -> None:
        source, _client = _openGateway(connections_parsers._io(self._args("connections", "list")))
        self._assertOneExchangeAsTheWorkload(source)

    def test_theLaunchMint(self) -> None:
        args = self._args("jobs", "submit", "--app-id", "a", "--dag-file", "d.json")
        source, token = signedInUserToken(args, environ=self.environ)
        self.assertEqual(token.organizationId, _ORGANIZATION)
        self._assertOneExchangeAsTheWorkload(source)

    def test_theReusableClusterCapability(self) -> None:
        args = self._args("jobs", "list")
        capability = ClusterCapabilitySource(args, str(uuid.uuid4()), environ=self.environ)
        self._assertOneExchangeAsTheWorkload(capability.tokenSource)


if __name__ == "__main__":
    runTests()
