# tests/test_operator_descriptor.py
import asyncio
import json
import unittest
from unittest.mock import patch

from lumecode.actgraph.runtime.v1.operator.operator_descriptor import (
    OperatorDescriptor,
    OperatorDescriptorError,
)

class FakeResponse:
    def __init__(self, *, status_code=200, headers=None, json_data=None, content=None):
        self.status_code = status_code
        self.headers = headers or {}
        self._json = json_data
        if content is None and json_data is not None:
            content = json.dumps(json_data).encode()
        self.content = content if content is not None else b""

    def json(self):
        return self._json

    def raise_for_status(self):
        if self.status_code >= 400:
            raise Exception(f"HTTP {self.status_code}")

class FakeSession:
    def __init__(self, script):
        self.script = {k: list(v) for k, v in script.items()}
        self.calls = []

    def get(self, url, headers=None, params=None):
        self.calls.append((url, headers or {}, params))
        key = url
        if key not in self.script or not self.script[key]:
            raise AssertionError(f"No scripted response for {url}")
        return self.script[key].pop(0)

class OperatorDescriptorTests(unittest.TestCase):
    def test_getLabelsSimpleManifest(self):
        manifest = {
            "mediaType": "application/vnd.docker.distribution.manifest.v2+json",
            "config": {"digest": "sha256:cfg"},
        }
        config = {"config": {"Labels": {"a": "1", "b": "2"}}}

        script = {
            "https://registry-1.docker.io/v2/library/ubuntu/manifests/latest": [
                FakeResponse(json_data=manifest)
            ],
            "https://registry-1.docker.io/v2/library/ubuntu/blobs/sha256:cfg": [
                FakeResponse(json_data=config)
            ],
        }

        with patch("lumecode.actgraph.runtime.v1.operator.operator_descriptor.requests.Session") as MockSession:
            MockSession.return_value = FakeSession(script)
            od = OperatorDescriptor(name="op", info={"url": "docker.io/library/ubuntu:latest"})
            labels = asyncio.run(od.async_getLabels())
            self.assertEqual(labels, {"a": "1", "b": "2"})

    def test_getLabelsViaIndexSelectsLinuxAmd64(self):
        index = {
            "mediaType": "application/vnd.docker.distribution.manifest.list.v2+json",
            "manifests": [
                {"digest": "sha256:notpicked", "platform": {"os": "linux", "architecture": "arm64"}},
                {"digest": "sha256:picked", "platform": {"os": "linux", "architecture": "amd64"}},
            ],
        }
        manifest = {"mediaType": "application/vnd.docker.distribution.manifest.v2+json", "config": {"digest": "sha256:cfg2"}}
        config = {"config": {"Labels": {"x": "y"}}}

        script = {
            "https://example.io/v2/repo/image/manifests/latest": [FakeResponse(json_data=index)],
            "https://example.io/v2/repo/image/manifests/sha256:picked": [FakeResponse(json_data=manifest)],
            "https://example.io/v2/repo/image/blobs/sha256:cfg2": [FakeResponse(json_data=config)],
        }

        with patch("lumecode.actgraph.runtime.v1.operator.operator_descriptor.requests.Session") as MockSession:
            MockSession.return_value = FakeSession(script)
            od = OperatorDescriptor(name="op", info={"url": "example.io/repo/image:latest"})
            labels = asyncio.run(od.async_getLabels())
            self.assertEqual(labels, {"x": "y"})

    def test_lumesofOperatorInfoHappyPath(self):
        manifest = {"mediaType": "application/vnd.docker.distribution.manifest.v2+json", "config": {"digest": "sha256:cfg"}}
        payload = {"version": "1.2.3", "capabilities": ["a", "b"]}
        config = {"config": {"Labels": {"lumesof_operator_info": json.dumps(payload)}}}

        script = {
            "https://reg.io/v2/r/i/manifests/latest": [FakeResponse(json_data=manifest)],
            "https://reg.io/v2/r/i/blobs/sha256:cfg": [FakeResponse(json_data=config)],
        }

        with patch("lumecode.actgraph.runtime.v1.operator.operator_descriptor.requests.Session") as MockSession:
            MockSession.return_value = FakeSession(script)
            od = OperatorDescriptor(name="op", info={"url": "reg.io/r/i:latest"})
            info = asyncio.run(od.async_getLumesofOperatorInfo())
            self.assertEqual(info, payload)

    def test_lumesofOperatorInfoMissing(self):
        manifest = {"mediaType": "application/vnd.docker.distribution.manifest.v2+json", "config": {"digest": "sha256:cfg"}}
        config = {"config": {"Labels": {"other": "x"}}}

        script = {
            "https://reg.io/v2/r/i/manifests/latest": [FakeResponse(json_data=manifest)],
            "https://reg.io/v2/r/i/blobs/sha256:cfg": [FakeResponse(json_data=config)],
        }

        with patch("lumecode.actgraph.runtime.v1.operator.operator_descriptor.requests.Session") as MockSession:
            MockSession.return_value = FakeSession(script)
            od = OperatorDescriptor(name="op", info={"url": "reg.io/r/i:latest"})
            with self.assertRaisesRegex(OperatorDescriptorError, "not found"):
                asyncio.run(od.async_getLumesofOperatorInfo())

    def test_lumesofOperatorInfoBadJson(self):
        manifest = {"mediaType": "application/vnd.docker.distribution.manifest.v2+json", "config": {"digest": "sha256:cfg"}}
        config = {"config": {"Labels": {"lumesof_operator_info": "{bad json"}}}

        script = {
            "https://reg.io/v2/r/i/manifests/latest": [FakeResponse(json_data=manifest)],
            "https://reg.io/v2/r/i/blobs/sha256:cfg": [FakeResponse(json_data=config)],
        }

        with patch("lumecode.actgraph.runtime.v1.operator.operator_descriptor.requests.Session") as MockSession:
            MockSession.return_value = FakeSession(script)
            od = OperatorDescriptor(name="op", info={"url": "reg.io/r/i:latest"})
            with self.assertRaisesRegex(OperatorDescriptorError, "not valid JSON"):
                asyncio.run(od.async_getLumesofOperatorInfo())

    def test_bearerChallengeIsHandled(self):
        # First GET 401 with WWW-Authenticate -> token endpoint -> retry succeeds.
        www = 'Bearer realm="https://auth.example/token",service="reg",scope="repository:r/i:pull"'
        manifest = {"mediaType": "application/vnd.docker.distribution.manifest.v2+json", "config": {"digest": "sha256:cfg"}}
        config = {"config": {"Labels": {}}}

        script = {
            "https://reg.io/v2/r/i/manifests/latest": [
                FakeResponse(status_code=401, headers={"Www-Authenticate": www}),
                FakeResponse(json_data=manifest),
            ],
            "https://auth.example/token": [FakeResponse(json_data={"token": "TKN"})],
            "https://reg.io/v2/r/i/blobs/sha256:cfg": [FakeResponse(json_data=config)],
        }

        with patch("lumecode.actgraph.runtime.v1.operator.operator_descriptor.requests.Session") as MockSession:
            MockSession.return_value = FakeSession(script)
            od = OperatorDescriptor(name="op", info={"url": "reg.io/r/i:latest"})
            labels = asyncio.run(od.async_getLabels())
            self.assertEqual(labels, {})

    def test_googleBearerPreAuthForGcr(self):
        manifest = {"mediaType": "application/vnd.docker.distribution.manifest.v2+json", "config": {"digest": "sha256:cfg"}}
        config = {"config": {"Labels": {}}}

        script = {
            "https://gcr.io/v2/p/r/i/manifests/latest": [FakeResponse(json_data=manifest)],
            "https://gcr.io/v2/p/r/i/blobs/sha256:cfg": [FakeResponse(json_data=config)],
        }

        with patch("lumecode.actgraph.runtime.v1.operator.operator_descriptor.requests.Session") as MockSession, \
             patch("lumecode.actgraph.runtime.v1.operator.operator_descriptor.OperatorDescriptor._google_bearer_token", return_value="ya29.token") as mock_tok:
            fake = FakeSession(script)
            MockSession.return_value = fake
            od = OperatorDescriptor(name="op", info={"url": "gcr.io/p/r/i:latest"})
            _ = asyncio.run(od.async_getLabels())
            # First call should already include Authorization header (pre-auth)
            first_headers = fake.calls[0][1]
            self.assertIn("Authorization", first_headers)
            self.assertTrue(first_headers["Authorization"].startswith("Bearer "))
            mock_tok.assert_called_once()

    def test_dockerHubShortHostNormalized(self):
        # Ensure docker.io maps to registry-1.docker.io URLs
        manifest = {"mediaType": "application/vnd.docker.distribution.manifest.v2+json", "config": {"digest": "sha256:cfg"}}
        config = {"config": {"Labels": {}}}
        script = {
            "https://registry-1.docker.io/v2/library/ubuntu/manifests/latest": [FakeResponse(json_data=manifest)],
            "https://registry-1.docker.io/v2/library/ubuntu/blobs/sha256:cfg": [FakeResponse(json_data=config)],
        }
        with patch("lumecode.actgraph.runtime.v1.operator.operator_descriptor.requests.Session") as MockSession:
            fake = FakeSession(script)
            MockSession.return_value = fake
            od = OperatorDescriptor(name="op", info={"url": "docker.io/library/ubuntu:latest"})
            _ = asyncio.run(od.async_getLabels())
            # Validate the first call used the normalized host
            self.assertTrue(fake.calls[0][0].startswith("https://registry-1.docker.io/v2/"))

if __name__ == "__main__":
    unittest.main()
