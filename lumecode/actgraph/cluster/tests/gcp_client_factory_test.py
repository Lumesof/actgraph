import unittest

from lumecode.actgraph.cluster.gcp_client_factory import GcpClientFactory


class GcpClientFactoryTests(unittest.TestCase):
    def test_createsExplicitTokenCredentials(self) -> None:
        factory = GcpClientFactory(access_token="token-123")

        self.assertEqual(factory.credentials.token, "token-123")

    def test_rejectsEmptyAccessToken(self) -> None:
        with self.assertRaisesRegex(ValueError, "gcloud-access-token is required"):
            GcpClientFactory(access_token="  ")


if __name__ == "__main__":
    unittest.main()
