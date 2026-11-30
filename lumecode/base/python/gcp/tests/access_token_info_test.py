from __future__ import annotations

import datetime
import logging
import unittest

from lumecode.base.python.gcp.access_token_info import (
    AccessTokenInfoError,
    async_probeAccessToken,
)


class _FakeTransport:
    def __init__(self, response=None, error: Exception | None = None) -> None:
        self.response = response
        self.error = error
        self.receivedToken: str | None = None

    async def async_probe(self, accessToken: str):
        self.receivedToken = accessToken
        if self.error is not None:
            raise self.error
        return self.response


class AccessTokenInfoTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        logging.basicConfig(level=logging.INFO)

    async def test_returnsOnlyObservableSafeFacts(self) -> None:
        transport = _FakeTransport(
            {
                "email": "engineer@lumesof.dev",
                "expires_at": 1785211200,
                "scope": "scope-b scope-a scope-a",
                "access_token": "TOKEN_MARKER",
            }
        )

        info = await async_probeAccessToken("TOKEN_MARKER", transport=transport)

        self.assertEqual(transport.receivedToken, "TOKEN_MARKER")
        self.assertEqual(info.principal, "engineer@lumesof.dev")
        self.assertEqual(
            info.expiry,
            datetime.datetime.fromtimestamp(
                1785211200,
                tz=datetime.timezone.utc,
            ),
        )
        self.assertEqual(info.scopes, ("scope-a", "scope-b"))
        self.assertNotIn("TOKEN_MARKER", repr(info))

    async def test_doesNotFabricateMissingFacts(self) -> None:
        info = await async_probeAccessToken(
            "token",
            transport=_FakeTransport({}),
        )

        self.assertIsNone(info.principal)
        self.assertIsNone(info.expiry)
        self.assertEqual(info.scopes, ())

    async def test_redactsTransportFailure(self) -> None:
        with self.assertRaises(AccessTokenInfoError) as context:
            await async_probeAccessToken(
                "TOKEN_MARKER",
                transport=_FakeTransport(error=RuntimeError("TOKEN_MARKER")),
            )

        self.assertNotIn("TOKEN_MARKER", str(context.exception))
        self.assertIsNone(context.exception.__cause__)


if __name__ == "__main__":
    unittest.main()
