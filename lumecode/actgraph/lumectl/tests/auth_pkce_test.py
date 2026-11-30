from __future__ import annotations

import logging
import re
import unittest

from lumecode.actgraph.lumectl.auth.pkce import buildChallenge, newPkcePair
from lumecode.actgraph.lumectl.tests.local_state_isolation import runTests


class AuthPkceTest(unittest.TestCase):
    def test_challengeMatchesRfc7636AppendixB(self) -> None:
        self.assertEqual(
            buildChallenge("dBjftJeZ4CVP-mB92K27uhbUJU1p1r_wW1gFWFOEjXk"),
            "E9Melhoa2OwvFrEMTJguCHaoeK1t8URWbuGJSstw-cM",
        )

    def test_newPairHasA43CharacterUrlSafeVerifierAndItsChallenge(self) -> None:
        pair = newPkcePair()
        self.assertRegex(pair.verifier, re.compile(r"\A[A-Za-z0-9_-]{43}\Z"))
        self.assertRegex(pair.challenge, re.compile(r"\A[A-Za-z0-9_-]{43}\Z"))
        self.assertEqual(pair.challenge, buildChallenge(pair.verifier))

    def test_newPairsAreFresh(self) -> None:
        self.assertNotEqual(newPkcePair().verifier, newPkcePair().verifier)

    def test_reprOmitsTheVerifier(self) -> None:
        pair = newPkcePair()
        self.assertNotIn(pair.verifier, repr(pair))


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    runTests()
