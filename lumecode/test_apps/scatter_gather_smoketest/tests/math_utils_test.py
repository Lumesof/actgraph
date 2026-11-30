from __future__ import annotations

import unittest

from lumecode.test_apps.scatter_gather_smoketest.math_utils import computeGcd
from lumecode.test_apps.scatter_gather_smoketest.math_utils import computeLcm
from lumecode.test_apps.scatter_gather_smoketest.math_utils import computeProduct


class MathUtilsTests(unittest.TestCase):
    def test_computeGcdHandlesSignedValues(self) -> None:
        self.assertEqual(computeGcd(m=54, n=24), 6)
        self.assertEqual(computeGcd(m=-54, n=24), 6)
        self.assertEqual(computeGcd(m=0, n=0), 0)

    def test_computeLcmHandlesZerosAndSigns(self) -> None:
        self.assertEqual(computeLcm(m=4, n=6), 12)
        self.assertEqual(computeLcm(m=0, n=6), 0)
        self.assertEqual(computeLcm(m=-4, n=6), 12)

    def test_computeProductMatchesLcmGcdIdentity(self) -> None:
        for m, n in ((12, 18), (21, 6), (-9, 6), (0, 9)):
            self.assertEqual(
                abs(computeProduct(left=m, right=n)),
                computeProduct(left=computeLcm(m=m, n=n), right=computeGcd(m=m, n=n)),
            )


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
