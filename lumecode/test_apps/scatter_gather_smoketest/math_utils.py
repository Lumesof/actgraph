from __future__ import annotations

import math


def computeGcd(*, m: int, n: int) -> int:
    return abs(math.gcd(m, n))


def computeLcm(*, m: int, n: int) -> int:
    if m == 0 or n == 0:
        return 0
    return abs((m * n) // computeGcd(m=m, n=n))


def computeProduct(*, left: int, right: int) -> int:
    return left * right
