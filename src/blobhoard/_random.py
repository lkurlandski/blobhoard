"""
Deterministic randomness for shuffles, splits and samples.

Stream orders, splits and samples must be pure functions of their arguments: a resumed job
recomputes its order and skips what it already consumed, so the same arguments must give the
same order in every process, on every machine and with every NumPy version. NumPy's
`Generator` does not promise stable streams across versions, so everything here is built from
two small, fully specified functions on 64-bit integers:

- SplitMix64, a fast hash with good avalanche, for keys and per-value scores;
- a keyed Feistel network with cycle walking, a bijection of [0, n) whose i-th element is
  computed directly. A worker evaluates the permutation only at the positions it reads, so an
  exact shuffle of 10^9 objects needs no 8 GB permutation array.

Both are vectorized over NumPy uint64 arrays (which wrap on overflow, as the algorithms need).
"""

from __future__ import annotations

import hashlib
import json

import numpy as np

__all__ = ["Permutation", "derive_key", "splitmix64", "uniform"]

_GOLDEN = np.uint64(0x9E3779B97F4A7C15)
_M1 = np.uint64(0xBF58476D1CE4E5B9)
_M2 = np.uint64(0x94D049BB133111EB)
_ROUNDS = 8


def splitmix64(x: np.ndarray) -> np.ndarray:
    """
    The SplitMix64 finalizer of `x + golden ratio`, element-wise.

    Args:
        x: A uint64 array (scalars must be passed as one-element arrays: NumPy warns on scalar
            overflow, and the algorithm relies on wrapping).
    """
    z = np.asarray(x, dtype=np.uint64) + _GOLDEN
    z = (z ^ (z >> np.uint64(30))) * _M1
    z = (z ^ (z >> np.uint64(27))) * _M2
    return z ^ (z >> np.uint64(31))


def derive_key(*parts: int | str) -> int:
    """
    A 64-bit key from integers and strings (for example a seed, an epoch and a purpose), so
    that different uses of one seed are independent.
    """
    text = json.dumps(list(parts), separators=(",", ":"))
    return int.from_bytes(hashlib.sha256(text.encode()).digest()[:8], "little")


def uniform(values: np.ndarray, key: int) -> np.ndarray:
    """
    A score in [0, 1) for every uint64 value, uniform and independent across keys.

    Args:
        values: uint64 values to score (equal values get equal scores).
        key: From `derive_key`.
    """
    mixed = splitmix64(np.asarray(values, dtype=np.uint64) ^ np.uint64(key))
    return (mixed >> np.uint64(11)).astype(np.float64) * (1.0 / (1 << 53))


class Permutation:
    """
    A keyed pseudo-random bijection of [0, n), evaluated at any positions.

    A balanced Feistel network permutes [0, 4^h) for the smallest h with 4^h >= n; values that
    land outside [0, n) are encrypted again until they fall inside (cycle walking), which keeps
    the map a bijection of [0, n). Since 4^h < 4n, a position needs fewer than four rounds of
    walking on average.

    Args:
        n: The size of the domain.
        key: From `derive_key`.

    Attributes:
        n: The size of the domain.
    """

    def __init__(self, n: int, key: int) -> None:
        if n < 0:
            raise ValueError(f"A permutation needs n >= 0, got {n}.")
        self.n = n
        half = 1
        while 1 << (2 * half) < n:
            half += 1
        self._half = np.uint64(half)
        self._mask = np.uint64((1 << half) - 1)
        base = np.uint64(key)
        self._round_keys = splitmix64(np.arange(_ROUNDS, dtype=np.uint64) ^ base)

    def __call__(self, positions: np.ndarray) -> np.ndarray:
        """
        The permuted values of `positions` (each in [0, n)), as int64.
        """
        x = np.asarray(positions, dtype=np.uint64)
        if self.n <= 1:
            return x.astype(np.int64)
        out = self._encrypt(x)
        n = np.uint64(self.n)
        while (outside := out >= n).any():
            out[outside] = self._encrypt(out[outside])
        return out.astype(np.int64)

    def _encrypt(self, x: np.ndarray) -> np.ndarray:
        left = x >> self._half
        right = x & self._mask
        for k in self._round_keys:
            left, right = right, left ^ (splitmix64(right ^ k) & self._mask)
        return (left << self._half) | right
