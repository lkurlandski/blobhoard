"""
Tests for the deterministic randomness behind shuffles, splits and samples: fixed outputs (so
orders never change between versions), bijectivity and uniformity.
"""

from __future__ import annotations

import numpy as np
from hypothesis import given
from hypothesis import strategies as st

from blobhoard._random import Permutation
from blobhoard._random import derive_key
from blobhoard._random import splitmix64
from blobhoard._random import uniform


def test_splitmix64_matches_the_reference_sequence():
    # The first two outputs of the reference SplitMix64 generator seeded with 0.
    out = splitmix64(np.array([0, 0x9E3779B97F4A7C15], dtype=np.uint64))
    assert out.tolist() == [0xE220A8397B1DCDAF, 0x6E789E6AA1B965F4]


def test_outputs_are_pinned():
    # Resumed jobs recompute their order: these values must never change.
    key = derive_key("x", 1)
    assert key == 13877759174259720281
    assert Permutation(10, key)(np.arange(10)).tolist() == [3, 5, 1, 9, 6, 8, 2, 4, 7, 0]
    assert Permutation(1000, 7)(np.arange(5)).tolist() == [723, 504, 108, 73, 599]
    scores = uniform(np.array([1, 2, 3], dtype=np.uint64), 5).tolist()
    assert scores == [0.43145581774497377, 0.3898297483912715, 0.7398170143550824]


def test_derived_keys_differ_by_every_part():
    keys = {derive_key("units", s, e) for s in range(10) for e in range(10)}
    assert len(keys) == 100
    assert derive_key("a", 1) != derive_key("b", 1)
    assert derive_key(1, 2) != derive_key("1", 2)


@given(st.integers(0, 3000), st.integers(0, 2**64 - 1))
def test_permutation_is_a_bijection(n: int, key: int):
    values = Permutation(n, key)(np.arange(n))
    assert sorted(values.tolist()) == list(range(n))


def test_permutation_at_positions_matches_the_whole():
    p = Permutation(12345, derive_key("k"))
    whole = p(np.arange(12345))
    positions = np.array([12344, 0, 77, 5000, 77])
    assert p(positions).tolist() == whole[positions].tolist()


def test_permutations_are_uniform():
    n, trials = 6, 12000
    counts = np.zeros((n, n))
    for k in range(trials):
        counts[np.arange(n), Permutation(n, derive_key(k))(np.arange(n))] += 1
    expected = trials / n
    chi2 = (((counts - expected) ** 2) / expected).sum()
    # 25 degrees of freedom: the 0.999 quantile is about 52.6.
    assert chi2 < 52.6
    # Pairs: position 0 maps below position 1 in about half the permutations.
    below = 0
    for k in range(2000):
        first, second = Permutation(n, derive_key("pair", k))(np.arange(2)).tolist()
        below += first < second
    assert 900 < below < 1100


def test_uniform_scores_are_in_range_and_balanced():
    scores = uniform(np.arange(100000, dtype=np.uint64), derive_key("u"))
    assert scores.min() >= 0.0
    assert scores.max() < 1.0
    hist, _ = np.histogram(scores, bins=10, range=(0, 1))
    assert (np.abs(hist - 10000) < 500).all()
