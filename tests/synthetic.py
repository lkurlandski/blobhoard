"""Deterministic synthetic datasets for tests and benchmarks.

Real datasets are never committed. Everything here is generated from a seed, so a dataset is
fully described by its `DatasetSpec` and can be regenerated anywhere.

Objects are generated lazily in fixed 64 KiB blocks, each seeded independently. That gives three
properties the store's tests rely on:

* any byte range of an object can be produced without generating the rest of it, so range-read
  tests can check against ground truth cheaply;
* chunked iteration yields the same bytes whatever chunk size is used;
* memory stays bounded by the chunk size, so multi-GB objects can be streamed through the store
  while a test watches peak memory.

Content kinds approximate the compressibility of common payloads:

``random``      incompressible (already-compressed media, encrypted data, archives)
``structured``  partly compressible (float tensors, checkpoints, uncompressed images)
``text``        highly compressible (documents, JSON, logs, source code)
``mixed``       each block independently drawn from the three kinds above
"""

from __future__ import annotations

import hashlib
import math
import random
from collections.abc import Iterator
from collections.abc import Mapping
from dataclasses import dataclass
from dataclasses import field
from pathlib import Path
from typing import Literal

KiB = 1 << 10
MiB = 1 << 20
GiB = 1 << 30

BLOCK_SIZE = 64 * KiB

Kind = Literal["random", "structured", "text", "mixed"]
KINDS: tuple[Kind, ...] = ("random", "structured", "text", "mixed")
_BASE_KINDS: tuple[Kind, ...] = ("random", "structured", "text")


# --------------------------------------------------------------------------------------------
# Size distributions
# --------------------------------------------------------------------------------------------


@dataclass(frozen=True)
class LogNormal:
    """
    Log-normal sizes with the given median, clipped to ``[minimum, maximum]``.

    Attributes:
        median: Median size in bytes.
        sigma: Standard deviation of the log of the size.
        minimum, maximum: The clipping bounds.
    """

    median: int
    sigma: float
    minimum: int
    maximum: int

    def sample(self, rng: random.Random) -> int:
        size = round(rng.lognormvariate(math.log(self.median), self.sigma))
        return min(max(size, self.minimum), self.maximum)


@dataclass(frozen=True)
class Pareto:
    """
    Heavy-tailed sizes: ``minimum * Pareto(alpha)``, clipped to ``maximum``.

    Attributes:
        alpha: The Pareto shape; smaller means a heavier tail.
        minimum: The smallest size.
        maximum: The clipping bound.
    """

    alpha: float
    minimum: int
    maximum: int

    def sample(self, rng: random.Random) -> int:
        return min(round(self.minimum * rng.paretovariate(self.alpha)), self.maximum)


@dataclass(frozen=True)
class Mixture:
    """
    Draws each size from one of several distributions, chosen by weight.

    Attributes:
        parts: (weight, distribution) pairs.
    """

    parts: tuple[tuple[float, SizeDistribution], ...]

    def sample(self, rng: random.Random) -> int:
        weights = [w for w, _ in self.parts]
        (dist,) = rng.choices([d for _, d in self.parts], weights=weights)
        return dist.sample(rng)

    @property
    def minimum(self) -> int:
        return min(d.minimum for _, d in self.parts)

    @property
    def maximum(self) -> int:
        return max(d.maximum for _, d in self.parts)


@dataclass(frozen=True)
class Fixed:
    """
    Every object has exactly ``size`` bytes.

    Attributes:
        size: The size in bytes.
    """

    size: int

    def sample(self, rng: random.Random) -> int:
        return self.size

    @property
    def minimum(self) -> int:
        return self.size

    @property
    def maximum(self) -> int:
        return self.size


type SizeDistribution = LogNormal | Pareto | Mixture | Fixed

#: Named presets. The workload is dominated by large objects, so most presets are too;
#: ``small`` exists as a contrast to show where per-object overhead starts to matter.
SIZE_PRESETS: dict[str, SizeDistribution] = {
    "small": LogNormal(median=32 * KiB, sigma=1.0, minimum=1 * KiB, maximum=512 * KiB),
    "lognormal_100k": LogNormal(median=100_000, sigma=1.0, minimum=4 * KiB, maximum=8 * MiB),
    "large": LogNormal(median=2 * MiB, sigma=1.0, minimum=128 * KiB, maximum=64 * MiB),
    "heavy_tail": Pareto(alpha=1.2, minimum=256 * KiB, maximum=512 * MiB),
    "mixed": Mixture(
        (
            (0.2, LogNormal(median=32 * KiB, sigma=1.0, minimum=1 * KiB, maximum=512 * KiB)),
            (0.6, LogNormal(median=2 * MiB, sigma=1.0, minimum=128 * KiB, maximum=64 * MiB)),
            (0.2, Pareto(alpha=1.2, minimum=16 * MiB, maximum=1 * GiB)),
        )
    ),
}


# --------------------------------------------------------------------------------------------
# Content
# --------------------------------------------------------------------------------------------

_WORD_TEXT = (
    "the of and to in is that for it as was with be by on not he this are or his from at which "
    "but have an they you were her all she there would their we him been has when who will "
    "more no if out so said what up its about into than them can only other new some could "
    "time these two may then do first any my now such like our over man me even most made "
    "after also did many before must through back years where much your way well down should "
    "because each just store shard index digest offset length codec object stream sample batch "
    "worker rank epoch "
)
_WORDS = tuple(_WORD_TEXT.split())


def _make_phrases() -> tuple[bytes, ...]:
    rng = random.Random(0x5EED)
    phrases: list[bytes] = []
    for _ in range(512):
        words = rng.choices(_WORDS, k=rng.randint(4, 12))
        end = rng.choice((" ", " ", " ", ". ", ", ", "\n"))
        phrases.append((" ".join(words) + end).encode())
    return tuple(phrases)


_PHRASES = _make_phrases()


def _seed(*parts: int | str) -> int:
    digest = hashlib.blake2b(":".join(map(str, parts)).encode(), digest_size=8).digest()
    return int.from_bytes(digest, "little")


def _block(kind: Kind, content_seed: int, index: int, length: int) -> bytes:
    """Return the first ``length`` bytes of block ``index`` of an object."""
    rng = random.Random(_seed(content_seed, index))
    if kind == "mixed":
        kind = rng.choices(_BASE_KINDS, weights=(2, 2, 1))[0]
    if kind == "random":
        return rng.randbytes(length)
    if kind == "text":
        out = bytearray()
        while len(out) < length:
            out += b"".join(rng.choices(_PHRASES, k=256))
        return bytes(out[:length])
    # "structured": a per-object 4 KiB record repeated, with the low byte of every 32-bit word
    # randomized, roughly like float32 data whose mantissa noise does not compress.
    base = random.Random(_seed(content_seed, "base")).randbytes(4 * KiB)
    buf = bytearray(base * -(-length // len(base)))[:length]
    noise_len = len(buf[::4])
    buf[::4] = rng.randbytes(noise_len)
    return bytes(buf)


@dataclass(frozen=True)
class SyntheticObject:
    """
    One generated object. Its bytes are produced on demand and never cached.

    Attributes:
        index: Position in its dataset.
        size: Size in bytes.
        kind: The kind of content.
        content_seed: Seed of the content; equal for duplicates.
    """

    index: int
    size: int
    kind: Kind
    content_seed: int

    def read(self, offset: int = 0, length: int | None = None) -> bytes:
        """Return ``length`` bytes starting at ``offset`` (to the end if ``length`` is None)."""
        if offset < 0 or (length is not None and length < 0):
            raise ValueError("offset and length must be non-negative")
        end = self.size if length is None else min(self.size, offset + length)
        if offset >= end:
            return b""
        first, last = offset // BLOCK_SIZE, (end - 1) // BLOCK_SIZE
        parts: list[bytes] = []
        for b in range(first, last + 1):
            block_start = b * BLOCK_SIZE
            block_len = min(BLOCK_SIZE, self.size - block_start)
            data = _block(self.kind, self.content_seed, b, block_len)
            lo = max(offset, block_start) - block_start
            hi = min(end, block_start + block_len) - block_start
            parts.append(data[lo:hi])
        return b"".join(parts)

    def chunks(self, chunk_size: int = 1 * MiB) -> Iterator[bytes]:
        """Yield the object in ``chunk_size`` pieces; peak memory is O(chunk_size)."""
        if chunk_size <= 0:
            raise ValueError("chunk_size must be positive")
        pending = bytearray()
        for b in range(-(-self.size // BLOCK_SIZE)):
            block_len = min(BLOCK_SIZE, self.size - b * BLOCK_SIZE)
            pending += _block(self.kind, self.content_seed, b, block_len)
            whole = len(pending) - len(pending) % chunk_size
            with memoryview(pending) as view:
                for start in range(0, whole, chunk_size):
                    yield bytes(view[start : start + chunk_size])
            del pending[:whole]
        if pending:
            yield bytes(pending)

    def sha256(self) -> str:
        """Hex SHA-256 of the full content, computed by streaming."""
        h = hashlib.sha256()
        for chunk in self.chunks():
            h.update(chunk)
        return h.hexdigest()


# --------------------------------------------------------------------------------------------
# Datasets
# --------------------------------------------------------------------------------------------


@dataclass(frozen=True)
class DatasetSpec:
    """
    A reproducible synthetic dataset.

    Attributes:
        count: number of objects.
        sizes: a `SizeDistribution` or the name of a preset in `SIZE_PRESETS`.
        kinds: relative weights of content kinds.
        duplicate_fraction: probability that an object repeats the content of an earlier one
            (to exercise deduplication).
        seed: master seed; two specs that compare equal generate identical data.
    """

    count: int
    sizes: SizeDistribution | str = "large"
    kinds: Mapping[Kind, float] = field(
        default_factory=lambda: {"random": 0.5, "structured": 0.3, "text": 0.2}
    )
    duplicate_fraction: float = 0.0
    seed: int = 0

    @property
    def size_distribution(self) -> SizeDistribution:
        return SIZE_PRESETS[self.sizes] if isinstance(self.sizes, str) else self.sizes


def generate(spec: DatasetSpec) -> Iterator[SyntheticObject]:
    """Yield the objects of ``spec`` in order. Cheap: no content is generated here."""
    if not 0.0 <= spec.duplicate_fraction < 1.0:
        raise ValueError("duplicate_fraction must be in [0, 1)")
    rng = random.Random(_seed(spec.seed, "dataset"))
    dist = spec.size_distribution
    kinds = list(spec.kinds)
    weights = [spec.kinds[k] for k in kinds]
    emitted: list[SyntheticObject] = []
    for i in range(spec.count):
        if emitted and rng.random() < spec.duplicate_fraction:
            src = rng.choice(emitted)
            obj = SyntheticObject(i, src.size, src.kind, src.content_seed)
        else:
            (kind,) = rng.choices(kinds, weights=weights)
            obj = SyntheticObject(i, dist.sample(rng), kind, _seed(spec.seed, "object", i))
        emitted.append(obj)
        yield obj


def write_files(spec: DatasetSpec, root: Path, *, fanout: int = 2) -> list[Path]:
    """Write ``spec`` as one file per object under ``root`` (the raw-files baseline).

    Files go into ``fanout`` levels of two-hex-digit subdirectories to keep directories small.
    """
    paths: list[Path] = []
    for obj in generate(spec):
        name = f"{obj.index:08x}"
        sub = [name[-2 * (k + 1) : len(name) - 2 * k] for k in range(fanout)]
        path = root.joinpath(*sub, f"{name}.{obj.kind}.bin")
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("wb") as f:
            for chunk in obj.chunks():
                f.write(chunk)
        paths.append(path)
    return paths
