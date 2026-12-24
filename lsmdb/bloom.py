"""A Bloom filter, written from scratch.

A Bloom filter answers "is this key in the file?" with either "definitely
not" or "maybe". It is a bit array of ``m`` bits. To add a key, set ``k``
bits chosen by hashing the key; to test a key, check those same ``k`` bits.
If any is 0 the key was never added. If all are 1 the key was *probably*
added; other keys may have set those bits, which is a false positive.

With ``n`` keys the chance of a false positive is about

    (1 - e^(-k*n/m)) ** k

and for a given ``m/n`` (bits per key) the best ``k`` is ``(m/n) * ln 2``.
At 10 bits per key that is k = 7 and roughly a 0.8% false-positive rate.
``lsmdb bench`` measures the real rate and prints it next to this formula.

The ``k`` bit positions come from *double hashing* (Kirsch and Mitzenmacher):
compute two independent 64-bit hashes ``h1`` and ``h2`` once, then use
``h1 + i*h2`` for ``i = 0..k-1``. The two hashes are the two halves of one
16-byte BLAKE2b digest from ``hashlib``. A cryptographic hash is more than a
filter needs, but it is the fastest well-mixed hash in the standard library;
a pure-Python MurmurHash would loop over every byte in the interpreter.
"""

from __future__ import annotations

import math
from collections.abc import Iterable
from hashlib import blake2b

__all__ = ["BloomFilter", "hash_key", "optimal_k", "theoretical_fpr"]

_MASK64 = (1 << 64) - 1
MAX_K = 30


def optimal_k(bits_per_key: float) -> int:
    """The number of hash probes that minimises false positives."""
    return max(1, min(MAX_K, round(bits_per_key * math.log(2))))


def theoretical_fpr(n_keys: int, m_bits: int, k: int) -> float:
    """The textbook estimate ``(1 - e^(-k*n/m)) ** k``."""
    if n_keys == 0:
        return 0.0
    return (1.0 - math.exp(-k * n_keys / m_bits)) ** k


def hash_key(key: bytes) -> tuple[int, int]:
    """The two 64-bit hashes every filter derives its probe positions from."""
    return _hash_pair(key)


def _hash_pair(key: bytes) -> tuple[int, int]:
    h = int.from_bytes(blake2b(key, digest_size=16).digest(), "little")
    # "| 1" makes the step odd, so the k probes never collapse onto one bit.
    return h & _MASK64, (h >> 64) | 1


class BloomFilter:
    """An immutable filter. Build it with :meth:`build`, store :meth:`encode`."""

    __slots__ = ("_bits", "_m", "k")

    def __init__(self, bits: bytes, k: int):
        if not bits or not 1 <= k <= MAX_K:
            raise ValueError("invalid Bloom filter parameters")
        self._bits = bits
        self._m = len(bits) * 8
        self.k = k

    @classmethod
    def build(cls, keys: Iterable[bytes], bits_per_key: int) -> BloomFilter:
        keys = list(keys)
        k = optimal_k(bits_per_key)
        # At least 64 bits, so a tiny table does not get a saturated filter.
        m = max(64, len(keys) * bits_per_key)
        nbytes = (m + 7) // 8
        m = nbytes * 8
        bits = bytearray(nbytes)
        for key in keys:
            h1, h2 = _hash_pair(key)
            for _ in range(k):
                pos = h1 % m
                bits[pos >> 3] |= 1 << (pos & 7)
                h1 += h2
        return cls(bytes(bits), k)

    def may_contain(self, key: bytes) -> bool:
        """False means "definitely absent". True means "go and look"."""
        return self.may_contain_hashed(*_hash_pair(key))

    def may_contain_hashed(self, h1: int, h2: int) -> bool:
        """Same test with the key already hashed (see :func:`hash_key`).

        A lookup may consult several tables' filters; hashing once and
        reusing the pair saves the repeated work.
        """
        bits = self._bits
        m = self._m
        for _ in range(self.k):
            pos = h1 % m
            if not bits[pos >> 3] & (1 << (pos & 7)):
                return False
            h1 += h2
        return True

    @property
    def num_bits(self) -> int:
        return self._m

    def encode(self) -> bytes:
        """One byte of ``k`` followed by the bit array."""
        return bytes([self.k]) + self._bits

    @classmethod
    def decode(cls, data: bytes) -> BloomFilter:
        if len(data) < 2:
            raise ValueError("Bloom filter block is too short")
        return cls(bytes(data[1:]), data[0])
