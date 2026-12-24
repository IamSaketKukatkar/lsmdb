"""Why the memtable is a sorted list and not a skip list.

Run:  python scripts/memtable_bench.py

Inserts n random 16-byte keys into (a) the structure lsmdb uses, a dict plus
a key list kept sorted with bisect.insort, and (b) a textbook skip list in
pure Python, then looks every key up and walks all keys in order. The skip
list here is a fair, plain implementation (p = 1/4, 12 levels, like LevelDB),
not a strawman; it is slow because every pointer hop is interpreted bytecode.
"""

from __future__ import annotations

import platform
import random
import sys
import time
from bisect import insort

MAX_LEVEL = 12


class SkipList:
    def __init__(self, rng: random.Random) -> None:
        self._head: list = [None, None, [None] * MAX_LEVEL]  # key, value, forward pointers
        self._level = 1
        self._rng = rng

    def _random_level(self) -> int:
        level = 1
        while level < MAX_LEVEL and self._rng.random() < 0.25:
            level += 1
        return level

    def insert(self, key: bytes, value: bytes) -> None:
        update = [self._head] * MAX_LEVEL
        node = self._head
        for i in range(self._level - 1, -1, -1):
            nxt = node[2][i]
            while nxt is not None and nxt[0] < key:
                node = nxt
                nxt = node[2][i]
            update[i] = node
        nxt = node[2][0]
        if nxt is not None and nxt[0] == key:
            nxt[1] = value
            return
        level = self._random_level()
        if level > self._level:
            self._level = level
        new = [key, value, [None] * level]
        for i in range(level):
            new[2][i] = update[i][2][i]
            update[i][2][i] = new

    def get(self, key: bytes) -> bytes | None:
        node = self._head
        for i in range(self._level - 1, -1, -1):
            nxt = node[2][i]
            while nxt is not None and nxt[0] < key:
                node = nxt
                nxt = node[2][i]
        nxt = node[2][0]
        return nxt[1] if nxt is not None and nxt[0] == key else None

    def __iter__(self):
        node = self._head[2][0]
        while node is not None:
            yield node[0], node[1]
            node = node[2][0]


class SortedListTable:
    def __init__(self) -> None:
        self._values: dict[bytes, bytes] = {}
        self._keys: list[bytes] = []

    def insert(self, key: bytes, value: bytes) -> None:
        if key not in self._values:
            insort(self._keys, key)
        self._values[key] = value

    def get(self, key: bytes) -> bytes | None:
        return self._values.get(key)

    def __iter__(self):
        values = self._values
        for key in self._keys:
            yield key, values[key]


def measure(make, keys: list[bytes]) -> tuple[float, float, float]:
    table = make()
    value = b"v" * 100
    t0 = time.perf_counter()
    for key in keys:
        table.insert(key, value)
    t1 = time.perf_counter()
    for key in keys:
        table.get(key)
    t2 = time.perf_counter()
    count = sum(1 for _ in table)
    t3 = time.perf_counter()
    if count != len(set(keys)):
        raise SystemExit("ordered walk returned the wrong number of keys")
    n = len(keys)
    return (t1 - t0) / n * 1e6, (t2 - t1) / n * 1e6, (t3 - t2) / n * 1e6


def main() -> None:
    print(f"{platform.platform()}, {platform.python_implementation()} {sys.version.split()[0]}")
    print(f"{'keys':>8}  {'structure':<12} {'insert us':>10} {'lookup us':>10} {'walk us':>8}")
    for n in (10_000, 30_000, 100_000, 300_000):
        rng = random.Random(n)
        keys = [b"%016d" % rng.randrange(10**15) for _ in range(n)]
        for name, make in (
            ("sorted list", SortedListTable),
            ("skip list", lambda: SkipList(random.Random(1))),
        ):
            best = min(measure(make, keys) for _ in range(3))
            print(f"{n:>8}  {name:<12} {best[0]:>10.2f} {best[1]:>10.2f} {best[2]:>8.2f}")


if __name__ == "__main__":
    main()
