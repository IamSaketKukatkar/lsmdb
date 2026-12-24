"""The memtable: recent writes, held in memory in sorted order.

Structure: a ``dict`` from key to that key's versions, plus a sorted ``list``
of the distinct keys that is kept in order with ``bisect.insort``.

Why not a skip list, which LevelDB and RocksDB use? A skip list gives
O(log n) inserts, and a sorted array gives O(n) because inserting shifts the
tail. But in CPython the shift is one C ``memmove`` of 8-byte pointers, while
every hop in a pure-Python skip list is interpreted bytecode. Measured
(``scripts/memtable_bench.py``, numbers in the README): up to a few tens of
thousands of keys, which is what a 4 MiB memtable of ~100-byte values holds,
the sorted list inserts faster and its lookups (one dict hit) are about 30
times faster. Past roughly 100,000 keys the O(n) shift loses and a skip list
would insert faster. So this is a choice for this language and this memtable
size, not a general one. A skip list's other selling point, lock-free
concurrent inserts, does not apply here: writes are serialised by one lock.

Each key maps to a list of ``(seq, kind, value)`` in increasing ``seq``.
Older versions are kept because a snapshot may still need them; the flush to
disk drops the ones no snapshot can see.

Readers do not take a lock. That is safe because (a) the version lists are
append-only and readers copy or index from the end, and (b) the iterator
never holds a position in the key list across a yield; it remembers the last
key it returned and bisects again, so concurrent inserts cannot make it skip
or repeat a key.
"""

from __future__ import annotations

from bisect import bisect_left, bisect_right, insort
from collections.abc import Iterator

from .format import Entry

__all__ = ["MemTable"]

# Rough per-entry bookkeeping cost (tuple, list slot, dict slot) used so the
# flush threshold tracks real memory, not only key and value bytes.
_ENTRY_OVERHEAD = 48
_CHUNK = 256


class MemTable:
    def __init__(self) -> None:
        self._versions: dict[bytes, list[tuple[int, int, bytes]]] = {}
        self._keys: list[bytes] = []
        self.approximate_bytes = 0
        self.entries = 0

    def __len__(self) -> int:
        return self.entries

    def add(self, seq: int, kind: int, key: bytes, value: bytes) -> None:
        versions = self._versions.get(key)
        if versions is None:
            # Publish the version list before the key becomes visible to
            # iterators, so an iterator never finds a key with no list.
            self._versions[key] = [(seq, kind, value)]
            insort(self._keys, key)
        else:
            versions.append((seq, kind, value))
        self.approximate_bytes += len(key) + len(value) + _ENTRY_OVERHEAD
        self.entries += 1

    def get(self, key: bytes, snapshot_seq: int) -> tuple[int, bytes] | None:
        """Newest ``(kind, value)`` for ``key`` with ``seq <= snapshot_seq``."""
        versions = self._versions.get(key)
        if versions is None:
            return None
        for i in range(len(versions) - 1, -1, -1):
            seq, kind, value = versions[i]
            if seq <= snapshot_seq:
                return kind, value
        return None

    def iter_from(self, start: bytes | None = None) -> Iterator[Entry]:
        """Yield every version of every key >= ``start``, in engine order."""
        keys = self._keys
        table = self._versions
        i = 0 if start is None else bisect_left(keys, start)
        while True:
            chunk = keys[i : i + _CHUNK]
            if not chunk:
                return
            for key in chunk:
                versions = table[key]
                if len(versions) == 1:
                    seq, kind, value = versions[0]
                    yield key, -seq, kind, value
                else:
                    for seq, kind, value in versions[::-1]:
                        yield key, -seq, kind, value
            # Re-find our place: keys may have been inserted while we yielded.
            i = bisect_right(keys, chunk[-1])
