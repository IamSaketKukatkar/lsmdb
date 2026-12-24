"""SSTables: immutable, sorted files of key/value entries.

File layout (all integers little-endian):

    data block 0 | crc32
    data block 1 | crc32
    ...
    filter block | crc32      one Bloom filter over every key in the file
    index block  | crc32      for each data block: its last key, offset, size
    footer (44 bytes)         where the filter and index are, entry count,
                              a magic number, and a crc32 of the footer

A data block is a run of entries, each

    key length (2) | value length (4) | sequence<<8 | kind (8) | key | value

sorted by key ascending, then sequence descending (newest first).

Two rules make lookups simple:

* A block is only ever cut *between* two different keys, so all versions of
  one key live in one block. A point lookup reads at most one block per file.
* The index stores each block's **last** key, so "first block whose last key
  is >= the key I want" is a single binary search.

Every block carries a CRC32 that is checked on every read from disk. A flipped
bit therefore surfaces as a :class:`CorruptionError` naming the file and the
offset, never as a wrong answer.
"""

from __future__ import annotations

import struct
import threading
import zlib
from bisect import bisect_left
from collections import OrderedDict
from collections.abc import Iterator
from dataclasses import dataclass

from .bloom import BloomFilter
from .errors import CorruptionError
from .format import KIND_DELETE, KIND_PUT, KIND_TOO_NEW, Entry
from .fs import FileSystem, RandomAccessFile, WritableFile

__all__ = ["BlockCache", "TableBuilder", "TableInfo", "TableReader"]

_ENTRY = struct.Struct("<HIQ")  # key length, value length, (seq << 8) | kind
_INDEX_ENTRY = struct.Struct("<HQI")  # key length, block offset, block size
_FOOTER = struct.Struct("<QIQIQQ")  # filter off/size, index off/size, entries, magic
_CRC = struct.Struct("<I")
FOOTER_SIZE = _FOOTER.size + _CRC.size
MAGIC = 0x4C534D4442535354  # "LSMDBSST"
BLOCK_TRAILER = _CRC.size
_ENTRY_SIZE = _ENTRY.size


@dataclass(frozen=True)
class TableInfo:
    """What the builder knows about a finished file (goes into the MANIFEST)."""

    size: int
    entries: int
    smallest: bytes
    largest: bytes
    smallest_seq: int
    largest_seq: int


class TableBuilder:
    """Writes one SSTable. Entries must be added in engine order."""

    def __init__(self, file: WritableFile, *, block_size: int, bloom_bits_per_key: int):
        self._file = file
        self._block_size = block_size
        self._bloom_bits = bloom_bits_per_key
        self._parts: list[bytes] = []
        self._block_bytes = 0
        self._offset = 0
        self._index: list[tuple[bytes, int, int]] = []
        self._keys: list[bytes] = []  # distinct keys, for the Bloom filter
        self._last_key: bytes | None = None
        self._first_key: bytes | None = None
        self._entries = 0
        self._min_seq = -1
        self._max_seq = -1

    @property
    def file_size(self) -> int:
        """Bytes this file would roughly have if finished now."""
        return self._offset + self._block_bytes

    @property
    def entries(self) -> int:
        return self._entries

    @property
    def last_key(self) -> bytes | None:
        return self._last_key

    def add(self, key: bytes, nseq: int, kind: int, value: bytes) -> None:
        if key != self._last_key:
            # Only cut a block where the key changes (see module docstring).
            if self._block_bytes >= self._block_size:
                self._flush_block()
            self._keys.append(key)
            if self._first_key is None:
                self._first_key = key
            self._last_key = key
        seq = -nseq
        if self._min_seq < 0 or seq < self._min_seq:
            self._min_seq = seq
        if seq > self._max_seq:
            self._max_seq = seq
        self._parts.append(_ENTRY.pack(len(key), len(value), (seq << 8) | kind))
        self._parts.append(key)
        self._parts.append(value)
        self._block_bytes += _ENTRY_SIZE + len(key) + len(value)
        self._entries += 1

    def _write_block(self, payload: bytes) -> tuple[int, int]:
        offset = self._offset
        self._file.write(payload + _CRC.pack(zlib.crc32(payload)))
        self._offset += len(payload) + BLOCK_TRAILER
        return offset, len(payload)

    def _flush_block(self) -> None:
        if not self._parts:
            return
        payload = b"".join(self._parts)
        offset, size = self._write_block(payload)
        self._index.append((self._last_key, offset, size))
        self._parts = []
        self._block_bytes = 0

    def finish(self, *, sync: bool = True) -> TableInfo:
        """Write the filter, index and footer; fsync; close. Returns the facts."""
        if self._entries == 0:
            raise ValueError("refusing to write an empty table")
        self._flush_block()
        bloom = BloomFilter.build(self._keys, self._bloom_bits)
        filter_off, filter_size = self._write_block(bloom.encode())
        index_parts: list[bytes] = []
        for key, offset, size in self._index:
            index_parts.append(_INDEX_ENTRY.pack(len(key), offset, size))
            index_parts.append(key)
        index_off, index_size = self._write_block(b"".join(index_parts))
        footer = _FOOTER.pack(filter_off, filter_size, index_off, index_size, self._entries, MAGIC)
        self._file.write(footer + _CRC.pack(zlib.crc32(footer)))
        self._offset += FOOTER_SIZE
        if sync:
            self._file.sync()
        self._file.close()
        return TableInfo(
            size=self._offset,
            entries=self._entries,
            smallest=self._first_key,
            largest=self._last_key,
            smallest_seq=self._min_seq,
            largest_seq=self._max_seq,
        )

    def abandon(self) -> None:
        self._file.close()


class BlockCache:
    """A small LRU cache of decoded data blocks, shared by all tables."""

    def __init__(self, capacity_bytes: int):
        self._capacity = capacity_bytes
        self._used = 0
        self._blocks: OrderedDict[tuple[int, int], tuple[object, int]] = OrderedDict()
        self._lock = threading.Lock()
        self.hits = 0
        self.misses = 0

    def get(self, key: tuple[int, int]) -> object | None:
        with self._lock:
            hit = self._blocks.get(key)
            if hit is None:
                self.misses += 1
                return None
            self._blocks.move_to_end(key)
            self.hits += 1
            return hit[0]

    def put(self, key: tuple[int, int], block: object, charge: int) -> None:
        if self._capacity <= 0:
            return
        with self._lock:
            old = self._blocks.pop(key, None)
            if old is not None:
                self._used -= old[1]
            self._blocks[key] = (block, charge)
            self._used += charge
            while self._used > self._capacity and len(self._blocks) > 1:
                _, (_, freed) = self._blocks.popitem(last=False)
                self._used -= freed

    def drop_table(self, number: int) -> None:
        """Forget every block of a deleted file."""
        with self._lock:
            for key in [k for k in self._blocks if k[0] == number]:
                self._used -= self._blocks.pop(key)[1]


# A decoded block: the keys alone (for binary search) and the full entries.
_Block = tuple[list[bytes], list[Entry]]


def decode_block(payload: bytes, path: str, offset: int) -> _Block:
    keys: list[bytes] = []
    entries: list[Entry] = []
    pos = 0
    n = len(payload)
    unpack = _ENTRY.unpack_from
    try:
        while pos < n:
            klen, vlen, tag = unpack(payload, pos)
            pos += _ENTRY_SIZE
            kend = pos + klen
            vend = kend + vlen
            if vend > n:
                raise CorruptionError(path, "entry runs past the end of its block", offset)
            kind = tag & 0xFF
            if kind != KIND_PUT and kind != KIND_DELETE:
                raise CorruptionError(path, f"unknown entry kind {kind}", offset)
            key = payload[pos:kend]
            keys.append(key)
            entries.append((key, -(tag >> 8), kind, payload[kend:vend]))
            pos = vend
    except struct.error:
        raise CorruptionError(path, "block ends inside an entry header", offset) from None
    return keys, entries


class TableReader:
    """Reads one SSTable. The index and Bloom filter are held in memory."""

    def __init__(
        self,
        fs: FileSystem,
        path: str,
        number: int,
        cache: BlockCache | None = None,
        *,
        verify_checksums: bool = True,
    ):
        self.path = path
        self.number = number
        self._cache = cache
        self._verify = verify_checksums
        self._file: RandomAccessFile = fs.open_random(path)
        try:
            self._load()
        except BaseException:
            self._file.close()
            raise

    def _load(self) -> None:
        size = self._file.size()
        self.size = size
        if size < FOOTER_SIZE:
            raise CorruptionError(self.path, f"file is {size} bytes, too short to be a table")
        raw = self._file.read_at(size - FOOTER_SIZE, FOOTER_SIZE)
        footer, (crc,) = raw[: _FOOTER.size], _CRC.unpack(raw[_FOOTER.size :])
        filter_off, filter_size, index_off, index_size, entries, magic = _FOOTER.unpack(footer)
        if magic != MAGIC:
            raise CorruptionError(
                self.path, "bad magic number in footer (not an lsmdb table, or truncated)"
            )
        if self._verify and zlib.crc32(footer) != crc:
            raise CorruptionError(self.path, "footer checksum mismatch", size - FOOTER_SIZE)
        data_end = size - FOOTER_SIZE
        for name, off, length in (
            ("filter", filter_off, filter_size),
            ("index", index_off, index_size),
        ):
            if off + length + BLOCK_TRAILER > data_end:
                raise CorruptionError(self.path, f"footer points the {name} block outside the file")
        self.entries = entries
        self._data_end = filter_off
        try:
            self.bloom = BloomFilter.decode(self._read_block(filter_off, filter_size))
        except ValueError as e:
            raise CorruptionError(self.path, f"bad filter block: {e}", filter_off) from None
        index = self._read_block(index_off, index_size)
        self._last_keys: list[bytes] = []
        self._offsets: list[int] = []
        self._sizes: list[int] = []
        pos = 0
        try:
            while pos < len(index):
                klen, off, length = _INDEX_ENTRY.unpack_from(index, pos)
                pos += _INDEX_ENTRY.size
                if pos + klen > len(index) or off + length + BLOCK_TRAILER > filter_off:
                    raise CorruptionError(self.path, "index entry is out of range", index_off)
                self._last_keys.append(index[pos : pos + klen])
                self._offsets.append(off)
                self._sizes.append(length)
                pos += klen
        except struct.error:
            raise CorruptionError(self.path, "index block is truncated", index_off) from None

    # ----- block access --------------------------------------------------

    def _read_block(self, offset: int, size: int) -> bytes:
        raw = self._file.read_at(offset, size + BLOCK_TRAILER)
        if len(raw) != size + BLOCK_TRAILER:
            raise CorruptionError(self.path, "block is cut short (file truncated?)", offset)
        payload = raw[:size]
        if self._verify and zlib.crc32(payload) != _CRC.unpack_from(raw, size)[0]:
            raise CorruptionError(self.path, "block checksum mismatch", offset)
        return payload

    def _block(self, i: int, fill_cache: bool = True) -> _Block:
        offset = self._offsets[i]
        cache = self._cache
        if cache is not None:
            hit = cache.get((self.number, offset))
            if hit is not None:
                return hit  # type: ignore[return-value]
        size = self._sizes[i]
        block = decode_block(self._read_block(offset, size), self.path, offset)
        if cache is not None and fill_cache:
            cache.put((self.number, offset), block, size)
        return block

    @property
    def num_blocks(self) -> int:
        return len(self._offsets)

    def block_offsets(self) -> list[int]:
        return list(self._offsets)

    def read_block_entries(self, i: int) -> list[Entry]:
        """Read and checksum block ``i`` straight from disk (used by verify)."""
        offset = self._offsets[i]
        return decode_block(self._read_block(offset, self._sizes[i]), self.path, offset)[1]

    # ----- queries -------------------------------------------------------

    def get(self, key: bytes, snapshot_seq: int) -> tuple[int, bytes] | None:
        """Newest ``(kind, value)`` for ``key`` visible at ``snapshot_seq``.

        ``None`` means the key is not in this table at all. A kind of
        ``KIND_TOO_NEW`` means it is, but only in versions after the snapshot.
        The caller is expected to have consulted :attr:`bloom` first.
        """
        i = bisect_left(self._last_keys, key)
        if i == len(self._last_keys):
            return None
        keys, entries = self._block(i)
        j = bisect_left(keys, key)
        n = len(keys)
        if j == n or keys[j] != key:
            return None
        min_nseq = -snapshot_seq
        while j < n and keys[j] == key:
            entry = entries[j]
            if entry[1] >= min_nseq:  # seq <= snapshot_seq
                return entry[2], entry[3]
            j += 1
        return KIND_TOO_NEW, b""

    def iter_from(self, start: bytes | None = None, *, fill_cache: bool = True) -> Iterator[Entry]:
        """Yield entries with key >= ``start`` in engine order."""
        i = 0 if start is None else bisect_left(self._last_keys, start)
        first = True
        for b in range(i, len(self._offsets)):
            keys, entries = self._block(b, fill_cache)
            if first and start is not None:
                yield from entries[bisect_left(keys, start) :]
            else:
                yield from entries
            first = False

    def close(self) -> None:
        self._file.close()
