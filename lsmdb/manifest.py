"""The MANIFEST: the one file that says which other files are alive.

A crash can leave extra files in the directory: a half-written SSTable, the
inputs of a compaction whose outputs were already written, an old log. The
MANIFEST is the single source of truth. A table file that the MANIFEST does
not list does not exist as far as the engine is concerned and is deleted at
the next open.

It is replaced atomically on every change:

    1. write the complete new state to MANIFEST.tmp
    2. fsync MANIFEST.tmp
    3. rename MANIFEST.tmp over MANIFEST      (atomic on POSIX and Windows)
    4. fsync the directory                    (makes the rename durable)

After a crash the directory holds either the old MANIFEST or the new one,
complete, never a mixture. The file is one header line with a length and a
CRC32, then JSON (keys are hex-encoded, since they are arbitrary bytes).

LevelDB instead appends small "version edits" to a MANIFEST log and only
rewrites it occasionally. That is cheaper per change; this is simpler and its
cost, rewriting a few kilobytes per flush or compaction, is small at the
sizes this engine targets.
"""

from __future__ import annotations

import json
import zlib
from bisect import bisect_left
from dataclasses import dataclass, field

from .errors import CorruptionError
from .format import MANIFEST_NAME, MANIFEST_TMP_NAME
from .fs import FileSystem

__all__ = ["FileMeta", "ManifestState", "Version", "read_manifest", "write_manifest"]

_MAGIC = "lsmdb-manifest"
_FORMAT = 1
MAX_MANIFEST_BYTES = 64 * 1024 * 1024


@dataclass(frozen=True)
class FileMeta:
    """One live SSTable as the MANIFEST records it."""

    number: int
    size: int
    entries: int
    smallest: bytes
    largest: bytes
    smallest_seq: int
    largest_seq: int

    def to_json(self) -> dict:
        return {
            "number": self.number,
            "size": self.size,
            "entries": self.entries,
            "smallest": self.smallest.hex(),
            "largest": self.largest.hex(),
            "smallest_seq": self.smallest_seq,
            "largest_seq": self.largest_seq,
        }

    @classmethod
    def from_json(cls, d: dict) -> FileMeta:
        meta = cls(
            number=_uint(d["number"]),
            size=_uint(d["size"]),
            entries=_uint(d["entries"]),
            smallest=bytes.fromhex(d["smallest"]),
            largest=bytes.fromhex(d["largest"]),
            smallest_seq=_uint(d["smallest_seq"]),
            largest_seq=_uint(d["largest_seq"]),
        )
        if meta.smallest > meta.largest:
            raise ValueError(f"table {meta.number}: smallest key is after largest key")
        return meta


def _uint(v: object) -> int:
    if type(v) is not int or v < 0:
        raise ValueError(f"expected a non-negative integer, got {v!r}")
    return v


class Version:
    """An immutable picture of which tables are in which level.

    Level 0 holds freshly flushed tables, newest last; their key ranges may
    overlap. In every deeper level the tables are sorted by key and do not
    overlap, so a binary search finds the single table that can hold a key.

    Readers pin the version they started with (``refs``). A table file is
    only deleted once no pinned version lists it. That is what lets a scan
    keep reading its files while a compaction replaces them.
    """

    __slots__ = ("levels", "refs", "_largests")

    def __init__(self, levels: list[list[FileMeta]]):
        fixed: list[tuple[FileMeta, ...]] = []
        for i, files in enumerate(levels):
            if i == 0:
                fixed.append(tuple(sorted(files, key=lambda f: (f.largest_seq, f.number))))
            else:
                fixed.append(tuple(sorted(files, key=lambda f: f.smallest)))
        self.levels: tuple[tuple[FileMeta, ...], ...] = tuple(fixed)
        self._largests = tuple([f.largest for f in files] for files in self.levels)
        self.refs = 0

    def file_for_key(self, level: int, key: bytes) -> FileMeta | None:
        """The one table in a sorted level (>= 1) whose range covers ``key``."""
        largests = self._largests[level]
        i = bisect_left(largests, key)
        if i < len(largests):
            f = self.levels[level][i]
            if f.smallest <= key:
                return f
        return None

    def first_index_at_or_after(self, level: int, key: bytes) -> int:
        return bisect_left(self._largests[level], key)

    def overlapping(self, level: int, smallest: bytes, largest: bytes) -> list[FileMeta]:
        return [f for f in self.levels[level] if not (f.largest < smallest or f.smallest > largest)]

    def level_bytes(self, level: int) -> int:
        return sum(f.size for f in self.levels[level])

    def all_files(self) -> list[FileMeta]:
        return [f for files in self.levels for f in files]

    def deepest_level(self) -> int:
        """Index of the deepest non-empty level, or 0."""
        for i in range(len(self.levels) - 1, -1, -1):
            if self.levels[i]:
                return i
        return 0


@dataclass
class ManifestState:
    """Everything the MANIFEST stores."""

    next_file_number: int = 1
    last_sequence: int = 0
    log_number: int = 0  # logs numbered below this are fully flushed
    levels: list[list[FileMeta]] = field(default_factory=list)
    compact_pointers: list[bytes | None] = field(default_factory=list)
    counters: dict[str, int] = field(default_factory=dict)


def encode_manifest(state: ManifestState) -> bytes:
    body = {
        "format": _FORMAT,
        "next_file_number": state.next_file_number,
        "last_sequence": state.last_sequence,
        "log_number": state.log_number,
        "levels": [[f.to_json() for f in files] for files in state.levels],
        "compact_pointers": [None if p is None else p.hex() for p in state.compact_pointers],
        "counters": dict(sorted(state.counters.items())),
    }
    # No indent: that would switch json to its slow pure-Python encoder, and
    # this runs on every flush and compaction.
    payload = json.dumps(body, sort_keys=True, separators=(",", ":")).encode("utf-8")
    header = f"{_MAGIC} {_FORMAT} {len(payload)} {zlib.crc32(payload):08x}\n".encode("ascii")
    return header + payload


def decode_manifest(data: bytes, path: str, *, verify_checksums: bool = True) -> ManifestState:
    newline = data.find(b"\n")
    if newline < 0 or newline > 200:
        raise CorruptionError(path, "missing header line (not an lsmdb MANIFEST)")
    try:
        magic, fmt, length, crc = data[:newline].decode("ascii").split(" ")
        length_n, crc_n, fmt_n = int(length), int(crc, 16), int(fmt)
    except (UnicodeDecodeError, ValueError):
        raise CorruptionError(path, "unreadable header line") from None
    if magic != _MAGIC:
        raise CorruptionError(path, "wrong magic word in header (not an lsmdb MANIFEST)")
    if fmt_n != _FORMAT:
        raise CorruptionError(path, f"format version {fmt_n} is not supported by this build")
    payload = data[newline + 1 :]
    if len(payload) != length_n:
        raise CorruptionError(
            path, f"header says {length_n} bytes of content but the file has {len(payload)}"
        )
    if verify_checksums and zlib.crc32(payload) != crc_n:
        raise CorruptionError(path, "checksum mismatch")
    try:
        body = json.loads(payload.decode("utf-8"))
        state = ManifestState(
            next_file_number=_uint(body["next_file_number"]),
            last_sequence=_uint(body["last_sequence"]),
            log_number=_uint(body["log_number"]),
            levels=[[FileMeta.from_json(f) for f in files] for files in body["levels"]],
            compact_pointers=[
                None if p is None else bytes.fromhex(p) for p in body["compact_pointers"]
            ],
            counters={str(k): _uint(v) for k, v in body["counters"].items()},
        )
    except (ValueError, KeyError, TypeError, AttributeError, UnicodeDecodeError) as e:
        raise CorruptionError(path, f"content is not a valid MANIFEST: {e}") from None
    return state


def read_manifest(
    fs: FileSystem, directory: str, *, verify_checksums: bool = True
) -> ManifestState | None:
    """Return the stored state, or ``None`` if there is no MANIFEST yet."""
    path = fs.join(directory, MANIFEST_NAME)
    if not fs.exists(path):
        return None
    if fs.file_size(path) > MAX_MANIFEST_BYTES:
        raise CorruptionError(path, "file is implausibly large for a MANIFEST")
    return decode_manifest(fs.read_bytes(path), path, verify_checksums=verify_checksums)


def write_manifest(fs: FileSystem, directory: str, state: ManifestState) -> int:
    """Atomically replace the MANIFEST. Returns the bytes written."""
    data = encode_manifest(state)
    tmp = fs.join(directory, MANIFEST_TMP_NAME)
    f = fs.create(tmp)
    try:
        f.write(data)
        f.sync()
    finally:
        f.close()
    fs.replace(tmp, fs.join(directory, MANIFEST_NAME))
    fs.sync_dir(directory)
    return len(data)
