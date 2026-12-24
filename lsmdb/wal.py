"""The write-ahead log (WAL).

Every write is appended here *before* it goes into the in-memory table. After
a crash the memory is gone, and replaying this file rebuilds it.

File layout: a plain sequence of records, each

    crc32 (4 bytes) | length (4 bytes) | payload (length bytes)

The CRC covers the length field and the payload. A record's payload is one
write batch:

    first sequence number (8) | number of operations (4) |
    then per operation: kind (1) | key length (2) | value length (4) | key | value

What can go wrong, and what the reader does:

* The process died half-way through the last record. The file ends inside a
  record, or the last record's CRC does not match. That write was never
  acknowledged, so it is dropped quietly. This is a *torn tail*.
* A record in the middle is damaged but more records follow. The reader
  cannot tell an old torn write from bit rot, and records after a hole must
  not be applied (that would resurrect a later write without an earlier
  one). It stops there and reports how many bytes it did not replay.

LevelDB cuts its log into 32 KiB blocks so a reader can skip a bad block and
resynchronise. This format is simpler and cannot resync; in exchange a batch
is always one record and replay is a single pass.
"""

from __future__ import annotations

import struct
import zlib
from dataclasses import dataclass, field

from .errors import CorruptionError
from .format import KIND_DELETE, KIND_PUT, MAX_KEY_BYTES, MAX_VALUE_BYTES
from .fs import WritableFile

__all__ = ["WalScan", "WalWriter", "decode_batch", "encode_batch", "scan_wal"]

_HEADER = struct.Struct("<II")  # crc32, payload length
_BATCH_HEADER = struct.Struct("<QI")  # first sequence, operation count
_OP_HEADER = struct.Struct("<BHI")  # kind, key length, value length
HEADER_SIZE = _HEADER.size
MAX_RECORD_BYTES = 256 * 1024 * 1024

Op = tuple[int, bytes, bytes]  # (kind, key, value)


def encode_batch(first_seq: int, ops: list[Op]) -> bytes:
    parts = [_BATCH_HEADER.pack(first_seq, len(ops))]
    pack = _OP_HEADER.pack
    for kind, key, value in ops:
        parts.append(pack(kind, len(key), len(value)))
        parts.append(key)
        parts.append(value)
    return b"".join(parts)


def decode_batch(payload: bytes) -> tuple[int, list[Op]]:
    """Inverse of :func:`encode_batch`. Raises ``ValueError`` on nonsense."""
    if len(payload) < _BATCH_HEADER.size:
        raise ValueError("batch is shorter than its header")
    first_seq, count = _BATCH_HEADER.unpack_from(payload, 0)
    pos = _BATCH_HEADER.size
    end = len(payload)
    ops: list[Op] = []
    unpack = _OP_HEADER.unpack_from
    op_header = _OP_HEADER.size
    for _ in range(count):
        if pos + op_header > end:
            raise ValueError("batch ends inside an operation header")
        kind, klen, vlen = unpack(payload, pos)
        pos += op_header
        if kind not in (KIND_PUT, KIND_DELETE):
            raise ValueError(f"unknown operation kind {kind}")
        if klen > MAX_KEY_BYTES or vlen > MAX_VALUE_BYTES or pos + klen + vlen > end:
            raise ValueError("batch ends inside a key or value")
        key = payload[pos : pos + klen]
        pos += klen
        value = payload[pos : pos + vlen]
        pos += vlen
        ops.append((kind, key, value))
    if pos != end:
        raise ValueError("batch has bytes left over after its last operation")
    return first_seq, ops


class WalWriter:
    """Appends records to one log file."""

    def __init__(self, file: WritableFile, *, skip_fsync: bool = False):
        self._file = file
        self._skip_fsync = skip_fsync  # planted bug "skip-wal-fsync", tests only
        self.bytes_written = 0
        self._unsynced = False

    def add_record(self, payload: bytes, sync: bool) -> int:
        """Append one record. With ``sync`` it is on disk when this returns."""
        length = len(payload)
        packed_len = struct.pack("<I", length)
        crc = zlib.crc32(payload, zlib.crc32(packed_len))
        # One write() call per record keeps the window for a torn record small.
        record = b"".join((struct.pack("<I", crc), packed_len, payload))
        self._file.write(record)
        self.bytes_written += len(record)
        self._unsynced = True
        if sync:
            self.sync()
        return len(record)

    def sync(self) -> None:
        if self._unsynced and not self._skip_fsync:
            self._file.sync()
        self._unsynced = False

    def close(self) -> None:
        self._file.close()


@dataclass
class WalScan:
    """What :func:`scan_wal` found in one log file."""

    payloads: list[bytes] = field(default_factory=list)
    good_bytes: int = 0  # the file is valid up to here
    total_bytes: int = 0
    problem: str | None = None  # why reading stopped early, in plain words
    problem_offset: int | None = None
    torn_tail: bool = False  # the bad record reaches the end of the file

    @property
    def dropped_bytes(self) -> int:
        return self.total_bytes - self.good_bytes


def scan_wal(data: bytes, *, verify_checksums: bool = True) -> WalScan:
    """Split a log file's bytes into record payloads, stopping at the first bad one."""
    scan = WalScan(total_bytes=len(data))
    pos = 0
    n = len(data)
    crc32 = zlib.crc32
    while pos < n:
        if pos + HEADER_SIZE > n:
            _stop(scan, pos, "file ends inside a record header", torn=True)
            break
        crc, length = _HEADER.unpack_from(data, pos)
        end = pos + HEADER_SIZE + length
        if length > MAX_RECORD_BYTES or end > n:
            _stop(scan, pos, f"record claims {length} bytes but the file ends first", torn=True)
            break
        if verify_checksums and crc32(data[pos + 4 : end]) != crc:
            _stop(scan, pos, "record checksum mismatch", torn=(end == n))
            break
        scan.payloads.append(data[pos + HEADER_SIZE : end])
        pos = end
        scan.good_bytes = pos
    return scan


def _stop(scan: WalScan, pos: int, why: str, *, torn: bool) -> None:
    scan.problem = why
    scan.problem_offset = pos
    scan.torn_tail = torn


def raise_corrupt(path: str, scan: WalScan) -> None:
    raise CorruptionError(
        path,
        f"{scan.problem}; {scan.dropped_bytes} bytes after it cannot be replayed",
        scan.problem_offset,
    )
