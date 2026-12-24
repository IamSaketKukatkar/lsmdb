"""Offline integrity check: read every byte the MANIFEST says is alive.

``verify_db`` changes nothing on disk. It checks

* the MANIFEST's own checksum and structure,
* that every listed table exists at the recorded size,
* every block checksum in every table, that entries are in order, that the
  key range and entry count match the MANIFEST, and that the table's Bloom
  filter says "maybe" for every key the table holds (a filter must never say
  "no" for a present key),
* that tables in levels 1 and deeper do not overlap,
* every record checksum in the live write-ahead logs.

Each problem is one line naming the file and offset.
"""

from __future__ import annotations

from dataclasses import dataclass, field

from .errors import CorruptionError, LsmError
from .format import LOCK_NAME, MANIFEST_NAME, parse_file_name, table_name, wal_name
from .fs import FileSystem, OsFileSystem
from .manifest import Version, read_manifest
from .sstable import TableReader
from .wal import decode_batch, scan_wal

__all__ = ["VerifyReport", "verify_db"]


@dataclass
class VerifyReport:
    problems: list[str] = field(default_factory=list)
    notes: list[str] = field(default_factory=list)
    tables: int = 0
    blocks: int = 0
    entries: int = 0
    table_bytes: int = 0
    wal_files: int = 0
    wal_records: int = 0

    @property
    def ok(self) -> bool:
        return not self.problems

    def to_json(self) -> dict:
        return {
            "ok": self.ok,
            "problems": list(self.problems),
            "notes": list(self.notes),
            "tables": self.tables,
            "blocks": self.blocks,
            "entries": self.entries,
            "table_bytes": self.table_bytes,
            "wal_files": self.wal_files,
            "wal_records": self.wal_records,
        }


def verify_db(
    path: str, *, fs: FileSystem | None = None, verify_checksums: bool = True
) -> VerifyReport:
    """Check the database at ``path``. Raises only if it cannot be examined at all."""
    fs = fs or OsFileSystem()
    if not fs.isdir(path):
        raise LsmError(f"no database at {path}")
    handle = fs.lock(fs.join(path, LOCK_NAME))
    try:
        return _verify(fs, path, verify_checksums)
    finally:
        fs.unlock(handle)


def _verify(fs: FileSystem, d: str, verify_checksums: bool) -> VerifyReport:
    report = VerifyReport()
    try:
        state = read_manifest(fs, d, verify_checksums=verify_checksums)
    except CorruptionError as e:
        report.problems.append(str(e))
        return report
    names = fs.listdir(d)
    if state is None:
        if any(parse_file_name(n) for n in names):
            report.problems.append(f"{MANIFEST_NAME}: missing, but table or log files exist")
        else:
            raise LsmError(f"no database at {d} (the directory has no MANIFEST)")
        return report

    version = Version(state.levels)
    live = {f.number for f in version.all_files()}
    for level, files in enumerate(version.levels):
        if level >= 1:
            for a, b in zip(files, files[1:], strict=False):
                if a.largest >= b.smallest:
                    report.problems.append(
                        f"{MANIFEST_NAME}: level {level} tables {table_name(a.number)} and "
                        f"{table_name(b.number)} overlap"
                    )
        for f in files:
            _verify_table(fs, d, f, report, verify_checksums)

    logs = []
    for name in names:
        p = parse_file_name(name)
        if p is None:
            continue
        number, kind = p
        if kind == "sst" and number not in live:
            report.notes.append(f"{name}: not in the MANIFEST (leftover; removed at next open)")
        elif kind == "log":
            if number < state.log_number:
                report.notes.append(f"{name}: already flushed (leftover; removed at next open)")
            else:
                logs.append(number)
    logs.sort()
    for i, number in enumerate(logs):
        name = wal_name(number)
        scan = scan_wal(fs.read_bytes(fs.join(d, name)), verify_checksums=verify_checksums)
        report.wal_files += 1
        offset = 0
        for payload in scan.payloads:
            try:
                decode_batch(payload)
            except ValueError as e:
                report.problems.append(f"{name}: offset {offset}: record does not decode: {e}")
                break
            report.wal_records += 1
            offset += 8 + len(payload)
        if scan.problem is not None:
            line = (
                f"{name}: offset {scan.problem_offset}: {scan.problem} "
                f"({scan.dropped_bytes} bytes not replayable)"
            )
            if scan.torn_tail and i == len(logs) - 1:
                report.notes.append(line + "; a torn final record, dropped at next open")
            else:
                report.problems.append(line)
    return report


def _verify_table(fs: FileSystem, d: str, f, report: VerifyReport, verify_checksums: bool) -> None:
    name = table_name(f.number)
    path = fs.join(d, name)
    if not fs.exists(path):
        report.problems.append(f"{name}: listed in the MANIFEST but missing")
        return
    size = fs.file_size(path)
    report.tables += 1
    report.table_bytes += size
    if size != f.size:
        report.problems.append(f"{name}: is {size} bytes but the MANIFEST recorded {f.size}")
        return
    try:
        reader = TableReader(fs, path, f.number, None, verify_checksums=verify_checksums)
    except CorruptionError as e:
        report.problems.append(str(e))
        return
    try:
        previous = None
        first_key = last_key = None
        count = 0
        clean = True
        for i in range(reader.num_blocks):
            try:
                entries = reader.read_block_entries(i)
            except CorruptionError as e:
                report.problems.append(str(e))
                clean = False
                continue
            report.blocks += 1
            for entry in entries:
                key = entry[0]
                if previous is not None and (key, entry[1]) <= previous:
                    report.problems.append(
                        f"{name}: offset {reader.block_offsets()[i]}: entries are out of order"
                    )
                    clean = False
                    break
                if key != last_key and not reader.bloom.may_contain(key):
                    report.problems.append(
                        f"{name}: Bloom filter denies a key that is present ({key!r})"
                    )
                    clean = False
                previous = (key, entry[1])
                if first_key is None:
                    first_key = key
                last_key = key
                count += 1
        report.entries += count
        if clean:
            if count != f.entries or count != reader.entries:
                report.problems.append(
                    f"{name}: holds {count} entries but the MANIFEST recorded {f.entries}"
                )
            if first_key != f.smallest or last_key != f.largest:
                report.problems.append(f"{name}: key range does not match the MANIFEST")
    finally:
        reader.close()
