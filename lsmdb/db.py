"""The engine: ties the log, memtable, tables, MANIFEST and compaction together.

Life of a write
    1. Append the batch to the write-ahead log and (by default) fsync it.
    2. Insert it into the memtable. Only now is the call acknowledged.
    3. When the memtable is full, *flush*: write it as a new level-0 table,
       publish that table in the MANIFEST, switch to a new log, delete the
       old log.
    4. When level 0 has too many tables, or a deeper level is over its size
       budget, *compact*: merge some tables into the next level, dropping
       overwritten values and (when safe) tombstones.

Life of a read
    Newest data wins, so look in the memtable first, then level-0 tables from
    newest to oldest, then one table per deeper level. Bloom filters skip
    tables that cannot contain the key.

Locking
    ``_lock`` protects the in-memory state (current memtable, current version,
    sequence number, counters). Writes hold it for their whole duration.
    Reads hold it only long enough to pin a consistent (memtable, version,
    sequence) triple, then search without it. ``_compaction_mutex`` makes
    compactions one-at-a-time; a compaction merges files without holding
    ``_lock`` and takes it only to pick inputs and to publish outputs. The
    order is always ``_compaction_mutex`` then ``_lock``.
"""

from __future__ import annotations

import heapq
import threading
import time
from collections.abc import Callable, Iterable, Iterator
from dataclasses import dataclass

from .bloom import hash_key
from .errors import (
    CorruptionError,
    DatabaseClosedError,
    DatabaseFailedError,
    InvalidArgumentError,
    LsmError,
)
from .format import (
    KIND_DELETE,
    KIND_PUT,
    KIND_TOO_NEW,
    LOCK_NAME,
    MANIFEST_NAME,
    MANIFEST_TMP_NAME,
    MAX_SEQUENCE,
    Entry,
    check_key,
    check_value,
    parse_file_name,
    table_name,
    wal_name,
)
from .fs import FileSystem, OsFileSystem
from .manifest import FileMeta, ManifestState, Version, read_manifest, write_manifest
from .memtable import MemTable
from .sstable import BlockCache, TableBuilder, TableInfo, TableReader
from .wal import (
    HEADER_SIZE,
    MAX_RECORD_BYTES,
    WalWriter,
    decode_batch,
    encode_batch,
    raise_corrupt,
    scan_wal,
)

__all__ = ["DB", "PLANTED_BUGS", "Options", "ScanIterator", "Snapshot", "WriteBatch", "prefix_end"]

MiB = 1024 * 1024
MAX_WAL_BYTES = 4 * 1024 * MiB  # a log is normally about one memtable in size

# Deliberate bugs that the test harnesses must be able to catch. They exist
# only to prove the harnesses are not rubber stamps; see README "Planted bugs".
PLANTED_BUGS = ("skip-wal-fsync", "skip-sst-fsync", "skip-crc", "drop-tombstones")

_PERSISTED_COUNTERS = (
    "user_bytes",
    "wal_bytes",
    "flush_bytes",
    "compaction_bytes_read",
    "compaction_bytes_written",
    "puts",
    "deletes",
    "flushes",
    "compactions",
    "trivial_moves",
)
_NO_KEY = object()


@dataclass
class Options:
    """Tuning knobs. The defaults follow LevelDB's where it has one."""

    memtable_bytes: int = 4 * MiB  # flush the memtable at about this size
    block_size: int = 4096  # target size of one SSTable data block
    bloom_bits_per_key: int = 10
    target_file_bytes: int = 2 * MiB  # compaction starts a new output file here
    l0_compaction_trigger: int = 4  # this many level-0 tables start a compaction
    level1_bytes: int = 10 * MiB  # size budget of level 1
    level_multiplier: int = 10  # each level is this many times the one above
    num_levels: int = 7
    block_cache_bytes: int = 8 * MiB
    sync_writes: bool = True  # fsync the log before acknowledging a write
    create_if_missing: bool = True
    wal_recovery: str = "point-in-time"  # or "strict"
    background_compaction: bool = False  # compact on a helper thread
    full_fsync: bool = False  # macOS only: F_FULLFSYNC instead of fsync
    planted_bug: str | None = None  # tests only, one of PLANTED_BUGS

    def validate(self) -> None:
        def need(ok: bool, message: str) -> None:
            if not ok:
                raise InvalidArgumentError(message)

        need(self.memtable_bytes >= 1, "memtable_bytes must be at least 1")
        need(self.block_size >= 1, "block_size must be at least 1")
        need(1 <= self.bloom_bits_per_key <= 64, "bloom_bits_per_key must be between 1 and 64")
        need(self.target_file_bytes >= 1, "target_file_bytes must be at least 1")
        need(self.l0_compaction_trigger >= 1, "l0_compaction_trigger must be at least 1")
        need(self.level1_bytes >= 1, "level1_bytes must be at least 1")
        need(self.level_multiplier >= 2, "level_multiplier must be at least 2")
        need(2 <= self.num_levels <= 16, "num_levels must be between 2 and 16")
        need(self.block_cache_bytes >= 0, "block_cache_bytes cannot be negative")
        need(
            self.wal_recovery in ("point-in-time", "strict"),
            "wal_recovery must be 'point-in-time' or 'strict'",
        )
        need(
            self.planted_bug is None or self.planted_bug in PLANTED_BUGS,
            f"unknown planted bug {self.planted_bug!r}",
        )


class WriteBatch:
    """Several puts and deletes that are applied atomically: all or nothing."""

    def __init__(self) -> None:
        self._ops: list[tuple[int, bytes, bytes]] = []
        self._bytes = 0

    def put(self, key: bytes, value: bytes) -> WriteBatch:
        key, value = check_key(key), check_value(value)
        self._ops.append((KIND_PUT, key, value))
        self._bytes += len(key) + len(value) + 7
        return self

    def delete(self, key: bytes) -> WriteBatch:
        key = check_key(key)
        self._ops.append((KIND_DELETE, key, b""))
        self._bytes += len(key) + 7
        return self

    def __len__(self) -> int:
        return len(self._ops)

    def clear(self) -> None:
        self._ops = []
        self._bytes = 0


class Snapshot:
    """A frozen point in time. Reads through it ignore every later write.

    While a snapshot is alive, compaction keeps the old versions it can see.
    Release it (or use it as a context manager) when done.
    """

    def __init__(self, db: DB, sequence: int):
        self._db: DB | None = db
        self.sequence = sequence

    def release(self) -> None:
        db, self._db = self._db, None
        if db is not None:
            db._release_snapshot(self.sequence)

    def __enter__(self) -> Snapshot:
        return self

    def __exit__(self, *exc: object) -> None:
        self.release()


class ScanIterator:
    """Iterates ``(key, value)`` pairs in key order over a frozen view.

    The view is fixed when the iterator is created: it pins the memtable and
    the set of table files that were current at that moment, so writes,
    flushes and compactions that happen later do not change what it returns.
    """

    def __init__(self, db: DB, gen: Iterator[tuple[bytes, bytes]], version: Version):
        self._db: DB | None = db
        self._gen = gen
        self._version = version

    def __iter__(self) -> ScanIterator:
        return self

    def __next__(self) -> tuple[bytes, bytes]:
        db = self._db
        if db is None:
            raise StopIteration
        if db._closed:
            self.close()
            raise DatabaseClosedError("the database was closed while this scan was open")
        try:
            return next(self._gen)
        except BaseException:
            self.close()
            raise

    def close(self) -> None:
        db, self._db = self._db, None
        if db is not None:
            self._gen.close()
            db._unref(self._version)

    def __enter__(self) -> ScanIterator:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    def __del__(self) -> None:
        try:
            self.close()
        except BaseException:  # noqa: S110 - nothing useful to do in a finaliser
            pass


class _Compaction:
    __slots__ = ("level", "inputs", "output_level", "trivial", "manual")

    def __init__(
        self,
        level: int,
        inputs: list[list[FileMeta]],
        output_level: int,
        *,
        trivial: bool = False,
        manual: bool = False,
    ):
        self.level = level  # source level, or -1 for a manual full compaction
        self.inputs = inputs  # groups of tables; each group is sorted and disjoint
        self.output_level = output_level
        self.trivial = trivial
        self.manual = manual

    def all_inputs(self) -> list[FileMeta]:
        return [f for group in self.inputs for f in group]


def prefix_end(prefix: bytes) -> bytes | None:
    """The smallest key greater than every key starting with ``prefix``.

    ``None`` means "no upper bound" (the prefix is empty or all 0xFF bytes).
    """
    stripped = prefix.rstrip(b"\xff")
    if not stripped:
        return None
    return stripped[:-1] + bytes([stripped[-1] + 1])


def compaction_filter(
    entries: Iterable[Entry],
    smallest_snapshot: int,
    is_base_level_for_key: Callable[[bytes], bool],
) -> Iterator[Entry]:
    """Decide which entries a flush or compaction may leave out.

    Entries arrive sorted by key, newest version first. Two things can go:

    * A version is *shadowed* if a newer version of the same key exists and
      every reader can already see that newer one (its sequence is at or
      below the oldest live snapshot). Nobody can ever read the older one.
    * A tombstone can go if it is itself visible to every reader **and** no
      deeper level holds an older value for the key. If a deeper level did,
      dropping the tombstone would bring that old value back to life.
    """
    last_key: object = _NO_KEY
    newer_seq = MAX_SEQUENCE + 1  # sequence of the previous (newer) version of last_key
    for entry in entries:
        key, nseq, kind, _ = entry
        if key != last_key:
            last_key = key
            newer_seq = MAX_SEQUENCE + 1
        seq = -nseq
        if newer_seq <= smallest_snapshot:
            drop = True
        elif kind == KIND_DELETE and seq <= smallest_snapshot and is_base_level_for_key(key):
            drop = True
        else:
            drop = False
        newer_seq = seq
        if not drop:
            yield entry


class DB:
    """An open database. Use ``with DB(path) as db:`` or call ``close()``."""

    def __init__(
        self,
        path: str,
        options: Options | None = None,
        *,
        fs: FileSystem | None = None,
    ):
        self.options = options or Options()
        self.options.validate()
        self._dir = str(path)
        self._fs = fs or OsFileSystem(full_fsync=self.options.full_fsync)
        bug = self.options.planted_bug
        self._verify = bug != "skip-crc"
        self._lock = threading.RLock()
        self._compaction_mutex = threading.Lock()
        self._closed = False
        self._failed: BaseException | None = None
        self._compaction_error: BaseException | None = None
        self._tables: dict[int, TableReader] = {}
        self._cache = BlockCache(self.options.block_cache_bytes)
        self._snapshots: dict[int, int] = {}
        self._pinned: dict[int, Version] = {}
        self._pending: set[int] = set()
        self._counters: dict[str, int] = dict.fromkeys(_PERSISTED_COUNTERS, 0)
        self._counters_dirty = False
        self._read_stats = dict.fromkeys(
            ("gets", "bloom_checks", "bloom_negatives", "bloom_false_positives", "table_reads"), 0
        )
        self._wal: WalWriter | None = None
        self._wal_number = 0
        self._log_number = 0
        self._next_file = 1
        self._last_seq = 0
        self._mem = MemTable()
        self._current = Version([[] for _ in range(self.options.num_levels)])
        self._compact_pointers: list[bytes | None] = [None] * self.options.num_levels
        self._lock_handle: object | None = None
        self._bg_thread: threading.Thread | None = None
        self._bg_cv = threading.Condition()
        self._bg_wake = False
        self._bg_stop = False
        self.recovery: dict[str, object] = {}
        self._open()

    # ------------------------------------------------------------------
    # open / close
    # ------------------------------------------------------------------

    @classmethod
    def open(cls, path: str, options: Options | None = None, *, fs: FileSystem | None = None) -> DB:
        return cls(path, options, fs=fs)

    def _open(self) -> None:
        fs, d = self._fs, self._dir
        if not fs.isdir(d):
            if fs.exists(d):
                raise LsmError(f"{d} exists but is not a directory")
            if not self.options.create_if_missing:
                raise LsmError(f"no database at {d}")
            fs.makedirs(d)
        elif not self.options.create_if_missing and not fs.exists(fs.join(d, MANIFEST_NAME)):
            raise LsmError(f"no database at {d} (the directory has no MANIFEST)")
        self._lock_handle = fs.lock(fs.join(d, LOCK_NAME))
        try:
            self._recover()
        except BaseException:
            self._release_everything()
            raise
        if self.options.background_compaction:
            self._bg_thread = threading.Thread(
                target=self._bg_loop, name="lsmdb-compaction", daemon=True
            )
            self._bg_thread.start()
        self._after_flush()

    def _release_everything(self) -> None:
        self._closed = True
        if self._wal is not None:
            self._wal.close()
        for reader in self._tables.values():
            reader.close()
        self._tables.clear()
        if self._lock_handle is not None:
            self._fs.unlock(self._lock_handle)
            self._lock_handle = None

    def close(self) -> None:
        """Sync the log, stop background work and release the directory."""
        thread = self._bg_thread
        if thread is not None:
            with self._bg_cv:
                self._bg_stop = True
                self._bg_cv.notify_all()
            thread.join()
            self._bg_thread = None
        with self._compaction_mutex, self._lock:
            if self._closed:
                return
            try:
                if self._failed is None and self._wal is not None:
                    self._wal.sync()
                    if self._counters_dirty:
                        self._write_manifest(self._current)
            finally:
                self._release_everything()

    def __enter__(self) -> DB:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    def _check_open(self) -> None:
        if self._closed:
            raise DatabaseClosedError("the database is closed")

    # ------------------------------------------------------------------
    # recovery
    # ------------------------------------------------------------------

    def _recover(self) -> None:
        fs, d, opts = self._fs, self._dir, self.options
        info: dict[str, object] = {
            "created": False,
            "orphan_files_removed": 0,
            "wal_files_replayed": 0,
            "wal_records_replayed": 0,
            "wal_bytes_dropped": 0,
            "wal_problem": None,
        }
        self.recovery = info
        state = read_manifest(fs, d, verify_checksums=self._verify)
        parsed = [(name, parse_file_name(name)) for name in fs.listdir(d)]
        if state is None:
            if any(p is not None for _, p in parsed):
                raise CorruptionError(
                    fs.join(d, MANIFEST_NAME),
                    "the MANIFEST is missing but table or log files exist; "
                    "refusing to start as an empty database",
                )
            state = ManifestState()
            info["created"] = True
        levels = [list(files) for files in state.levels]
        while len(levels) < opts.num_levels:
            levels.append([])
        self._compact_pointers = list(state.compact_pointers) + [None] * len(levels)
        self._compact_pointers = self._compact_pointers[: len(levels)]
        for name in _PERSISTED_COUNTERS:
            self._counters[name] = state.counters.get(name, 0)
        self._log_number = state.log_number
        self._last_seq = state.last_sequence
        on_disk = [p[0] for _, p in parsed if p is not None]
        self._next_file = max([state.next_file_number] + [n + 1 for n in on_disk])
        self._current = Version(levels)
        _check_version(self._current, fs.join(d, MANIFEST_NAME))
        if info["created"]:
            self._write_manifest(self._current)

        # Every table the MANIFEST lists must be there, at the recorded size.
        for f in self._current.all_files():
            path = fs.join(d, table_name(f.number))
            if not fs.exists(path):
                raise CorruptionError(path, "listed in the MANIFEST but the file is missing")
            size = fs.file_size(path)
            if size != f.size:
                raise CorruptionError(
                    path,
                    f"file is {size} bytes but the MANIFEST recorded {f.size} "
                    "(truncated or overwritten)",
                )

        # Only now, with the MANIFEST shown to be consistent with the disk, remove
        # leftovers from a crash: files the MANIFEST does not know about.
        live = {f.number for f in self._current.all_files()}
        logs: list[int] = []
        orphans = 0
        for name, p in parsed:
            stale = name == MANIFEST_TMP_NAME
            if p is not None:
                number, kind = p
                if kind == "sst":
                    stale = number not in live
                elif number < self._log_number:
                    stale = True
                else:
                    logs.append(number)
            if stale:
                fs.remove(fs.join(d, name))
                orphans += 1
        info["orphan_files_removed"] = orphans

        # Replay the logs, oldest first, into a fresh memtable.
        logs.sort()
        mem = MemTable()
        stopped_before_last = False
        records = 0
        last_good = 0
        last_total = 0
        for idx, number in enumerate(logs):
            path = fs.join(d, wal_name(number))
            if fs.file_size(path) > MAX_WAL_BYTES:
                raise CorruptionError(path, "file is implausibly large for a write-ahead log")
            data = fs.read_bytes(path)
            scan = scan_wal(data, verify_checksums=self._verify)
            offset = 0
            for payload in scan.payloads:
                try:
                    first_seq, ops = decode_batch(payload)
                except ValueError as e:
                    scan.problem = f"record passes its checksum but does not decode ({e})"
                    scan.problem_offset = offset
                    scan.good_bytes = offset
                    scan.torn_tail = False
                    break
                for i, (kind, key, value) in enumerate(ops):
                    mem.add(first_seq + i, kind, key, value)
                self._last_seq = max(self._last_seq, first_seq + len(ops) - 1)
                offset += HEADER_SIZE + len(payload)
                records += 1
            info["wal_files_replayed"] = idx + 1
            info["wal_records_replayed"] = records
            last_good, last_total = scan.good_bytes, scan.total_bytes
            if scan.problem is not None:
                is_last = idx == len(logs) - 1
                if opts.wal_recovery == "strict" and not (is_last and scan.torn_tail):
                    raise_corrupt(path, scan)
                info["wal_bytes_dropped"] = scan.dropped_bytes
                info["wal_problem"] = (
                    f"{wal_name(number)}: offset {scan.problem_offset}: {scan.problem}"
                )
                if not is_last:
                    # Later logs must not be applied on top of a hole.
                    stopped_before_last = True
                    break
        self._mem = mem

        if logs and not stopped_before_last:
            # Keep appending to the newest log, after cutting off a torn tail.
            self._wal_number = logs[-1]
            path = fs.join(d, wal_name(self._wal_number))
            torn = last_good < last_total
            if torn:
                fs.truncate(path, last_good)
            file = fs.append(path)
            if torn:
                # Make the cut durable now. Otherwise a crash could bring the
                # torn tail back *behind* a newer log, where it would look
                # like damage in the middle of the history.
                file.sync()
            self._wal = self._new_wal_writer(file)
        else:
            self._wal_number = self._new_file_number()
            self._wal = self._new_wal_writer(fs.create(fs.join(d, wal_name(self._wal_number))))
            if stopped_before_last:
                # Save what was replayed as a table and retire every old log.
                self._flush_locked(new_wal_already_open=True)
            else:
                fs.sync_dir(d)  # the new log's name must survive a crash
        if self._mem.approximate_bytes >= opts.memtable_bytes:
            self._flush_locked()
        self._delete_obsolete_files()

    def _new_wal_writer(self, file: object) -> WalWriter:
        return WalWriter(file, skip_fsync=self.options.planted_bug == "skip-wal-fsync")  # type: ignore[arg-type]

    # ------------------------------------------------------------------
    # writes
    # ------------------------------------------------------------------

    def put(self, key: bytes, value: bytes, *, sync: bool | None = None) -> None:
        self._write([(KIND_PUT, check_key(key), check_value(value))], sync)

    def delete(self, key: bytes, *, sync: bool | None = None) -> None:
        """Delete ``key``. Deleting a key that does not exist is not an error."""
        self._write([(KIND_DELETE, check_key(key), b"")], sync)

    def write(self, batch: WriteBatch, *, sync: bool | None = None) -> None:
        """Apply a batch atomically: after a crash either all of it is there or none."""
        if batch._bytes + 12 > MAX_RECORD_BYTES:
            raise InvalidArgumentError("write batch is too large for one log record")
        if batch._ops:
            self._write(list(batch._ops), sync)

    def _write(self, ops: list[tuple[int, bytes, bytes]], sync: bool | None) -> None:
        if sync is None:
            sync = self.options.sync_writes
        flushed = False
        with self._lock:
            self._check_open()
            if self._failed is not None:
                raise DatabaseFailedError(
                    f"an earlier write failed ({self._failed}); close and reopen the database"
                )
            first_seq = self._last_seq + 1
            payload = encode_batch(first_seq, ops)
            try:
                wal_bytes = self._wal.add_record(payload, sync)
            except OSError as e:
                # The log may now end in half a record. Appending after it
                # would put good records behind garbage, so stop here.
                self._failed = e
                raise LsmError(f"could not write to the log: {e}") from e
            mem = self._mem
            counters = self._counters
            seq = first_seq
            for kind, key, value in ops:
                mem.add(seq, kind, key, value)
                seq += 1
                counters["user_bytes"] += len(key) + len(value)
                if kind == KIND_PUT:
                    counters["puts"] += 1
                else:
                    counters["deletes"] += 1
            counters["wal_bytes"] += wal_bytes
            self._counters_dirty = True
            # Readers use _last_seq as "now"; moving it last makes the whole
            # batch appear at once.
            self._last_seq = seq - 1
            if mem.approximate_bytes >= self.options.memtable_bytes:
                self._flush_locked()
                flushed = True
        if flushed:
            self._after_flush()

    def flush(self) -> None:
        """Write the memtable out as a table now."""
        with self._lock:
            self._check_open()
            self._flush_locked()
        self._after_flush()

    def _flush_locked(self, *, new_wal_already_open: bool = False) -> None:
        """Turn the memtable into a level-0 table. Caller holds ``_lock``."""
        try:
            self._flush_inner(new_wal_already_open)
        except OSError as e:
            # Half-way states are safe on disk (the logs still hold every
            # write) but awkward in memory, so stop accepting writes.
            self._failed = e
            raise LsmError(
                f"flushing the memtable to disk failed: {e}; "
                "nothing acknowledged is lost, close and reopen the database"
            ) from e

    def _flush_inner(self, new_wal_already_open: bool) -> None:
        fs, d = self._fs, self._dir
        mem = self._mem
        if len(mem) == 0 and not new_wal_already_open:
            return
        old_wal = None
        if not new_wal_already_open:
            # After this, only the newest log can ever have an un-synced tail.
            self._wal.sync()
            old_wal = self._wal
            self._wal_number = self._new_file_number()
            self._wal = self._new_wal_writer(fs.create(fs.join(d, wal_name(self._wal_number))))
        allocated: list[int] = []
        try:
            outputs: list[FileMeta] = []
            if len(mem):
                entries = compaction_filter(
                    mem.iter_from(None), self._smallest_snapshot(), lambda key: False
                )
                outputs = self._build_tables(entries, allocated, split=False)
            levels = [list(files) for files in self._current.levels]
            levels[0].extend(outputs)
            version = Version(levels)
            for f in outputs:
                self._counters["flush_bytes"] += f.size
            if outputs:
                self._counters["flushes"] += 1
            # One atomic step publishes the table and retires the old log.
            self._write_manifest(version, log_number=self._wal_number)
        except BaseException:
            if old_wal is not None:
                old_wal.close()  # nothing more will be appended to it
            raise
        finally:
            self._pending.difference_update(allocated)
        self._log_number = self._wal_number
        self._set_current(version)
        self._mem = MemTable()
        if old_wal is not None:
            old_wal.close()
        self._delete_obsolete_files()

    def _build_tables(
        self, entries: Iterable[Entry], allocated: list[int], *, split: bool
    ) -> list[FileMeta]:
        """Write entries into one or more new tables; returns their metadata.

        Every file number used is appended to ``allocated`` and stays in
        ``_pending`` (so the garbage collector leaves the file alone) until
        the caller has published or abandoned it.
        """
        fs, d, opts = self._fs, self._dir, self.options
        sync = opts.planted_bug != "skip-sst-fsync"
        target = opts.target_file_bytes
        outputs: list[FileMeta] = []
        builder: TableBuilder | None = None
        number = 0
        try:
            for key, nseq, kind, value in entries:
                if (
                    builder is not None
                    and split
                    and builder.file_size >= target
                    and key != builder.last_key  # never split one key across files
                ):
                    outputs.append(_meta(number, builder.finish(sync=sync)))
                    builder = None
                if builder is None:
                    number = self._new_file_number(pending=True)
                    allocated.append(number)
                    builder = TableBuilder(
                        fs.create(fs.join(d, table_name(number))),
                        block_size=opts.block_size,
                        bloom_bits_per_key=opts.bloom_bits_per_key,
                    )
                builder.add(key, nseq, kind, value)
            if builder is not None:
                outputs.append(_meta(number, builder.finish(sync=sync)))
                builder = None
        except BaseException:
            if builder is not None:
                builder.abandon()
            raise
        return outputs

    # ------------------------------------------------------------------
    # reads
    # ------------------------------------------------------------------

    def snapshot(self) -> Snapshot:
        with self._lock:
            self._check_open()
            seq = self._last_seq
            self._snapshots[seq] = self._snapshots.get(seq, 0) + 1
            return Snapshot(self, seq)

    def _release_snapshot(self, seq: int) -> None:
        with self._lock:
            count = self._snapshots.get(seq, 0)
            if count <= 1:
                self._snapshots.pop(seq, None)
            else:
                self._snapshots[seq] = count - 1

    def _smallest_snapshot(self) -> int:
        return min(self._snapshots) if self._snapshots else self._last_seq

    def _pin(self, snapshot: Snapshot | None) -> tuple[MemTable, Version, int]:
        with self._lock:
            self._check_open()
            if snapshot is not None and snapshot._db is not self:
                raise InvalidArgumentError("snapshot was released or belongs to another database")
            version = self._current
            version.refs += 1
            seq = self._last_seq if snapshot is None else snapshot.sequence
            return self._mem, version, seq

    def _unref(self, version: Version) -> None:
        with self._lock:
            version.refs -= 1
            if version.refs == 0 and version is not self._current:
                if self._pinned.pop(id(version), None) is not None and not self._closed:
                    self._delete_obsolete_files()

    def get(self, key: bytes, *, snapshot: Snapshot | None = None) -> bytes | None:
        """Return the value for ``key``, or ``None`` if it is absent or deleted."""
        key = check_key(key)
        mem, version, seq = self._pin(snapshot)
        try:
            stats = self._read_stats
            stats["gets"] += 1
            found = mem.get(key, seq)
            if found is None:
                found = self._get_from_tables(version, key, seq)
        finally:
            self._unref(version)
        if found is None or found[0] != KIND_PUT:
            return None
        return found[1]

    def _get_from_tables(self, version: Version, key: bytes, seq: int) -> tuple[int, bytes] | None:
        stats = self._read_stats
        levels = version.levels
        candidates: list[FileMeta] = [
            f for f in reversed(levels[0]) if f.smallest <= key <= f.largest
        ]
        for level in range(1, len(levels)):
            if levels[level]:
                f = version.file_for_key(level, key)
                if f is not None:
                    candidates.append(f)
        # candidates is now ordered newest data first; the first hit wins.
        if not candidates:
            return None
        h1, h2 = hash_key(key)
        for f in candidates:
            table = self._table(f)
            stats["bloom_checks"] += 1
            if not table.bloom.may_contain_hashed(h1, h2):
                stats["bloom_negatives"] += 1
                continue
            stats["table_reads"] += 1
            found = table.get(key, seq)
            if found is None:
                stats["bloom_false_positives"] += 1
            elif found[0] != KIND_TOO_NEW:
                return found
        return None

    def scan(
        self,
        start: bytes | None = None,
        end: bytes | None = None,
        *,
        snapshot: Snapshot | None = None,
        limit: int | None = None,
    ) -> ScanIterator:
        """Iterate live ``(key, value)`` pairs with ``start <= key < end``, in order."""
        if start is not None:
            start = check_key(start)
        if end is not None:
            end = check_key(end)
        if limit is not None and limit < 0:
            raise InvalidArgumentError("limit cannot be negative")
        mem, version, seq = self._pin(snapshot)
        return ScanIterator(self, self._scan(mem, version, seq, start, end, limit), version)

    def _scan(
        self,
        mem: MemTable,
        version: Version,
        seq: int,
        start: bytes | None,
        end: bytes | None,
        limit: int | None,
    ) -> Iterator[tuple[bytes, bytes]]:
        if limit == 0:
            return
        sources: list[Iterator[Entry]] = [mem.iter_from(start)]
        for f in reversed(version.levels[0]):
            if (end is not None and f.smallest >= end) or (start is not None and f.largest < start):
                continue
            sources.append(self._table(f).iter_from(start))
        for level in range(1, len(version.levels)):
            if version.levels[level]:
                sources.append(self._level_iter(version, level, start, end))
        # The merging iterator: a heap that always hands out the smallest
        # (key, -sequence) among the heads of all sorted sources.
        merged = heapq.merge(*sources) if len(sources) > 1 else sources[0]
        min_nseq = -seq
        last_key: object = _NO_KEY
        produced = 0
        for key, nseq, kind, value in merged:
            if nseq < min_nseq:
                continue  # written after our snapshot
            if key == last_key:
                continue  # an older version of a key we already decided
            if end is not None and key >= end:
                return
            last_key = key
            if kind == KIND_PUT:
                yield key, value
                produced += 1
                if limit is not None and produced >= limit:
                    return

    def _level_iter(
        self, version: Version, level: int, start: bytes | None, end: bytes | None
    ) -> Iterator[Entry]:
        """Chain the tables of one sorted level, opening them one at a time."""
        files = version.levels[level]
        i = 0 if start is None else version.first_index_at_or_after(level, start)
        first = True
        for f in files[i:]:
            if end is not None and f.smallest >= end:
                return
            yield from self._table(f).iter_from(start if first else None)
            first = False

    def _table(self, f: FileMeta) -> TableReader:
        reader = self._tables.get(f.number)
        if reader is None:
            with self._lock:
                reader = self._tables.get(f.number)
                if reader is None:
                    reader = TableReader(
                        self._fs,
                        self._fs.join(self._dir, table_name(f.number)),
                        f.number,
                        self._cache,
                        verify_checksums=self._verify,
                    )
                    self._tables[f.number] = reader
        return reader

    # ------------------------------------------------------------------
    # versions, MANIFEST, garbage collection
    # ------------------------------------------------------------------

    def _new_file_number(self, *, pending: bool = False) -> int:
        with self._lock:
            number = self._next_file
            self._next_file += 1
            if pending:
                self._pending.add(number)
            return number

    def _write_manifest(self, version: Version, *, log_number: int | None = None) -> None:
        state = ManifestState(
            next_file_number=self._next_file,
            last_sequence=self._last_seq,
            log_number=self._log_number if log_number is None else log_number,
            levels=[list(files) for files in version.levels],
            compact_pointers=list(self._compact_pointers),
            counters=dict(self._counters),
        )
        write_manifest(self._fs, self._dir, state)
        self._counters_dirty = False

    def _set_current(self, version: Version) -> None:
        old = self._current
        self._current = version
        if old is not version and old.refs > 0:
            self._pinned[id(old)] = old

    def _delete_obsolete_files(self) -> None:
        """Delete tables no version lists and logs that are fully flushed."""
        fs, d = self._fs, self._dir
        live = {f.number for f in self._current.all_files()}
        for version in self._pinned.values():
            live.update(f.number for f in version.all_files())
        live |= self._pending
        for name in fs.listdir(d):
            p = parse_file_name(name)
            if p is None:
                continue
            number, kind = p
            if kind == "sst":
                if number in live:
                    continue
                reader = self._tables.pop(number, None)
                if reader is not None:
                    reader.close()
                self._cache.drop_table(number)
            elif number >= self._log_number or number == self._wal_number:
                continue
            try:
                fs.remove(fs.join(d, name))
            except OSError:
                # For example a virus scanner holding the file on Windows.
                # It is garbage either way; the next pass or the next open
                # removes it.
                continue

    # ------------------------------------------------------------------
    # compaction
    # ------------------------------------------------------------------

    def _max_bytes_for_level(self, level: int) -> int:
        return self.options.level1_bytes * self.options.level_multiplier ** (level - 1)

    def _pick_compaction(self) -> _Compaction | None:
        """Choose the most urgent compaction, LevelDB style. Caller holds ``_lock``."""
        v = self._current
        n = len(v.levels)
        best_level = -1
        best_score = 0.999999
        score = len(v.levels[0]) / self.options.l0_compaction_trigger
        if score > best_score:
            best_level, best_score = 0, score
        for level in range(1, n - 1):
            score = v.level_bytes(level) / self._max_bytes_for_level(level)
            if score > best_score:
                best_level, best_score = level, score
        if best_level < 0:
            return None
        if best_level == 0:
            # Level-0 tables overlap each other, so take them all.
            upper = list(v.levels[0])
            groups = [[f] for f in upper]
        else:
            # Rotate through the key space so every part gets its turn.
            files = v.levels[best_level]
            pointer = self._compact_pointers[best_level]
            pick = files[0]
            if pointer is not None:
                pick = next((f for f in files if f.largest > pointer), files[0])
            upper = [pick]
            groups = [[pick]]
        smallest = min(f.smallest for f in upper)
        largest = max(f.largest for f in upper)
        lower = v.overlapping(best_level + 1, smallest, largest)
        if not lower and _disjoint(upper):
            # Nothing to merge with: just re-label the tables one level down.
            return _Compaction(best_level, [upper], best_level + 1, trivial=True)
        if lower:
            groups.append(lower)
        return _Compaction(best_level, groups, best_level + 1)

    def _run_compactions(self, *, manual: bool = False) -> None:
        """Run compactions until no level needs one."""
        with self._compaction_mutex:
            if manual:
                self._compaction_error = None
            elif self._compaction_error is not None:
                return  # automatic compaction is off until a manual one succeeds
            try:
                if manual:
                    self._compact_everything()
                while self._compact_one():
                    pass
            except (LsmError, OSError) as e:
                # A failed compaction loses nothing: its inputs are still the
                # live files. Remember why, and only raise if the user asked.
                self._compaction_error = e
                if manual:
                    raise

    def _compact_one(self) -> bool:
        with self._lock:
            if self._closed:
                return False
            c = self._pick_compaction()
            if c is None:
                return False
            if c.trivial:
                self._install_compaction(c, c.all_inputs())
                self._counters["trivial_moves"] += len(c.all_inputs())
                return True
            version = self._current
            version.refs += 1  # keeps the input files alive while we read them
            smallest_snapshot = self._smallest_snapshot()
        self._execute_compaction(c, version, smallest_snapshot)
        return True

    def _compact_everything(self) -> None:
        with self._lock:
            self._check_open()
            self._flush_locked()
            v = self._current
            if not v.all_files():
                return
            groups = [[f] for f in v.levels[0]]
            groups += [list(files) for files in v.levels[1:] if files]
            c = _Compaction(-1, groups, max(1, v.deepest_level()), manual=True)
            v.refs += 1
            smallest_snapshot = self._smallest_snapshot()
        self._execute_compaction(c, v, smallest_snapshot)

    def _execute_compaction(self, c: _Compaction, version: Version, smallest_snapshot: int) -> None:
        allocated: list[int] = []
        try:
            outputs = self._merge_tables(c, version, smallest_snapshot, allocated)
            with self._lock:
                self._install_compaction(c, outputs)
        finally:
            with self._lock:
                self._pending.difference_update(allocated)
                self._unref(version)
                self._delete_obsolete_files()

    def _merge_tables(
        self, c: _Compaction, version: Version, smallest_snapshot: int, allocated: list[int]
    ) -> list[FileMeta]:
        """The merge itself. Runs without ``_lock``."""
        sources: list[Iterator[Entry]] = []
        for group in c.inputs:
            sources.append(self._group_iter(group))
        merged = heapq.merge(*sources) if len(sources) > 1 else sources[0]
        deeper = [
            level
            for level in range(c.output_level + 1, len(version.levels))
            if version.levels[level]
        ]
        if self.options.planted_bug == "drop-tombstones":
            # BUG (planted): forgets that a deeper level may still hold the key.
            def is_base(key: bytes) -> bool:
                return True
        elif not deeper:

            def is_base(key: bytes) -> bool:
                return True
        else:

            def is_base(key: bytes) -> bool:
                return all(version.file_for_key(level, key) is None for level in deeper)

        outputs = self._build_tables(
            compaction_filter(merged, smallest_snapshot, is_base), allocated, split=True
        )
        with self._lock:
            self._counters["compaction_bytes_read"] += sum(f.size for f in c.all_inputs())
            self._counters["compaction_bytes_written"] += sum(f.size for f in outputs)
            self._counters["compactions"] += 1
        return outputs

    def _group_iter(self, group: list[FileMeta]) -> Iterator[Entry]:
        for f in group:
            yield from self._table(f).iter_from(None, fill_cache=False)

    def _install_compaction(self, c: _Compaction, outputs: list[FileMeta]) -> None:
        """Publish a finished compaction. Caller holds ``_lock``."""
        removed = {f.number for f in c.all_inputs()}
        levels = [[f for f in files if f.number not in removed] for files in self._current.levels]
        levels[c.output_level].extend(outputs)
        version = Version(levels)
        _check_version(version, "compaction result")
        if c.level >= 1:
            self._compact_pointers[c.level] = max(f.largest for f in c.inputs[0])
        self._write_manifest(version)
        self._set_current(version)

    def compact(self) -> None:
        """Flush, then merge every table into one sorted level.

        This is a *major* compaction: afterwards there are no overwritten
        values and no tombstones left (except ones a live snapshot needs).
        """
        self._check_open()
        self._run_compactions(manual=True)

    def _after_flush(self) -> None:
        """Called without ``_lock`` after anything that may have added a table."""
        if self._bg_thread is not None:
            with self._bg_cv:
                self._bg_wake = True
                self._bg_cv.notify_all()
            # Back-pressure: do not let level 0 grow without bound while the
            # helper thread is behind.
            stop = self.options.l0_compaction_trigger * 3
            while (
                len(self._current.levels[0]) >= stop
                and self._compaction_error is None
                and not self._closed
            ):
                time.sleep(0.001)
        elif not self._closed:
            self._run_compactions()

    def _bg_loop(self) -> None:
        while True:
            with self._bg_cv:
                while not self._bg_wake and not self._bg_stop:
                    self._bg_cv.wait()
                if self._bg_stop:
                    return
                self._bg_wake = False
            self._run_compactions()

    # ------------------------------------------------------------------
    # introspection
    # ------------------------------------------------------------------

    def stats(self) -> dict:
        """Counters and the shape of the tree, as a JSON-friendly dict."""
        with self._lock:
            self._check_open()
            v = self._current
            c = dict(self._counters)
            r = dict(self._read_stats)
            written = c["wal_bytes"] + c["flush_bytes"] + c["compaction_bytes_written"]
            tables = c["flush_bytes"] + c["compaction_bytes_written"]
            user = c["user_bytes"]
            return {
                "path": self._dir,
                "last_sequence": self._last_seq,
                "memtable": {"entries": len(self._mem), "bytes": self._mem.approximate_bytes},
                "levels": [
                    {
                        "level": i,
                        "files": len(files),
                        "bytes": sum(f.size for f in files),
                        "entries": sum(f.entries for f in files),
                    }
                    for i, files in enumerate(v.levels)
                ],
                "total_table_bytes": sum(f.size for f in v.all_files()),
                "total_table_files": len(v.all_files()),
                "live_snapshots": sum(self._snapshots.values()),
                "counters": c,
                "write_amplification": {
                    "total": round(written / user, 3) if user else None,
                    "tables_only": round(tables / user, 3) if user else None,
                },
                "reads": r,
                "block_cache": {"hits": self._cache.hits, "misses": self._cache.misses},
                "recovery": dict(self.recovery),
                "compaction_error": (
                    None if self._compaction_error is None else str(self._compaction_error)
                ),
            }


def _meta(number: int, info: TableInfo) -> FileMeta:
    return FileMeta(
        number=number,
        size=info.size,
        entries=info.entries,
        smallest=info.smallest,
        largest=info.largest,
        smallest_seq=info.smallest_seq,
        largest_seq=info.largest_seq,
    )


def _disjoint(files: list[FileMeta]) -> bool:
    ordered = sorted(files, key=lambda f: f.smallest)
    return all(a.largest < b.smallest for a, b in zip(ordered, ordered[1:], strict=False))


def _check_version(version: Version, where: str) -> None:
    """Levels 1 and deeper must be sorted and non-overlapping."""
    for level in range(1, len(version.levels)):
        files = version.levels[level]
        for a, b in zip(files, files[1:], strict=False):
            if a.largest >= b.smallest:
                raise CorruptionError(
                    where,
                    f"level {level} tables {a.number} and {b.number} overlap; "
                    "the level invariant is broken",
                )
