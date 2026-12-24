import os
import random
import shutil
import sys
import threading

import pytest

from lsmdb import (
    DB,
    CorruptionError,
    DatabaseClosedError,
    DatabaseFailedError,
    DatabaseLockedError,
    InvalidArgumentError,
    LsmError,
    Options,
    WriteBatch,
    prefix_end,
)
from lsmdb.db import compaction_filter
from lsmdb.format import KIND_DELETE, KIND_PUT, MAX_KEY_BYTES
from lsmdb.fs import MemFileSystem

from .conftest import DB_PATH


def fill(db, n, rng=None, prefix=b"key"):
    """Random puts and deletes; returns the dict the database should equal."""
    rng = rng or random.Random(0)
    model = {}
    for i in range(n):
        key = prefix + b"%04d" % rng.randrange(300)
        if rng.random() < 0.25:
            db.delete(key)
            model.pop(key, None)
        else:
            value = b"value-%d-" % i + b"p" * rng.randrange(40)
            db.put(key, value)
            model[key] = value
    return model


# ----- basics ----------------------------------------------------------------


def test_put_get_delete(memfs):
    with DB(DB_PATH, fs=memfs) as db:
        assert db.get(b"k") is None
        db.put(b"k", b"v1")
        assert db.get(b"k") == b"v1"
        db.put(b"k", b"v2")
        assert db.get(b"k") == b"v2"
        db.delete(b"k")
        assert db.get(b"k") is None
        db.delete(b"never-existed")  # not an error


def test_empty_value_is_not_the_same_as_missing(memfs, small):
    with DB(DB_PATH, small, fs=memfs) as db:
        db.put(b"empty", b"")
        db.flush()
        assert db.get(b"empty") == b""
        assert db.get(b"missing") is None
        assert list(db.scan()) == [(b"empty", b"")]


def test_empty_key_unicode_and_binary_keys(memfs, small):
    keys = [
        b"",
        "ключ".encode(),
        "🔑 emoji key".encode(),
        b"\x00",
        b"\xff\xff",
        b"C:\\dir\\file",
        b"a\r\nb",
    ]
    with DB(DB_PATH, small, fs=memfs) as db:
        for i, key in enumerate(keys):
            db.put(key, b"%d" % i)
        db.flush()
        for i, key in enumerate(keys):
            assert db.get(key) == b"%d" % i
        assert [k for k, _ in db.scan()] == sorted(keys)


def test_large_values_and_many_entries(memfs):
    big = bytes(random.Random(1).randbytes(3 * 1024 * 1024))
    with DB(DB_PATH, Options(sync_writes=False), fs=memfs) as db:
        db.put(b"big", big)
        for i in range(60_000):
            db.put(b"n%07d" % i, b"v%d" % i)
        db.flush()
        assert db.get(b"big") == big
        assert db.get(b"n0059999") == b"v59999"
        assert sum(1 for _ in db.scan(b"n")) == 60_000
        assert db.stats()["total_table_files"] >= 1


def test_argument_validation(memfs):
    with DB(DB_PATH, fs=memfs) as db:
        with pytest.raises(InvalidArgumentError):
            db.put("text", b"v")
        with pytest.raises(InvalidArgumentError):
            db.put(b"k", None)
        with pytest.raises(InvalidArgumentError):
            db.put(b"k" * (MAX_KEY_BYTES + 1), b"v")
        with pytest.raises(InvalidArgumentError):
            db.get(5)
        with pytest.raises(InvalidArgumentError):
            db.scan(limit=-1)
        db.put(b"k" * MAX_KEY_BYTES, b"longest allowed key")
        db.put(bytearray(b"ba"), bytearray(b"ok"))
        assert db.get(b"ba") == b"ok"


@pytest.mark.parametrize(
    "bad",
    [
        {"memtable_bytes": 0},
        {"block_size": -1},
        {"bloom_bits_per_key": 0},
        {"bloom_bits_per_key": 65},
        {"l0_compaction_trigger": 0},
        {"level_multiplier": 1},
        {"num_levels": 1},
        {"num_levels": 17},
        {"block_cache_bytes": -1},
        {"wal_recovery": "optimistic"},
        {"planted_bug": "no-such-bug"},
    ],
)
def test_options_are_validated(memfs, bad):
    with pytest.raises(InvalidArgumentError):
        DB(DB_PATH, Options(**bad), fs=memfs)


# ----- scans -----------------------------------------------------------------


def test_scan_bounds_limit_and_order(memfs, small):
    with DB(DB_PATH, small, fs=memfs) as db:
        model = fill(db, 3000)
        items = sorted(model.items())
        assert list(db.scan()) == items
        assert list(db.scan(b"key0100", b"key0200")) == [
            i for i in items if b"key0100" <= i[0] < b"key0200"
        ]
        assert list(db.scan(b"key0100")) == [i for i in items if i[0] >= b"key0100"]
        assert list(db.scan(end=b"key0100")) == [i for i in items if i[0] < b"key0100"]
        assert list(db.scan(limit=7)) == items[:7]
        assert list(db.scan(limit=0)) == []
        assert list(db.scan(b"z")) == []
        assert list(db.scan(b"key0200", b"key0100")) == []  # empty range, not an error
        assert db.stats()["levels"][2]["files"] > 0  # the scan really merged several levels


def test_prefix_end():
    assert prefix_end(b"abc") == b"abd"
    assert prefix_end(b"a\xff\xff") == b"b"
    assert prefix_end(b"") is None
    assert prefix_end(b"\xff\xff") is None


def test_prefix_scan(memfs):
    with DB(DB_PATH, fs=memfs) as db:
        for key in [b"user:1", b"user:2", b"user;0", b"usea", b"user", b"vser:1"]:
            db.put(key, b"x")
        got = [k for k, _ in db.scan(b"user:", prefix_end(b"user:"))]
        assert got == [b"user:1", b"user:2"]


def test_scan_is_a_context_manager_and_can_be_abandoned(memfs, small):
    with DB(DB_PATH, small, fs=memfs) as db:
        fill(db, 500)
        with db.scan() as it:
            next(it)
        assert list(it) == []
        it2 = db.scan()
        next(it2)
        del it2
        db.compact()
        assert (
            len([n for n in memfs.listdir(DB_PATH) if n.endswith(".sst")])
            == db.stats()["total_table_files"]
        )


# ----- batches and snapshots -------------------------------------------------


def test_write_batch_applies_in_order(memfs):
    with DB(DB_PATH, fs=memfs) as db:
        db.put(b"gone", b"x")
        batch = WriteBatch().put(b"a", b"1").put(b"a", b"2").delete(b"gone").put(b"b", b"3")
        assert len(batch) == 4
        db.write(batch)
        assert dict(db.scan()) == {b"a": b"2", b"b": b"3"}
        db.write(WriteBatch())  # empty batch is a no-op
        batch.clear()
        assert len(batch) == 0


def test_snapshot_sees_the_past_through_flush_and_compaction(memfs, small):
    with DB(DB_PATH, small, fs=memfs) as db:
        model = fill(db, 1500)
        frozen = dict(model)
        snap = db.snapshot()
        model2 = fill(db, 4000, random.Random(9))
        for key in list(frozen)[:50]:
            db.delete(key)
        db.compact()
        assert dict(db.scan(snapshot=snap)) == frozen
        for key in list(frozen)[:80]:
            assert db.get(key, snapshot=snap) == frozen[key]
        assert db.stats()["live_snapshots"] == 1
        size_with_snapshot = db.stats()["total_table_bytes"]
        snap.release()
        snap.release()  # idempotent
        db.compact()
        assert db.stats()["total_table_bytes"] < size_with_snapshot  # old versions now dropped
        with pytest.raises(InvalidArgumentError):
            db.get(b"k", snapshot=snap)
        assert len(model2) > 0


def test_open_scan_is_unaffected_by_later_writes_and_compactions(memfs, small):
    with DB(DB_PATH, small, fs=memfs) as db:
        model = fill(db, 2000)
        expected = sorted(model.items())
        it = db.scan()
        first = [next(it) for _ in range(20)]
        files_before = {n for n in memfs.listdir(DB_PATH) if n.endswith(".sst")}
        fill(db, 4000, random.Random(5))
        for key, _ in expected:
            db.delete(key)
        db.compact()
        # The compaction replaced every table, but the scan's files are kept...
        assert files_before <= set(memfs.listdir(DB_PATH))
        assert first + list(it) == expected
        # ...and removed once the scan is finished.
        assert not files_before & set(memfs.listdir(DB_PATH))


# ----- tombstones and compaction --------------------------------------------


def test_deleted_data_is_physically_removed_by_compaction(memfs, small):
    with DB(DB_PATH, small, fs=memfs) as db:
        for i in range(2000):
            db.put(b"k%05d" % i, b"v" * 50)
        db.compact()
        full = db.stats()["total_table_bytes"]
        for i in range(2000):
            db.delete(b"k%05d" % i)
        db.compact()
        s = db.stats()
        assert s["total_table_bytes"] == 0 and s["total_table_files"] == 0
        assert full > 100_000 and list(db.scan()) == []
        assert [n for n in memfs.listdir(DB_PATH) if n.endswith(".sst")] == []


def tombstone_over_deeper_value(fs, bug):
    """A delete whose tombstone is compacted while an older value sits deeper.

    Returns what get() says afterwards. The right answer is None.
    """
    options = Options(l0_compaction_trigger=2, level1_bytes=1, num_levels=3, planted_bug=bug)
    with DB(DB_PATH, options, fs=fs) as db:
        db.put(b"k", b"old")
        db.flush()
        db.put(b"a", b"x")
        db.flush()  # two disjoint tables sink to the last level without rewriting
        assert db.stats()["levels"][2]["files"] == 2
        db.delete(b"k")
        db.flush()
        db.put(b"b", b"1")
        db.put(b"y", b"1")
        db.flush()  # overlaps the tombstone's table: a real merge into level 1
        return db.get(b"k")


def test_tombstone_is_kept_while_a_deeper_level_holds_the_key():
    assert tombstone_over_deeper_value(MemFileSystem(), None) is None


def test_planted_bug_drop_tombstones_resurrects_the_key():
    assert tombstone_over_deeper_value(MemFileSystem(), "drop-tombstones") == b"old"


def test_compaction_filter_rules():
    def run(entries, snapshot, base=True):
        return list(compaction_filter(entries, snapshot, lambda key: base))

    put, dele = KIND_PUT, KIND_DELETE
    entries = [(b"a", -9, put, b"new"), (b"a", -5, put, b"mid"), (b"a", -2, put, b"old")]
    assert run(entries, 9) == entries[:1]  # everyone sees 9: older ones are dead
    assert run(entries, 6) == entries[:2]  # a reader at 6 still needs 5
    assert run(entries, 1) == entries  # a reader at 1 needs them all
    tomb = [(b"b", -7, dele, b""), (b"b", -3, put, b"v")]
    assert run(tomb, 7, base=True) == []  # nothing deeper: tombstone and value both go
    assert run(tomb, 7, base=False) == tomb[:1]  # something deeper: keep the tombstone
    assert run(tomb, 5, base=True) == tomb  # a snapshot at 5 still reads the value


def test_levels_stay_sorted_and_disjoint(memfs, small):
    with DB(DB_PATH, small, fs=memfs) as db:
        fill(db, 8000)
        version = db._current
        assert sum(1 for files in version.levels[1:] if files) >= 2
        for files in version.levels[1:]:
            for a, b in zip(files, files[1:], strict=False):
                assert a.largest < b.smallest
        s = db.stats()
        assert s["counters"]["compactions"] > 10
        assert s["write_amplification"]["total"] > 1


def test_sequential_fill_moves_tables_down_without_rewriting(memfs, small):
    with DB(DB_PATH, small, fs=memfs) as db:
        for i in range(3000):
            db.put(b"k%06d" % i, b"v" * 30)
        c = db.stats()["counters"]
        assert c["trivial_moves"] > 0
        assert c["compaction_bytes_written"] < c["flush_bytes"]


def test_manual_compaction_leaves_one_sorted_level(memfs, small):
    with DB(DB_PATH, small, fs=memfs) as db:
        model = fill(db, 5000)
        db.compact()
        levels = db.stats()["levels"]
        assert sum(1 for lv in levels if lv["files"]) == 1 and levels[0]["files"] == 0
        assert sum(lv["entries"] for lv in levels) == len(model)  # no dead versions left
        assert dict(db.scan()) == model
        db.compact()  # compacting twice is harmless
        assert dict(db.scan()) == model


def test_compact_on_an_empty_database(memfs):
    with DB(DB_PATH, fs=memfs) as db:
        db.compact()
        assert db.stats()["total_table_files"] == 0


# ----- persistence -----------------------------------------------------------


def test_reopen_from_log_only_and_from_tables(memfs, small):
    with DB(DB_PATH, small, fs=memfs) as db:
        db.put(b"only-in-log", b"1")
    with DB(DB_PATH, small, fs=memfs) as db:
        assert db.get(b"only-in-log") == b"1"
        assert db.recovery["wal_records_replayed"] == 1
        model = fill(db, 4000)
        model[b"only-in-log"] = b"1"
    with DB(DB_PATH, small, fs=memfs) as db:
        assert dict(db.scan()) == model
        assert db.stats()["counters"]["puts"] > 2000  # counters survive a reopen


def test_real_disk_roundtrip_and_crash_image(tmp_path, small):
    path = str(tmp_path / "db dir")
    db = DB(path, small)
    model = fill(db, 3000)
    # Copy the directory while the database is still open and un-closed:
    # that is what the disk looks like if the process is killed right now.
    image = str(tmp_path / "image")
    shutil.copytree(path, image, ignore=shutil.ignore_patterns("LOCK"))
    db.close()
    for where in (path, image):
        with DB(where, small) as again:
            assert dict(again.scan()) == model
    assert sorted(os.listdir(path))[-2:] == ["LOCK", "MANIFEST"]


def test_second_open_is_refused_while_the_first_is_alive(tmp_path, memfs):
    for fs, path in ((memfs, DB_PATH), (None, str(tmp_path / "db"))):
        db = DB(path, fs=fs)
        with pytest.raises(DatabaseLockedError, match="already open"):
            DB(path, fs=fs)
        db.close()
        DB(path, fs=fs).close()


def test_create_if_missing_false(tmp_path):
    with pytest.raises(LsmError, match="no database at"):
        DB(str(tmp_path / "nope"), Options(create_if_missing=False))
    assert not (tmp_path / "nope").exists()
    (tmp_path / "empty").mkdir()
    with pytest.raises(LsmError, match="no MANIFEST"):
        DB(str(tmp_path / "empty"), Options(create_if_missing=False))


def test_path_that_is_a_file(tmp_path):
    f = tmp_path / "file.txt"
    f.write_text("hello", encoding="utf-8")
    with pytest.raises(LsmError, match="not a directory"):
        DB(str(f))


@pytest.mark.skipif(sys.platform == "win32", reason="POSIX permission bits")
@pytest.mark.skipif(hasattr(os, "geteuid") and os.geteuid() == 0, reason="root ignores permissions")
def test_read_only_directory_gives_permission_error(tmp_path):
    d = tmp_path / "ro"
    d.mkdir()
    d.chmod(0o500)
    try:
        with pytest.raises(PermissionError):
            DB(str(d))
    finally:
        d.chmod(0o700)


def test_use_after_close(memfs):
    db = DB(DB_PATH, fs=memfs)
    db.put(b"k", b"v")
    it = db.scan()
    db.close()
    db.close()  # closing twice is fine
    for call in (
        lambda: db.get(b"k"),
        lambda: db.put(b"k", b"v"),
        db.flush,
        db.compact,
        db.stats,
        db.snapshot,
    ):
        with pytest.raises(DatabaseClosedError):
            call()
    with pytest.raises(DatabaseClosedError):
        next(it)


# ----- failures --------------------------------------------------------------


class FlakyDisk(MemFileSystem):
    """Raises 'disk full' on writes to matching files while ``failing`` is set."""

    def __init__(self):
        super().__init__(seed=0)
        self.failing = ""

    def _wrap(self, path, f):
        fs = self
        original = f.write

        def write(data):
            if fs.failing and path.endswith(fs.failing):
                raise OSError(28, "No space left on device")
            original(data)

        f.write = write
        return f

    def create(self, path):
        return self._wrap(path, super().create(path))

    def append(self, path):
        return self._wrap(path, super().append(path))


def test_failed_log_write_stops_further_writes_but_not_reads(small):
    fs = FlakyDisk()
    db = DB(DB_PATH, small, fs=fs)
    db.put(b"safe", b"1")
    fs.failing = ".log"
    with pytest.raises(LsmError, match="could not write to the log"):
        db.put(b"lost", b"2")
    fs.failing = ""
    with pytest.raises(DatabaseFailedError, match="close and reopen"):
        db.put(b"later", b"3")
    assert db.get(b"safe") == b"1"
    db.close()
    with DB(DB_PATH, small, fs=fs) as again:
        assert dict(again.scan()) == {b"safe": b"1"}
        again.put(b"later", b"3")


def test_failed_flush_loses_nothing(small):
    fs = FlakyDisk()
    db = DB(DB_PATH, small, fs=fs)
    model = {}
    fs.failing = ".sst"
    with pytest.raises(LsmError, match="nothing acknowledged is lost"):
        for i in range(1000):
            # The write that triggers the failing flush is already in the log
            # when the error is raised, so it counts too.
            model[b"k%04d" % i] = b"v" * 40
            db.put(b"k%04d" % i, b"v" * 40)
    fs.failing = ""
    db.close()
    with DB(DB_PATH, small, fs=fs) as again:
        assert dict(again.scan()) == model


def test_failed_compaction_is_reported_and_loses_nothing(small):
    fs = FlakyDisk()
    with DB(DB_PATH, small, fs=fs) as db:
        model = fill(db, 300)
        db.flush()
        fs.failing = ".sst"
        with pytest.raises(OSError, match="No space"):
            db.compact()
        assert "No space" in db.stats()["compaction_error"]
        assert dict(db.scan()) == model
        fs.failing = ""
        db.compact()
        assert db.stats()["compaction_error"] is None
        assert dict(db.scan()) == model


def test_corrupt_block_is_reported_with_file_and_offset(memfs, small):
    with DB(DB_PATH, small, fs=memfs) as db:
        for i in range(200):
            db.put(b"k%04d" % i, b"v" * 30)
        db.flush()
    name = next(n for n in memfs.listdir(DB_PATH) if n.endswith(".sst"))
    memfs.flip_bit(f"{DB_PATH}/{name}", 10)
    with DB(DB_PATH, small, fs=memfs) as db:
        with pytest.raises(CorruptionError) as err:
            db.get(b"k0000")
        assert str(err.value) == f"{name}: offset 0: block checksum mismatch"
        with pytest.raises(CorruptionError):
            list(db.scan())
        with pytest.raises(CorruptionError):
            db.compact()
        # Blocks that are not damaged still serve reads.
        assert db.get(b"k0199") == b"v" * 30


def test_planted_bug_skip_crc_returns_wrong_data(memfs, small):
    small.planted_bug = "skip-crc"
    with DB(DB_PATH, small, fs=memfs) as db:
        db.put(b"key", b"AAAAAAAAAA")
        db.flush()
    name = next(n for n in memfs.listdir(DB_PATH) if n.endswith(".sst"))
    memfs.flip_bit(f"{DB_PATH}/{name}", 20, 1)  # inside the value
    with DB(DB_PATH, small, fs=memfs) as db:
        assert db.get(b"key") == b"AAACAAAAAA"  # silently wrong


# ----- concurrency -----------------------------------------------------------


@pytest.mark.parametrize("on_disk", [False, True])
def test_readers_stay_consistent_while_compaction_runs_on_another_thread(tmp_path, on_disk):
    options = Options(
        memtable_bytes=8000,
        target_file_bytes=6000,
        level1_bytes=20_000,
        block_size=512,
        background_compaction=True,
        sync_writes=False,
    )
    fs, path = (None, str(tmp_path / "db")) if on_disk else (MemFileSystem(), DB_PATH)
    db = DB(path, options, fs=fs)
    n = 200

    def write_generation(g):
        batch = WriteBatch()
        for i in range(n):
            batch.put(b"k%04d" % i, b"%d" % g + b"-" * 20)
        db.write(batch)

    write_generation(0)
    stop = threading.Event()
    problems = []
    scans = [0]

    def reader():
        try:
            while not stop.is_set():
                values = [v for _, v in db.scan()]
                # Each batch is atomic, so one scan must see one generation.
                if len(values) != n or len(set(values)) != 1:
                    problems.append(f"scan saw {len(values)} keys, {len(set(values))} generations")
                with db.snapshot() as snap:
                    first = db.get(b"k0000", snapshot=snap)
                    last = db.get(b"k%04d" % (n - 1), snapshot=snap)
                    if first != last:
                        problems.append("snapshot saw two generations")
                scans[0] += 1
        except Exception as e:  # noqa: BLE001 - report anything from the thread
            problems.append(repr(e))

    threads = [threading.Thread(target=reader) for _ in range(2)]
    for t in threads:
        t.start()
    generations = 80 if on_disk else 200
    for g in range(1, generations):
        write_generation(g)
    stop.set()
    for t in threads:
        t.join()
    stats = db.stats()
    db.close()
    assert problems == []
    assert scans[0] > 0 and stats["counters"]["compactions"] > 5
    assert stats["compaction_error"] is None
