"""Deterministic crash and recovery tests (the seeded harness is in test_harness.py)."""

import random

import pytest

from lsmdb import DB, CorruptionError, Options, WriteBatch
from lsmdb.format import KIND_PUT
from lsmdb.fs import MemFileSystem, SimulatedCrash
from lsmdb.wal import encode_batch, scan_wal

from .conftest import DB_PATH


def options(**kw):
    base = dict(
        memtable_bytes=600,
        block_size=128,
        target_file_bytes=500,
        level1_bytes=1200,
        l0_compaction_trigger=2,
        level_multiplier=2,
        num_levels=4,
    )
    base.update(kw)
    return Options(**base)


def workload(n=140, seed=4):
    """A fixed list of batches (each a list of (key, value-or-None))."""
    rng = random.Random(seed)
    batches = []
    for i in range(n):
        size = 1 if rng.random() < 0.8 else rng.randint(2, 4)
        batch = []
        for _ in range(size):
            key = b"k%02d" % rng.randrange(25)
            batch.append(
                (key, None if rng.random() < 0.3 else b"v%d" % i + b"." * rng.randrange(30))
            )
        batches.append(batch)
    return batches


def apply_batch(db, batch):
    wb = WriteBatch()
    for key, value in batch:
        if value is None:
            wb.delete(key)
        else:
            wb.put(key, value)
    db.write(wb)


def states_after_each(batches):
    state, states = {}, [{}]
    for batch in batches:
        for key, value in batch:
            if value is None:
                state.pop(key, None)
            else:
                state[key] = value
        states.append(dict(state))
    return states


def run_until_crash(fs, opts, batches):
    """Returns how many batches were acknowledged before the power went."""
    acked = 0
    try:
        db = DB(DB_PATH, opts, fs=fs)
        for batch in batches:
            apply_batch(db, batch)
            acked += 1
        db.close()
    except SimulatedCrash:
        pass
    return acked


def test_power_cut_at_every_single_file_operation():
    """Exhaustive: kill the engine at operation 1, 2, 3, ... of a fixed workload.

    After each kill the database must reopen and equal the model after
    exactly `acked` or `acked + 1` batches (the one in flight may or may not
    have made it). Every batch is fsync-ed, so nothing acknowledged may go.
    """
    batches = workload()
    states = states_after_each(batches)
    opts = options()
    dry = MemFileSystem(0)
    assert run_until_crash(dry, opts, batches) == len(batches)
    total_ops = dry.ops
    assert total_ops > 500  # the workload really does flush and compact
    for crash_at in range(1, total_ops + 1):
        fs = MemFileSystem(seed=crash_at)
        fs.crash_after(crash_at)
        acked = run_until_crash(fs, opts, batches)
        fs.crash(lose_all_unsynced=crash_at % 2 == 0)
        with DB(DB_PATH, opts, fs=fs) as db:
            actual = dict(db.scan())
        assert actual in (states[acked], states[min(acked + 1, len(batches))]), (
            f"crash at file operation {crash_at}: {acked} batches were acknowledged"
        )


def test_power_cut_during_recovery_itself():
    batches = workload(60)
    states = states_after_each(batches)
    opts = options()
    for seed in range(40):
        fs = MemFileSystem(seed)
        fs.crash_after(150 + seed * 7)
        acked = run_until_crash(fs, opts, batches)
        fs.crash()
        for second_cut in (1, 2, 3, 5, 8):
            fs.crash_after(second_cut)
            try:
                DB(DB_PATH, opts, fs=fs).close()
            except SimulatedCrash:
                pass
            fs.crash()
        with DB(DB_PATH, opts, fs=fs) as db:
            assert dict(db.scan()) in (states[acked], states[min(acked + 1, len(batches))])


def log_path(fs):
    logs = [n for n in fs.listdir(DB_PATH) if n.endswith(".log")]
    assert len(logs) == 1
    return f"{DB_PATH}/{logs[0]}"


def db_with_three_logged_writes(fs):
    db = DB(DB_PATH, fs=fs)
    for i in range(3):
        db.put(b"k%d" % i, b"value-%d" % i)
    db.close()
    return fs.read_bytes(log_path(fs))


def test_torn_final_record_is_dropped_at_every_cut_point(memfs):
    data = db_with_three_logged_writes(memfs)
    third = scan_wal(data[:-1]).good_bytes  # where the last record starts
    path = log_path(memfs)
    for cut in range(third + 1, len(data)):
        memfs.overwrite(path, data[:cut])
        with DB(DB_PATH, fs=memfs) as db:
            assert dict(db.scan()) == {b"k0": b"value-0", b"k1": b"value-1"}
            assert db.recovery["wal_bytes_dropped"] == cut - third
            # The log was cut back, so new writes land after good records.
            db.put(b"after", b"crash")
        with DB(DB_PATH, fs=memfs) as db:
            assert db.get(b"after") == b"crash" and db.get(b"k2") is None
            assert db.recovery["wal_problem"] is None
            db.delete(b"after")


def test_torn_tail_is_tolerated_even_in_strict_mode(memfs):
    data = db_with_three_logged_writes(memfs)
    memfs.overwrite(log_path(memfs), data[:-3])
    with DB(DB_PATH, Options(wal_recovery="strict"), fs=memfs) as db:
        assert sorted(dict(db.scan())) == [b"k0", b"k1"]


def damage_second_record(fs):
    data = db_with_three_logged_writes(fs)
    second = len(encode_batch(1, [(KIND_PUT, b"k0", b"value-0")])) + 8
    fs.flip_bit(log_path(fs), second + 12)
    return second, len(data)


def test_damage_in_the_middle_of_the_log_default_mode_keeps_the_prefix_and_says_so(memfs):
    second, total = damage_second_record(memfs)
    with DB(DB_PATH, fs=memfs) as db:
        # k2 is intact on disk, but replaying it over a hole would be wrong.
        assert dict(db.scan()) == {b"k0": b"value-0"}
        assert db.recovery["wal_bytes_dropped"] == total - second
        assert "record checksum mismatch" in db.recovery["wal_problem"]
        assert f"offset {second}" in db.recovery["wal_problem"]


def test_damage_in_the_middle_of_the_log_strict_mode_refuses_to_open(memfs):
    second, _ = damage_second_record(memfs)
    with pytest.raises(CorruptionError) as err:
        DB(DB_PATH, Options(wal_recovery="strict"), fs=memfs)
    assert f"offset {second}: record checksum mismatch" in str(err.value)
    assert "cannot be replayed" in str(err.value)
    # A failed open must release the lock.
    DB(DB_PATH, fs=memfs).close()


def filled(fs, n=400):
    opts = options()
    with DB(DB_PATH, opts, fs=fs) as db:
        for i in range(n):
            db.put(b"k%04d" % i, b"v" * 20)
        db.flush()
    return opts


def test_missing_table_is_reported_by_name(memfs):
    opts = filled(memfs)
    victim = next(n for n in memfs.listdir(DB_PATH) if n.endswith(".sst"))
    memfs.remove(f"{DB_PATH}/{victim}")
    with pytest.raises(CorruptionError) as err:
        DB(DB_PATH, opts, fs=memfs)
    assert str(err.value) == f"{victim}: listed in the MANIFEST but the file is missing"


def test_truncated_table_is_reported_by_name(memfs):
    opts = filled(memfs)
    victim = next(n for n in memfs.listdir(DB_PATH) if n.endswith(".sst"))
    path = f"{DB_PATH}/{victim}"
    memfs.overwrite(path, memfs.read_bytes(path)[:-7])
    with pytest.raises(
        CorruptionError, match=f"{victim}: file is .* bytes but the MANIFEST recorded"
    ):
        DB(DB_PATH, opts, fs=memfs)


def test_corrupt_manifest_is_reported(memfs):
    opts = filled(memfs)
    memfs.flip_bit(f"{DB_PATH}/MANIFEST", 60)
    with pytest.raises(CorruptionError, match="^MANIFEST: checksum mismatch$"):
        DB(DB_PATH, opts, fs=memfs)


def test_missing_manifest_with_data_files_is_not_treated_as_a_new_database(memfs):
    opts = filled(memfs)
    memfs.remove(f"{DB_PATH}/MANIFEST")
    with pytest.raises(CorruptionError, match="MANIFEST is missing but table or log files exist"):
        DB(DB_PATH, opts, fs=memfs)


def test_leftover_files_from_a_crash_are_cleaned_up(memfs):
    opts = filled(memfs)
    memfs.overwrite(f"{DB_PATH}/000900.sst", b"half-written compaction output")
    memfs.overwrite(f"{DB_PATH}/MANIFEST.tmp", b"half-written manifest")
    memfs.overwrite(f"{DB_PATH}/000000.log", b"")  # older than the MANIFEST's log number
    memfs.overwrite(f"{DB_PATH}/notes.txt", b"not ours; must be left alone")
    with DB(DB_PATH, opts, fs=memfs) as db:
        assert db.recovery["orphan_files_removed"] == 3
        assert sum(1 for _ in db.scan()) == 400
        names = memfs.listdir(DB_PATH)
        assert "000900.sst" not in names and "MANIFEST.tmp" not in names and "notes.txt" in names
        # File numbers never collide with the leftover we just removed.
        db.put(b"x", b"y")
        db.flush()
        assert max(int(n[:6]) for n in memfs.listdir(DB_PATH) if n.endswith(".sst")) > 900


def test_planted_bug_skip_wal_fsync_loses_an_acknowledged_write():
    def survivors(bug):
        fs = MemFileSystem()
        db = DB(DB_PATH, Options(planted_bug=bug), fs=fs)
        db.put(b"paid", b"yes", sync=True)  # acknowledged as durable
        fs.crash(lose_all_unsynced=True)
        with DB(DB_PATH, Options(planted_bug=bug), fs=fs) as again:
            return again.get(b"paid")

    assert survivors(None) == b"yes"
    assert survivors("skip-wal-fsync") is None


def test_planted_bug_skip_sst_fsync_breaks_the_database():
    def reopen(bug):
        fs = MemFileSystem()
        opts = options(planted_bug=bug)
        db = DB(DB_PATH, opts, fs=fs)
        for i in range(100):
            db.put(b"k%03d" % i, b"v" * 20)
        fs.crash(lose_all_unsynced=True)
        with DB(DB_PATH, opts, fs=fs) as again:
            return sum(1 for _ in again.scan())

    assert reopen(None) == 100
    with pytest.raises(CorruptionError, match="MANIFEST recorded"):
        reopen("skip-sst-fsync")


def test_unsynced_writes_may_be_lost_but_only_as_a_suffix():
    for seed in range(60):
        fs = MemFileSystem(seed)
        db = DB(DB_PATH, Options(sync_writes=False), fs=fs)
        for i in range(50):
            db.put(b"k%02d" % i, b"v", sync=(i == 19))
        fs.crash()
        with DB(DB_PATH, fs=fs) as again:
            keys = [k for k, _ in again.scan()]
        assert keys == [b"k%02d" % i for i in range(len(keys))]  # a prefix, no holes
        assert len(keys) >= 20  # everything up to the synced write


_CHILD = """
import sys
from lsmdb import DB, Options
db = DB(sys.argv[1], Options(memtable_bytes=20_000, target_file_bytes=10_000, level1_bytes=40_000))
start = int(sys.argv[2])
i = start
while True:
    db.put(b"key%08d" % i, b"value-%d-" % i + b"x" * 200)   # fsync, then acknowledged
    print(i, flush=True)
    i += 1
"""


def test_killing_a_real_process_loses_no_acknowledged_write(tmp_path):
    """Not simulated: a real child process on the real disk, killed without warning.

    The child prints a number only after ``put`` returned, so every number
    the parent managed to read is an acknowledged write.
    """
    import subprocess
    import sys

    path = str(tmp_path / "db")
    acked = 0
    for wanted in (40, 150, 25, 300):
        child = subprocess.Popen(
            [sys.executable, "-c", _CHILD, path, str(acked)], stdout=subprocess.PIPE, text=True
        )
        try:
            for _ in range(wanted):
                line = child.stdout.readline()
                assert line, "the writer process died on its own"
                acked = int(line) + 1
        finally:
            child.kill()  # SIGKILL on POSIX, TerminateProcess on Windows
            child.wait()
            child.stdout.close()
        with DB(path) as db:
            keys = [k for k, _ in db.scan()]
            # A contiguous run from 0 with every acknowledged write in it; the
            # child may have got a few further than the parent had read.
            assert keys == [b"key%08d" % i for i in range(len(keys))]
            assert len(keys) >= acked
            assert db.get(b"key%08d" % (acked - 1)) == b"value-%d-" % (acked - 1) + b"x" * 200
            acked = len(keys)
