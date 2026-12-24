import pytest

from lsmdb import DB, DatabaseLockedError, LsmError, verify_db
from lsmdb.fs import MemFileSystem

from .conftest import DB_PATH


def make(memfs, small, n=600):
    with DB(DB_PATH, small, fs=memfs) as db:
        for i in range(n):
            db.put(b"k%05d" % (i * 7919 % 1000), b"v%d" % i)
        for i in range(0, 200, 3):
            db.delete(b"k%05d" % i)
        db.put(b"still-in-the-log", b"1")


def tables(memfs):
    return [n for n in memfs.listdir(DB_PATH) if n.endswith(".sst")]


def test_clean_database_verifies(memfs, small):
    make(memfs, small)
    before = {n: memfs.read_bytes(f"{DB_PATH}/{n}") for n in memfs.listdir(DB_PATH)}
    report = verify_db(DB_PATH, fs=memfs)
    assert report.ok and report.problems == []
    assert report.tables == len(tables(memfs)) > 2
    assert report.blocks > report.tables and report.entries > 300
    assert report.wal_files == 1 and report.wal_records >= 1
    assert report.to_json()["ok"] is True
    after = {n: memfs.read_bytes(f"{DB_PATH}/{n}") for n in memfs.listdir(DB_PATH)}
    assert before == after  # verify never writes


def test_every_table_byte_is_covered(memfs, small):
    make(memfs, small, n=150)
    name = tables(memfs)[0]
    path = f"{DB_PATH}/{name}"
    for offset in range(memfs.file_size(path)):
        memfs.flip_bit(path, offset, 3)
        report = verify_db(DB_PATH, fs=memfs)
        assert not report.ok, f"flip at byte {offset} went unnoticed"
        assert all(p.startswith(name) for p in report.problems)
        memfs.flip_bit(path, offset, 3)
    assert verify_db(DB_PATH, fs=memfs).ok


def test_damage_in_several_files_is_all_reported(memfs, small):
    make(memfs, small)
    names = tables(memfs)[:3]
    for name in names:
        memfs.flip_bit(f"{DB_PATH}/{name}", 3)
    report = verify_db(DB_PATH, fs=memfs)
    assert len(report.problems) == 3
    assert sorted(p.split(":")[0] for p in report.problems) == sorted(names)


def test_missing_and_resized_tables(memfs, small):
    make(memfs, small)
    a, b = tables(memfs)[:2]
    memfs.remove(f"{DB_PATH}/{a}")
    memfs.overwrite(f"{DB_PATH}/{b}", memfs.read_bytes(f"{DB_PATH}/{b}") + b"junk")
    problems = verify_db(DB_PATH, fs=memfs).problems
    assert f"{a}: listed in the MANIFEST but missing" in problems
    assert any(p.startswith(f"{b}: is ") for p in problems)


def test_log_damage_torn_tail_is_a_note_middle_is_a_problem(memfs, small):
    with DB(DB_PATH, fs=memfs) as db:
        for i in range(5):
            db.put(b"k%d" % i, b"value")
    log = f"{DB_PATH}/" + next(n for n in memfs.listdir(DB_PATH) if n.endswith(".log"))
    data = memfs.read_bytes(log)
    memfs.overwrite(log, data[:-2])
    report = verify_db(DB_PATH, fs=memfs)
    assert report.ok and "torn final record" in report.notes[0]
    memfs.overwrite(log, data)
    memfs.flip_bit(log, 30)
    report = verify_db(DB_PATH, fs=memfs)
    assert not report.ok and "record checksum mismatch" in report.problems[0]


def test_corrupt_manifest_and_leftovers(memfs, small):
    make(memfs, small)
    memfs.overwrite(f"{DB_PATH}/000999.sst", b"leftover")
    report = verify_db(DB_PATH, fs=memfs)
    assert report.ok and any("000999.sst" in n for n in report.notes)
    memfs.flip_bit(f"{DB_PATH}/MANIFEST", 40)
    report = verify_db(DB_PATH, fs=memfs)
    assert report.problems == ["MANIFEST: checksum mismatch"]


def test_verify_refuses_an_open_database_and_a_missing_one(memfs, small, tmp_path):
    with DB(DB_PATH, small, fs=memfs):
        with pytest.raises(DatabaseLockedError):
            verify_db(DB_PATH, fs=memfs)
    with pytest.raises(LsmError, match="no database"):
        verify_db("/nowhere", fs=MemFileSystem())
    (tmp_path / "empty").mkdir()
    with pytest.raises(LsmError, match="no MANIFEST"):
        verify_db(str(tmp_path / "empty"))


def test_verify_on_real_disk(tmp_path, small):
    path = str(tmp_path / "db")
    with DB(path, small) as db:
        for i in range(500):
            db.put(b"k%05d" % i, b"v" * 30)
    assert verify_db(path).ok
    victim = sorted(p for p in (tmp_path / "db").iterdir() if p.suffix == ".sst")[0]
    raw = bytearray(victim.read_bytes())
    raw[len(raw) // 2] ^= 0x40
    victim.write_bytes(bytes(raw))
    report = verify_db(path)
    assert not report.ok and report.problems[0].startswith(victim.name)
