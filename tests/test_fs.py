import os

import pytest

from lsmdb.errors import DatabaseLockedError
from lsmdb.fs import MemFileSystem, OsFileSystem, SimulatedCrash


def mem():
    fs = MemFileSystem(seed=7)
    fs.makedirs("/d")
    return fs


def test_synced_bytes_survive_unsynced_bytes_do_not():
    fs = mem()
    f = fs.create("/d/a")
    f.write(b"durable")
    f.sync()
    fs.sync_dir("/d")
    f.write(b" and not")
    fs.crash(lose_all_unsynced=True)
    assert fs.read_bytes("/d/a") == b"durable"


def test_a_new_file_vanishes_unless_the_directory_was_synced():
    fs = mem()
    f = fs.create("/d/a")
    f.write(b"x")
    f.sync()  # the bytes are safe, the *name* is not
    fs.crash(lose_all_unsynced=True)
    assert not fs.exists("/d/a")


def test_delete_and_rename_can_be_undone_by_a_crash():
    fs = mem()
    for name in ("a", "b"):
        f = fs.create(f"/d/{name}")
        f.write(name.encode())
        f.sync()
        f.close()
    fs.sync_dir("/d")
    fs.remove("/d/a")
    fs.replace("/d/b", "/d/c")
    fs.crash(lose_all_unsynced=True)
    assert fs.listdir("/d") == ["a", "b"]
    fs.remove("/d/a")
    fs.sync_dir("/d")
    fs.crash(lose_all_unsynced=True)
    assert fs.listdir("/d") == ["b"]


def test_random_crash_keeps_a_prefix_of_unsynced_bytes():
    for seed in range(40):
        fs = MemFileSystem(seed, garbage=False)
        fs.makedirs("/d")
        f = fs.create("/d/a")
        f.write(b"SYNCED")
        f.sync()
        fs.sync_dir("/d")
        f.write(b"0123456789")
        fs.crash()
        data = fs.read_bytes("/d/a")
        assert data.startswith(b"SYNCED") and b"SYNCED0123456789".startswith(data)


def test_crash_after_counts_operations_and_then_everything_fails():
    fs = mem()
    f = fs.create("/d/a")
    fs.crash_after(2)
    f.write(b"one")
    with pytest.raises(SimulatedCrash):
        f.write(b"two")
    with pytest.raises(SimulatedCrash):
        fs.listdir("/d")
    with pytest.raises(SimulatedCrash):
        f.sync()
    fs.crash()
    with pytest.raises(SimulatedCrash):
        f.write(b"stale handle from before the reboot")
    assert fs.crashes == 1


def test_same_seed_same_outcome():
    def run(seed):
        fs = MemFileSystem(seed)
        fs.makedirs("/d")
        out = []
        for i in range(30):
            f = fs.create(f"/d/{i}")
            f.write(b"a" * 50)
            if i % 3 == 0:
                f.sync()
            if i % 5 == 0:
                fs.sync_dir("/d")
            f.write(b"b" * 50)
        fs.crash()
        for name in fs.listdir("/d"):
            out.append((name, fs.read_bytes(f"/d/{name}")))
        return out

    assert run(5) == run(5)
    assert run(5) != run(6)


def test_open_files_cannot_be_deleted_or_replaced_like_on_windows():
    fs = mem()
    f = fs.create("/d/a")
    with pytest.raises(PermissionError):
        fs.remove("/d/a")
    g = fs.create("/d/b")
    g.close()
    with pytest.raises(PermissionError):
        fs.replace("/d/b", "/d/a")
    f.close()
    fs.replace("/d/b", "/d/a")
    fs.remove("/d/a")


def test_missing_things_raise_file_not_found():
    fs = mem()
    for call in (
        lambda: fs.read_bytes("/d/nope"),
        lambda: fs.open_random("/d/nope"),
        lambda: fs.remove("/d/nope"),
        lambda: fs.listdir("/nope"),
        lambda: fs.create("/nope/a"),
    ):
        with pytest.raises(FileNotFoundError):
            call()


def test_mem_lock_is_exclusive_and_released_by_a_crash():
    fs = mem()
    handle = fs.lock("/d/LOCK")
    with pytest.raises(DatabaseLockedError):
        fs.lock("/d/LOCK")
    fs.unlock(handle)
    fs.lock("/d/LOCK")
    fs.crash()
    fs.lock("/d/LOCK")


def test_os_filesystem_roundtrip(tmp_path):
    fs = OsFileSystem()
    d = str(tmp_path / "dir with spaces" / "ünïcode")
    fs.makedirs(d)
    path = fs.join(d, "a.bin")
    f = fs.create(path)
    f.write(b"hello ")
    f.sync()
    f.close()
    f = fs.append(path)
    f.write(b"world\r\n")
    f.sync()
    f.close()
    fs.sync_dir(d)
    assert fs.read_bytes(path) == b"hello world\r\n"
    assert fs.file_size(path) == 13
    r = fs.open_random(path)
    assert r.read_at(6, 5) == b"world" and r.size() == 13
    assert r.read_at(100, 5) == b""
    r.close()
    fs.truncate(path, 5)
    fs.replace(path, fs.join(d, "b.bin"))
    assert fs.listdir(d) == ["b.bin"]
    assert fs.read_bytes(fs.join(d, "b.bin")) == b"hello"
    fs.remove(fs.join(d, "b.bin"))
    assert not fs.exists(path) and fs.isdir(d)


def test_os_lock_is_exclusive(tmp_path):
    fs = OsFileSystem()
    path = os.path.join(str(tmp_path), "LOCK")
    handle = fs.lock(path)
    with pytest.raises(DatabaseLockedError):
        fs.lock(path)
    fs.unlock(handle)
    fs.unlock(fs.lock(path))


def test_full_fsync_flag_is_accepted_everywhere(tmp_path):
    fs = OsFileSystem(full_fsync=True)
    f = fs.create(os.path.join(str(tmp_path), "a"))
    f.write(b"x")
    f.sync()
    f.close()
