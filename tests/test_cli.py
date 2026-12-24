import io
import json
import os
import subprocess
import sys

import pytest

import lsmdb
from lsmdb import DB, Options, cli
from lsmdb.cli import main


@pytest.fixture
def db_dir(tmp_path):
    return str(tmp_path / "data dir")


def run(capsys, *argv):
    code = main(list(argv))
    out = capsys.readouterr()
    return code, out.out, out.err


def test_put_get_delete_roundtrip(capsys, db_dir):
    assert run(capsys, "put", db_dir, "name", "Ada") == (0, "", "")
    assert run(capsys, "get", db_dir, "name") == (0, "Ada\n", "")
    assert run(capsys, "delete", db_dir, "name")[0] == 0
    code, out, err = run(capsys, "get", db_dir, "name")
    assert (code, out) == (1, "") and err == "lsmdb: key not found\n"


def test_unicode_and_emoji(capsys, db_dir):
    assert run(capsys, "put", db_dir, "ключ 🔑", "значение 🌍")[0] == 0
    assert run(capsys, "get", db_dir, "ключ 🔑")[1] == "значение 🌍\n"
    code, out, _ = run(capsys, "scan", db_dir, "--json")
    assert json.loads(out) == {"key": "ключ 🔑", "value": "значение 🌍"}


def test_hex_mode_for_binary_data(capsys, db_dir):
    assert run(capsys, "put", db_dir, "00ff", "fffe41", "--hex")[0] == 0
    assert run(capsys, "get", db_dir, "00ff", "--hex")[1] == "fffe41\n"
    # Without --hex, bytes that are not UTF-8 are shown escaped, not crashed on.
    assert run(capsys, "scan", db_dir)[1] == "\x00\\xff\t\\xff\\xfeA\n"
    code, _, err = run(capsys, "put", db_dir, "zz", "00", "--hex")
    assert code == 2 and err == "lsmdb: error: key is not valid hex: 'zz'\n"


def test_value_from_stdin_keeps_crlf_bytes(capsys, db_dir, monkeypatch):
    raw = b"line one\r\nline two\r\n\x00binary"
    monkeypatch.setattr(sys, "stdin", type("Stdin", (), {"buffer": io.BytesIO(raw)})())
    assert run(capsys, "put", db_dir, "doc", "-")[0] == 0
    with DB(db_dir) as db:
        assert db.get(b"doc") == raw


def test_scan_options(capsys, db_dir):
    with DB(db_dir, Options(sync_writes=False)) as db:
        for i in range(30):
            db.put(b"user:%02d" % i, b"u%d" % i)
        db.put(b"zebra", b"z")
    code, out, err = run(capsys, "scan", db_dir, "--prefix", "user:", "--limit", "3")
    assert (code, out, err) == (0, "user:00\tu0\nuser:01\tu1\nuser:02\tu2\n", "3 keys\n")
    assert (
        run(capsys, "scan", db_dir, "--start", "user:28", "--keys-only")[1]
        == "user:28\nuser:29\nzebra\n"
    )
    assert run(capsys, "scan", db_dir, "--start", "user:10", "--end", "user:12", "--keys-only")[
        1
    ] == ("user:10\nuser:11\n")
    assert run(capsys, "scan", db_dir, "--start", "zzz") == (0, "", "0 keys\n")
    assert run(capsys, "scan", db_dir, "--limit", "0")[1] == ""
    rows = [
        json.loads(line)
        for line in run(capsys, "scan", db_dir, "--json", "--keys-only")[1].splitlines()
    ]
    assert len(rows) == 31 and rows[0] == {"key": "user:00"}
    code, _, err = run(capsys, "scan", db_dir, "--prefix", "a", "--start", "b")
    assert code == 2 and "either --prefix or --start/--end" in err


def test_stats_compact_verify(capsys, db_dir):
    with DB(db_dir, Options(sync_writes=False, memtable_bytes=5000)) as db:
        for i in range(2000):
            db.put(b"k%05d" % i, b"v" * 20)
        for i in range(1000):
            db.delete(b"k%05d" % i)
    code, out, _ = run(capsys, "stats", db_dir, "--json")
    stats = json.loads(out)
    assert code == 0 and stats["counters"]["puts"] == 2000 and stats["counters"]["deletes"] == 1000
    code, out, _ = run(capsys, "stats", db_dir)
    assert code == 0 and "write amplification:" in out and "2,000 puts, 1,000 deletes" in out
    code, out, _ = run(capsys, "compact", db_dir)
    assert code == 0 and out.startswith("compacted: ") and "-> 1 tables" in out
    code, out, _ = run(capsys, "verify", db_dir)
    assert code == 0 and out.endswith("OK: no corruption found\n") and "checked 1 tables" in out
    assert json.loads(run(capsys, "verify", db_dir, "--json")[1])["entries"] == 1000


def test_verify_reports_corruption_with_exit_code_1(capsys, db_dir):
    with DB(db_dir) as db:
        db.put(b"key", b"value")
        db.flush()
    table = next(n for n in os.listdir(db_dir) if n.endswith(".sst"))
    path = os.path.join(db_dir, table)
    raw = bytearray(open(path, "rb").read())
    raw[9] ^= 0x04
    with open(path, "wb") as f:
        f.write(raw)
    code, out, _ = run(capsys, "verify", db_dir)
    assert code == 1
    assert f"CORRUPT: {table}: offset 0: block checksum mismatch\n" in out
    assert out.endswith("FAILED: 1 problem(s)\n")
    assert json.loads(run(capsys, "verify", db_dir, "--json")[1])["ok"] is False
    # Reading the damaged key is an error (3), reported in one line, no traceback.
    code, out, err = run(capsys, "get", db_dir, "key")
    assert (code, out) == (3, "")
    assert err == f"lsmdb: error: {table}: offset 0: block checksum mismatch\n"


def test_commands_on_a_missing_database_do_not_create_one(capsys, tmp_path):
    missing = str(tmp_path / "nope")
    for argv in (
        ["get", missing, "k"],
        ["scan", missing],
        ["stats", missing],
        ["compact", missing],
        ["verify", missing],
        ["delete", missing, "k"],
    ):
        code, out, err = run(capsys, *argv)
        assert code == 3 and out == "" and err.startswith("lsmdb: error: no database at ")
        assert err.count("\n") == 1 and not os.path.exists(missing)


def test_database_path_is_a_file(capsys, tmp_path):
    f = tmp_path / "plain.txt"
    f.write_text("x", encoding="utf-8")
    code, _, err = run(capsys, "put", str(f), "k", "v")
    assert code == 3 and "not a directory" in err


def test_locked_database(capsys, db_dir):
    with DB(db_dir):
        code, _, err = run(capsys, "get", db_dir, "k")
    assert code == 3 and "already open" in err


@pytest.mark.skipif(sys.platform == "win32", reason="POSIX permission bits")
@pytest.mark.skipif(hasattr(os, "geteuid") and os.geteuid() == 0, reason="root ignores permissions")
def test_permission_error_is_one_plain_line(capsys, tmp_path):
    d = tmp_path / "ro"
    d.mkdir()
    d.chmod(0o500)
    try:
        code, out, err = run(capsys, "put", str(d), "k", "v")
    finally:
        d.chmod(0o700)
    assert code == 3 and out == ""
    assert err.startswith("lsmdb: error: Permission denied") and err.count("\n") == 1


@pytest.mark.parametrize(
    "argv",
    [
        [],
        ["frobnicate"],
        ["put", "dir"],
        ["scan", "dir", "--limit", "-1"],
        ["scan", "dir", "--limit", "ten"],
        ["bench", "--num", "0"],
        ["bench", "--num", "5"],
        ["bench", "--value-size", "0"],
        ["bench", "--reads", "-4"],
        ["crashtest", "--seeds", "0"],
        ["crashtest", "--workers", "0"],
        ["crashtest", "--workers", "9999"],
        ["crashtest", "--max-ops", "1"],
        ["crashtest", "--start-seed", "-1"],
        ["crashtest", "--bug", "no-such-bug"],
        ["difftest", "--ops", "0"],
    ],
)
def test_usage_errors_exit_2(capsys, argv):
    code, out, err = run(capsys, *argv)
    assert code == 2 and out == "" and "error:" in err


def test_version_and_help(capsys):
    assert run(capsys, "--version") == (0, f"lsmdb {lsmdb.__version__}\n", "")
    code, out, _ = run(capsys, "--help")
    assert code == 0 and "crashtest" in out and "Exit codes" in out
    assert "--bug" not in run(capsys, "crashtest", "--help")[1]  # the planted-bug flag is hidden


def test_ctrl_c_exits_130(capsys, db_dir, monkeypatch):
    def interrupted(args):
        raise KeyboardInterrupt

    monkeypatch.setattr(cli, "cmd_stats", interrupted)
    code, _, err = run(capsys, "stats", db_dir)
    assert code == 130 and err == "lsmdb: interrupted\n"


def test_crashtest_command(capsys, tmp_path):
    code, out, _ = run(capsys, "crashtest", "--seeds", "30")
    assert code == 0 and "violations: 0" in out and "scenarios: 30" in out
    code, out, _ = run(capsys, "crashtest", "--seeds", "30", "--bug", "skip-wal-fsync", "--json")
    summary = json.loads(out)
    assert code == 1 and summary["violations"] > 0 and summary["bug"] == "skip-wal-fsync"
    out_file = tmp_path / "summary.json"
    assert run(capsys, "crashtest", "--seeds", "5", "--json", "--out", str(out_file))[1] == ""
    assert json.loads(out_file.read_text(encoding="utf-8"))["scenarios"] == 5
    assert [p.name for p in tmp_path.iterdir()] == ["summary.json"]  # no temp file left


def test_crashtest_replay_prints_the_story(capsys):
    code, out, _ = run(capsys, "crashtest", "--replay", "1")
    assert code == 0 and "power cut armed" in out and out.endswith("OK: no violation\n")
    code, out, _ = run(capsys, "crashtest", "--replay", "1", "--bug", "skip-wal-fsync")
    assert code == 1 and "VIOLATION: acknowledged write lost" in out


def test_difftest_command(capsys):
    code, out, _ = run(capsys, "difftest", "--seeds", "2", "--ops", "1500")
    assert code == 0 and "mismatches: 0" in out
    code, out, _ = run(
        capsys, "difftest", "--seeds", "3", "--ops", "3000", "--bug", "drop-tombstones"
    )
    assert code == 1 and "seed" in out


def test_bench_command_small_run(capsys, tmp_path):
    out_file = tmp_path / "bench.json"
    code, out, err = run(
        capsys,
        "bench",
        str(tmp_path / "b"),
        "--num",
        "3000",
        "--sync-ops",
        "20",
        "--json",
        "--out",
        str(out_file),
    )
    assert code == 0 and out == "" and "running fillrandom" in err
    report = json.loads(out_file.read_text(encoding="utf-8"))
    assert set(report["workloads"]) >= {
        "fillseq",
        "fillrandom",
        "overwrite",
        "readrandom",
        "readmissing",
        "readseq",
        "fillsync",
    }
    assert report["workloads"]["readrandom"]["found"] == 3000
    assert report["workloads"]["readseq"]["ops"] == 3000
    assert all(row["false_negatives"] == 0 for row in report["bloom"])
    assert not (tmp_path / "b").exists()  # cleaned up unless --keep
    code, out, _ = run(capsys, "bench", "--num", "1000", "--sync-ops", "5", "--out", "-")
    assert code == 0 and "write amplification" in out and "Bloom filter stand-alone" in out


def test_bench_refuses_a_directory_with_files_in_it(capsys, tmp_path):
    (tmp_path / "precious.txt").write_text("do not delete", encoding="utf-8")
    code, _, err = run(capsys, "bench", str(tmp_path), "--num", "1000")
    assert code == 3 and "is not empty" in err
    assert (tmp_path / "precious.txt").read_text(encoding="utf-8") == "do not delete"


def test_python_dash_m_entry_point():
    result = subprocess.run(
        [sys.executable, "-m", "lsmdb", "--version"], capture_output=True, text=True, check=False
    )
    assert result.returncode == 0 and result.stdout.strip() == f"lsmdb {lsmdb.__version__}"
