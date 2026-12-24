"""The harnesses themselves: they pass on the real engine and fail on every planted bug."""

import pytest

from lsmdb import crashtest, difftest
from lsmdb.db import PLANTED_BUGS
from lsmdb.fs import OsFileSystem


def test_crash_harness_finds_no_violation_in_the_real_engine():
    summary = crashtest.run_many(range(300))
    assert summary["violations"] == 0, summary["first_violations"]
    assert summary["scenarios_by_kind"]["crash"] > 200
    assert summary["scenarios_by_kind"]["bitrot"] > 20
    assert summary["power_cuts"] > 600
    assert summary["power_cuts_during_recovery"] > 20
    assert summary["acknowledged_writes"] > 10_000


@pytest.mark.parametrize("bug", PLANTED_BUGS)
def test_crash_harness_catches_every_planted_bug(bug):
    summary = crashtest.run_many(range(120), bug=bug)
    assert summary["violations"] >= 5, f"{bug} was caught by only {summary['violations']} seeds"


@pytest.mark.parametrize(
    ("bug", "words"),
    [
        ("skip-wal-fsync", "acknowledged write lost"),
        ("skip-sst-fsync", "MANIFEST recorded"),
        ("skip-crc", "phantom value"),
        ("skip-crc", "verify did not notice"),
        ("skip-crc", "not a prefix"),
        ("drop-tombstones", "deleted key came back"),
    ],
)
def test_violations_are_described_in_plain_words(bug, words):
    for seed in range(400):
        violation = crashtest.run_scenario(seed, bug=bug).violation
        if violation and words in violation:
            return
    pytest.fail(f"no seed below 400 produced a violation mentioning {words!r}")


def test_scenarios_are_deterministic():
    for seed in (0, 3, 11, 17):
        for bug in (None, "skip-wal-fsync"):
            a = crashtest.run_scenario(seed, bug=bug)
            b = crashtest.run_scenario(seed, bug=bug)
            assert a.events == b.events and a.to_json() == b.to_json()


def test_a_scenario_log_reads_like_a_story():
    result = crashtest.run_scenario(1)
    text = "\n".join(result.events)
    assert result.ok and result.kind == "crash"
    assert "power cut armed" in text and "recovered:" in text


def test_parallel_run_gives_the_same_answer_as_serial():
    serial = crashtest.run_many(range(40))
    parallel = crashtest.run_many(range(40), workers=2)
    serial.pop("seconds")
    parallel.pop("seconds")
    assert serial == parallel


def test_differential_test_against_dict_model():
    summary = difftest.run_many(range(10), ops=3000)
    assert summary["mismatches"] == 0, summary["first_mismatches"]
    assert summary["operations"] == 30_000 and summary["answers_compared"] > 7_000


def test_differential_test_one_long_sequence():
    result = difftest.run_difftest(seed=99, ops=20_000)
    assert result.ok, result.mismatch
    assert result.checks > 5_000


def test_differential_test_on_the_real_file_system(tmp_path):
    for seed in (1, 2):
        result = difftest.run_difftest(
            seed, 3000, fs=OsFileSystem(), path=str(tmp_path / f"db{seed}")
        )
        assert result.ok, result.mismatch


def test_differential_test_catches_the_tombstone_bug():
    summary = difftest.run_many(range(10), ops=4000, bug="drop-tombstones")
    assert summary["mismatches"] >= 5
