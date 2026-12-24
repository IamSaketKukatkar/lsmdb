"""Benchmarks: throughput, Bloom filter accuracy and write amplification.

The workloads copy the classic ``db_bench`` ones from LevelDB so the numbers
mean the same thing: 16-byte keys, 100-byte values, ``fillseq``,
``fillrandom``, ``overwrite``, ``readrandom``, ``readmissing``, ``readseq``
and ``fillsync``. Everything is measured on the real file system.

Three things are reported beyond raw speed:

* **Bloom filter false-positive rate**, measured two ways. Stand-alone: build
  a filter over n keys, probe it with keys that are not in it, count how
  often it says "maybe". In the engine: during ``readmissing`` every table
  the filter lets through but that does not hold the key is one false
  positive. Both are printed next to the textbook formula.
* **Write amplification**: bytes the engine wrote to disk (log + flushed
  tables + tables rewritten by compaction) divided by the bytes of keys and
  values the user handed in. This is the price of keeping levels sorted.
* **Space amplification**: bytes of live table files divided by the bytes of
  the live keys and values.
"""

from __future__ import annotations

import os
import platform
import random
import sys
import time

from . import __version__
from .bloom import BloomFilter, optimal_k, theoretical_fpr
from .db import DB, Options
from .errors import LsmError

__all__ = ["bloom_experiment", "format_report", "run_bench"]

KEY_BYTES = 16
BENCH_SUBDIRS = ("fillseq", "fillrandom", "fillsync")


def _key(i: int) -> bytes:
    return b"%016d" % i


def _timed(n: int, fn) -> dict:
    started = time.perf_counter()
    cpu_started = time.process_time()
    fn()
    seconds = max(time.perf_counter() - started, 1e-9)
    cpu = time.process_time() - cpu_started
    return _row(n, seconds, cpu)


def _row(n: int, seconds: float, cpu: float) -> dict:
    return {
        "ops": n,
        "seconds": round(seconds, 3),
        "ops_per_second": round(n / seconds),
        "micros_per_op": round(seconds / max(1, n) * 1e6, 2),
        # CPU time this process actually got. On a busy machine wall-clock
        # time includes waiting for a core; this does not.
        "cpu_seconds": round(cpu, 3),
        "cpu_micros_per_op": round(cpu / max(1, n) * 1e6, 2),
    }


def bloom_experiment(n_keys: int, probes: int, bits_options=(6, 8, 10, 12, 16)) -> list[dict]:
    """Measure the stand-alone false-positive rate against the formula."""
    rows = []
    for bits in bits_options:
        bloom = BloomFilter.build((b"present-%d" % i for i in range(n_keys)), bits)
        false_negatives = sum(
            1
            for i in range(0, n_keys, max(1, n_keys // 2000))
            if not bloom.may_contain(b"present-%d" % i)
        )
        hits = sum(1 for i in range(probes) if bloom.may_contain(b"absent-%d" % i))
        rows.append(
            {
                "bits_per_key": bits,
                "k": optimal_k(bits),
                "keys": n_keys,
                "probes": probes,
                "false_positives": hits,
                "measured_fpr": hits / probes,
                "theoretical_fpr": theoretical_fpr(n_keys, bloom.num_bits, bloom.k),
                "false_negatives": false_negatives,
            }
        )
    return rows


def _tree(stats: dict) -> list[dict]:
    return [level for level in stats["levels"] if level["files"]]


def run_bench(
    directory: str,
    *,
    num: int = 200_000,
    value_size: int = 100,
    reads: int | None = None,
    sync_ops: int = 500,
    bloom_keys: int = 100_000,
    bloom_probes: int = 200_000,
    options: Options | None = None,
    progress=None,
) -> dict:
    """Run every workload under ``directory`` (which must be empty or absent)."""
    if os.path.isdir(directory) and os.listdir(directory):
        raise LsmError(f"{directory} is not empty; bench needs an empty or new directory")
    os.makedirs(directory, exist_ok=True)
    reads = reads or num
    base = options or Options()
    rng = random.Random(1234)
    # One pool of random bytes; values are slices of it, like db_bench does.
    pool = rng.randbytes(value_size + 65_536)

    def value() -> bytes:
        start = rng.randrange(65_536)
        return pool[start : start + value_size]

    def say(text: str) -> None:
        if progress is not None:
            progress(text)

    def opts(**kw) -> Options:
        fields = {**base.__dict__, **kw}
        return Options(**fields)

    report: dict = {
        "lsmdb_version": __version__,
        "date": time.strftime("%Y-%m-%d"),
        "machine": {
            "platform": platform.platform(),
            "processor": platform.processor() or platform.machine(),
            "cpus": os.cpu_count(),
            "python": sys.version.split()[0],
            "implementation": platform.python_implementation(),
            # Other work on the machine slows a single-threaded benchmark,
            # so record how busy it was (not available on Windows).
            "load_average_1m": round(os.getloadavg()[0], 2) if hasattr(os, "getloadavg") else None,
        },
        "config": {
            "entries": num,
            "key_bytes": KEY_BYTES,
            "value_bytes": value_size,
            "memtable_bytes": base.memtable_bytes,
            "block_size": base.block_size,
            "bloom_bits_per_key": base.bloom_bits_per_key,
            "target_file_bytes": base.target_file_bytes,
            "level1_bytes": base.level1_bytes,
            "level_multiplier": base.level_multiplier,
            "l0_compaction_trigger": base.l0_compaction_trigger,
            "fsync": "F_FULLFSYNC" if base.full_fsync and sys.platform == "darwin" else "fsync",
        },
        "workloads": {},
    }
    w = report["workloads"]
    user_bytes_per_entry = KEY_BYTES + value_size

    # --- fillseq: keys arrive in order -------------------------------
    say("fillseq")
    db = DB(os.path.join(directory, "fillseq"), opts(sync_writes=False))

    def fillseq() -> None:
        for i in range(num):
            db.put(_key(i), value())

    w["fillseq"] = _timed(num, fillseq)
    s = db.stats()
    w["fillseq"]["write_amplification"] = s["write_amplification"]
    w["fillseq"]["trivial_moves"] = s["counters"]["trivial_moves"]
    w["fillseq"]["levels"] = _tree(s)
    db.close()

    # --- fillrandom: keys arrive in random order ---------------------
    say("fillrandom")
    order = list(range(num))
    rng.shuffle(order)
    path = os.path.join(directory, "fillrandom")
    db = DB(path, opts(sync_writes=False))

    def fillrandom() -> None:
        for i in order:
            db.put(_key(i), value())

    w["fillrandom"] = _timed(num, fillrandom)
    s = db.stats()
    w["fillrandom"]["write_amplification"] = s["write_amplification"]
    w["fillrandom"]["counters"] = s["counters"]
    w["fillrandom"]["levels"] = _tree(s)

    # --- reads on the fillrandom database ----------------------------
    say("readrandom")
    targets = [_key(rng.randrange(num)) for _ in range(reads)]
    found = [0]

    def readrandom() -> None:
        get = db.get
        for k in targets:
            if get(k) is not None:
                found[0] += 1

    before = dict(db.stats()["reads"])
    w["readrandom"] = _timed(reads, readrandom)
    w["readrandom"]["found"] = found[0]
    after = db.stats()["reads"]
    w["readrandom"]["tables_read_per_get"] = round(
        (after["table_reads"] - before["table_reads"]) / reads, 3
    )

    say("readmissing")
    # Odd suffix: sorts between real keys, so only the Bloom filter (not the
    # key-range check) can rule a table out.
    missing = [_key(rng.randrange(num)) + b"x" for _ in range(reads)]
    before = dict(db.stats()["reads"])

    def readmissing() -> None:
        get = db.get
        for k in missing:
            get(k)

    w["readmissing"] = _timed(reads, readmissing)
    after = db.stats()["reads"]
    checks = after["bloom_checks"] - before["bloom_checks"]
    fps = after["bloom_false_positives"] - before["bloom_false_positives"]
    w["readmissing"]["bloom_checks"] = checks
    w["readmissing"]["bloom_false_positives"] = fps
    w["readmissing"]["measured_fpr"] = fps / checks if checks else None
    w["readmissing"]["tables_read_per_get"] = round(
        (after["table_reads"] - before["table_reads"]) / reads, 4
    )

    say("readseq")
    count = [0]

    def readseq() -> None:
        for _ in db.scan():
            count[0] += 1

    started = time.perf_counter()
    cpu_started = time.process_time()
    readseq()
    seconds = max(time.perf_counter() - started, 1e-9)
    w["readseq"] = _row(count[0], seconds, time.process_time() - cpu_started)

    # --- overwrite: same keys again, random order --------------------
    say("overwrite")
    rng.shuffle(order)

    def overwrite() -> None:
        for i in order:
            db.put(_key(i), value())

    w["overwrite"] = _timed(num, overwrite)
    s = db.stats()
    w["overwrite"]["levels"] = _tree(s)
    w["overwrite"]["counters_cumulative"] = s["counters"]
    w["overwrite"]["write_amplification_cumulative"] = s["write_amplification"]
    live_user_bytes = num * user_bytes_per_entry
    w["overwrite"]["space_amplification"] = round(s["total_table_bytes"] / live_user_bytes, 3)

    # --- recovery: close, reopen, replay whatever is still only in the log
    say("reopen")
    db.close()
    started = time.perf_counter()
    db = DB(path, opts(sync_writes=False))
    w["reopen"] = {
        "seconds": round(time.perf_counter() - started, 4),
        "wal_records_replayed": db.recovery["wal_records_replayed"],
    }

    say("compact")
    started = time.perf_counter()
    db.compact()
    s2 = db.stats()
    w["compact"] = {
        "seconds": round(time.perf_counter() - started, 3),
        "table_bytes_before": s["total_table_bytes"],
        "table_bytes_after": s2["total_table_bytes"],
        "space_amplification_after": round(s2["total_table_bytes"] / live_user_bytes, 3),
        "levels": _tree(s2),
    }
    db.close()

    # --- fillsync: every write waits for fsync -----------------------
    say("fillsync")
    db = DB(os.path.join(directory, "fillsync"), opts(sync_writes=True))

    def fillsync() -> None:
        for i in range(sync_ops):
            db.put(_key(i), value())

    w["fillsync"] = _timed(sync_ops, fillsync)
    db.close()

    say("bloom")
    report["bloom"] = bloom_experiment(bloom_keys, bloom_probes)
    return report


def format_report(report: dict) -> str:
    m, c, w = report["machine"], report["config"], report["workloads"]
    out = [
        f"lsmdb {report['lsmdb_version']} benchmark, {report['date']}",
        f"machine: {m['platform']}, {m['processor']}, {m['cpus']} CPUs, "
        f"{m['implementation']} {m['python']}"
        + (
            f", load average {m['load_average_1m']}" if m.get("load_average_1m") is not None else ""
        ),
        f"entries: {c['entries']:,}  key: {c['key_bytes']} B  value: {c['value_bytes']} B  "
        f"memtable: {c['memtable_bytes'] // 1024} KiB  durability call: {c['fsync']}",
        "",
        f"{'workload':<12} {'ops':>10} {'seconds':>9} {'ops/sec':>10} {'us/op':>8} "
        f"{'cpu us/op':>10}",
    ]
    for name in (
        "fillseq",
        "fillrandom",
        "overwrite",
        "fillsync",
        "readrandom",
        "readmissing",
        "readseq",
    ):
        r = w[name]
        out.append(
            f"{name:<12} {r['ops']:>10,} {r['seconds']:>9.3f} {r['ops_per_second']:>10,} "
            f"{r['micros_per_op']:>8.2f} {r['cpu_micros_per_op']:>10.2f}"
        )
    out.append("")
    out.append("write amplification (bytes written to disk / bytes of keys+values given)")
    out.append(
        f"  fillseq     {w['fillseq']['write_amplification']['total']:>6.2f}  "
        f"(tables only {w['fillseq']['write_amplification']['tables_only']:.2f}; "
        f"{w['fillseq']['trivial_moves']} tables moved down without rewriting)"
    )
    out.append(
        f"  fillrandom  {w['fillrandom']['write_amplification']['total']:>6.2f}  "
        f"(tables only {w['fillrandom']['write_amplification']['tables_only']:.2f})"
    )
    out.append(
        f"  fillrandom + overwrite  "
        f"{w['overwrite']['write_amplification_cumulative']['total']:.2f}  (tables only "
        f"{w['overwrite']['write_amplification_cumulative']['tables_only']:.2f})"
    )
    out.append(
        f"space amplification after overwrite: {w['overwrite']['space_amplification']:.2f}; "
        f"after full compaction: {w['compact']['space_amplification_after']:.2f} "
        f"(compaction took {w['compact']['seconds']:.1f} s)"
    )
    out.append("tree after overwrite: " + _levels_text(w["overwrite"]["levels"]))
    out.append(
        f"reopen (recovery): {w['reopen']['seconds'] * 1000:.1f} ms to replay "
        f"{w['reopen']['wal_records_replayed']:,} log records"
    )
    out.append("")
    rm = w["readmissing"]
    out.append(
        f"Bloom filter inside the engine (readmissing): {rm['bloom_false_positives']:,} false "
        f"positives in {rm['bloom_checks']:,} filter checks = "
        f"{_pct(rm['measured_fpr'])}; tables read per missing get: {rm['tables_read_per_get']}"
    )
    out.append(f"tables read per successful get: {w['readrandom']['tables_read_per_get']}")
    out.append("")
    out.append("Bloom filter stand-alone: measured vs (1 - e^(-kn/m))^k")
    out.append(
        f"  {'bits/key':>8} {'k':>3} {'measured':>10} {'theory':>10} {'false negatives':>16}"
    )
    for row in report["bloom"]:
        out.append(
            f"  {row['bits_per_key']:>8} {row['k']:>3} {_pct(row['measured_fpr']):>10} "
            f"{_pct(row['theoretical_fpr']):>10} {row['false_negatives']:>16}"
        )
    return "\n".join(out)


def _pct(x: float | None) -> str:
    return "n/a" if x is None else f"{x * 100:.3f}%"


def _levels_text(levels: list[dict]) -> str:
    return ", ".join(
        f"L{lv['level']}: {lv['files']} files {lv['bytes'] / 1e6:.1f} MB" for lv in levels
    )
