"""Command line for lsmdb.

Exit codes
    0    success
    1    the answer is "no": key not found, ``verify`` found damage, or a
         test harness found a violation
    2    usage error (bad flag or value)
    3    the command could not run: unreadable or corrupt database, the
         directory is locked by another process, or an I/O error
    130  interrupted with Ctrl-C
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import sys
import tempfile

from . import __version__
from .db import DB, PLANTED_BUGS, Options, prefix_end
from .errors import InvalidArgumentError, LsmError
from .verify import verify_db

EXIT_OK = 0
EXIT_NO = 1
EXIT_USAGE = 2
EXIT_ERROR = 3
EXIT_INTERRUPTED = 130


# ----- argument helpers ------------------------------------------------------


def _positive_int(text: str) -> int:
    try:
        n = int(text)
    except ValueError:
        raise argparse.ArgumentTypeError(f"{text!r} is not a whole number") from None
    if n < 1:
        raise argparse.ArgumentTypeError(f"must be at least 1, got {n}")
    return n


def _non_negative_int(text: str) -> int:
    try:
        n = int(text)
    except ValueError:
        raise argparse.ArgumentTypeError(f"{text!r} is not a whole number") from None
    if n < 0:
        raise argparse.ArgumentTypeError(f"cannot be negative, got {n}")
    return n


def _bounded(low: int, high: int):
    def parse(text: str) -> int:
        n = _positive_int(text)
        if not low <= n <= high:
            raise argparse.ArgumentTypeError(f"must be between {low} and {high}, got {n}")
        return n

    return parse


def _to_bytes(text: str, as_hex: bool, what: str) -> bytes:
    if not as_hex:
        return text.encode("utf-8")
    try:
        return bytes.fromhex(text)
    except ValueError:
        raise InvalidArgumentError(f"{what} is not valid hex: {text!r}") from None


def _to_text(data: bytes, as_hex: bool) -> str:
    return data.hex() if as_hex else data.decode("utf-8", "backslashreplace")


def _open(args: argparse.Namespace, *, create: bool) -> DB:
    return DB(args.dir, Options(create_if_missing=create))


def _emit(text: str, out: str | None) -> None:
    """Print, or write atomically to ``out`` (``-`` or None means stdout)."""
    if out is None or out == "-":
        print(text)
        return
    directory = os.path.dirname(os.path.abspath(out))
    fd, tmp = tempfile.mkstemp(dir=directory, prefix=".lsmdb-", suffix=".tmp")
    try:
        with os.fdopen(fd, "w", encoding="utf-8", newline="\n") as f:
            f.write(text + "\n")
        os.replace(tmp, out)
    except BaseException:
        if os.path.exists(tmp):
            os.remove(tmp)
        raise


# ----- commands --------------------------------------------------------------


def cmd_put(args: argparse.Namespace) -> int:
    key = _to_bytes(args.key, args.hex, "key")
    if args.value == "-":
        value = sys.stdin.buffer.read()
    else:
        value = _to_bytes(args.value, args.hex, "value")
    with _open(args, create=True) as db:
        db.put(key, value, sync=not args.no_sync)
    return EXIT_OK


def cmd_get(args: argparse.Namespace) -> int:
    key = _to_bytes(args.key, args.hex, "key")
    with _open(args, create=False) as db:
        value = db.get(key)
    if value is None:
        print("lsmdb: key not found", file=sys.stderr)
        return EXIT_NO
    print(_to_text(value, args.hex))
    return EXIT_OK


def cmd_delete(args: argparse.Namespace) -> int:
    key = _to_bytes(args.key, args.hex, "key")
    with _open(args, create=False) as db:
        db.delete(key, sync=not args.no_sync)
    return EXIT_OK


def cmd_scan(args: argparse.Namespace) -> int:
    start = None if args.start is None else _to_bytes(args.start, args.hex, "--start")
    end = None if args.end is None else _to_bytes(args.end, args.hex, "--end")
    if args.prefix is not None:
        if start is not None or end is not None:
            raise InvalidArgumentError("use either --prefix or --start/--end, not both")
        start = _to_bytes(args.prefix, args.hex, "--prefix")
        end = prefix_end(start)
    count = 0
    with _open(args, create=False) as db, db.scan(start, end, limit=args.limit) as it:
        for key, value in it:
            k = _to_text(key, args.hex)
            if args.json:
                row = (
                    {"key": k} if args.keys_only else {"key": k, "value": _to_text(value, args.hex)}
                )
                print(json.dumps(row, ensure_ascii=False))
            elif args.keys_only:
                print(k)
            else:
                print(f"{k}\t{_to_text(value, args.hex)}")
            count += 1
    print(f"{count} key{'' if count == 1 else 's'}", file=sys.stderr)
    return EXIT_OK


def cmd_compact(args: argparse.Namespace) -> int:
    with _open(args, create=False) as db:
        before = db.stats()
        db.compact()
        after = db.stats()
    print(
        f"compacted: {before['total_table_files']} tables, {before['total_table_bytes']:,} bytes "
        f"-> {after['total_table_files']} tables, {after['total_table_bytes']:,} bytes"
    )
    return EXIT_OK


def cmd_stats(args: argparse.Namespace) -> int:
    with _open(args, create=False) as db:
        s = db.stats()
    if args.json:
        print(json.dumps(s, indent=2))
        return EXIT_OK
    c = s["counters"]
    lines = [
        f"database: {s['path']}",
        f"last sequence number: {s['last_sequence']:,}",
        f"memtable: {s['memtable']['entries']:,} entries, {s['memtable']['bytes']:,} bytes",
        "",
        f"{'level':>5} {'tables':>7} {'bytes':>14} {'entries':>12}",
    ]
    for lv in s["levels"]:
        if lv["files"] or lv["level"] < 2:
            lines.append(
                f"{lv['level']:>5} {lv['files']:>7} {lv['bytes']:>14,} {lv['entries']:>12,}"
            )
    lines += [
        "",
        f"lifetime writes: {c['puts']:,} puts, {c['deletes']:,} deletes, "
        f"{c['user_bytes']:,} bytes of keys and values",
        f"written to disk: log {c['wal_bytes']:,}, flushes {c['flush_bytes']:,} "
        f"({c['flushes']:,}), compactions {c['compaction_bytes_written']:,} ({c['compactions']:,})",
    ]
    wa = s["write_amplification"]
    if wa["total"] is not None:
        lines.append(f"write amplification: {wa['total']} (tables only: {wa['tables_only']})")
    r = s["recovery"]
    lines.append(
        f"last open: replayed {r['wal_records_replayed']:,} log records, removed "
        f"{r['orphan_files_removed']} leftover files"
    )
    if r["wal_problem"]:
        lines.append(
            f"WARNING: the log was damaged; {r['wal_bytes_dropped']:,} bytes were not replayed "
            f"({r['wal_problem']})"
        )
    if s["compaction_error"]:
        lines.append(f"WARNING: automatic compaction stopped: {s['compaction_error']}")
    print("\n".join(lines))
    return EXIT_OK


def cmd_verify(args: argparse.Namespace) -> int:
    report = verify_db(args.dir)
    if args.json:
        print(json.dumps(report.to_json(), indent=2))
    else:
        print(
            f"checked {report.tables} tables ({report.blocks:,} blocks, "
            f"{report.entries:,} entries, {report.table_bytes:,} bytes) "
            f"and {report.wal_files} log files "
            f"({report.wal_records:,} records)"
        )
        for note in report.notes:
            print(f"note: {note}")
        for problem in report.problems:
            print(f"CORRUPT: {problem}")
        print(
            "OK: no corruption found" if report.ok else f"FAILED: {len(report.problems)} problem(s)"
        )
    return EXIT_OK if report.ok else EXIT_NO


def cmd_bench(args: argparse.Namespace) -> int:
    from .bench import BENCH_SUBDIRS, format_report, run_bench

    made_temp = args.dir is None
    if made_temp:
        directory = tempfile.mkdtemp(prefix="lsmdb-bench-")
        existed = False
    else:
        directory = args.dir
        existed = os.path.isdir(directory)
        # Check before the try/finally below: cleanup must never run on a
        # directory that held someone's files.
        if os.path.exists(directory) and (not existed or os.listdir(directory)):
            raise LsmError(f"{directory} is not empty; bench needs an empty or new directory")
    options = Options(full_fsync=args.full_fsync)
    try:
        report = run_bench(
            directory,
            num=args.num,
            value_size=args.value_size,
            reads=args.reads,
            sync_ops=args.sync_ops,
            options=options,
            progress=lambda name: print(f"running {name} ...", file=sys.stderr),
        )
    finally:
        if made_temp or not args.keep:
            for name in BENCH_SUBDIRS:  # only what bench itself created
                shutil.rmtree(os.path.join(directory, name), ignore_errors=True)
            if not existed:
                try:
                    os.rmdir(directory)
                except OSError:
                    pass
    _emit(json.dumps(report, indent=2) if args.json else format_report(report), args.out)
    return EXIT_OK


def cmd_crashtest(args: argparse.Namespace) -> int:
    from .crashtest import run_many, run_scenario

    if args.replay is not None:
        result = run_scenario(args.replay, bug=args.bug, max_ops=args.max_ops)
        print(f"seed {result.seed} ({result.kind} scenario)")
        for event in result.events:
            print(event)
        print("OK: no violation" if result.ok else "FAILED")
        return EXIT_OK if result.ok else EXIT_NO
    seeds = range(args.start_seed, args.start_seed + args.seeds)
    summary = run_many(seeds, bug=args.bug, max_ops=args.max_ops, workers=args.workers)
    if args.json:
        text = json.dumps(summary, indent=2)
    else:
        lines = [
            f"scenarios: {summary['scenarios']:,} (seeds {seeds.start}..{seeds.stop - 1}; "
            + ", ".join(f"{n:,} {kind}" for kind, n in summary["scenarios_by_kind"].items())
            + ")",
            f"simulated power cuts: {summary['power_cuts']:,} "
            f"({summary['power_cuts_mid_operation']:,} in the middle of a write, flush or "
            f"compaction, the rest right after a clean close; "
            f"{summary['power_cuts_during_recovery']:,} more during recovery itself)",
            f"recoveries checked against the model: {summary['recoveries_checked']:,}",
            f"acknowledged writes: {summary['acknowledged_writes']:,}",
            f"violations: {summary['violations']:,}",
        ]
        for v in summary["first_violations"]:
            lines.append(f"  seed {v['seed']} ({v['kind']}): {v['violation']}")
        lines.append(f"time: {summary['seconds']} s")
        text = "\n".join(lines)
    _emit(text, args.out)
    return EXIT_OK if summary["violations"] == 0 else EXIT_NO


def cmd_difftest(args: argparse.Namespace) -> int:
    from .difftest import run_many

    seeds = range(args.start_seed, args.start_seed + args.seeds)
    summary = run_many(seeds, ops=args.ops, bug=args.bug, workers=args.workers)
    if args.json:
        text = json.dumps(summary, indent=2)
    else:
        lines = [
            f"sequences: {summary['sequences']:,} (seeds {seeds.start}..{seeds.stop - 1}), "
            f"{summary['operations']:,} operations",
            f"answers compared with the dict model: {summary['answers_compared']:,}",
            f"mismatches: {summary['mismatches']:,}",
        ]
        for m in summary["first_mismatches"]:
            lines.append(f"  seed {m['seed']}: {m['mismatch'][:300]}")
        lines.append(f"time: {summary['seconds']} s")
        text = "\n".join(lines)
    _emit(text, args.out)
    return EXIT_OK if summary["mismatches"] == 0 else EXIT_NO


# ----- parser ----------------------------------------------------------------


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="lsmdb",
        description="An LSM-tree key-value storage engine.",
        epilog="Exit codes: 0 ok, 1 not found / corruption found / test failed, "
        "2 usage error, 3 could not run (corrupt, locked or I/O error), 130 interrupted.",
    )
    parser.add_argument("--version", action="version", version=f"lsmdb {__version__}")
    sub = parser.add_subparsers(dest="command", metavar="COMMAND")

    def add(name: str, func, help_text: str) -> argparse.ArgumentParser:
        p = sub.add_parser(name, help=help_text, description=help_text)
        p.set_defaults(func=func)
        return p

    def add_dir(p: argparse.ArgumentParser) -> None:
        p.add_argument("dir", metavar="DIR", help="the database directory")

    def add_hex(p: argparse.ArgumentParser) -> None:
        p.add_argument(
            "--hex", action="store_true", help="keys and values are given and shown as hex"
        )

    p = add("put", cmd_put, "Store a value under a key (creates the database if needed).")
    add_dir(p)
    p.add_argument("key")
    p.add_argument("value", help="the value, or - to read it from standard input")
    add_hex(p)
    p.add_argument(
        "--no-sync", action="store_true", help="do not fsync (faster, may be lost in a power cut)"
    )

    p = add("get", cmd_get, "Print the value of a key. Exit code 1 if it is not there.")
    add_dir(p)
    p.add_argument("key")
    add_hex(p)

    p = add("delete", cmd_delete, "Delete a key (not an error if it does not exist).")
    add_dir(p)
    p.add_argument("key")
    add_hex(p)
    p.add_argument("--no-sync", action="store_true", help="do not fsync")

    p = add("scan", cmd_scan, "List keys and values in key order.")
    add_dir(p)
    p.add_argument("--start", help="first key to include")
    p.add_argument("--end", help="stop before this key")
    p.add_argument("--prefix", help="only keys starting with this")
    p.add_argument("--limit", type=_non_negative_int, help="stop after this many keys")
    p.add_argument("--keys-only", action="store_true")
    p.add_argument("--json", action="store_true", help="one JSON object per line")
    add_hex(p)

    p = add("compact", cmd_compact, "Merge all tables into one sorted level, dropping dead data.")
    add_dir(p)

    p = add("stats", cmd_stats, "Show the shape of the tree and lifetime counters.")
    add_dir(p)
    p.add_argument("--json", action="store_true")

    p = add("verify", cmd_verify, "Check every checksum. Exit code 1 if anything is damaged.")
    add_dir(p)
    p.add_argument("--json", action="store_true")

    p = add(
        "bench", cmd_bench, "Measure throughput, Bloom filter accuracy and write amplification."
    )
    p.add_argument(
        "dir", metavar="DIR", nargs="?", help="empty or new directory (default: a temp dir)"
    )
    p.add_argument(
        "--num", type=_bounded(1000, 50_000_000), default=200_000, help="entries (default 200000)"
    )
    p.add_argument(
        "--value-size",
        type=_bounded(1, 1_000_000),
        default=100,
        help="bytes per value (default 100)",
    )
    p.add_argument(
        "--reads", type=_positive_int, help="point reads per read workload (default: --num)"
    )
    p.add_argument(
        "--sync-ops", type=_positive_int, default=500, help="writes in the fsync-per-write workload"
    )
    p.add_argument(
        "--full-fsync", action="store_true", help="macOS: use F_FULLFSYNC (flushes the drive cache)"
    )
    p.add_argument("--keep", action="store_true", help="keep the benchmark databases in DIR")
    p.add_argument("--json", action="store_true")
    p.add_argument("--out", metavar="FILE", help="write the report here (- for stdout)")

    p = add("crashtest", cmd_crashtest, "Run seeded crash-recovery scenarios on a simulated disk.")
    p.add_argument(
        "--seeds", type=_positive_int, default=200, help="how many scenarios (default 200)"
    )
    p.add_argument("--start-seed", type=_non_negative_int, default=0)
    p.add_argument(
        "--max-ops", type=_bounded(10, 100_000), default=250, help="most operations per round"
    )
    p.add_argument("--workers", type=_bounded(1, 256), default=1, help="worker processes")
    p.add_argument(
        "--replay",
        type=_non_negative_int,
        metavar="SEED",
        help="run one seed and print what happened",
    )
    p.add_argument("--json", action="store_true")
    p.add_argument("--out", metavar="FILE", help="write the summary here (- for stdout)")
    p.add_argument("--bug", choices=PLANTED_BUGS, help=argparse.SUPPRESS)

    p = add(
        "difftest", cmd_difftest, "Compare the engine with a dict model over random operations."
    )
    p.add_argument(
        "--seeds", type=_positive_int, default=20, help="how many sequences (default 20)"
    )
    p.add_argument("--start-seed", type=_non_negative_int, default=0)
    p.add_argument("--ops", type=_positive_int, default=5000, help="operations per sequence")
    p.add_argument("--workers", type=_bounded(1, 256), default=1, help="worker processes")
    p.add_argument("--json", action="store_true")
    p.add_argument("--out", metavar="FILE", help="write the summary here (- for stdout)")
    p.add_argument("--bug", choices=PLANTED_BUGS, help=argparse.SUPPRESS)
    return parser


def main(argv: list[str] | None = None) -> int:
    for stream in (sys.stdout, sys.stderr):
        # Never die on a console that cannot show a character (Windows cp1252).
        reconfigure = getattr(stream, "reconfigure", None)
        if reconfigure is not None:
            reconfigure(errors="backslashreplace")
    parser = build_parser()
    try:
        args = parser.parse_args(argv)
    except SystemExit as e:  # argparse has already printed the message
        return int(e.code or 0)
    if getattr(args, "func", None) is None:
        parser.print_usage(sys.stderr)
        print("lsmdb: error: a command is required (try: lsmdb --help)", file=sys.stderr)
        return EXIT_USAGE
    try:
        return args.func(args)
    except KeyboardInterrupt:
        print("lsmdb: interrupted", file=sys.stderr)
        return EXIT_INTERRUPTED
    except BrokenPipeError:
        # The reader (for example `| head`) went away; that is not an error.
        try:
            sys.stdout.close()
        except OSError:
            pass
        return EXIT_OK
    except InvalidArgumentError as e:
        print(f"lsmdb: error: {e}", file=sys.stderr)
        return EXIT_USAGE
    except LsmError as e:
        print(f"lsmdb: error: {e}", file=sys.stderr)
        return EXIT_ERROR
    except OSError as e:
        detail = e.strerror or str(e)
        where = f": {e.filename}" if e.filename else ""
        print(f"lsmdb: error: {detail}{where}", file=sys.stderr)
        return EXIT_ERROR
