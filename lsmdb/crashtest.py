"""The crash-recovery test harness.

Each *scenario* is fully determined by one integer seed. It runs the real
engine on :class:`~lsmdb.fs.MemFileSystem`, a simulated disk that can lose
power, and compares what the engine says after every restart with a plain
Python ``dict`` that received the same operations.

Scenario kind "crash" (most seeds)
    Several rounds of: open the database, check it, arm a power cut after a
    random number of file operations, apply random puts, deletes, atomic
    batches, flushes and compactions until the power goes, then let the
    simulated disk drop everything that was not fsync-ed (see fs.py for the
    exact model), sometimes cut the power *again* during recovery, and
    reopen.

    The check after each restart: the database's full contents must equal
    the model's state after some prefix of this round's writes, and that
    prefix must include every write that was acknowledged as durable. In
    other words: nothing acknowledged is lost, nothing deleted comes back,
    no batch is half-applied, and no value appears that was never written.
    The write that was in flight when the power went may be there or not.

Scenario kind "bitrot"
    Build a database, close it, flip one random bit in a table file or in
    the log, and reopen. For a table: ``verify`` must notice, and every read
    must return either the correct answer or a CorruptionError, never a
    wrong answer. For the log: what is recovered must be a prefix of what
    was written, and if anything is missing the engine must say so.

The harness is only worth something if it can fail. ``--bug`` switches on
one of the deliberately planted bugs in the engine (``PLANTED_BUGS``); the
README records how many seeds catch each one.
"""

from __future__ import annotations

import random
import time
from collections.abc import Iterable
from dataclasses import dataclass, field

from .db import DB, Options, WriteBatch
from .errors import CorruptionError, LsmError
from .format import KIND_DELETE, KIND_PUT, parse_file_name
from .fs import MemFileSystem, SimulatedCrash
from .verify import verify_db

__all__ = ["ScenarioResult", "run_many", "run_scenario", "scenario_options"]

DB_PATH = "/db"
Op = tuple[int, bytes, bytes]


@dataclass
class ScenarioResult:
    seed: int
    kind: str
    violation: str | None = None
    crashes: int = 0  # restarts after a power cut, including the next line's
    crashes_mid_operation: int = 0  # the cut interrupted a write, flush or compaction
    recoveries: int = 0
    crashes_during_recovery: int = 0
    acked_writes: int = 0
    events: list[str] = field(default_factory=list)

    @property
    def ok(self) -> bool:
        return self.violation is None

    def to_json(self) -> dict:
        return {
            "seed": self.seed,
            "kind": self.kind,
            "ok": self.ok,
            "violation": self.violation,
            "crashes": self.crashes,
            "crashes_mid_operation": self.crashes_mid_operation,
            "recoveries": self.recoveries,
            "crashes_during_recovery": self.crashes_during_recovery,
            "acked_writes": self.acked_writes,
        }


class _Violation(Exception):
    pass


def scenario_options(rng: random.Random, bug: str | None) -> Options:
    """Tiny thresholds, so a few hundred writes exercise flushes and every level."""
    return Options(
        memtable_bytes=rng.choice([300, 1000, 3000]),
        block_size=rng.choice([64, 200, 512]),
        target_file_bytes=rng.choice([500, 1500]),
        level1_bytes=rng.choice([1200, 4000]),
        l0_compaction_trigger=rng.choice([2, 3, 4]),
        level_multiplier=rng.choice([2, 4]),
        num_levels=5,
        block_cache_bytes=rng.choice([0, 2048, 1 << 20]),
        bloom_bits_per_key=rng.choice([4, 10]),
        planted_bug=bug,
    )


def _keyspace(rng: random.Random) -> list[bytes]:
    n = rng.choice([6, 30, 150])
    keys = [b"key%04d" % i for i in range(n)]
    keys.append("ключ-🔑".encode())  # non-ASCII bytes are just bytes
    if rng.random() < 0.3:
        keys.append(b"")  # the empty key is legal
    return keys


def _apply(state: dict[bytes, bytes], ops: Iterable[Op]) -> None:
    for kind, key, value in ops:
        if kind == KIND_PUT:
            state[key] = value
        else:
            state.pop(key, None)


def _short(b: bytes | None) -> str:
    if b is None:
        return "<absent>"
    text = b.decode("utf-8", "backslashreplace")
    return repr(text if len(text) <= 40 else text[:37] + "...")


def _describe_difference(
    must: dict[bytes, bytes], actual: dict[bytes, bytes], ever_written: dict[bytes, set[bytes]]
) -> str:
    for key in sorted(set(must) | set(actual)):
        want, got = must.get(key), actual.get(key)
        if want == got:
            continue
        if got is None:
            return f"acknowledged write lost: {_short(key)} should be {_short(want)}, found nothing"
        if got not in ever_written.get(key, ()):
            return f"phantom value: {_short(key)} holds {_short(got)}, which was never written"
        if want is None:
            return f"deleted key came back: {_short(key)} was deleted but now holds {_short(got)}"
        return (
            f"acknowledged write lost: {_short(key)} should be {_short(want)}, "
            f"found older value {_short(got)}"
        )
    return "contents differ from every allowed state"


class _CrashScenario:
    def __init__(self, seed: int, bug: str | None, max_ops: int, result: ScenarioResult):
        self.rng = random.Random(seed)
        self.seed = seed
        self.fs = MemFileSystem(seed)
        self.options = scenario_options(self.rng, bug)
        self.keys = _keyspace(self.rng)
        self.mixed_sync = self.rng.random() < 0.3
        self.max_ops = max_ops
        self.result = result
        self.base: dict[bytes, bytes] = {}  # last state confirmed on "disk"
        self.log: list[tuple[list[Op], bool]] = []  # this round's writes
        self.acked = 0  # how many of self.log returned
        self.durable = 0  # how many of self.log are known to be durable
        self.current: dict[bytes, bytes] = {}  # base + acked writes
        self.ever: dict[bytes, set[bytes]] = {}
        self.op_counter = 0

    def note(self, text: str) -> None:
        self.result.events.append(text)

    # ----- workload ------------------------------------------------------

    def _value(self) -> bytes:
        self.op_counter += 1
        filler = self.rng.randrange(0, 120)
        return b"s%d-op%d-" % (self.seed, self.op_counter) + b"x" * filler

    def _random_op(self) -> Op:
        key = self.rng.choice(self.keys)
        if self.rng.random() < 0.28:
            return (KIND_DELETE, key, b"")
        value = self._value()
        self.ever.setdefault(key, set()).add(value)
        return (KIND_PUT, key, value)

    def _do_write(self, db: DB, ops: list[Op]) -> None:
        sync = True if not self.mixed_sync else self.rng.random() < 0.3
        self.log.append((ops, sync))
        if len(ops) == 1:
            kind, key, value = ops[0]
            if kind == KIND_PUT:
                db.put(key, value, sync=sync)
            else:
                db.delete(key, sync=sync)
        else:
            batch = WriteBatch()
            for kind, key, value in ops:
                if kind == KIND_PUT:
                    batch.put(key, value)
                else:
                    batch.delete(key)
            db.write(batch, sync=sync)
        # Reaching this line means the engine acknowledged the write.
        self.acked = len(self.log)
        if sync:
            self.durable = self.acked
        _apply(self.current, ops)
        self.result.acked_writes += 1

    def _check_reads(self, db: DB) -> None:
        key = self.rng.choice(self.keys)
        got = db.get(key)
        if got != self.current.get(key):
            raise _Violation(
                f"wrong read while running: {_short(key)} returned {_short(got)}, "
                f"expected {_short(self.current.get(key))}"
            )

    def _check_scan(self, db: DB) -> None:
        a, b = sorted((self.rng.choice(self.keys), self.rng.choice(self.keys)))
        got = list(db.scan(a, b))
        want = sorted((k, v) for k, v in self.current.items() if a <= k < b)
        if got != want:
            raise _Violation(f"wrong range scan while running over [{_short(a)}, {_short(b)})")

    def _run_round(self, db: DB) -> None:
        rng = self.rng
        for _ in range(rng.randint(10, self.max_ops)):
            r = rng.random()
            if r < 0.72:
                self._do_write(db, [self._random_op()])
            elif r < 0.82:
                self._do_write(db, [self._random_op() for _ in range(rng.randint(2, 6))])
            elif r < 0.90:
                self._check_reads(db)
            elif r < 0.94:
                self._check_scan(db)
            elif r < 0.97:
                db.flush()
            else:
                db.compact()

    # ----- restart and check --------------------------------------------

    def _reopen(self) -> DB:
        """Reboot the simulated machine and open the database again."""
        rng, fs = self.rng, self.fs
        fs.crash()
        self.result.crashes += 1
        for _ in range(4):
            if rng.random() >= 0.3:
                break
            # Sometimes the power fails again while recovery is running.
            fs.crash_after(rng.randint(1, 15))
            try:
                DB(DB_PATH, self.options, fs=fs).close()
            except SimulatedCrash:
                self.result.crashes_during_recovery += 1
                self.note("  power cut during recovery")
            except LsmError as e:
                raise _Violation(f"database did not reopen after a crash: {e}") from e
            fs.crash()
        if rng.random() < 0.5:
            try:
                report = verify_db(
                    DB_PATH, fs=fs, verify_checksums=self.options.planted_bug != "skip-crc"
                )
            except LsmError as e:
                raise _Violation(f"verify could not examine the database after a crash: {e}") from e
            # A torn final record whose length field got damaged looks, to
            # verify, like damage in the middle of the newest log. After a
            # power cut that is expected; the state check below is what
            # proves no acknowledged write was in the part that is dropped.
            logs = [n for n in fs.listdir(DB_PATH) if n.endswith(".log")]
            newest = max(logs, default="")
            problems = [p for p in report.problems if not (newest and p.startswith(newest + ":"))]
            if problems:
                raise _Violation(f"verify reports damage after a crash: {problems[0]}")
        try:
            db = DB(DB_PATH, self.options, fs=fs)
        except LsmError as e:
            raise _Violation(f"database did not reopen after a crash: {e}") from e
        self.result.recoveries += 1
        return db

    def _contents(self, db: DB) -> dict[bytes, bytes]:
        try:
            actual = dict(db.scan())
            for key in self.keys:
                got = db.get(key)
                if got != actual.get(key):
                    raise _Violation(
                        f"get and scan disagree on {_short(key)}: {_short(got)} vs "
                        f"{_short(actual.get(key))}"
                    )
        except LsmError as e:
            raise _Violation(f"reading after recovery failed: {e}") from e
        return actual

    def _check_after_restart(self, db: DB) -> None:
        """The heart of the harness: is what survived an allowed state?"""
        actual = self._contents(db)
        state = dict(self.base)
        for ops, _ in self.log[: self.durable]:
            _apply(state, ops)
        must = dict(state)
        matched = -1
        if state == actual:
            matched = self.durable
        else:
            for k in range(self.durable, len(self.log)):
                _apply(state, self.log[k][0])
                if state == actual:
                    matched = k + 1
                    break
        if matched < 0:
            raise _Violation(_describe_difference(must, actual, self.ever))
        self.note(
            f"  recovered: {len(actual)} keys; {self.acked} writes acknowledged this round, "
            f"{self.durable} known durable, {matched} of {len(self.log)} survived"
        )
        self.base = actual
        self.current = dict(actual)
        self.log = []
        self.acked = self.durable = 0

    def run(self) -> None:
        rng, fs = self.rng, self.fs
        try:
            db = DB(DB_PATH, self.options, fs=fs)
        except LsmError as e:
            raise _Violation(f"could not create the database: {e}") from e
        rounds = rng.randint(2, 5)
        for round_no in range(1, rounds + 1):
            budget = rng.choice([8, 40, 200, 1500])
            crash_at = rng.randint(1, budget)
            fs.crash_after(crash_at)
            self.note(f"round {round_no}: power cut armed {crash_at} file operations from now")
            try:
                self._run_round(db)
                db.close()
                # A clean close makes everything durable, synced or not.
                self.durable = self.acked
                self.note("  round finished and closed cleanly; cutting power anyway")
            except SimulatedCrash:
                self.result.crashes_mid_operation += 1
                self.note(f"  POWER CUT after {self.acked} acknowledged writes this round")
            except LsmError as e:
                raise _Violation(f"engine raised an error during normal operation: {e}") from e
            db = self._reopen()
            self._check_after_restart(db)
        # Finally squash everything into one level and look again. This is
        # where a compaction that mishandles tombstones is caught.
        try:
            db.compact()
        except LsmError as e:
            raise _Violation(f"final compaction failed: {e}") from e
        if self._contents(db) != self.base:
            raise _Violation(
                "after a full compaction: "
                + _describe_difference(self.base, self._contents(db), self.ever)
            )
        db.close()


def _bitrot_scenario(seed: int, bug: str | None, max_ops: int, result: ScenarioResult) -> None:
    rng = random.Random(seed)
    fs = MemFileSystem(seed)
    options = scenario_options(rng, bug)
    keys = _keyspace(rng)
    target_log = rng.random() < 0.4
    if target_log:
        options.memtable_bytes = 1 << 20  # keep everything in the log
    db = DB(DB_PATH, options, fs=fs)
    model: dict[bytes, bytes] = {}
    history: list[Op] = []
    for i in range(rng.randint(20, max(21, max_ops))):
        key = rng.choice(keys)
        if rng.random() < 0.25:
            db.delete(key)
            history.append((KIND_DELETE, key, b""))
            model.pop(key, None)
        else:
            value = b"s%d-op%d-" % (seed, i) + b"y" * rng.randrange(0, 100)
            db.put(key, value)
            history.append((KIND_PUT, key, value))
            model[key] = value
        result.acked_writes += 1
    if not target_log:
        db.flush()
    db.close()

    wanted = "log" if target_log else "sst"
    names = [n for n in fs.listdir(DB_PATH) if (parse_file_name(n) or (0, ""))[1] == wanted]
    names = [n for n in names if fs.file_size(fs.join(DB_PATH, n)) > 0]
    if not names:
        return
    name = rng.choice(names)
    path = fs.join(DB_PATH, name)
    offset = rng.randrange(fs.file_size(path))
    bit = rng.randrange(8)
    fs.flip_bit(path, offset, bit)
    result.events.append(f"flipped bit {bit} of byte {offset} in {name}")
    verify_on = bug != "skip-crc"

    if target_log:
        try:
            db = DB(DB_PATH, options, fs=fs)
            actual = dict(db.scan())
            dropped = int(db.recovery["wal_bytes_dropped"])  # type: ignore[call-overload]
            db.close()
        except LsmError as e:
            raise _Violation(f"default recovery should salvage a damaged log, but: {e}") from e
        state: dict[bytes, bytes] = {}
        matched = 0 if actual == state else -1
        for k, op in enumerate(history):
            _apply(state, [op])
            if state == actual:
                matched = k + 1
        if matched < 0:
            raise _Violation(
                f"after a flipped bit in {name}, the recovered data is not a prefix of what "
                "was written (damaged records were applied)"
            )
        if matched < len(history) and dropped == 0:
            raise _Violation(
                f"after a flipped bit in {name}, writes are missing but recovery reported nothing"
            )
        result.events.append(f"recovered a clean prefix: {matched} of {len(history)} writes")
        return

    report = verify_db(DB_PATH, fs=fs, verify_checksums=verify_on)
    if report.ok:
        raise _Violation(f"verify did not notice a flipped bit at byte {offset} of {name}")
    result.events.append(f"verify: {report.problems[0]}")
    try:
        db = DB(DB_PATH, options, fs=fs)
    except CorruptionError as e:
        result.events.append(f"open refused: {e}")
        return
    detected = 0
    for key in keys:
        try:
            got = db.get(key)
        except CorruptionError:
            detected += 1
            continue
        if got != model.get(key):
            raise _Violation(
                f"silent corruption: after a flipped bit in {name}, get({_short(key)}) "
                f"returned {_short(got)} instead of {_short(model.get(key))}"
            )
    want = sorted(model.items())
    got_items: list[tuple[bytes, bytes]] = []
    try:
        for item in db.scan():
            got_items.append(item)
    except CorruptionError:
        detected += 1
    if got_items != want[: len(got_items)] or (detected == 0 and got_items != want):
        raise _Violation(
            f"silent corruption: after a flipped bit in {name}, a scan returned wrong data"
        )
    try:
        db.compact()
    except CorruptionError:
        detected += 1
    else:
        if dict(db.scan()) != model:
            raise _Violation(
                f"silent corruption: a compaction copied damaged data from {name} without noticing"
            )
    result.events.append(f"reads that raised CorruptionError: {detected}")
    db.close()


def run_scenario(seed: int, *, bug: str | None = None, max_ops: int = 250) -> ScenarioResult:
    """Run one seeded scenario and say whether the engine kept its promises."""
    kind = "bitrot" if random.Random(seed * 7919 + 13).random() < 0.15 else "crash"
    result = ScenarioResult(seed=seed, kind=kind)
    try:
        if kind == "crash":
            _CrashScenario(seed, bug, max_ops, result).run()
        else:
            _bitrot_scenario(seed, bug, max_ops, result)
    except _Violation as e:
        result.violation = str(e)
        result.events.append(f"VIOLATION: {e}")
    return result


def _run_one(args: tuple[int, str | None, int]) -> dict:
    seed, bug, max_ops = args
    return run_scenario(seed, bug=bug, max_ops=max_ops).to_json()


def run_many(
    seeds: Iterable[int], *, bug: str | None = None, max_ops: int = 250, workers: int = 1
) -> dict:
    """Run many scenarios and summarise. ``workers > 1`` uses processes."""
    started = time.perf_counter()
    jobs = [(seed, bug, max_ops) for seed in seeds]
    if workers > 1 and len(jobs) > 1:
        from concurrent.futures import ProcessPoolExecutor

        with ProcessPoolExecutor(max_workers=workers) as pool:
            results = list(pool.map(_run_one, jobs, chunksize=max(1, len(jobs) // (workers * 8))))
    else:
        results = [_run_one(job) for job in jobs]
    violations = [r for r in results if not r["ok"]]
    kinds: dict[str, int] = {}
    for r in results:
        kinds[r["kind"]] = kinds.get(r["kind"], 0) + 1
    return {
        "bug": bug,
        "scenarios": len(results),
        "scenarios_by_kind": dict(sorted(kinds.items())),
        "power_cuts": sum(r["crashes"] for r in results),
        "power_cuts_mid_operation": sum(r["crashes_mid_operation"] for r in results),
        "power_cuts_during_recovery": sum(r["crashes_during_recovery"] for r in results),
        "recoveries_checked": sum(r["recoveries"] for r in results),
        "acknowledged_writes": sum(r["acked_writes"] for r in results),
        "violations": len(violations),
        "first_violations": [
            {"seed": r["seed"], "kind": r["kind"], "violation": r["violation"]}
            for r in violations[:10]
        ],
        "seconds": round(time.perf_counter() - started, 2),
    }
