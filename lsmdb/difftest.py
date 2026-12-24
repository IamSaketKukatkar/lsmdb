"""Differential testing: the engine against a model that is obviously right.

The model is a Python ``dict`` (and ``sorted()`` for range scans). A seeded
random program drives both with the same long sequence of operations and
compares every answer:

* point reads, range scans with random bounds and limits,
* snapshots: take one, keep writing, and check that reads through the
  snapshot still see the old state, even after flushes and compactions,
* long-lived scans: open an iterator, read a few items, write and compact,
  read a few more; it must return exactly what existed when it was opened,
* flush, full compaction, and close-and-reopen at random points.

There is no crash here; that is ``crashtest``. This catches logic bugs in the
read path, the merging iterator and compaction.
"""

from __future__ import annotations

import random
import time
from collections.abc import Iterable
from dataclasses import dataclass

from .db import DB, Options, ScanIterator, Snapshot, WriteBatch
from .errors import LsmError
from .fs import FileSystem, MemFileSystem

__all__ = ["DiffResult", "run_difftest", "run_many"]


@dataclass
class DiffResult:
    seed: int
    ops: int = 0
    checks: int = 0
    mismatch: str | None = None

    @property
    def ok(self) -> bool:
        return self.mismatch is None

    def to_json(self) -> dict:
        return {
            "seed": self.seed,
            "ok": self.ok,
            "ops": self.ops,
            "checks": self.checks,
            "mismatch": self.mismatch,
        }


class _Mismatch(Exception):
    pass


def _options(rng: random.Random, bug: str | None) -> Options:
    return Options(
        memtable_bytes=rng.choice([500, 2000, 8000]),
        block_size=rng.choice([64, 256, 1024]),
        target_file_bytes=rng.choice([800, 3000]),
        level1_bytes=rng.choice([2000, 8000]),
        l0_compaction_trigger=rng.choice([2, 4]),
        level_multiplier=rng.choice([2, 4, 10]),
        num_levels=rng.choice([3, 5, 7]),
        block_cache_bytes=rng.choice([0, 4096, 1 << 20]),
        bloom_bits_per_key=rng.choice([2, 10]),
        sync_writes=False,
        planted_bug=bug,
    )


def run_difftest(
    seed: int,
    ops: int = 5000,
    *,
    bug: str | None = None,
    fs: FileSystem | None = None,
    path: str = "/db",
) -> DiffResult:
    """Run one seeded sequence. ``fs``/``path`` let it run on a real disk too."""
    rng = random.Random(seed)
    fs = fs or MemFileSystem(seed)
    options = _options(rng, bug)
    result = DiffResult(seed=seed)
    n_keys = rng.choice([20, 300, 3000])
    key_len = rng.choice([1, 4])

    def random_key() -> bytes:
        return b"%0*d" % (key_len + 3, rng.randrange(n_keys))

    model: dict[bytes, bytes] = {}
    snapshots: list[tuple[Snapshot, dict[bytes, bytes]]] = []
    scans: list[tuple[ScanIterator, list[tuple[bytes, bytes]], int]] = []
    db = DB(path, options, fs=fs)

    def expect(what: str, got: object, want: object) -> None:
        result.checks += 1
        if got != want:
            raise _Mismatch(
                f"op {result.ops}: {what}: engine returned {got!r:.200}, model says {want!r:.200}"
            )

    def range_of(state: dict[bytes, bytes], a: bytes | None, b: bytes | None, limit: int | None):
        items = sorted(
            (k, v) for k, v in state.items() if (a is None or k >= a) and (b is None or k < b)
        )
        return items if limit is None else items[:limit]

    def random_range() -> tuple[bytes | None, bytes | None, int | None]:
        a = random_key() if rng.random() < 0.8 else None
        b = random_key() if rng.random() < 0.8 else None
        limit = rng.randrange(0, 50) if rng.random() < 0.3 else None
        return a, b, limit

    def drop_readers() -> None:
        for snap, _ in snapshots:
            snap.release()
        for it, _, _ in scans:
            it.close()
        snapshots.clear()
        scans.clear()

    try:
        for _ in range(ops):
            result.ops += 1
            r = rng.random()
            if r < 0.40:
                key, value = random_key(), b"v%d-" % result.ops + b"z" * rng.randrange(0, 60)
                db.put(key, value)
                model[key] = value
            elif r < 0.52:
                key = random_key()
                db.delete(key)
                model.pop(key, None)
            elif r < 0.57:
                batch = WriteBatch()
                for _ in range(rng.randint(1, 8)):
                    key = random_key()
                    if rng.random() < 0.3:
                        batch.delete(key)
                        model.pop(key, None)
                    else:
                        value = b"b%d-" % result.ops + b"w" * rng.randrange(0, 40)
                        batch.put(key, value)
                        model[key] = value
                db.write(batch)
            elif r < 0.77:
                key = random_key()
                expect(f"get({key!r})", db.get(key), model.get(key))
            elif r < 0.83:
                a, b, limit = random_range()
                expect(
                    f"scan({a!r}, {b!r}, limit={limit})",
                    list(db.scan(a, b, limit=limit)),
                    range_of(model, a, b, limit),
                )
            elif r < 0.86:
                if len(snapshots) < 4:
                    snapshots.append((db.snapshot(), dict(model)))
            elif r < 0.91:
                if snapshots:
                    snap, frozen = rng.choice(snapshots)
                    if rng.random() < 0.6:
                        key = random_key()
                        expect(
                            f"get({key!r}) at snapshot {snap.sequence}",
                            db.get(key, snapshot=snap),
                            frozen.get(key),
                        )
                    else:
                        a, b, limit = random_range()
                        expect(
                            f"scan({a!r}, {b!r}, limit={limit}) at snapshot {snap.sequence}",
                            list(db.scan(a, b, snapshot=snap, limit=limit)),
                            range_of(frozen, a, b, limit),
                        )
            elif r < 0.93:
                if snapshots:
                    snap, _ = snapshots.pop(rng.randrange(len(snapshots)))
                    snap.release()
            elif r < 0.95:
                if len(scans) < 3:
                    a, b, _ = random_range()
                    scans.append((db.scan(a, b), range_of(model, a, b, None), 0))
            elif r < 0.975:
                if scans:
                    i = rng.randrange(len(scans))
                    it, want, pos = scans[i]
                    step = rng.randint(1, 30)
                    got = []
                    for item in it:
                        got.append(item)
                        if len(got) == step:
                            break
                    expect("continuing a scan opened earlier", got, want[pos : pos + step])
                    if len(got) < step:
                        it.close()
                        scans.pop(i)
                    else:
                        scans[i] = (it, want, pos + step)
            elif r < 0.985:
                db.flush()
            elif r < 0.992:
                db.compact()
            else:
                drop_readers()
                db.close()
                db = DB(path, options, fs=fs)
        drop_readers()
        expect("final full scan", list(db.scan()), sorted(model.items()))
        db.compact()
        expect("full scan after final compaction", list(db.scan()), sorted(model.items()))
        stats = db.stats()
        if stats["levels"][0]["files"] != 0:
            raise _Mismatch("level 0 is not empty after a full compaction")
    except _Mismatch as e:
        result.mismatch = str(e)
    except LsmError as e:
        result.mismatch = f"op {result.ops}: engine raised {type(e).__name__}: {e}"
    finally:
        try:
            drop_readers()
            db.close()
        except LsmError:
            pass
    return result


def _run_one(args: tuple[int, int, str | None]) -> dict:
    seed, ops, bug = args
    return run_difftest(seed, ops, bug=bug).to_json()


def run_many(
    seeds: Iterable[int], *, ops: int = 5000, bug: str | None = None, workers: int = 1
) -> dict:
    started = time.perf_counter()
    jobs = [(seed, ops, bug) for seed in seeds]
    if workers > 1 and len(jobs) > 1:
        from concurrent.futures import ProcessPoolExecutor

        with ProcessPoolExecutor(max_workers=workers) as pool:
            results = list(pool.map(_run_one, jobs))
    else:
        results = [_run_one(job) for job in jobs]
    bad = [r for r in results if not r["ok"]]
    return {
        "bug": bug,
        "sequences": len(results),
        "operations": sum(r["ops"] for r in results),
        "answers_compared": sum(r["checks"] for r in results),
        "mismatches": len(bad),
        "first_mismatches": [{"seed": r["seed"], "mismatch": r["mismatch"]} for r in bad[:10]],
        "seconds": round(time.perf_counter() - started, 2),
    }
