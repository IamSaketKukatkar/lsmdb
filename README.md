# lsmdb

**A key-value storage engine that does not lose your data when the power
goes out, with a test harness that cuts the power 59,550 times to prove it.**

lsmdb is an LSM-tree storage engine, the design behind LevelDB, RocksDB and
Bigtable, written from scratch: a write-ahead log, a sorted in-memory table,
immutable sorted files with Bloom filters, tombstones, leveled compaction, a
crash-safe MANIFEST, snapshots and range scans. About 4,800 lines of Python
with **no runtime dependencies** (standard library only), plus 2,200 lines
of tests.

[![CI](https://github.com/IamSaketKukatkar/lsmdb/actions/workflows/ci.yml/badge.svg)](https://github.com/IamSaketKukatkar/lsmdb/actions/workflows/ci.yml)

## Why this exists

A database's one job is to still have your data after something goes wrong.
"Something goes wrong" mostly means: the machine loses power half-way
through a write. The file system then keeps whatever it had finished
writing, which may be half a record, or a file whose name exists but whose
contents do not, or a file you deleted that is back.

Code that handles this cannot be tested by running it and looking at the
result, because on a normal run nothing goes wrong. So this project has two
halves:

1. **Build it**: a real LSM-tree engine with every durability step
   (`fsync` the log, `fsync` the table, atomically replace the MANIFEST,
   `fsync` the directory) in the right order.
2. **Break it and check it**: run the engine on a simulated disk that can
   lose power at any file operation, thousands of times, and compare what
   comes back with a plain Python `dict` that got the same writes. To show
   the checker is not just saying "fine", the engine ships with four
   deliberate bugs behind a hidden flag, and the checker catches each one.

## Headline results

All numbers are from runs on 2026-12-24 on an Apple M5 laptop (10 cores,
macOS 26.6, CPython 3.12.16). Raw output is in [`docs/results/`](docs/results/);
`scripts/reproduce.sh` regenerates all of it.

| What | Result |
|---|---|
| Crash recovery, 20,000 seeded scenarios | 59,550 simulated power cuts (51,660 in the middle of a write, flush or compaction; 8,126 more during recovery itself), 1,782,423 acknowledged writes. **0 acknowledged writes lost, 0 deleted keys came back, 0 half-applied batches.** |
| Bit rot, 3,027 of those scenarios | One random bit flipped in a table or log file. Every flip was either detected (checksum error naming the file and offset) or harmless. **0 wrong answers returned.** |
| Planted bugs | 4 of 4 caught by the same harness (table below) |
| Differential test against a `dict` | 200 random sequences of 20,000 operations = 4,000,000 operations, 1,234,959 answers compared, **0 mismatches** |
| Bloom filter false-positive rate | measured **0.813%** vs **0.819%** predicted by theory at 10 bits per key; 0.814% measured inside the engine over 4.5 million filter checks |
| Write amplification | **7.0** after 1,000,000 random inserts, **8.4** after overwriting all of them once (bytes written to disk per byte of user data) |
| Throughput | 1,000,000 entries: random writes 44,792/s, random reads 40,682/s, sequential scan 981,885 entries/s on an idle laptop (see [Performance](#performance)). This is Python: 4 to 9 times slower on writes than LevelDB was in 2011. |

## Quick start

```bash
pip install -e .            # Python 3.11+, no dependencies

lsmdb put ./data greeting "hello"
lsmdb get ./data greeting          # prints: hello
lsmdb scan ./data --prefix gree
lsmdb delete ./data greeting
lsmdb stats ./data
lsmdb verify ./data                # re-checks every checksum on disk
lsmdb compact ./data

lsmdb crashtest --seeds 1000 --workers 4   # the crash-recovery harness
lsmdb crashtest --replay 3                 # one scenario, step by step
lsmdb difftest --seeds 20                  # engine vs dict
lsmdb bench --num 200000                   # throughput, Bloom FPR, write amplification
```

As a library:

```python
from lsmdb import DB, WriteBatch

with DB("./data") as db:
    db.put(b"user:1", b"Ada")  # fsynced before it returns
    db.write(WriteBatch().put(b"a", b"1").delete(b"b"))  # atomic
    snap = db.snapshot()
    db.put(b"user:1", b"Grace")
    db.get(b"user:1")  # b"Grace"
    db.get(b"user:1", snapshot=snap)  # b"Ada"
    for key, value in db.scan(b"user:", b"user;"):
        ...
    snap.release()
```

## A real example run

Real data: every `.py` file of the Python 3.12 standard library that ships
with the interpreter (686 files, 11.4 MB), key = path, value = file contents.
Run on 2026-12-24; output pasted as printed, only the home directory in the
first line shortened.

```
$ python examples/load_stdlib.py stdlib-db
loaded 686 files, 11,415,578 bytes from .../lib/python3.12 in 0.17 s

$ lsmdb get stdlib-db json/decoder.py | head -5
"""Implementation of JSONDecoder
"""
import re

from json import scanner

$ lsmdb scan stdlib-db --prefix json/ --keys-only
json/__init__.py
json/decoder.py
json/encoder.py
json/scanner.py
json/tool.py
5 keys

$ lsmdb stats stdlib-db
database: stdlib-db
last sequence number: 686
memtable: 86 entries, 1,120,563 bytes

level  tables          bytes      entries
    0       2     10,336,307          600
    1       0              0            0

lifetime writes: 686 puts, 0 deletes, 11,428,407 bytes of keys and values
written to disk: log 11,433,349, flushes 10,336,307 (2), compactions 0 (0)
write amplification: 1.905 (tables only: 0.904)
last open: replayed 1 log records, removed 0 leftover files

$ lsmdb put stdlib-db "notes/héllo 🌍" "any bytes work as keys and values"
$ lsmdb delete stdlib-db json/tool.py
$ lsmdb get stdlib-db json/tool.py
lsmdb: key not found                       (exit code 1)

$ lsmdb compact stdlib-db
compacted: 2 tables, 10,336,307 bytes -> 6 tables, 11,452,848 bytes

$ lsmdb verify stdlib-db
checked 6 tables (477 blocks, 686 entries, 11,452,848 bytes) and 1 log files (0 records)
OK: no corruption found
```

How to read `stats`: 600 files had been flushed into two level-0 tables, 86
were still only in the memtable and the log. The log holds every byte once
and the tables hold most bytes once more, hence 1.9.

And what a damaged file looks like (one bit flipped by hand in a table):

```
$ lsmdb verify ./data
checked 1 tables (0 blocks, 0 entries, 137 bytes) and 1 log files (1 records)
CORRUPT: 000004.sst: offset 0: block checksum mismatch
FAILED: 1 problem(s)                       (exit code 1)

$ lsmdb get ./data b
lsmdb: error: 000004.sst: offset 0: block checksum mismatch     (exit code 3)
```

## How it works

### A write

```
put(key, value)
   │
   ├─ 1. append one record to the log:  crc32 | length | batch     NNNNNN.log
   ├─ 2. fsync the log                  (skip with sync=False)
   ├─ 3. insert into the memtable       (sorted, in memory)
   └─ 4. return: the write is acknowledged
```

After step 2 the write survives a power cut, because on restart the log is
replayed into a new memtable. Nothing else has to be on disk yet.

### A flush

When the memtable reaches 4 MiB it is written out as an **SSTable**: an
immutable file of entries sorted by key.

```
000012.sst
┌──────────────┬──────────────┬─────┬──────────────┬─────────────┬────────┐
│ data block 0 │ data block 1 │ ... │ Bloom filter │ block index │ footer │
│        +crc  │        +crc  │     │        +crc  │       +crc  │  +crc  │
└──────────────┴──────────────┴─────┴──────────────┴─────────────┴────────┘
```

The order of steps is what makes it crash-safe:

1. fsync the old log and create a new, empty log.
2. Write the table and fsync it.
3. Rewrite the MANIFEST so that it lists the new table and says "logs older
   than the new one are no longer needed". This is the commit point.
4. Delete the old log.

A crash before step 3 leaves a half-made table that nothing refers to; it is
deleted at the next open and the old log is replayed. A crash after step 3
leaves an old log nobody needs; it is deleted at the next open.

### The MANIFEST

One small file says which tables are alive and in which level. It is never
edited in place:

```
write MANIFEST.tmp  →  fsync it  →  rename over MANIFEST  →  fsync the directory
```

A rename is atomic, so after a crash the directory contains either the old
complete MANIFEST or the new complete one.

### Compaction (leveled)

Flushes keep adding tables to **level 0**, and those overlap each other. If
that went on forever, a read would have to look in every one. Compaction
merges tables downward:

```
level 0   [a....z] [c...x] [b....y] [a..q]    4 tables → merge into level 1
level 1   [a-d] [e-k] [l-r] [s-z]             ≤ 10 MiB, tables do not overlap
level 2   [a-b] [c-d] ...                     ≤ 100 MiB
level 3   ...                                 ≤ 1 GiB, and so on
```

* Level 0 reaching 4 tables triggers a merge of all of them, plus the
  level-1 tables they overlap, into new level-1 tables.
* A deeper level over its size budget pushes one table (chosen round-robin
  through the key space) down, merging it with the tables it overlaps.
* During a merge, an **overwritten value is dropped**. A **tombstone**
  (the marker a delete leaves) is dropped only when no deeper level could
  still hold an older value for that key. Dropping it earlier would bring
  the deleted key back to life.
* If a table overlaps nothing in the next level it is just re-labelled one
  level down without being rewritten.

### A read

Newest data wins, so look from newest to oldest and stop at the first hit:

1. the memtable,
2. level-0 tables, newest first,
3. at most **one** table per deeper level (binary search on key ranges).

Before a table is touched its **Bloom filter** is asked. It answers
"definitely not here" or "maybe", from about 10 bits per key held in
memory. In the benchmark a lookup for a missing key had 4.5 candidate
tables on average and the filters cut that to 0.04 actually read.

A **range scan** opens one sorted iterator per source and merges them with a
heap (the *merging iterator*), skipping older versions and tombstones.

### Snapshots, and reads during compaction

Every write gets a sequence number. A snapshot is a remembered sequence
number: reads through it ignore anything newer, and compaction keeps the
older versions a live snapshot can still see.

A scan also pins the exact set of table files that existed when it started.
A compaction may replace those tables while the scan is running; the old
files are only deleted once no scan refers to them. So a scan always returns
one consistent picture.

### Recovery

On open: read the MANIFEST, check every listed table is present and the
right size, delete leftover files, replay the log.

* **Torn final record.** If the process died while appending, the last
  record is incomplete or fails its CRC. That write was never acknowledged;
  it is cut off and the log is reused.
* **Damage in the middle of the log.** Replay stops there, the database
  opens with everything before it, and `stats` says how many bytes were not
  replayed and why. (`wal_recovery="strict"` refuses to open instead.)
* **Damaged table block.** Every block read is checksummed. A mismatch
  raises `CorruptionError` naming the file and offset; it never becomes a
  wrong answer. `lsmdb verify` reads every block and lists all damage.

## Correctness

### The crash-recovery harness

`lsmdb crashtest` runs the real engine on `MemFileSystem`, an in-memory disk
that models a power cut (`lsmdb/fs.py`):

* bytes written to a file but not fsynced: a random-length prefix of them
  survives (maybe none, maybe all), and sometimes one surviving bit is
  flipped, as a half-written disk sector would be;
* a file created, renamed or deleted without an fsync of the directory: a
  random prefix of those changes survives, the rest are undone. A new file
  can vanish. A deleted file can come back;
* the cut can land in the middle of a `write`, so only part of it arrives.

This is deliberately stricter than most real file systems.

Each scenario is determined by one seed: open, arm a power cut N file
operations in the future, apply random puts, deletes, atomic batches,
flushes and compactions until the power goes, apply the data loss, sometimes
cut the power again during recovery, reopen, and check. Repeat for several
rounds. The check:

> The full contents of the database must equal the model after some prefix
> of the writes, and that prefix must include every write that was
> acknowledged as durable.

That one rule covers "no acknowledged write is lost", "no deleted key comes
back", "no batch is half applied" and "no value appears that was never
written".

One scenario, as printed by `lsmdb crashtest --replay 3`:

```
seed 3 (crash scenario)
round 1: power cut armed 13 file operations from now
  POWER CUT after 3 acknowledged writes this round
  recovered: 2 keys; 3 writes acknowledged this round, 3 known durable, 3 of 3 survived
round 2: power cut armed 809 file operations from now
  POWER CUT after 74 acknowledged writes this round
  recovered: 59 keys; 74 writes acknowledged this round, 74 known durable, 74 of 74 survived
round 3: power cut armed 18 file operations from now
  POWER CUT after 2 acknowledged writes this round
  recovered: 61 keys; 2 writes acknowledged this round, 2 known durable, 3 of 3 survived
round 4: power cut armed 20 file operations from now
  POWER CUT after 2 acknowledged writes this round
  recovered: 61 keys; 2 writes acknowledged this round, 2 known durable, 2 of 2 survived
OK: no violation
```

(Round 3: two writes were acknowledged, three survived. The third was in
flight when the power went; it had reached the disk but the engine had not
yet said so. That is allowed.)

### Planted bugs

A harness that never fails proves nothing. The engine has four bugs that can
be switched on with a hidden flag (`--bug`, not shown in `--help`). Same
20,000 seeds each:

| Planted bug | What it does | Seeds that caught it | First seed | Typical report |
|---|---|---|---|---|
| none (the real engine) | | **0 / 20,000** | | |
| `skip-wal-fsync` | acknowledges a write without fsyncing the log | 14,450 (72%) | 1 | `acknowledged write lost: 'key0000' should be 's1-op1-xxx...', found nothing` |
| `skip-sst-fsync` | publishes a table in the MANIFEST without fsyncing the table | 15,692 (78%) | 0 | `database did not reopen after a crash: 000091.sst: file is 310 bytes but the MANIFEST recorded 657` |
| `skip-crc` | does not verify checksums | 2,224 (11%) | 5 | `verify did not notice a flipped bit at byte 243 of 000008.sst`; `phantom value: 'key0005' holds '...\xf8...', which was never written` |
| `drop-tombstones` | compaction drops a tombstone even if a deeper level still holds the key | 4,066 (20%) | 2 | `deleted key came back: 'key0034' was deleted but now holds 's6-op54-xxxxxxx'` |

`skip-crc` and `drop-tombstones` need a particular coincidence (a flipped
bit that lands in data rather than structure; a tombstone compacted while an
older value sits two levels down), so fewer seeds hit them. Each also has a
hand-written deterministic test that triggers it every time
(`tests/test_db.py`, `tests/test_recovery.py`).

### What the harness found in my own code

* **An un-synced truncation.** On recovery the engine cuts a torn record off
  the end of the log and keeps appending. I truncated the file but did not
  fsync it. Seed 1189 found the hole: recover, cut the tail, flush (which
  starts a new log), lose power again. The simulated disk had never been
  told to make the cut durable, so it restored the torn record, now sitting
  in an older log *behind* a newer one. No acknowledged write was lost, but
  `verify` reported damage and `strict` mode would have refused to open. The
  fix is one `fsync` right after the truncation.
* **A limit of `verify`, not a bug.** If the last, unacknowledged record is
  torn *and* the garbage happens to damage its length field, the record no
  longer reaches the end of the file, so `verify` cannot tell it from damage
  in the middle of the log and reports it. That is why the default recovery
  mode is "stop at the first bad record and say so" rather than "refuse to
  open", the same default RocksDB uses.

### Differential testing

`lsmdb difftest` drives the engine and a `dict` with the same random
operations and compares every answer: gets, range scans with random bounds
and limits, reads through snapshots taken earlier, scans that are opened,
left half-read across writes and compactions, and continued later, plus
flush, full compaction and close-and-reopen at random points.

200 sequences × 20,000 operations: 4,000,000 operations, 1,234,959 answers
compared, 0 mismatches (320 s on 8 processes). With `drop-tombstones`
switched on, all 200 sequences fail, the first at operation 531.

### Other tests worth knowing about

* **Every crash point, not random ones.** One fixed workload is killed at
  file operation 1, then 2, then 3, ... through all of its more than 500
  operations; after each kill the database must equal the model
  (`test_power_cut_at_every_single_file_operation`).
* **Every byte.** A small table has each of its bytes damaged in turn; every
  single one must be detected. Same for the MANIFEST.
* **A real process, really killed.** A child process writes with fsync on
  the real disk and is killed with `SIGKILL` (`TerminateProcess` on
  Windows) four times; every write it reported is there afterwards.
* **Threads.** Reader threads scan and read through snapshots while a
  writer and a background compaction thread run; every scan must see
  exactly one generation of an atomic batch.

## Performance

`lsmdb bench` copies LevelDB's `db_bench` workloads: 16-byte keys, 100-byte
values. Measured on the real file system (APFS, internal SSD).

**The machine.** These runs were made on 2026-12-24 on the Apple M5 laptop
with nothing else running (1-minute load average 1.1 on 10 cores at the
start of the first table and 1.5 at the start of the second; it is recorded
in the result files). The laptop was on battery and in Low Power Mode, so
plugged in it may be faster. Each table has two time columns: `us/op` is
wall-clock time, which includes waiting for a CPU core and for the disk,
and `cpu us/op` is the CPU time the benchmark process actually used. On
this idle machine the two are within 10% of each other everywhere except
`fillsync`, which waits for the drive. Write amplification, space amplification and Bloom
filter rates are counts, not timings, and do not depend on load.

1,000,000 entries (`docs/results/bench-1m.txt`):

```
workload            ops   seconds    ops/sec    us/op  cpu us/op
fillseq       1,000,000     7.858    127,259     7.86       7.76
fillrandom    1,000,000    22.326     44,792    22.33      22.13
overwrite     1,000,000    30.042     33,287    30.04      29.80
readrandom    1,000,000    24.581     40,682    24.58      24.58
readmissing   1,000,000     5.294    188,881     5.29       5.29
readseq       1,000,000     1.018    981,885     1.02       1.02

write amplification (bytes written to disk / bytes of keys+values given)
  fillseq       2.37  (tables only 1.14; 72 tables moved down without rewriting)
  fillrandom    7.04  (tables only 5.80)
  fillrandom + overwrite  8.39  (tables only 7.16)
space amplification after overwrite: 1.57; after full compaction: 1.14 (compaction took 3.4 s)
tree after overwrite: L0: 2 files 6.8 MB, L1: 5 files 9.3 MB, L2: 50 files 103.1 MB, L3: 31 files 62.9 MB
reopen (recovery): 11.7 ms to replay 5,072 log records
```

200,000 entries with `--full-fsync` (`docs/results/bench-200k-fullfsync.txt`):

```
workload            ops   seconds    ops/sec    us/op  cpu us/op
fillseq         200,000     1.623    123,196     8.12       7.57
fillrandom      200,000     2.415     82,812    12.08      11.37
overwrite       200,000     3.539     56,507    17.70      16.27
fillsync            300     1.120        268  3732.27     117.42
readrandom      200,000     3.046     65,660    15.23      15.23
readmissing     200,000     0.908    220,347     4.54       4.54
readseq         200,000     0.197  1,016,191     0.98       0.98
```

What the numbers say:

* **Writes without fsync-per-write** ran at 33,000 to 127,000 per second.
  `fillrandom` gets slower as the database grows because compaction has
  more to merge: at 1,000,000 entries the engine wrote 7 bytes for every
  byte it was given. `fillseq` stays cheap (2.4) because tables that arrive
  in key order overlap nothing and are moved down without being rewritten.
* **Durable writes cost what the disk charges.** `fillsync` with
  `F_FULLFSYNC`, which really flushes the drive's cache, managed 268 writes
  per second (3.7 ms each, almost all of it waiting for the drive). With plain
  `fsync` the same workload reported 26,470 per second, which only shows
  that macOS `fsync` does not wait for the drive. If you need to survive a
  power cut on a Mac, use `Options(full_fsync=True)`.
* **Bloom filters work as the maths says.** A lookup for a missing key
  touched 0.037 tables on average and is about 4.6 times faster than a
  lookup that finds its key (which must read and decode a 4 KiB block).
* **Space.** After a full compaction the files are 1.14 times the size of
  the keys and values: 14 bytes of header per entry, 10 filter bits, and
  checksums. There is no compression.

### Bloom filter: measured against theory

100,000 keys in the filter, 200,000 lookups of keys that are not in it
(`docs/results/bench-1m.txt`):

| bits per key | hash probes k | measured false positives | theory `(1 - e^(-kn/m))^k` | false negatives |
|---:|---:|---:|---:|---:|
| 6 | 4 | 5.675% | 5.606% | 0 |
| 8 | 6 | 2.159% | 2.158% | 0 |
| 10 (default) | 7 | 0.813% | 0.819% | 0 |
| 12 | 8 | 0.323% | 0.314% | 0 |
| 16 | 11 | 0.042% | 0.046% | 0 |

Inside the engine, during `readmissing` on the 1,000,000-entry database:
36,861 false positives in 4,529,734 filter checks = 0.814%.

### How this compares with the real thing

LevelDB's own README reports, for the same workload shape (1,000,000
entries, 16-byte keys, 100-byte values) on a 2011 Core 2 Quad:
`fillseq` 1.765 µs/op, `fillrandom` 2.460 µs/op, `readrandom` 16.677 µs/op,
`readseq` 0.476 µs/op.

| workload, 1,000,000 entries | LevelDB 1.1 (2011 CPU) | lsmdb wall clock | lsmdb CPU time | slower by |
|---|---:|---:|---:|---:|
| fillseq | 1.765 µs | 7.86 µs | 7.76 µs | 4.5 times |
| fillrandom | 2.460 µs | 22.33 µs | 22.13 µs | 9 times |
| readrandom | 16.677 µs | 24.58 µs | 24.58 µs | 1.5 times |
| readseq | 0.476 µs | 1.02 µs | 1.02 µs | 2.1 times |

So lsmdb is roughly **4 to 9 times slower on writes and 1.5 to 2 times
slower on reads than a 2011 build of LevelDB, on a CPU fifteen years
newer**. Against a current RocksDB on the same laptop the gap would be
larger still; I did not measure that. This is the cost of an interpreter
doing per-entry work, and of a design that favours being easy to read and
test. Nobody should store production data in this. The point of the project
is the engineering around durability, not speed.

## Design decisions and trade-offs

* **Leveled compaction, not size-tiered.** Size-tiered (RocksDB calls it
  universal) merges tables of similar size and rewrites each byte fewer
  times, but leaves several overlapping runs to search and can need twice
  the disk space during a merge. Leveled keeps every level below 0 as one
  sorted run: a point read touches at most one table per level, space
  overhead is bounded, and a tombstone reliably meets the data it deletes.
  The RocksDB wiki puts it as: leveled "minimizes space amplification at the
  cost of read and write amplification". I chose it because bounded reads
  and predictable space are easier to reason about and to test, and then
  measured the price (write amplification 7.0 to 8.4 above).
* **Memtable: a dict plus a sorted list, not a skip list.** LevelDB uses a
  skip list. In CPython, `bisect.insort` shifts the list with one C
  `memmove`, while every hop of a pure-Python skip list is interpreted.
  Measured (`scripts/memtable_bench.py`, `docs/results/memtable-bench.txt`,
  wall-clock microseconds per operation, same idle machine):

  | keys | sorted list insert | skip list insert | sorted list lookup | skip list lookup |
  |---:|---:|---:|---:|---:|
  | 10,000 | 0.71 | 1.62 | 0.05 | 1.23 |
  | 30,000 | 1.80 | 1.93 | 0.06 | 1.61 |
  | 100,000 | 6.40 | 2.65 | 0.06 | 2.52 |
  | 300,000 | 19.37 | 6.29 | 0.09 | 5.99 |

  A 4 MiB memtable of 100-byte values holds about 25,000 keys, where the
  sorted list wins on inserts (narrowly by 30,000 keys: 1.80 against 1.93)
  and is about 25 times faster on lookups (a dict hit). Somewhere between
  30,000 and 100,000 keys the O(n) shift loses. So this is the right
  choice for this language and this memtable size, not a general one; with
  very small values it would be worth revisiting.
* **MANIFEST: rewrite the whole file, atomically.** LevelDB appends small
  edits to a MANIFEST log. Rewriting is simpler to make obviously correct
  (old file or new file, nothing else) and costs a few kilobytes per flush
  or compaction at these sizes. It would not scale to 100,000 tables.
* **Log format: one record per batch, `crc | length | payload`.** LevelDB
  cuts its log into 32 KiB blocks so a reader can skip a damaged block and
  resynchronise. Mine cannot resync: replay stops at the first bad record.
  In exchange a batch is one record, which makes atomicity trivial.
* **Default recovery mode is "point in time".** Stop at the first bad log
  record, keep everything before it, and report what was dropped. Applying
  records *after* a hole could resurrect a write without the one before it.
  This follows RocksDB's default (`kPointInTimeRecovery`).
* **Checksums are CRC32 (zlib), not CRC32C.** LevelDB uses CRC32C, which has
  hardware support. The standard library only has CRC32, and it runs in C.
* **Fixed-width entry headers and no prefix compression.** Decoding a block
  is one `struct.unpack_from` per entry. LevelDB's varints and shared-prefix
  encoding save space but would mean more interpreted work per entry.
* **One Bloom filter per table**, loaded when the table is opened, rather
  than LevelDB's one filter per 2 KiB of data. Simpler; uses 1.25 bytes of
  memory per key.
* **Bloom hash: BLAKE2b from `hashlib`**, split into two 64-bit halves for
  double hashing. The filter logic is from scratch; the hash is not, because
  a pure-Python MurmurHash loops over every byte in the interpreter.
* **Compaction runs inline by default.** The write that fills the memtable
  also does the flush and any compaction. That makes every run
  deterministic, which the crash harness depends on. `Options(
  background_compaction=True)` moves compaction to a helper thread.
* **The engine sees files only through `fs.py`.** That seam is the reason
  the crash tests exercise the real code.

## Exit codes

| Code | Meaning |
|---:|---|
| 0 | success |
| 1 | the answer is "no": `get` did not find the key, `verify` found damage, `crashtest` or `difftest` found a violation |
| 2 | usage error: unknown command, bad flag or value |
| 3 | the command could not run: no database there, corrupt database, directory locked by another process, I/O or permission error |
| 130 | interrupted with Ctrl-C |

Errors are one plain line on stderr, never a traceback.

## Limitations

* **Speed.** See above. Python, one core, no compression.
* **Flushes block writers.** A flush runs inside the write that triggered
  it, under the main lock, so that one write takes as long as writing a
  4 MiB table. Real engines hand a frozen memtable to a background thread.
* **One compaction at a time**, no rate limiting, and with background
  compaction the only back-pressure is a crude pause when level 0 reaches
  12 tables.
* **The crash model is a model.** It is stricter than ext4 or APFS in some
  ways (it loses un-synced directory entries) but it does not model
  everything a real disk can do: no lying `fsync`, no misdirected writes, no
  damage to already-synced data except in the separate bit-rot scenarios.
  The harness simulates power loss; only one test kills a real process, and
  none cuts real power.
* **`fsync` on macOS** does not flush the drive cache unless
  `full_fsync=True`; on Windows the directory cannot be fsynced at all and
  the engine relies on NTFS journaling for renames.
* **A damaged log cannot be resynchronised** past the bad record, and
  `verify` cannot always tell a torn final record from mid-log damage.
* **Every open table keeps a file handle.** A very large database would hit
  the process's file-descriptor limit. There is no table cache eviction.
* **Corruption is detected, not repaired.** There is no repair tool and no
  replication to fetch a good copy from.
* **Not there at all:** reverse scans, range deletes, column families,
  transactions, TTL, custom comparators (keys sort as raw bytes), compaction
  filters, backups.
* **Counters in `stats` are approximate under threads** (they are plain
  integers updated without a lock on the read path).
* Keys are limited to 65,535 bytes and values to 64 MiB.

## Sources

Opened and read on 2026-12-24:

* P. O'Neil, E. Cheng, D. Gawlick, E. O'Neil, "The Log-Structured Merge-Tree
  (LSM-Tree)", Acta Informatica, 1996.
  <https://www.cs.umb.edu/~poneil/lsmtree.pdf>. The idea of deferring and
  batching index changes from a memory component into disk components, and
  the stated trade-off that it is "most useful in applications where index
  inserts are more common than finds that retrieve the entries".
* F. Chang et al., "Bigtable: A Distributed Storage System for Structured
  Data", OSDI 2006.
  <https://static.googleusercontent.com/media/research.google.com/en//archive/bigtable-osdi06.pdf>.
  Sections 5.3, 5.4 and 6: the memtable and SSTable names, minor and major
  compactions, "deletion entries that suppress deleted data in older
  SSTables", and Bloom filters to avoid disk reads for absent keys.
* LevelDB implementation notes
  <https://github.com/google/leveldb/blob/main/doc/impl.md>: level 0 trigger
  of four files, 10^L MB per level, 2 MB output files, picking one file per
  level in rotation, when a deletion marker may be dropped, and the recovery
  steps. Also its log format
  <https://github.com/google/leveldb/blob/main/doc/log_format.md>, table
  format <https://github.com/google/leveldb/blob/main/doc/table_format.md>
  and the benchmark figures in its README
  <https://github.com/google/leveldb/blob/main/README.md>.
* RocksDB wiki: Leveled Compaction
  <https://github.com/facebook/rocksdb/wiki/Leveled-Compaction> (compaction
  score, level targets), Compaction
  <https://github.com/facebook/rocksdb/wiki/Compaction> (leveled versus
  tiered trade-offs), and WAL Recovery Modes
  <https://github.com/facebook/rocksdb/wiki/WAL-Recovery-Modes>.

Where lsmdb deliberately differs from these (MANIFEST as a whole-file
rewrite, a simpler log format, CRC32, no compression, one filter per table)
is listed under "Design decisions".

## Project layout

```
lsmdb/
  fs.py         the file layer: real disk, and a simulated disk that loses power
  wal.py        write-ahead log records, batch encoding, log scanning
  memtable.py   sorted in-memory table with versions
  bloom.py      Bloom filter
  sstable.py    table builder, table reader, block cache
  manifest.py   file metadata, versions, atomic MANIFEST read/write
  db.py         the engine: write path, flush, compaction, reads, snapshots, recovery
  verify.py     offline integrity check
  crashtest.py  crash-recovery harness
  difftest.py   differential test against a dict
  bench.py      benchmarks
  cli.py        command line
tests/          193 tests
examples/       load_stdlib.py: fill a database with the Python standard library
scripts/        reproduce.sh (every number above), memtable_bench.py
docs/           WALKTHROUGH.md (file-by-file explanation), results/ (raw output)
```

## Running the tests

```bash
python -m venv .venv && .venv/bin/pip install -e ".[dev]"
.venv/bin/pytest -q                 # 193 tests, about 25 seconds
.venv/bin/ruff check . && .venv/bin/ruff format --check .
.venv/bin/lsmdb crashtest --seeds 1000 --workers 4
bash scripts/reproduce.sh           # everything in docs/results, about 15 minutes
```

CI runs the tests on Linux and Windows (macOS runs were local) with Python 3.11, 3.12 and
3.13, plus 1,000 crash scenarios and a differential run on each.

## License

MIT
