# Walkthrough

How lsmdb works, file by file, in the order a write travels through it,
followed by likely interview questions with honest answers.

## The big picture

```
            put / delete / write(batch)                 get / scan
                     │                                      │
                     ▼                                      ▼
   ┌──────────┐  1. append + fsync   ┌───────────────────────────────────────┐
   │ wal.py   │◄─────────────────────│ db.py  (the engine)                   │
   │ NNN.log  │                      │                                       │
   └──────────┘  2. insert           │  memtable.py   newest data, in memory │
                 ───────────────────►│        │ 3. flush when full           │
                                     │        ▼                              │
   ┌──────────────┐  4. publish      │  sstable.py    level 0  (may overlap) │
   │ manifest.py  │◄─────────────────│        │ 5. compact                   │
   │ MANIFEST     │  (atomic rename) │        ▼                              │
   └──────────────┘                  │                level 1, 2, ... sorted │
                                     └───────────────────────────────────────┘
                                                      │
                          every read and write of a file goes through
                                                      ▼
                         fs.py:  OsFileSystem (real disk)  or
                                 MemFileSystem (simulated disk that can lose power)
```

The most important design choice: **the engine never touches the operating
system directly.** It only calls the small interface in `fs.py`. Swap in
`MemFileSystem` and the exact same engine code runs on a disk that the test
harness can "unplug" at any file operation. That is what makes the
crash-recovery results meaningful: they test the real code, not a model of it.

## 1. `format.py`: shared constants

* `KIND_PUT` and `KIND_DELETE`: every stored entry is one or the other. A
  delete is not an erasure; it is a new entry, a *tombstone*, that says "this
  key was deleted at this point".
* An entry inside the engine is always the tuple `(key, nseq, kind, value)`.
  `nseq` is the **negated** sequence number. Python compares tuples left to
  right, so plain tuple order is "key ascending, then newest first". That is
  the order every part of an LSM tree needs, and it means `heapq.merge`
  works on entries with no custom comparison.
* `check_key` / `check_value`: keys are bytes up to 65,535 long (the length
  is stored in 16 bits); values up to 64 MiB.
* `table_name(12)` gives `000012.sst`; `parse_file_name` is the inverse and
  returns `None` for anything that is not ours, so the engine never deletes
  a file it does not recognise.

## 2. `fs.py`: the file layer

`FileSystem` lists the operations: `create`, `append`, `open_random`,
`read_bytes`, `replace` (atomic rename), `remove`, `truncate`, `sync_dir`,
`lock`. A `WritableFile` has `write`, `sync`, `close`.

**`OsFileSystem`** is the real thing. Details that matter:

* Files are opened unbuffered. Each `write()` is one system call, so a
  killed *process* never loses data it was told was written; only a power
  cut can, and only if `sync()` was not called.
* `sync()` is `os.fsync`. On macOS, `fsync` does not flush the drive's own
  cache; `full_fsync=True` uses `F_FULLFSYNC`, which does and is far slower.
* `sync_dir()` fsyncs the directory so that a new file name or a rename
  survives a power cut. Windows does not allow that call and NTFS journals
  metadata itself, so there it does nothing.
* `lock()` uses `fcntl.flock` on POSIX and `msvcrt.locking` on Windows. Both
  are released by the OS if the process dies, so a crash never leaves a
  stale lock.

**`MemFileSystem`** is a disk made of Python objects that models a power cut:

* Each file has `data` (what a read sees now) and `durable` (what was there
  at the last `sync()`).
* The directory has the current names, the names as of the last
  `sync_dir()`, and an ordered list of creates/renames/deletes since then.
* `crash_after(n)` arms a power cut: the n-th mutating operation raises
  `SimulatedCrash` (if it is a `write`, a random prefix of the bytes lands
  first), and every later call fails too, like a dead machine.
* `crash()` applies the damage: a random *prefix* of the un-synced directory
  operations survives, each file keeps its synced bytes plus a random-length
  prefix of the un-synced tail, and sometimes one bit in that surviving
  tail is flipped. Then the "machine" is back up.
* `strict_open_files` refuses to delete or rename a file that is still
  open. That is a Windows rule; enforcing it in the simulator on every OS
  caught handle leaks without needing a Windows machine.
* `SimulatedCrash` derives from `BaseException`, so no `except Exception`
  in the engine can accidentally "survive" a power cut.

This model is deliberately stricter than, say, ext4: a freshly created file
can vanish even though its contents were fsynced, if the directory was not.

## 3. `wal.py`: the write-ahead log

* Record layout: `crc32 (4) | length (4) | payload`. The CRC covers the
  length and the payload, so a damaged length cannot pass.
* `encode_batch` / `decode_batch`: the payload is one *batch*: first
  sequence number, operation count, then `kind | key length | value length |
  key | value` per operation. A batch is one record, so it is atomic: either
  the whole record passes its CRC or none of it is applied.
* `WalWriter.add_record(payload, sync)`: one `write()` call per record,
  then `fsync` if asked.
* `scan_wal(data)`: walks the file and stops at the first record that is
  incomplete or fails its CRC. It reports `good_bytes` (how far the file is
  valid) and `torn_tail` (true when the bad record reaches the end of the
  file, the signature of a crash mid-write).

## 4. `memtable.py`: recent writes in memory

A `dict` from key to that key's list of `(seq, kind, value)` versions, plus a
`list` of distinct keys kept sorted with `bisect.insort`.

* `add` appends a version; for a new key it also inserts into the sorted list.
* `get(key, snapshot_seq)` walks the version list from the newest end and
  returns the first one at or below the snapshot.
* `iter_from(start)` yields entries in engine order. It never holds an index
  into the list across a `yield`: it takes a chunk of 256 keys, yields them,
  then finds its place again with `bisect_right(last key)`. So a writer may
  insert keys while a scan is running and the scan neither skips nor repeats.

Why a sorted list and not a skip list is answered with a measurement in the
README ("Design decisions").

## 5. `bloom.py`: the Bloom filter

* `BloomFilter.build(keys, bits_per_key)`: allocates `n * bits_per_key`
  bits, picks `k = round(bits_per_key * ln 2)` probes, and for each key sets
  `k` bits.
* The `k` positions come from double hashing: `h1 + i*h2 mod m`, where `h1`
  and `h2` are the two 64-bit halves of one BLAKE2b digest. `h2` is forced
  odd so the probes do not collapse onto one position.
* `may_contain(key)`: if any of the `k` bits is 0 the key is definitely
  absent. `may_contain_hashed(h1, h2)` is the same with the hash already
  computed, so one `get` hashes the key once however many tables it asks.
* `theoretical_fpr(n, m, k)` is the textbook `(1 - e^(-kn/m))^k`, used by
  the benchmark to compare with what was measured.

## 6. `sstable.py`: tables on disk

`TableBuilder` writes a file; `TableReader` reads one. Layout: data blocks,
one Bloom filter block, one index block, a 44-byte footer. Every block and
the footer end in a CRC32.

* `TableBuilder.add` appends an entry to the current block. A block is only
  cut when the key changes, so all versions of a key share a block.
* `finish()` writes the filter, the index (each block's last key, offset and
  size), the footer, then `fsync` and `close`. It returns the facts the
  MANIFEST needs: size, entry count, smallest and largest key, sequence range.
* `TableReader.__init__` reads and checks the footer, filter and index and
  keeps them in memory. Data blocks are read on demand.
* `_read_block` checks the CRC of every block it reads from disk and raises
  `CorruptionError(path, "block checksum mismatch", offset)` on a mismatch.
* `get(key, snapshot_seq)`: binary-search the index for the first block
  whose last key is `>= key`, decode that one block (or take it from the
  cache), binary-search inside it. It returns `None` (key not in this
  table), `(kind, value)`, or the marker `KIND_TOO_NEW` (the key is here but
  only in versions newer than the snapshot, keep looking in older tables).
* `iter_from(start)` yields entries from a starting key to the end of the
  file, block by block.
* `BlockCache` is an LRU cache of decoded blocks shared by all tables.

## 7. `manifest.py`: which files are alive

* `FileMeta` describes one live table. `Version` is an immutable list of
  levels of `FileMeta`. Level 0 is ordered oldest to newest; deeper levels
  are sorted by key and must not overlap, so `file_for_key` is one binary
  search.
* `ManifestState` is everything that is stored: the levels, the next file
  number, the last sequence number, `log_number` (logs below it are fully
  flushed), the compaction pointers, and lifetime counters.
* `write_manifest`: write `MANIFEST.tmp`, fsync it, rename it over
  `MANIFEST`, fsync the directory. After a crash there is either the old
  complete file or the new complete file.
* `decode_manifest` checks the header line, the length and the CRC, then
  validates every field. A MANIFEST with a valid checksum but nonsense
  content is still refused.

## 8. `db.py`: the engine

**Opening (`_recover`)**

1. Read the MANIFEST (or create an empty one for a new directory). If there
   is no MANIFEST but there are table or log files, refuse to start rather
   than pretend the database is empty.
2. Check every listed table exists at the recorded size.
3. Delete leftovers: tables the MANIFEST does not list, logs older than
   `log_number`, a stray `MANIFEST.tmp`.
4. Replay the logs in order into a fresh memtable, stopping at the first
   bad record.
5. Cut a torn tail off the newest log, fsync that cut, and keep appending
   to the same file.

**Writing (`_write`)**: under the lock, encode the batch, append it to the
log (fsync by default), insert into the memtable, and only then move
`_last_seq` forward. Readers use `_last_seq` as "now", so a batch becomes
visible all at once. If the log write fails, the engine refuses further
writes: the log may end in half a record and appending after it would bury
good records behind garbage.

**Flushing (`_flush_inner`)**: fsync the current log, create a new log,
write the memtable as a level-0 table (fsynced), then one MANIFEST rewrite
both adds the table and sets `log_number` to the new log. Only after that is
the old log deleted. A crash anywhere in between leaves a state the next
open handles: before the MANIFEST rewrite the old log is still authoritative
and the half-made table is a leftover; after it, the table is authoritative
and the old log is a leftover.

**Reading (`get`)**: pin the current memtable, version and sequence under
the lock, release it, then search: memtable, level-0 tables newest first,
then at most one table per deeper level. Each table's Bloom filter is asked
first. The first hit wins because upper levels always hold newer data.

**Scanning (`scan` / `_scan`)**: build one sorted iterator per source
(memtable, each level-0 table, each deeper level as a chain of its tables)
and merge them with `heapq.merge`. Walking the merged stream: skip entries
newer than the snapshot, take the first remaining entry of each key, and
yield it unless it is a tombstone.

**Snapshots**: a `Snapshot` is just a sequence number that is registered
while alive. A `ScanIterator` additionally holds a reference on the
`Version` it started with. Table files are deleted only when no pinned
version lists them (`_delete_obsolete_files`), so a scan keeps reading its
files even if a compaction has replaced them in the meantime.

**Compaction**

* `_pick_compaction` scores each level: level 0 by file count over the
  trigger (4), deeper levels by total bytes over their budget (10 MiB for
  level 1, ten times more per level). The highest score at or above 1 wins.
  Level 0 contributes all its tables; a deeper level contributes one table,
  chosen round-robin through the key space. The overlapping tables of the
  next level join in.
* If nothing in the next level overlaps, the tables are simply re-labelled
  one level down (a *trivial move*); nothing is rewritten.
* `_merge_tables` merges the inputs with `heapq.merge`, passes them through
  `compaction_filter`, and `_build_tables` writes the survivors into new
  tables of about 2 MiB, never splitting one key across two files.
* `compaction_filter` is the rule that decides what may be dropped:
  a version is dropped if a newer version of the same key exists that every
  reader can already see; a tombstone is dropped only if, in addition, no
  deeper level has a table whose range covers the key.
* `_install_compaction` publishes the result with one MANIFEST rewrite, and
  only then are the input files eligible for deletion.
* `compact()` is a manual major compaction: flush, then merge everything
  into the deepest level in use.

**Locks**: `_lock` guards in-memory state; `_compaction_mutex` makes
compactions one at a time. A compaction merges without holding `_lock`. With
`background_compaction=True` a helper thread runs compactions; by default
they run inline in the writer, which keeps every run deterministic.

## 9. `verify.py`: offline check

`verify_db` takes the directory lock, reads the MANIFEST, then reads every
block of every live table and every record of every live log, checking
checksums, key order, key ranges and entry counts against the MANIFEST, the
no-overlap rule for levels 1+, and that each table's Bloom filter accepts
every key the table holds. It never writes. Problems are lines such as
`000012.sst: offset 8192: block checksum mismatch`.

## 10. `crashtest.py`: the crash-recovery harness

`run_scenario(seed)` builds everything from the seed: engine options (tiny
thresholds so a few hundred writes reach several levels), the key space, the
workload, where the power is cut, and what the simulated disk loses.

`_CrashScenario` keeps three things: `base` (the state confirmed after the
last restart), `log` (this round's writes, in order), and two counters,
`acked` (how many returned) and `durable` (how many were acknowledged with
fsync). After each restart `_check_after_restart` reads the whole database
and looks for a `k` between `durable` and `len(log)` such that the contents
equal `base` plus the first `k` writes. If no such `k` exists, that is a
violation, and `_describe_difference` puts it in words: "acknowledged write
lost", "deleted key came back", or "phantom value".

`_bitrot_scenario` flips one bit in a table or a log and checks that the
damage is either detected or harmless, never silently returned.

## 11. `difftest.py`: differential testing

Drives the engine and a `dict` with the same random operations (including
snapshots, long-lived scans, flushes, compactions and reopen) and compares
every answer. No crashes here; this is for logic bugs.

## 12. `bench.py` and `cli.py`

`bench.py` runs `db_bench`-style workloads on the real disk and computes
write amplification from the engine's own counters. `cli.py` is argparse
plus one function per command; `main()` maps every expected failure to one
line on stderr and an exit code (see the README).

## Five interview questions

**1. Why an LSM tree instead of a B-tree?**

A B-tree updates pages in place, so a random write costs a random disk
write (plus a log write). An LSM tree turns every write into two sequential
appends: one to the log and, later, one when the memtable is flushed. The
price is paid elsewhere: a read may have to look in several tables, and
background compaction rewrites data several times (write amplification; I
measured it, it is in the README). So LSM trees suit write-heavy workloads,
and B-trees suit read-heavy ones with in-place updates. The original paper
says the same: it is "most useful in applications where index inserts are
more common than finds that retrieve the entries".

**2. A write returned successfully and then the power failed. Why is it
still there?**

Because before returning, the engine appended the batch to the log and
called `fsync` on it. On restart it replays the log into a new memtable. If
the memtable had already been flushed, the table file was fsynced and the
MANIFEST naming it was fsynced and atomically renamed *before* the log was
deleted. Two caveats I would raise myself: on macOS plain `fsync` does not
flush the drive cache (hence the `full_fsync` option), and with
`sync=False` the guarantee is only "a prefix of your writes survives".

**3. Why can't compaction just throw tombstones away?**

Because an older value for that key may still sit in a deeper level that
this compaction did not read. Drop the tombstone and the next read finds
that old value: the deleted key comes back. A tombstone may only be dropped
when no deeper level has a table covering the key. This is one of my
planted bugs (`drop-tombstones`), and both harnesses catch it.

**4. How do you know the crash test is not just passing everything?**

Three ways. It caught four deliberately planted bugs, each on many seeds
(numbers in the README). It caught a real durability bug in my own
recovery code while I was building it (also in the README). And the
simulated disk is stricter
than real ones: it loses un-synced directory entries and flips bits in torn
tails, so it explores failures I could not produce on my laptop.

**5. What would you change to make this production-grade?**

Honestly, a lot. A flush blocks writers because it runs under the main
lock; real engines flush an immutable memtable in the background. The
MANIFEST is rewritten in full on every change; LevelDB appends small edits.
Blocks have no prefix compression and no compression at all. There is one
compaction at a time and no rate limiting. All table readers stay open, so
a large database would hit the file-descriptor limit. And it is Python: the
interpreter costs 10 to 100 times what C++ does per operation. The parts I
would keep are the file-layer seam and the two test harnesses; those are
what let me trust the rest.
