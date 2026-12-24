# Changelog

## 0.1.0 (2026-12-24)

First release.

* Storage engine: write-ahead log with CRC32-checked records and fsync,
  sorted memtable, immutable SSTables with a block index and a Bloom filter,
  tombstones, leveled compaction with trivial moves, atomic MANIFEST,
  snapshots, range scans through a merging iterator, block cache.
* Recovery: log replay, torn final record tolerated, damaged blocks and
  records reported with file name and offset, leftover files from a crash
  removed at open, `point-in-time` and `strict` log recovery modes.
* File layer with two implementations: the real disk, and an in-memory disk
  that models un-synced data loss, directory durability and torn writes.
* `lsmdb crashtest`: seeded crash-recovery harness checked against an
  in-memory model. `lsmdb difftest`: differential test against a dict.
  Four planted bugs to prove both harnesses can fail.
* `lsmdb bench`: throughput, measured Bloom filter false-positive rate
  against theory, write and space amplification.
* Command line: `put`, `get`, `delete`, `scan`, `compact`, `stats`, `verify`,
  `bench`, `crashtest`, `difftest`.
