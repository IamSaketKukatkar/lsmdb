#!/usr/bin/env bash
# Re-run every number quoted in the README. Results land in docs/results/.
# Takes roughly 15 minutes on a 10-core laptop. Run from an activated venv
# (or with .venv/bin on PATH) after `pip install -e ".[dev]"`.
set -euo pipefail
cd "$(dirname "$0")/.."
out=docs/results
mkdir -p "$out"
workers="${WORKERS:-8}"

# 1. Crash-recovery harness: the real engine, then each planted bug.
#    A run that finds violations exits 1, which is the expected result for
#    the planted bugs, hence "|| true".
lsmdb crashtest --seeds 20000 --workers "$workers" --json --out "$out/crashtest-none.json"
for bug in skip-wal-fsync skip-sst-fsync skip-crc drop-tombstones; do
  lsmdb crashtest --seeds 20000 --workers "$workers" --bug "$bug" \
    --json --out "$out/crashtest-$bug.json" || true
done

# 2. Differential test against a dict model: 200 sequences of 20,000 operations.
lsmdb difftest --seeds 200 --ops 20000 --workers "$workers" --json --out "$out/difftest-none.json"
lsmdb difftest --seeds 200 --ops 20000 --workers "$workers" --bug drop-tombstones \
  --json --out "$out/difftest-drop-tombstones.json" || true

# 3. Benchmarks on the real file system (one process, nothing else running).
lsmdb bench --num 1000000 --json --out "$out/bench-1m.json"
lsmdb bench --num 200000 --sync-ops 300 --full-fsync --json --out "$out/bench-200k-fullfsync.json"
for name in bench-1m bench-200k-fullfsync; do
  python -c "import json,sys; from lsmdb.bench import format_report; print(format_report(json.load(open(sys.argv[1], encoding='utf-8'))))" \
    "$out/$name.json" > "$out/$name.txt"
done

# 4. The memtable data-structure comparison.
python scripts/memtable_bench.py > "$out/memtable-bench.txt"

echo "done; see $out/"
