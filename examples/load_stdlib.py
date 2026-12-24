"""Load every .py file of Python's own standard library into an lsmdb database.

    python examples/load_stdlib.py ./stdlib-db

Key = the file's path relative to the standard library, value = the file's
bytes. It is a convenient pile of real, public data (a few thousand files,
tens of megabytes) for trying the command line on:

    lsmdb get ./stdlib-db json/decoder.py | head
    lsmdb scan ./stdlib-db --prefix json/ --keys-only
    lsmdb stats ./stdlib-db
"""

from __future__ import annotations

import os
import sys
import sysconfig
import time

from lsmdb import DB, Options, WriteBatch

MAX_FILE_BYTES = 8 * 1024 * 1024


def main() -> int:
    if len(sys.argv) != 2:
        print("usage: python examples/load_stdlib.py DB_DIR", file=sys.stderr)
        return 2
    root = sysconfig.get_paths()["stdlib"]
    started = time.perf_counter()
    files = total = 0
    with DB(sys.argv[1], Options(sync_writes=False)) as db:
        batch = WriteBatch()
        # os.walk does not follow symlinked directories by default.
        for directory, subdirs, names in os.walk(root):
            subdirs[:] = sorted(d for d in subdirs if d not in ("site-packages", "__pycache__"))
            for name in sorted(names):
                path = os.path.join(directory, name)
                if not name.endswith(".py") or os.path.islink(path):
                    continue
                if os.path.getsize(path) > MAX_FILE_BYTES:
                    continue
                with open(path, "rb") as f:
                    data = f.read()
                key = os.path.relpath(path, root).replace(os.sep, "/")
                batch.put(key.encode("utf-8"), data)
                files += 1
                total += len(data)
                if len(batch) >= 100:
                    db.write(batch)
                    batch.clear()
        db.write(batch, sync=True)  # one fsync makes everything above durable
    seconds = time.perf_counter() - started
    print(f"loaded {files:,} files, {total:,} bytes from {root} in {seconds:.2f} s")
    return 0


if __name__ == "__main__":
    sys.exit(main())
