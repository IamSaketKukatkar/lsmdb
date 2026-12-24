"""Constants, limits and file naming shared by every module.

An *entry* inside the engine is always the tuple ``(key, nseq, kind, value)``
where ``nseq`` is the **negated** sequence number. Storing it negated means
Python's ordinary tuple ordering is exactly the order an LSM tree needs:
keys ascending, and for one key the newest version (highest sequence) first.
Sequence numbers are unique, so a comparison never looks past ``nseq``.
"""

from __future__ import annotations

import re

from .errors import InvalidArgumentError

KIND_DELETE = 0  # a tombstone: "this key was deleted at this sequence"
KIND_PUT = 1
# Not stored anywhere. A table lookup returns it to say "this table has the
# key, but only in versions newer than your snapshot; keep looking deeper".
KIND_TOO_NEW = 2

MAX_KEY_BYTES = 0xFFFF  # key length is stored in 16 bits
MAX_VALUE_BYTES = 64 * 1024 * 1024  # sanity cap; also bounds one WAL record
MAX_SEQUENCE = (1 << 56) - 1  # sequence shares a 64-bit word with the kind

MANIFEST_NAME = "MANIFEST"
MANIFEST_TMP_NAME = "MANIFEST.tmp"
LOCK_NAME = "LOCK"

Entry = tuple[bytes, int, int, bytes]

_FILE_RE = re.compile(r"^(\d{6,})\.(sst|log)$")


def table_name(number: int) -> str:
    return f"{number:06d}.sst"


def wal_name(number: int) -> str:
    return f"{number:06d}.log"


def parse_file_name(name: str) -> tuple[int, str] | None:
    """``"000012.sst"`` -> ``(12, "sst")``; anything else -> ``None``."""
    m = _FILE_RE.match(name)
    if m is None:
        return None
    return int(m.group(1)), m.group(2)


def check_key(key: object) -> bytes:
    if not isinstance(key, (bytes, bytearray)):
        raise InvalidArgumentError(f"key must be bytes, not {type(key).__name__}")
    if len(key) > MAX_KEY_BYTES:
        raise InvalidArgumentError(f"key is {len(key)} bytes; the limit is {MAX_KEY_BYTES}")
    return bytes(key)


def check_value(value: object) -> bytes:
    if not isinstance(value, (bytes, bytearray)):
        raise InvalidArgumentError(f"value must be bytes, not {type(value).__name__}")
    if len(value) > MAX_VALUE_BYTES:
        raise InvalidArgumentError(f"value is {len(value)} bytes; the limit is {MAX_VALUE_BYTES}")
    return bytes(value)
