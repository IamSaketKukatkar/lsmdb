"""lsmdb: an LSM-tree key-value storage engine in standard-library Python."""

from .db import DB, Options, ScanIterator, Snapshot, WriteBatch, prefix_end
from .errors import (
    CorruptionError,
    DatabaseClosedError,
    DatabaseFailedError,
    DatabaseLockedError,
    InvalidArgumentError,
    LsmError,
)
from .verify import verify_db

__version__ = "0.1.0"

__all__ = [
    "DB",
    "CorruptionError",
    "DatabaseClosedError",
    "DatabaseFailedError",
    "DatabaseLockedError",
    "InvalidArgumentError",
    "LsmError",
    "Options",
    "ScanIterator",
    "Snapshot",
    "WriteBatch",
    "__version__",
    "prefix_end",
    "verify_db",
]
