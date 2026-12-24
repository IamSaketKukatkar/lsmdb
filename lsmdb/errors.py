"""Exceptions raised by lsmdb.

Every expected failure is a subclass of :class:`LsmError`, so callers (and the
command line) can catch one type and print one plain-English line.
"""

from __future__ import annotations


class LsmError(Exception):
    """Base class for every error lsmdb raises on purpose."""


class CorruptionError(LsmError):
    """A file on disk failed a checksum or a structural check.

    ``path`` and ``offset`` say where, so the message is actionable:
    ``000012.sst: block at offset 8192: checksum mismatch``.
    """

    def __init__(self, path: str, detail: str, offset: int | None = None):
        self.path = path
        self.detail = detail
        self.offset = offset
        where = f"{_basename(path)}: "
        if offset is not None:
            where += f"offset {offset}: "
        super().__init__(where + detail)


class DatabaseLockedError(LsmError):
    """Another process (or another DB object) has this directory open."""


class DatabaseClosedError(LsmError):
    """The DB object was used after ``close()``."""


class DatabaseFailedError(LsmError):
    """An earlier write to the log failed; the DB refuses further writes."""


class InvalidArgumentError(LsmError, ValueError):
    """A key, value or option is outside the supported range."""


def _basename(path: str) -> str:
    return path.replace("\\", "/").rsplit("/", 1)[-1]
