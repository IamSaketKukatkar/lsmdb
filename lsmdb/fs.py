"""The file layer: every byte lsmdb reads or writes goes through here.

There are two implementations of the same small interface:

* :class:`OsFileSystem` talks to the real operating system.
* :class:`MemFileSystem` keeps files in memory and models what a real disk
  does at a power cut. It tracks, for every file, which bytes have been
  ``fsync``-ed, and for the directory, which creates/renames/deletes have
  been made durable by an ``fsync`` of the directory. ``crash()`` throws away
  everything else. It can also be told to "pull the plug" after N write
  operations, which is how the crash-recovery harness kills the engine at a
  random point without real processes, signals or timing.

Because the engine only ever sees this interface, the code that is tested
under simulated crashes is the same code that runs on a real disk.
"""

from __future__ import annotations

import os
import random
import sys
import threading

from .errors import DatabaseLockedError

__all__ = [
    "FileSystem",
    "MemFileSystem",
    "OsFileSystem",
    "RandomAccessFile",
    "SimulatedCrash",
    "WritableFile",
]


class SimulatedCrash(BaseException):
    """Raised by :class:`MemFileSystem` when the simulated machine loses power.

    It derives from ``BaseException`` on purpose: no ``except Exception`` or
    ``except OSError`` inside the engine may swallow it, exactly as no code
    gets to run after a real power cut.
    """


class WritableFile:
    """An append-only file handle."""

    def write(self, data: bytes) -> None:
        raise NotImplementedError

    def sync(self) -> None:
        """Make everything written so far survive a power cut."""
        raise NotImplementedError

    def close(self) -> None:
        raise NotImplementedError


class RandomAccessFile:
    """A read-only handle that can read any byte range."""

    def read_at(self, offset: int, n: int) -> bytes:
        raise NotImplementedError

    def size(self) -> int:
        raise NotImplementedError

    def close(self) -> None:
        raise NotImplementedError


class FileSystem:
    """The operations the engine needs. Paths are plain strings."""

    def join(self, directory: str, name: str) -> str:
        return os.path.join(directory, name)

    def create(self, path: str) -> WritableFile:
        """Create (or truncate) ``path`` for appending."""
        raise NotImplementedError

    def append(self, path: str) -> WritableFile:
        """Open an existing file to append at its end."""
        raise NotImplementedError

    def open_random(self, path: str) -> RandomAccessFile:
        raise NotImplementedError

    def read_bytes(self, path: str) -> bytes:
        raise NotImplementedError

    def replace(self, src: str, dst: str) -> None:
        """Atomically rename ``src`` over ``dst``."""
        raise NotImplementedError

    def remove(self, path: str) -> None:
        raise NotImplementedError

    def truncate(self, path: str, size: int) -> None:
        raise NotImplementedError

    def exists(self, path: str) -> bool:
        raise NotImplementedError

    def isdir(self, path: str) -> bool:
        raise NotImplementedError

    def file_size(self, path: str) -> int:
        raise NotImplementedError

    def listdir(self, directory: str) -> list[str]:
        raise NotImplementedError

    def makedirs(self, directory: str) -> None:
        raise NotImplementedError

    def sync_dir(self, directory: str) -> None:
        """Make creates, renames and deletes in ``directory`` durable."""
        raise NotImplementedError

    def lock(self, path: str) -> object:
        """Take an exclusive lock; raise DatabaseLockedError if already held."""
        raise NotImplementedError

    def unlock(self, handle: object) -> None:
        raise NotImplementedError


# --------------------------------------------------------------------------
# Real operating system
# --------------------------------------------------------------------------


class _OsWritableFile(WritableFile):
    def __init__(self, path: str, mode: str, full_fsync: bool):
        # buffering=0: every write() is one system call, so a killed process
        # never loses bytes that were handed to write(). Only a power cut can
        # lose them, and only if sync() was not called.
        self._f = open(path, mode, buffering=0)  # noqa: SIM115 - closed in close()
        self._full_fsync = full_fsync

    def write(self, data: bytes) -> None:
        view = memoryview(data)
        while view:
            n = self._f.write(view)
            view = view[n:]

    def sync(self) -> None:
        fd = self._f.fileno()
        if self._full_fsync:
            import fcntl  # only reached on macOS, see OsFileSystem.__init__

            fcntl.fcntl(fd, fcntl.F_FULLFSYNC)
        else:
            os.fsync(fd)

    def close(self) -> None:
        self._f.close()


class _OsRandomAccessFile(RandomAccessFile):
    def __init__(self, path: str):
        self._f = open(path, "rb", buffering=0)  # noqa: SIM115 - closed in close()
        self._size = os.fstat(self._f.fileno()).st_size
        self._pread = getattr(os, "pread", None)  # not available on Windows
        self._lock = threading.Lock()

    def read_at(self, offset: int, n: int) -> bytes:
        if self._pread is not None:
            return self._pread(self._f.fileno(), n, offset)
        with self._lock:
            self._f.seek(offset)
            return self._f.read(n)

    def size(self) -> int:
        return self._size

    def close(self) -> None:
        self._f.close()


class OsFileSystem(FileSystem):
    """The real disk.

    ``full_fsync=True`` uses ``F_FULLFSYNC`` on macOS, which also flushes the
    drive's own write cache. Plain ``fsync`` on macOS does not, so it is fast
    but does not survive every power cut. On other systems the flag is ignored.
    """

    def __init__(self, full_fsync: bool = False):
        self._full_fsync = bool(full_fsync) and sys.platform == "darwin"

    def create(self, path: str) -> WritableFile:
        return _OsWritableFile(path, "wb", self._full_fsync)

    def append(self, path: str) -> WritableFile:
        return _OsWritableFile(path, "ab", self._full_fsync)

    def open_random(self, path: str) -> RandomAccessFile:
        return _OsRandomAccessFile(path)

    def read_bytes(self, path: str) -> bytes:
        with open(path, "rb") as f:
            return f.read()

    def replace(self, src: str, dst: str) -> None:
        os.replace(src, dst)

    def remove(self, path: str) -> None:
        os.remove(path)

    def truncate(self, path: str, size: int) -> None:
        os.truncate(path, size)

    def exists(self, path: str) -> bool:
        return os.path.exists(path)

    def isdir(self, path: str) -> bool:
        return os.path.isdir(path)

    def file_size(self, path: str) -> int:
        return os.path.getsize(path)

    def listdir(self, directory: str) -> list[str]:
        return os.listdir(directory)

    def makedirs(self, directory: str) -> None:
        os.makedirs(directory, exist_ok=True)

    def sync_dir(self, directory: str) -> None:
        # Windows does not allow opening a directory to fsync it; NTFS
        # journals metadata itself, so there is nothing for us to call.
        if os.name == "nt":
            return
        fd = os.open(directory, os.O_RDONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)

    def lock(self, path: str) -> object:
        f = open(path, "a+b")  # noqa: SIM115 - held open for the life of the lock
        try:
            if os.name == "nt":
                import msvcrt

                f.seek(0)
                msvcrt.locking(f.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl

                fcntl.flock(f.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as e:
            f.close()
            raise DatabaseLockedError(
                f"{os.path.dirname(path) or '.'} is already open in another process"
            ) from e
        return f

    def unlock(self, handle: object) -> None:
        f = handle
        try:
            if os.name == "nt":
                import msvcrt

                f.seek(0)
                msvcrt.locking(f.fileno(), msvcrt.LK_UNLCK, 1)
            # On POSIX, closing the descriptor releases the flock.
        except OSError:
            pass
        finally:
            f.close()


# --------------------------------------------------------------------------
# In-memory file system with power-cut simulation
# --------------------------------------------------------------------------


class _Inode:
    """One file's bytes: what is in the page cache and what is on the platter."""

    __slots__ = ("data", "durable", "open_handles")

    def __init__(self) -> None:
        self.data = bytearray()  # what a read() sees right now
        self.durable = b""  # what was there at the last fsync
        self.open_handles = 0


class _MemWritableFile(WritableFile):
    def __init__(self, fs: MemFileSystem, inode: _Inode):
        self._fs = fs
        self._inode = inode
        self._gen = fs.generation
        self._closed = False
        inode.open_handles += 1

    def write(self, data: bytes) -> None:
        self._fs._check_alive(self._gen)
        try:
            self._fs._tick()
        except SimulatedCrash:
            # The plug was pulled part-way through this write: some prefix of
            # the bytes made it into the page cache.
            cut = self._fs._rng.randint(0, len(data))
            self._inode.data += data[:cut]
            raise
        self._inode.data += data
        self._fs.bytes_written += len(data)

    def sync(self) -> None:
        self._fs._check_alive(self._gen)
        self._fs._tick()
        self._inode.durable = bytes(self._inode.data)
        self._fs.sync_calls += 1

    def close(self) -> None:
        if not self._closed:
            self._closed = True
            if self._gen == self._fs.generation:
                self._inode.open_handles -= 1


class _MemRandomAccessFile(RandomAccessFile):
    def __init__(self, fs: MemFileSystem, inode: _Inode):
        self._fs = fs
        self._inode = inode
        self._gen = fs.generation
        self._closed = False
        inode.open_handles += 1

    def read_at(self, offset: int, n: int) -> bytes:
        self._fs._check_alive(self._gen)
        return bytes(self._inode.data[offset : offset + n])

    def size(self) -> int:
        return len(self._inode.data)

    def close(self) -> None:
        if not self._closed:
            self._closed = True
            if self._gen == self._fs.generation:
                self._inode.open_handles -= 1


class MemFileSystem(FileSystem):
    """An in-memory disk that can lose power.

    The model, which is deliberately stricter than most real file systems:

    * Bytes written to a file are only guaranteed after ``sync()`` on that
      file. At a crash, the un-synced tail of each file keeps a random-length
      prefix (possibly none, possibly all), and with ``garbage=True`` a byte
      in that surviving un-synced part may be flipped. Real disks do both.
    * A new file name, a rename and a delete are only guaranteed after
      ``sync_dir()``. At a crash, a random *prefix* of the directory changes
      made since the last ``sync_dir()`` survives (metadata journals keep
      order), the rest are undone. So a deleted file can come back and a
      freshly created file can vanish, even if its bytes were synced.
    * ``strict_open_files=True`` copies a Windows rule on every platform: a
      file that is still open cannot be deleted or replaced.

    ``crash_after(n)`` arms the power cut: the n-th mutating operation from
    now raises :class:`SimulatedCrash` and every later call fails too, until
    ``crash()`` applies the data loss and brings the "machine" back up.

    Everything random comes from the ``seed``, so a scenario replays exactly.
    """

    def __init__(self, seed: int = 0, *, garbage: bool = True, strict_open_files: bool = True):
        self._rng = random.Random(seed)
        self._files: dict[str, _Inode] = {}
        self._durable_files: dict[str, _Inode] = {}
        self._pending_dir_ops: list[tuple[str, str, object]] = []
        self._dirs: set[str] = set()
        self._locks: set[str] = set()
        self._garbage = garbage
        self._strict = strict_open_files
        self._crash_at: int | None = None
        self._down = False
        self._lose_all = False
        self.generation = 0
        self.ops = 0  # mutating operations so far (the crash clock)
        self.bytes_written = 0
        self.sync_calls = 0
        self.crashes = 0

    # ----- crash control -------------------------------------------------

    def crash_after(self, n: int | None) -> None:
        """Pull the plug on the n-th mutating operation from now (None = never)."""
        self._crash_at = None if n is None else self.ops + max(1, n)

    def _tick(self) -> None:
        if self._down:
            raise SimulatedCrash("the machine is down")
        self.ops += 1
        if self._crash_at is not None and self.ops >= self._crash_at:
            self._down = True
            raise SimulatedCrash(f"power cut at file operation {self.ops}")

    def _check_alive(self, gen: int | None = None) -> None:
        if self._down:
            raise SimulatedCrash("the machine is down")
        if gen is not None and gen != self.generation:
            raise SimulatedCrash("file handle is from before the crash")

    def crash(self, *, lose_all_unsynced: bool = False) -> None:
        """Apply the power cut: drop what was not made durable, then reboot.

        ``lose_all_unsynced=True`` is the deterministic worst case, handy in
        unit tests: nothing that was not fsync-ed survives.
        """
        rng = self._rng
        self._lose_all = lose_all_unsynced
        # 1. Directory: keep a random prefix of the un-synced changes.
        names = dict(self._durable_files)
        pending = self._pending_dir_ops
        keep = self._biased_cut(len(pending))
        for op, path, arg in pending[:keep]:
            if op == "create":
                names[path] = arg  # type: ignore[assignment]
            elif op == "remove":
                names.pop(path, None)
            elif op == "replace":
                inode = names.pop(path, None)
                if inode is not None:
                    names[str(arg)] = inode
        # 2. File contents: synced bytes stay, the rest is a gamble.
        seen: set[int] = set()
        for path in sorted(names):  # sorted: keeps the random draws repeatable
            inode = names[path]
            if id(inode) in seen:
                continue
            seen.add(id(inode))
            durable = inode.durable
            current = bytes(inode.data)
            if current[: len(durable)] == durable:
                extra = len(current) - len(durable)
                kept = self._biased_cut(extra)
                survived = bytearray(current[: len(durable) + kept])
                if kept and self._garbage and rng.random() < 0.3:
                    i = len(durable) + rng.randrange(kept)
                    survived[i] ^= 1 << rng.randrange(8)
                content = bytes(survived)
            else:
                # Truncated or rewritten since the last sync: either image.
                content = durable if lose_all_unsynced or rng.random() < 0.5 else current
            inode.data = bytearray(content)
            inode.durable = content
            inode.open_handles = 0
        self._files = names
        self._durable_files = dict(names)
        self._pending_dir_ops = []
        self._locks.clear()
        self._crash_at = None
        self._down = False
        self.generation += 1
        self.crashes += 1

    def _biased_cut(self, n: int) -> int:
        """How much of n un-synced things survive: often none, often all."""
        if n == 0 or self._lose_all:
            return 0
        r = self._rng.random()
        if r < 0.4:
            return 0
        if r < 0.6:
            return n
        return self._rng.randint(0, n)

    # ----- test helpers --------------------------------------------------

    def flip_bit(self, path: str, offset: int, bit: int = 0) -> None:
        """Silently damage one bit, as a failing disk would ("bit rot")."""
        inode = self._files[path]
        inode.data[offset] ^= 1 << bit
        inode.durable = bytes(inode.data)

    def overwrite(self, path: str, data: bytes) -> None:
        """Replace a file's contents behind the engine's back (tests only)."""
        inode = self._files.setdefault(path, _Inode())
        inode.data = bytearray(data)
        inode.durable = bytes(data)
        self._durable_files[path] = inode

    # ----- FileSystem interface -----------------------------------------

    def join(self, directory: str, name: str) -> str:
        # Always "/", so a simulated path is the same string on every OS.
        return f"{directory}/{name}"

    def create(self, path: str) -> WritableFile:
        self._check_alive()
        self._require_dir(path)
        old = self._files.get(path)
        if old is not None and self._strict and old.open_handles:
            raise PermissionError(f"cannot overwrite open file: {path}")
        self._tick()
        inode = _Inode()
        self._files[path] = inode
        self._pending_dir_ops.append(("create", path, inode))
        return _MemWritableFile(self, inode)

    def append(self, path: str) -> WritableFile:
        self._check_alive()
        return _MemWritableFile(self, self._get(path))

    def open_random(self, path: str) -> RandomAccessFile:
        self._check_alive()
        return _MemRandomAccessFile(self, self._get(path))

    def read_bytes(self, path: str) -> bytes:
        self._check_alive()
        return bytes(self._get(path).data)

    def replace(self, src: str, dst: str) -> None:
        self._check_alive()
        inode = self._get(src)
        target = self._files.get(dst)
        if self._strict and (inode.open_handles or (target and target.open_handles)):
            raise PermissionError(f"cannot rename over or from an open file: {src} -> {dst}")
        self._tick()
        del self._files[src]
        self._files[dst] = inode
        self._pending_dir_ops.append(("replace", src, dst))

    def remove(self, path: str) -> None:
        self._check_alive()
        inode = self._get(path)
        if self._strict and inode.open_handles:
            raise PermissionError(f"cannot delete open file: {path}")
        self._tick()
        del self._files[path]
        self._pending_dir_ops.append(("remove", path, None))

    def truncate(self, path: str, size: int) -> None:
        self._check_alive()
        inode = self._get(path)
        self._tick()
        del inode.data[size:]

    def exists(self, path: str) -> bool:
        self._check_alive()
        return path in self._files or path in self._dirs

    def isdir(self, path: str) -> bool:
        self._check_alive()
        return path in self._dirs

    def file_size(self, path: str) -> int:
        self._check_alive()
        return len(self._get(path).data)

    def listdir(self, directory: str) -> list[str]:
        self._check_alive()
        if directory not in self._dirs:
            raise FileNotFoundError(directory)
        return sorted(_split(p)[1] for p in self._files if _split(p)[0] == directory)

    def makedirs(self, directory: str) -> None:
        self._check_alive()
        # Directories themselves are treated as durable once made; the engine
        # uses exactly one and the interesting failures are inside it.
        self._dirs.add(directory)

    def sync_dir(self, directory: str) -> None:
        self._check_alive()
        self._tick()
        self._durable_files = dict(self._files)
        self._pending_dir_ops = []
        self.sync_calls += 1

    def lock(self, path: str) -> object:
        self._check_alive()
        if path in self._locks:
            raise DatabaseLockedError(
                f"{_split(path)[0] or '.'} is already open by another DB object"
            )
        self._locks.add(path)
        return path

    def unlock(self, handle: object) -> None:
        self._locks.discard(str(handle))

    # ----- internals -----------------------------------------------------

    def _get(self, path: str) -> _Inode:
        try:
            return self._files[path]
        except KeyError:
            raise FileNotFoundError(path) from None

    def _require_dir(self, path: str) -> None:
        if _split(path)[0] not in self._dirs:
            raise FileNotFoundError(_split(path)[0])


def _split(path: str) -> tuple[str, str]:
    """``"/db/000001.sst"`` -> ``("/db", "000001.sst")`` on every platform."""
    directory, _, name = path.rpartition("/")
    return directory, name
