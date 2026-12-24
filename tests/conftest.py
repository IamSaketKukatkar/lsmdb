import pytest

from lsmdb import Options
from lsmdb.fs import MemFileSystem

DB_PATH = "/db"


@pytest.fixture
def memfs():
    return MemFileSystem(seed=1)


@pytest.fixture
def small():
    """Thresholds small enough that a few hundred writes reach several levels."""
    return Options(
        memtable_bytes=2000,
        block_size=256,
        target_file_bytes=1500,
        level1_bytes=4000,
        l0_compaction_trigger=3,
        level_multiplier=4,
        num_levels=5,
    )
