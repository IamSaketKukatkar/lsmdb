import random

import pytest

from lsmdb.errors import CorruptionError
from lsmdb.format import KIND_DELETE, KIND_PUT, KIND_TOO_NEW
from lsmdb.fs import MemFileSystem
from lsmdb.sstable import FOOTER_SIZE, BlockCache, TableBuilder, TableReader

PATH = "/d/000001.sst"


def build(entries, block_size=128, bits=10):
    fs = MemFileSystem()
    fs.makedirs("/d")
    b = TableBuilder(fs.create(PATH), block_size=block_size, bloom_bits_per_key=bits)
    for e in entries:
        b.add(*e)
    return fs, b.finish()


def sample(n=300, versions=1):
    entries = []
    seq = n * versions + 1
    for i in range(n):
        for v in range(versions):
            seq -= 1
            kind = KIND_DELETE if (i % 11 == 0 and v == 0) else KIND_PUT
            entries.append(
                (b"key%05d" % i, -(i * versions + (versions - v)), kind, b"val%d-%d" % (i, v))
            )
    return entries


def test_roundtrip_every_entry_in_order():
    entries = sample(400)
    fs, info = build(entries)
    r = TableReader(fs, PATH, 1)
    assert list(r.iter_from()) == entries
    assert info.entries == r.entries == 400
    assert (info.smallest, info.largest) == (b"key00000", b"key00399")
    assert r.num_blocks > 5
    assert info.size == fs.file_size(PATH)


def test_point_lookups_and_misses():
    entries = sample(400)
    fs, _ = build(entries)
    r = TableReader(fs, PATH, 1, BlockCache(1 << 20))
    for key, _nseq, kind, value in entries:
        assert r.get(key, 10**9) == (kind, value)
    assert r.get(b"key00001x", 10**9) is None
    assert r.get(b"a", 10**9) is None and r.get(b"z", 10**9) is None


def test_all_versions_of_a_key_stay_in_one_block():
    entries = sample(60, versions=9)
    fs, _ = build(entries, block_size=64)
    r = TableReader(fs, PATH, 1)
    for i in range(r.num_blocks - 1):
        assert r.read_block_entries(i)[-1][0] != r.read_block_entries(i + 1)[0][0]
    # Snapshot reads pick the right version without leaving the block.
    for i in range(60):
        newest = i * 9 + 9
        kind, value = r.get(b"key%05d" % i, newest - 3)
        assert value == b"val%d-3" % i
        assert r.get(b"key%05d" % i, i * 9) == (KIND_TOO_NEW, b"")


def test_iter_from_seeks_into_the_middle():
    entries = sample(200)
    fs, _ = build(entries)
    r = TableReader(fs, PATH, 1)
    assert list(r.iter_from(b"key00150")) == entries[150:]
    assert list(r.iter_from(b"key00150x")) == entries[151:]
    assert list(r.iter_from(b"zzz")) == []


def test_bloom_filter_has_every_key_and_rejects_most_others():
    fs, _ = build(sample(500))
    r = TableReader(fs, PATH, 1)
    assert all(r.bloom.may_contain(b"key%05d" % i) for i in range(500))
    assert sum(r.bloom.may_contain(b"nope%05d" % i) for i in range(2000)) < 80


def test_empty_key_empty_value_and_big_value():
    entries = [
        (b"", -3, KIND_PUT, b""),
        (b"big", -2, KIND_PUT, b"x" * 300_000),
        (b"z", -1, KIND_PUT, b""),
    ]
    fs, _ = build(entries)
    r = TableReader(fs, PATH, 1)
    assert list(r.iter_from()) == entries
    assert r.get(b"", 10) == (KIND_PUT, b"")


def test_refuses_to_write_an_empty_table():
    fs = MemFileSystem()
    fs.makedirs("/d")
    b = TableBuilder(fs.create(PATH), block_size=128, bloom_bits_per_key=10)
    with pytest.raises(ValueError):
        b.finish()


def read_everything(fs):
    r = TableReader(fs, PATH, 1)
    try:
        got = list(r.iter_from())
        r.bloom.may_contain(b"x")
        return got
    finally:
        r.close()


def test_a_flipped_bit_anywhere_in_the_file_is_detected():
    """Exhaustive: damage every single byte of a small table, one at a time."""
    entries = sample(40)
    fs, info = build(entries, block_size=96)
    for offset in range(info.size):
        fs.flip_bit(PATH, offset, offset % 8)
        with pytest.raises(CorruptionError) as err:
            read_everything(fs)
        assert "000001.sst" in str(err.value)
        fs.flip_bit(PATH, offset, offset % 8)  # undo
    assert read_everything(fs) == entries


def test_truncated_files_are_reported_not_misread():
    entries = sample(40)
    fs, info = build(entries, block_size=96)
    data = fs.read_bytes(PATH)
    for size in [0, 1, FOOTER_SIZE - 1, FOOTER_SIZE, info.size // 2, info.size - 1]:
        fs.overwrite(PATH, data[:size])
        with pytest.raises(CorruptionError):
            read_everything(fs)


def test_error_message_names_file_and_offset():
    fs, _ = build(sample(40), block_size=96)
    fs.flip_bit(PATH, 5)
    with pytest.raises(CorruptionError) as err:
        read_everything(fs)
    assert str(err.value) == "000001.sst: offset 0: block checksum mismatch"
    assert err.value.offset == 0


def test_skipping_checksums_returns_damaged_data_silently():
    # The planted "skip-crc" bug in one picture.
    entries = sample(40)
    fs, _ = build(entries, block_size=96)
    fs.flip_bit(PATH, 20)
    r = TableReader(fs, PATH, 1, verify_checksums=False)
    assert list(r.iter_from()) != entries


def test_block_cache_hits_and_evicts():
    fs, _ = build(sample(400))
    cache = BlockCache(600)
    r = TableReader(fs, PATH, 1, cache)
    r.get(b"key00010", 10**9)
    r.get(b"key00010", 10**9)
    assert cache.hits == 1 and cache.misses == 1
    rng = random.Random(1)
    for _ in range(300):
        r.get(b"key%05d" % rng.randrange(400), 10**9)
    assert cache._used <= 600 + 200
    cache.drop_table(1)
    assert cache._used == 0


def test_zero_capacity_cache_stores_nothing():
    cache = BlockCache(0)
    cache.put((1, 0), object(), 10)
    assert cache.get((1, 0)) is None
