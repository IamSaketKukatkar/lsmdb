import random

from lsmdb.format import KIND_DELETE, KIND_PUT
from lsmdb.memtable import MemTable


def test_get_returns_newest_version_visible_at_the_snapshot():
    m = MemTable()
    m.add(1, KIND_PUT, b"k", b"one")
    m.add(5, KIND_PUT, b"k", b"five")
    m.add(9, KIND_DELETE, b"k", b"")
    assert m.get(b"k", 0) is None
    assert m.get(b"k", 1) == (KIND_PUT, b"one")
    assert m.get(b"k", 4) == (KIND_PUT, b"one")
    assert m.get(b"k", 5) == (KIND_PUT, b"five")
    assert m.get(b"k", 100) == (KIND_DELETE, b"")
    assert m.get(b"other", 100) is None


def test_iteration_is_sorted_by_key_then_newest_first():
    rng = random.Random(3)
    m = MemTable()
    for seq in range(1, 2000):
        m.add(seq, KIND_PUT, b"%03d" % rng.randrange(300), b"v")
    entries = list(m.iter_from())
    assert len(entries) == 1999 == len(m)
    assert [(e[0], e[1]) for e in entries] == sorted((e[0], e[1]) for e in entries)


def test_iter_from_seeks():
    m = MemTable()
    for i, key in enumerate([b"a", b"c", b"e"], start=1):
        m.add(i, KIND_PUT, key, b"v")
    assert [e[0] for e in m.iter_from(b"b")] == [b"c", b"e"]
    assert [e[0] for e in m.iter_from(b"c")] == [b"c", b"e"]
    assert list(m.iter_from(b"z")) == []
    assert list(MemTable().iter_from()) == []


def test_iterator_survives_inserts_while_it_is_running():
    m = MemTable()
    for i in range(0, 2000, 2):
        m.add(i + 1, KIND_PUT, b"%05d" % i, b"v")
    seen = []
    seq = 10_000
    for n, entry in enumerate(m.iter_from()):
        seen.append(entry[0])
        if n % 7 == 0:  # insert both behind and ahead of the cursor
            seq += 1
            m.add(seq, KIND_PUT, b"%05d" % (n * 2 + 1 if n % 2 else 1), b"new")
    originals = [k for k in seen if int(k) % 2 == 0]
    assert originals == [b"%05d" % i for i in range(0, 2000, 2)]
    assert seen == sorted(seen) and len(seen) == len(set(seen))


def test_size_accounting_grows():
    m = MemTable()
    assert m.approximate_bytes == 0
    m.add(1, KIND_PUT, b"", b"")
    small = m.approximate_bytes
    m.add(2, KIND_PUT, b"k" * 100, b"v" * 1000)
    assert m.approximate_bytes >= small + 1100
