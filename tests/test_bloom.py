import pytest

from lsmdb.bloom import BloomFilter, hash_key, optimal_k, theoretical_fpr


def keys(n, prefix=b"in-"):
    return [prefix + str(i).encode() for i in range(n)]


def test_no_false_negatives():
    present = keys(5000)
    bloom = BloomFilter.build(present, 10)
    assert all(bloom.may_contain(k) for k in present)


@pytest.mark.parametrize("bits", [6, 10, 16])
def test_false_positive_rate_is_close_to_theory(bits):
    n = 20_000
    bloom = BloomFilter.build(keys(n), bits)
    probes = 50_000
    hits = sum(bloom.may_contain(b"out-" + str(i).encode()) for i in range(probes))
    theory = theoretical_fpr(n, bloom.num_bits, bloom.k)
    measured = hits / probes
    # Generous band: this is a statistical check, not a tight benchmark.
    assert theory * 0.6 < measured < theory * 1.6 + 0.0005


def test_optimal_k_matches_the_formula():
    assert optimal_k(10) == 7  # 10 * ln 2 = 6.93
    assert optimal_k(1) == 1
    assert optimal_k(64) == 30  # capped


def test_encode_decode_roundtrip():
    bloom = BloomFilter.build(keys(300), 10)
    again = BloomFilter.decode(bloom.encode())
    assert again.k == bloom.k and again.num_bits == bloom.num_bits
    assert all(again.may_contain(k) for k in keys(300))


def test_empty_filter_rejects_everything():
    bloom = BloomFilter.build([], 10)
    assert bloom.num_bits >= 64
    assert not any(bloom.may_contain(k) for k in keys(100))
    assert theoretical_fpr(0, bloom.num_bits, bloom.k) == 0.0


def test_empty_and_unicode_keys():
    present = [b"", "ключ".encode(), "🔑".encode(), b"\x00\xff"]
    bloom = BloomFilter.build(present, 10)
    assert all(bloom.may_contain(k) for k in present)


def test_hashed_lookup_agrees_with_plain_lookup():
    bloom = BloomFilter.build(keys(1000), 8)
    for k in keys(200) + keys(200, b"other-"):
        assert bloom.may_contain(k) == bloom.may_contain_hashed(*hash_key(k))


@pytest.mark.parametrize("bad", [b"", b"\x07", b"\x00abcd", b"\xffabcd"])
def test_decode_rejects_garbage(bad):
    with pytest.raises(ValueError):
        BloomFilter.decode(bad)
