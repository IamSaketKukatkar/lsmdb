import pytest

from lsmdb.errors import CorruptionError
from lsmdb.fs import MemFileSystem, SimulatedCrash
from lsmdb.manifest import (
    FileMeta,
    ManifestState,
    Version,
    decode_manifest,
    encode_manifest,
    read_manifest,
    write_manifest,
)


def meta(number, smallest, largest, seq=1):
    return FileMeta(number, 100 + number, 10, smallest, largest, seq, seq + 9)


def state(n=1):
    return ManifestState(
        next_file_number=10 * n,
        last_sequence=99 * n,
        log_number=7,
        levels=[
            [meta(3, b"a", b"m"), meta(4, b"c", "я🔑".encode())],
            [meta(1, b"\x00", b"\xff\xff")],
            [],
        ],
        compact_pointers=[None, b"\x00k", None],
        counters={"puts": 5 * n},
    )


def fresh():
    fs = MemFileSystem(seed=3)
    fs.makedirs("/d")
    return fs


def test_roundtrip_including_binary_keys():
    fs = fresh()
    write_manifest(fs, "/d", state())
    assert read_manifest(fs, "/d") == state()
    assert fs.listdir("/d") == ["MANIFEST"]


def test_missing_manifest_is_none():
    assert read_manifest(fresh(), "/d") is None


def test_every_single_byte_flip_is_detected():
    data = encode_manifest(state())
    for i in range(len(data)):
        damaged = bytearray(data)
        damaged[i] ^= 0x01
        with pytest.raises(CorruptionError):
            decode_manifest(bytes(damaged), "/d/MANIFEST")


@pytest.mark.parametrize(
    "data",
    [
        b"",
        b"hello",
        b"not-a-manifest 1 2 00000000\n{}",
        b"lsmdb-manifest 99 2 00000000\n{}",
        b"lsmdb-manifest 1 two 00000000\n{}",
        b"lsmdb-manifest 1 2 0d4cbb29\n[]",  # valid checksum, wrong shape is still refused
        encode_manifest(state())[:-10],
        encode_manifest(state()) + b"trailing",
    ],
)
def test_malformed_manifests_are_refused(data):
    with pytest.raises(CorruptionError) as err:
        decode_manifest(data, "/d/MANIFEST")
    assert str(err.value).startswith("MANIFEST: ")


def test_valid_checksum_but_nonsense_content_is_refused():
    import json
    import zlib

    body = json.loads(encode_manifest(state()).split(b"\n", 1)[1])
    body["levels"][0][0]["size"] = -5
    payload = json.dumps(body).encode()
    data = f"lsmdb-manifest 1 {len(payload)} {zlib.crc32(payload):08x}\n".encode() + payload
    with pytest.raises(CorruptionError, match="not a valid MANIFEST"):
        decode_manifest(data, "/d/MANIFEST")


def test_replace_is_atomic_at_every_crash_point():
    """Cut the power at each step of a MANIFEST rewrite: old or new, never junk."""
    outcomes = set()
    for crash_at in range(1, 8):
        for seed in range(6):
            fs = MemFileSystem(seed)
            fs.makedirs("/d")
            write_manifest(fs, "/d", state(1))
            fs.crash_after(crash_at)
            try:
                write_manifest(fs, "/d", state(2))
            except SimulatedCrash:
                pass
            fs.crash()
            got = read_manifest(fs, "/d")
            assert got in (state(1), state(2))
            outcomes.add(got.next_file_number)
    assert outcomes == {10, 20}


def test_version_orders_levels_and_finds_files():
    v = Version(
        [
            [meta(9, b"a", b"z", seq=50), meta(8, b"a", b"z", seq=20)],
            [meta(2, b"m", b"p"), meta(1, b"a", b"c"), meta(3, b"x", b"z")],
        ]
    )
    assert [f.number for f in v.levels[0]] == [8, 9]  # oldest first
    assert [f.number for f in v.levels[1]] == [1, 2, 3]
    assert v.file_for_key(1, b"b").number == 1
    assert v.file_for_key(1, b"d") is None  # in the gap
    assert v.file_for_key(1, b"p").number == 2
    assert v.file_for_key(1, b"zz") is None
    assert [f.number for f in v.overlapping(1, b"c", b"n")] == [1, 2]
    assert v.overlapping(1, b"d", b"l") == []
    assert v.deepest_level() == 1 and v.level_bytes(1) == 306
